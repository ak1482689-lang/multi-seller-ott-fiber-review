"""Pure TV request/job handoff plans, NOT an executing or admitting backend.

The eventual caller must freshly guard the job/device and reconcile uncertain
writes. This module never reads a database, sends a prompt or controls a device.
"""
from dataclasses import dataclass, field
from copy import deepcopy
from datetime import datetime, timezone

from utils.jio_customer_controls import (
    CUSTOMER_INPUT_BUDGET_SECONDS, IRREVERSIBLE_FIELDS, customer_window_fields,
)
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvOtpRequestEvidence
from workers.jio_tv_receipt_freshness import (
    REQUEST_FRESHNESS, policy_fields, policy_snapshot, recording_limit,
)


class TvHandoffError(RuntimeError):
    def __init__(self, code="tv_request_handoff_invalid"):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvRequestHandoffPlan:
    query: dict = field(repr=False)
    update: dict = field(repr=False)


_CORRECTION_FIELDS = (
    "otp_correction_ciphertext", "otp_correction_event_key", "otp_correction_generation",
    "otp_correction_mobile_ciphertext", "otp_correction_received_at",
    "otp_correction_requires_clear", "otp_rejection_event_key", "otp_rejection_generation",
    "otp_rejection_detected_at", "otp_input_clear_pending",
)
_TRANSIENT_FIELDS = (
    "lease_owner", "lease_until", "otp_ciphertext", "next_attempt_at", "failure_code",
    "failure_message", "otp_retry_reason", "otp_request_warning", "otp_verify_submit_started_at",
    "otp_verify_input_completed_at", "recovery_state", "recovery_started_at", "recovery_deadline",
    "provider_request_retry_deadline", "provider_request_retry_count", *_CORRECTION_FIELDS,
    REQUEST_FRESHNESS, "tv_mobile_change",
)


def _utc(value, *, bson=False):
    if not isinstance(value, datetime):
        raise ValueError
    if value.tzinfo is None and bson:
        value = value.replace(tzinfo=timezone.utc)
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError
    return value.astimezone(timezone.utc)


def _snapshot(job, name):
    if name not in job:
        return {"$exists": False}
    value = deepcopy(job[name])
    query = {"$exists": True, "$eq": value, "$not": {"$type": "array"}}
    kind = {str: "string", int: "int", bool: "bool", dict: "object", datetime: "date"}.get(type(value))
    if kind:
        query["$type"] = kind
    return query


def plan_request_handoff(job, evidence, *, now):
    """Plan one exact CAS; evidence is historical fact, not current authority."""
    try:
        scope = TvActionScope.from_job(job)
        if scope.phase != "request" or not isinstance(evidence, TvOtpRequestEvidence):
            raise ValueError
        if (evidence._intent_id != TvInputJournal._action(scope, "generate_otp")
                or evidence._device_id != job["assigned_device_id"]):
            raise ValueError
        now = _utc(now)
        observed, recorded = _utc(evidence.observed_at), _utc(evidence.recorded_at)
        freshness = policy_fields(evidence._freshness_policy,
            qualification_id=job.get("tv_qualification_id"), field=REQUEST_FRESHNESS)
        limit = recording_limit(freshness, qualification_id=evidence._qualification_id,
            field=REQUEST_FRESHNESS)
        if not 0 <= (recorded - observed).total_seconds() <= limit or recorded > now:
            raise ValueError
        if (_utc(job.get("lease_until"), bson=True) <= now
                or "customer_cancelled_at" in job or job.get("customer_cancel_refund_pending") is True
                or any(job.get(name) is not None for name in IRREVERSIBLE_FIELDS)):
            raise ValueError
        remaining = job.get("customer_input_remaining_seconds", CUSTOMER_INPUT_BUDGET_SECONDS)
        if type(remaining) is not int or not 0 <= remaining <= CUSTOMER_INPUT_BUDGET_SECONDS:
            raise ValueError
        deadline = job.get("customer_action_deadline_at")
        if deadline is not None:
            deadline = _utc(deadline, bson=True)
        else:
            deadline = customer_window_fields(job, observed)["customer_action_deadline_at"]
        attempts = job.get("attempts", {})
        if not isinstance(attempts, dict):
            raise ValueError
        count = attempts.get("request_otp", 0)
        if type(count) is not int or count < 0:
            raise ValueError
        names = {name for name, _ in scope._bindings} | {
            "lease_until", "customer_action_deadline_at", "customer_input_remaining_seconds", "attempts",
            *IRREVERSIBLE_FIELDS, "tv_mobile_change",
        }
        query = {name: _snapshot(job, name) for name in names}
        query.update(policy_snapshot(job, qualification_id=job.get("tv_qualification_id")))
        query["attempts.request_otp"] = _snapshot(attempts, "request_otp")
        query["lease_until"]["$gt"] = now
        query.update(customer_cancelled_at={"$exists": False}, customer_cancel_refund_pending={"$ne": True})
        elapsed = deadline <= now
        state = "manual_review" if elapsed else "awaiting_customer_otp"
        fields = {
            "state": state, "number_backend": "tv", "otp_generation": job["otp_generation"] + 1,
            "customer_action_deadline_at": deadline, "otp_request_confirmed": True,
            "otp_postcheck_pending": False, "invalid_otp_entries": 0, "attempts.request_otp": count + 1,
            "tv_otp_request_intent_id": evidence._intent_id, "tv_otp_requested_at": observed,
            "tv_otp_request_recorded_at": recorded, "updated_at": now,
            "tv_otp_request_qualification_id": evidence._qualification_id,
            **freshness,
        }
        unset = dict.fromkeys(_TRANSIENT_FIELDS, "")
        if elapsed:
            fields.update(failure_code="customer_action_timeout",
                failure_message="The 15-minute customer input deadline ended; owner review is required.",
                otp_idle_cleanup_pending=True)
            unset.update(otp_expires_at="")
            unset.pop("failure_code")
            unset.pop("failure_message")
        else:
            fields["otp_expires_at"] = deadline
        for key in fields:
            unset.pop(key, None)
        update = {"$set": fields, "$unset": unset, "$push": {"audit": {
            "state": state, "note": ("Confirmed TV OTP request needs review after customer deadline."
                if elapsed else "TV MyJio OTP requested; waiting for customer."), "at": now}}}
        return TvRequestHandoffPlan(query, update)
    except Exception:
        raise TvHandoffError() from None
