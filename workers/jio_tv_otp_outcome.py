"""One negative TV OTP fact -> the existing queue policy, never device input."""
from dataclasses import dataclass
import re

from bson import Decimal128, Int64
from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from workers.jio_otp_outcome_policy import (
    OTP_CORRECTION_PHASE_FIELDS, rejection_policy, resend_wait_policy, provider_attempt_limit_policy,
)
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_request_handoff import _snapshot, _utc
from workers.jio_tv_receipt_freshness import (
    PROVIDER_FRESHNESS, REQUEST_FRESHNESS, policy_fields, policy_matches,
    policy_snapshot, recording_limit,
)


class TvOtpOutcomeError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvOtpOutcomeReceipt:
    state: str
    outcome: str


_BLOCKED = ("myjio_verified_at", "tv_verified_intent_id", "tv_verified_recorded_at",
    "same_mobile_reused_at", "tv_activation_step_at", "activation_delivery_done_at", "tv_apps_checkpoint")
_MARKER_KEYS = frozenset(("schema", "intent_id", "outcome", "provider_observed_at",
    "provider_recorded_at", "request_intent_id", "qualification_id", "device_id", "queue_state", "committed_at"))
_QUEUE_STATES = {
    "otp_rejected": {"awaiting_customer_otp", "ready_verify_otp", "otp_retry_hold", "manual_review"},
    "otp_expired": {"awaiting_customer_resend", "manual_review"},
    "otp_attempts_exceeded": {"manual_review"},
}


def _policy_snapshot(job, name):
    """Bind even malformed numeric inputs to the type used by the policy.

    Mongo numeric equality can match a repaired integer against a previously
    malformed float/long. Such a repair must lose CAS and rebuild the policy.
    The accepted generic snapshot helper is left unchanged for other callers.
    """
    query = _snapshot(job, name)
    kind = {float: "double", Int64: "long", Decimal128: "decimal"}.get(type(job.get(name)))
    if kind:
        query["$type"] = kind
    return query


def _valid_marker(marker, now):
    try:
        return (type(marker) is dict and set(marker) in (_MARKER_KEYS, _MARKER_KEYS | {PROVIDER_FRESHNESS})
            and type(marker["schema"]) is int and marker["schema"] == 1
            and all(isinstance(marker[name], str) and re.fullmatch(r"[0-9a-f]{64}", marker[name])
                for name in ("intent_id", "request_intent_id"))
            and all(isinstance(marker[name], str) and 1 <= len(marker[name]) <= 256
                for name in ("qualification_id", "device_id"))
            and marker["queue_state"] in _QUEUE_STATES[marker["outcome"]]
            and 0 <= (_utc(marker["provider_recorded_at"], bson=True)
                - _utc(marker["provider_observed_at"], bson=True)).total_seconds() <= recording_limit(
                    marker, qualification_id=marker["qualification_id"])
            and _utc(marker["provider_recorded_at"], bson=True)
                <= _utc(marker["committed_at"], bson=True) <= now)
    except Exception:
        return False


class TvOtpOutcomeCommitter:
    """Caller retains a qualified exclusive lane, including during database IO.

    The existing-job CAS is not atomic with the physical/device-lease lane.
    Factual recovery never grants replay, correction input or resend authority.
    No runtime factory imports/enables this optional local component yet.
    """

    def __init__(self, journal, *, guard, clock):
        if not isinstance(journal, TvInputJournal) or not callable(guard) or not callable(clock):
            raise TvOtpOutcomeError("tv_otp_outcome_config_invalid")
        self._journal, self._guard, self._clock = journal, guard, clock
        try:
            self._jobs = journal._jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
        except Exception:
            raise TvOtpOutcomeError("tv_otp_outcome_unavailable") from None

    def _guarded(self):
        value = self._guard()
        if value is not None and value is not True:
            raise TvOtpOutcomeError("tv_otp_outcome_unowned")

    @staticmethod
    def _recorded(job, scope, evidence, now):
        if not isinstance(job, dict):
            return False
        marker = job.get("tv_otp_outcome")
        if not _valid_marker(marker, now):
            return False
        values = dict(scope._bindings)
        for name in ("_id", "number_backend", "assigned_device_id", "mobile_ciphertext",
                "cycle_number", "job_kind", "otp_generation", "otp_expiry_requeues"):
            value = job.get(name, 0 if name == "otp_expiry_requeues" else None)
            if type(value) is not type(values[name]) or value != values[name]:
                return False
        return (marker["intent_id"] == evidence._intent_id and marker["outcome"] == evidence.outcome
            and marker["request_intent_id"] == evidence._request._intent_id
            and marker["qualification_id"] == evidence._qualification_id
            and marker["device_id"] == evidence._device_id == values["assigned_device_id"]
            and _utc(marker["provider_observed_at"], bson=True) == evidence.observed_at
            and _utc(marker["provider_recorded_at"], bson=True) == evidence.recorded_at
            and policy_matches(marker, evidence._freshness_policy,
                qualification_id=evidence._qualification_id))

    @staticmethod
    def _plan(job, scope, evidence, now):
        values, request = dict(scope._bindings), evidence._request
        qualification = values["tv_qualification_id"]
        if (TvActionScope.from_job(job) != scope or job.get("otp_request_confirmed") is not True
                or not isinstance(qualification, str) or not qualification
                or evidence._qualification_id != qualification or request._qualification_id != qualification
                or evidence._device_id != values["assigned_device_id"]
                or job.get("tv_otp_request_qualification_id") != qualification
                or job.get("tv_otp_request_intent_id") != request._intent_id
                or _utc(job.get("tv_otp_requested_at"), bson=True) != request.observed_at
                or _utc(job.get("tv_otp_request_recorded_at"), bson=True) != request.recorded_at
                or not policy_matches(job, request._freshness_policy,
                    qualification_id=qualification, field=REQUEST_FRESHNESS)
                or _utc(job.get("lease_until"), bson=True) <= now
                or evidence.recorded_at > now or "customer_cancelled_at" in job
                or job.get("customer_cancel_refund_pending") is True
                or any(job.get(name) is not None for name in _BLOCKED)):
            raise TvOtpOutcomeError("tv_otp_outcome_scope_lost")
        received = _utc(job.get("otp_received_at"), bson=True)
        deadline = _utc(job.get("customer_action_deadline_at"), bson=True)
        if not request.recorded_at <= received <= evidence.observed_at or received > deadline:
            raise TvOtpOutcomeError("tv_otp_outcome_challenge_unconfirmed")
        attempts = job.get("attempts", {})
        if (not isinstance(attempts, dict)
                or any(not isinstance(name, str) or not name or "." in name or name.startswith("$")
                    or type(value) is not int or value < 0 for name, value in attempts.items())):
            raise TvOtpOutcomeError("tv_otp_outcome_scope_lost")
        previous = job.get("tv_otp_outcome")
        if previous is not None and (not _valid_marker(previous, now)
                or previous["intent_id"] == evidence._intent_id):
            raise TvOtpOutcomeError("tv_otp_outcome_scope_lost")
        if evidence.outcome == "otp_rejected":
            policy = rejection_policy(job, now=now)
        elif evidence.outcome == "otp_expired":
            policy = resend_wait_policy(job, now=now, failure_code="provider_otp_expired",
                note="MyJio explicitly reported that the OTP expired; request a resend to continue.")
        elif evidence.outcome == "otp_attempts_exceeded":
            policy = provider_attempt_limit_policy(job, now=now)
        else:
            raise TvOtpOutcomeError("tv_otp_outcome_unconfirmed")
        names = {name for name, _ in scope._bindings} | {
            "lease_until", "otp_request_confirmed", "tv_otp_request_qualification_id",
            "tv_otp_request_intent_id", "tv_otp_requested_at", "tv_otp_request_recorded_at",
            "otp_received_at", "otp_expires_at", "job_expires_at", "customer_action_deadline_at",
            "customer_input_remaining_seconds", "attempts", "invalid_otp_entries", "invalid_otp_entries_total",
            "otp_hold_count", "otp_hold_until", "otp_hold_started_at", "tv_otp_outcome",
            "customer_actions_closed_at", "customer_actions_closed_reason", "customer_cancel_refund_pending",
            *_BLOCKED, *OTP_CORRECTION_PHASE_FIELDS,
        }
        if evidence.outcome == "otp_attempts_exceeded":
            # Bind all fields removed by this terminal policy. A concurrently
            # arriving correction/timer must cause a CAS miss and revalidation.
            names.update(policy.unset)
        query = {name: _policy_snapshot(job, name) for name in names}
        query.update(policy_snapshot(job, qualification_id=qualification))
        query.update({"attempts." + name: _policy_snapshot(attempts, name) for name in attempts})
        if previous is not None:
            # Embedded document equality alone does not bind numeric leaf types.
            query.update({"tv_otp_outcome." + name: _policy_snapshot(previous, name) for name in previous})
            query.update({"tv_otp_outcome." + key: value for key, value in
                policy_snapshot(previous, qualification_id=previous["qualification_id"],
                    field=PROVIDER_FRESHNESS).items()})
        query["lease_until"]["$gt"] = now
        query["customer_cancelled_at"] = {"$exists": False}
        fields = dict(policy.fields)
        fields["tv_otp_outcome"] = {"schema": 1, "intent_id": evidence._intent_id,
            "outcome": evidence.outcome, "provider_observed_at": evidence.observed_at,
            "provider_recorded_at": evidence.recorded_at, "request_intent_id": request._intent_id,
            "qualification_id": qualification, "device_id": evidence._device_id,
            "queue_state": policy.state, "committed_at": now,
            **policy_fields(evidence._freshness_policy, qualification_id=qualification)}
        update = {"$set": fields, "$unset": policy.unset,
            "$push": {"audit": {"state": policy.state, "note": policy.note, "at": now}}}
        return query, update

    def commit(self, scope):
        try:
            TvInputJournal._action(scope, "submit_otp")
            self._guarded()
            evidence = self._journal.negative_otp_evidence(scope)
            if evidence is None:
                raise TvOtpOutcomeError("tv_otp_outcome_unconfirmed")
            values = dict(scope._bindings)
            current = self._jobs.find_one({"_id": values["_id"]})
            if self._recorded(current, scope, evidence, _utc(self._clock())):
                self._guarded()
                return TvOtpOutcomeReceipt("already_applied", evidence.outcome)
            for _ in range(4):
                self._journal.require_owned(scope, confirmed_otp=True)
                self._guarded()
                lease = self._journal._leases.find_one({"_id": values["assigned_device_id"],
                    "owner": values["lease_owner"], "fencing_token": values["device_fencing_token"]})
                current = self._jobs.find_one({"_id": values["_id"]})
                self._guarded()
                now = _utc(self._clock())
                if self._recorded(current, scope, evidence, now):
                    return TvOtpOutcomeReceipt("already_applied", evidence.outcome)
                if (lease is None or type(lease.get("fencing_token")) is not int
                        or lease["fencing_token"] != values["device_fencing_token"]
                        or _utc(lease.get("lease_until"), bson=True) <= now):
                    raise TvOtpOutcomeError("tv_otp_outcome_scope_lost")
                query, update = self._plan(current, scope, evidence, now)
                try:
                    saved = self._jobs.find_one_and_update(query, update, return_document=ReturnDocument.AFTER)
                except Exception:
                    # Unknown write outcome is NOT absence of a write. Only a
                    # subsequent explicit call may reconcile its exact marker.
                    raise TvOtpOutcomeError("tv_otp_outcome_write_uncertain") from None
                if saved is not None:
                    if not self._recorded(saved, scope, evidence, _utc(self._clock())):
                        raise TvOtpOutcomeError("tv_otp_outcome_write_uncertain")
                    self._guarded()
                    return TvOtpOutcomeReceipt("applied", evidence.outcome)
                current = self._jobs.find_one({"_id": values["_id"]})
                if self._recorded(current, scope, evidence, _utc(self._clock())):
                    self._guarded()
                    return TvOtpOutcomeReceipt("already_applied", evidence.outcome)
                # A definite CAS miss may reflect a newly queued correction.
                # Revalidate the original scope/context before rebuilding it.
                if current is None or TvActionScope.from_job(current) != scope:
                    break
            raise TvOtpOutcomeError("tv_otp_outcome_scope_lost")
        except TvOtpOutcomeError:
            raise
        except TvJournalError as error:
            code = "tv_otp_outcome_scope_lost" if error.code == "tv_input_scope_lost" else "tv_otp_outcome_unavailable"
            raise TvOtpOutcomeError(code) from None
        except Exception:
            raise TvOtpOutcomeError("tv_otp_outcome_unavailable") from None
