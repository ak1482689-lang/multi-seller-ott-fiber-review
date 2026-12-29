"""Secret-free guards for customer actions before Jio verification begins."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

CUSTOMER_INPUT_BUDGET_SECONDS = 15 * 60


def idle_cleanup_busy_filter(now: datetime) -> dict:
    """Shared conservative idle gate; any queued/live order prevents clearing."""
    return {"$or": [
        {"state": {"$in": [
            "preparing", "ready_request_otp", "ready_verify_otp", "ready_stb", "otp_retry_hold",
        ]}},
        {"state": "awaiting_customer_otp", "$or": [
            {"otp_expires_at": {"$exists": False}}, {"otp_expires_at": None},
            {"otp_expires_at": {"$gt": now}},
        ]},
    ]}


def customer_window_fields(job: dict, now: datetime) -> dict:
    """Queue-policy deadline, not a claim about the provider's OTP validity."""
    deadline = job.get("customer_action_deadline_at")
    if isinstance(deadline, datetime):
        deadline = deadline.replace(tzinfo=deadline.tzinfo or timezone.utc)
    else:
        remaining = job.get("customer_input_remaining_seconds", CUSTOMER_INPUT_BUDGET_SECONDS)
        if deadline is not None or type(remaining) is not int or not 0 <= remaining <= CUSTOMER_INPUT_BUDGET_SECONDS:
            remaining = 0
        deadline = now + timedelta(seconds=remaining)
    # Preserve the legacy wire field, with customer-deadline semantics.
    return {"customer_action_deadline_at": deadline, "otp_expires_at": deadline}


def customer_window_elapsed(job: dict, now: datetime) -> bool:
    value = job.get("customer_action_deadline_at")
    return (isinstance(value, datetime)
            and value.replace(tzinfo=value.tzinfo or timezone.utc) <= now)


def otp_submitted_in_time(job: dict) -> bool:
    deadline, received = job.get("customer_action_deadline_at"), job.get("otp_received_at")
    return (isinstance(deadline, datetime) and isinstance(received, datetime)
            and received.replace(tzinfo=received.tzinfo or timezone.utc)
            <= deadline.replace(tzinfo=deadline.tzinfo or timezone.utc))


def legacy_customer_window_patch(job: dict, now: datetime) -> tuple[dict, dict] | None:
    """Recover only saved request timestamps, never infer an OTP's provider TTL."""
    if (job.get("customer_action_deadline_at") is not None
            or job.get("otp_request_confirmed") is not True
            or job.get("state") not in {"awaiting_customer_otp", "awaiting_customer_resend", "otp_retry_hold", "ready_verify_otp"}):
        return None
    audit = job.get("audit")
    starts = [event.get("at") for event in (audit if isinstance(audit, list) else [])
              if isinstance(event, dict) and event.get("state") == "awaiting_customer_otp"
              and isinstance(event.get("at"), datetime)]
    used = job.get("otp_expiry_requeues", 0)
    if not starts and type(used) is int and used == 0 and isinstance(job.get("otp_submit_started_at"), datetime):
        starts.append(job["otp_submit_started_at"])
    starts = [value.replace(tzinfo=value.tzinfo or timezone.utc) for value in starts]
    if not starts or min(starts) > now:
        return None
    remaining = job.get("customer_input_remaining_seconds", CUSTOMER_INPUT_BUDGET_SECONDS)
    if type(remaining) is not int or not 0 <= remaining <= CUSTOMER_INPUT_BUDGET_SECONDS:
        remaining = 0
    deadline = min(starts) + timedelta(seconds=remaining)
    selector = {key: job.get(key) for key in (
        "_id", "state", "otp_generation", "mobile_ciphertext", "otp_submit_started_at", "otp_expiry_requeues")}
    selector["customer_action_deadline_at"] = None
    return selector, {"$set": {"customer_action_deadline_at": deadline, "otp_expires_at": deadline,
                               "customer_window_migrated_at": now}}

PRE_OTP_STATES = frozenset({
    "preparing", "ready_request_otp", "awaiting_customer_otp", "awaiting_customer_resend",
})
IRREVERSIBLE_FIELDS = (
    "otp_accepted_at", "otp_received_at", "otp_verify_submit_started_at",
    "otp_verify_input_completed_at", "myjio_verified_at", "same_mobile_reused_at",
    "tv_activation_step_at", "activation_delivery_done_at", "customer_actions_closed_at",
)
BLOCKED_OTP_REQUEST_FAILURES = frozenset({
    "provider_request_unavailable", "provider_request_failed", "provider_otp_cooldown", "provider_otp_limit",
    "provider_otp_attempts_exceeded",
})
OTP_PROVIDER_RECOVERY_FIELDS = (
    "provider_request_retry_deadline", "provider_request_retry_count",
    "provider_request_notice_generation", "provider_request_notice_code", "provider_request_notice_sent_at",
)


def confirmed_otp_request(job: dict) -> bool:
    """Only a worker-observed OTP page permits requesting a customer code."""
    code = job.get("failure_code")
    return (job.get("otp_request_confirmed") is True
            and (code is None or isinstance(code, str) and code not in BLOCKED_OTP_REQUEST_FAILURES))


def mobile_change_count(job: dict) -> int:
    """Fail closed on corrupt counters; preserve changes made by older releases."""
    value = job.get("mobile_change_count")
    if value is not None:
        return value if type(value) is int and value >= 0 else 1
    audit = job.get("audit")
    if audit is None:
        audit = []
    if not isinstance(audit, list):
        return 1
    return sum(
        1 for event in audit if isinstance(event, dict)
        and "changed mobile" in str(event.get("note") or "").casefold()
    )


def otp_accepted(job: dict) -> bool:
    attempts = job.get("attempts")
    if attempts is None:
        attempts = {}
    verified_attempts = attempts.get("verify_otp") if isinstance(attempts, dict) else 1
    zero_attempts = verified_attempts is None or (type(verified_attempts) is int and verified_attempts == 0)
    return bool(
        any(job.get(field) is not None for field in (
            "otp_accepted_at", "otp_received_at", "otp_verify_submit_started_at",
            "otp_verify_input_completed_at",
        ))
        or not zero_attempts
        or job.get("state") == "ready_verify_otp"
    )


def number_verified(job: dict) -> bool:
    return bool(
        job.get("myjio_verified_at") is not None
        or job.get("same_mobile_reused_at") is not None
        or job.get("state") in {"ready_stb", "completed", "delivered"}
    )


def activation_started(job: dict) -> bool:
    return bool(number_verified(job) or job.get("tv_activation_step_at") is not None
                or job.get("activation_delivery_done_at") is not None)


def pre_otp_controls_allowed(job: dict) -> bool:
    return bool(
        job.get("state") in PRE_OTP_STATES
        and not any(job.get(field) is not None for field in IRREVERSIBLE_FIELDS)
        and not otp_accepted(job)
        and job.get("customer_cancelled_at") is None
    )


def pre_otp_action_filter(job: dict, now: datetime) -> dict:
    """Same selector for both actions: OTP receipt/worker claim can win, not both."""
    return {
        "_id": job["_id"],
        "state": job.get("state"),
        "otp_generation": job.get("otp_generation"),
        "mobile_ciphertext": job.get("mobile_ciphertext"),
        **{field: None for field in IRREVERSIBLE_FIELDS},
        "customer_cancelled_at": None,
        "attempts.verify_otp": {"$in": [None, 0]},
        "$or": [
            {"lease_until": {"$exists": False}},
            {"lease_until": None},
            {"lease_until": {"$lte": now}},
        ],
    }


def pre_otp_cancel_filter(job: dict, now: datetime) -> dict:
    """Explicit cancellation revokes a leased pre-OTP job atomically.

    A lease is execution ownership, not proof of accepted OTP/activation.
    The terminal state invalidates existing worker and native input guards;
    the physical device fence/drain and cleanup history are NOT released here.
    Number replacement and automatic timeout retain their idle-lease gate.
    """
    selector = pre_otp_action_filter(job, now)
    selector.pop("$or")
    selector["otp_ciphertext"] = {"$in": [None, ""]}
    return selector


def customer_input_timeout_snapshot(job: dict, now: datetime) -> dict | None:
    """Cancellation eligibility only, never a cancellation/refund grant.

    The caller must retain its existing origin/payment/refund contract. Any
    received OTP/unknown verification result makes this ineligible. A worker
    lease or concurrently accepted OTP must defeat the eventual atomic write.
    Queue time cannot manufacture a customer deadline.
    """
    if (not pre_otp_controls_allowed(job) or not customer_window_elapsed(job, now)
            or job.get('otp_ciphertext') not in (None,'')):
        return None
    return {**pre_otp_action_filter(job, now),
            'otp_ciphertext': {'$in':[None,'']},
            'customer_action_deadline_at': job['customer_action_deadline_at']}


def unverified_job_timeout_filter(now: datetime, active_states) -> dict:
    """A queue/job age is not a reason to discard accepted verification.

    ready_verify_otp is an owned in-progress verification, not customer input
    still missing. ready_stb means the number was verified (including reuse).
    Their factual error/recovery handlers remain responsible for failures;
    neither the customer timer nor a broad age sweep may erase their input.
    Contradictory/stale states with a saved verification marker also hold.
    """
    return {
        'state': {'$in': sorted(set(active_states) - {'ready_verify_otp', 'ready_stb'})},
        'job_expires_at': {'$lte': now},
        '$or':[{'lease_until':None},{'lease_until':{'$lte':now}}],
        **unverified_number_filter(),
    }


def unverified_number_filter() -> dict:
    """Shared atomic timer fence; corrupt/unknown markers do not grant expiry."""
    return {
        'myjio_verified_at': None,
        'same_mobile_reused_at': None,
        'tv_activation_step_at': None,
        'activation_delivery_done_at': None,
    }


def customer_window_expiry_filter(now: datetime) -> dict:
    return {
        'state': {'$in': ['awaiting_customer_otp', 'awaiting_customer_resend', 'otp_retry_hold']},
        'customer_action_deadline_at': {'$type': 'date', '$lte': now},
        **unverified_number_filter(),
    }


def pre_otp_failure_refund_eligible(job: dict) -> bool:
    """Only a failed, never-submitted activation can enter automatic refund.

    An unknown/received/attempted verification is not a pre-OTP failure. Keep
    source/cycle financial ownership checks in the caller; this is no grant to
    refund a previously delivered subscription or an external provider order.
    """
    return bool(job.get('state') in {'manual_review','failed'}
        and job.get('otp_ciphertext') in (None,'')
        and not otp_accepted(job)
        and not any(job.get(name) is not None for name in IRREVERSIBLE_FIELDS)
        and job.get('customer_cancelled_at') is None)
