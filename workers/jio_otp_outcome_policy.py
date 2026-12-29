"""Existing shared OTP queue policy, without database, input or notification IO."""
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from utils.jio_customer_controls import customer_window_elapsed, otp_submitted_in_time

CUSTOMER_OTP_HOLD_THRESHOLD = 4
CUSTOMER_OTP_RETRY_LIMIT = 6
OTP_CORRECTION_FIELDS = (
    "otp_correction_ciphertext", "otp_correction_event_key", "otp_correction_generation",
    "otp_correction_mobile_ciphertext", "otp_correction_received_at",
)
OTP_CORRECTION_PHASE_FIELDS = (
    *OTP_CORRECTION_FIELDS, "otp_correction_requires_clear", "otp_rejection_event_key",
    "otp_rejection_generation", "otp_rejection_detected_at", "otp_input_clear_pending",
)


@dataclass(frozen=True)
class OtpOutcomePolicy:
    state: str
    fields: dict = field(repr=False)
    unset: dict = field(repr=False)
    note: str
    timely_correction: bool = False
    job_expires_at: datetime | None = field(default=None, repr=False)
    resend_already_used: bool = False


def _aware(value):
    return value.replace(tzinfo=timezone.utc) if isinstance(value, datetime) and value.tzinfo is None \
        else value if isinstance(value, datetime) else None


def rejection_policy(job, *, now, experimental_fast_mode=False):
    """Extracted legacy policy; callers own fresh scope/proof/CAS fencing."""
    def count(value, *, malformed=CUSTOMER_OTP_RETRY_LIMIT):
        if value is None:
            return 0
        return value if type(value) is int and value >= 0 else malformed

    invalid_entries = count(job.get("invalid_otp_entries")) + 1
    invalid_total = count(job.get("invalid_otp_entries_total", job.get("invalid_otp_entries"))) + 1
    generation = int(job.get("otp_generation") or 0)
    fields = {"invalid_otp_entries": invalid_entries, "invalid_otp_entries_total": invalid_total,
        "updated_at": now,
        "attempts.verify_otp": int(((job.get("attempts") or {}).get("verify_otp")) or 0) + 1}
    unset = dict.fromkeys((*OTP_CORRECTION_FIELDS, "otp_ciphertext", "otp_verify_submit_started_at",
        "otp_verify_input_completed_at", "lease_owner", "lease_until", "next_attempt_at"), "")
    timely, job_expires = False, None
    if invalid_total >= CUSTOMER_OTP_RETRY_LIMIT:
        state = "manual_review"
        fields.update(failure_code="customer_otp_retry_limit",
            failure_message="MyJio rejected six OTP entries, including two corrections after the temporary hold.")
        unset["otp_correction_requires_clear"] = ""
        note = "Customer OTP correction limit reached; manual review required."
    elif invalid_total >= CUSTOMER_OTP_HOLD_THRESHOLD and not count(job.get("otp_hold_count"), malformed=1):
        state, hold_until = "otp_retry_hold", now + timedelta(minutes=30)
        fields.update(otp_hold_started_at=now, otp_hold_until=hold_until, otp_hold_count=1,
            failure_code="customer_otp_retry_hold",
            failure_message="Repeated incorrect OTPs temporarily locked this order. Other pending orders will run first; hold lasts at most 30 minutes.",
            job_expires_at=max(_aware(job.get("job_expires_at")) or now, hold_until + timedelta(minutes=5)))
        unset["otp_correction_requires_clear"] = ""
        note = "Fourth confirmed incorrect OTP; yielded the phone behind pending orders for a bounded hold."
    else:
        expires, job_expires = _aware(job.get("otp_expires_at")), _aware(job.get("job_expires_at"))
        received = _aware(job.get("otp_correction_received_at"))
        timely = otp_submitted_in_time({**job, "otp_received_at": received})
        queued, event = job.get("otp_correction_ciphertext"), job.get("otp_rejection_event_key")
        eligible = (
            type(job.get("otp_generation")) is int and generation >= 0
            and type(job.get("otp_rejection_generation")) is int and job["otp_rejection_generation"] == generation
            and event == f"{generation}:{invalid_total}" and job.get("otp_input_clear_pending") is True
            and isinstance(queued, str) and bool(queued)
            and isinstance(job.get("otp_ciphertext"), str) and bool(job["otp_ciphertext"])
            and isinstance(job.get("mobile_ciphertext"), str) and bool(job["mobile_ciphertext"])
            and job.get("otp_correction_event_key") == event
            and type(job.get("otp_correction_generation")) is int and job["otp_correction_generation"] == generation
            and job.get("otp_correction_mobile_ciphertext") == job.get("mobile_ciphertext")
            and expires is not None and (expires > now or timely)
            and (job_expires is None or job_expires > now)
            and received is not None and received <= now and received <= expires
            and job.get("otp_request_confirmed") is True
            and "customer_cancelled_at" not in job and job.get("customer_cancel_refund_pending") is not True)
        fields["otp_correction_requires_clear"] = True
        if eligible:
            state = "ready_verify_otp"
            fields.update(otp_ciphertext=queued, otp_received_at=received)
            unset.pop("otp_ciphertext")
            unset.update(dict.fromkeys(("otp_rejection_event_key", "otp_rejection_generation",
                "otp_rejection_detected_at", "otp_retry_reason"), ""))
            note = "Rejected OTP counted once; encrypted queued correction is ready after a required empty-field check."
        else:
            state = "awaiting_customer_otp"
            fields.update(otp_retry_reason="incorrect_otp", prompt_generation=generation - 1)
            note = "Customer OTP rejected; waiting for a corrected OTP in the same window."
    fields["state"] = state
    if bool(experimental_fast_mode) or job.get("otp_rejection_event_key") is not None:
        fields["otp_input_clear_pending"] = False
    return OtpOutcomePolicy(state, fields, unset, note, timely, job_expires)


def resend_wait_policy(job, *, now, failure_code, note):
    """Existing explicit-resend wait; never send an OTP or extend its validity."""
    resend_count = job.get("otp_expiry_requeues", 0)
    used = type(resend_count) is not int or resend_count != 0
    timed_out = customer_window_elapsed(job, now)
    state = "manual_review" if used or timed_out else "awaiting_customer_resend"
    code = "customer_action_timeout" if timed_out else "customer_otp_timeout" if used else failure_code
    resolved_note = (
        "The 15-minute customer input deadline ended; owner review is required." if timed_out else
        "The customer-confirmed resend limit was used; owner review is required." if used else note)
    fields = {"state": state, "failure_code": code, "failure_message": resolved_note[:300],
        "resend_available_at": now, "updated_at": now, "otp_idle_cleanup_pending": True,
        **({"customer_action_deadline_at": job["customer_action_deadline_at"]}
           if isinstance(job.get("customer_action_deadline_at"), datetime) else {})}
    unset = dict.fromkeys(("otp_ciphertext", "otp_expires_at", "otp_submit_started_at",
        "otp_verify_submit_started_at", "otp_verify_input_completed_at", "lease_owner", "lease_until",
        "next_attempt_at", *OTP_CORRECTION_PHASE_FIELDS), "")
    return OtpOutcomePolicy(state, fields, unset, resolved_note, resend_already_used=used)


def provider_attempt_limit_policy(job, *, now):
    """A proven provider verification limit is not another wrong-OTP count.

    No cooldown, resend, deadline extension, entitlement or financial change.
    Only the qualified TV negative-fact committer opts into this policy.
    """
    attempts = job.get("attempts", {})
    if (type(attempts) is not dict
            or type(attempts.get("verify_otp", 0)) is not int
            or attempts.get("verify_otp", 0) < 0):
        raise ValueError("invalid_attempt_limit_policy_input")
    note = ("MyJio reported its OTP verification-attempt limit. Automatic Submit "
        "and Resend are stopped; owner review is required. No unlock time is known.")
    fields = {"state": "manual_review", "failure_code": "provider_otp_attempts_exceeded",
        "failure_message": note, "updated_at": now, "otp_idle_cleanup_pending": True,
        "attempts.verify_otp": attempts.get("verify_otp", 0) + 1}
    unset = dict.fromkeys(("otp_ciphertext", "otp_expires_at", "otp_submit_started_at",
        "otp_verify_submit_started_at", "otp_verify_input_completed_at", "lease_owner", "lease_until",
        "next_attempt_at", "resend_available_at", *OTP_CORRECTION_PHASE_FIELDS), "")
    return OtpOutcomePolicy("manual_review", fields, unset, note)


def pre_submit_limit_policy(job, *, now):
    """An observed lockout is not evidence that this OTP was submitted.

    Keep input timestamps/history and physical-fence ownership untouched. This
    review queues no automatic cleanup, counts no attempt and authorizes no key.
    """
    original = provider_attempt_limit_policy(job, now=now)
    fields = {name: value for name, value in original.fields.items()
        if name not in {"attempts.verify_otp", "otp_idle_cleanup_pending"}}
    note = ("MyJio's OTP attempt-limit screen was observed before a confirmed Submit. "
        "No new Submit or Resend is authorized; owner review and a safe UI handoff are required.")
    fields["failure_message"] = note
    preserve = {"otp_submit_started_at", "otp_verify_submit_started_at", "otp_verify_input_completed_at"}
    unset = {name: value for name, value in original.unset.items() if name not in preserve}
    return OtpOutcomePolicy("manual_review", fields, unset, note)
