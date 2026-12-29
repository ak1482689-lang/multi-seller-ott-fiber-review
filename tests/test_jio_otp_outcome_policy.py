"""Characterize extracted Phone/Web queue effects using synthetic Mongo jobs.

These cover existing behavior, not a new-feature RED: changing a hold/review
boundary, adopting an unbound correction, dropping cleanup, or automatically
requesting another OTP must change an independently asserted persisted result.
"""
from copy import deepcopy
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import mongomock
import pytest

from workers import jio_stb_worker
from workers.jio_otp_outcome_policy import rejection_policy, resend_wait_policy


NOW = datetime(2026, 10, 29, 12, 0, 0, 123000, tzinfo=timezone.utc)
MISSING = object()
CORRECTION_FIELDS = {
    "otp_correction_ciphertext", "otp_correction_event_key",
    "otp_correction_generation", "otp_correction_mobile_ciphertext",
    "otp_correction_received_at",
}
CORRECTION_PHASE_FIELDS = CORRECTION_FIELDS | {
    "otp_correction_requires_clear", "otp_rejection_event_key",
    "otp_rejection_generation", "otp_rejection_detected_at",
    "otp_input_clear_pending",
}
REJECTION_CLEANUP = CORRECTION_FIELDS | {
    "otp_ciphertext", "otp_verify_submit_started_at",
    "otp_verify_input_completed_at", "lease_owner", "lease_until",
    "next_attempt_at",
}


class DatetimeMeta(type):
    def __instancecheck__(cls, value):
        return isinstance(value, datetime)


class FixedDatetime(datetime, metaclass=DatetimeMeta):
    @classmethod
    def now(cls, tz=None):
        return NOW if tz is not None else NOW.replace(tzinfo=None)


@pytest.fixture(autouse=True)
def fixed_worker_clock(monkeypatch):
    # Only the worker's clock is replaced; Mongo's BSON date handling stays real.
    monkeypatch.setattr(jio_stb_worker, "datetime", FixedDatetime)


@pytest.fixture(params=[None, "adb", "web"], ids=["legacy-phone", "phone", "web"])
def backend_fields(request):
    return {} if request.param is None else {"number_backend": request.param}


def job(**fields):
    return {
        "_id": "local-otp-policy", "state": "ready_verify_otp",
        "created_at": NOW - timedelta(minutes=10), "updated_at": NOW - timedelta(minutes=1),
        "lease_owner": "local-policy-worker", "lease_until": NOW + timedelta(minutes=5),
        "device_fencing_token": 9, "otp_generation": 3,
        "mobile_ciphertext": "synthetic-mobile-ciphertext",
        "otp_ciphertext": "synthetic-rejected-ciphertext", "otp_request_confirmed": True,
        "otp_expires_at": NOW + timedelta(minutes=5),
        "customer_action_deadline_at": NOW + timedelta(minutes=5),
        "job_expires_at": NOW + timedelta(minutes=10),
        "otp_received_at": NOW - timedelta(minutes=1),
        "otp_accepted_at": NOW - timedelta(minutes=1),
        "otp_submit_started_at": NOW - timedelta(minutes=2),
        "otp_verify_submit_started_at": NOW - timedelta(seconds=10),
        "otp_verify_input_completed_at": NOW - timedelta(seconds=9),
        "next_attempt_at": NOW - timedelta(seconds=1),
        "invalid_otp_entries": 0, "invalid_otp_entries_total": 0,
        "attempts": {"verify_otp": 0, "request_otp": 1}, "audit": [],
        **fields,
    }


def correction(**fields):
    return {
        "otp_correction_ciphertext": "synthetic-correction-ciphertext",
        "otp_correction_event_key": "3:2", "otp_correction_generation": 3,
        "otp_correction_mobile_ciphertext": "synthetic-mobile-ciphertext",
        "otp_correction_received_at": NOW - timedelta(seconds=20),
        **fields,
    }


def rejected_job(**fields):
    return job(**{
        "invalid_otp_entries": 1, "invalid_otp_entries_total": 1,
        "otp_rejection_event_key": "3:2", "otp_rejection_generation": 3,
        "otp_rejection_detected_at": NOW - timedelta(seconds=30),
        "otp_input_clear_pending": True, **fields,
    })


def forbidden_external_action(*_args, **_kwargs):
    raise AssertionError("Queue-only policy must not request, decrypt, or enter an OTP")


def worker_with(document, *, experimental=False):
    worker = object.__new__(jio_stb_worker.JioWorker)
    worker.config = SimpleNamespace(
        worker_id="local-policy-worker", device_id="local-policy-device",
        experimental_fast_mode=experimental, dry_run=False,
    )
    worker.jobs = mongomock.MongoClient(tz_aware=True).db.jobs
    worker.jobs.insert_one(deepcopy(document))
    # These are external ports, not the state transition being tested.
    worker.heartbeat = lambda *_args, **_kwargs: None
    worker.request_otp = forbidden_external_action
    worker.verify_otp = forbidden_external_action
    worker.decrypt = forbidden_external_action
    return worker


def stored(worker):
    return worker.jobs.find_one({"_id": "local-otp-policy"})


def assert_policy_matches_worker(before, policy, actual):
    """Also verify every policy field/unset reaches real worker persistence.

    Literal assertions at each call site establish the behavior independently;
    this comparison catches consumer wiring drift, including overlooked fields.
    """
    expected_jobs = mongomock.MongoClient(tz_aware=True).db.expected
    expected_jobs.insert_one(deepcopy(before))
    expected_jobs.update_one({"_id": before["_id"]}, {
        "$set": policy.fields, "$unset": policy.unset,
        "$push": {"audit": {"state": policy.state, "note": policy.note, "at": NOW}},
    })
    assert actual == expected_jobs.find_one({"_id": before["_id"]})


@pytest.mark.parametrize(("previous", "hold_count", "expected"), [
    (0, None, "awaiting_customer_otp"), (2, None, "awaiting_customer_otp"),
    (3, None, "otp_retry_hold"), (4, 1, "awaiting_customer_otp"),
    (5, 1, "manual_review"),
])
def test_real_worker_preserves_first_fourth_fifth_sixth_rejection_effects(
    backend_fields, previous, hold_count, expected,
):
    document = job(**backend_fields, invalid_otp_entries=previous,
                   invalid_otp_entries_total=previous, otp_expiry_requeues=1)
    if hold_count is not None:
        document["otp_hold_count"] = hold_count
    worker = worker_with(document)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == expected
    assert actual["invalid_otp_entries"] == previous + 1
    assert actual["invalid_otp_entries_total"] == previous + 1
    assert actual["attempts"] == {"verify_otp": 1, "request_otp": 1}
    assert actual["otp_generation"] == 3 and actual["otp_expiry_requeues"] == 1
    assert actual["otp_expires_at"] == NOW + timedelta(minutes=5)
    assert actual["customer_action_deadline_at"] == NOW + timedelta(minutes=5)
    assert actual["otp_received_at"] == NOW - timedelta(minutes=1)
    assert actual["otp_accepted_at"] == NOW - timedelta(minutes=1)
    assert not REJECTION_CLEANUP.intersection(actual)
    assert len(actual["audit"]) == 1 and actual["audit"][0]["state"] == expected
    if expected == "otp_retry_hold":
        assert actual["otp_hold_count"] == 1
        assert actual["otp_hold_started_at"] == NOW
        assert actual["otp_hold_until"] == NOW + timedelta(minutes=30)
        assert actual["job_expires_at"] == NOW + timedelta(minutes=35)
        assert actual["failure_code"] == "customer_otp_retry_hold"
        assert "otp_correction_requires_clear" not in actual
    elif expected == "manual_review":
        assert actual["failure_code"] == "customer_otp_retry_limit"
        assert actual["otp_hold_count"] == 1
        assert "otp_correction_requires_clear" not in actual
    else:
        assert actual["otp_retry_reason"] == "incorrect_otp"
        assert actual["prompt_generation"] == 2
        assert actual["otp_correction_requires_clear"] is True
        assert "otp_input_clear_pending" not in actual
    assert_policy_matches_worker(before, policy, actual)


@pytest.mark.parametrize("malformed", [-1, True, False, 0.0, "0", [], {}])
def test_malformed_lifetime_counter_goes_to_review_without_resetting_it(backend_fields, malformed):
    document = job(**backend_fields, invalid_otp_entries_total=malformed)
    worker = worker_with(document)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == "manual_review"
    assert actual["invalid_otp_entries_total"] == 7
    assert actual["invalid_otp_entries"] == 1
    assert actual["attempts"]["verify_otp"] == 1
    assert "otp_ciphertext" not in actual and "lease_owner" not in actual
    assert_policy_matches_worker(before, policy, actual)


@pytest.mark.parametrize("malformed", [-1, True, False, 0.0, "0", [], {}])
def test_malformed_hold_counter_cannot_grant_a_new_hold(backend_fields, malformed):
    document = job(**backend_fields, invalid_otp_entries_total=3, otp_hold_count=malformed)
    worker = worker_with(document)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == "awaiting_customer_otp"
    assert actual["invalid_otp_entries_total"] == 4
    assert actual["otp_hold_count"] == malformed
    assert "otp_hold_until" not in actual and "otp_hold_started_at" not in actual
    assert_policy_matches_worker(before, policy, actual)


def test_legacy_counter_fallback_is_preserved_without_a_lifetime_field(backend_fields):
    document = job(**backend_fields, invalid_otp_entries=3)
    document.pop("invalid_otp_entries_total")
    worker = worker_with(document)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == "otp_retry_hold"
    assert actual["invalid_otp_entries"] == actual["invalid_otp_entries_total"] == 4


def test_only_matching_saved_rejection_event_promotes_queued_correction(backend_fields):
    document = rejected_job(**backend_fields)
    document.update(correction())
    worker = worker_with(document)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == "ready_verify_otp"
    assert actual["otp_ciphertext"] == "synthetic-correction-ciphertext"
    assert actual["otp_received_at"] == NOW - timedelta(seconds=20)
    assert actual["invalid_otp_entries_total"] == 2
    assert actual["attempts"]["verify_otp"] == 1
    assert actual["otp_correction_requires_clear"] is True
    assert actual["otp_input_clear_pending"] is False
    assert not (CORRECTION_FIELDS | {"otp_rejection_event_key", "otp_rejection_generation",
        "otp_rejection_detected_at", "otp_verify_submit_started_at",
        "otp_verify_input_completed_at", "lease_owner", "lease_until"}).intersection(actual)
    assert "synthetic-correction-ciphertext" not in repr(actual["audit"])
    assert_policy_matches_worker(before, policy, actual)


@pytest.mark.parametrize("changed", [
    {"otp_rejection_event_key": MISSING}, {"otp_rejection_event_key": None},
    {"otp_rejection_event_key": "3:1"},
    {"otp_rejection_generation": True}, {"otp_input_clear_pending": False},
    {"otp_correction_event_key": "3:1"}, {"otp_correction_generation": True},
    {"otp_correction_mobile_ciphertext": "synthetic-other-mobile"},
    {"otp_correction_received_at": None},
    {"otp_correction_received_at": NOW + timedelta(seconds=1)},
    {"otp_request_confirmed": 1}, {"job_expires_at": NOW},
])
def test_unbound_or_untimely_sidecar_is_not_adopted(backend_fields, changed):
    document = rejected_job(**backend_fields)
    document.update(correction())
    for field, value in changed.items():
        if value is MISSING:
            document.pop(field, None)
        else:
            document[field] = value
    worker = worker_with(document)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == "awaiting_customer_otp"
    assert actual["invalid_otp_entries_total"] == 2
    assert actual["otp_correction_requires_clear"] is True
    assert "otp_ciphertext" not in actual
    assert not CORRECTION_FIELDS.intersection(actual)
    assert_policy_matches_worker(before, policy, actual)


@pytest.mark.parametrize(("previous", "hold_count", "expected"), [
    (3, 0, "otp_retry_hold"), (5, 1, "manual_review"),
])
def test_hold_and_review_take_precedence_over_a_valid_queued_correction(
    backend_fields, previous, hold_count, expected,
):
    document = rejected_job(**backend_fields, invalid_otp_entries=previous,
        invalid_otp_entries_total=previous, otp_hold_count=hold_count,
        otp_rejection_event_key=f"3:{previous + 1}")
    document.update(correction(otp_correction_event_key=f"3:{previous + 1}"))
    worker = worker_with(document)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == expected
    assert actual["invalid_otp_entries_total"] == previous + 1
    assert actual["attempts"]["verify_otp"] == 1
    assert "otp_ciphertext" not in actual and "otp_correction_requires_clear" not in actual
    assert not CORRECTION_FIELDS.intersection(actual)
    assert_policy_matches_worker(before, policy, actual)


@pytest.mark.parametrize(("offset", "expected"), [
    (-1, "ready_verify_otp"), (0, "ready_verify_otp"), (1, "awaiting_customer_otp"),
])
def test_saved_receipt_at_deadline_remains_eligible_after_window_elapsed(backend_fields, offset, expected):
    deadline = NOW - timedelta(seconds=10)
    document = rejected_job(**backend_fields)
    document.update(otp_expires_at=deadline, customer_action_deadline_at=deadline)
    document.update(correction(otp_correction_received_at=deadline + timedelta(seconds=offset)))
    worker = worker_with(document)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == expected
    assert actual["otp_generation"] == 3
    assert actual["otp_expires_at"] == deadline
    assert (actual.get("otp_ciphertext") == "synthetic-correction-ciphertext") is (offset <= 0)
    assert_policy_matches_worker(before, policy, actual)


def test_naive_saved_dates_normalize_as_utc_without_extending_the_window():
    document = rejected_job()
    deadline = (NOW - timedelta(seconds=10)).replace(tzinfo=None)
    document.update(otp_expires_at=deadline, customer_action_deadline_at=deadline,
                    job_expires_at=(NOW + timedelta(minutes=2)).replace(tzinfo=None))
    document.update(correction(otp_correction_received_at=deadline))
    before = deepcopy(document)

    policy = rejection_policy(document, now=NOW)

    assert policy.state == "ready_verify_otp" and policy.timely_correction is True
    assert policy.fields["otp_received_at"] == deadline.replace(tzinfo=timezone.utc)
    assert policy.job_expires_at == NOW + timedelta(minutes=2)
    assert "otp_expires_at" not in policy.fields
    assert document == before


def test_correction_arriving_at_first_cas_is_promoted_without_double_counting(backend_fields):
    document = rejected_job(**backend_fields)
    worker = worker_with(document)
    real_update = worker.jobs.update_one
    arrived = False

    def concurrent_update(selector, patch, **kwargs):
        nonlocal arrived
        if not arrived and patch.get("$set", {}).get("state") == "awaiting_customer_otp":
            arrived = True
            real_update({"_id": document["_id"]}, {"$set": correction()})
        return real_update(selector, patch, **kwargs)

    worker.jobs.update_one = concurrent_update
    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert actual["state"] == "ready_verify_otp"
    assert actual["otp_ciphertext"] == "synthetic-correction-ciphertext"
    assert actual["invalid_otp_entries"] == actual["invalid_otp_entries_total"] == 2
    assert actual["attempts"]["verify_otp"] == 1 and len(actual["audit"]) == 1
    assert actual["otp_correction_requires_clear"] is True
    assert "lease_owner" not in actual and not CORRECTION_FIELDS.intersection(actual)
    # The stale callback cannot count or audit this same rejection again.
    worker.requeue_rejected_customer_otp(document)
    assert stored(worker) == actual


def test_continuous_correction_races_stop_after_four_losses_without_erasing_slot(backend_fields):
    document = rejected_job(**backend_fields)
    worker = worker_with(document)
    real_update = worker.jobs.update_one
    races = 0

    def concurrent_update(selector, patch, **kwargs):
        nonlocal races
        races += 1
        real_update({"_id": document["_id"]}, {"$set": correction(
            otp_correction_ciphertext=f"synthetic-correction-{races}")})
        return real_update(selector, patch, **kwargs)

    worker.jobs.update_one = concurrent_update
    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert races == 4
    assert actual["state"] == "ready_verify_otp"
    assert actual["otp_ciphertext"] == "synthetic-rejected-ciphertext"
    assert actual["otp_correction_ciphertext"] == "synthetic-correction-4"
    assert actual["invalid_otp_entries_total"] == 1
    assert actual["attempts"]["verify_otp"] == 0 and actual["audit"] == []
    assert actual["lease_owner"] == "local-policy-worker"


@pytest.mark.parametrize("counter", [MISSING, 0, None, 1, True, "0", -1, 0.0],
                         ids=["missing", "zero", "null", "used", "bool", "string", "negative", "float"])
@pytest.mark.parametrize("elapsed", [False, True], ids=["open-deadline", "at-deadline"])
def test_explicit_expiry_preserves_resend_quota_and_requires_idle_cleanup(
    backend_fields, counter, elapsed,
):
    document = rejected_job(**backend_fields)
    document.update(correction())
    document.update(otp_correction_requires_clear=True, invalid_otp_entries_total=4,
                    otp_hold_count=1, customer_action_deadline_at=NOW if elapsed else NOW + timedelta(minutes=1))
    if counter is not MISSING:
        document["otp_expiry_requeues"] = counter
    worker = worker_with(document)
    before = stored(worker)
    policy = resend_wait_policy(before, now=NOW, failure_code="synthetic_expired", note="Synthetic expiry.")

    worker.wait_for_customer_resend(document, failure_code="synthetic_expired", note="Synthetic expiry.")
    actual = stored(worker)

    used = counter is not MISSING and (type(counter) is not int or counter != 0)
    assert actual["state"] == ("manual_review" if elapsed or used else "awaiting_customer_resend")
    assert actual["failure_code"] == (
        "customer_action_timeout" if elapsed else "customer_otp_timeout" if used else "synthetic_expired")
    assert actual["otp_idle_cleanup_pending"] is True
    assert actual["resend_available_at"] == NOW
    assert actual["customer_action_deadline_at"] == before["customer_action_deadline_at"]
    assert actual["otp_generation"] == 3 and actual["otp_request_confirmed"] is True
    assert actual["invalid_otp_entries_total"] == 4 and actual["otp_hold_count"] == 1
    assert actual["otp_accepted_at"] == NOW - timedelta(minutes=1)
    assert actual["otp_received_at"] == NOW - timedelta(minutes=1)
    assert actual["attempts"] == {"verify_otp": 0, "request_otp": 1}
    assert ("otp_expiry_requeues" in actual) is (counter is not MISSING)
    if counter is not MISSING:
        assert actual["otp_expiry_requeues"] == counter
    assert not (CORRECTION_PHASE_FIELDS | REJECTION_CLEANUP | {
        "otp_expires_at", "otp_submit_started_at"}).intersection(actual)
    assert len(actual["audit"]) == 1
    assert_policy_matches_worker(before, policy, actual)


def test_resend_wait_does_not_invent_a_missing_deadline_or_truncate_audit_note(backend_fields):
    document = job(**backend_fields)
    document.pop("customer_action_deadline_at")
    worker = worker_with(document)
    note = "Synthetic expiry detail. " * 25
    before = stored(worker)
    policy = resend_wait_policy(before, now=NOW, failure_code="synthetic_expired", note=note)

    worker.wait_for_customer_resend(document, failure_code="synthetic_expired", note=note)
    actual = stored(worker)

    assert actual["state"] == "awaiting_customer_resend"
    assert "customer_action_deadline_at" not in actual
    assert actual["failure_message"] == note[:300]
    assert actual["audit"][0]["note"] == note
    assert_policy_matches_worker(before, policy, actual)


@pytest.mark.parametrize("experimental", [False, True])
def test_legacy_clear_pending_field_is_only_added_when_required(experimental):
    document = job()
    worker = worker_with(document, experimental=experimental)
    before = stored(worker)
    policy = rejection_policy(before, now=NOW, experimental_fast_mode=experimental)

    worker.requeue_rejected_customer_otp(document)
    actual = stored(worker)

    assert ("otp_input_clear_pending" in actual) is experimental
    if experimental:
        assert actual["otp_input_clear_pending"] is False
    assert actual["otp_correction_requires_clear"] is True
    assert_policy_matches_worker(before, policy, actual)


def test_policy_results_are_frozen_secret_private_and_leave_input_unchanged():
    document = rejected_job()
    document.update(correction())
    before = deepcopy(document)
    policies = [rejection_policy(document, now=NOW), resend_wait_policy(
        document, now=NOW, failure_code="synthetic_expired", note="Synthetic expiry.")]

    assert document == before
    for policy in policies:
        with pytest.raises(FrozenInstanceError):
            policy.state = "ready_request_otp"
        assert "synthetic-rejected-ciphertext" not in repr(policy)
        assert "synthetic-correction-ciphertext" not in repr(policy)
        assert "synthetic-mobile-ciphertext" not in repr(policy)
