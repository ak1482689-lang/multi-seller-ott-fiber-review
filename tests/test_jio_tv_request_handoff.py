"""Pure handoff contracts, applied only to synthetic in-memory jobs."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from importlib import import_module

import mongomock
import pytest

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal


NOW = datetime(2026, 10, 31, 1, 0, tzinfo=timezone.utc)
MOBILE = "synthetic-encrypted-handoff-mobile"


def api():
    return import_module("workers.jio_tv_request_handoff")


def setup():
    db = mongomock.MongoClient(tz_aware=True).db
    db.jobs.insert_one({"_id": "synthetic-handoff", "order_id": "synthetic-order",
        "state": "ready_request_otp", "number_backend": "tv", "otp_generation": 2,
        "mobile_ciphertext": MOBILE, "cycle_number": 0, "job_kind": "activation",
        "lease_owner": "worker-A", "assigned_device_id": "device-A", "device_fencing_token": 7,
        "lease_until": NOW + timedelta(hours=1), "customer_input_remaining_seconds": 120,
        "attempts": {"request_otp": 1}, "prompt_generation": 2, "payment_status": "paid",
        "audit": [{"state": "ready_request_otp", "note": "Synthetic paid order", "at": NOW}]})
    db.leases.insert_one({"_id": "device-A", "owner": "worker-A", "fencing_token": 7,
        "lease_until": NOW + timedelta(hours=1)})
    gate = TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: NOW)
    current = TvActionScope.from_job(db.jobs.find_one())
    gate.perform(current, "generate_otp", lambda: True)
    gate.confirm_otp_request(current, observed_at=NOW - timedelta(seconds=1), before_confirm=lambda: True)
    return db, gate.otp_request_evidence(current)


def test_accepted_request_uses_original_time_and_existing_identity_without_sending():
    db, evidence = setup()
    before = db.jobs.find_one()
    plan = api().plan_request_handoff(before, evidence, now=NOW + timedelta(seconds=20))
    assert db.jobs.find_one() == before  # planner itself performs no DB write
    assert MOBILE not in repr(plan) and "synthetic-order" not in repr(plan)
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 1
    job = db.jobs.find_one()
    assert job["state"] == "awaiting_customer_otp" and job["otp_generation"] == 3
    assert job["attempts"] == {"request_otp": 2} and job["otp_request_confirmed"] is True
    assert job["customer_action_deadline_at"] == NOW + timedelta(seconds=119)
    assert job["otp_expires_at"] == NOW + timedelta(seconds=119)
    assert job["tv_otp_requested_at"] == NOW - timedelta(seconds=1)
    assert job["tv_otp_request_recorded_at"] == NOW
    assert job["tv_otp_request_intent_id"] == evidence._intent_id
    assert job["prompt_generation"] == 2 and job["payment_status"] == "paid"
    assert job["order_id"] == "synthetic-order" and job["mobile_ciphertext"] == MOBILE
    assert job["audit"][0] == before["audit"][0] and len(job["audit"]) == 2
    assert "lease_owner" not in job and "lease_until" not in job
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 0
    assert db.jobs.find_one()["attempts"] == {"request_otp": 2}


def test_saved_deadline_is_not_rebased_even_after_long_queue_recovery():
    db, evidence = setup()
    deadline = NOW + timedelta(seconds=75)
    db.jobs.update_one({}, {"$set": {"customer_action_deadline_at": deadline}})
    plan = api().plan_request_handoff(db.jobs.find_one(), evidence, now=NOW + timedelta(seconds=40))
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 1
    assert db.jobs.find_one()["customer_action_deadline_at"] == deadline


@pytest.mark.parametrize("elapsed", [119, 120, 1200])
def test_late_evidence_goes_to_review_not_a_new_customer_window(elapsed):
    db, evidence = setup()
    plan = api().plan_request_handoff(db.jobs.find_one(), evidence, now=NOW + timedelta(seconds=elapsed))
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 1
    job = db.jobs.find_one()
    assert job["state"] == "manual_review" and job["failure_code"] == "customer_action_timeout"
    assert job["otp_idle_cleanup_pending"] is True and "otp_expires_at" not in job
    assert job["prompt_generation"] == 2 and job["customer_action_deadline_at"] == NOW + timedelta(seconds=119)


@pytest.mark.parametrize("patch", [
    {"state": "completed"}, {"number_backend": "adb"}, {"number_backend": ["tv"]},
    {"lease_until": NOW}, {"customer_cancelled_at": NOW}, {"customer_cancelled_at": None},
    {"customer_cancel_refund_pending": True}, {"myjio_verified_at": NOW}, {"otp_received_at": NOW},
    {"customer_input_remaining_seconds": True}, {"customer_input_remaining_seconds": 901},
    {"customer_input_remaining_seconds": -1}, {"customer_action_deadline_at": "not-a-date"},
    {"attempts": {"request_otp": True}}, {"attempts": []},
])
def test_invalid_or_advanced_job_cannot_plan_a_customer_prompt(patch):
    db, evidence = setup()
    job = {**db.jobs.find_one(), **patch}
    with pytest.raises(api().TvHandoffError):
        api().plan_request_handoff(job, evidence, now=NOW)


@pytest.mark.parametrize("patch", [
    {"_intent_id": "unrelated-intent"}, {"recorded_at": NOW + timedelta(seconds=1)},
    {"observed_at": NOW + timedelta(seconds=1)}, {"observed_at": NOW - timedelta(seconds=3)},
    {"observed_at": NOW.replace(tzinfo=None)},
])
def test_wrong_revision_or_unordered_evidence_is_not_authority(patch):
    db, evidence = setup()
    with pytest.raises(api().TvHandoffError):
        api().plan_request_handoff(db.jobs.find_one(), replace(evidence, **patch), now=NOW)


@pytest.mark.parametrize("patch", [
    {"state": "cancelled"}, {"number_backend": ["tv"]}, {"otp_generation": 3},
    {"otp_expiry_requeues": 1}, {"mobile_ciphertext": "different-encrypted-mobile"},
    {"device_fencing_token": 8}, {"lease_owner": "worker-B"}, {"lease_until": NOW},
    {"customer_input_remaining_seconds": 90}, {"customer_action_deadline_at": NOW},
    {"customer_cancelled_at": NOW}, {"customer_cancel_refund_pending": True},
    {"myjio_verified_at": NOW}, {"attempts": {"request_otp": 2}},
])
def test_delayed_cas_cannot_overwrite_concurrent_revision_or_budget(patch):
    db, evidence = setup()
    plan = api().plan_request_handoff(db.jobs.find_one(), evidence, now=NOW)
    db.jobs.update_one({}, {"$set": patch})
    before = db.jobs.find_one()
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 0
    assert db.jobs.find_one() == before


def test_existing_deadline_and_old_correction_data_clear_without_losing_prompt_dedup():
    db, evidence = setup()
    db.jobs.update_one({}, {"$set": {"otp_ciphertext": "old-encrypted-otp-value",
        "otp_request_warning": "old-warning", "otp_retry_reason": "incorrect_otp",
        "failure_code": "old-transient", "failure_message": "old transient message",
        "otp_correction_generation": 2, "otp_input_clear_pending": True}})
    plan = api().plan_request_handoff(db.jobs.find_one(), evidence, now=NOW)
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 1
    job = db.jobs.find_one()
    for name in ("otp_ciphertext", "otp_request_warning", "otp_retry_reason", "failure_code",
                 "failure_message", "otp_correction_generation", "otp_input_clear_pending"):
        assert name not in job
    assert job["prompt_generation"] == 2


def test_caller_mutation_cannot_retarget_the_original_attempt_snapshot():
    db, evidence = setup()
    snapshot = db.jobs.find_one()
    plan = api().plan_request_handoff(snapshot, evidence, now=NOW)
    snapshot["attempts"]["request_otp"] = 2
    db.jobs.update_one({}, {"$set": {"attempts.request_otp": 2}})
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 0
    assert db.jobs.find_one()["state"] == "ready_request_otp"


def test_old_request_fact_cannot_move_to_a_different_assigned_device():
    db, evidence = setup()
    job = {**db.jobs.find_one(), "assigned_device_id": "device-B"}
    with pytest.raises(api().TvHandoffError):
        api().plan_request_handoff(job, evidence, now=NOW)


@pytest.mark.parametrize("original,replacement", [(1, 1.0), (1, True), (0, 0.0), (0, False)])
def test_nested_request_counter_type_change_cannot_match_old_cas(original, replacement):
    db, evidence = setup()
    db.jobs.update_one({}, {"$set": {"attempts.request_otp": original}})
    plan = api().plan_request_handoff(db.jobs.find_one(), evidence, now=NOW)
    db.jobs.update_one({}, {"$set": {"attempts.request_otp": replacement}})
    before = db.jobs.find_one()
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 0
    assert db.jobs.find_one() == before


def test_absent_request_counter_still_commits_once_from_default_zero():
    db, evidence = setup()
    db.jobs.update_one({}, {"$unset": {"attempts.request_otp": ""}})
    plan = api().plan_request_handoff(db.jobs.find_one(), evidence, now=NOW)
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 1
    assert db.jobs.find_one()["attempts"] == {"request_otp": 1}
    assert db.jobs.update_one(plan.query, plan.update).matched_count == 0
