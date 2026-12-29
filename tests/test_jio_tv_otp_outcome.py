"""Exact negative TV evidence -> existing queue; entirely synthetic/offline."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from datetime import timedelta
from importlib import import_module
import json
from threading import Barrier, Lock

from bson import Int64
from pymongo.errors import AutoReconnect
import pytest

from tests.test_jio_tv_input_journal import db, NOW, MOBILE, OTP
from tests.test_jio_tv_request_flow import env as request_env
from tests.test_jio_tv_verify_flow import env as flow_env, make as make_flow
from tests.test_jio_otp_hold_worker import job as legacy_job, worker_with
from workers.jio_tv_input_journal import TvActionScope, TvJournalError


@pytest.fixture
def env(flow_env):
    database, device, _, _, _ = flow_env
    device.result = "otp_rejected"
    device.make(database).replace(after=device.now)
    assert device.verifier(database).verify(after=device.now).state == "otp_rejected"
    return flow_env


def api():
    return import_module("workers.jio_tv_otp_outcome")


def make(env, *, guard=lambda: True):
    _, device, journal, _, _ = env
    return api().TvOtpOutcomeCommitter(journal, guard=guard,
        clock=lambda: NOW + timedelta(seconds=device.now - 100))


def commit(env, **options):
    return make(env, **options).commit(env[3])


def queued(database, device):
    return {"otp_rejection_event_key": "3:1", "otp_rejection_generation": 3,
        "otp_rejection_detected_at": NOW, "otp_input_clear_pending": True,
        "otp_correction_event_key": "3:1", "otp_correction_generation": 3,
        "otp_correction_mobile_ciphertext": MOBILE,
        "otp_correction_ciphertext": "synthetic-one-slot-correction-ciphertext",
        "otp_correction_received_at": NOW + timedelta(seconds=device.now - 100)}


def test_shared_policy_retains_existing_hold_threshold_and_legacy_queue_behavior():
    policy = import_module("workers.jio_otp_outcome_policy")
    decision = policy.rejection_policy(legacy_job(invalid_otp_entries_total=3), now=NOW)
    assert decision.state == "otp_retry_hold"
    assert decision.fields["invalid_otp_entries_total"] == 4
    assert decision.fields["otp_hold_until"] == NOW + timedelta(minutes=30)
    worker = worker_with(legacy_job(invalid_otp_entries_total=3))
    worker.requeue_rejected_customer_otp(worker.jobs.find_one())
    assert worker.jobs.find_one()["state"] == "otp_retry_hold"
    assert worker.jobs.find_one()["invalid_otp_entries_total"] == 4


def test_strict_negative_evidence_is_factual_immutable_and_private(env):
    database, device, journal, current, _ = env
    before = database.jobs.find_one()
    evidence = journal.negative_otp_evidence(current)
    assert evidence.outcome == "otp_rejected"
    assert evidence._qualification_id == evidence._request._qualification_id == "qualification-A"
    assert evidence._request.recorded_at <= evidence.observed_at <= evidence.recorded_at
    assert database.jobs.find_one() == before
    with pytest.raises(FrozenInstanceError):
        evidence.outcome = "otp_expired"
    assert "qualification-A" not in repr(evidence) and MOBILE not in repr(evidence)


def test_rejection_counts_once_and_preserves_challenge_without_input_or_new_order(env):
    database, device, _, _, _ = env
    before = database.jobs.find_one()
    counts = len(device.keys), device.phone_device.executions
    result = commit(env)
    assert (result.state, result.outcome) == ("applied", "otp_rejected")
    current = database.jobs.find_one()
    assert current["state"] == "awaiting_customer_otp" and current["otp_retry_reason"] == "incorrect_otp"
    assert current["invalid_otp_entries_total"] == current["invalid_otp_entries"] == 1
    assert current["attempts"] == {"request_otp": 1, "verify_otp": 1}
    assert "otp_ciphertext" not in current and "lease_owner" not in current
    for field in ("otp_generation", "otp_expiry_requeues", "mobile_ciphertext", "customer_action_deadline_at",
                  "otp_expires_at", "tv_otp_request_intent_id", "customer_actions_closed_at"):
        assert current.get(field) == before.get(field)
    assert len(current["audit"]) == len(before["audit"]) + 1 and database.jobs.count_documents({}) == 1
    assert counts == (len(device.keys), device.phone_device.executions)
    assert database.intents.count_documents({"action": "resend_otp"}) == 0
    marker = current["tv_otp_outcome"]
    assert marker["outcome"] == "otp_rejected" and marker["queue_state"] == "awaiting_customer_otp"
    assert all(private not in json.dumps(marker, default=str) for private in (MOBILE, OTP, "654320", "9000100022"))
    assert commit(env).state == "already_applied" and database.jobs.find_one() == current


@pytest.mark.parametrize("previous,hold,state", [(3, 0, "otp_retry_hold"), (5, 1, "manual_review")])
def test_same_existing_hold_and_review_policy_is_reused(env, previous, hold, state):
    database = env[0]
    database.jobs.update_one({}, {"$set": {"invalid_otp_entries_total": previous,
        "invalid_otp_entries": previous, "otp_hold_count": hold}})
    assert commit(env).state == "applied"
    current = database.jobs.find_one()
    assert current["state"] == state and current["invalid_otp_entries_total"] == previous + 1
    if state == "otp_retry_hold":
        assert current["otp_hold_until"] - current["otp_hold_started_at"] == timedelta(minutes=30)


def test_existing_valid_one_slot_correction_is_consumed_without_new_challenge(env):
    database, device, _, _, _ = env
    database.jobs.update_one({}, {"$set": queued(database, device)})
    assert commit(env).state == "applied"
    current = database.jobs.find_one()
    assert current["state"] == "ready_verify_otp"
    assert current["otp_ciphertext"] == "synthetic-one-slot-correction-ciphertext"
    assert current["otp_generation"] == 3 and current["invalid_otp_entries_total"] == 1
    assert current["otp_correction_requires_clear"] is True
    assert current["otp_input_clear_pending"] is False and "lease_owner" not in current
    assert commit(env).state == "already_applied"


def test_unannounced_sidecar_is_not_adopted_by_inventing_a_rejection_event(env):
    database, device, _, _, _ = env
    sidecar = queued(database, device)
    sidecar = {name: value for name, value in sidecar.items() if name.startswith("otp_correction_")}
    database.jobs.update_one({}, {"$set": sidecar})
    commit(env)
    current = database.jobs.find_one()
    assert current["state"] == "awaiting_customer_otp" and "otp_ciphertext" not in current


def test_correction_arriving_during_cas_is_reread_not_erased(env, monkeypatch):
    database, device, _, _, _ = env
    original = type(database.jobs).find_one_and_update
    attempts = []
    def arriving(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and "tv_otp_outcome" in update.get("$set", {}):
            attempts.append(1)
            if len(attempts) == 1:
                collection.update_one({}, {"$set": queued(database, device)})
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", arriving)
    assert commit(env).state == "applied" and len(attempts) == 2
    current = database.jobs.find_one()
    assert current["state"] == "ready_verify_otp" and current["invalid_otp_entries_total"] == 1
    assert current["otp_ciphertext"] == "synthetic-one-slot-correction-ciphertext"


@pytest.mark.parametrize("expired_window,state", [(False, "awaiting_customer_resend"), (True, "manual_review")])
def test_explicit_expiry_parks_without_automatic_resend_or_rejection_count(env, expired_window, state):
    database, device, _, _, _ = env
    database.intents.update_one({"action": "submit_otp"}, {"$set": {"provider_outcome": "otp_expired"}})
    if expired_window:
        device.now += 130
    result = commit(env)
    current = database.jobs.find_one()
    assert result.outcome == "otp_expired" and current["state"] == state
    assert current["otp_idle_cleanup_pending"] is True
    assert current.get("invalid_otp_entries_total", 0) == 0
    assert "otp_ciphertext" not in current and "otp_expires_at" not in current
    assert database.intents.count_documents({"action": "resend_otp"}) == 0


@pytest.mark.parametrize("patch", [
    {"customer_cancel_refund_pending": True}, {"customer_cancelled_at": NOW},
    {"tv_qualification_id": "qualification-B"}, {"tv_otp_request_qualification_id": "qualification-B"},
    {"tv_otp_request_intent_id": "other-request"}, {"otp_request_confirmed": 1},
    {"otp_received_at": NOW}, {"otp_received_at": NOW + timedelta(days=1)},
    {"customer_action_deadline_at": NOW}, {"myjio_verified_at": NOW},
    {"mobile_ciphertext": "synthetic-other-encrypted-mobile"}, {"attempts": {"verify_otp": True}},
    {"lease_until": NOW}, {"device_fencing_token": 8},
])
def test_ineligible_or_changed_revision_has_no_queue_write(env, patch):
    database = env[0]
    database.jobs.update_one({}, {"$set": patch})
    before = database.jobs.find_one()
    with pytest.raises(api().TvOtpOutcomeError):
        commit(env)
    assert database.jobs.find_one() == before


@pytest.mark.parametrize("action,patch", [
    ("generate_otp", {"qualification_id": None}), ("generate_otp", {"device_id": "other-device"}),
    ("submit_otp", {"qualification_id": "other-qualification"}),
    ("submit_otp", {"provider_outcome": "number_verified"}),
    ("submit_otp", {"provider_recorded_at": NOW + timedelta(days=1)}),
])
def test_unbound_or_positive_provider_metadata_is_not_negative_queue_authority(env, action, patch):
    database = env[0]
    database.intents.update_one({"action": action}, {"$set": patch})
    before = database.jobs.find_one()
    with pytest.raises(api().TvOtpOutcomeError):
        commit(env)
    assert database.jobs.find_one() == before


@pytest.mark.parametrize("patch", [{"customer_cancel_refund_pending": True},
    {"tv_qualification_id": "qualification-B"}, {"otp_generation": 4},
    {"attempts": {"request_otp": 1, "verify_otp": True}}])
def test_final_cas_race_never_overwrites_changed_job(env, monkeypatch, patch):
    database = env[0]
    original = type(database.jobs).find_one_and_update
    def racing(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and "tv_otp_outcome" in update.get("$set", {}):
            collection.update_one({}, {"$set": patch})
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", racing)
    with pytest.raises(api().TvOtpOutcomeError):
        commit(env)
    assert "tv_otp_outcome" not in database.jobs.find_one()
    assert database.jobs.find_one().get("invalid_otp_entries_total", 0) == 0


def test_lost_ack_and_terminal_restart_do_not_recount_or_rewind(env, monkeypatch):
    database = env[0]
    original = type(database.jobs).find_one_and_update
    def lost(collection, query, update, *args, **kwargs):
        result = original(collection, query, update, *args, **kwargs)
        if collection.name == "jobs" and "tv_otp_outcome" in update.get("$set", {}):
            raise AutoReconnect("private fault " + OTP)
        return result
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", lost)
    with pytest.raises(api().TvOtpOutcomeError) as error:
        commit(env)
    assert OTP not in str(error.value)
    assert database.jobs.find_one()["invalid_otp_entries_total"] == 1
    database.jobs.update_one({}, {"$set": {"state": "cancelled"}})
    before = database.jobs.find_one()
    assert commit(env).state == "already_applied" and database.jobs.find_one() == before


def test_concurrent_commits_reach_real_cas_once_without_duplicate_count(env, monkeypatch):
    database = env[0]
    original = type(database.jobs).find_one_and_update
    barrier, lock, calls = Barrier(2), Lock(), []
    def simultaneous(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and "tv_otp_outcome" in update.get("$set", {}):
            with lock:
                calls.append(1)
            barrier.wait(timeout=10)
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", simultaneous)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: commit(env).state, range(2)))
    assert sorted(results) == ["already_applied", "applied"] and len(calls) == 2
    assert database.jobs.find_one()["invalid_otp_entries_total"] == 1
    assert len(database.jobs.find_one()["audit"]) == 2


@pytest.mark.parametrize("outcome,state", [("otp_rejected", "awaiting_customer_otp"),
    ("otp_expired", "awaiting_customer_resend")])
def test_real_verify_flow_routes_negative_to_existing_queue_once(flow_env, outcome, state):
    database, device, _, current, _ = flow_env
    device.result = outcome
    flow = make_flow(flow_env)
    assert flow.run(current, after=device.now).state == outcome
    before = database.jobs.find_one()
    assert before["state"] == state
    counts = len(device.keys), device.phone_device.executions
    assert make_flow(flow_env).run(current, after=device.now).state == outcome
    assert database.jobs.find_one() == before and counts == (len(device.keys), device.phone_device.executions)


@pytest.mark.parametrize("malformed", [3.0, Int64(3)], ids=["double", "long"])
def test_repaired_numeric_policy_counter_forces_fresh_cas_and_correct_hold(env, monkeypatch, malformed):
    database = env[0]
    database.jobs.update_one({}, {"$set": {"invalid_otp_entries_total": malformed}})
    original = type(database.jobs).find_one_and_update
    calls = []
    def repaired(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and "tv_otp_outcome" in update.get("$set", {}):
            calls.append(1)
            if len(calls) == 1:
                collection.update_one({}, {"$set": {"invalid_otp_entries_total": 3}})
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", repaired)
    assert commit(env).state == "applied"
    current = database.jobs.find_one()
    assert len(calls) == 2 and current["state"] == "otp_retry_hold"
    assert current["invalid_otp_entries_total"] == 4
    assert current["attempts"]["verify_otp"] == 1 and len(current["audit"]) == 2


@pytest.mark.parametrize("corruption", [1.0, True], ids=["double", "bool"])
def test_prior_outcome_marker_schema_type_race_holds_second_correction(env, monkeypatch, corruption):
    database, device, journal, _, _ = env
    original_job = database.jobs.find_one()
    assert commit(env).state == "applied"
    device.now += .1
    now = NOW + timedelta(seconds=device.now - 100)
    database.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
        "lease_owner": original_job["lease_owner"], "lease_until": original_job["lease_until"],
        "otp_ciphertext": "synthetic-second-rejected-ciphertext", "otp_received_at": now}})
    current = TvActionScope.from_job(database.jobs.find_one())
    journal.perform(current, "submit_otp", lambda: True)
    journal.confirm_otp_submit(current, outcome="otp_rejected", observed_at=now, before_confirm=lambda: True)
    original = type(database.jobs).find_one_and_update
    def corrupted(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and "tv_otp_outcome" in update.get("$set", {}):
            collection.update_one({}, {"$set": {"tv_otp_outcome.schema": corruption}})
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", corrupted)
    with pytest.raises(api().TvOtpOutcomeError):
        make(env).commit(current)
    saved = database.jobs.find_one()
    assert saved["state"] == "ready_verify_otp" and saved["invalid_otp_entries_total"] == 1
    assert type(saved["tv_otp_outcome"]["schema"]) is type(corruption)
    assert saved["attempts"]["verify_otp"] == 1 and len(saved["audit"]) == 2
