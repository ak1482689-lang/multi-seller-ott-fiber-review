"""Offline existing-job commits only; no device, provider or Telegram ports."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from importlib import import_module

import mongomock
from pymongo.errors import AutoReconnect
import pytest

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_request_handoff import TvHandoffError


NOW = datetime(2026, 10, 31, 2, 0, tzinfo=timezone.utc)
MOBILE = "synthetic-encrypted-commit-mobile"


@pytest.fixture
def env():
    db = mongomock.MongoClient(tz_aware=True).db
    db.jobs.insert_one({"_id": "synthetic-commit", "order_id": "synthetic-paid-order",
        "state": "ready_request_otp", "number_backend": "tv", "otp_generation": 2,
        "mobile_ciphertext": MOBILE, "lease_owner": "worker-A", "assigned_device_id": "device-A",
        "device_fencing_token": 7, "lease_until": NOW + timedelta(minutes=5),
        "cycle_number": 0, "job_kind": "activation", "prompt_generation": 2,
        "customer_input_remaining_seconds": 120, "attempts": {"request_otp": 0}, "audit": []})
    db.leases.insert_one({"_id": "device-A", "owner": "worker-A", "fencing_token": 7,
        "lease_until": NOW + timedelta(minutes=5)})
    gate = TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: NOW)
    scope = TvActionScope.from_job(db.jobs.find_one())
    gate.perform(scope, "generate_otp", lambda: True)
    gate.confirm_otp_request(scope, observed_at=NOW - timedelta(seconds=1), before_confirm=lambda: True)
    return db, gate, scope


def committer(gate, *, guard=lambda: True, clock=lambda: NOW):
    return import_module("workers.jio_tv_request_commit").TvRequestCommitter(gate, guard=guard, clock=clock)


def test_one_exact_commit_and_restarted_read_do_not_increment_or_reprompt(env):
    db, gate, scope = env
    result = committer(gate).commit(scope)
    assert result.state == "applied" and MOBILE not in repr(result)
    job = db.jobs.find_one()
    assert job["state"] == "awaiting_customer_otp" and job["otp_generation"] == 3
    assert job["attempts"] == {"request_otp": 1} and job["prompt_generation"] == 2
    assert len(job["audit"]) == 1 and "lease_owner" not in job
    assert committer(gate).commit(scope).state == "already_applied"
    assert db.jobs.find_one() == job
    assert db.jobs.count_documents({}) == 1 and db.intents.count_documents({}) == 1


@pytest.mark.parametrize("patch", [
    {"state": "cancelled"}, {"customer_cancel_refund_pending": True}, {"lease_owner": "worker-B"},
    {"assigned_device_id": "device-B"}, {"number_backend": ["tv"]}, {"otp_expiry_requeues": 1},
    {"lease_until": NOW}, {"otp_generation": 3},
])
def test_stale_scope_never_mutates_a_changed_job(env, patch):
    db, gate, scope = env
    db.jobs.update_one({}, {"$set": patch})
    before = db.jobs.find_one()
    with pytest.raises(TvHandoffError):
        committer(gate).commit(scope)
    assert db.jobs.find_one() == before


def test_context_guard_failure_before_commit_changes_nothing(env):
    db, gate, scope = env
    before = db.jobs.find_one()
    with pytest.raises(TvHandoffError):
        committer(gate, guard=lambda: False).commit(scope)
    assert db.jobs.find_one() == before


def test_cancel_during_last_guard_is_checked_again_before_the_write(env):
    db, gate, scope = env
    calls = []
    def guard():
        calls.append(True)
        if len(calls) == 2:
            db.jobs.update_one({}, {"$set": {"state": "cancelled", "customer_cancelled_at": NOW}})
        return True
    with pytest.raises(TvHandoffError):
        committer(gate, guard=guard).commit(scope)
    job = db.jobs.find_one()
    assert job["state"] == "cancelled" and job["otp_generation"] == 2 and job["audit"] == []


def test_context_expiry_during_final_ownership_read_never_writes(env, monkeypatch):
    db, gate, scope = env
    before = db.jobs.find_one()
    moment = [NOW]
    gate._clock = lambda: moment[0]
    read = gate._leases.find_one
    reads = []
    def delayed(*args, **kwargs):
        result = read(*args, **kwargs)
        reads.append(True)
        if len(reads) == 2:
            moment[0] = NOW + timedelta(seconds=3)
        return result
    monkeypatch.setattr(gate._leases, "find_one", delayed)
    current = committer(gate, clock=lambda: moment[0],
        guard=lambda: moment[0] < NOW + timedelta(seconds=2))
    with pytest.raises(TvHandoffError, match="^tv_handoff_unowned$"):
        current.commit(scope)
    assert db.jobs.find_one() == before


def test_counter_budget_race_at_cas_holds_without_overwriting_new_budget(env, monkeypatch):
    db, gate, scope = env
    current = committer(gate)
    write = current._jobs.find_one_and_update
    def race(query, update, **kwargs):
        db.jobs.update_one({}, {"$set": {"customer_input_remaining_seconds": 60}})
        return write(query, update, **kwargs)
    monkeypatch.setattr(current._jobs, "find_one_and_update", race)
    with pytest.raises(TvHandoffError, match="^tv_handoff_scope_lost$"):
        current.commit(scope)
    job = db.jobs.find_one()
    assert job["customer_input_remaining_seconds"] == 60
    assert job["state"] == "ready_request_otp" and job["otp_generation"] == 2


def test_applied_write_with_lost_ack_is_not_retried_then_recovers_factually(env, monkeypatch):
    db, gate, scope = env
    current = committer(gate)
    write = current._jobs.find_one_and_update
    def lost_ack(*args, **kwargs):
        write(*args, **kwargs)
        raise AutoReconnect(f"private DB detail {MOBILE}")
    monkeypatch.setattr(current._jobs, "find_one_and_update", lost_ack)
    with pytest.raises(TvHandoffError, match="^tv_handoff_write_uncertain$") as error:
        current.commit(scope)
    assert MOBILE not in str(error.value)
    before = db.jobs.find_one()
    assert before["otp_generation"] == 3 and len(before["audit"]) == 1
    assert committer(gate).commit(scope).state == "already_applied"
    assert db.jobs.find_one() == before


def test_write_error_without_applied_write_is_still_uncertain_not_auto_retry(env, monkeypatch):
    db, gate, scope = env
    current = committer(gate)
    before = db.jobs.find_one()
    def fail(*args, **kwargs):
        raise AutoReconnect("synthetic outage")
    monkeypatch.setattr(current._jobs, "find_one_and_update", fail)
    with pytest.raises(TvHandoffError, match="^tv_handoff_write_uncertain$"):
        current.commit(scope)
    assert db.jobs.find_one() == before


def test_completed_order_is_only_a_readable_fact_never_rewound(env):
    db, gate, scope = env
    committer(gate).commit(scope)
    db.jobs.update_one({}, {"$set": {"state": "completed"}})
    before = db.jobs.find_one()
    assert committer(gate).commit(scope).state == "already_applied"
    assert db.jobs.find_one() == before


def test_unconfirmed_journal_never_becomes_a_customer_prompt(env):
    db, gate, scope = env
    db.intents.update_one({}, {"$unset": {"provider_outcome": ""}})
    before = db.jobs.find_one()
    with pytest.raises(TvHandoffError):
        committer(gate).commit(scope)
    assert db.jobs.find_one() == before


def test_concurrent_committers_have_only_one_applied_handoff(env):
    db, gate, scope = env
    def run(_):
        try:
            return committer(gate).commit(scope).state
        except TvHandoffError as error:
            return error.code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, range(2)))
    assert results.count("applied") == 1
    assert set(results) <= {"applied", "already_applied", "tv_handoff_scope_lost"}
    job = db.jobs.find_one()
    assert job["otp_generation"] == 3 and job["attempts"] == {"request_otp": 1}
    assert len(job["audit"]) == 1 and job["prompt_generation"] == 2
