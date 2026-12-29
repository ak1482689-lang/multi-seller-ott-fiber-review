"""Offline verified-number facts; never input, Apps readiness or activation."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from importlib import import_module

import mongomock
from pymongo.errors import AutoReconnect
import pytest

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError


NOW = datetime(2026, 11, 2, 2, tzinfo=timezone.utc)
MOBILE = "synthetic-encrypted-verified-mobile"
OTP = "synthetic-encrypted-verified-otp"


@pytest.fixture
def env():
    db = mongomock.MongoClient(tz_aware=True).db
    db.jobs.insert_one({"_id": "synthetic-verified-job", "state": "ready_request_otp",
        "number_backend": "tv", "lease_owner": "worker-A", "assigned_device_id": "device-A",
        "device_fencing_token": 7, "lease_until": NOW + timedelta(minutes=5),
        "otp_generation": 2, "mobile_ciphertext": MOBILE, "cycle_number": 0,
        "job_kind": "activation", "attempts": {"request_otp": 1, "verify_otp": 0}, "audit": []})
    db.leases.insert_one({"_id": "device-A", "owner": "worker-A", "fencing_token": 7,
        "lease_until": NOW + timedelta(minutes=5)})
    moment = [NOW - timedelta(seconds=5)]
    gate = TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: moment[0])
    request = TvActionScope.from_job(db.jobs.find_one())
    gate.perform(request, "generate_otp", lambda: True)
    gate.confirm_otp_request(request, observed_at=moment[0] - timedelta(seconds=1),
        before_confirm=lambda: True)
    db.jobs.update_one({}, {"$set": {"state": "ready_verify_otp", "otp_generation": 3,
        "otp_ciphertext": OTP, "otp_request_confirmed": True}})
    moment[0] = NOW
    scope = TvActionScope.from_job(db.jobs.find_one())
    gate.perform(scope, "submit_otp", lambda: True)
    gate.confirm_otp_submit(scope, outcome="number_verified", observed_at=NOW - timedelta(seconds=1),
        before_confirm=lambda: True)
    return db, gate, scope, moment


def checkpoint(gate, *, guard=lambda: True, clock=lambda: NOW):
    module = import_module("workers.jio_tv_verified_checkpoint")
    return module.TvVerifiedNumberCheckpoint(gate, guard=guard, clock=clock)


def checkpoint_error():
    return import_module("workers.jio_tv_verified_checkpoint").TvVerifiedCheckpointError


def test_historical_evidence_keeps_original_times_and_hides_identifiers(env):
    db, gate, scope, moment = env
    before = [list(db[name].find()) for name in ("jobs", "leases", "intents")]
    moment[0] += timedelta(hours=1)
    evidence = gate.verified_number_evidence(scope)
    assert evidence.observed_at == NOW - timedelta(seconds=1)
    assert evidence.recorded_at == NOW
    for secret in (MOBILE, OTP, "synthetic-verified-job", "worker-A", "device-A", evidence._intent_id):
        assert secret not in repr(evidence)
    with pytest.raises(FrozenInstanceError):
        evidence.observed_at = NOW
    assert [list(db[name].find()) for name in ("jobs", "leases", "intents")] == before


@pytest.mark.parametrize("outcome", ["otp_rejected", "otp_expired", None])
def test_negative_or_transport_only_submit_does_not_verify(env, outcome):
    db, gate, scope, _ = env
    if outcome is None:
        db.intents.update_one({"action": "submit_otp"}, {"$unset": {"provider_outcome": ""}})
    else:
        db.intents.update_one({"action": "submit_otp"}, {"$set": {"provider_outcome": outcome}})
    assert gate.verified_number_evidence(scope) is None
    before = db.jobs.find_one()
    with pytest.raises(checkpoint_error(), match="^tv_verified_unconfirmed$"):
        checkpoint(gate).record(scope)
    assert db.jobs.find_one() == before


@pytest.mark.parametrize("action,patch", [
    ("submit_otp", {"schema": True}), ("submit_otp", {"scope_schema": 1}),
    ("submit_otp", {"provider_outcome": "generic_success"}),
    ("submit_otp", {"state": "intent"}), ("submit_otp", {"job_id": "other-job"}),
    ("submit_otp", {"otp_generation": 2}), ("submit_otp", {"cycle_number": False}),
    ("submit_otp", {"otp_expiry_requeues": False}),
    ("submit_otp", {"device_id": "device-B"}),
    ("generate_otp", {"device_id": "device-B"}),
    ("generate_otp", {"otp_generation": 1}),
    ("submit_otp", {"provider_recorded_at": NOW + timedelta(seconds=1)}),
    ("submit_otp", {"provider_observed_at": NOW - timedelta(seconds=3)}),
    ("submit_otp", {"provider_observed_at": "private malformed timestamp"}),
    ("submit_otp", {"provider_observed_at": NOW - timedelta(seconds=6),
                    "provider_recorded_at": NOW - timedelta(seconds=5)}),
])
def test_corrupt_submit_or_request_lineage_fails_closed(env, action, patch):
    db, gate, scope, _ = env
    db.intents.update_one({"action": action}, {"$set": patch})
    before = db.jobs.find_one()
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        gate.verified_number_evidence(scope)
    with pytest.raises(checkpoint_error()):
        checkpoint(gate).record(scope)
    assert db.jobs.find_one() == before


def test_missing_exact_request_is_not_recovered_from_adjacent_generation(env):
    db, gate, scope, _ = env
    db.intents.delete_one({"action": "generate_otp"})
    assert gate.verified_number_evidence(scope) is None
    with pytest.raises(checkpoint_error(), match="^tv_verified_unconfirmed$"):
        checkpoint(gate).record(scope)


def test_default_naive_bson_times_are_normalized_as_utc(env):
    db, _, scope, _ = env
    naive = db.client.get_database(db.name, codec_options=mongomock.codec_options.CodecOptions())
    gate = TvInputJournal(naive.jobs, naive.leases, naive.intents, clock=lambda: NOW)
    evidence = gate.verified_number_evidence(scope)
    assert evidence.observed_at == NOW - timedelta(seconds=1)
    assert evidence.recorded_at == NOW and evidence.recorded_at.tzinfo is timezone.utc


def test_record_preserves_scope_for_apps_return_and_does_not_increment_attempts(env):
    db, gate, scope, _ = env
    before = db.jobs.find_one()
    current = checkpoint(gate)
    assert current._jobs.write_concern.document == {"w": "majority", "j": True}
    receipt = current.record(scope)
    assert receipt.state == "recorded" and OTP not in repr(receipt)
    after = db.jobs.find_one()
    for name in ("state", "otp_ciphertext", "lease_owner", "lease_until", "otp_generation", "attempts"):
        assert after[name] == before[name]
    assert TvActionScope.from_job(after) == scope
    assert after["myjio_verified_at"] == NOW - timedelta(seconds=1)
    assert after["tv_verified_recorded_at"] == NOW
    assert after["customer_actions_closed_at"] == NOW - timedelta(seconds=1)
    assert after["customer_actions_closed_reason"] == "verified_number"
    assert len(after["audit"]) == 1 and "stb_apps_ready_at" not in after
    gate.require_owned(scope, confirmed_otp=True)
    assert current.record(scope).state == "already_recorded"
    assert db.jobs.find_one() == after
    assert db.jobs.count_documents({}) == 1 and db.intents.count_documents({}) == 2


def test_existing_customer_action_closure_is_preserved(env):
    db, gate, scope, _ = env
    closed = NOW - timedelta(seconds=4)
    db.jobs.update_one({}, {"$set": {"customer_actions_closed_at": closed,
        "customer_actions_closed_reason": "otp_accepted"}})
    checkpoint(gate).record(scope)
    after = db.jobs.find_one()
    assert after["customer_actions_closed_at"] == closed
    assert after["customer_actions_closed_reason"] == "otp_accepted"


@pytest.mark.parametrize("patch", [
    {"state": "cancelled"}, {"customer_cancel_refund_pending": True},
    {"customer_cancelled_at": NOW}, {"otp_request_confirmed": False},
    {"lease_until": NOW}, {"lease_owner": "worker-B"},
    {"assigned_device_id": "device-B"}, {"device_fencing_token": 8},
    {"otp_generation": 4}, {"otp_expiry_requeues": True},
    {"otp_ciphertext": "synthetic-new-encrypted-otp"},
    {"tv_verified_intent_id": "another-verification"}, {"myjio_verified_at": NOW},
    {"customer_actions_closed_at": "private-invalid-date"},
])
def test_changed_or_invalid_job_never_gets_verified_checkpoint(env, patch):
    db, gate, scope, _ = env
    db.jobs.update_one({}, {"$set": patch})
    before = db.jobs.find_one()
    with pytest.raises(checkpoint_error()):
        checkpoint(gate).record(scope)
    assert db.jobs.find_one() == before


def test_context_expiry_during_last_ownership_io_prevents_write(env, monkeypatch):
    db, gate, scope, moment = env
    read = gate._leases.find_one
    reads = []
    def delay(*args, **kwargs):
        value = read(*args, **kwargs)
        reads.append(True)
        if len(reads) == 2:
            moment[0] += timedelta(seconds=3)
        return value
    monkeypatch.setattr(gate._leases, "find_one", delay)
    before = db.jobs.find_one()
    with pytest.raises(checkpoint_error(), match="^tv_verified_unowned$"):
        checkpoint(gate, clock=lambda: moment[0],
            guard=lambda: moment[0] < NOW + timedelta(seconds=2)).record(scope)
    assert db.jobs.find_one() == before


def test_unconfirmed_snapshot_cannot_aba_through_confirmed_ownership_reads(env, monkeypatch):
    db, gate, scope, _ = env
    db.jobs.update_one({}, {"$set": {"otp_request_confirmed": False}})
    current = checkpoint(gate)
    read, write = current._jobs.find_one, current._jobs.find_one_and_update
    def snapshot_then_confirm(*args, **kwargs):
        snapshot = read(*args, **kwargs)
        db.jobs.update_one({}, {"$set": {"otp_request_confirmed": True}})
        return snapshot
    def unconfirm_before_cas(*args, **kwargs):
        db.jobs.update_one({}, {"$set": {"otp_request_confirmed": False}})
        return write(*args, **kwargs)
    monkeypatch.setattr(current._jobs, "find_one", snapshot_then_confirm)
    monkeypatch.setattr(current._jobs, "find_one_and_update", unconfirm_before_cas)
    with pytest.raises(checkpoint_error(), match="^tv_verified_scope_lost$"):
        current.record(scope)
    after = db.jobs.find_one()
    assert "tv_verified_intent_id" not in after
    assert "customer_actions_closed_at" not in after and after["audit"] == []


@pytest.mark.parametrize("patch", [
    {"state": "cancelled"}, {"customer_cancel_refund_pending": True},
    {"otp_request_confirmed": 1}, {"otp_request_confirmed": [True]},
    {"otp_ciphertext": "synthetic-replacement-encrypted-otp"},
    {"otp_generation": 3.0}, {"attempts.verify_otp": False},
    {"customer_actions_closed_at": NOW},
])
def test_revision_and_type_races_at_final_cas_do_not_write(env, monkeypatch, patch):
    db, gate, scope, _ = env
    current = checkpoint(gate)
    write = current._jobs.find_one_and_update
    def race(query, update, **kwargs):
        db.jobs.update_one({}, {"$set": patch})
        return write(query, update, **kwargs)
    monkeypatch.setattr(current._jobs, "find_one_and_update", race)
    with pytest.raises(checkpoint_error(), match="^tv_verified_scope_lost$"):
        current.record(scope)
    after = db.jobs.find_one()
    assert "tv_verified_intent_id" not in after and after["audit"] == []


def test_applied_lost_ack_recovers_as_fact_without_rewriting_or_rewinding(env, monkeypatch):
    db, gate, scope, _ = env
    current = checkpoint(gate)
    write = current._jobs.find_one_and_update
    def lost_ack(*args, **kwargs):
        write(*args, **kwargs)
        raise AutoReconnect(f"private detail {OTP}")
    monkeypatch.setattr(current._jobs, "find_one_and_update", lost_ack)
    with pytest.raises(checkpoint_error(), match="^tv_verified_write_uncertain$") as error:
        current.record(scope)
    assert OTP not in str(error.value)
    db.jobs.update_one({}, {"$set": {"state": "completed"},
        "$unset": {"otp_ciphertext": "", "lease_owner": "", "lease_until": ""}})
    db.leases.delete_many({})
    before = db.jobs.find_one()
    assert len(before["audit"]) == 1
    assert checkpoint(gate).record(scope).state == "already_recorded"
    assert db.jobs.find_one() == before


def test_db_failure_without_write_is_uncertain_and_never_auto_retried(env, monkeypatch):
    db, gate, scope, _ = env
    current = checkpoint(gate)
    calls = []
    def unavailable(*args, **kwargs):
        calls.append(True)
        raise AutoReconnect(MOBILE)
    monkeypatch.setattr(current._jobs, "find_one_and_update", unavailable)
    before = db.jobs.find_one()
    with pytest.raises(checkpoint_error(), match="^tv_verified_write_uncertain$"):
        current.record(scope)
    assert calls == [True] and db.jobs.find_one() == before


def test_concurrent_recorders_append_only_one_audit(env):
    db, gate, scope, _ = env
    error_type = checkpoint_error()
    def run(_):
        try:
            return checkpoint(gate).record(scope).state
        except error_type as error:
            return error.code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, range(2)))
    assert results.count("recorded") == 1
    assert set(results) <= {"recorded", "already_recorded", "tv_verified_scope_lost"}
    assert len(db.jobs.find_one()["audit"]) == 1


def test_reader_db_error_is_sanitized(env, monkeypatch):
    _, gate, scope, _ = env
    def unavailable(*args, **kwargs):
        raise AutoReconnect(OTP)
    monkeypatch.setattr(gate._intents, "find_one", unavailable)
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$") as error:
        gate.verified_number_evidence(scope)
    assert OTP not in str(error.value)
