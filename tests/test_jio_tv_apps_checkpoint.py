"""Synthetic Apps-return/job handoff; no real ports or activation permission."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError, replace
from datetime import timedelta, timezone
from importlib import import_module
from threading import Barrier, Lock

from pymongo.errors import AutoReconnect
import pytest

from tests.test_jio_tv_apps_return import ReturnDevice
from tests.test_jio_tv_input_journal import db, scope, NOW, OTP
from workers.jio_tv_input_journal import TvJournalError
from workers.jio_tv_verified_checkpoint import TvVerifiedNumberCheckpoint


def synthetic_closed_tv_keyboard(value):
    # Explicit synthetic qualified-port evidence, NOT a claim that the current
    # native Apps parser can prove closure. Its default None must still HOLD.
    return replace(value, editor=replace(value.editor, tv_keyboard=False))


@pytest.fixture
def env(db):
    db.jobs.update_one({}, {"$set": {"tv_qualification_id": "synthetic-qualified-context"}})
    device = ReturnDevice().seeded(db)
    gate, current = device.gate(db), scope(db)
    db.jobs.update_one({}, {"$set": {"tv_qualification_id": "synthetic-qualified-context",
        "attempts": {"request_otp": 1, "verify_otp": 0}, "audit": [],
        "customer_actions_closed_at": NOW, "customer_actions_closed_reason": "otp_accepted"}})
    db.tv_checkpoints.insert_one({"_id": "device-A", "state": "applications_list_top",
        "position_schema": 2, "persistent_ready": True})
    TvVerifiedNumberCheckpoint(gate, guard=lambda: True,
        clock=lambda: NOW + timedelta(seconds=device.now - 100)).record(current)
    final = device.returner(db).restore(after=device.now)
    device.mutate = synthetic_closed_tv_keyboard
    return db, device, gate, current, final.observed_at


def checkpoint(env, **overrides):
    _, device, gate, _, _ = env
    options = dict(observe=device.observe, guard=lambda: device.guard_external(),
        source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
        context="attempt", qualification_id="synthetic-qualified-context", clock=lambda: device.now,
        utc_clock=lambda: NOW + timedelta(seconds=device.now - 100))
    options.update(overrides)
    return import_module("workers.jio_tv_apps_checkpoint").TvAppsCheckpoint(gate, **options)


def error_type():
    return import_module("workers.jio_tv_apps_checkpoint").TvAppsCheckpointError


def test_exact_apps_evidence_preserves_original_ack_without_becoming_input_authority(env):
    db, device, gate, current, _ = env
    before = [list(db[name].find()) for name in ("jobs", "leases", "intents")]
    device.now += 120
    evidence = gate.apps_return_evidence(current)
    assert evidence.acknowledged_at == db.intents.find_one({"action": "return_apps"})["transport_acked_at"]
    assert evidence.acknowledged_at.tzinfo is timezone.utc
    assert "device-A" not in repr(evidence) and evidence._intent_id not in repr(evidence)
    with pytest.raises(FrozenInstanceError):
        evidence.acknowledged_at = NOW
    assert [list(db[name].find()) for name in ("jobs", "leases", "intents")] == before


@pytest.mark.parametrize("patch", [
    {"schema": True}, {"scope_schema": 1}, {"action": "submit_otp"},
    {"device_id": "device-B"}, {"otp_generation": 2}, {"cycle_number": False},
    {"otp_expiry_requeues": False}, {"transport_acked_at": NOW - timedelta(seconds=1)},
    {"transport_acked_at": NOW + timedelta(hours=1)}, {"transport_acked_at": "private invalid date"},
])
def test_corrupt_return_receipt_cannot_supply_apps_evidence(env, patch):
    db, _, gate, current, _ = env
    db.intents.update_one({"action": "return_apps"}, {"$set": patch})
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        gate.apps_return_evidence(current)


@pytest.mark.parametrize("mode", ["missing", "intent", "submit_unverified", "request_missing"])
def test_unaccepted_or_unverified_lineage_never_promotes_the_job(env, mode):
    db, _, gate, current, after = env
    if mode == "missing":
        db.intents.delete_one({"action": "return_apps"})
    elif mode == "intent":
        db.intents.update_one({"action": "return_apps"}, {"$set": {"state": "intent"}})
    elif mode == "submit_unverified":
        db.intents.update_one({"action": "submit_otp"}, {"$set": {"provider_outcome": "otp_rejected"}})
    else:
        db.intents.delete_one({"action": "generate_otp"})
    assert gate.apps_return_evidence(current) is None
    before = db.jobs.find_one()
    with pytest.raises(error_type()):
        checkpoint(env).commit(current, after=after)
    assert db.jobs.find_one() == before


def test_fresh_paired_apps_scene_advances_once_without_touching_global_cache(env):
    db, device, _, current, after = env
    before, global_before = db.jobs.find_one(), list(db.tv_checkpoints.find())
    keys, reads = list(device.keys), len(device.reads)
    executor = checkpoint(env)
    assert executor._jobs.write_concern.document == {"w": "majority", "j": True}
    result = executor.commit(current, after=after)
    assert result.state == "applied" and OTP not in repr(result)
    job = db.jobs.find_one()
    assert job["state"] == "ready_stb" and "otp_ciphertext" not in job
    assert job["attempts"] == {"request_otp": 1, "verify_otp": 1}
    for name in ("lease_owner", "lease_until", "otp_generation", "mobile_ciphertext",
                 "assigned_device_id", "number_backend", "customer_actions_closed_at",
                 "customer_actions_closed_reason", "myjio_verified_at"):
        assert job[name] == before[name]
    fact = job["tv_apps_checkpoint"]
    assert fact["schema"] == 1 and fact["state"] == "applications_list_top"
    assert fact["source_session"] == "obs-session" and fact["source_uuid"] == "source-uuid"
    assert fact["qualification_id"] == "synthetic-qualified-context" and fact["context"] == "attempt"
    assert fact["phone_session"] == "phone-session" and fact["recorded_at"] >= fact["return_acknowledged_at"]
    assert not any(name in fact for name in ("captured_at", "ready_until", "persistent_ready"))
    assert len(job["audit"]) == 2 and device.keys == keys and len(device.reads) == reads + 1
    assert list(db.tv_checkpoints.find()) == global_before
    reads = len(device.reads)
    assert checkpoint(env).commit(current, after=after).state == "already_applied"
    assert len(device.reads) == reads and db.jobs.find_one() == job


@pytest.mark.parametrize("change", ["stale", "source", "phone", "keyboard", "native", "editor", "old"])
def test_old_wrong_source_or_non_apps_scene_cannot_advance(env, change):
    db, device, _, current, after = env
    previous = device.reads[-1]
    def corrupt(value):
        value = synthetic_closed_tv_keyboard(value)
        if change == "stale":
            device.now += 3
        elif change == "source":
            return replace(value, source_uuid="other-source")
        elif change == "phone":
            return replace(value, phone=replace(value.phone, source_session="other-phone"))
        elif change == "keyboard":
            return replace(value, phone=replace(value.phone, keyboard=True))
        elif change == "native":
            return replace(value, native=replace(value.native, aha_ready=False))
        elif change == "editor":
            return replace(value, editor=replace(value.editor, page="otp"))
        elif change == "old":
            return previous
        return value
    device.mutate = corrupt
    before = db.jobs.find_one()
    with pytest.raises(error_type()):
        checkpoint(env).commit(current, after=after)
    assert db.jobs.find_one() == before and db.jobs.find_one()["otp_ciphertext"] == OTP


@pytest.mark.parametrize("keyboard", [None, True, False])
def test_tv_keyboard_requires_explicit_qualified_closed_evidence(env, keyboard):
    db, device, _, current, after = env
    device.mutate = lambda value: replace(value, editor=replace(value.editor, tv_keyboard=keyboard))
    if keyboard is False:
        assert checkpoint(env).commit(current, after=after).state == "applied"
    else:
        before = db.jobs.find_one()
        with pytest.raises(error_type()):
            checkpoint(env).commit(current, after=after)
        assert db.jobs.find_one() == before


@pytest.mark.parametrize("watermark", [float("nan"), float("inf"), float("-inf"), True, False, None, "100", 1e9])
def test_invalid_watermark_rejects_before_old_scene_can_be_observed(env, watermark):
    db, device, _, current, _ = env
    calls = []
    def old_scene(*, after):
        calls.append(True)
        return synthetic_closed_tv_keyboard(device.reads[-1])
    before = db.jobs.find_one()
    with pytest.raises(error_type()):
        checkpoint(env, observe=old_scene).commit(current, after=watermark)
    assert calls == [] and db.jobs.find_one() == before


@pytest.mark.parametrize("patch", [
    {"tv_qualification_id": "another-qualification"}, {"tv_qualification_id": None},
    {"tv_verified_intent_id": "another-intent"}, {"myjio_verified_at": NOW + timedelta(seconds=1)},
    {"tv_apps_checkpoint": {"schema": 1}}, {"otp_request_confirmed": False},
    {"state": "refunded"}, {"customer_cancel_refund_pending": True},
])
def test_changed_qualification_verification_or_scope_stops_before_new_observation(env, patch):
    db, device, _, current, after = env
    db.jobs.update_one({}, {"$set": patch})
    before, reads = db.jobs.find_one(), len(device.reads)
    with pytest.raises(error_type()):
        checkpoint(env).commit(current, after=after)
    assert db.jobs.find_one() == before and len(device.reads) == reads


def test_slow_ownership_io_after_observation_cannot_write_a_stale_scene(env, monkeypatch):
    db, device, gate, current, after = env
    observed, delayed_reads = [], []
    def observe(*, after):
        value = device.observe(after=after)
        observed.append(True)
        return value
    read = gate._leases.find_one
    def delayed(*args, **kwargs):
        value = read(*args, **kwargs)
        if observed:
            delayed_reads.append(True)
            if len(delayed_reads) == 2:
                device.now += 3
        return value
    monkeypatch.setattr(gate._leases, "find_one", delayed)
    before = db.jobs.find_one()
    with pytest.raises(error_type()):
        checkpoint(env, observe=observe).commit(current, after=after)
    assert db.jobs.find_one() == before and len(delayed_reads) >= 2


@pytest.mark.parametrize("patch", [
    {"otp_generation": 3.0}, {"attempts.verify_otp": False},
    {"otp_request_confirmed": [True]}, {"customer_cancel_refund_pending": True},
    {"tv_qualification_id": "changed-during-write"},
    {"tv_verified_intent_id": "changed-during-write"}, {"state": "cancelled"},
])
def test_final_cas_rejects_revision_type_and_cancellation_races(env, monkeypatch, patch):
    db, _, _, current, after = env
    executor = checkpoint(env)
    write = executor._jobs.find_one_and_update
    def race(query, update, **kwargs):
        db.jobs.update_one({}, {"$set": patch})
        return write(query, update, **kwargs)
    monkeypatch.setattr(executor._jobs, "find_one_and_update", race)
    with pytest.raises(error_type()):
        executor.commit(current, after=after)
    job = db.jobs.find_one()
    assert "tv_apps_checkpoint" not in job and "otp_ciphertext" in job
    assert len(job["audit"]) == 1


def test_applied_lost_ack_and_terminal_restart_are_factual_without_new_observation(env, monkeypatch):
    db, device, _, current, after = env
    executor = checkpoint(env)
    write = executor._jobs.find_one_and_update
    def lose_ack(*args, **kwargs):
        write(*args, **kwargs)
        raise AutoReconnect("private " + OTP)
    monkeypatch.setattr(executor._jobs, "find_one_and_update", lose_ack)
    with pytest.raises(error_type(), match="^tv_apps_checkpoint_write_uncertain$") as error:
        executor.commit(current, after=after)
    assert OTP not in str(error.value)
    db.jobs.update_one({}, {"$set": {"state": "completed"}, "$unset": {"lease_owner": "", "lease_until": ""}})
    db.leases.delete_many({})
    before, reads = db.jobs.find_one(), len(device.reads)
    assert checkpoint(env).commit(current, after=after).state == "already_applied"
    assert db.jobs.find_one() == before and len(device.reads) == reads


def test_write_failure_without_apply_does_not_retry(env, monkeypatch):
    db, _, _, current, after = env
    executor, calls = checkpoint(env), []
    def fail(*args, **kwargs):
        calls.append(True)
        raise AutoReconnect(OTP)
    monkeypatch.setattr(executor._jobs, "find_one_and_update", fail)
    before = db.jobs.find_one()
    with pytest.raises(error_type(), match="^tv_apps_checkpoint_write_uncertain$"):
        executor.commit(current, after=after)
    assert db.jobs.find_one() == before and calls == [True]


def test_concurrent_committers_do_not_double_increment_or_append(env, monkeypatch):
    db, device, _, current, after = env
    # Two metadata callers inspect the same fresh parsed synthetic scene. They
    # perform no device input, and only one existing-job CAS may advance it.
    fresh = device.observe(after=after)
    def observe(*, after):
        return fresh
    executors = [checkpoint(env, observe=observe), checkpoint(env, observe=observe)]
    barrier, writes, atomic_write = Barrier(2, timeout=5), [], Lock()
    for executor in executors:
        write = executor._jobs.find_one_and_update
        def simultaneous(*args, _write=write, **kwargs):
            writes.append(True)
            barrier.wait()
            # mongomock4.3 first reads the matching row, then updates by _id
            # without retaining the original CAS query or a surrounding lock.
            # Model MongoDB's single-document atomic operation at this boundary,
            # not a process lock around our committer. Both contenders still
            # reach the same barrier; winner/count/audit assertions stay strict.
            with atomic_write:
                return _write(*args, **kwargs)
        monkeypatch.setattr(executor._jobs, "find_one_and_update", simultaneous)
    error = error_type()
    def run(executor):
        try:
            return executor.commit(current, after=after).state
        except error as failure:
            return failure.code
    reads = len(device.reads)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, executors))
    assert writes == [True, True]
    assert results.count("applied") == 1
    assert set(results) <= {"applied", "already_applied", "tv_apps_checkpoint_scope_lost"}
    job = db.jobs.find_one()
    assert job["attempts"]["verify_otp"] == 1 and len(job["audit"]) == 2
    assert len(device.reads) == reads


def test_factual_recovery_does_not_require_a_process_monotonic_watermark(env):
    db, device, _, current, after = env
    checkpoint(env).commit(current, after=after)
    before, reads = db.jobs.find_one(), len(device.reads)
    assert checkpoint(env).commit(current, after=None).state == "already_applied"
    assert db.jobs.find_one() == before and len(device.reads) == reads
