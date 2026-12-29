"""Warm-editor terminal cleanup on synthetic in-memory jobs and paired scenes."""
import asyncio
from copy import deepcopy
from dataclasses import FrozenInstanceError, asdict, replace
from datetime import timedelta
from importlib import import_module
import json

from bson import ObjectId
import mongomock
from pymongo.errors import AutoReconnect
import pytest

from tests.test_jio_tv_input import POINTS
from tests.test_jio_tv_input_journal import NOW
from tests.test_jio_tv_number_entry import Editor, OLD
from workers.jio_tv_input import TvKeyTransport
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout


def api():
    return import_module("workers.jio_tv_idle_cleanup")


@pytest.fixture
def env():
    db = mongomock.MongoClient(tz_aware=True).db
    db.jobs.insert_one({"_id": "synthetic-terminal-cleanup", "state": "cancelled",
        "number_backend": "tv", "assigned_device_id": "device-A", "tv_qualification_id": "cleanup-Q",
        "otp_generation": 3, "otp_expiry_requeues": 0, "cycle_number": 0, "job_kind": "activation",
        "otp_idle_cleanup_pending": True, "otp_request_confirmed": True, "updated_at": NOW,
        "customer_cancelled_at": NOW, "customer_cancel_refund_pending": True,
        "customer_action_deadline_at": NOW + timedelta(seconds=120), "otp_expires_at": NOW,
        "mobile_ciphertext": "synthetic-private-encrypted-mobile", "otp_ciphertext": "synthetic-private-encrypted-otp",
        "unlisted_private_phone": OLD, "price": 123, "refund": "preserve", "audit": [],
        "tv_otp_request_intent_id": "a" * 64, "tv_otp_request_ref": {"schema": 1,
            "intent_id": "a" * 64, "action": "generate_otp", "otp_generation": 2, "otp_expiry_requeues": 0},
        "tv_otp_request_qualification_id": "cleanup-Q", "tv_otp_requested_at": NOW - timedelta(seconds=2),
        "tv_otp_request_recorded_at": NOW - timedelta(seconds=1)})
    db.leases.insert_one({"_id": "device-A", "owner": "cleanup-worker", "fencing_token": 11,
        "lease_until": NOW + timedelta(seconds=60)})
    source = Editor()
    source.cursor = 4
    journal = TvInputJournal(db.jobs, db.leases, db.intents,
        clock=lambda: NOW + timedelta(seconds=source.now - 100))
    return db, source, journal


def scope(env, **overrides):
    db, _, _ = env
    return api().TvCleanupScope.from_job(db.jobs.find_one(), owner=overrides.get("owner", "cleanup-worker"),
        fencing_token=overrides.get("fencing_token", 11))


def make(env, **overrides):
    _, source, journal = env
    transport = TvKeyTransport(source.phone_device, guard=lambda: True, clock=lambda: source.now,
        sleep=lambda seconds: setattr(source, "now", source.now + seconds))
    options = dict(transport=transport, points=POINTS, observe_scene=source.observe,
        guard=lambda: source.guard_external(), clock=lambda: source.now,
        utc_clock=lambda: NOW + timedelta(seconds=source.now - 100), source_session="obs-session",
        source_uuid="source-uuid", phone_session="phone-session", context="attempt", qualification_id="cleanup-Q")
    options.update(overrides)
    return api().TvIdleCleanup(journal, ports=api().TvCleanupPorts(**options))


def run(env, **overrides):
    return make(env, **overrides).run(scope(env), after=env[1].now)


def test_partial_number_clears_exact_observed_count_from_observed_focus_before_marking_done(env):
    db, source, _ = env
    source.entry = "765"
    original = db.jobs.find_one()
    before = []
    source.phone_device.before_execute = lambda: before.append(db.intents.find_one()["state"])
    result = run(env)
    assert result.state == "applied" and before == ["intent"]
    assert source.phone_device.batches == [("LEFT",) * 4 + ("OK",) * 3]
    assert source.entry == "" and source.cursor == 0 and len(source.reads) >= 2
    saved = db.jobs.find_one()
    assert saved.pop("otp_idle_cleanup_pending") is False
    assert saved.pop("otp_idle_cleanup_done_at") >= NOW
    original.pop("otp_idle_cleanup_pending")
    assert saved == original
    record = db.intents.find_one()
    assert record["action"] == "cleanup_mobile" and record["scope_schema"] == 3
    assert record["state"] == "transport_acked" and record["provider_outcome"] == "number_blank"


@pytest.mark.parametrize("digits,position,keys", [(OLD, 10, ("LEFT",) * 10 + ("OK",) * 10),
    ("5", 0, ("OK",)), ("", 0, ())])
def test_full_partial_and_empty_delete_editor_use_one_exact_finite_plan(env, digits, position, keys):
    _, source, _ = env
    source.entry, source.cursor = digits, position
    assert run(env).state == "applied"
    assert source.phone_device.batches == ([keys] if keys else [])
    assert source.phone_device.executions == bool(keys)
    assert len(source.reads) >= 2  # no pre-ACK observation adopted as post-ACK proof


def test_scope_ports_receipt_and_journal_never_copy_payloads_or_arbitrary_fields(env):
    db, source, _ = env
    current = scope(env)
    with pytest.raises(FrozenInstanceError):
        current.unexpected = True
    executor = make(env)
    assert executor.run(current, after=source.now).state == "applied"
    raw = json.dumps({"scope": asdict(current), "rows": list(db.intents.find())}, default=str)
    for secret in (OLD, "synthetic-private-encrypted-mobile", "synthetic-private-encrypted-otp", "ciphertext", "unlisted_private_phone"):
        assert secret not in raw and secret not in repr(current)
    record = db.intents.find_one()
    assert "job_snapshot" in record and set(record["job_snapshot"]) < set(db.jobs.find_one())
    assert set(asdict(api().TvCleanupReceipt("applied"))) == {"state"}
    assert executor._intents.write_concern.document == {"w": "majority", "j": True}


@pytest.mark.parametrize("state,legacy", [("awaiting_customer_resend", False), ("manual_review", False),
    ("cancelled", False), ("cancelled", True)])
def test_only_requested_terminal_cleanup_or_exact_legacy_cancelled_can_run(env, state, legacy):
    db, _, _ = env
    db.jobs.update_one({}, {"$set": {"state": state}})
    if legacy:
        db.jobs.update_one({}, {"$unset": {"otp_idle_cleanup_pending": ""}})
    assert run(env).state == "applied"


@pytest.mark.parametrize("patch", [{"state": "ready_request_otp"}, {"state": "completed"},
    {"number_backend": "phone"}, {"otp_idle_cleanup_pending": 1}, {"otp_idle_cleanup_pending": None},
    {"otp_idle_cleanup_pending": False}, {"otp_generation": True}, {"otp_generation": 3.0},
    {"otp_expiry_requeues": [0]}, {"cycle_number": False}, {"job_kind": []},
    {"assigned_device_id": []}, {"tv_qualification_id": None},
    {"tv_otp_request_qualification_id": "wrong"}, {"myjio_verified_at": NOW},
    {"tv_apps_checkpoint": {}}, {"tv_activation_step_at": NOW}, {"activation_delivery_done_at": NOW},
    {"tv_otp_request_ref": {"schema": 1, "private_phone": OLD}},
    {"tv_resend_authorization": {"schema": 1, "private_otp": "123456"}},
    {"tv_otp_outcome": {"schema": 1, "private_otp": "123456"}},
    {"updated_at": []}, {"customer_cancel_refund_pending": 1}, {"otp_request_confirmed": 1}])
def test_active_malformed_or_positive_scope_is_refused_before_any_input(env, patch):
    db, source, _ = env
    db.jobs.update_one({}, {"$set": patch})
    with pytest.raises(RuntimeError):
        scope(env)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


@pytest.mark.parametrize("overrides", [{"owner": None}, {"owner": ""}, {"fencing_token": None},
    {"fencing_token": 0}, {"fencing_token": True}, {"fencing_token": 11.0}])
def test_cleanup_requires_explicit_independent_execution_owner_and_fence(env, overrides):
    with pytest.raises(RuntimeError):
        scope(env, **overrides)


@pytest.mark.parametrize("optional", ["absent", "null", "object-id"])
def test_supported_optional_identity_fields_keep_presence_and_object_id_type(env, optional):
    db, source, _ = env
    if optional == "absent":
        db.jobs.update_one({}, {"$unset": {"cycle_number": "", "job_kind": "", "otp_expiry_requeues": ""}})
    elif optional == "null":
        db.jobs.update_one({}, {"$set": {"cycle_number": None, "job_kind": None}})
    else:
        job = db.jobs.find_one()
        db.jobs.delete_one({"_id": job["_id"]})
        db.jobs.insert_one({**job, "_id": ObjectId("000000000000000000000034")})
    assert run(env).state == "applied"
    before = db.jobs.find_one()
    assert make(env).run(scope(env), after=None).state == "already_applied"
    assert db.jobs.find_one() == before


@pytest.mark.parametrize("mutation", [
    lambda v: replace(v, source_uuid="wrong"),
    lambda v: replace(v, phone_before=replace(v.phone_before, keyboard=None)),
    lambda v: replace(v, phone_before=replace(v.phone_before, started_at=99.0)),
    lambda v: replace(v, editor=replace(v.editor, tv_keyboard=None)),
    lambda v: replace(v, editor=replace(v.editor, tv_keyboard=0)),
    lambda v: replace(v, editor=replace(v.editor, page="otp")),
    lambda v: replace(v, editor=TvReadout(outcome="loading")),
    lambda v: replace(v, editor=replace(v.editor, entry_digits=None)),
    lambda v: replace(v, editor=replace(v.editor, entry_digits="１２３")),
    lambda v: replace(v, editor=replace(v.editor, focus="generate")),
    lambda v: replace(v, native=TvLocation(page="myjio_home", focus="home")),
])
def test_only_fresh_closed_paired_warm_number_keypad_scene_may_reserve_clear(env, mutation):
    db, source, _ = env
    source.mutate = mutation
    with pytest.raises(RuntimeError):
        run(env)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


def test_empty_at_non_delete_focus_holds_without_manufacturing_cursor_movement(env):
    db, source, _ = env
    source.entry, source.cursor = "", 4
    with pytest.raises(RuntimeError):
        run(env)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


@pytest.mark.parametrize("change", ["queued", "revision", "fence", "qualification", "cancel", "expired", "slow"])
def test_pre_dispatch_guard_after_preparation_refuses_changed_idle_authority(env, change):
    db, source, _ = env
    def change_during_upload():
        if change == "queued":
            db.jobs.insert_one({"_id": "synthetic-new-queued", "state": "ready_request_otp"})
        elif change == "revision":
            db.jobs.update_one({}, {"$set": {"updated_at": NOW + timedelta(seconds=1)}})
        elif change == "fence":
            db.leases.update_one({}, {"$set": {"fencing_token": 12}})
        elif change == "qualification":
            db.jobs.update_one({}, {"$set": {"tv_qualification_id": "new-Q"}})
        elif change == "cancel":
            db.jobs.update_one({}, {"$set": {"customer_cancelled_at": NOW + timedelta(seconds=1)}})
        elif change == "expired":
            db.leases.update_one({}, {"$set": {"lease_until": NOW}})
        else:
            source.now += 2.1
    source.phone_device.after_push = change_during_upload
    with pytest.raises(RuntimeError):
        run(env)
    assert source.phone_device.executions == 0
    assert db.intents.find_one()["state"] == "intent"
    assert "otp_idle_cleanup_done_at" not in db.jobs.find_one({"_id": "synthetic-terminal-cleanup"})


@pytest.mark.parametrize("decision", [False, 0, 1, "yes"])
def test_guard_requires_literal_confirmation_not_truthiness(env, decision):
    db, source, _ = env
    with pytest.raises(RuntimeError):
        run(env, guard=lambda: decision)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


def test_live_device_lease_is_independent_of_terminal_job_lease(env):
    db, source, _ = env
    db.jobs.update_one({}, {"$set": {"lease_owner": "old-order-worker", "lease_until": NOW - timedelta(days=1)}})
    db.leases.delete_many({})
    with pytest.raises(RuntimeError):
        run(env)
    assert source.phone_device.executions == 0


def test_queued_resend_cancellation_retains_original_generate_reference_without_active_challenge_authority(env):
    db, _, _ = env
    # Explicit customer queuing increments the resend counter, not generation;
    # the old accepted Generate remains the saved historical request.
    db.jobs.update_one({}, {"$set": {"otp_expiry_requeues": 1}})
    assert run(env).state == "applied"
    assert db.jobs.find_one()["tv_otp_request_ref"]["otp_expiry_requeues"] == 0


@pytest.mark.parametrize("mutation", ["removed", "ttl", "wrong-lane"])
def test_existing_dedicated_majority_journal_index_cannot_be_missing_ttl_or_weakened(env, mutation):
    db, source, _ = env
    if mutation == "ttl":
        db.intents.create_index("created_at", expireAfterSeconds=60)
    else:
        db.intents.drop_index("tv_one_uncertain_input_per_device")
        if mutation == "wrong-lane":
            db.intents.create_index("device_id", unique=False,
                name="tv_one_uncertain_input_per_device")
    with pytest.raises(RuntimeError):
        run(env)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


@pytest.mark.parametrize("step,applied", [("ack", False), ("accept", False), ("accept", True)])
def test_majority_journal_write_uncertainty_never_reissues_or_implies_cleanup_completion(env, monkeypatch, step, applied):
    db, source, journal = env
    executor = make(env)
    current = scope(env)
    original = journal._intents.update_one
    writes = []
    def uncertain(query, update, **kwargs):
        phase = "accept" if "provider_outcome" in update.get("$set", {}) else "ack"
        if phase == step:
            writes.append(phase)
            if applied:
                original(query, update, **kwargs)
            raise AutoReconnect("synthetic-private-journal-write")
        return original(query, update, **kwargs)
    monkeypatch.setattr(journal._intents, "update_one", uncertain)
    with pytest.raises(RuntimeError) as raised:
        executor.run(current, after=source.now)
    assert "synthetic-private" not in str(raised.value) and writes == [step]
    assert source.phone_device.executions == 1 and db.jobs.find_one()["otp_idle_cleanup_pending"] is True
    monkeypatch.setattr(journal._intents, "update_one", original)
    if applied:
        reads = len(source.reads)
        assert make(env).run(current, after=source.now).state == "applied"
        assert len(source.reads) == reads + 1
    else:
        with pytest.raises(RuntimeError):
            make(env).run(current, after=source.now)
    assert source.phone_device.executions == 1


def test_expiry_during_busy_metadata_io_is_checked_again_using_fresh_utc(env, monkeypatch):
    db, source, _ = env
    db.leases.update_one({}, {"$set": {"lease_until": NOW + timedelta(seconds=1)}})
    original = type(db.jobs).find_one
    def slow(collection, selector=None, *args, **kwargs):
        value = original(collection, selector, *args, **kwargs)
        if collection.name == "jobs" and isinstance(selector, dict) and "$or" in selector:
            source.now += 2
        return value
    monkeypatch.setattr(type(db.jobs), "find_one", slow)
    with pytest.raises(RuntimeError):
        run(env)
    assert source.phone_device.executions == 0


def test_ack_is_not_blank_proof_and_unknown_attempt_cannot_replay_on_a_new_lease(env):
    db, source, _ = env
    source.phone_device.miss_delete = True
    original = scope(env)
    with pytest.raises(RuntimeError):
        make(env).run(original, after=source.now)
    assert source.phone_device.executions == 1 and source.entry != ""
    assert "provider_outcome" not in db.intents.find_one()
    db.leases.update_one({}, {"$set": {"owner": "new-worker", "fencing_token": 12}})
    source.phone_device.miss_delete = False
    source.entry = ""  # picture alone must not resolve unknown finite input
    with pytest.raises(RuntimeError):
        make(env).run(scope(env, owner="new-worker", fencing_token=12), after=source.now)
    assert source.phone_device.executions == 1


def test_lost_transport_ack_never_marks_blank_or_replays_and_sanitizes_error(env):
    db, source, _ = env
    source.phone_device.result = "synthetic-private-invalid-ack"
    original = scope(env)
    with pytest.raises(RuntimeError) as raised:
        make(env).run(original, after=source.now)
    assert "synthetic-private" not in str(raised.value)
    assert source.phone_device.executions == 1 and "provider_outcome" not in db.intents.find_one()
    with pytest.raises(RuntimeError):
        make(env).run(original, after=source.now)
    assert source.phone_device.executions == 1


def test_existing_uncertain_device_lane_prevents_cleanup_reservation(env):
    db, source, _ = env
    db.intents.insert_one({"_id": "b" * 64, "state": "intent", "device_id": "device-A"})
    with pytest.raises(RuntimeError):
        run(env)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 1


def test_lost_reservation_ack_never_reaches_transport_and_same_id_cannot_retry(env, monkeypatch):
    db, source, journal = env
    original = journal._intents.insert_one
    def lost(record):
        original(record)
        raise AutoReconnect("synthetic-private-insert")
    monkeypatch.setattr(journal._intents, "insert_one", lost)
    current = scope(env)
    with pytest.raises(RuntimeError):
        make(env).run(current, after=source.now)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 1
    monkeypatch.setattr(journal._intents, "insert_one", original)
    with pytest.raises(RuntimeError):
        make(env).run(current, after=source.now)
    assert source.phone_device.executions == 0


@pytest.mark.parametrize("change", ["pending-false", "pending-null", "pending-absent", "nested-type", "new-queued", "blank-changed", "fence"])
def test_only_exact_fresh_blank_and_original_typed_snapshot_can_mark_job_done(env, monkeypatch, change):
    db, source, _ = env
    original = type(db.jobs).find_one_and_update
    def raced(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and "otp_idle_cleanup_done_at" in update.get("$set", {}):
            if change.startswith("pending-"):
                if change == "pending-absent":
                    db.jobs.update_one({}, {"$unset": {"otp_idle_cleanup_pending": ""}})
                else:
                    db.jobs.update_one({}, {"$set": {"otp_idle_cleanup_pending": False if change == "pending-false" else None}})
            elif change == "nested-type":
                db.jobs.update_one({}, {"$set": {"tv_otp_request_ref.schema": 1.0}})
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(db.jobs), "find_one_and_update", raced)
    if change in {"new-queued", "fence", "blank-changed"}:
        def changed_after_ack():
            if change == "new-queued":
                db.jobs.insert_one({"_id": "queued-after-ack", "state": "ready_request_otp"})
            elif change == "fence":
                db.leases.update_one({}, {"$set": {"fencing_token": 12}})
            else:
                source.entry = "1"
        source.phone_device.after_batch = changed_after_ack
    with pytest.raises(RuntimeError):
        run(env)
    assert "otp_idle_cleanup_done_at" not in db.jobs.find_one({"_id": "synthetic-terminal-cleanup"})


def test_lost_done_write_ack_recovers_from_current_completed_scope_without_lease_scene_or_second_input(env, monkeypatch):
    db, source, _ = env
    executor = make(env)
    original = executor._jobs.find_one_and_update
    def lost(*args, **kwargs):
        original(*args, **kwargs)
        raise AutoReconnect("synthetic-private-job-write")
    monkeypatch.setattr(executor._jobs, "find_one_and_update", lost)
    with pytest.raises(RuntimeError):
        executor.run(scope(env), after=source.now)
    before, count = db.jobs.find_one(), source.phone_device.executions
    assert before["otp_idle_cleanup_pending"] is False
    db.leases.delete_many({})
    result = make(env, observe_scene=lambda **kw: pytest.fail("factual receipt observed"))
    assert result.run(scope(env), after=None).state == "already_applied"
    assert db.jobs.find_one() == before and source.phone_device.executions == count


def accepted_unapplied(env, monkeypatch):
    db, source, _ = env
    executor = make(env)
    original = executor._jobs.find_one_and_update
    def fail(*args, **kwargs):
        raise AutoReconnect("synthetic-private-before-job-write")
    monkeypatch.setattr(executor._jobs, "find_one_and_update", fail)
    with pytest.raises(RuntimeError):
        executor.run(scope(env), after=source.now)
    assert db.intents.find_one()["provider_outcome"] == "number_blank"
    assert db.jobs.find_one()["otp_idle_cleanup_pending"] is True
    return executor


@pytest.mark.parametrize("blank", [True, False])
def test_accepted_blank_without_marker_needs_live_fence_and_fresh_actual_blank_but_never_clear_replay(env, monkeypatch, blank):
    db, source, _ = env
    accepted_unapplied(env, monkeypatch)
    count, reads = source.phone_device.executions, len(source.reads)
    db.leases.update_one({}, {"$set": {"owner": "new-worker", "fencing_token": 12}})
    if not blank:
        source.entry = "1"
    executor = make(env)
    if blank:
        assert executor.run(scope(env, owner="new-worker", fencing_token=12), after=source.now).state == "applied"
        assert len(source.reads) == reads + 1
    else:
        with pytest.raises(RuntimeError):
            executor.run(scope(env, owner="new-worker", fencing_token=12), after=source.now)
    assert source.phone_device.executions == count


@pytest.mark.parametrize("field,value", [("scope_schema", 2), ("schema", True),
    ("device_id", "wrong-device"), ("qualification_id", "wrong-Q"),
    ("provider_outcome", "otp_sent"), ("provider_recorded_at", NOW - timedelta(seconds=10)),
    ("job_snapshot.tv_otp_request_ref.schema", 1.0),
    ("job_snapshot.private_phone", OLD), ("otp_generation", 3.0)])
def test_completed_receipt_requires_exact_original_typed_secret_free_journal_evidence(env, field, value):
    db, source, _ = env
    run(env)
    db.intents.update_one({}, {"$set": {field: value}})
    db.leases.delete_many({})
    with pytest.raises(RuntimeError):
        make(env, observe_scene=lambda **kw: pytest.fail("factual receipt observed")).run(scope(env), after=None)
    assert source.phone_device.executions == 1


@pytest.mark.parametrize("field,value", [("otp_idle_cleanup_done_at", NOW - timedelta(seconds=1)),
    ("updated_at", NOW + timedelta(seconds=1)), ("customer_cancel_refund_pending", False),
    ("tv_otp_request_ref.schema", 1.0), ("otp_idle_cleanup_pending", None)])
def test_completed_marker_cannot_overwrite_or_adopt_contradictory_current_metadata(env, field, value):
    db, source, _ = env
    original = scope(env)
    run(env)
    db.jobs.update_one({}, {"$set": {field: value}})
    with pytest.raises(RuntimeError):
        make(env).run(original, after=None)
    assert source.phone_device.executions == 1


def test_id_excludes_execution_device_and_terminal_revision_but_uncertain_attempt_never_replays(env):
    db, source, _ = env
    source.phone_device.result = "bad-ack"
    with pytest.raises(RuntimeError):
        run(env)
    identity = db.intents.find_one()["_id"]
    db.jobs.update_one({}, {"$set": {"state": "manual_review", "updated_at": NOW + timedelta(seconds=1),
        "assigned_device_id": "device-B"}})
    db.leases.insert_one({"_id": "device-B", "owner": "new-worker", "fencing_token": 12,
        "lease_until": NOW + timedelta(seconds=60)})
    with pytest.raises(RuntimeError):
        make(env).run(scope(env, owner="new-worker", fencing_token=12), after=source.now)
    assert db.intents.count_documents({}) == 1 and db.intents.find_one()["_id"] == identity
    assert source.phone_device.executions == 1


def test_single_use_and_nonblocking_lock_hold_even_after_cancellation(env):
    db, source, _ = env
    executor = make(env)
    current = scope(env)
    def nested():
        with pytest.raises(RuntimeError):
            executor.run(current, after=source.now)
        raise asyncio.CancelledError()
    source.phone_device.after_push = nested
    with pytest.raises(asyncio.CancelledError):
        executor.run(current, after=source.now)
    with pytest.raises(RuntimeError):
        executor.run(current, after=source.now)
    assert source.phone_device.executions == 0 and db.intents.find_one()["state"] == "intent"
