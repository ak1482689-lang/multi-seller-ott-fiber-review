"""Whole-phase reservations from actual consumed-OTP Apps history, offline."""

import hashlib
import json
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
from datetime import timedelta
from importlib import import_module

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_activation_binding import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_binding import clone_template
from tests.test_jio_tv_activation_binding import (
    resend_binding_template as resend_binding_template,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_input_journal import MOBILE, NOW, OTP


def api():
    return import_module("workers.jio_tv_activation_intent")


@pytest.fixture
def activation_env(binding_template):
    database, device, journal, _ = clone_template(binding_template)
    journal._clock = lambda: NOW + timedelta(seconds=device.now - 100)
    deadline = journal._now() + timedelta(seconds=60)
    database.jobs.update_one({}, {"$set": {
        "lease_owner": "worker-A", "device_fencing_token": 7, "lease_until": deadline,
    }})
    database.leases.update_one({}, {"$set": {
        "owner": "worker-A", "fencing_token": 7, "lease_until": deadline,
    }})
    return database, device, journal, database.jobs.find_one()


def scope(env):
    return api().TvActivationScope.from_job(env[2], env[3])


def gate(env, guard=lambda: True):
    return api().TvActivationIntent(env[2], guard=guard)


def test_consumed_otp_scope_reserves_one_whole_phase_without_job_or_input_changes(activation_env):
    # Catches requiring consumed OTP, writing delivery prematurely, or a second store.
    database, device, journal, job = activation_env
    assert "otp_ciphertext" not in job and job["state"] == "ready_stb"
    before = deepcopy(job), list(device.keys), list(device.reads)
    current = scope(activation_env)
    controller = gate(activation_env)
    assert controller.require_owned(current) is True
    receipt = controller.reserve(current)
    assert receipt.state == "reserved"
    row = journal._intents.find_one({"action": "activate_app"})
    assert row["_id"] == hashlib.sha256(
        b'tv-activation-v1:{"_id":["str","job-synthetic"],"cycle_number":["int",0]}'
    ).hexdigest()
    assert (row["schema"], row["scope_schema"], row["state"]) == (1, 4, "intent")
    assert row["job_snapshot"]["tv_apps_checkpoint"] == job["tv_apps_checkpoint"]
    assert journal._intents.write_concern.document == {"w": "majority", "j": True}
    assert (database.jobs.find_one(), device.keys, device.reads) == before
    raw = json.dumps(row, default=str)
    assert MOBILE not in raw and OTP not in raw and "ciphertext" not in raw
    assert "source_session" not in repr(current) and "worker-A" not in repr(receipt)
    with pytest.raises(FrozenInstanceError):
        receipt.state = "applied"


def test_restart_or_repeated_reservation_is_history_not_permission_to_repeat(activation_env):
    # Catches treating an existing unresolved phase as a fresh transport grant.
    current = scope(activation_env)
    gate(activation_env).reserve(current)
    before = list(activation_env[0].intents.find())
    assert gate(activation_env).read(current).state == "reserved_history"
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_already_reserved$"):
        gate(activation_env).reserve(current)
    assert list(activation_env[0].intents.find()) == before


def test_absent_factual_read_is_not_a_reservation_or_job_mutation(activation_env):
    # Catches read-side insertion, reconciliation, refresh or completion markers.
    database = activation_env[0]
    before = [list(database[name].find()) for name in ("jobs", "leases", "intents")]
    assert gate(activation_env).read(scope(activation_env)) is None
    assert [list(database[name].find()) for name in ("jobs", "leases", "intents")] == before


@pytest.mark.parametrize("applied", [False, True])
def test_lost_insert_ack_never_returns_new_permission_or_reinserts(activation_env, monkeypatch, applied):
    # Catches retry/upsert after ambiguous insert; later reads are factual only.
    current, controller = scope(activation_env), gate(activation_env)
    insert = controller._intents.insert_one
    attempts = []

    def uncertain(row):
        attempts.append(True)
        if applied:
            insert(row)
        raise AutoReconnect("PRIVATE-INSERT-ACK")

    monkeypatch.setattr(controller._intents, "insert_one", uncertain)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_write_uncertain$") as caught:
        controller.reserve(current)
    assert "PRIVATE" not in str(caught.value)
    assert attempts == [True]
    assert activation_env[0].intents.count_documents({"action": "activate_app"}) == int(applied)
    receipt = gate(activation_env).read(current)
    assert (receipt is not None) is applied
    assert activation_env[0].jobs.find_one() == activation_env[3]


def test_unacknowledged_insert_without_exception_cannot_authorize_movement(activation_env, monkeypatch):
    # Catches equating return from insert_one with majority+j acknowledgement.
    from types import SimpleNamespace

    controller = gate(activation_env)
    monkeypatch.setattr(controller._intents, "insert_one", lambda row: SimpleNamespace(acknowledged=False))
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_write_uncertain$"):
        controller.reserve(scope(activation_env))
    assert activation_env[0].jobs.find_one() == activation_env[3]


def test_job_cancelled_during_insert_keeps_unresolved_lane_without_returning_permission(activation_env, monkeypatch):
    # Catches omission of the ownership fence AFTER acknowledged reservation IO.
    database, _, _, job = activation_env
    controller = gate(activation_env)
    insert = controller._intents.insert_one

    def cancelled(row):
        result = insert(row)
        database.jobs.update_one({}, {"$set": {"customer_cancelled_at": NOW}})
        return result

    monkeypatch.setattr(controller._intents, "insert_one", cancelled)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_lost$"):
        controller.reserve(scope(activation_env))
    row = database.intents.find_one({"action": "activate_app"})
    assert row["state"] == "intent"
    assert database.jobs.find_one()["attempts"] == job["attempts"]
    assert "tv_activation_step_at" not in database.jobs.find_one()


def test_new_worker_fence_cannot_mint_another_attempt_for_same_job_cycle(activation_env):
    # Catches including ownership/fencing revision in the phase operation key.
    database, _, journal, _ = activation_env
    original = scope(activation_env)
    gate(activation_env).reserve(original)
    database.jobs.update_one({}, {"$set": {"lease_owner": "worker-B", "device_fencing_token": 8}})
    database.leases.update_one({}, {"$set": {"owner": "worker-B", "fencing_token": 8}})
    current = api().TvActivationScope.from_job(journal, database.jobs.find_one())
    assert current.intent_id == original.intent_id
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_already_reserved$"):
        gate(activation_env).reserve(current)
    assert database.intents.count_documents({"action": "activate_app"}) == 1


def test_same_owner_lease_renewal_is_current_eligibility_not_new_snapshot_identity(activation_env):
    # Catches invalidating a safe ongoing owner on a legitimate deadline renewal.
    database, _, _, job = activation_env
    current = scope(activation_env)
    later = job["lease_until"] + timedelta(seconds=60)
    database.jobs.update_one({}, {"$set": {"lease_until": later}})
    database.leases.update_one({}, {"$set": {"lease_until": later}})
    assert gate(activation_env).require_owned(current) is True
    gate(activation_env).reserve(current)
    row = database.intents.find_one({"action": "activate_app"})
    assert row["job_snapshot"]["lease_until"] == job["lease_until"]
    assert gate(activation_env).read(current).state == "reserved_history"


@pytest.mark.parametrize("field,value", [
    ("job_kind", "renewal"), ("target_app", "zee5"), ("clear_app_data", False),
    ("open_app", False), ("otp_generation", 9), ("otp_expiry_requeues", 1),
    ("assigned_device_id", "device-B"), ("tv_qualification_id", "qualification-B"),
    ("lease_owner", "worker-B"), ("device_fencing_token", 8),
])
def test_changed_mutable_binding_cannot_mint_a_new_key_or_bypass_current_scope(activation_env, field, value):
    # Catches incorporating mutable settings into once/job+cycle identity.
    original = scope(activation_env)
    changed = deepcopy(original._metadata)
    changed[field] = value
    candidate = replace(original, _metadata=changed)
    assert candidate.intent_id == original.intent_id
    with pytest.raises(api().TvActivationIntentError):
        gate(activation_env).reserve(candidate)
    assert activation_env[0].intents.count_documents({"action": "activate_app"}) == 0


def test_scope_snapshot_does_not_follow_mutable_caller_job_or_native_session_objects(activation_env):
    # Catches sharing nested policy/history dictionaries with a mutable caller.
    database, _, _, job = activation_env
    current = scope(activation_env)
    job["attempts"]["stb"] = 999
    job["tv_apps_checkpoint"]["source_session"] = "another-source"
    job["mobile_ciphertext"] = "PRIVATE-REPLACEMENT"
    assert gate(activation_env).require_owned(current) is True
    gate(activation_env).reserve(current)
    raw = json.dumps(database.intents.find_one({"action": "activate_app"}), default=str)
    assert "another-source" not in raw and "PRIVATE" not in raw


def test_job_cancelled_during_last_receipt_read_never_receives_new_reservation_grant(activation_env, monkeypatch):
    # Catches an ownership check placed before, rather than after, slow receipt IO.
    database = activation_env[0]
    current, controller = scope(activation_env), gate(activation_env)
    read = controller._intents.find_one

    def cancelled(query, *args, **kwargs):
        row = read(query, *args, **kwargs)
        if row is not None and row.get("action") == "activate_app":
            database.jobs.update_one({}, {"$set": {"customer_cancelled_at": NOW}})
        return row

    monkeypatch.setattr(controller._intents, "find_one", cancelled)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_lost$"):
        controller.reserve(current)
    assert database.intents.count_documents({"action": "activate_app", "state": "intent"}) == 1
    assert "tv_activation_step_at" not in database.jobs.find_one()


def test_same_instance_does_not_retry_after_lost_ack_even_if_no_row_is_visible(activation_env, monkeypatch):
    # Catches interpreting a transiently absent row as proof of no attempted write.
    controller, current = gate(activation_env), scope(activation_env)
    calls = []

    def uncertain(row):
        calls.append(True)
        raise AutoReconnect("PRIVATE-ACK")

    monkeypatch.setattr(controller._intents, "insert_one", uncertain)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_write_uncertain$"):
        controller.reserve(current)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_held$"):
        controller.reserve(current)
    assert calls == [True]


def test_forged_refreshable_deadline_cannot_enter_the_durable_secret_free_snapshot(activation_env):
    # Catches ignoring the excluded renewal field's type before persisting scope.
    current = scope(activation_env)
    metadata = deepcopy(current._metadata)
    metadata["lease_until"] = "PRIVATE-INVALID-DEADLINE"
    with pytest.raises(api().TvActivationIntentError):
        gate(activation_env).reserve(replace(current, _metadata=metadata))
    assert activation_env[0].intents.count_documents({"action": "activate_app"}) == 0


def test_original_resend_history_can_reserve_without_restoring_consumed_otp(resend_binding_template):
    # Catches accepting only the initial Generate parent instead of bounded Resend.
    env = activation_env.__wrapped__(resend_binding_template)
    database, _, _, job = env
    assert job["tv_apps_checkpoint"]["activation_binding"]["request_ref"]["action"] == "resend_otp"
    assert "otp_ciphertext" not in job
    current = scope(env)
    assert gate(env).reserve(current).state == "reserved"
    assert database.jobs.find_one() == job


def test_concurrent_controllers_reserve_only_one_whole_phase(activation_env):
    # Catches check-then-write without the durable same-job and cross-device gate.
    from concurrent.futures import ThreadPoolExecutor

    current = scope(activation_env)

    def reserve(_):
        try:
            return gate(activation_env).reserve(current).state
        except api().TvActivationIntentError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(reserve, range(2)))
    assert sorted(results) == ["reserved", "tv_activation_already_reserved"]
    assert activation_env[0].intents.count_documents({"action": "activate_app"}) == 1
