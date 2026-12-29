"""Actual saved-phase factual recovery; no factory, source, input or payload."""

from copy import deepcopy
from datetime import timedelta

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_activation_completion import (
    activation_env as activation_env,  # noqa: PLC0414 -- transitive pytest fixture.
)
from tests.test_jio_tv_activation_completion import (
    binding_template as binding_template,  # noqa: PLC0414 -- transitive pytest fixture.
)
from tests.test_jio_tv_activation_completion import (
    completion as completion,  # noqa: PLC0414 -- transitive pytest fixture.
)
from tests.test_jio_tv_activation_completion import finish
from tests.test_jio_tv_activation_runtime import clock_worker
from tests.test_jio_tv_runtime import forbidden, worker
from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_activation_open import (
    TvActivationOpenCommitter,
    TvActivationOpenError,
)


def test_absent_phase_returns_none_without_any_write(activation_env):
    database, device, journal, job = activation_env
    before = deepcopy(job), list(database.intents.find()), list(device.keys)
    assert TvActivationOpenCommitter(journal, guard=forbidden).recover_job(job) is None
    assert (database.jobs.find_one(), list(database.intents.find()), device.keys) == before


def test_receiptless_original_phase_is_held_not_replayed(activation_env):
    database, device, journal, job = activation_env
    original = TvActivationScope.from_job(journal, job)
    TvActivationOpenCommitter(journal, guard=lambda: True).reserve(original)
    before = deepcopy(database.jobs.find_one()), list(database.intents.find()), list(device.keys)
    with pytest.raises(TvActivationOpenError):
        TvActivationOpenCommitter(journal, guard=forbidden).recover_job(job)
    assert (database.jobs.find_one(), list(database.intents.find()), device.keys) == before


def test_existing_open_is_factual_and_does_not_create_completion(activation_env, completion):
    database, device, journal, _ = activation_env
    before = deepcopy(database.jobs.find_one()), list(database.intents.find()), list(device.keys)
    recovered = TvActivationOpenCommitter(journal, guard=lambda: True)
    assert recovered.recover_job(database.jobs.find_one()).state == "already_applied"
    assert (database.jobs.find_one(), list(database.intents.find()), device.keys) == before
    with pytest.raises(TvActivationOpenError):
        recovered.require_owned()


@pytest.mark.parametrize("stage,applied", [("receipt", True), ("job", False), ("job", True),
                                          ("terminal", False), ("terminal", True)])
def test_saved_completion_recovers_actual_current_job_after_lost_ack(
    activation_env, completion, monkeypatch, stage, applied,
):
    database, device, journal, _ = activation_env
    controller, scope, _ = completion
    collection = controller._jobs if stage == "job" else controller._intents
    write = collection.update_one

    def lose_ack(query, update, **kwargs):
        fields = update.get("$set", {})
        hit = (stage == "job" or (stage == "receipt" and "completion_receipt" in fields)
               or (stage == "terminal" and fields.get("state") == "completed"))
        if not hit:
            return write(query, update, **kwargs)
        if applied:
            write(query, update, **kwargs)
        raise AutoReconnect("synthetic-private-ack")

    with monkeypatch.context() as patcher:
        patcher.setattr(collection, "update_one", lose_ack)
        with pytest.raises(TvActivationOpenError):
            finish(completion)
    keys = list(device.keys)
    recovered = TvActivationOpenCommitter(journal, guard=lambda: True)
    recovered.recover_job(database.jobs.find_one())
    current = database.jobs.find_one()
    assert current["state"] == database.intents.find_one({"_id": scope.intent_id})["state"] == "completed"
    assert current["attempts"]["stb"] == 1
    assert "mobile_ciphertext" not in current and device.keys == keys
    assert recovered.recover_job(deepcopy(current)).state == "already_applied"
    assert database.jobs.find_one() == current


@pytest.mark.parametrize("state", ["completed", "delivered"])
def test_terminal_recovery_uses_no_new_owner_lease_payload_or_guard(activation_env, completion, state):
    database, device, journal, _ = activation_env
    finish(completion)
    if state == "delivered":
        device.now += 1
        when = journal._now()
        database.jobs.update_one({}, {"$set": {"state": "delivered", "updated_at": when,
            "bot_handled_at": when, "purge_at": when + timedelta(days=90),
            "activation_delivery_done_at": when}})
    current = database.jobs.find_one()
    device.now += 90
    database.leases.update_one({}, {"$set": {"owner": "replacement-worker",
                                            "lease_until": journal._now() - timedelta(seconds=1)}})
    assert "lease_owner" not in current and "mobile_ciphertext" not in current
    assert TvActivationOpenCommitter(journal, guard=forbidden).recover_job(current).state == "already_applied"
    assert database.jobs.find_one() == current


@pytest.mark.parametrize("change", [{"assigned_device_id": "other-device"},
                                    {"tv_qualification_id": "other-qualified-source"},
                                    {"number_backend": "adb"}, {"_id": True}])
def test_foreign_or_malformed_job_selector_never_changes_history(activation_env, completion, change):
    database, _, journal, _ = activation_env
    before = deepcopy(database.jobs.find_one()), list(database.intents.find())
    with pytest.raises(TvActivationOpenError):
        TvActivationOpenCommitter(journal, guard=forbidden).recover_job({**before[0], **change})
    assert (database.jobs.find_one(), list(database.intents.find())) == before


@pytest.mark.parametrize("change", [{"mobile_revision": "0" * 64}, {"mobile_ciphertext": "forbidden"},
                                    {"state": "completed"}, {"target_app": "zee5"}])
def test_malformed_saved_snapshot_cannot_recover_terminal_job(activation_env, completion, change):
    database, _, journal, _ = activation_env
    finish(completion)
    snapshot = database.intents.find_one({"action": "activate_app"})["job_snapshot"]
    database.intents.update_one({"action": "activate_app"}, {"$set": {"job_snapshot": {**snapshot, **change}}})
    before = deepcopy(database.jobs.find_one()), list(database.intents.find())
    with pytest.raises(TvActivationOpenError):
        TvActivationOpenCommitter(journal, guard=forbidden).recover_job(before[0])
    assert (database.jobs.find_one(), list(database.intents.find())) == before


@pytest.mark.parametrize("terminal", [False, True])
def test_actual_worker_factual_route_never_constructs_native_factory(
    activation_env, completion, monkeypatch, terminal,
):
    database, _, journal, _ = activation_env
    if terminal:
        finish(completion)
    clock_worker(monkeypatch, journal)
    value = worker(database, forbidden)
    value._tv_journal = journal
    before = deepcopy(database.jobs.find_one()), list(database.intents.find())
    value.process_job(deepcopy(before[0]))
    assert (database.jobs.find_one(), list(database.intents.find())) == before


def test_worker_terminal_fact_closes_without_a_native_factory(activation_env, completion, monkeypatch):
    database, _, journal, _ = activation_env
    finish(completion)
    clock_worker(monkeypatch, journal)
    value = worker(database, None)
    value._tv_journal = journal
    value._device_fencing_token = None
    before = deepcopy(database.jobs.find_one()), list(database.intents.find())
    value.process_job(deepcopy(before[0]))
    assert (database.jobs.find_one(), list(database.intents.find())) == before


@pytest.mark.parametrize("mode", ["dry_run", "foreign_journal", "foreign_owner", "owner_login"])
def test_worker_unapplied_fact_never_bypasses_current_boundary(
    activation_env, completion, monkeypatch, mode,
):
    database, _, journal, _ = activation_env
    clock_worker(monkeypatch, journal)
    value = worker(database, None)
    value._tv_journal = journal
    if mode == "dry_run":
        value.config.dry_run = True
    elif mode == "foreign_journal":
        value._tv_journal = object()
    elif mode == "foreign_owner":
        value.config.worker_id = "replacement-worker"
    else:
        value.owner_logins = database.owner_logins
        database.owner_logins.insert_one({"_id": "default", "source": "ott_owner_bot",
            "device_id": "device-A", "reserves_device": True})
    before = deepcopy(database.jobs.find_one()), list(database.intents.find())
    with pytest.raises(RuntimeError):
        value.process_job(deepcopy(before[0]))
    assert (database.jobs.find_one(), list(database.intents.find())) == before
