"""Outer legacy paths must not touch an unresolved TV screen. Offline only."""

from copy import deepcopy
from types import SimpleNamespace

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_activation_completion import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_completion import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_completion import (
    completion as completion,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_completion import finish
from tests.test_jio_tv_activation_runtime import clock_worker
from tests.test_jio_tv_runtime import forbidden, worker, worker_api


@pytest.fixture
def held_worker(activation_env, completion, monkeypatch):
    database, _, journal, _ = activation_env
    clock_worker(monkeypatch, journal)
    value = worker(database, forbidden, global_mode="adb")
    value._tv_journal = journal
    value.config.stb_clear_data_enabled = True
    value.config.live_profile_ack = "not-physically-qualified"
    value.config.phone_serial = "synthetic-0000"
    value.config.configured_apps = lambda: ["sonyliv"]
    value.config.poll_seconds = 1
    value._last_heartbeat_monotonic = 0
    value.status = database.status
    value.heartbeat = worker_api().JioWorker.heartbeat.__get__(value)
    value._application_list_ready = forbidden
    value.refresh_device_lease = forbidden
    value.owner_login_tick = forbidden
    value.refresh_number_backend = forbidden
    value.client = SimpleNamespace(admin=SimpleNamespace(command=lambda value: {"ok": 1}))
    return value


def test_held_heartbeat_is_passive_and_does_not_advertise_legacy_readiness(held_worker):
    value = held_worker
    value._myjio_mobile_entry_ready = True
    value.heartbeat("ready", force=True)
    status = value.status.find_one()
    assert status["state"] == "held"
    assert status["last_error_code"] == "tv_history_held"
    assert status["stb_app_list_ready"] is False and status["myjio_mobile_entry_ready"] is False
    assert "source_session" not in repr(status) and "job_snapshot" not in status


def test_held_run_once_stops_before_owner_login_mode_or_claim(held_worker):
    held_worker.claim_job = forbidden
    assert held_worker.run_once() is False
    assert held_worker.status.find_one()["state"] == "held"


@pytest.mark.parametrize("entry", ["preflight", "_check_phone_preflight", "prepare_idle_standby",
                                   "prepare_post_completion_standby", "prepare_startup_standby_if_idle"])
def test_direct_legacy_entrypoints_hold_before_any_device_operation(held_worker, entry):
    held_worker._startup_standby_attempted = False
    held_worker.prepare_application_list = forbidden
    held_worker.prepare_myjio_mobile_entry = forbidden
    held_worker._invalidate_application_list_ready = forbidden
    held_worker.device = SimpleNamespace(run=forbidden, require_unlocked=forbidden,
        foreground_package=forbidden, shell=forbidden)
    with pytest.raises(worker_api().WorkerError) as error:
        getattr(held_worker, entry)()
    assert error.value.code == "tv_history_held"


def test_claim_does_not_take_a_new_device_fence_while_history_is_unresolved(held_worker):
    held_worker.acquire_device_lease = forbidden
    before = deepcopy(held_worker.jobs.find_one())
    assert held_worker.claim_job() is None
    assert held_worker._unavailable_number_lane is True
    assert held_worker.jobs.find_one() == before


def test_legacy_process_cannot_bypass_the_same_device_history(held_worker):
    before = deepcopy(held_worker.jobs.find_one())
    with pytest.raises(worker_api().WorkerError) as error:
        held_worker.process_job({**before, "number_backend": "adb"})
    assert error.value.code == "tv_history_held"
    assert held_worker.jobs.find_one() == before


def test_recovery_loop_waits_instead_of_repairing_transport(held_worker, monkeypatch):
    held_worker.device.recover_transport = forbidden
    held_worker._invalidate_application_list_ready = forbidden
    calls = []

    def stop_after_one_wait(seconds):
        calls.append(seconds)
        raise KeyboardInterrupt

    monkeypatch.setattr(worker_api().time, "sleep", stop_after_one_wait)
    with pytest.raises(KeyboardInterrupt):
        held_worker.run_forever(initial_preflight_error=worker_api().WorkerError("phone_not_ready", "synthetic"))
    assert calls == [1]
    assert held_worker.status.find_one()["state"] == "held"


def test_outer_factual_closure_unblocks_only_a_drained_terminal_phase(
    held_worker, activation_env, completion, monkeypatch,
):
    controller = completion[0]
    write = controller._intents.update_one

    def lose_final_ack(query, update, **kwargs):
        if update.get("$set", {}).get("state") == "completed":
            raise AutoReconnect("synthetic-final-ack")
        return write(query, update, **kwargs)

    with monkeypatch.context() as patcher:
        patcher.setattr(controller._intents, "update_one", lose_final_ack)
        with pytest.raises(RuntimeError):
            finish(completion)
    assert held_worker.jobs.find_one()["state"] == "completed"
    before = deepcopy(held_worker.jobs.find_one())
    assert held_worker._tv_lane_pending(reconcile=True) is False
    assert held_worker.jobs.find_one() == before
    assert activation_env[0].intents.find_one({"action": "activate_app"})["state"] == "completed"


def test_foreign_device_history_does_not_block_the_configured_lane(held_worker, activation_env):
    activation_env[0].intents.update_one({"action": "activate_app"}, {"$set": {"device_id": "other-device"}})
    assert held_worker._tv_lane_pending() is False


def test_invalid_configured_journal_is_held_not_treated_as_empty(held_worker):
    held_worker._tv_journal = object()
    held_worker.heartbeat("ready", force=True)
    status = held_worker.status.find_one()
    assert status["state"] == "held" and status["last_error_code"] == "tv_history_held"
    with pytest.raises(worker_api().WorkerError):
        held_worker.preflight()


def test_history_arriving_during_mode_read_blocks_transport_recovery(held_worker, activation_env, monkeypatch):
    # Catches lending the old empty-lane read across mode-control storage IO.
    database = activation_env[0]
    pending = database.intents.find_one({"action": "activate_app"})
    database.intents.delete_one({"_id": pending["_id"]})
    held_worker.owner_login_tick = lambda: False
    held_worker._invalidate_application_list_ready = forbidden
    held_worker.device.recover_transport = forbidden

    def mode_read():
        database.intents.insert_one(pending)
        return False

    def stop_after_wait(seconds):
        assert seconds == 1
        raise KeyboardInterrupt

    held_worker.refresh_number_backend = mode_read
    monkeypatch.setattr(worker_api().time, "sleep", stop_after_wait)
    with pytest.raises(KeyboardInterrupt):
        held_worker.run_forever(initial_preflight_error=worker_api().WorkerError("phone_not_ready", "synthetic"))
    assert held_worker.status.find_one()["state"] == "held"


@pytest.mark.parametrize("route", ["preflight", "mode_switch"])
def test_history_arriving_during_storage_blocks_internal_web_call(held_worker, activation_env, monkeypatch, route):
    database = activation_env[0]
    pending = database.intents.find_one({"action": "activate_app"})
    database.intents.delete_one({"_id": pending["_id"]})
    held_worker._web_call = forbidden
    if route == "preflight":
        held_worker._number_backend = "web"
        held_worker.client.admin.command = lambda command: database.intents.insert_one(pending)
        held_worker.refresh_number_backend = lambda **kwargs: False
        with pytest.raises(worker_api().WorkerError, match="history"):
            held_worker.preflight()
    else:
        from tests.test_jio_mode_routing_barrier import worker_with_queue
        value = worker_with_queue("adb", "web")
        value.config.device_id = "device-A"
        value.jobs, value.device_leases, value._tv_journal = database.jobs, database.leases, activation_env[2]
        value.jobs.update_one({}, {"$set": {"state": "completed"}})
        value._web_call = forbidden
        read = value.mode_control.find_one

        def control_read(*args, **kwargs):
            database.intents.insert_one(pending)
            return read(*args, **kwargs)

        monkeypatch.setattr(value.mode_control, "find_one", control_read)
        assert value.refresh_number_backend(force=True) is False
        saved = next(iter(value.mode_control.find()))
        assert saved.get("switch_blocked") == "tv_history_held"
        assert "applied_backend" not in saved


@pytest.mark.parametrize("late", [False, True])
def test_expired_cleanup_checks_history_at_entry_and_after_device_guard(held_worker, activation_env, late):
    database = activation_env[0]
    pending = database.intents.find_one({"action": "activate_app"})
    database.jobs.update_one({}, {"$set": {"state": "completed"}})
    database.jobs.insert_one({"_id": "legacy-cancelled", "state": "cancelled", "number_backend": "adb",
        "otp_idle_cleanup_pending": True, "otp_generation": 1})
    held_worker._open_mobile_entry = forbidden
    if late:
        database.intents.delete_one({"_id": pending["_id"]})
        held_worker._require_device_input_owned = lambda: database.intents.insert_one(pending)
        assert held_worker.prepare_expired_otp_standby_if_idle() is False
    else:
        with pytest.raises(worker_api().WorkerError, match="history"):
            held_worker.prepare_expired_otp_standby_if_idle()
