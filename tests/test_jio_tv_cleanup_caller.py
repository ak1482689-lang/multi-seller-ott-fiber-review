"""Explicit idle caller over real terminal cleanup; all ports are synthetic."""
import asyncio
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from importlib import import_module

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_async_owner import NativeFence
from tests.test_jio_tv_idle_cleanup import env as _cleanup_env
from tests.test_jio_tv_idle_cleanup import make as cleanup_make
from tests.test_jio_tv_input_journal import NOW
from tests.test_jio_tv_runtime import api, clock_worker, forbidden, worker
from tests.test_jio_tv_runtime import worker_api as worker_module
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_observer import _await_owned

cleanup_env = _cleanup_env


def runtime_for(env, **overrides):
    owner = overrides.pop("owner", None)
    if owner is None:
        owner = import_module("workers.jio_tv_async_owner").TvAsyncOwner()
    options = {"owner": owner, "qualification_id": "cleanup-Q", "cleanup_ports": cleanup_make(env)._ports}
    options.update(overrides)
    return api().TvJobRuntime(env[2], **options)


def caller(env, monkeypatch, factory, *, mode="adb"):
    database, _, _ = env
    value = worker(database, factory, global_mode=mode)
    value.config.worker_id, value._device_fencing_token = "cleanup-worker", 11
    value._unavailable_number_lane = True
    value.postcheck_waiting_otp_request = forbidden
    value._open_mobile_entry = forbidden
    value.prepare_idle_standby = forbidden
    value.prepare_post_completion_standby = forbidden
    clock_worker(monkeypatch, cleanup_make(env)._ports)
    return value


def no_job_tick(value):
    value.owner_login_tick = lambda: False
    value.refresh_number_backend = lambda: None
    value.heartbeat = lambda *args, **options: None  # pre-claim legacy health is not TV evidence
    value.claim_job = lambda: None


def assert_only_cleanup_markers_changed(before, saved):
    assert saved["otp_idle_cleanup_pending"] is False
    assert saved["otp_idle_cleanup_done_at"] >= NOW
    assert {key: value for key, value in saved.items()
            if key not in {"otp_idle_cleanup_pending", "otp_idle_cleanup_done_at"}} == {
                key: value for key, value in before.items() if key != "otp_idle_cleanup_pending"}


@pytest.mark.parametrize("mode", ["adb", "web"])
def test_direct_idle_cleanup_uses_terminal_backend_and_metadata_only_factory(cleanup_env, monkeypatch, mode):
    # Catches global-Web early return, global-Phone fallback, or passing the
    # terminal job's private payload/profile/financial fields to the factory.
    database, source, _ = cleanup_env
    source.entry = "765"
    database.jobs.update_one({}, {"$set": {"customer_profile": {"phone": "private-profile"}}})
    before, snapshots, runtimes = database.jobs.find_one(), [], []

    def factory(current, snapshot):
        assert current is value
        assert snapshot["_id"] == "synthetic-terminal-cleanup" and snapshot["state"] == "cancelled"
        assert snapshot["number_backend"] == "tv" and snapshot["tv_qualification_id"] == "cleanup-Q"
        assert not {"mobile_ciphertext", "otp_ciphertext", "unlisted_private_phone", "price", "refund",
                    "customer_profile", "audit", "lease_owner", "lease_until"}.intersection(snapshot)
        snapshots.append(deepcopy(snapshot))
        runtime = runtime_for(cleanup_env)
        runtimes.append(runtime)
        return runtime

    value = caller(cleanup_env, monkeypatch, factory, mode=mode)
    assert value.prepare_expired_otp_standby_if_idle() is True
    assert len(snapshots) == 1 and value._unavailable_number_lane is True
    assert_only_cleanup_markers_changed(before, database.jobs.find_one())
    assert source.phone_device.batches == [("LEFT",) * 4 + ("OK",) * 3]
    assert source.entry == "" and database.intents.count_documents({}) == 1
    assert database.intents.find_one()["provider_outcome"] == "number_blank"
    with pytest.raises(import_module("workers.jio_tv_async_owner").TvAsyncOwnerError):
        runtimes[0].owner.call(lambda: None)


@pytest.mark.parametrize("mode", ["adb", "web"])
@pytest.mark.parametrize("unavailable_lane", [False, True])
def test_no_job_tick_runs_explicit_cleanup_before_legacy_postcheck(
        cleanup_env, monkeypatch, mode, unavailable_lane):
    # Catches skipping the explicit cleanup on an unavailable lane, or running
    # a legacy Phone postcheck before/after the successful terminal operation.
    database, source, _ = cleanup_env
    before = database.jobs.find_one()
    value = caller(cleanup_env, monkeypatch, lambda *args: runtime_for(cleanup_env), mode=mode)
    value._unavailable_number_lane = unavailable_lane
    no_job_tick(value)
    assert value.run_once() is False
    assert value._unavailable_number_lane is unavailable_lane
    assert_only_cleanup_markers_changed(before, database.jobs.find_one())
    assert source.phone_device.executions == 1 and database.intents.count_documents({}) == 1
    assert "owner" not in database.leases.find_one() and value._device_fencing_token is None


@pytest.mark.parametrize("state", ["preparing", "ready_request_otp", "ready_verify_otp", "ready_stb",
                                   "otp_retry_hold", "awaiting_customer_otp"])
def test_any_global_queued_or_live_order_refuses_factory_before_cleanup(cleanup_env, monkeypatch, state):
    # Catches checking only this terminal job/device instead of shared global idle policy.
    database, source, _ = cleanup_env
    database.jobs.insert_one({"_id": "other-customer", "state": state, "number_backend": "adb",
                              "assigned_device_id": "other-device", "otp_expires_at": NOW + timedelta(seconds=30)})
    before = list(database.jobs.find())
    value = caller(cleanup_env, monkeypatch, forbidden)
    with pytest.raises(worker_module().WorkerError):
        value._prepare_tv_idle_cleanup_if_idle()
    assert list(database.jobs.find()) == before and database.intents.count_documents({}) == 0
    assert source.phone_device.executions == 0 and source.reads == []


def test_owner_login_recovery_reservation_refuses_direct_cleanup_factory(cleanup_env, monkeypatch):
    # Catches assuming claim_job already checked the separate owner-login lane.
    database, source, _ = cleanup_env
    value = caller(cleanup_env, monkeypatch, forbidden)
    value.owner_logins = database.owner_logins
    value.owner_logins.insert_one({"_id": "default", "source": "ott_owner_bot", "device_id": "device-A",
                                  "command_state": "running", "reserves_device": True})
    before = database.jobs.find_one()
    with pytest.raises(worker_module().WorkerError):
        value._prepare_tv_idle_cleanup_if_idle()
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert source.phone_device.executions == 0 and source.reads == []


@pytest.mark.parametrize("change", [
    {"owner": "foreign-worker"}, {"fencing_token": 12}, {"fencing_token": True},
    {"fencing_token": [11]}, {"lease_until": NOW}, {"lease_until": "private-invalid-date"},
])
def test_foreign_stale_or_malformed_device_lease_never_constructs_factory(cleanup_env, monkeypatch, change):
    database, source, _ = cleanup_env
    database.leases.update_one({}, {"$set": change})
    before = database.jobs.find_one()
    value = caller(cleanup_env, monkeypatch, forbidden)
    with pytest.raises(worker_module().WorkerError):
        value._prepare_tv_idle_cleanup_if_idle()
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert source.phone_device.executions == 0 and source.reads == []


@pytest.mark.parametrize("change,excluded", [
    ({"number_backend": ["tv"]}, True), ({"assigned_device_id": ["device-A"]}, True),
    ({"assigned_device_id": "other-device"}, True), ({"otp_generation": True}, False),
    ({"tv_qualification_id": None}, False), ({"otp_idle_cleanup_pending": 1}, False),
])
def test_non_scalar_or_invalid_terminal_scope_never_constructs_factory(cleanup_env, monkeypatch, change, excluded):
    database, source, _ = cleanup_env
    database.jobs.update_one({}, {"$set": change})
    before = database.jobs.find_one()
    value = caller(cleanup_env, monkeypatch, forbidden)
    if excluded:
        assert value._prepare_tv_idle_cleanup_if_idle() is False
    else:
        with pytest.raises(worker_module().WorkerError):
            value._prepare_tv_idle_cleanup_if_idle()
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert source.phone_device.executions == 0 and source.reads == []


@pytest.mark.parametrize("mode", ["adb", "web"])
def test_dryrun_or_missing_device_fence_never_constructs_factory(cleanup_env, monkeypatch, mode):
    database, source, _ = cleanup_env
    before = database.jobs.find_one()
    value = caller(cleanup_env, monkeypatch, forbidden, mode=mode)
    value.config.dry_run = True
    assert value._prepare_tv_idle_cleanup_if_idle() is False
    value.config.dry_run, value._device_fencing_token = False, None
    assert value._prepare_tv_idle_cleanup_if_idle() is False
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert source.phone_device.executions == 0 and source.reads == []


def test_absent_factory_keeps_existing_web_cleanup_noop(cleanup_env, monkeypatch):
    database, source, _ = cleanup_env
    before = database.jobs.find_one()
    value = caller(cleanup_env, monkeypatch, None, mode="web")
    assert value.prepare_expired_otp_standby_if_idle() is False
    assert database.jobs.find_one() == before and source.reads == []


@pytest.mark.parametrize("wrong", ["type", "jobs", "leases"])
def test_wrong_runtime_or_storage_is_held_without_legacy_fallback(cleanup_env, monkeypatch, wrong):
    database, source, _ = cleanup_env
    before = database.jobs.find_one()
    runtimes = []

    def factory(*args):
        if wrong == "type":
            return cleanup_make(cleanup_env)  # real controller is not its owning runtime
        other = TvInputJournal(database.other_jobs if wrong == "jobs" else database.jobs,
                               database.other_leases if wrong == "leases" else database.leases,
                               database.intents, clock=cleanup_make(cleanup_env)._ports.utc_clock)
        runtime = runtime_for((database, source, other))
        runtimes.append(runtime)
        return runtime

    value = caller(cleanup_env, monkeypatch, factory)
    with pytest.raises(worker_module().WorkerError) as caught:
        value._prepare_tv_idle_cleanup_if_idle()
    assert caught.value.__cause__ is None and "private" not in str(caught.value)
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert source.phone_device.executions == 0 and source.reads == []
    for runtime in runtimes:
        with pytest.raises(import_module("workers.jio_tv_async_owner").TvAsyncOwnerError):
            runtime.owner.call(lambda: None)


@pytest.mark.parametrize("where", ["factory", "upload"])
def test_late_queued_order_revokes_cleanup_before_actual_input(cleanup_env, monkeypatch, where):
    database, source, _ = cleanup_env
    before = database.jobs.find_one()

    def queue_other():
        database.jobs.insert_one({"_id": "late-other-order", "state": "ready_request_otp", "number_backend": "web"})

    def factory(*args):
        runtime = runtime_for(cleanup_env)
        if where == "factory":
            queue_other()
        else:
            source.phone_device.after_push = queue_other
        return runtime

    value = caller(cleanup_env, monkeypatch, factory)
    with pytest.raises(worker_module().WorkerError):
        value._prepare_tv_idle_cleanup_if_idle()
    assert database.jobs.find_one({"_id": before["_id"]}) == before
    assert source.phone_device.executions == 0
    assert database.intents.count_documents({"provider_outcome": "number_blank"}) == 0


@pytest.mark.parametrize("failure", ["factory", "unknown-scene"])
def test_failure_never_reaches_legacy_input_or_changes_terminal_job(cleanup_env, monkeypatch, failure):
    database, source, _ = cleanup_env
    before = database.jobs.find_one()

    def factory(*args):
        if failure == "factory":
            raise ValueError("synthetic-private-factory")
        ports = replace(cleanup_make(cleanup_env)._ports,
                        observe_scene=lambda **options: (_ for _ in ()).throw(ValueError("synthetic-private-scene")))
        return runtime_for(cleanup_env, cleanup_ports=ports)

    value = caller(cleanup_env, monkeypatch, factory)
    with pytest.raises(worker_module().WorkerError) as caught:
        value._prepare_tv_idle_cleanup_if_idle()
    assert "synthetic-private" not in str(caught.value) and caught.value.__cause__ is None
    assert database.jobs.find_one() == before and source.phone_device.executions == 0


def test_lost_done_ack_never_replays_cleanup_or_changes_order_state(cleanup_env, monkeypatch):
    database, source, _ = cleanup_env
    before = database.jobs.find_one()
    calls = []

    def factory(*args):
        calls.append("factory")
        runtime = runtime_for(cleanup_env)
        jobs = runtime._flows["cleanup"]._jobs
        original = jobs.find_one_and_update

        def lost_ack(*args, **kwargs):
            original(*args, **kwargs)
            calls.append("applied-write-lost-ack")
            raise AutoReconnect("synthetic-private-lost-ack")

        monkeypatch.setattr(jobs, "find_one_and_update", lost_ack)
        return runtime

    value = caller(cleanup_env, monkeypatch, factory)
    with pytest.raises(worker_module().WorkerError):
        value._prepare_tv_idle_cleanup_if_idle()
    assert_only_cleanup_markers_changed(before, database.jobs.find_one())
    assert source.phone_device.executions == 1
    assert value._prepare_tv_idle_cleanup_if_idle() is False  # completed candidate is not selected again
    assert source.phone_device.executions == 1 and database.intents.count_documents({}) == 1
    assert calls == ["factory", "applied-write-lost-ack"]


@pytest.mark.parametrize("interruption", [asyncio.CancelledError, KeyboardInterrupt])
def test_terminal_caller_drains_owner_before_nojob_lease_release(cleanup_env, monkeypatch, interruption):
    database, source, _ = cleanup_env
    owner = import_module("workers.jio_tv_async_owner").TvAsyncOwner()
    fence, loops, released = NativeFence(), [], []
    failure = interruption()

    async def interrupted_scene(*, after):
        loops.append(asyncio.get_running_loop())
        asyncio.create_task(_await_owned(asyncio.to_thread(fence.native)))
        assert await asyncio.to_thread(fence.started.wait, 3)
        fence.trigger.set()
        raise failure

    ports = replace(cleanup_make(cleanup_env)._ports,
                    observe_scene=lambda **options: owner.call(interrupted_scene, **options))
    runtime = runtime_for(cleanup_env, owner=owner, cleanup_ports=ports)
    value = caller(cleanup_env, monkeypatch, lambda *args: runtime)
    no_job_tick(value)
    release = value.release_device_lease

    def release_after_owner():
        released.append((fence.finished.is_set(), bool(loops) and loops[0].is_closed()))
        fence.call_done.set()
        release()

    value.release_device_lease = release_after_owner
    before = database.jobs.find_one()
    fence.helper.start()
    try:
        with pytest.raises(interruption) as caught:
            value.run_once()
        assert caught.value is failure and released == [(True, True)]
        assert fence.returned_early is False and database.jobs.find_one() == before
        assert "owner" not in database.leases.find_one() and value._device_fencing_token is None
        assert source.phone_device.executions == 0 and database.intents.count_documents({}) == 0
    finally:
        fence.trigger.set()  # missing caller API must not strand the synthetic helper
        fence.finish()
        runtime.close()
