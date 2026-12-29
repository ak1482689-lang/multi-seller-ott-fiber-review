"""Runtime failure boundaries over real local controllers; all I/O is synthetic."""
import asyncio
from copy import deepcopy
from dataclasses import replace
from importlib import import_module

import pytest

from tests.test_jio_tv_async_owner import NativeFence
from tests.test_jio_tv_input_journal import OTP, db  # noqa: F401
from tests.test_jio_tv_request_flow import env as _request_env
from tests.test_jio_tv_request_flow import make as request_make
from tests.test_jio_tv_runtime import (
    api,
    clock_worker,
    make_runtime,
    worker,
    worker_api,
)
from tests.test_jio_tv_verify_flow import env as _verify_env
from tests.test_jio_tv_verify_flow import make as verify_make
from workers.jio_tv_observer import _await_owned

request_env, verify_env = _request_env, _verify_env


@pytest.mark.parametrize("field", ["source_session", "source_uuid", "phone_session", "context"])
def test_cross_phase_identity_mismatch_never_starts_another_input(request_env, verify_env, field):
    # Catches accepting internally inconsistent ports just because each has a
    # valid type and the same qualification string. Existing fixture setup has
    # already committed its request; no further action is permitted here.
    database, device, journal, _, _ = verify_env
    request_ports = request_make(request_env)._ports
    verify_ports = replace(verify_make(verify_env)._ports, **{field: "foreign-synthetic-source"})
    before, intents = database.jobs.find_one(), list(database.intents.find())
    owner = import_module("workers.jio_tv_async_owner").TvAsyncOwner()
    try:
        with pytest.raises(api().TvRuntimeError, match="^tv_runtime_config_invalid$"):
            api().TvJobRuntime(journal, owner=owner, qualification_id="qualification-A",
                               request_ports=request_ports, verify_ports=verify_ports)
    finally:
        owner.close()
    assert database.jobs.find_one() == before and list(database.intents.find()) == intents
    assert device.keys == [] and device.phone_device.executions == 0


@pytest.mark.parametrize("state,counter,extra", [
    ("ready_request_otp", 1, {}),
    ("ready_verify_otp", 0, {"otp_ciphertext": OTP}),
])
def test_missing_phase_ports_never_reuse_initial_request(request_env, state, counter, extra):
    # Catches treating a positive resend or verify as an initial Generate flow.
    database, device, _, _ = request_env
    database.jobs.update_one({}, {"$set": {"state": state, "otp_expiry_requeues": counter, **extra}})
    before = database.jobs.find_one()
    with (
        make_runtime(request_env) as runtime,
        pytest.raises(api().TvRuntimeError, match="^tv_runtime_phase_unavailable$"),
    ):
        runtime.run(deepcopy(before))
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert device.taps == device.keys == [] and device.phone_device.executions == 0


@pytest.mark.parametrize("kind", ["none", "plain-object", "actual-request-controller"])
def test_factory_must_return_actual_runtime_not_a_flow_or_result(request_env, monkeypatch, kind):
    # Catches duck-typed runtimes or treating a controller/result as successful
    # dispatch, bypassing the owner and same-collection binding checks.
    database, device, _, _ = request_env
    returned = {"none": None, "plain-object": object(),
                "actual-request-controller": request_make(request_env)}[kind]
    clock_worker(monkeypatch, request_make(request_env)._ports)
    before = database.jobs.find_one()
    value = worker(database, lambda current, snapshot: returned)
    with pytest.raises(worker_api().WorkerError) as caught:
        value.process_job(deepcopy(before))
    assert caught.value.code == "tv_runtime_held" and caught.value.__cause__ is None
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert device.taps == device.keys == [] and device.phone_device.executions == 0


@pytest.mark.parametrize("field,replacement", [
    ("device_fencing_token", 8),
    ("otp_ciphertext", OTP + "-new-revision"),
])
def test_verify_scope_lost_during_upload_stops_actual_dispatch_without_generic_failure(
        verify_env, monkeypatch, field, replacement):
    # Catches relying on pre-upload ownership, or invoking generic fail_job
    # after the TV controller holds and thereby erasing a newer OTP revision.
    database, device, _, _, _ = verify_env
    runtime = make_runtime(verify_env, phase="verify")
    clock_worker(monkeypatch, verify_make(verify_env)._ports)
    before = database.jobs.find_one()
    device.phone_device.after_push = lambda: database.jobs.update_one({}, {"$set": {field: replacement}})
    value = worker(database, lambda current, snapshot: runtime)
    with pytest.raises(worker_api().WorkerError) as caught:
        value.process_job(deepcopy(before))
    assert caught.value.code == "tv_runtime_held"
    assert database.jobs.find_one() == {**before, field: replacement}
    assert device.phone_device.executions == 0 and device.keys == []
    assert database.intents.count_documents({"action": "submit_otp"}) == 0
    assert database.intents.count_documents({"action": "generate_otp"}) == 1
    assert database.intents.find_one({"action": "clear_otp"})["state"] == "intent"


@pytest.mark.parametrize("interruption", [asyncio.CancelledError, KeyboardInterrupt])
def test_control_exception_drains_real_owner_and_closes_before_run_once_releases_lease(
        request_env, monkeypatch, interruption):
    # Catches sanitizing a control exception, releasing the physical fence
    # while a finite native read runs, or leaving the retained loop open.
    database, device, _, _ = request_env
    owner = import_module("workers.jio_tv_async_owner").TvAsyncOwner()
    fence, loops, released = NativeFence(), [], []
    failure = interruption()

    async def interrupted_scene(*, after):
        loops.append(asyncio.get_running_loop())
        asyncio.create_task(_await_owned(asyncio.to_thread(fence.native)))
        assert await asyncio.to_thread(fence.started.wait, 3), "synthetic native port did not start"
        fence.trigger.set()
        raise failure

    original_ports = request_make(request_env)._ports
    ports = replace(original_ports, observe_scene=lambda **options: owner.call(interrupted_scene, **options))
    runtime = make_runtime(request_env, owner=owner, request_ports=ports)
    clock_worker(monkeypatch, ports)
    value = worker(database, lambda current, snapshot: runtime)
    value.owner_login_tick = lambda: False
    value.refresh_number_backend = lambda: None
    # Outer pre-claim legacy health is not TV qualification and is out of this
    # failure boundary; retain the actual run_once/finally and lease DB write.
    value.heartbeat = lambda *args, **options: None
    value.claim_job = lambda: database.jobs.find_one()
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
        assert caught.value is failure
        assert released == [(True, True)] and fence.returned_early is False
        assert database.jobs.find_one() == before
        assert "owner" not in database.leases.find_one() and value._device_fencing_token is None
        assert database.intents.find_one({"action": "launch_myjio"})["state"] == "intent"
        assert device.taps == device.keys == [] and device.phone_device.executions == 0
    finally:
        fence.finish()
        runtime.close()
