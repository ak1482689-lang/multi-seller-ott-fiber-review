"""Actual controller/worker commits over synthetic devices, never native input."""
# ruff: noqa: F811 -- pytest fixture imports are intentionally named by test arguments.
from copy import deepcopy
from dataclasses import replace
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_input_journal import MOBILE, NOW, db  # noqa: F401
from tests.test_jio_tv_request_flow import env as request_env  # noqa: F401
from tests.test_jio_tv_request_flow import make as request_make
from tests.test_jio_tv_resend import env as resend_env  # noqa: F401
from tests.test_jio_tv_resend import make as resend_make
from tests.test_jio_tv_verify_flow import env as verify_env  # noqa: F401
from tests.test_jio_tv_verify_flow import make as verify_make


def api():
    return import_module("workers.jio_tv_runtime")


def worker_api():
    with patch("dotenv.load_dotenv", return_value=False):
        return import_module("workers.jio_stb_worker")


def forbidden(*args, **kwargs):
    pytest.fail("Legacy Phone/Web/activation/standby side effect reached")


def make_runtime(env, *, phase="request", owner=None, **overrides):
    if owner is None:
        owner = import_module("workers.jio_tv_async_owner").TvAsyncOwner()
    options = {"owner": owner, "qualification_id": "qualification-A"}
    constructor = {"request": request_make, "verify": verify_make, "resend": resend_make}[phase]
    if f"{phase}_ports" not in overrides:
        options[f"{phase}_ports"] = constructor(env)._ports
    options.update(overrides)
    return api().TvJobRuntime(env[2], **options)


def worker(database, factory, *, global_mode="web"):
    value = worker_api().JioWorker.__new__(worker_api().JioWorker)
    value.config = SimpleNamespace(worker_id="worker-A", device_id="device-A", dry_run=False)
    value.jobs, value.device_leases = database.jobs, database.leases
    value._device_fencing_token, value._number_backend = 7, global_mode
    value._tv_runtime_factory = factory
    for name in ("heartbeat", "request_otp", "verify_otp", "clear_and_open_app",
                 "fail_job", "defer_recoverable_error", "_complete_stb_job",
                 "prepare_next_job_standby", "resume_held_customer_otp"):
        setattr(value, name, forbidden)
    value.device = SimpleNamespace(recover_transport=forbidden, shell=forbidden)
    return value


def clock_worker(monkeypatch, ports):
    class Clock:
        @staticmethod
        def now(zone=None):
            return ports.utc_clock()
    # Only new preliminary caller clock: existing controller's utc ports stay real.
    monkeypatch.setattr(worker_api(), "datetime", Clock)


def test_request_real_worker_routes_job_not_global_and_commits_only_once(request_env, monkeypatch):
    database, device, _, _ = request_env
    runtime = make_runtime(request_env)
    clock_worker(monkeypatch, request_make(request_env)._ports)
    value = worker(database, lambda current, snapshot: runtime)
    before = database.jobs.find_one()
    value.process_job(deepcopy(before))
    row = database.jobs.find_one()
    assert row["state"] == "awaiting_customer_otp" and row["otp_generation"] == 3
    assert row["number_backend"] == "tv" and row["attempts"] == {"request_otp": 1}
    assert row["prompt_generation"] == before["prompt_generation"]
    assert "lease_owner" not in row and database.intents.count_documents({}) == 5
    assert len(row["audit"]) == 1 and device.keys == ["RIGHT", "DOWN", "OK", "OK", "DOWN", "OK"]
    with pytest.raises(import_module("workers.jio_tv_async_owner").TvAsyncOwnerError):
        runtime.owner.call(lambda: None)


@pytest.mark.parametrize("outcome,state", [("success", "ready_stb"),
                                         ("otp_rejected", "awaiting_customer_otp")])
def test_verify_real_worker_uses_original_lineage_and_no_generic_completion(verify_env, monkeypatch, outcome, state):
    database, device, _, _, _ = verify_env
    device.result = outcome
    runtime = make_runtime(verify_env, phase="verify")
    clock_worker(monkeypatch, verify_make(verify_env)._ports)
    value = worker(database, lambda current, snapshot: runtime, global_mode="adb")
    generation = database.jobs.find_one()["otp_generation"]
    value.process_job(database.jobs.find_one())
    row = database.jobs.find_one()
    assert row["state"] == state and row["otp_generation"] == generation
    assert row["attempts"] == {"request_otp": 1, "verify_otp": 1}
    assert database.intents.count_documents({"action": "submit_otp"}) == 1
    if outcome == "success":
        assert row["tv_apps_checkpoint"]["qualification_id"] == "qualification-A"
        assert "otp_ciphertext" not in row and len(row["audit"]) == 3
    else:
        assert "tv_apps_checkpoint" not in row and device.keys == ["DOWN", "OK"]


def test_positive_counter_uses_real_consent_bound_resend_not_initial_request(resend_env, monkeypatch):
    journey, device, _ = resend_env
    runtime = make_runtime((journey.db, device, journey.gate), phase="resend",
                           resend_ports=resend_make(resend_env)._ports)
    clock_worker(monkeypatch, resend_make(resend_env)._ports)
    value = worker(journey.db, lambda current, snapshot: runtime)
    before = journey.db.jobs.find_one()
    value.process_job(before)
    row = journey.db.jobs.find_one()
    assert row["state"] == "awaiting_customer_otp" and row["otp_generation"] == 4
    assert row["otp_expiry_requeues"] == 1 and row["attempts"]["request_otp"] == 2
    assert row["customer_action_deadline_at"] == before["customer_action_deadline_at"]
    assert device.keys == ["UP", "PHONE:BACK", "BACK", "RIGHT", "OK"]
    assert row["tv_otp_request_ref"]["action"] == "resend_otp"


@pytest.mark.parametrize("changes", [
    {"lease_owner": "foreign"}, {"device_fencing_token": 8},
    {"assigned_device_id": "device-B"}, {"tv_qualification_id": None},
    {"otp_expiry_requeues": True}, {"customer_cancelled_at": NOW},
    {"customer_cancel_refund_pending": True}, {"lease_until": NOW},
    {"state": "ready_stb"}, {"state": "otp_retry_hold"},
    {"recovery_state": "paused_infrastructure"},
])
def test_worker_refuses_scope_before_factory_without_legacy_fallback(request_env, monkeypatch, changes):
    database, device, _, _ = request_env
    clock_worker(monkeypatch, request_make(request_env)._ports)
    database.jobs.update_one({}, {"$set": changes})
    before = database.jobs.find_one()
    calls = []
    value = worker(database, lambda *args: calls.append("factory"))
    with pytest.raises(worker_api().WorkerError):
        value.process_job(before)
    assert calls == [] and database.jobs.find_one() == before
    assert device.keys == device.taps == [] and database.intents.count_documents({}) == 0


def test_scope_changed_during_factory_cannot_type(request_env, monkeypatch):
    database, device, _, _ = request_env
    runtime = make_runtime(request_env)
    clock_worker(monkeypatch, request_make(request_env)._ports)
    def factory(current, snapshot):
        database.jobs.update_one({}, {"$set": {"mobile_ciphertext": MOBILE + "-new"}})
        return runtime
    value = worker(database, factory)
    with pytest.raises(worker_api().WorkerError, match="^TV runtime held; no legacy fallback$"):
        value.process_job(database.jobs.find_one())
    assert device.keys == device.taps == [] and database.intents.count_documents({}) == 0


def test_wrong_database_runtime_is_closed_before_any_input(request_env, monkeypatch):
    database, device, journal, _ = request_env
    from workers.jio_tv_input_journal import TvInputJournal
    foreign = TvInputJournal(database.other_jobs, database.other_leases, database.other_intents,
                             clock=journal._clock)
    runtime = make_runtime((database, device, foreign, request_env[3]))
    clock_worker(monkeypatch, request_make(request_env)._ports)
    value = worker(database, lambda *args: runtime)
    with pytest.raises(worker_api().WorkerError):
        value.process_job(database.jobs.find_one())
    assert device.keys == device.taps == [] and database.intents.count_documents({}) == 0
    with pytest.raises(import_module("workers.jio_tv_async_owner").TvAsyncOwnerError,
                       match="^tv_async_owner_closed$"):
        runtime.owner.call(lambda: None)


def test_factory_private_error_is_sanitized_and_never_becomes_job_failure(request_env, monkeypatch):
    database = request_env[0]
    clock_worker(monkeypatch, request_make(request_env)._ports)
    before = database.jobs.find_one()
    def factory(*args):
        raise ValueError("synthetic-private-payload")
    value = worker(database, factory)
    with pytest.raises(worker_api().WorkerError) as caught:
        value.process_job(before)
    assert "synthetic-private" not in str(caught.value) and caught.value.__cause__ is None
    assert database.jobs.find_one() == before


def test_dry_run_does_not_construct_observation_runtime(request_env, monkeypatch):
    database, device, _, _ = request_env
    clock_worker(monkeypatch, request_make(request_env)._ports)
    value = worker(database, forbidden)
    value.config.dry_run = True
    before = database.jobs.find_one()
    value.process_job(before)
    assert database.jobs.find_one() == before and device.taps == device.keys == []


def test_partial_request_reconstruction_holds_without_input_replay(request_env, monkeypatch):
    database, device, journal, original = request_env
    journal.perform(original, "launch_myjio", lambda: True)
    clock_worker(monkeypatch, request_make(request_env)._ports)
    before = database.jobs.find_one()
    value = worker(database, lambda *args: make_runtime(request_env))
    for _ in range(2):
        with pytest.raises(worker_api().WorkerError):
            value.process_job(before)
    assert device.taps == device.keys == [] and database.jobs.find_one() == before
    assert database.intents.count_documents({}) == 1


def test_accepted_request_lost_job_ack_is_not_replayed_by_runtime(request_env, monkeypatch):
    database, device, _journal, original = request_env
    runtime = make_runtime(request_env)
    collection = runtime._flows["request"]._committer._jobs
    original_update = collection.find_one_and_update
    def lost(*args, **kwargs):
        original_update(*args, **kwargs)
        raise AutoReconnect("synthetic-private-lost-ack")
    monkeypatch.setattr(collection, "find_one_and_update", lost)
    clock_worker(monkeypatch, request_make(request_env)._ports)
    value = worker(database, lambda *args: runtime)
    before = database.jobs.find_one()
    with pytest.raises(worker_api().WorkerError):
        value.process_job(before)
    assert database.jobs.find_one()["otp_generation"] == 3
    counts = len(device.taps), len(device.keys), device.phone_device.executions
    with make_runtime(request_env) as runtime:
        assert runtime.run(before).state == "already_applied"
    assert counts == (len(device.taps), len(device.keys), device.phone_device.executions)
    assert database.intents.count_documents({}) == 5 and original.phase == "request"


def test_actual_async_scene_reader_retains_one_loop_through_request_and_closes_before_lease_release(request_env, monkeypatch):
    database, device, _, _ = request_env
    runtime = make_runtime(request_env)
    loops = []
    import asyncio
    async def in_owner(coroutine):
        loops.append(asyncio.get_running_loop())
        return await coroutine
    # Replace only synthetic helper run boundaries; parser/reader/device/DB stay real.
    for name in ("tests.test_jio_tv_request_flow", "tests.test_jio_tv_request"):
        monkeypatch.setattr(import_module(name), "asyncio", SimpleNamespace(
            run=lambda coroutine: runtime.owner.call(in_owner, coroutine)))
    clock_worker(monkeypatch, request_make(request_env)._ports)
    value = worker(database, lambda *args: runtime)
    value.owner_login_tick = lambda: False
    value.refresh_number_backend = lambda: None
    value.heartbeat = lambda *args, **kwargs: None  # outer legacy health is not TV qualification
    value.claim_job = lambda: database.jobs.find_one()
    released = []
    def release():
        assert loops and all(loop is loops[0] for loop in loops)
        assert loops[0].is_closed()
        released.append("after-drain")
    value.release_device_lease = release
    assert value.run_once() is True and released == ["after-drain"]
    assert database.jobs.find_one()["state"] == "awaiting_customer_otp"
    assert device.phone_device.executions == 2


def test_port_identity_mismatch_refuses_context_before_input(request_env):
    request = request_make(request_env)._ports
    owner = import_module("workers.jio_tv_async_owner").TvAsyncOwner()
    try:
        with pytest.raises(api().TvRuntimeError):
            make_runtime(request_env, owner=owner,
                         request_ports=replace(request, qualification_id="foreign"))
    finally:
        owner.close()
    assert request_env[0].intents.count_documents({}) == 0


def test_port_cannot_smuggle_private_text_through_runtime_error_type(verify_env):
    def private_clock():
        raise api().TvRuntimeError("synthetic-private-clock")
    ports = replace(verify_make(verify_env)._ports, clock=private_clock)
    with (make_runtime(verify_env, phase="verify", verify_ports=ports) as runtime,
          pytest.raises(api().TvRuntimeError) as caught):
        runtime.run(verify_env[0].jobs.find_one())
    assert str(caught.value) == "tv_runtime_held"
    assert caught.value.__cause__ is None
