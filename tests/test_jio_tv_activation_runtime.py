"""Actual ready_stb worker/runtime/flow composition, with offline qualified ports."""

import asyncio
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta

import pytest
from bson import Int64

from tests.test_jio_tv_activation_flow import (
    flow_env as flow_env,  # noqa: PLC0414 -- pytest transitive fixture.
)
from tests.test_jio_tv_activation_flow import ports_for
from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest transitive fixture.
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest transitive fixture.
)
from tests.test_jio_tv_async_owner import NativeFence
from tests.test_jio_tv_input_journal import (
    db as db,  # noqa: PLC0414 -- pytest transitive fixture.
)
from tests.test_jio_tv_request_flow import env as _request_env
from tests.test_jio_tv_request_flow import make as request_make
from tests.test_jio_tv_runtime import api, forbidden, worker, worker_api
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_observer import _await_owned

request_env = _request_env


def make_runtime(env, **changes):
    _, journal, job, _, _, owner = env
    options = {"owner": owner, "qualification_id": job["tv_qualification_id"],
               "activation_ports": ports_for(env)}
    return api().TvJobRuntime(journal, **{**options, **changes})


def clock_worker(monkeypatch, journal):
    class JournalDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return journal._now()

    monkeypatch.setattr(worker_api(), "datetime", JournalDateTime)


def active_worker(env, factory, monkeypatch, *, global_mode="web"):
    database, journal, _, _, _, _ = env
    clock_worker(monkeypatch, journal)
    value = worker(database, factory, global_mode=global_mode)
    for name in ("prepare_post_completion_standby", "prepare_expired_otp_standby_if_idle",
                 "postcheck_waiting_otp_request", "_prepare_tv_idle_cleanup_if_idle",
                 "defer_verify_interruption", "wait_for_customer_resend"):
        setattr(value, name, forbidden)
    return value


def run_once_worker(value, database):
    # Preserve actual run_once/finally/release; unrelated outer health is not
    # native TV qualification and must not perform Phone readiness probes here.
    value.owner_login_tick = lambda: False
    value.refresh_number_backend = lambda: None
    value.heartbeat = lambda *args, **kwargs: None
    value.claim_job = lambda: database.jobs.find_one()
    return value


@pytest.mark.parametrize("global_mode", ["adb", "web"])
def test_real_worker_routes_ready_stb_by_job_and_completes_without_legacy_tail(
    flow_env, monkeypatch, global_mode,
):
    # Catches TvActionScope rejecting consumed OTP or global mode selecting an old tail.
    database, _, job, scope, rig, owner = flow_env
    runtime = make_runtime(flow_env)
    snapshots = []

    def factory(current, snapshot):
        assert current.jobs is database.jobs and current.device_leases is database.leases
        snapshots.append(snapshot)
        assert snapshot == job and snapshot is not job
        return runtime

    value = active_worker(flow_env, factory, monkeypatch, global_mode=global_mode)
    value.process_job(job)
    completed = database.jobs.find_one()
    phase = database.intents.find_one({"_id": scope.intent_id})
    assert len(snapshots) == 1 and job["state"] == "ready_stb"
    assert completed["state"] == phase["state"] == "completed"
    assert completed["tv_activation_intent_id"] == scope.intent_id
    assert completed["attempts"]["stb"] == job["attempts"].get("stb", 0) + 1
    assert completed["tv_cleanup_state"] == "completed" and "completed_at" in completed
    assert "tv_activation_step_at" in completed and "activation_delivery_done_at" not in completed
    assert database.intents.count_documents({"action": "activate_app"}) == 1
    assert owner.owns_drain(owner.drain_receipt) and owner._loop.is_closed()
    assert [proof[1] for proof in rig.proofs] == [
        "navigate_rows", "navigate_rows", "select_target", "clear_data", "confirm_clear", "open"]
    before = deepcopy(completed), list(rig.events)
    with pytest.raises(api().TvRuntimeError, match="^tv_runtime_held$"):
        runtime.run(job)
    runtime.close()
    assert (database.jobs.find_one(), rig.events) == before


def test_ready_stb_uses_actual_retained_owner_and_closes_before_outer_device_release(flow_env, monkeypatch):
    # Catches lease release preceding real loop/native drain or a second completion.
    database, _, job, scope, rig, owner = flow_env
    loops = []
    original = ports_for(flow_env).observe_app

    async def observe_in_owner(**options):
        loops.append(asyncio.get_running_loop())
        await asyncio.to_thread(lambda: None)
        return original(**options)

    ports = replace(ports_for(flow_env), observe_app=lambda **options: owner.call(observe_in_owner, **options))
    runtime = make_runtime(flow_env, activation_ports=ports)
    value = run_once_worker(active_worker(flow_env, lambda *_: runtime, monkeypatch), database)
    release = value.release_device_lease
    released = []

    def after_drain():
        drain = owner.drain_receipt
        assert owner.owns_drain(drain) and loops and all(loop is loops[0] for loop in loops)
        assert loops[0].is_closed()
        assert database.jobs.find_one()["state"] == "completed"
        assert database.intents.find_one({"_id": scope.intent_id})["state"] == "completed"
        assert database.leases.find_one()["owner"] == "worker-A"
        released.append(drain)
        release()

    value.release_device_lease = after_drain
    assert value.run_once() is True and released == [owner.drain_receipt]
    assert "owner" not in database.leases.find_one() and value._device_fencing_token is None
    assert database.jobs.find_one()["attempts"]["stb"] == job["attempts"].get("stb", 0) + 1
    assert rig.inputs()
    assert owner.close() is released[0]
    runtime.close()


@pytest.mark.parametrize("changes", [
    {"tv_apps_checkpoint": None}, {"tv_apps_checkpoint": {}},
    {"tv_apps_checkpoint.schema": 1}, {"tv_apps_checkpoint.schema": True},
    {"tv_apps_checkpoint.activation_binding": {}}, {"open_app": 1},
    {"clear_app_data": "yes"}, {"target_app": "unknown"},
    {"otp_generation": True}, {"otp_generation": 1.0}, {"otp_expiry_requeues": False},
    {"attempts.verify_otp": True}, {"device_fencing_token": Int64(7)},
    {"tv_qualification_id": None}, {"customer_cancelled_at": None},
    {"customer_cancel_refund_pending": True}, {"recovery_state": "paused_infrastructure"},
])
def test_malformed_ready_stb_is_held_before_constructing_runtime(flow_env, monkeypatch, changes):
    # Catches factory/native resource acquisition before pure policy/Apps validation.
    database, _, _, _, rig, owner = flow_env
    database.jobs.update_one({}, {"$set": changes})
    before = database.jobs.find_one(), list(database.intents.find())
    factories = []
    value = active_worker(flow_env, lambda *_: factories.append(True), monkeypatch)
    with pytest.raises(worker_api().WorkerError) as caught:
        value.process_job(database.jobs.find_one())
    assert caught.value.code == "tv_runtime_held" and caught.value.__cause__ is None
    assert factories == [] and (database.jobs.find_one(), list(database.intents.find())) == before
    assert rig.inputs() == [] and owner.drain_receipt is None


@pytest.mark.parametrize("changes", [
    {"target_app": "zee5"}, {"attempts.verify_otp": 99},
    {"tv_apps_checkpoint.source_session": "another-source"},
    {"customer_cancelled_at": None}, {"lease_owner": "worker-B"},
])
def test_stale_claim_snapshot_cannot_reach_factory_after_current_metadata_changes(flow_env, monkeypatch, changes):
    # Catches checking a well-formed old job instead of the current exact snapshot.
    database, _, original, _, rig, _ = flow_env
    database.jobs.update_one({}, {"$set": changes})
    factories = []
    value = active_worker(flow_env, lambda *_: factories.append(True), monkeypatch)
    with pytest.raises(worker_api().WorkerError):
        value.process_job(original)
    assert factories == [] and rig.inputs() == []
    assert "tv_activation_step_at" not in database.jobs.find_one()


def test_request_job_relabeled_ready_stb_cannot_invent_original_apps_history(request_env, monkeypatch):
    # Catches weakening old request-scope refusal into an incomplete activation admission.
    database, device, _, _ = request_env
    ports = request_make(request_env)._ports
    clock_worker(monkeypatch, request_env[2])
    database.jobs.update_one({}, {"$set": {"state": "ready_stb", "target_app": "sonyliv",
        "clear_app_data": True, "open_app": True}})
    factories = []
    value = worker(database, lambda *_: factories.append(True))
    before = database.jobs.find_one()
    with pytest.raises(worker_api().WorkerError):
        value.process_job(before)
    assert factories == [] and database.jobs.find_one() == before
    assert device.keys == [] and device.taps == [] and ports.qualification_id == "qualification-A"


@pytest.mark.parametrize("global_mode", ["adb", "web"])
def test_dry_run_validates_ready_stb_without_factory_observation_or_activation(flow_env, monkeypatch, global_mode):
    # Catches actual runtime/native acquisition during dry-run ready_stb routing.
    database, _, job, _, rig, owner = flow_env
    value = active_worker(flow_env, forbidden, monkeypatch, global_mode=global_mode)
    value.config.dry_run = True
    before = list(database.intents.find())
    value.process_job(job)
    assert database.jobs.find_one() == job and list(database.intents.find()) == before
    assert rig.events == [] and owner.drain_receipt is None


@pytest.mark.parametrize("changes", [
    {"customer_cancelled_at": None}, {"lease_owner": "worker-B"},
    {"device_fencing_token": 8}, {"target_app": "zee5"},
    {"attempts.verify_otp": 1.0}, {"tv_apps_checkpoint.source_uuid": "foreign-source"},
])
def test_metadata_lost_during_factory_is_rechecked_before_reservation_or_movement(flow_env, monkeypatch, changes):
    # Catches using the caller's pre-factory metadata after slow resource preparation.
    database, _, job, _, rig, owner = flow_env
    runtime = make_runtime(flow_env)

    def factory(*_):
        database.jobs.update_one({}, {"$set": changes})
        return runtime

    value = active_worker(flow_env, factory, monkeypatch)
    with pytest.raises(worker_api().WorkerError, match="^TV runtime held; no legacy fallback$"):
        value.process_job(job)
    assert rig.inputs() == [] and database.intents.count_documents({"action": "activate_app"}) == 0
    assert "tv_activation_step_at" not in database.jobs.find_one()
    assert owner.owns_drain(owner.drain_receipt)


@pytest.mark.parametrize("field", ["qualification_id", "source_session", "source_uuid", "phone_session", "context"])
def test_runtime_does_not_turn_injected_port_identity_into_original_native_qualification(flow_env, monkeypatch, field):
    # Catches mere typed port injection replacing the original consumed-OTP Apps binding.
    database, _, job, _, rig, owner = flow_env
    ports = replace(ports_for(flow_env), **{field: "PRIVATE-FOREIGN-SOURCE"})
    before = database.jobs.find_one(), list(database.intents.find())

    def factory(*_):
        return make_runtime(flow_env, activation_ports=ports)

    value = active_worker(flow_env, factory, monkeypatch)
    with pytest.raises(worker_api().WorkerError) as caught:
        value.process_job(job)
    assert "PRIVATE" not in str(caught.value)
    assert (database.jobs.find_one(), list(database.intents.find())) == before and rig.inputs() == []
    # Constructor rejection need not enter/close an owner it never acquired.
    if field != "qualification_id":
        assert owner.owns_drain(owner.drain_receipt)


def test_actual_runtime_must_use_the_exact_worker_job_and_device_collections(flow_env, monkeypatch):
    # Catches accepting a real controller bound to another database surface.
    database, journal, job, _, rig, owner = flow_env
    foreign = TvInputJournal(database.other_jobs, database.other_leases, database.other_intents,
                             clock=journal._clock)
    runtime = api().TvJobRuntime(foreign, owner=owner, qualification_id=job["tv_qualification_id"],
                                activation_ports=ports_for(flow_env))
    before = database.jobs.find_one(), list(database.intents.find())
    value = active_worker(flow_env, lambda *_: runtime, monkeypatch)
    with pytest.raises(worker_api().WorkerError):
        value.process_job(job)
    assert (database.jobs.find_one(), list(database.intents.find())) == before and rig.inputs() == []
    assert database.other_intents.count_documents({}) == 0 and owner.owns_drain(owner.drain_receipt)


def test_missing_activation_ports_never_reuse_an_initial_request_flow(flow_env, request_env):
    # Catches falling through to TvActionScope/request despite consumed OTP history.
    database, journal, job, _, rig, owner = flow_env
    runtime = api().TvJobRuntime(journal, owner=owner, qualification_id=job["tv_qualification_id"],
                                request_ports=request_make(request_env)._ports)
    before = database.jobs.find_one(), list(database.intents.find())
    with runtime, pytest.raises(api().TvRuntimeError, match="^tv_runtime_phase_unavailable$"):
        runtime.run(job)
    assert (database.jobs.find_one(), list(database.intents.find())) == before and rig.inputs() == []
    assert owner.owns_drain(owner.drain_receipt) and request_env[1].keys == []


def test_device_lease_lost_during_factory_is_not_substituted_by_live_job_lease(flow_env, monkeypatch):
    # Catches validating only job ownership before the actual phase starts.
    database, journal, job, _, rig, owner = flow_env
    runtime = make_runtime(flow_env)

    def factory(*_):
        database.leases.update_one({}, {"$set": {"lease_until": journal._now() - timedelta(seconds=1)}})
        return runtime

    value = active_worker(flow_env, factory, monkeypatch)
    with pytest.raises(worker_api().WorkerError):
        value.process_job(job)
    assert database.jobs.find_one() == job and rig.inputs() == []
    assert database.intents.count_documents({"action": "activate_app"}) == 0
    assert owner.owns_drain(owner.drain_receipt)


def test_control_interruption_drains_actual_owner_before_outer_device_release(flow_env, monkeypatch):
    # Catches outer finally releasing while an actual retained async native call runs.
    database, _, job, scope, rig, owner = flow_env
    fence, loops, released = NativeFence(), [], []
    interruption = asyncio.CancelledError()

    async def cancelled_observation(**_):
        loops.append(asyncio.get_running_loop())
        asyncio.create_task(_await_owned(asyncio.to_thread(fence.native)))
        assert await asyncio.to_thread(fence.started.wait, 3), "synthetic native read did not start"
        fence.trigger.set()
        raise interruption

    ports = replace(ports_for(flow_env), observe_app=lambda **options: owner.call(cancelled_observation, **options))
    runtime = make_runtime(flow_env, activation_ports=ports)
    value = run_once_worker(active_worker(flow_env, lambda *_: runtime, monkeypatch), database)
    release = value.release_device_lease

    def after_actual_drain():
        released.append((fence.finished.is_set(), bool(loops) and loops[0].is_closed(),
                         owner.owns_drain(owner.drain_receipt)))
        fence.call_done.set()
        release()

    value.release_device_lease = after_actual_drain
    fence.helper.start()
    try:
        with pytest.raises(asyncio.CancelledError) as caught:
            value.run_once()
        assert caught.value is interruption
        assert released == [(True, True, True)] and fence.returned_early is False
        assert database.jobs.find_one() == job and rig.inputs() == []
        phase = database.intents.find_one({"_id": scope.intent_id})
        assert phase["state"] == "intent" and "completion_receipt" not in phase
        assert "owner" not in database.leases.find_one() and value._device_fencing_token is None
    finally:
        fence.finish()
        runtime.close()
