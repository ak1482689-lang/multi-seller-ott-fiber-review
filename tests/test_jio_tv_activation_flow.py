"""Whole activation composition over real consumed-OTP history, always offline."""

import asyncio
import threading
from copy import deepcopy
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta
from importlib import import_module
from unittest.mock import patch

import pytest

from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_proof_dispatch import ProofDispatchRig
from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_async_owner import TvAsyncOwner


def api():
    return import_module("workers.jio_tv_activation_flow")


class ControlInterrupt(BaseException):
    """Exercise control-flow preservation without interrupting pytest itself."""


@pytest.fixture
def flow_env(activation_env, monkeypatch, request):
    if hasattr(request, "param"):
        from tests.test_jio_tv_activation_intent import (
            activation_env as activation_factory,
        )
        from tests.test_jio_tv_input_journal import db
        from tests.test_jio_tv_request_flow import env as request_env
        from tests.test_jio_tv_verify_flow import env as verify_env
        from tests.test_jio_tv_verify_flow import make

        original = verify_env.__wrapped__(request_env.__wrapped__(db.__wrapped__()))
        database, device, _, scope, _ = original
        clear, opened = request.param
        database.jobs.update_one({}, {"$set": {
            "target_app": "sonyliv", "clear_app_data": clear, "open_app": opened}})
        assert make(original).run(scope, after=device.now).state == "applied"
        template = ({name: list(database[name].find()) for name in ("jobs", "leases", "intents")},
            device.now, list(device.keys), list(device.reads), device.phone_device.executions)
        activation_env = activation_factory.__wrapped__(template)
    database, device, journal, _ = activation_env
    deadline = journal._now() + timedelta(seconds=300)
    database.jobs.update_one({}, {"$set": {"lease_until": deadline}})
    database.leases.update_one({}, {"$set": {"lease_until": deadline}})
    job = database.jobs.find_one()
    current = TvActivationScope.from_job(journal, job)
    with patch("dotenv.load_dotenv", return_value=False):
        worker_api = import_module("workers.jio_stb_worker")
    rig = ProofDispatchRig(worker_api, current)
    rig.now = device.now
    original_now = journal._now()
    journal._clock = lambda: original_now + timedelta(seconds=rig.now - device.now)
    monkeypatch.setattr(worker_api, "time", rig)

    class JournalDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return journal._now()

    monkeypatch.setattr(import_module("workers.jio_tv_async_owner"), "datetime", JournalDateTime)
    owner = TvAsyncOwner()
    try:
        yield database, journal, job, current, rig, owner
    finally:
        owner.close()


def ports_for(env, **changes):
    _, _, _, current, rig, _ = env
    fact = current._metadata["tv_apps_checkpoint"]

    def observe_app(*, target_app, action, after):
        proof = rig.produce(target_app=target_app, action=action, after=after)
        return proof._scene, proof._view

    fields = dict(run_app=rig.worker.clear_and_open_app, observe_app=observe_app,
        guard=lambda: True, clock=rig.monotonic, native_drain_budget_seconds=10,
        **{key: fact[key] for key in ("qualification_id", "source_session", "source_uuid",
                                      "phone_session", "context")})
    return api().TvActivationPorts(**{**fields, **changes})


def flow_for(env, **changes):
    return api().TvActivationFlow(env[1], ports=ports_for(env, **changes), owner=env[5])


def test_actual_worker_phase_reserves_before_movement_and_completes_only_after_real_close(flow_env):
    # Catches missing reserve, early lane release/completion, or the standby tail.
    database, _, job, current, rig, owner = flow_env
    run_app = rig.worker.clear_and_open_app

    def run_once(target_app, **options):
        row = database.intents.find_one({"_id": current.intent_id})
        assert row["state"] == "intent" and "open_receipt" not in row
        assert set(options) == {"clear_data", "open_app", "before_tv_navigation",
            "before_app_action", "before_tv_dispatch", "before_sensitive_step", "on_activation_step"}
        assert owner.drain_receipt is None
        result = run_app(target_app, **options)
        assert database.jobs.find_one()["state"] == "ready_stb"
        assert database.jobs.find_one()["attempts"] == job["attempts"]
        assert database.intents.find_one({"_id": current.intent_id})["state"] == "intent"
        return result

    flow = flow_for(flow_env, run_app=run_once)
    assert flow.run(current).state == "applied"
    completed = database.jobs.find_one()
    row = database.intents.find_one({"_id": current.intent_id})
    assert completed["state"] == "completed"
    assert completed["attempts"]["stb"] == job["attempts"].get("stb", 0) + 1
    assert completed["tv_cleanup_state"] == "completed"
    assert completed["tv_activation_intent_id"] == current.intent_id
    assert "tv_activation_step_at" in completed and "activation_delivery_done_at" not in completed
    assert row["state"] == "completed"
    assert owner.owns_drain(owner.drain_receipt)
    assert row["completion_receipt"]["drained_at"].replace(tzinfo=owner.drain_receipt.closed_at.tzinfo) <= owner.drain_receipt.closed_at
    assert [item[1] for item in rig.proofs] == [
        "navigate_rows", "navigate_rows", "select_target", "clear_data", "confirm_clear", "open"]
    before = deepcopy(completed), list(rig.events)
    with pytest.raises(api().TvActivationFlowError):
        flow.run(current)
    assert (database.jobs.find_one(), rig.events) == before


@pytest.mark.parametrize("stage", ["before_open", "after_open"])
@pytest.mark.parametrize("kind", ["ordinary", "control", "cancelled"])
def test_failure_always_drains_and_only_real_open_can_complete_with_attention(flow_env, stage, kind):
    # Catches turning pre-Open failure into success, losing Open, or swallowing control errors.
    database, _, job, current, rig, owner = flow_env
    problem = (RuntimeError("PRIVATE-TAIL-PAYLOAD") if kind == "ordinary" else
               ControlInterrupt("PRIVATE-CONTROL") if kind == "control" else asyncio.CancelledError())
    original = rig.worker.clear_and_open_app

    def failing(target_app, **options):
        if stage == "before_open":
            options["before_sensitive_step"]()
            raise problem
        original(target_app, **options)
        raise problem

    expected = api().TvActivationFlowError if kind == "ordinary" else type(problem)
    with pytest.raises(expected) as caught:
        flow_for(flow_env, run_app=failing).run(current)
    assert owner.owns_drain(owner.drain_receipt)
    if kind == "ordinary":
        assert str(caught.value) == "tv_activation_flow_held" and "PRIVATE" not in str(caught.value)
    else:
        assert caught.value is problem
    result = database.jobs.find_one()
    row = database.intents.find_one({"_id": current.intent_id})
    if stage == "after_open":
        assert result["state"] == "completed" and result["tv_cleanup_state"] == "needs_attention"
        assert result["tv_cleanup_failure_code"] == "tv_activation_cleanup_incomplete"
        assert "tv_activation_step_at" in result and row["state"] == "completed"
        assert result["attempts"]["stb"] == job["attempts"].get("stb", 0) + 1
    else:
        assert result == job and row["state"] == "intent"
        assert "completion_receipt" not in row and "open_receipt" not in row


def test_runner_return_without_actual_open_callback_is_held_after_drain(flow_env):
    # Catches treating a successful port return or page observation as native Open ACK.
    database, _, job, current, _, owner = flow_env
    with pytest.raises(api().TvActivationFlowError):
        flow_for(flow_env, run_app=lambda *_args, **_kwargs: None).run(current)
    assert owner.owns_drain(owner.drain_receipt)
    assert database.jobs.find_one() == job
    row = database.intents.find_one({"_id": current.intent_id})
    assert row["state"] == "intent" and "open_receipt" not in row and "completion_receipt" not in row


@pytest.mark.parametrize("field", ["qualification_id", "source_session", "source_uuid", "phone_session", "context"])
def test_changed_original_port_identity_never_reserves_or_moves(flow_env, field):
    # Catches silently substituting new physical/source identity for historical Apps identity.
    database, _, job, current, rig, owner = flow_env
    with pytest.raises(api().TvActivationFlowError):
        flow_for(flow_env, **{field: "unrelated"}).run(current)
    assert database.intents.count_documents({"action": "activate_app"}) == 0
    assert database.jobs.find_one() == job and rig.inputs() == []
    assert owner.owns_drain(owner.drain_receipt)


@pytest.mark.parametrize("budget", [None, False, 0, -1, float("inf"), float("nan"), "10"])
def test_no_missing_default_or_malformed_native_budget_can_construct_flow(flow_env, budget):
    # Catches invented finite bounds or accepting bool/NaN as a qualified native maximum.
    with pytest.raises(api().TvActivationFlowError, match="^tv_activation_flow_config_invalid$"):
        flow_for(flow_env, native_drain_budget_seconds=budget)
    assert flow_env[0].intents.count_documents({"action": "activate_app"}) == 0


@pytest.mark.parametrize("collection", ["jobs", "leases"])
def test_live_positive_but_insufficient_lease_budget_stops_before_native_movement(flow_env, collection):
    # Catches the expiry>now check being mistaken for a finite-runner lease budget.
    database, journal, _, current, rig, owner = flow_env
    database[collection].update_one({}, {"$set": {"lease_until": journal._now() + timedelta(seconds=9)}})
    with pytest.raises(api().TvActivationFlowError):
        flow_for(flow_env).run(current)
    assert rig.inputs() == [] and not any(event[0] == "rows" for event in rig.events)
    assert owner.owns_drain(owner.drain_receipt)
    assert "tv_activation_step_at" not in database.jobs.find_one()


@pytest.mark.parametrize("decision", [False, 0, 1, "yes"])
def test_external_guard_requires_literal_none_or_true_before_reservation(flow_env, decision):
    # Catches truthy integer/string approval, including Python True==1 coercion.
    database, _, _, current, rig, _ = flow_env
    with pytest.raises(api().TvActivationFlowError):
        flow_for(flow_env, guard=lambda: decision).run(current)
    assert database.intents.count_documents({"action": "activate_app"}) == 0
    assert rig.inputs() == []


def test_private_original_scope_does_not_follow_later_caller_mutation(flow_env):
    # Catches storing the caller's nested mutable phase snapshot across callbacks.
    database, _, job, current, rig, _ = flow_env
    original = rig.worker.clear_and_open_app

    def mutate_then_run(target_app, **options):
        current._metadata["attempts"]["stb"] = 999
        return original(target_app, **options)

    assert flow_for(flow_env, run_app=mutate_then_run, guard=lambda: None).run(current).state == "applied"
    assert database.jobs.find_one()["attempts"]["stb"] == job["attempts"].get("stb", 0) + 1


def test_prebuilt_proof_is_not_an_observation_pair_and_never_selects_app(flow_env):
    # Catches bypassing construction from the retained scope and SAME scene/view.
    database, _, _, current, rig, _ = flow_env
    with pytest.raises(api().TvActivationFlowError):
        flow_for(flow_env, observe_app=rig.produce).run(current)
    assert rig.inputs() == []
    assert "tv_activation_step_at" not in database.jobs.find_one()


def test_ports_are_frozen_and_private_configuration_is_not_in_repr(flow_env):
    # Catches mutable adapter identity/budget policy changing mid-phase.
    ports = ports_for(flow_env)
    with pytest.raises(FrozenInstanceError):
        ports.native_drain_budget_seconds = 1
    assert "obs-session" not in repr(ports) and "qualification-A" not in repr(ports)


def test_only_actual_async_owner_can_bind_phase_completion(flow_env):
    # Catches accepting a boolean/fake close port as native drain authority.
    with pytest.raises(api().TvActivationFlowError, match="^tv_activation_flow_config_invalid$"):
        api().TvActivationFlow(flow_env[1], ports=ports_for(flow_env), owner=object())


@pytest.mark.parametrize("flow_env", [(True, False), (False, True)], indirect=True)
def test_original_clear_only_or_open_without_clear_uses_original_sealed_policy(flow_env):
    # Catches upgrading original disabled flags or fabricating Open for clear-only.
    database, _, job, current, _, _ = flow_env
    assert flow_for(flow_env).run(current).state == "applied"
    result = database.jobs.find_one()
    row = database.intents.find_one({"_id": current.intent_id})
    assert result["state"] == "completed" and result["tv_cleanup_state"] == "completed"
    assert ("open_receipt" in row) is job["open_app"]
    assert ("tv_activation_step_at" in result) is job["open_app"]
    assert "activation_delivery_done_at" not in result


def test_owner_thread_refusal_happens_before_reservation_or_native_work(flow_env):
    # Catches reserving/dispatching on a thread that cannot retain and drain its owner.
    database, _, job, current, rig, owner = flow_env
    flow, errors = flow_for(flow_env), []

    def wrong_thread():
        try:
            flow.run(current)
        except RuntimeError as error:
            errors.append(error)

    thread = threading.Thread(target=wrong_thread)
    thread.start()
    thread.join(2)
    assert not thread.is_alive()
    assert len(errors) == 1 and type(errors[0]) is api().TvActivationFlowError
    assert database.intents.count_documents({"action": "activate_app"}) == 0
    assert database.jobs.find_one() == job and rig.inputs() == []
    assert owner.drain_receipt is None


def test_final_owner_io_cannot_refresh_an_aged_original_app_proof(flow_env):
    # Catches moving proof validation before the worker's final slow owner IO.
    database, _, _, current, rig, _ = flow_env
    original = ports_for(flow_env).observe_app
    pending = False

    def observe_app(**options):
        nonlocal pending
        pair = original(**options)
        pending = options["action"] == "open"
        return pair

    def guard():
        nonlocal pending
        if pending:
            pending = False
            rig.now += 3
        return True

    with pytest.raises(api().TvActivationFlowError):
        flow_for(flow_env, observe_app=observe_app, guard=guard).run(current)
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP"]
    assert "tv_activation_step_at" not in database.jobs.find_one()


def test_native_budget_is_rechecked_after_qualified_producer_before_finite_rows(flow_env):
    # Catches letting slow producer work consume the runner's reserved lease budget.
    database, journal, _, current, rig, _ = flow_env
    original = ports_for(flow_env).observe_app
    observations = 0

    def observe_app(**options):
        nonlocal observations
        pair = original(**options)
        observations += 1
        if observations == 2:
            database.leases.update_one({}, {"$set": {
                "lease_until": journal._now() + timedelta(seconds=9)}})
        return pair

    with pytest.raises(api().TvActivationFlowError):
        flow_for(flow_env, observe_app=observe_app).run(current)
    assert not any(event[0] == "rows" for event in rig.events) and rig.inputs() == []
    assert "tv_activation_step_at" not in database.jobs.find_one()


def test_busy_reentry_never_closes_the_running_phase_owner(flow_env):
    # Catches nested use closing/releasing the owner beneath the active runner.
    _, _, _, current, rig, owner = flow_env
    original = rig.worker.clear_and_open_app
    flow = None

    def reenter_then_run(target_app, **options):
        with pytest.raises(api().TvActivationFlowError, match="^tv_activation_flow_busy$"):
            flow.run(current)
        assert owner.drain_receipt is None
        return original(target_app, **options)

    flow = flow_for(flow_env, run_app=reenter_then_run)
    assert flow.run(current).state == "applied"
