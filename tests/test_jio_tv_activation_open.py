"""Actual-ACK callback metadata, using the real consumed-OTP journal offline."""

from copy import deepcopy
from datetime import timedelta
from importlib import import_module

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest fixture export.
)
from workers.jio_tv_activation_intent import TvActivationScope


def api():
    return import_module("workers.jio_tv_activation_open")


def bound(env, guard=lambda: True):
    scope = TvActivationScope.from_job(env[2], env[3])
    controller = api().TvActivationOpenCommitter(env[2], guard=guard)
    assert controller.reserve(scope).state == "reserved"
    return controller, scope


def test_open_callback_records_journal_before_delivery_checkpoint_and_keeps_lane(activation_env, monkeypatch):
    # Catches job-first delivery, releasing the input lane, or premature attempts.
    database, device, journal, job = activation_env
    original_keys = list(device.keys)
    controller, scope = bound(activation_env)
    assert "tv_activation_step_at" not in database.jobs.find_one()
    write = controller._jobs.update_one

    def checkpoint(query, update, **kwargs):
        row = journal._intents.find_one({"_id": scope.intent_id})
        assert row["state"] == "intent"
        assert set(row["open_receipt"]) == {"schema", "opened_at", "recorded_at"}
        assert row["open_receipt"]["schema"] == 1
        assert controller._jobs.write_concern.document == {"w": "majority", "j": True}
        return write(query, update, **kwargs)

    monkeypatch.setattr(controller._jobs, "update_one", checkpoint)
    device.now += 1
    opened = journal._now()
    assert controller.record_open().state == "applied"
    result = database.jobs.find_one()
    assert result["tv_activation_step_at"].replace(tzinfo=opened.tzinfo) == opened
    assert result["tv_activation_intent_id"] == scope.intent_id
    assert result["tv_cleanup_state"] == "in_progress" and result["state"] == "ready_stb"
    assert result["attempts"] == job["attempts"]
    assert "activation_delivery_done_at" not in result
    assert "completed_at" not in result and device.keys == original_keys
    assert len(result.get("audit", [])) == len(job.get("audit", [])) + 1
    assert controller.require_owned() is True
    with pytest.raises(api().TvActivationOpenError, match="^tv_activation_open_held$"):
        controller.record_open()


def test_unreserved_callback_and_factual_recovery_never_invent_open(activation_env):
    # Catches turning a saved reservation/history into new native ACK evidence.
    database, _, journal, job = activation_env
    controller = api().TvActivationOpenCommitter(journal, guard=lambda: True)
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()
    original, scope = bound(activation_env)
    with pytest.raises(api().TvActivationOpenError):
        controller.recover(scope)
    assert database.jobs.find_one() == job
    assert "open_receipt" not in database.intents.find_one({"_id": scope.intent_id})
    assert original.require_owned() is True


@pytest.mark.parametrize("collection,applied", [("intents", False), ("intents", True),
                                              ("jobs", False), ("jobs", True)])
def test_lost_ack_stops_callback_without_retry_and_recovery_is_factual(
    activation_env, monkeypatch, collection, applied,
):
    # Catches retrying an ambiguous write/Open or requiring an OTP on recovery.
    database, device, journal, _ = activation_env
    original_keys = list(device.keys)
    controller, scope = bound(activation_env)
    target = controller._intents if collection == "intents" else controller._jobs
    write, attempts = target.update_one, []

    def uncertain(query, update, **kwargs):
        attempts.append(True)
        if applied:
            write(query, update, **kwargs)
        raise AutoReconnect("PRIVATE-OPEN-ACK")

    with monkeypatch.context() as patcher:
        patcher.setattr(target, "update_one", uncertain)
        with pytest.raises(api().TvActivationOpenError, match="^tv_activation_open_write_uncertain$") as caught:
            controller.record_open()
        assert "PRIVATE" not in str(caught.value)
        with pytest.raises(api().TvActivationOpenError):
            controller.record_open()
        assert attempts == [True]
    recovered = api().TvActivationOpenCommitter(journal, guard=lambda: True)
    if collection == "intents" and not applied:
        with pytest.raises(api().TvActivationOpenError):
            recovered.recover(scope)
        assert "tv_activation_step_at" not in database.jobs.find_one()
    else:
        state = "already_applied" if collection == "jobs" and applied else "applied"
        assert recovered.recover(scope).state == state
        before = deepcopy(database.jobs.find_one())
        assert recovered.recover(scope).state == "already_applied"
        assert database.jobs.find_one() == before
    with pytest.raises(api().TvActivationOpenError):
        recovered.require_owned()
    assert device.keys == original_keys


@pytest.mark.parametrize("change", [
    {"customer_cancelled_at": "changed"}, {"lease_owner": "worker-B"},
    {"device_fencing_token": 8}, {"target_app": "zee5"}, {"open_app": False},
    {"attempts.stb": 9}, {"tv_activation_intent_id": "wrong-receipt"},
    {"tv_activation_step_at": "wrong-time"}, {"tv_cleanup_state": "complete"},
])
def test_post_open_guard_still_rejects_changed_owner_binding_or_promotion(activation_env, change):
    # Catches stripping arbitrary markers/current data to force original scope.
    database = activation_env[0]
    controller, _ = bound(activation_env)
    controller.record_open()
    database.jobs.update_one({}, {"$set": change})
    with pytest.raises(api().TvActivationOpenError):
        controller.require_owned()


def test_early_delivery_can_finish_during_cleanup_without_revoking_exact_open(activation_env):
    # Catches freezing legitimate early delivery, while preserving original scope.
    database, device, journal, job = activation_env
    controller, _ = bound(activation_env)
    controller.record_open()
    device.now += 1
    database.jobs.update_one({}, {"$set": {"activation_delivery_done_at": journal._now()},
                                  "$unset": {"bot_lock_until": ""},
                                  "$push": {"audit": {"state": "activation_delivered"}}})
    assert controller.require_owned() is True
    assert database.jobs.find_one()["attempts"] == job["attempts"]


@pytest.mark.parametrize("bad", ["future", "before_open", "cycle_without_delivery"])
def test_post_open_guard_does_not_accept_malformed_delivery_fields(activation_env, bad):
    # Catches treating any delivery-like field as authorized concurrent progress.
    database, _, journal, _ = activation_env
    controller, _ = bound(activation_env)
    controller.record_open()
    fields = ({"activation_delivery_cycle": 2} if bad == "cycle_without_delivery" else
              {"activation_delivery_done_at": journal._now() + timedelta(
                  seconds=1 if bad == "future" else -1)})
    database.jobs.update_one({}, {"$set": fields})
    with pytest.raises(api().TvActivationOpenError):
        controller.require_owned()


def test_cancellation_during_receipt_write_never_promotes_job_or_allows_cleanup(activation_env, monkeypatch):
    # Catches relying on ownership checked only before slow durable receipt IO.
    database = activation_env[0]
    controller, scope = bound(activation_env)
    write = controller._intents.update_one

    def cancelled(query, update, **kwargs):
        result = write(query, update, **kwargs)
        database.jobs.update_one({}, {"$set": {"customer_cancelled_at": "cancelled"}})
        return result

    monkeypatch.setattr(controller._intents, "update_one", cancelled)
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()
    assert "open_receipt" in database.intents.find_one({"_id": scope.intent_id})
    assert "tv_activation_step_at" not in database.jobs.find_one()


def test_cancel_after_native_ack_preserves_fact_but_never_promotes_cancelled_job(activation_env):
    # Catches discarding real ACK evidence if ownership changes after the click.
    database = activation_env[0]
    controller, scope = bound(activation_env)
    database.jobs.update_one({}, {"$set": {"customer_cancelled_at": "cancelled-after-ack"}})
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()
    assert "open_receipt" in database.intents.find_one({"_id": scope.intent_id})
    assert "tv_activation_step_at" not in database.jobs.find_one()
    with pytest.raises(api().TvActivationOpenError):
        controller.require_owned()


def test_expired_device_lease_after_open_never_authorizes_tail_input(activation_env):
    # Catches using only the job lease after durable Open promotion.
    database, _, journal, _ = activation_env
    controller, _ = bound(activation_env)
    controller.record_open()
    database.leases.update_one({}, {"$set": {"lease_until": journal._now()}})
    with pytest.raises(api().TvActivationOpenError):
        controller.require_owned()


def test_bson_naive_receipt_read_preserves_the_original_ack_instant(activation_env, monkeypatch):
    # Catches treating Mongo's naive UTC decoding as a different ACK timestamp.
    controller, _ = bound(activation_env)
    read = controller._intents.find_one

    def bson_read(*args, **kwargs):
        row = read(*args, **kwargs)
        if row and "open_receipt" in row:
            for name in ("opened_at", "recorded_at"):
                row["open_receipt"][name] = row["open_receipt"][name].replace(tzinfo=None)
        return row

    monkeypatch.setattr(controller._intents, "find_one", bson_read)
    assert controller.record_open().state == "applied"
    assert controller.require_owned() is True


def test_real_bson_millisecond_precision_does_not_turn_ack_into_uncertainty(activation_env):
    # Catches exact Python microseconds being compared with BSON's milliseconds.
    database, _, journal, _ = activation_env
    moment = journal._now() + timedelta(microseconds=321)
    journal._clock = lambda: moment
    controller, scope = bound(activation_env)
    assert controller.record_open().state == "applied"
    saved = database.intents.find_one({"_id": scope.intent_id})["open_receipt"]
    expected = moment.replace(microsecond=moment.microsecond // 1000 * 1000)
    assert saved["opened_at"].replace(tzinfo=expected.tzinfo) == expected
    assert controller.require_owned() is True


def connected(monkeypatch, env):
    from unittest.mock import patch

    from tests.test_jio_tv_activation_proof_dispatch import ProofDispatchRig
    from tests.test_jio_tv_input_journal import NOW

    with patch("dotenv.load_dotenv", return_value=False):
        worker_api = import_module("workers.jio_stb_worker")
    original = TvActivationScope.from_job(env[2], env[3])
    rig = ProofDispatchRig(worker_api, original)
    rig.now = env[1].now
    env[2]._clock = lambda: NOW + timedelta(seconds=rig.now - 100)
    monkeypatch.setattr(worker_api, "time", rig)
    controller, _ = bound(env)
    return rig, controller


def test_real_open_callback_commits_before_existing_launch_wait_and_exit(activation_env, monkeypatch):
    # Catches placing durable receipt after cleanup, or using a replacement flow.
    database, _, journal, _ = activation_env
    rig, controller = connected(monkeypatch, activation_env)
    sleep = rig.sleep

    def guarded_wait(seconds):
        if seconds == 10:
            assert "open_receipt" in journal._intents.find_one({"action": "activate_app"})
            assert "tv_activation_step_at" in database.jobs.find_one()
        sleep(seconds)

    monkeypatch.setattr(rig, "sleep", guarded_wait)
    rig.run(before_sensitive_step=controller.require_owned, on_activation_step=controller.record_open)
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK", "BACK", "BACK", "OK", "BACK"]
    assert controller.require_owned() is True
    assert database.jobs.find_one()["state"] == "ready_stb"


def test_real_callback_storage_failure_stops_all_post_open_inputs(activation_env, monkeypatch):
    # Catches legacy callback's swallowed DB error allowing later tail inputs.
    database = activation_env[0]
    rig, controller = connected(monkeypatch, activation_env)

    def uncertain(*args, **kwargs):
        raise AutoReconnect("PRIVATE-OPEN-CALLBACK")

    monkeypatch.setattr(controller._jobs, "update_one", uncertain)
    with pytest.raises(api().TvActivationOpenError, match="^tv_activation_open_write_uncertain$"):
        rig.run(before_sensitive_step=controller.require_owned, on_activation_step=controller.record_open)
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK"]
    assert not [seconds for seconds in rig.sleeps if seconds == 10]
    assert "tv_activation_step_at" not in database.jobs.find_one()
    with pytest.raises(api().TvActivationOpenError):
        controller.require_owned()


@pytest.mark.parametrize("clear,opened", [(True, False), (False, True)])
def test_original_disabled_policy_is_respected_without_adopting_new_job_options(clear, opened):
    # Compatibility coverage: an original clear-only phase cannot invent Open;
    # original Open-without-Clear may still produce its actual acknowledged fact.
    from tests.test_jio_tv_input_journal import db
    from tests.test_jio_tv_request_flow import env as request_env
    from tests.test_jio_tv_verify_flow import env as verify_env
    from tests.test_jio_tv_verify_flow import make

    original = verify_env.__wrapped__(request_env.__wrapped__(db.__wrapped__()))
    database, device, _, scope, _ = original
    database.jobs.update_one({}, {"$set": {
        "target_app": "sonyliv", "clear_app_data": clear, "open_app": opened,
    }})
    assert make(original).run(scope, after=device.now).state == "applied"
    template = ({name: list(database[name].find()) for name in ("jobs", "leases", "intents")},
                device.now, list(device.keys), list(device.reads), device.phone_device.executions)
    env = activation_env.__wrapped__(template)
    controller, private_scope = bound(env)
    if opened:
        assert controller.record_open().state == "applied"
    else:
        assert controller.require_owned() is True
        with pytest.raises(api().TvActivationOpenError):
            controller.record_open()
        assert "tv_activation_step_at" not in env[0].jobs.find_one()
        assert "open_receipt" not in env[0].intents.find_one({"_id": private_scope.intent_id})
