"""Completion corruption and write races over actual Apps/Open/drain history."""

from copy import deepcopy
from dataclasses import replace
from datetime import timedelta

import pytest
from bson import Int64
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_activation_completion import (
    activation_env as activation_env,  # noqa: PLC0414 -- transitive fixture.
)
from tests.test_jio_tv_activation_completion import (
    binding_template as binding_template,  # noqa: PLC0414 -- transitive fixture.
)
from tests.test_jio_tv_activation_completion import (
    completion as completion,  # noqa: PLC0414 -- real owner/journal fixture.
)
from tests.test_jio_tv_activation_completion import finish
from workers.jio_tv_activation_open import (
    TvActivationOpenCommitter,
    TvActivationOpenError,
)
from workers.jio_tv_async_owner import TvAsyncOwnerError


def saved_only(value, monkeypatch):
    """Leave an actual durable receipt with its job CAS genuinely unacknowledged."""
    controller = value[0]

    def interrupted(query, update, **kwargs):
        raise AutoReconnect("PRIVATE-COMPLETION-JOB-ACK")

    with monkeypatch.context() as patcher:
        patcher.setattr(controller._jobs, "update_one", interrupted)
        with pytest.raises(TvActivationOpenError, match="^tv_activation_open_write_uncertain$"):
            finish(value)


def state(env):
    database, device, _, _ = env
    return (database.jobs.find_one(), list(database.intents.find()),
            list(device.keys), list(device.reads))


@pytest.mark.parametrize("bad", [
    "not_object", "missing_schema", "missing_drained", "missing_recorded", "missing_state",
    "extra", "schema_bool", "schema_float", "schema_int64", "drained_not_date",
    "recorded_not_date", "drained_before_phase", "drained_after_recorded", "recorded_future",
    "cleanup_bool", "cleanup_unknown", "completed_with_failure", "attention_without_failure",
    "attention_private_failure", "wrong_phase_action", "wrong_phase_owner", "wrong_job",
    "original_policy", "nested_counter_alias", "nested_policy_alias", "phase_completed_time",
])
def test_completed_history_corruption_cannot_become_reconciliation_or_input_permission(
    activation_env, completion, bad,
):
    # Catches permissive saved-receipt parsing or accepting another phase's
    # original policy/types when factual terminal recovery bypasses live leases.
    database, device, journal, _ = activation_env
    controller, scope, _ = completion
    finish(completion)
    row = database.intents.find_one({"_id": scope.intent_id})
    fact = row["completion_receipt"]
    values = {
        "not_object": ("completion_receipt", True),
        "extra": ("completion_receipt.private", "PRIVATE-RECEIPT"),
        "schema_bool": ("completion_receipt.schema", True),
        "schema_float": ("completion_receipt.schema", 1.0),
        "schema_int64": ("completion_receipt.schema", Int64(1)),
        "drained_not_date": ("completion_receipt.drained_at", "PRIVATE-TIME"),
        "recorded_not_date": ("completion_receipt.recorded_at", 0),
        "drained_before_phase": ("completion_receipt.drained_at", row["created_at"] - timedelta(milliseconds=1)),
        "drained_after_recorded": ("completion_receipt.drained_at", fact["recorded_at"] + timedelta(milliseconds=1)),
        "recorded_future": ("completion_receipt.recorded_at", journal._now() + timedelta(days=1)),
        "cleanup_bool": ("completion_receipt.cleanup_state", True),
        "cleanup_unknown": ("completion_receipt.cleanup_state", "failed"),
        "completed_with_failure": ("completion_receipt.failure_code", "tv_activation_cleanup_incomplete"),
        "attention_without_failure": ("completion_receipt.cleanup_state", "needs_attention"),
        "wrong_phase_action": ("action", "submit_otp"),
        "wrong_phase_owner": ("owner", "worker-B"),
        "wrong_job": ("job_id", "different-job"),
        "original_policy": ("job_snapshot.open_app", False),
        "nested_counter_alias": ("job_snapshot.attempts.verify_otp", 1.0),
        "nested_policy_alias": ("job_snapshot.tv_apps_checkpoint.activation_binding.clear_app_data", 1),
        "phase_completed_time": ("completed_at", fact["recorded_at"] + timedelta(milliseconds=1)),
    }
    if bad.startswith("missing_"):
        field = {"missing_schema": "schema", "missing_drained": "drained_at",
                 "missing_recorded": "recorded_at", "missing_state": "cleanup_state"}[bad]
        database.intents.update_one({"_id": scope.intent_id}, {"$unset": {"completion_receipt." + field: ""}})
    elif bad == "attention_private_failure":
        database.intents.update_one({"_id": scope.intent_id}, {"$set": {
            "completion_receipt.cleanup_state": "needs_attention",
            "completion_receipt.failure_code": "PRIVATE-NATIVE-ERROR"}})
    else:
        field, value = values[bad]
        database.intents.update_one({"_id": scope.intent_id}, {"$set": {field: value}})
    before = state(activation_env)
    recovered = TvActivationOpenCommitter(journal, guard=lambda: True)
    with pytest.raises(TvActivationOpenError) as caught:
        recovered.recover_completion(scope)
    assert "PRIVATE" not in str(caught.value)
    assert state(activation_env) == before
    with pytest.raises(TvActivationOpenError):
        recovered.require_owned()
    assert device.keys == before[2] and controller._completion_attempted is True


@pytest.mark.parametrize("change", [
    {"attempts.stb": 2}, {"attempts.verify_otp": 1.0}, {"tv_cleanup_state": "needs_attention"},
    {"tv_activation_intent_id": "different-phase"}, {"target_app": "zee5"},
    {"open_app": False}, {"tv_apps_checkpoint.activation_binding.clear_app_data": 1},
    {"mobile_ciphertext": "PRIVATE-RESTORED-SECRET"}, {"lease_owner": "worker-B"},
    {"customer_cancelled_at": None}, {"tv_cleanup_failure_code": "PRIVATE-ERROR"},
])
def test_terminal_job_must_still_match_exact_original_completion(
    activation_env, completion, change,
):
    # Catches terminal reconciliation stripping unrelated policy/cancellation
    # changes or accepting aliases after secrets and job leases were removed.
    database, _, journal, _ = activation_env
    _, scope, _ = completion
    finish(completion)
    database.jobs.update_one({}, {"$set": change})
    before = state(activation_env)
    with pytest.raises(TvActivationOpenError):
        TvActivationOpenCommitter(journal, guard=lambda: True).recover_completion(scope)
    assert state(activation_env) == before


def delivered(env, value):
    database, device, _, _ = env
    finish(value)
    device.now += 1
    handled = env[2]._now()
    database.jobs.update_one({}, {"$set": {
        "state": "delivered", "activation_delivery_done_at": handled,
        "updated_at": handled, "bot_handled_at": handled,
        "purge_at": handled + timedelta(days=90)}})
    return handled


def test_exact_delivered_reconciler_projection_is_factual_idempotent_and_never_reaudits(
    activation_env, completion,
):
    # Catches rejecting the legitimate reconciler or counting/auditing the same
    # activation again after completed -> delivered with its exact 90-day purge.
    handled = delivered(activation_env, completion)
    database, _, journal, original = activation_env
    scope = completion[1]
    before = state(activation_env)
    recovered = TvActivationOpenCommitter(journal, guard=lambda: False)
    for _ in range(3):
        assert recovered.recover_completion(scope).state == "already_applied"
    assert state(activation_env) == before
    current = database.jobs.find_one()
    assert current["attempts"]["stb"] == original["attempts"].get("stb", 0) + 1
    assert sum(item.get("state") == "completed" for item in current["audit"]) == 1
    assert current["bot_handled_at"] == handled
    with pytest.raises(TvActivationOpenError):
        recovered.require_owned()


@pytest.mark.parametrize("bad", [
    "missing_done", "missing_handled", "missing_purge", "handled_disagrees", "purge_89days",
    "purge_91days", "done_after_handled", "updated_future", "delivery_cycle_alias",
])
def test_delivered_is_not_a_blanket_terminal_exception(activation_env, completion, bad):
    # Catches granting arbitrary delivered rows the exact-reconciler exception.
    handled = delivered(activation_env, completion)
    database, _, journal, _ = activation_env
    if bad.startswith("missing_"):
        field = {"missing_done": "activation_delivery_done_at", "missing_handled": "bot_handled_at",
                 "missing_purge": "purge_at"}[bad]
        update = {"$unset": {field: ""}}
    else:
        field, value = {
            "handled_disagrees": ("bot_handled_at", handled - timedelta(milliseconds=1)),
            "purge_89days": ("purge_at", handled + timedelta(days=89)),
            "purge_91days": ("purge_at", handled + timedelta(days=91)),
            "done_after_handled": ("activation_delivery_done_at", handled + timedelta(milliseconds=1)),
            "updated_future": ("updated_at", handled + timedelta(days=1)),
            "delivery_cycle_alias": ("activation_delivery_cycle", 0.0),
        }[bad]
        update = {"$set": {field: value}}
    database.jobs.update_one({}, update)
    before = state(activation_env)
    with pytest.raises(TvActivationOpenError):
        TvActivationOpenCommitter(journal, guard=lambda: True).recover_completion(completion[1])
    assert state(activation_env) == before


@pytest.mark.parametrize("change", [
    {"customer_cancelled_at": None}, {"lease_owner": "worker-B"}, {"device_fencing_token": 8},
])
def test_cancellation_or_new_job_owner_between_receipt_and_job_cas_holds_lane(
    activation_env, completion, monkeypatch, change,
):
    # Catches promoting the job from an ownership decision made before durable
    # completion receipt I/O, instead of checking the newly current job/fence.
    database = activation_env[0]
    controller, scope, _ = completion
    write = controller._intents.update_one
    transitions = []

    def changed_after_receipt(query, update, **kwargs):
        result = write(query, update, **kwargs)
        if "completion_receipt" in update.get("$set", {}):
            transitions.append("receipt")
            database.jobs.update_one({}, {"$set": change})
        return result

    monkeypatch.setattr(controller._intents, "update_one", changed_after_receipt)
    before_audit = len(database.jobs.find_one()["audit"])
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    row = database.intents.find_one({"_id": scope.intent_id})
    assert row["state"] == "intent" and "completion_receipt" in row
    assert database.jobs.find_one()["state"] == "ready_stb"
    assert len(database.jobs.find_one()["audit"]) == before_audit
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    assert transitions == ["receipt"]


@pytest.mark.parametrize("change", [{"owner": "worker-B"}, {"fencing_token": 8}])
def test_device_fence_change_during_receipt_write_cannot_complete_job(
    activation_env, completion, monkeypatch, change,
):
    # Catches checking only the job lease after durable completion-receipt I/O.
    database = activation_env[0]
    controller, scope, _ = completion
    write = controller._intents.update_one

    def changed_after_receipt(query, update, **kwargs):
        result = write(query, update, **kwargs)
        if "completion_receipt" in update.get("$set", {}):
            database.leases.update_one({}, {"$set": change})
        return result

    monkeypatch.setattr(controller._intents, "update_one", changed_after_receipt)
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    assert database.jobs.find_one()["state"] == "ready_stb"
    assert database.intents.find_one({"_id": scope.intent_id})["state"] == "intent"


@pytest.mark.parametrize("race", [
    "cancel", "owner", "fence", "generation_alias", "attempt_alias", "binding_policy_alias",
])
def test_completion_job_cas_rejects_changes_after_last_current_read(
    activation_env, completion, monkeypatch, race,
):
    # Catches BSON object/numeric equality silently accepting a changed nested
    # type between the final current read and the actual completion job CAS.
    database, _, _, original = activation_env
    controller, scope, _ = completion
    write, calls = controller._jobs.update_one, []
    change = {
        "cancel": {"customer_cancelled_at": None}, "owner": {"lease_owner": "worker-B"},
        "fence": {"device_fencing_token": 8},
        "generation_alias": {"otp_generation": float(original["otp_generation"])},
        "attempt_alias": {"attempts.verify_otp": float(original["attempts"]["verify_otp"])},
        "binding_policy_alias": {"tv_apps_checkpoint.activation_binding.clear_app_data": 1},
    }[race]
    before_audit = len(database.jobs.find_one()["audit"])

    def raced(query, update, **kwargs):
        calls.append(True)
        database.jobs.update_one({}, {"$set": change})
        return write(query, update, **kwargs)

    monkeypatch.setattr(controller._jobs, "update_one", raced)
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    current = database.jobs.find_one()
    assert current["state"] == "ready_stb" and "completed_at" not in current
    assert current["attempts"].get("stb", 0) == original["attempts"].get("stb", 0)
    assert len(current["audit"]) == before_audit
    assert database.intents.find_one({"_id": scope.intent_id})["state"] == "intent"
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    assert calls == [True]


@pytest.mark.parametrize("stage", ["receipt", "terminal"])
@pytest.mark.parametrize("change", [
    {"owner": "worker-B"}, {"job_snapshot.attempts.verify_otp": 1.0},
    {"job_snapshot.tv_apps_checkpoint.activation_binding.clear_app_data": 1},
])
def test_receipt_and_terminal_lane_cas_reject_changed_original_nested_scope(
    activation_env, completion, monkeypatch, stage, change,
):
    # Catches exact original-row equality losing recursive BSON type predicates
    # at either receipt insertion or the final unresolved-lane release CAS.
    database, _, _, original = activation_env
    controller, scope, _ = completion
    write, calls = controller._intents.update_one, []

    def raced(query, update, **kwargs):
        fields = update.get("$set", {})
        hit = ("completion_receipt" in fields if stage == "receipt" else fields.get("state") == "completed")
        if hit:
            calls.append(True)
            database.intents.update_one({"_id": scope.intent_id}, {"$set": change})
        return write(query, update, **kwargs)

    monkeypatch.setattr(controller._intents, "update_one", raced)
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    row = database.intents.find_one({"_id": scope.intent_id})
    current = database.jobs.find_one()
    assert row["state"] == "intent"
    assert ("completion_receipt" in row) is (stage == "terminal")
    assert current["state"] == ("completed" if stage == "terminal" else "ready_stb")
    assert current["attempts"].get("stb", 0) == original["attempts"].get("stb", 0) + (stage == "terminal")
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    assert calls == [True]


@pytest.mark.parametrize("stage", ["receipt", "receipt_valid_replacement", "terminal"])
def test_acknowledged_write_readback_must_still_match_current_completion_facts(
    activation_env, completion, monkeypatch, stage,
):
    # Catches returning success after an acknowledged storage callback changed
    # the receipt/current binding before its immediate readback completed.
    database = activation_env[0]
    controller, scope, _ = completion
    write = controller._intents.update_one

    def changed_after_ack(query, update, **kwargs):
        result = write(query, update, **kwargs)
        fields = update.get("$set", {})
        if stage == "receipt" and "completion_receipt" in fields:
            database.intents.update_one({"_id": scope.intent_id}, {"$set": {
                "completion_receipt.schema": True}})
        elif stage == "receipt_valid_replacement" and "completion_receipt" in fields:
            row = database.intents.find_one({"_id": scope.intent_id})
            earlier = row["open_receipt"]["opened_at"]
            assert earlier < row["completion_receipt"]["drained_at"]
            database.intents.update_one({"_id": scope.intent_id}, {"$set": {
                "completion_receipt.drained_at": earlier}})
        elif stage == "terminal" and fields.get("state") == "completed":
            database.jobs.update_one({}, {"$set": {"tv_activation_intent_id": "different-phase"}})
        return result

    monkeypatch.setattr(controller._intents, "update_one", changed_after_ack)
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    assert database.jobs.find_one()["state"] == ("completed" if stage == "terminal" else "ready_stb")


@pytest.mark.parametrize("failure", ["unclosed", "finish", "runner"])
def test_missing_or_failed_actual_close_never_creates_completion_fact(
    activation_env, completion, monkeypatch, failure,
):
    # Catches treating elapsed/failed close, the closed flag, or None as actual
    # retained successful-drain proof at the first completion write boundary.
    controller, _, owner = completion
    real_close = owner._runner.close

    async def failed_finish(*, closing):
        raise RuntimeError("PRIVATE-DRAIN-ERROR")

    def failed_runner():
        raise RuntimeError("PRIVATE-RUNNER-ERROR")

    try:
        if failure != "unclosed":
            with monkeypatch.context() as patcher:
                if failure == "finish":
                    patcher.setattr(owner, "_finish", failed_finish)
                else:
                    patcher.setattr(owner._runner, "close", failed_runner)
                with pytest.raises(TvAsyncOwnerError):
                    owner.close()
        assert owner.drain_receipt is None
        before = state(activation_env)
        with pytest.raises(TvActivationOpenError):
            controller.record_completion(drain=owner.drain_receipt, cleanup_state="completed")
        assert state(activation_env) == before
    finally:
        if failure == "runner":
            real_close()
            owner._closed = True


def test_saved_unapplied_completion_recovers_once_without_fresh_input_or_attempt_increment(
    activation_env, completion, monkeypatch,
):
    # Catches a saved real completion receipt authorizing input, retries, or
    # multiple attempt/audit increments during repeated factual reconciliation.
    database, device, journal, original = activation_env
    saved_only(completion, monkeypatch)
    assert database.jobs.find_one()["state"] == "ready_stb"
    recovered = TvActivationOpenCommitter(journal, guard=lambda: True)
    io = list(device.keys), list(device.reads)
    assert recovered.recover_completion(completion[1]).state == "applied"
    before = state(activation_env)
    assert recovered.recover_completion(completion[1]).state == "already_applied"
    assert state(activation_env) == before
    current = database.jobs.find_one()
    assert current["attempts"]["stb"] == original["attempts"].get("stb", 0) + 1
    assert sum(item.get("state") == "completed" for item in current["audit"]) == 1
    assert (device.keys, device.reads) == io
    with pytest.raises(TvActivationOpenError):
        recovered.require_owned()
    changed = deepcopy(completion[1]._metadata)
    changed["open_app"] = False
    with pytest.raises(TvActivationOpenError):
        recovered.recover_completion(replace(completion[1], _metadata=changed))
