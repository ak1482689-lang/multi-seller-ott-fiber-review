"""Actual retained drain + existing phase journal, entirely offline."""

from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
from types import SimpleNamespace

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest fixture export.
)
from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_activation_open import (
    TvActivationOpenCommitter,
    TvActivationOpenError,
)
from workers.jio_tv_async_owner import TvAsyncDrainReceipt, TvAsyncOwner


@pytest.fixture
def completion(activation_env, monkeypatch):
    _, device, journal, job = activation_env
    owner_api = import_module("workers.jio_tv_async_owner")
    monkeypatch.setattr(owner_api, "datetime", SimpleNamespace(now=lambda zone: journal._now()))
    owner = TvAsyncOwner()
    scope = TvActivationScope.from_job(journal, job)
    controller = TvActivationOpenCommitter(journal, guard=lambda: True, owner=owner)
    controller.reserve(scope)
    controller.record_open()
    device.now += 1
    yield controller, scope, owner
    owner.close()


def finish(value, **changes):
    controller, _, owner = value
    return controller.record_completion(drain=owner.close(), cleanup_state="completed", **changes)


def test_actual_drain_receipt_precedes_job_completion_and_lane_release(activation_env, completion, monkeypatch):
    # Catches job-first/fence-first completion, duplicate attempts, or legacy standby.
    database, _, journal, original = activation_env
    controller, scope, owner = completion
    before_audit = len(database.jobs.find_one().get("audit", []))
    write = controller._jobs.update_one

    def complete(query, update, **kwargs):
        row = journal._intents.find_one({"_id": scope.intent_id})
        assert row["state"] == "intent" and owner.owns_drain(owner.drain_receipt) is True
        assert set(row["completion_receipt"]) == {"schema", "drained_at", "recorded_at", "cleanup_state"}
        return write(query, update, **kwargs)

    monkeypatch.setattr(controller._jobs, "update_one", complete)
    assert finish(completion).state == "applied"
    current = database.jobs.find_one()
    receipt = database.intents.find_one({"_id": scope.intent_id})
    assert current["state"] == receipt["state"] == "completed"
    assert current["completed_at"] == current["updated_at"] == receipt["completion_receipt"]["recorded_at"]
    assert current["attempts"]["stb"] == original["attempts"].get("stb", 0) + 1
    assert current["tv_cleanup_state"] == "completed" and current["tv_activation_intent_id"] == scope.intent_id
    assert "tv_activation_step_at" in current and "activation_delivery_done_at" not in current
    assert not {"mobile_ciphertext", "otp_ciphertext", "lease_owner", "lease_until", "failure_code"} & current.keys()
    assert len(current["audit"]) == before_audit + 1
    with pytest.raises(TvActivationOpenError):
        controller.require_owned()
    with pytest.raises(TvActivationOpenError):
        finish(completion)


@pytest.mark.parametrize("bad", [None, True, False, "foreign", "forged", "copy"])
def test_completion_refuses_nonretained_or_foreign_receipt_without_writes(activation_env, completion, bad):
    # Catches value/time/Boolean proof replacing the exact actual owner receipt.
    controller, _, owner = completion
    receipt = owner.close()
    other = TvAsyncOwner()
    try:
        value = (other.close() if bad == "foreign" else TvAsyncDrainReceipt(receipt.closed_at)
                 if bad == "forged" else replace(receipt) if bad == "copy" else bad)
        before = deepcopy(activation_env[0].jobs.find_one()), list(activation_env[0].intents.find())
        with pytest.raises(TvActivationOpenError):
            controller.record_completion(drain=value, cleanup_state="completed")
        assert (activation_env[0].jobs.find_one(), list(activation_env[0].intents.find())) == before
    finally:
        other.close()


@pytest.mark.parametrize("state,code", [(True, None), ("failed", None), ("completed", "private"),
                                       ("needs_attention", None), ("needs_attention", "private")])
def test_cleanup_result_is_literal_and_failure_code_fixed(activation_env, completion, state, code):
    # Catches customer/native private exceptions being saved as failure details.
    controller, _, owner = completion
    before = deepcopy(activation_env[0].jobs.find_one())
    with pytest.raises(TvActivationOpenError):
        controller.record_completion(drain=owner.close(), cleanup_state=state, failure_code=code)
    assert activation_env[0].jobs.find_one() == before


def test_after_open_tail_failure_is_fulfilled_attention_without_replay(activation_env, completion):
    # Catches undoing actual Open or reporting a failed sale after cleanup failure.
    controller, scope, owner = completion
    assert controller.record_completion(drain=owner.close(), cleanup_state="needs_attention",
        failure_code="tv_activation_cleanup_incomplete").state == "applied"
    job = activation_env[0].jobs.find_one()
    assert job["state"] == "completed" and job["tv_cleanup_state"] == "needs_attention"
    assert job["tv_cleanup_failure_code"] == "tv_activation_cleanup_incomplete"
    assert job["tv_activation_intent_id"] == scope.intent_id and "tv_activation_step_at" in job


@pytest.mark.parametrize("collection,stage,applied", [("intents", "receipt", False),
    ("intents", "receipt", True), ("jobs", "job", False), ("jobs", "job", True),
    ("intents", "terminal", False), ("intents", "terminal", True)])
def test_lost_ack_never_retries_completion_and_recovery_is_factual(
    activation_env, completion, monkeypatch, collection, stage, applied,
):
    # Catches repeated job increments/native replay after any ambiguous write.
    controller, scope, owner = completion
    target = controller._jobs if collection == "jobs" else controller._intents
    write, calls = target.update_one, []

    def uncertain(query, update, **kwargs):
        hit = stage == "job" or (stage == "receipt" and "completion_receipt" in update.get("$set", {})) or (
            stage == "terminal" and update.get("$set", {}).get("state") == "completed")
        if not hit:
            return write(query, update, **kwargs)
        calls.append(True)
        if applied:
            write(query, update, **kwargs)
        raise AutoReconnect("PRIVATE-COMPLETION-ACK")

    with monkeypatch.context() as patcher:
        patcher.setattr(target, "update_one", uncertain)
        with pytest.raises(TvActivationOpenError, match="^tv_activation_open_write_uncertain$") as caught:
            finish(completion)
        assert "PRIVATE" not in str(caught.value) and calls == [True]
        with pytest.raises(TvActivationOpenError):
            finish(completion)
        assert calls == [True]
    recovered = TvActivationOpenCommitter(activation_env[2], guard=lambda: True)
    if stage == "receipt" and not applied:
        with pytest.raises(TvActivationOpenError):
            recovered.recover_completion(scope)
    else:
        recovered.recover_completion(scope)
        before = deepcopy(activation_env[0].jobs.find_one())
        assert recovered.recover_completion(scope).state == "already_applied"
        assert activation_env[0].jobs.find_one() == before
        assert activation_env[0].intents.find_one({"_id": scope.intent_id})["state"] == "completed"
    with pytest.raises(TvActivationOpenError):
        recovered.require_owned()
    assert owner.owns_drain(owner.drain_receipt) is True


@pytest.mark.parametrize("change", [{"customer_cancelled_at": "cancel"}, {"lease_owner": "worker-B"},
    {"device_fencing_token": 8}, {"target_app": "zee5"}, {"attempts.stb": 9},
    {"open_app": False}, {"tv_cleanup_state": "bad"}])
def test_changes_after_open_before_completion_hold_lane(activation_env, completion, change):
    # Catches completion using only the old phase/Open callback ownership decision.
    database = activation_env[0]
    _, scope, _ = completion
    database.jobs.update_one({}, {"$set": change})
    with pytest.raises(TvActivationOpenError):
        finish(completion)
    assert database.intents.find_one({"_id": scope.intent_id})["state"] == "intent"
    assert database.jobs.find_one()["state"] == "ready_stb"


@pytest.mark.parametrize("which", ["job", "device"])
def test_final_lease_budget_is_not_only_positive_expiry(activation_env, completion, which):
    # Catches launching a finite runner whose drain can outlive retained ownership.
    database, _, journal, _ = activation_env
    controller = completion[0]
    deadline = journal._now() + timedelta(seconds=4)
    collection = database.jobs if which == "job" else database.leases
    collection.update_one({}, {"$set": {"lease_until": deadline}})
    with pytest.raises(TvActivationOpenError):
        controller.require_owned(budget_seconds=5)
    assert controller.require_owned(budget_seconds=3) is True


@pytest.mark.parametrize("budget", [True, -1, float("nan"), float("inf"), "3"])
def test_budget_must_be_literal_finite_nonnegative(completion, budget):
    # Catches truthy/nonfinite deadlines supplying a made-up safe native budget.
    with pytest.raises(TvActivationOpenError):
        completion[0].require_owned(budget_seconds=budget)


@pytest.mark.parametrize("marker", ["delivered_at", "same_mobile_reused_at", "otp_idle_cleanup_done_at"])
def test_accepted_null_marker_survives_completion_and_factual_recovery(activation_env, monkeypatch, marker):
    # Catches dropping accepted null-field presence, then rejecting our own
    # completion after incrementing attempts and permanently retaining the lane.
    database, device, journal, job = activation_env
    database.jobs.update_one({}, {"$set": {marker: None}})
    job[marker] = None
    owner_api = import_module("workers.jio_tv_async_owner")
    monkeypatch.setattr(owner_api, "datetime", SimpleNamespace(now=lambda zone: journal._now()))
    owner = TvAsyncOwner()
    try:
        scope = TvActivationScope.from_job(journal, job)
        controller = TvActivationOpenCommitter(journal, guard=lambda: True, owner=owner)
        controller.reserve(scope)
        controller.record_open()
        device.now += 1
        assert controller.record_completion(drain=owner.close(), cleanup_state="completed").state == "applied"
        current = database.jobs.find_one()
        assert marker in current and current[marker] is None
        assert current["state"] == database.intents.find_one({"_id": scope.intent_id})["state"] == "completed"
        assert current["attempts"]["stb"] == job["attempts"].get("stb", 0) + 1
        before = deepcopy(current)
        recovered = TvActivationOpenCommitter(journal, guard=lambda: True)
        assert recovered.recover_completion(scope).state == "already_applied"
        assert database.jobs.find_one() == before
        # Keeping the original null is not permission to accept later deletion
        # or a new value under the same completed phase.
        database.jobs.update_one({}, {"$unset": {marker: ""}})
        with pytest.raises(TvActivationOpenError):
            recovered.recover_completion(scope)
    finally:
        owner.close()
