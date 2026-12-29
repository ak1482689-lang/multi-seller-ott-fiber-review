"""Fail-closed actual-Open receipts, using real cloned Apps lineage offline."""

import asyncio
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest
from bson import Int64

from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest transitive fixture.
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest transitive fixture.
)
from tests.test_jio_tv_activation_open import api, bound
from workers.jio_tv_activation_intent import TvActivationScope


def guarded(env, initial=True):
    decision = [initial]

    def guard():
        value = decision[0]
        if isinstance(value, BaseException):
            raise value
        return value

    return api().TvActivationOpenCommitter(env[2], guard=guard), decision


@pytest.mark.parametrize("allowed", [None, True])
@pytest.mark.parametrize("denied", [False, 1, "allowed", RuntimeError("PRIVATE-GUARD-DETAIL")])
@pytest.mark.parametrize("stage", ["record_open", "after_open"])
def test_callback_and_cleanup_guard_require_exact_none_or_true(activation_env, allowed, denied, stage):
    # Catches truthiness coercion or a guard checked only when reserving.
    database, device, journal, job = activation_env
    controller, decision = guarded(activation_env, allowed)
    scope = TvActivationScope.from_job(journal, job)
    assert controller.reserve(scope).state == "reserved"
    assert controller.require_owned() is True
    if stage == "after_open":
        controller.record_open()
    decision[0] = denied
    before = database.jobs.find_one(), list(database.intents.find()), list(device.keys), list(device.reads)
    action = controller.record_open if stage == "record_open" else controller.require_owned
    with pytest.raises(api().TvActivationOpenError) as caught:
        action()
    assert str(caught.value).startswith("tv_activation_open_")
    assert "PRIVATE" not in str(caught.value)
    assert (database.jobs.find_one(), device.keys, device.reads) == (before[0], before[2], before[3])
    if stage == "record_open":
        # Actual native ACK remains a fact despite revoked permission to promote
        # the job or continue input. It must never vanish into an uncertain row.
        assert "open_receipt" in database.intents.find_one({"_id": scope.intent_id})
    else:
        assert list(database.intents.find()) == before[1]


@pytest.mark.parametrize("stage", ["reserve", "record_open", "after_open", "recover"])
def test_guard_cancellation_propagates_without_job_or_input_changes(activation_env, stage):
    # Catches swallowing cancellation and promoting an order or continuing input.
    database, device, journal, job = activation_env
    controller, decision = guarded(activation_env)
    scope = TvActivationScope.from_job(journal, job)
    if stage != "reserve":
        controller.reserve(scope)
    if stage in {"after_open", "recover"}:
        controller.record_open()
    if stage == "recover":
        controller, decision = guarded(activation_env)
    decision[0] = asyncio.CancelledError()
    before = database.jobs.find_one(), list(database.intents.find()), list(device.keys), list(device.reads)
    actions = {"reserve": lambda: controller.reserve(scope), "record_open": controller.record_open,
               "after_open": controller.require_owned, "recover": lambda: controller.recover(scope)}
    with pytest.raises(asyncio.CancelledError):
        actions[stage]()
    assert (database.jobs.find_one(), device.keys, device.reads) == (before[0], before[2], before[3])
    if stage == "record_open":
        assert "open_receipt" in database.intents.find_one({"_id": scope.intent_id})
    else:
        assert list(database.intents.find()) == before[1]


@pytest.mark.parametrize("stage", ["reserve", "recover"])
@pytest.mark.parametrize("denied", [False, 1, RuntimeError("PRIVATE-EXTERNAL-FAILURE")])
def test_unowned_reservation_or_recovery_never_binds_a_phase(activation_env, denied, stage):
    # Catches factual recovery or a failed reservation installing an input phase.
    database, _, journal, job = activation_env
    scope = TvActivationScope.from_job(journal, job)
    if stage == "recover":
        original, scope = bound(activation_env)
        original.record_open()
    controller, _ = guarded(activation_env, denied)
    before = database.jobs.find_one(), list(database.intents.find())
    with pytest.raises(api().TvActivationOpenError) as caught:
        (controller.reserve if stage == "reserve" else controller.recover)(scope)
    assert "PRIVATE" not in str(caught.value)
    assert (database.jobs.find_one(), list(database.intents.find())) == before
    with pytest.raises(api().TvActivationOpenError):
        controller.require_owned()
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()


def test_retained_phase_does_not_follow_later_mutation_of_callers_nested_scope(activation_env):
    # Catches a frozen dataclass retaining shared, still-mutable metadata dictionaries.
    database, _, _, job = activation_env
    controller, scope = bound(activation_env)
    identity = scope.intent_id
    scope._metadata["attempts"]["verify_otp"] = 99
    scope._metadata["tv_apps_checkpoint"]["source_session"] = "PRIVATE-OTHER-SOURCE"
    scope._metadata["target_app"] = "zee5"
    controller.record_open()
    assert controller.require_owned() is True
    current = database.jobs.find_one()
    assert current["tv_activation_intent_id"] == identity
    assert current["attempts"] == job["attempts"]
    assert current["tv_apps_checkpoint"] == job["tv_apps_checkpoint"]


@pytest.mark.parametrize("field,value", [
    ("target_app", "zee5"), ("open_app", False), ("clear_app_data", 1),
    ("otp_generation", 1.0), ("device_fencing_token", Int64(7)),
    ("lease_until", "PRIVATE-INVALID-DEADLINE"),
])
def test_forged_original_scope_cannot_reserve_or_install_callback(activation_env, field, value):
    # Catches trusting caller-constructed scope objects without original typed lineage.
    database, _, journal, job = activation_env
    scope = TvActivationScope.from_job(journal, job)
    metadata = deepcopy(scope._metadata)
    metadata[field] = value
    controller = api().TvActivationOpenCommitter(journal, guard=lambda: True)
    before = database.jobs.find_one(), list(database.intents.find())
    with pytest.raises(api().TvActivationOpenError) as caught:
        controller.reserve(replace(scope, _metadata=metadata))
    assert "PRIVATE" not in str(caught.value)
    assert (database.jobs.find_one(), list(database.intents.find())) == before
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()


@pytest.mark.parametrize("bad", [
    "receipt_not_object", "receipt_schema_bool", "receipt_schema_float", "receipt_extra",
    "receipt_missing_recorded", "opened_not_date", "recorded_not_date", "opened_before_phase",
    "recorded_before_open", "opened_future", "recorded_future", "row_schema_bool",
    "row_scope_schema_float", "row_owner", "row_fence_type", "row_extra", "row_future",
    "snapshot_source", "snapshot_policy", "snapshot_counter_type", "snapshot_extra",
])
def test_malformed_or_rebound_saved_receipt_is_never_cleanup_or_recovery_evidence(activation_env, bad):
    # Catches tolerant receipt parsing, timestamp refresh, or rebinding saved source/policy.
    database, device, journal, _ = activation_env
    controller, scope = bound(activation_env)
    device.now += 1
    controller.record_open()
    row = database.intents.find_one({"_id": scope.intent_id})
    receipt = row["open_receipt"]
    mutations = {
        "receipt_not_object": ("open_receipt", []),
        "receipt_schema_bool": ("open_receipt.schema", True),
        "receipt_schema_float": ("open_receipt.schema", 1.0),
        "receipt_extra": ("open_receipt.extra", "PRIVATE-EXTRA"),
        "opened_not_date": ("open_receipt.opened_at", "PRIVATE-TIME"),
        "recorded_not_date": ("open_receipt.recorded_at", 100),
        "opened_before_phase": ("open_receipt.opened_at", row["created_at"] - timedelta(seconds=1)),
        "recorded_before_open": ("open_receipt.recorded_at", receipt["opened_at"] - timedelta(seconds=1)),
        "opened_future": ("open_receipt.opened_at", journal._now() + timedelta(seconds=1)),
        "recorded_future": ("open_receipt.recorded_at", journal._now() + timedelta(seconds=1)),
        "row_schema_bool": ("schema", True), "row_scope_schema_float": ("scope_schema", 4.0),
        "row_owner": ("owner", "PRIVATE-OTHER-OWNER"), "row_fence_type": ("fencing_token", 7.0),
        "row_extra": ("unexpected", "PRIVATE-EXTRA"),
        "row_future": ("created_at", journal._now() + timedelta(seconds=1)),
        "snapshot_source": ("job_snapshot.tv_apps_checkpoint.source_session", "PRIVATE-SOURCE"),
        "snapshot_policy": ("job_snapshot.open_app", False),
        "snapshot_counter_type": ("job_snapshot.attempts.verify_otp", 1.0),
        "snapshot_extra": ("job_snapshot.unexpected", "PRIVATE-EXTRA"),
    }
    if bad == "receipt_missing_recorded":
        database.intents.update_one({"_id": scope.intent_id}, {"$unset": {"open_receipt.recorded_at": ""}})
    else:
        field, value = mutations[bad]
        database.intents.update_one({"_id": scope.intent_id}, {"$set": {field: value}})
    before = database.jobs.find_one(), list(database.intents.find()), list(device.keys), list(device.reads)
    recovered = api().TvActivationOpenCommitter(journal, guard=lambda: True)
    for action in (controller.require_owned, lambda: recovered.recover(scope)):
        with pytest.raises(api().TvActivationOpenError) as caught:
            action()
        assert "PRIVATE" not in str(caught.value)
    assert (database.jobs.find_one(), list(database.intents.find()), device.keys, device.reads) == before


@pytest.mark.parametrize("collection,field,value", [
    ("jobs", "customer_cancelled_at", None), ("jobs", "customer_cancel_refund_pending", True),
    ("jobs", "customer_cancel_refund_pending", 1), ("jobs", "customer_cancel_refunded_at", "done"),
    ("jobs", "lease_owner", ["worker-A"]), ("jobs", "device_fencing_token", 7.0),
    ("jobs", "device_fencing_token", Int64(7)), ("jobs", "otp_generation", 1.0),
    ("jobs", "otp_expiry_requeues", False), ("jobs", "attempts.verify_otp", 1.0),
    ("jobs", "number_backend", ["tv"]), ("jobs", "clear_app_data", 1),
    ("jobs", "otp_input_clear_pending", True), ("jobs", "otp_postcheck_pending", True),
    ("jobs", "completed_at", "done"), ("jobs", "state", "completed"),
    ("leases", "owner", ["worker-A"]), ("leases", "fencing_token", Int64(7)),
    ("leases", "fencing_token", 7.0), ("leases", "lease_until", "PRIVATE-NOT-DATE"),
])
@pytest.mark.parametrize("after_open", [False, True])
def test_current_owner_cancellation_policy_and_counter_changes_are_not_projected_away(
    activation_env, collection, field, value, after_open,
):
    # Catches treating the post-Open projection as permission to ignore other edits.
    database, device, _, _ = activation_env
    controller, _ = bound(activation_env)
    if after_open:
        controller.record_open()
    database[collection].update_one({}, {"$set": {field: value}})
    before = database.jobs.find_one(), list(database.intents.find()), list(device.keys), list(device.reads)
    with pytest.raises(api().TvActivationOpenError) as caught:
        controller.require_owned()
    assert "PRIVATE" not in str(caught.value)
    assert (database.jobs.find_one(), list(database.intents.find()), device.keys, device.reads) == before


@pytest.mark.parametrize("race", ["cancel", "generation_type", "nested_counter_type", "nested_policy_type"])
def test_job_cas_rejects_change_after_last_guard_without_persisting_delivery_checkpoint(
    activation_env, monkeypatch, race,
):
    # Catches top-level object equality accepting changed nested numeric aliases.
    database, _, _, job = activation_env
    controller, _ = bound(activation_env)
    write, calls = controller._jobs.update_one, []
    changes = {"cancel": {"customer_cancelled_at": None},
               "generation_type": {"otp_generation": float(job["otp_generation"])},
               "nested_counter_type": {"attempts.verify_otp": float(job["attempts"]["verify_otp"])},
               "nested_policy_type": {"tv_apps_checkpoint.activation_binding.clear_app_data": 1}}

    def raced(query, update, **kwargs):
        calls.append(True)
        database.jobs.update_one({}, {"$set": changes[race]})
        return write(query, update, **kwargs)

    monkeypatch.setattr(controller._jobs, "update_one", raced)
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()
    assert calls == [True]
    assert "tv_activation_step_at" not in database.jobs.find_one()
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()


@pytest.mark.parametrize("race", ["owner", "nested_counter_type"])
def test_receipt_cas_does_not_attach_ack_to_a_changed_original_phase(activation_env, monkeypatch, race):
    # Catches exact base-row CAS losing nested snapshot types at the write boundary.
    database = activation_env[0]
    controller, scope = bound(activation_env)
    write = controller._intents.update_one
    change = ({"owner": "worker-B"} if race == "owner" else
              {"job_snapshot.attempts.verify_otp": 1.0})

    def raced(query, update, **kwargs):
        database.intents.update_one({"_id": scope.intent_id}, {"$set": change})
        return write(query, update, **kwargs)

    monkeypatch.setattr(controller._intents, "update_one", raced)
    with pytest.raises(api().TvActivationOpenError):
        controller.record_open()
    assert "open_receipt" not in database.intents.find_one({"_id": scope.intent_id})
    assert "tv_activation_step_at" not in database.jobs.find_one()


@pytest.mark.parametrize("collection", ["intents", "jobs"])
@pytest.mark.parametrize("applied", [False, True])
@pytest.mark.parametrize("ack", [False, None])
def test_unacknowledged_results_hold_without_retry_even_if_write_was_applied(
    activation_env, monkeypatch, collection, applied, ack,
):
    # Catches treating a returned write-result object as majority+j acknowledgement.
    database, device, journal, _ = activation_env
    controller, scope = bound(activation_env)
    target = controller._intents if collection == "intents" else controller._jobs
    write, calls = target.update_one, []
    before_io = list(device.keys), list(device.reads)

    def unacknowledged(query, update, **kwargs):
        calls.append(True)
        if applied:
            write(query, update, **kwargs)
        return SimpleNamespace(acknowledged=ack, matched_count=1)

    with monkeypatch.context() as patcher:
        patcher.setattr(target, "update_one", unacknowledged)
        with pytest.raises(api().TvActivationOpenError, match="^tv_activation_open_write_uncertain$"):
            controller.record_open()
        with pytest.raises(api().TvActivationOpenError):
            controller.record_open()
        with pytest.raises(api().TvActivationOpenError):
            controller.require_owned()
        assert calls == [True]
    recovered = api().TvActivationOpenCommitter(journal, guard=lambda: True)
    if collection == "intents" and not applied:
        with pytest.raises(api().TvActivationOpenError):
            recovered.recover(scope)
        assert "tv_activation_step_at" not in database.jobs.find_one()
    else:
        recovered.recover(scope)
        assert database.jobs.find_one()["tv_activation_intent_id"] == scope.intent_id
    assert (device.keys, device.reads) == before_io


@pytest.mark.parametrize("collection", ["jobs", "leases"])
def test_deadline_expiring_during_post_open_lease_io_never_returns_cleanup_permission(
    activation_env, monkeypatch, collection,
):
    # Catches using a pre-IO clock to authorize ownership at the final return boundary.
    database, device, journal, _ = activation_env
    controller, _ = bound(activation_env)
    controller.record_open()
    database[collection].update_one({}, {"$set": {"lease_until": journal._now() + timedelta(seconds=1)}})
    read = controller._leases.find_one

    def delayed(*args, **kwargs):
        lease = read(*args, **kwargs)
        device.now += 2
        return lease

    monkeypatch.setattr(controller._leases, "find_one", delayed)
    with pytest.raises(api().TvActivationOpenError):
        controller.require_owned()
