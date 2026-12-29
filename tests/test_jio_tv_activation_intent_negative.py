"""Fail-closed activation reservations, using cloned real Apps lineage offline."""

import asyncio
from copy import deepcopy
from datetime import timedelta

import pytest
from bson import Int64

from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest transitive fixture
)
from tests.test_jio_tv_activation_intent import (
    api,
    gate,
    scope,
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest transitive fixture
)
from tests.test_jio_tv_input_journal import NOW


@pytest.mark.parametrize("attempts", [
    None, [], {"stb": True}, {"stb": 1.0}, {"stb": -1}, {"unknown": 0},
])
def test_malformed_attempts_cannot_create_activation_scope(activation_env, attempts):
    # Catches admitting malformed/unknown counters into once-only scope/CAS.
    database, _, journal, job = activation_env
    candidate = {**deepcopy(job), "attempts": attempts}
    before = [list(database[name].find()) for name in ("jobs", "leases", "intents")]
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_invalid$"):
        api().TvActivationScope.from_job(journal, candidate)
    assert [list(database[name].find()) for name in ("jobs", "leases", "intents")] == before


@pytest.mark.parametrize("field,value", [
    ("clear_app_data", 1), ("open_app", "yes"), ("target_app", "unknown"),
    ("otp_request_confirmed", 1), ("tv_otp_request_intent_id", "f" * 64),
    ("tv_verified_intent_id", "e" * 64), ("tv_otp_request_qualification_id", "other"),
    ("device_fencing_token", True), ("device_fencing_token", 7.0),
    ("lease_owner", ["worker-A"]),
])
def test_malformed_policy_root_or_job_owner_cannot_be_adopted(activation_env, field, value):
    # Catches bypassing sealed lineage or coercing booleans/numbers/array aliases.
    database, _, journal, job = activation_env
    candidate = {**deepcopy(job), field: value}
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_invalid$"):
        api().TvActivationScope.from_job(journal, candidate)
    assert database.jobs.find_one() == job
    assert database.intents.count_documents({"action": "activate_app"}) == 0


@pytest.mark.parametrize("schema", [1, True, 2.0])
def test_legacy_or_mistyped_apps_schema_cannot_be_upgraded_at_activation(activation_env, schema):
    # Catches treating later mutable ready_stb metadata as an original schema2 seal.
    database, _, journal, job = activation_env
    candidate = deepcopy(job)
    candidate["tv_apps_checkpoint"]["schema"] = schema
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_invalid$"):
        api().TvActivationScope.from_job(journal, candidate)
    assert database.jobs.find_one() == job


@pytest.mark.parametrize("field,value", [
    ("otp_ciphertext", "synthetic-leftover-payload"),
    ("otp_submit_started_at", NOW),
    ("otp_verify_submit_started_at", NOW),
    ("otp_verify_input_completed_at", NOW),
    ("otp_idle_cleanup_pending", True),
    ("otp_idle_cleanup_done_at", NOW),
    ("recovery_state", "manual_attention"),
    ("same_mobile_reused_at", NOW),
    ("tv_activation_step_at", NOW),
    ("activation_delivery_done_at", NOW),
    ("customer_cancelled_at", NOW),
    ("customer_cancelled_at", None),
    ("customer_cancel_refund_pending", True),
    ("customer_cancel_refund_pending", 1),
])
def test_cleanup_recovery_delivery_or_input_leftovers_hold_initial_scope(activation_env, field, value):
    # Catches starting a new phase over unresolved input, cleanup or delivery.
    database, _, journal, job = activation_env
    candidate = {**deepcopy(job), field: value}
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_invalid$"):
        api().TvActivationScope.from_job(journal, candidate)
    assert database.jobs.find_one() == job
    assert database.intents.count_documents({"action": "activate_app"}) == 0


@pytest.mark.parametrize("collection,field,value", [
    ("jobs", "lease_owner", ["worker-A"]),
    ("jobs", "device_fencing_token", 7.0),
    ("jobs", "device_fencing_token", Int64(7)),
    ("jobs", "lease_until", NOW),
    ("jobs", "lease_until", "not-a-deadline"),
    ("leases", "owner", "worker-B"),
    ("leases", "owner", ["worker-A"]),
    ("leases", "fencing_token", 7.0),
    ("leases", "fencing_token", Int64(7)),
    ("leases", "lease_until", NOW),
    ("leases", "lease_until", "not-a-deadline"),
])
def test_live_job_and_device_lease_use_exact_typed_ownership(activation_env, collection, field, value):
    # Catches relying on Mongo numeric equality or array membership for ownership.
    database, device, _, _ = activation_env
    current = scope(activation_env)
    database[collection].update_one({}, {"$set": {field: value}})
    before = [list(database[name].find()) for name in ("jobs", "leases", "intents")]
    keys, reads = list(device.keys), list(device.reads)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_lost$"):
        gate(activation_env).require_owned(current)
    assert [list(database[name].find()) for name in ("jobs", "leases", "intents")] == before
    assert (device.keys, device.reads) == (keys, reads)


@pytest.mark.parametrize("collection,field", [("jobs", "device_fencing_token"), ("leases", "fencing_token")])
def test_boolean_fence_never_matches_literal_integer_one(activation_env, collection, field):
    # Catches bool True == int 1 bypass at either independent ownership fence.
    database, _, journal, _ = activation_env
    database.jobs.update_one({}, {"$set": {"device_fencing_token": 1}})
    database.leases.update_one({}, {"$set": {"fencing_token": 1}})
    current = api().TvActivationScope.from_job(journal, database.jobs.find_one())
    database[collection].update_one({}, {"$set": {field: True}})
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_lost$"):
        gate(activation_env).require_owned(current)
    assert database.intents.count_documents({"action": "activate_app"}) == 0


@pytest.mark.parametrize("collection", ["jobs", "leases"])
def test_missing_current_job_or_device_lease_cannot_reserve(activation_env, collection):
    # Catches granting a phase from history after one live ownership record is lost.
    database = activation_env[0]
    current = scope(activation_env)
    database[collection].delete_many({})
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_lost$"):
        gate(activation_env).reserve(current)
    assert database.intents.count_documents({"action": "activate_app"}) == 0


@pytest.mark.parametrize("expired_collection", ["jobs", "leases"])
def test_deadline_that_expires_during_lease_read_is_not_active_at_return(activation_env, monkeypatch, expired_collection):
    # Catches evaluating deadlines only against a pre-IO timestamp.
    database, device, journal, _ = activation_env
    current = scope(activation_env)
    database[expired_collection].update_one({}, {"$set": {"lease_until": journal._now() + timedelta(seconds=1)}})
    other = "leases" if expired_collection == "jobs" else "jobs"
    database[other].update_one({}, {"$set": {"lease_until": journal._now() + timedelta(minutes=5)}})
    controller = gate(activation_env)
    read = journal._leases.find_one
    delayed = []

    def slow_lease(*args, **kwargs):
        row = read(*args, **kwargs)
        if not delayed:
            delayed.append(True)
            device.now += 2
        return row

    monkeypatch.setattr(journal._leases, "find_one", slow_lease)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_scope_lost$"):
        controller.require_owned(current)
    assert delayed == [True]
    assert database.intents.count_documents({"action": "activate_app"}) == 0


def test_job_change_during_original_history_read_cannot_authorize_old_snapshot(activation_env, monkeypatch):
    # Catches stale eligibility surviving the potentially slow lineage reader.
    database, _, journal, _ = activation_env
    read = journal._intents.find_one
    changed = []

    def mutate_during_history(*args, **kwargs):
        row = read(*args, **kwargs)
        if not changed:
            changed.append(True)
            database.jobs.update_one({}, {"$set": {"customer_cancelled_at": NOW}})
        return row

    monkeypatch.setattr(journal._intents, "find_one", mutate_during_history)
    with pytest.raises(api().TvActivationIntentError):
        gate(activation_env).reserve(scope(activation_env))
    assert changed == [True]
    job = database.jobs.find_one()
    assert job["customer_cancelled_at"] == NOW
    assert "tv_activation_step_at" not in job
    assert database.intents.count_documents({"action": "activate_app"}) == 0


@pytest.mark.parametrize("unsafe", ["missing", "nonunique", "other_key", "other_partial", "sparse", "collation", "ttl"])
def test_unsafe_intent_index_configuration_holds_before_insert(activation_env, monkeypatch, unsafe):
    # Catches reserving on an index that cannot preserve uncertain device history.
    database, _, journal, _ = activation_env
    current = scope(activation_env)
    inventory = deepcopy(journal._intents.index_information())
    index = inventory["tv_one_uncertain_input_per_device"]
    if unsafe == "missing":
        inventory.pop("tv_one_uncertain_input_per_device")
    elif unsafe == "nonunique":
        index["unique"] = False
    elif unsafe == "other_key":
        index["key"] = [("job_id", 1)]
    elif unsafe == "other_partial":
        index["partialFilterExpression"] = {"state": "transport_acked"}
    elif unsafe == "sparse":
        index["sparse"] = True
    elif unsafe == "collation":
        index["collation"] = {"locale": "en"}
    else:
        inventory["unrelated_ttl"] = {"key": [("created_at", 1)], "expireAfterSeconds": 60}
    monkeypatch.setattr(journal._intents, "index_information", lambda: inventory)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_config_invalid$"):
        gate(activation_env).reserve(current)
    assert database.intents.count_documents({"action": "activate_app"}) == 0


def test_index_is_revalidated_at_reservation_not_only_constructor(activation_env, monkeypatch):
    # Catches an index changed after a valid controller was constructed.
    database, _, journal, _ = activation_env
    current, controller = scope(activation_env), gate(activation_env)
    inventory = deepcopy(journal._intents.index_information())
    inventory["tv_one_uncertain_input_per_device"]["unique"] = False
    monkeypatch.setattr(journal._intents, "index_information", lambda: inventory)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_config_invalid$"):
        controller.reserve(current)
    assert database.intents.count_documents({"action": "activate_app"}) == 0


def test_existing_uncertain_device_lane_blocks_another_job_phase(activation_env):
    # Catches a new activation bypassing the journal's cross-action device lane.
    database, _, _, job = activation_env
    database.intents.insert_one({"_id": "foreign-uncertain", "state": "intent", "device_id": job["assigned_device_id"]})
    current = scope(activation_env)
    before = list(database.intents.find())
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_already_reserved$"):
        gate(activation_env).reserve(current)
    assert list(database.intents.find()) == before
    assert database.jobs.find_one() == job


@pytest.mark.parametrize("decision", [False, 1, "allowed"])
def test_guard_denial_or_truthy_nonboolean_cannot_reserve(activation_env, decision):
    # Catches accepting arbitrary truthiness from the exclusive caller's guard.
    database, device, _, job = activation_env
    current = scope(activation_env)
    before = list(database.intents.find()), list(device.keys), list(device.reads)
    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_unowned$"):
        gate(activation_env, guard=lambda: decision).reserve(current)
    assert (list(database.intents.find()), device.keys, device.reads) == before
    assert database.jobs.find_one() == job


def test_guard_exception_is_sanitized_without_reservation_or_job_changes(activation_env):
    # Catches leaking native/private failures or continuing after a failed guard.
    database = activation_env[0]
    current = scope(activation_env)
    before = [list(database[name].find()) for name in ("jobs", "leases", "intents")]

    def fail_guard():
        raise RuntimeError("PRIVATE-GUARD-DETAIL")

    with pytest.raises(api().TvActivationIntentError, match="^tv_activation_unowned$") as caught:
        gate(activation_env, guard=fail_guard).reserve(current)
    assert "PRIVATE" not in str(caught.value)
    assert [list(database[name].find()) for name in ("jobs", "leases", "intents")] == before


def test_guard_cancellation_propagates_without_reservation_or_job_changes(activation_env):
    # Catches swallowing cancellation and then granting permission or writing state.
    database = activation_env[0]
    current = scope(activation_env)
    before = [list(database[name].find()) for name in ("jobs", "leases", "intents")]

    def cancel_guard():
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        gate(activation_env, guard=cancel_guard).reserve(current)
    assert [list(database[name].find()) for name in ("jobs", "leases", "intents")] == before
