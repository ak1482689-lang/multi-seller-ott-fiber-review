"""Original Apps seal and historical evidence, not activation/input permission."""

import hashlib
import json
from copy import deepcopy
from dataclasses import FrozenInstanceError
from datetime import timedelta
from importlib import import_module
from types import SimpleNamespace

import mongomock
import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_input_journal import MOBILE, NOW, OTP, db
from tests.test_jio_tv_request_flow import env as request_env
from tests.test_jio_tv_verify_flow import env as verify_env
from tests.test_jio_tv_verify_flow import make


def api():
    return import_module("workers.jio_tv_activation_binding")


@pytest.fixture(scope="module")
def binding_template():
    """Run upstream physical-port simulation ONCE, clone only durable facts.

    Historical mutation tests do not need to render the same synthetic request/
    OTP screens181 times. Original controllers still produce every seeded row.
    """
    original = verify_env.__wrapped__(request_env.__wrapped__(db.__wrapped__()))
    database, device, _, scope, _ = original
    database.jobs.update_one({}, {"$set": {
        "target_app": "sonyliv", "clear_app_data": True, "open_app": True,
    }})
    assert make(original).run(scope, after=device.now).state == "applied"
    return ({name: list(database[name].find()) for name in ("jobs", "leases", "intents")},
            device.now, list(device.keys), list(device.reads), device.phone_device.executions)


@pytest.fixture
def bound_env(binding_template):
    return clone_template(binding_template)


def clone_template(template):
    records, now, keys, reads, executions = template
    database = mongomock.MongoClient(tz_aware=True).db
    journal = import_module("workers.jio_tv_input_journal").TvInputJournal(
        database.jobs, database.leases, database.intents,
        clock=lambda: NOW + timedelta(seconds=now - 100))
    # Mongo creates the real partial unique index before writes. Mongomock's
    # create-on-populated-collection path incorrectly checks excluded rows too.
    for name, rows in records.items():
        if rows:
            database[name].insert_many(deepcopy(rows))
    device = SimpleNamespace(now=now, keys=list(keys), reads=list(reads),
                             phone_device=SimpleNamespace(executions=deepcopy(executions)))
    return database, device, journal, database.jobs.find_one()


def test_original_promotion_seals_exact_policy_and_consumed_verify_revision(bound_env, verify_env):
    database, _, _, job = bound_env
    fact = job["tv_apps_checkpoint"]
    assert fact["schema"] == 2
    binding = fact["activation_binding"]
    assert binding == {
        "schema": 1, "job_id": "job-synthetic", "cycle_number": 0, "job_kind": "activation",
        "number_backend": "tv", "device_id": "device-A", "qualification_id": "qualification-A",
        "mobile_revision": hashlib.sha256(("tv-mobile-v1:" + MOBILE).encode()).hexdigest(),
        "verify_revision": verify_env[3]._revision,
        "otp_generation": 3, "otp_expiry_requeues": 0,
        "target_app": "sonyliv", "clear_app_data": True, "open_app": True,
        "request_ref": database.intents.find_one({"action": "submit_otp"})["parent_request"],
    }
    assert "otp_ciphertext" not in job
    raw = json.dumps(fact, default=str)
    assert MOBILE not in raw and OTP not in raw
    assert "ciphertext" not in raw and "otp_ciphertext" not in binding
    assert fact["verified_intent_id"] == job["tv_verified_intent_id"]
    assert database.intents.count_documents({"action": "submit_otp"}) == 1


def test_read_after_consumed_otp_and_lease_loss_never_reconstructs_verify_or_writes(bound_env, monkeypatch):
    database, device, journal, job = bound_env
    database.leases.delete_many({})
    database.jobs.update_one({}, {"$set": {"state": "cancelled"}, "$unset": {
        "lease_owner": "", "lease_until": "", "device_fencing_token": "",
    }})
    job = database.jobs.find_one()
    before = [list(database[name].find()) for name in ("jobs", "leases", "intents")]
    keys, reads = list(device.keys), len(device.reads)

    def forbidden(*args, **kwargs):
        pytest.fail("historical reader reached live ownership, scope reconstruction, or write")

    monkeypatch.setattr(import_module("workers.jio_tv_input_journal").TvActionScope, "from_job", forbidden)
    monkeypatch.setattr(journal, "require_owned", forbidden)
    monkeypatch.setattr(journal._intents, "update_one", forbidden)
    monkeypatch.setattr(journal._intents, "insert_one", forbidden)
    result = api().read_apps_activation(journal, job)
    assert (result.state, result.target_app, result.clear_data, result.open_app) == (
        "confirmed", "sonyliv", True, True)
    assert "qualification-A" not in repr(result) and MOBILE not in repr(result)
    with pytest.raises(FrozenInstanceError):
        result.target_app = "zee5"
    assert [list(database[name].find()) for name in ("jobs", "leases", "intents")] == before
    assert device.keys == keys and len(device.reads) == reads


@pytest.mark.parametrize("patch", [
    {"mobile_ciphertext": "synthetic-another-encrypted-mobile"}, {"target_app": "zee5"},
    {"clear_app_data": False}, {"open_app": False}, {"clear_app_data": 1},
    {"cycle_number": 1}, {"cycle_number": False}, {"job_kind": "another-kind"},
    {"assigned_device_id": "another-device"}, {"number_backend": "adb"},
    {"tv_qualification_id": "another-qualification"}, {"otp_generation": 4},
])
def test_current_metadata_cannot_adopt_prior_apps_binding(bound_env, patch):
    _, _, journal, job = bound_env
    changed = {**job, **patch}
    before = deepcopy(changed)
    with pytest.raises(api().TvActivationBindingError, match="^tv_apps_activation_unconfirmed$"):
        api().read_apps_activation(journal, changed)
    assert changed == before


def test_old_schema_one_is_readable_history_but_never_silently_backfilled(bound_env):
    _, _, journal, job = bound_env
    fact = job["tv_apps_checkpoint"]
    fact["schema"] = 1
    fact.pop("activation_binding", None)
    before = deepcopy(job)
    with pytest.raises(api().TvActivationBindingError):
        api().read_apps_activation(journal, job)
    assert job == before


@pytest.mark.parametrize("patch", [
    {"target_app": "sonyliv"}, {"target_app": "sonyliv", "clear_app_data": True},
    {"target_app": "unknown", "clear_app_data": True, "open_app": True},
    {"target_app": "sonyliv", "clear_app_data": 1, "open_app": True},
])
def test_partial_or_malformed_policy_cannot_seal_apps_at_promotion(verify_env, patch):
    database, device, _, scope, _ = verify_env
    database.jobs.update_one({}, {"$set": patch})
    with pytest.raises(RuntimeError):
        make(verify_env).run(scope, after=device.now)
    job = database.jobs.find_one()
    assert job["state"] == "ready_verify_otp" and job["otp_ciphertext"] == OTP
    assert "tv_apps_checkpoint" not in job


@pytest.mark.parametrize("patch", [
    {"target_app": "zee5"}, {"clear_app_data": False}, {"open_app": False}, {"open_app": 1},
])
def test_original_apps_cas_fences_policy_change_during_promotion(verify_env, monkeypatch, patch):
    database, device, _, scope, _ = verify_env
    database.jobs.update_one({}, {"$set": {
        "target_app": "sonyliv", "clear_app_data": True, "open_app": True,
    }})
    flow = make(verify_env)
    collection = flow._apps_checkpoint._jobs
    write = collection.find_one_and_update

    def race(query, update, **kwargs):
        database.jobs.update_one({}, {"$set": patch})
        return write(query, update, **kwargs)

    monkeypatch.setattr(collection, "find_one_and_update", race)
    with pytest.raises(RuntimeError):
        flow.run(scope, after=device.now)
    job = database.jobs.find_one()
    assert job["state"] == "ready_verify_otp" and "tv_apps_checkpoint" not in job


def test_new_journal_validation_io_cannot_age_scene_before_original_cas(verify_env, monkeypatch):
    database, device, journal, scope, _ = verify_env
    database.jobs.update_one({}, {"$set": {
        "target_app": "sonyliv", "clear_app_data": True, "open_app": True,
    }})
    read = journal._intents.find_one
    delayed = []

    def slow(*args, **kwargs):
        row = read(*args, **kwargs)
        if (not delayed and device.reads and device.reads[-1].native.page == "applications_list"
                and database.jobs.find_one().get("tv_verified_intent_id") is not None):
            delayed.append(True)
            device.now += 3
        return row

    monkeypatch.setattr(journal._intents, "find_one", slow)
    with pytest.raises(RuntimeError):
        make(verify_env).run(scope, after=device.now)
    assert delayed == [True] and "tv_apps_checkpoint" not in database.jobs.find_one()


def test_historical_read_does_not_duplicate_apps_write_or_navigation(bound_env):
    database, device, journal, job = bound_env
    # Already recorded facts are readable with no observation; this does not
    # grant permission to redo Apps navigation, Open, or any later activation.
    before, keys, reads = deepcopy(job), list(device.keys), len(device.reads)
    result = api().read_apps_activation(journal, job)
    assert result.state == "confirmed"
    assert database.jobs.find_one() == before and device.keys == keys and len(device.reads) == reads


def test_actual_schema_two_apps_lost_ack_recovers_after_lease_loss_without_input(verify_env, monkeypatch):
    database, device, journal, scope, _ = verify_env
    database.jobs.update_one({}, {"$set": {
        "target_app": "sonyliv", "clear_app_data": True, "open_app": True,
    }})
    flow = make(verify_env)
    write = flow._apps_checkpoint._jobs.find_one_and_update

    def lose_ack(*args, **kwargs):
        write(*args, **kwargs)
        raise AutoReconnect("private-lost-ack")

    monkeypatch.setattr(flow._apps_checkpoint._jobs, "find_one_and_update", lose_ack)
    with pytest.raises(RuntimeError):
        flow.run(scope, after=device.now)
    job, keys, reads = database.jobs.find_one(), list(device.keys), len(device.reads)
    assert job["state"] == "ready_stb" and job["tv_apps_checkpoint"]["schema"] == 2
    database.leases.delete_many({})
    database.jobs.update_one({}, {"$unset": {"lease_owner": "", "lease_until": ""}})
    assert flow._apps_checkpoint.commit(scope, after=None).state == "already_applied"
    assert api().read_apps_activation(journal, database.jobs.find_one()).state == "confirmed"
    assert device.keys == keys and len(device.reads) == reads
    assert database.jobs.find_one()["attempts"]["verify_otp"] == 1


def test_source_scope_cannot_relabel_a_valid_seal_after_original_promotion(bound_env):
    _, _, journal, job = bound_env
    # Source identity is immutable saved context, not live source proof. The
    # future runtime must compare it with its separately qualified current port.
    result = api().read_apps_activation(journal, job)
    assert result._metadata["source_session"] == "obs-session"
    changed = deepcopy(result._metadata)
    changed["source_session"] = "edited-copy"
    assert api().read_apps_activation(journal, job)._metadata["source_session"] == "obs-session"


@pytest.fixture(scope="module")
def resend_binding_template():
    """Actual Generate->Resend->Verify->Apps once, not fabricated accepted rows."""
    from dataclasses import replace

    from tests.test_jio_tv_apps_return import ReturnDevice
    from tests.test_jio_tv_input_journal import scope as current_scope
    from tests.test_jio_tv_request_flow import make as request_make
    from tests.test_jio_tv_resend import Device as ResendDevice
    from tests.test_jio_tv_resend import make as resend_make
    from workers.jio_tv_location import TvLocation

    initial = request_env.__wrapped__(db.__wrapped__())
    database, requested, journal, original_scope = initial
    assert request_make(initial).run(original_scope).state == "applied"
    parent = journal.request_reference(original_scope)
    journey = SimpleNamespace(db=database, gate=journal)
    resend = ResendDevice(journey)
    resend.now, resend.parent = requested.now + 2, parent
    resend.utc = lambda: NOW + timedelta(seconds=resend.now - 100)
    journal._clock = resend.utc
    deadline = NOW + timedelta(seconds=120)
    database.jobs.update_one({}, {"$set": {
        "state": "ready_request_otp", "otp_generation": 3, "otp_expiry_requeues": 1,
        "lease_owner": "worker-A", "lease_until": NOW + timedelta(minutes=5), "user_id": 123,
        "customer_action_deadline_at": deadline,
        "tv_resend_authorization": {"schema": 1, "parent_request": parent.to_metadata(),
            "otp_generation": 3, "otp_expiry_requeues": 1, "requested_at": resend.utc(),
            "customer_action_deadline_at": deadline}}, "$unset": {"otp_request_confirmed": ""}})
    database.leases.update_one({}, {"$set": {"lease_until": NOW + timedelta(minutes=5)}})
    assert resend_make((journey, resend, current_scope(database))).run(
        current_scope(database), after=resend.now - .01).state == "applied"
    device = ReturnDevice()
    device.database, device.now = database, resend.now + 2
    device.mutate = lambda value: replace(value, editor=replace(value.editor, tv_keyboard=False)) \
        if value.native != TvLocation() else value
    received = NOW + timedelta(seconds=device.now - 100)
    database.jobs.update_one({}, {"$set": {
        "state": "ready_verify_otp", "lease_owner": "worker-A", "lease_until": NOW + timedelta(minutes=5),
        "otp_ciphertext": OTP, "otp_received_at": received, "customer_actions_closed_at": received,
        "customer_actions_closed_reason": "otp_accepted", "attempts.verify_otp": 0,
        "target_app": "sonyliv", "clear_app_data": True, "open_app": True}})
    original = (database, device, device.gate(database), current_scope(database), original_scope)
    assert make(original).run(original[3], after=device.now).state == "applied"
    return ({name: list(database[name].find()) for name in ("jobs", "leases", "intents")},
            device.now, list(device.keys), list(device.reads), device.phone_device.executions)


def test_actual_resend_binding_resolves_original_bounded_generate_parent(resend_binding_template):
    database, _, journal, job = clone_template(resend_binding_template)
    before = list(database.intents.find())
    assert job["tv_apps_checkpoint"]["activation_binding"]["request_ref"]["action"] == "resend_otp"
    assert api().read_apps_activation(journal, job).state == "confirmed"
    assert list(database.intents.find()) == before


@pytest.mark.parametrize("mutation", ["missing_generate", "foreign_qualification", "cyclic_parent", "changed_counter"])
def test_resend_never_hides_a_corrupt_or_recursive_original_parent(resend_binding_template, mutation):
    database, _, journal, job = clone_template(resend_binding_template)
    if mutation == "missing_generate":
        database.intents.delete_one({"action": "generate_otp"})
    elif mutation == "foreign_qualification":
        database.intents.update_one({"action": "generate_otp"}, {"$set": {"qualification_id": "other"}})
    elif mutation == "cyclic_parent":
        database.intents.update_one({"action": "resend_otp"}, {"$set": {
            "parent_request": job["tv_apps_checkpoint"]["activation_binding"]["request_ref"]}})
    else:
        database.intents.update_one({"action": "resend_otp"}, {"$set": {"parent_request.otp_expiry_requeues": True}})
    before = list(database.intents.find())
    with pytest.raises(api().TvActivationBindingError):
        api().read_apps_activation(journal, job)
    assert list(database.intents.find()) == before


@pytest.mark.parametrize("action", ["generate_otp", "submit_otp", "return_apps"])
@pytest.mark.parametrize("field,value", [("reserved_at", "private-not-a-date"),
                                         ("transport_acked_at", "private-not-a-date")])
def test_raw_transport_timestamps_are_validated_not_only_provider_fields(bound_env, action, field, value):
    database, _, journal, job = bound_env
    database.intents.update_one({"action": action}, {"$set": {field: value}})
    with pytest.raises(api().TvActivationBindingError):
        api().read_apps_activation(journal, job)
