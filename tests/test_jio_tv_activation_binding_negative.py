"""Original accepted journal mutations; synthetic flows, no native authority."""
import json
from copy import deepcopy
from datetime import timedelta
from importlib import import_module

import pytest

from tests.test_jio_tv_activation_binding import (
    binding_template as binding_template,  # noqa: PLC0414
)
from tests.test_jio_tv_activation_binding import bound_env as bound_env  # noqa: PLC0414
from tests.test_jio_tv_input_journal import MOBILE, NOW, OTP, db  # noqa: F401
from tests.test_jio_tv_request_flow import env as request_env  # noqa: F401
from tests.test_jio_tv_verify_flow import env as verify_env  # noqa: F401

PRIVATE = "private-untrusted-activation-detail"


def api():
    return import_module("workers.jio_tv_activation_binding")


def snapshot(database):
    return [list(database[name].find()) for name in ("jobs", "leases", "intents")]


def forbid_effects(monkeypatch, database, journal):
    def forbidden(*args, **kwargs):
        pytest.fail("historical activation inspection attempted an effect or live ownership read")

    # Patch the real in-memory collection boundary, not a simulated reader.
    for name in ("insert_one", "insert_many", "update_one", "update_many", "replace_one",
                 "delete_one", "delete_many", "find_one_and_update", "find_one_and_replace",
                 "find_one_and_delete", "bulk_write"):
        monkeypatch.setattr(type(database.jobs), name, forbidden)
    monkeypatch.setattr(journal._leases, "find_one", forbidden)
    monkeypatch.setattr(journal, "require_owned", forbidden)
    monkeypatch.setattr(journal, "perform", forbidden)


def assert_held(bound_env, monkeypatch):
    database, device, journal, _ = bound_env
    before = snapshot(database)
    effects = (list(device.keys), len(device.reads), device.phone_device.executions)
    forbid_effects(monkeypatch, database, journal)
    with pytest.raises(api().TvActivationBindingError,
                       match="^tv_apps_activation_unconfirmed$") as raised:
        api().read_apps_activation(journal, database.jobs.find_one())
    assert type(raised.value) is api().TvActivationBindingError
    assert str(raised.value) == "tv_apps_activation_unconfirmed"
    assert PRIVATE not in repr(raised.value)
    assert snapshot(database) == before
    assert effects == (device.keys, len(device.reads), device.phone_device.executions)


@pytest.mark.parametrize("action", ["generate_otp", "submit_otp", "return_apps"])
@pytest.mark.parametrize("patch", [
    {"schema": True}, {"schema": 2}, {"scope_schema": True}, {"scope_schema": 1},
    {"action": "foreign_action"}, {"state": "intent"}, {"state": "unknown"},
    {"job_id": "different-job"}, {"job_id": ["job-synthetic"]},
    {"cycle_number": False}, {"cycle_number": 0.0}, {"cycle_number": 1},
    {"otp_generation": False}, {"otp_generation": 99},
    {"otp_expiry_requeues": False}, {"otp_expiry_requeues": 1},
    {"device_id": "different-device"}, {"device_id": ["device-A"]},
    {"qualification_id": "different-qualification"}, {"qualification_id": ["qualification-A"]},
])
def test_corrupt_original_journal_coordinates_never_confirm(bound_env, monkeypatch, action, patch):
    # Catches a reader that trusts referenced IDs without validating original rows.
    database = bound_env[0]
    original = database.intents.find_one({"action": action})
    assert original is not None
    database.intents.update_one({"_id": original["_id"]}, {"$set": patch})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("action", ["generate_otp", "submit_otp", "return_apps"])
@pytest.mark.parametrize("mode", ["missing", "different_id", "missing_qualification"])
def test_only_the_exact_original_complete_row_is_accepted(bound_env, monkeypatch, action, mode):
    database = bound_env[0]
    original = database.intents.find_one({"action": action})
    assert original is not None
    if mode == "missing_qualification":
        database.intents.update_one({"_id": original["_id"]}, {"$unset": {"qualification_id": ""}})
    else:
        database.intents.delete_one({"_id": original["_id"]})
        if mode == "different_id":
            database.intents.insert_one({**original, "_id": "f" * 64})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("action,outcome", [
    ("generate_otp", "otp_rejected"), ("generate_otp", True),
    ("submit_otp", "otp_rejected"), ("submit_otp", "otp_expired"),
    ("submit_otp", "otp_sent"), ("submit_otp", ["number_verified"]),
])
def test_transport_ack_without_exact_provider_acceptance_is_not_lineage(
        bound_env, monkeypatch, action, outcome):
    database = bound_env[0]
    database.intents.update_one({"action": action}, {"$set": {"provider_outcome": outcome}})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("action", ["generate_otp", "submit_otp"])
@pytest.mark.parametrize("field", ["provider_outcome", "provider_observed_at", "provider_recorded_at"])
def test_missing_original_provider_receipt_is_held(bound_env, monkeypatch, action, field):
    database = bound_env[0]
    database.intents.update_one({"action": action}, {"$unset": {field: ""}})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("mutation", [
    "missing", "foreign_id", "wrong_action", "wrong_generation", "wrong_counter",
    "bool_schema", "array", "unknown_field",
])
def test_submit_requires_its_exact_original_request_parent(bound_env, monkeypatch, mutation):
    database = bound_env[0]
    submit = database.intents.find_one({"action": "submit_otp"})
    parent = deepcopy(submit["parent_request"])
    if mutation == "missing":
        database.intents.update_one({"_id": submit["_id"]}, {"$unset": {"parent_request": ""}})
    else:
        if mutation == "array":
            parent = [parent]
        else:
            field, value = {
                "foreign_id": ("intent_id", "f" * 64),
                "wrong_action": ("action", "resend_otp"),
                "wrong_generation": ("otp_generation", 99),
                "wrong_counter": ("otp_expiry_requeues", 1),
                "bool_schema": ("schema", True),
                "unknown_field": ("future_private", PRIVATE),
            }[mutation]
            parent[field] = value
        database.intents.update_one({"_id": submit["_id"]}, {"$set": {"parent_request": parent}})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("action", ["generate_otp", "submit_otp"])
@pytest.mark.parametrize("mutation", ["backwards", "over_two_seconds", "future", "invalid_type"])
def test_original_provider_times_cannot_be_repaired_by_read_time(
        bound_env, monkeypatch, action, mutation):
    database, _, journal, _ = bound_env
    row = database.intents.find_one({"action": action})
    observed = row["provider_observed_at"]
    patch = {
        "backwards": {"provider_recorded_at": observed - timedelta(milliseconds=1)},
        "over_two_seconds": {"provider_recorded_at": observed + timedelta(seconds=2, milliseconds=1)},
        "future": {"provider_observed_at": journal._now() + timedelta(days=1),
                   "provider_recorded_at": journal._now() + timedelta(days=1)},
        "invalid_type": {"provider_observed_at": PRIVATE},
    }[mutation]
    database.intents.update_one({"_id": row["_id"]}, {"$set": patch})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("mutation", ["before_verified", "after_apps", "future", "invalid_type", "missing"])
def test_original_return_ack_must_fit_verified_to_apps_order(bound_env, monkeypatch, mutation):
    database, _, journal, job = bound_env
    if mutation == "missing":
        database.intents.update_one({"action": "return_apps"}, {"$unset": {"transport_acked_at": ""}})
    else:
        moment = {
            "before_verified": job["tv_verified_recorded_at"] - timedelta(milliseconds=1),
            "after_apps": job["tv_apps_checkpoint"]["recorded_at"] + timedelta(milliseconds=1),
            "future": journal._now() + timedelta(days=1),
            "invalid_type": PRIVATE,
        }[mutation]
        database.intents.update_one({"action": "return_apps"}, {"$set": {"transport_acked_at": moment}})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("patch", [
    {"tv_verified_intent_id": "f" * 64}, {"tv_verified_intent_id": ["f" * 64]},
    {"myjio_verified_at": PRIVATE}, {"myjio_verified_at": NOW - timedelta(days=1)},
    {"tv_verified_recorded_at": PRIVATE}, {"tv_verified_recorded_at": NOW - timedelta(days=1)},
    {"tv_otp_request_intent_id": "f" * 64}, {"tv_otp_request_qualification_id": "foreign"},
    {"tv_otp_requested_at": PRIVATE}, {"tv_otp_request_recorded_at": PRIVATE},
    {"tv_otp_request_ref": None}, {"otp_request_confirmed": 1},
])
def test_corrupt_root_receipt_markers_cannot_replace_original_lineage(bound_env, monkeypatch, patch):
    bound_env[0].jobs.update_one({}, {"$set": patch})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("field", [
    "tv_verified_intent_id", "myjio_verified_at", "tv_verified_recorded_at",
    "tv_otp_request_intent_id", "tv_otp_request_qualification_id", "tv_otp_requested_at",
    "tv_otp_request_recorded_at",
])
def test_missing_root_receipt_markers_are_not_backfilled(bound_env, monkeypatch, field):
    bound_env[0].jobs.update_one({}, {"$unset": {field: ""}})
    assert_held(bound_env, monkeypatch)


@pytest.mark.parametrize("path,value", [
    ("tv_apps_checkpoint", None), ("tv_apps_checkpoint", []),
    ("tv_apps_checkpoint.schema", True), ("tv_apps_checkpoint.schema", 1),
    ("tv_apps_checkpoint.state", "profile"),
    ("tv_apps_checkpoint.qualification_id", "foreign"),
    ("tv_apps_checkpoint.source_session", []), ("tv_apps_checkpoint.source_uuid", True),
    ("tv_apps_checkpoint.phone_session", ""), ("tv_apps_checkpoint.context", None),
    ("tv_apps_checkpoint.verified_intent_id", "f" * 64),
    ("tv_apps_checkpoint.return_intent_id", "f" * 64),
    ("tv_apps_checkpoint.return_acknowledged_at", PRIVATE),
    ("tv_apps_checkpoint.recorded_at", NOW - timedelta(days=1)),
    ("tv_apps_checkpoint.activation_binding", []),
    ("tv_apps_checkpoint.activation_binding.schema", True),
    ("tv_apps_checkpoint.activation_binding.job_id", "foreign"),
    ("tv_apps_checkpoint.activation_binding.cycle_number", False),
    ("tv_apps_checkpoint.activation_binding.job_kind", []),
    ("tv_apps_checkpoint.activation_binding.number_backend", "adb"),
    ("tv_apps_checkpoint.activation_binding.device_id", "foreign"),
    ("tv_apps_checkpoint.activation_binding.qualification_id", "foreign"),
    ("tv_apps_checkpoint.activation_binding.mobile_revision", "f" * 64),
    ("tv_apps_checkpoint.activation_binding.verify_revision", "f" * 64),
    ("tv_apps_checkpoint.activation_binding.otp_generation", False),
    ("tv_apps_checkpoint.activation_binding.otp_expiry_requeues", False),
    ("tv_apps_checkpoint.activation_binding.target_app", "jiohotstar"),
    ("tv_apps_checkpoint.activation_binding.clear_app_data", 1),
    ("tv_apps_checkpoint.activation_binding.open_app", 1),
    ("tv_apps_checkpoint.activation_binding.request_ref", None),
    ("tv_apps_checkpoint.future_private", PRIVATE),
    ("tv_apps_checkpoint.activation_binding.future_private", PRIVATE),
])
def test_malformed_or_unbound_fact_never_supplies_activation_evidence(
        bound_env, monkeypatch, path, value):
    bound_env[0].jobs.update_one({}, {"$set": {path: value}})
    assert_held(bound_env, monkeypatch)


def test_unknown_job_payload_cannot_be_copied_into_public_or_retained_evidence(bound_env, monkeypatch):
    database, device, journal, _ = bound_env
    database.jobs.update_one({}, {"$set": {"future_payload": {
        "private": PRIVATE, "mobile": "9000100022", "otp": "654321"}}})
    before = snapshot(database)
    effects = (list(device.keys), len(device.reads), device.phone_device.executions)
    forbid_effects(monkeypatch, database, journal)
    evidence = api().read_apps_activation(journal, database.jobs.find_one())
    assert evidence.state == "confirmed"
    public = repr(evidence)
    retained = json.dumps(evidence._metadata, default=str)
    for value in (PRIVATE, "9000100022", "654321", MOBILE, OTP):
        assert value not in public and value not in retained
    assert snapshot(database) == before
    assert effects == (device.keys, len(device.reads), device.phone_device.executions)
