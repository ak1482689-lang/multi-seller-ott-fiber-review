"""Pinned consumer inputs over synthetic existing devices, never live IO."""
from datetime import timedelta
from importlib import import_module
import json

import pytest

from tests.test_jio_tv_input import POINTS
from tests.test_jio_tv_input_journal import db, scope, NOW, MOBILE, OTP
from tests.test_jio_tv_number_entry import TARGET
from tests.test_jio_tv_otp_entry import CODE
from tests.test_jio_tv_otp_keypad import LayeredReturnDevice
from workers.jio_tv_input import TvKeyTransport


OMITTED = object()
KINDS = ("keypad", "entry", "verify", "apps")


def accepted(database, *, action="resend_otp"):
    """Model the later Resend handoff explicitly; no Resend control is supplied."""
    device = LayeredReturnDevice(start="keypad:0", phone_on_open=False, tv_on_open=False)
    device.database = database
    database.jobs.update_one({}, {"$set": {"tv_qualification_id": "qualification-A"}})
    initial = scope(database)
    device.prepared(database)
    gate = device.gate(database)
    reference = gate.request_reference(initial)
    if action == "resend_otp":
        device.now += .25
        database.jobs.update_one({}, {"$set": {"state": "ready_request_otp",
            "otp_generation": 3, "otp_expiry_requeues": 1, "otp_request_confirmed": False}})
        resend_scope = scope(database)
        gate.perform(resend_scope, "resend_otp", lambda: True, parent_request=reference)
        gate.confirm_otp_request(resend_scope, action="resend_otp",
            observed_at=NOW + timedelta(seconds=.25), before_confirm=lambda: True)
        reference = gate.request_reference(resend_scope, action="resend_otp")
        database.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
            "otp_generation": 4, "otp_ciphertext": OTP, "otp_request_confirmed": True}})
    evidence = gate.request_evidence_for(scope(database), reference=reference)
    database.jobs.update_one({}, {"$set": {
        "tv_otp_request_intent_id": reference.intent_id,
        "tv_otp_request_qualification_id": "qualification-A",
        "tv_otp_requested_at": evidence.observed_at,
        "tv_otp_request_recorded_at": evidence.recorded_at,
        "tv_otp_request_ref": reference.to_metadata(),
    }})
    return device, reference


def consumer(kind, device, database, reference=OMITTED):
    gate, current = device.gate(database), scope(database)
    options = dict(scope=current, observe=device.observe, guard=lambda: device.guard_external(),
        source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
        context="attempt", clock=lambda: device.now)
    if reference is not OMITTED:
        options["request_ref"] = reference
    if kind == "keypad":
        module = import_module("workers.jio_tv_otp_keypad")
        return module.TvOtpKeypadNavigator(gate,
            ports=module.TvOtpKeypadPorts(device.keypad_remote, device.phone_back), **options)
    if kind == "entry":
        module = import_module("workers.jio_tv_otp_entry")
        transport = TvKeyTransport(device.phone_device,
            guard=lambda: gate.require_owned(current, confirmed_otp=True),
            clock=lambda: device.now, sleep=lambda seconds: setattr(device, "now", device.now + seconds))
        return module.TvOtpEntry(journal=gate, decrypt_otp=lambda cipher: CODE,
            transport=transport, points=POINTS, **options)
    if kind == "verify":
        module = import_module("workers.jio_tv_verify")
        return module.TvOtpVerifier(journal=gate, decrypt_otp=lambda cipher: CODE,
            decrypt_mobile=lambda cipher: TARGET, remote=device.remote,
            utc_clock=lambda: NOW + timedelta(seconds=device.now - 100), **options)
    module = import_module("workers.jio_tv_apps_return")
    return module.TvAppsReturn(journal=gate, decrypt_mobile=lambda cipher: TARGET,
        remote=device.remote, **options)


def prepare_stage(kind, device, database, reference):
    if kind == "keypad":
        device.layers("submit", True, True)
        device.navigation_done = False
    elif kind in {"verify", "apps"}:
        gate, current = device.gate(database), scope(database)
        for action in ("clear_otp", "enter_otp"):
            gate.perform(current, action, lambda: True)
        device.entry, device.cursor = CODE, 10
        if kind == "apps":
            gate.perform(current, "submit_otp", lambda: True, parent_request=reference)
            gate.confirm_otp_submit(current, outcome="number_verified",
                observed_at=NOW + timedelta(seconds=device.now - 100), before_confirm=lambda: True)
            device.page = "profile"


def run(kind, controller, device):
    method = {"keypad": "open", "entry": "replace", "verify": "verify", "apps": "restore"}[kind]
    return getattr(controller, method)(after=device.now)


def assert_no_inputs(device):
    assert device.navigation_calls == []
    assert device.phone_device.executions == 0
    assert device.keys == []


@pytest.mark.parametrize("action", ["generate_otp", "resend_otp"])
def test_one_original_pin_drives_keypad_entry_submit_and_apps_without_parenting_generic_actions(db, action):
    device, reference = accepted(db, action=action)
    prepare_stage("keypad", device, db, reference)
    before = db.jobs.find_one()
    opened = consumer("keypad", device, db, reference).open(after=device.now)
    entered = consumer("entry", device, db, reference).replace(after=opened.observed_at)
    reserved = []
    def require_saved_parent():
        if not device.keys:
            row = db.intents.find_one({"action": "submit_otp", "state": "intent"})
            reserved.append(row["parent_request"])
    device.prepare_key = require_saved_parent

    assert consumer("verify", device, db, reference).verify(after=entered.observed_at).state == "number_verified"
    assert consumer("apps", device, db, reference).restore(after=device.now).native.aha_ready is True

    assert reserved == [reference.to_metadata()]
    assert device.navigation_calls == ["TV:UP", "PHONE:BACK", "TV:BACK", "TV:BACK"]
    assert device.keys == ["DOWN", "OK", "OK", "BACK", "BACK"]
    assert device.phone_device.executions == 2
    assert db.jobs.find_one() == before
    for row in db.intents.find({"action": {"$in": ["open_otp_keypad", "clear_otp", "enter_otp", "return_apps"]}}):
        assert "parent_request" not in row
    private = json.dumps(list(db.intents.find()), default=str)
    assert all(value not in private for value in (CODE, TARGET, MOBILE, OTP))


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("invalid", ["synthetic-private-invalid-pin", "metadata", "corrupt-ref"])
def test_constructor_rejects_non_reference_or_invalid_reference_without_private_error(db, kind, invalid):
    device, reference = accepted(db)
    if invalid == "metadata":
        invalid = reference.to_metadata()
    elif invalid == "corrupt-ref":
        object.__setattr__(reference, "schema", True)
        invalid = reference

    with pytest.raises(RuntimeError, match="^tv_.*_config_invalid$") as caught:
        consumer(kind, device, db, invalid)

    assert "synthetic-private-invalid-pin" not in str(caught.value)
    assert_no_inputs(device)


@pytest.mark.parametrize("kind", KINDS)
def test_each_explicit_pin_is_rechecked_after_external_guard_before_any_input(db, kind):
    device, reference = accepted(db)
    prepare_stage(kind, device, db, reference)
    controller = consumer(kind, device, db, reference)
    def revoke():
        db.jobs.update_one({}, {"$set": {"tv_otp_requested_at": NOW + timedelta(days=1)}})
    device.guard_external = revoke

    with pytest.raises(RuntimeError):
        run(kind, controller, device)

    assert_no_inputs(device)


@pytest.mark.parametrize("kind", KINDS)
def test_each_explicit_pin_is_rechecked_after_port_preparation_before_dispatch(db, kind):
    device, reference = accepted(db)
    prepare_stage(kind, device, db, reference)
    controller = consumer(kind, device, db, reference)
    def revoke():
        db.jobs.update_one({}, {"$set": {"tv_otp_request_intent_id": "changed-during-preparation"}})
    if kind == "entry":
        device.phone_device.after_push = revoke
    else:
        device.prepare_key = revoke

    with pytest.raises(RuntimeError):
        run(kind, controller, device)

    assert_no_inputs(device)


def test_changed_pointer_after_first_submit_key_stops_before_submit_ok(db):
    device, reference = accepted(db)
    prepare_stage("verify", device, db, reference)
    device.after_key = lambda: db.jobs.update_one({}, {"$set": {"tv_otp_request_ref": None}})

    with pytest.raises(RuntimeError):
        consumer("verify", device, db, reference).verify(after=device.now)

    assert device.keys == ["DOWN"]
    row = db.intents.find_one({"action": "submit_otp"})
    assert row["state"] == "intent" and row["parent_request"] == reference.to_metadata()
    assert "provider_outcome" not in row


def test_corrected_otp_keeps_original_pin_but_reserves_a_new_submit_revision(db):
    device, reference = accepted(db)
    consumer("entry", device, db, reference).replace(after=device.now)
    device.result = "otp_rejected"
    assert consumer("verify", device, db, reference).verify(after=device.now).state == "otp_rejected"
    original_id = db.intents.find_one({"action": "submit_otp"})["_id"]
    db.jobs.update_one({}, {"$set": {"otp_ciphertext": "synthetic-new-encrypted-code"}})
    device.page, device.focus, device.cursor = "otp", "keypad", 0
    consumer("entry", device, db, reference).replace(after=device.now)
    device.result, device.stale_reads = "success", 1

    assert consumer("verify", device, db, reference).verify(after=device.now).state == "number_verified"

    rows = list(db.intents.find({"action": "submit_otp"}))
    assert len(rows) == 2 and len({row["_id"] for row in rows}) == 2
    assert original_id in {row["_id"] for row in rows}
    assert all(row["parent_request"] == reference.to_metadata() for row in rows)
    assert db.jobs.find_one()["otp_generation"] == 4
    assert db.jobs.find_one()["tv_otp_request_ref"] == reference.to_metadata()


def test_lost_submit_ack_keeps_pin_and_new_instance_cannot_replay(db):
    device, reference = accepted(db)
    prepare_stage("verify", device, db, reference)
    device.fail_at = 1
    with pytest.raises(RuntimeError) as caught:
        consumer("verify", device, db, reference).verify(after=device.now)
    assert CODE not in str(caught.value) and TARGET not in str(caught.value)
    device.fail_at, device.focus = None, "keypad"

    with pytest.raises(RuntimeError):
        consumer("verify", device, db, reference).verify(after=device.now)

    assert device.keys == ["DOWN"]
    row = db.intents.find_one({"action": "submit_otp"})
    assert row["state"] == "intent" and row["parent_request"] == reference.to_metadata()


def test_omitted_standalone_pin_retains_legacy_submit_without_parent(db):
    device, reference = accepted(db, action="generate_otp")
    prepare_stage("verify", device, db, reference)
    db.jobs.update_one({}, {"$unset": {"tv_otp_request_ref": "", "tv_otp_request_intent_id": "",
        "tv_otp_requested_at": "", "tv_otp_request_recorded_at": "", "tv_otp_request_qualification_id": ""}})

    assert consumer("verify", device, db).verify(after=device.now).state == "number_verified"

    assert "parent_request" not in db.intents.find_one({"action": "submit_otp"})
