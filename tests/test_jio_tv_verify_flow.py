"""Real request/verify composition with synthetic scenes and in-memory journals."""
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
import json

from pymongo.errors import AutoReconnect
import pytest

from tests.test_jio_tv_apps_return import ReturnDevice
from tests.test_jio_tv_input import POINTS
from tests.test_jio_tv_input_journal import db, scope, NOW, MOBILE, OTP
from tests.test_jio_tv_number_entry import TARGET
from tests.test_jio_tv_otp_entry import CODE
from tests.test_jio_tv_request_flow import env as request_env, make as request_flow
from workers.jio_tv_input import TvKeyTransport
from workers.jio_tv_input_journal import TvActionScope, TvJournalError
from workers.jio_tv_location import TvLocation


@pytest.fixture
def env(request_env):
    database, request_device, _, request_scope = request_env
    assert request_flow(request_env).run(request_scope).state == "applied"
    # Synthetic existing customer intake/worker claim, not a second queue.
    database.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
        "lease_owner": "worker-A", "lease_until": NOW + timedelta(minutes=5),
        "otp_ciphertext": OTP, "otp_received_at": NOW + timedelta(seconds=request_device.now - 99),
        "customer_actions_closed_at": NOW + timedelta(seconds=request_device.now - 99),
        "customer_actions_closed_reason": "otp_accepted", "attempts.verify_otp": 0}})
    database.leases.update_one({}, {"$set": {"lease_until": NOW + timedelta(minutes=5)}})
    device = ReturnDevice()
    device.database, device.now = database, request_device.now + 2
    # Explicit SYNTHETIC native closed-keyboard evidence; never a claim that
    # the current native parser/producer qualifies the actual phone/STB.
    device.mutate = lambda value: replace(value, editor=replace(value.editor, tv_keyboard=False)) \
        if value.native != TvLocation() else value
    return database, device, device.gate(database), scope(database), request_scope


def api():
    return import_module("workers.jio_tv_verify_flow")


def make(env, **overrides):
    _, device, gate, _, _ = env
    ports = dict(observe_scene=device.observe, remote=device.remote,
        transport=TvKeyTransport(device.phone_device, guard=lambda: device.guard_external(),
            clock=lambda: device.now, sleep=lambda seconds: setattr(device, "now", device.now + seconds)),
        points=POINTS, decrypt_mobile=lambda value: TARGET if value == MOBILE else None,
        decrypt_otp=lambda value: CODE if value == OTP else None,
        guard=lambda: device.guard_external(), clock=lambda: device.now,
        utc_clock=lambda: NOW + timedelta(seconds=device.now - 100),
        source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
        context="attempt", qualification_id="qualification-A")
    ports.update(overrides)
    return api().TvVerifyFlow(gate, ports=api().TvVerifyPorts(**ports))


def run(env, **overrides):
    return make(env, **overrides).run(env[3], after=env[1].now)


def test_original_qualification_is_persisted_not_reconstructed_from_current_job(env):
    database, _, gate, _, request_scope = env
    evidence = gate.otp_request_evidence(request_scope)
    assert evidence._qualification_id == "qualification-A"
    assert database.intents.find_one({"action": "generate_otp"})["qualification_id"] == "qualification-A"
    assert database.jobs.find_one()["tv_otp_request_qualification_id"] == "qualification-A"
    changed = dict(request_scope._bindings)
    changed["tv_qualification_id"] = "qualification-B"
    assert TvActionScope.from_job(changed)._revision == request_scope._revision
    assert "qualification-A" not in repr(evidence)


def layered(env):
    """Explicit synthetic phone/TV layers, not native keyboard qualification."""
    helper = import_module("tests.test_jio_tv_otp_keypad").LayeredReturnDevice
    database, original, journal, current, request_scope = env
    device = helper(start="submit", phone_on_open=True, tv_on_open=True)
    device.database, device.now, device.mutate = database, original.now, original.mutate
    ports = import_module("workers.jio_tv_otp_keypad").TvOtpKeypadPorts(
        remote=device.keypad_remote, phone_back=device.phone_back)
    # This journal must use the replacement device's advancing clock too.
    # Retaining the old device's clock would make new provider facts future.
    return (database, device, device.gate(database), current, request_scope), ports


@pytest.mark.parametrize("outcome,state", [("success", "ready_stb"),
    ("otp_rejected", "awaiting_customer_otp")])
def test_layered_keypad_navigation_connects_to_existing_verify_and_queue(env, outcome, state):
    current_env, navigation = layered(env)
    database, device, journal, current, _ = current_env
    device.result = outcome
    result = run(current_env, keypad_navigation=navigation)
    assert result.state == ("applied" if outcome == "success" else "otp_rejected")
    assert database.jobs.find_one()["state"] == state
    assert device.navigation_calls == ["TV:UP", "PHONE:BACK", "TV:BACK", "TV:BACK"]
    assert journal.receipt(current, "open_otp_keypad").state == "transport_acked"
    assert database.intents.count_documents({"action": "submit_otp"}) == 1
    assert database.intents.count_documents({"action": "resend_otp"}) == 0
    before, calls = database.jobs.find_one(), list(device.navigation_calls)
    assert run(current_env, keypad_navigation=navigation).state == (
        "already_applied" if outcome == "success" else "otp_rejected")
    assert database.jobs.find_one() == before and device.navigation_calls == calls


def test_partial_keypad_navigation_is_not_replayed_by_verify_composition(env):
    current_env, navigation = layered(env)
    _, device, journal, current, _ = current_env
    journal.perform(current, "open_otp_keypad", lambda: True)
    with pytest.raises(api().TvVerifyFlowError, match="^tv_verify_flow_recovery_required$"):
        run(current_env, keypad_navigation=navigation)
    assert device.navigation_calls == [] and device.phone_device.executions == 0


def test_non_navigation_port_cannot_be_treated_as_qualified_keypad_adapter(env):
    with pytest.raises(api().TvVerifyFlowError, match="^tv_verify_flow_config_invalid$"):
        make(env, keypad_navigation=object())


def test_real_request_through_verify_and_return_advances_only_existing_job(env):
    database, device, _, _, _ = env
    before = database.jobs.find_one()
    assert run(env).state == "applied"
    current = database.jobs.find_one()
    assert current["state"] == "ready_stb" and "otp_ciphertext" not in current
    assert current["attempts"] == {"request_otp": 1, "verify_otp": 1}
    assert device.keys == ["DOWN", "OK", "OK", "BACK", "BACK"]
    assert device.phone_device.executions == 2 and database.jobs.count_documents({}) == 1
    assert database.intents.count_documents({}) == 9 and len(current["audit"]) == 3
    for name in ("lease_owner", "lease_until", "mobile_ciphertext", "otp_generation",
                 "assigned_device_id", "customer_actions_closed_at", "customer_actions_closed_reason"):
        assert current[name] == before[name]
    assert current["tv_apps_checkpoint"]["qualification_id"] == "qualification-A"
    assert database.intents.count_documents({"action": "resend_otp"}) == 0
    raw = json.dumps(list(database.intents.find()), default=str)
    assert all(value not in raw for value in (TARGET, CODE, MOBILE, OTP))


@pytest.mark.parametrize("patch", [
    {"tv_qualification_id": "qualification-B"}, {"tv_otp_request_qualification_id": "qualification-B"},
    {"tv_otp_request_intent_id": "other-intent"}, {"tv_otp_requested_at": NOW},
    {"tv_otp_request_recorded_at": NOW}, {"otp_request_confirmed": 1},
    {"customer_cancel_refund_pending": True}, {"customer_cancelled_at": NOW},
    {"otp_received_at": NOW}, {"otp_received_at": NOW + timedelta(days=1)},
    {"otp_received_at": "private invalid"}, {"customer_action_deadline_at": NOW},
    {"customer_action_deadline_at": None}, {"myjio_verified_at": NOW},
    {"tv_activation_step_at": NOW}, {"otp_expiry_requeues": 1},
])
def test_ineligible_or_discontinuous_request_never_clears_or_submits(env, patch):
    database, device, _, _, _ = env
    database.jobs.update_one({}, {"$set": patch})
    before = database.jobs.find_one()
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert device.keys == [] and device.phone_device.executions == 0
    assert database.jobs.find_one() == before
    assert database.intents.count_documents({"action": {"$in": ["clear_otp", "submit_otp"]}}) == 0


@pytest.mark.parametrize("qualification", [None, "qualification-B", ["qualification-A"], True])
def test_original_request_without_same_qualification_is_factual_only(env, qualification):
    database, device, _, _, _ = env
    if qualification is None:
        database.intents.update_one({"action": "generate_otp"}, {"$unset": {"qualification_id": ""}})
    else:
        database.intents.update_one({"action": "generate_otp"}, {"$set": {"qualification_id": qualification}})
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert device.phone_device.executions == 0 and device.keys == []


def test_legacy_missing_original_qualification_stays_readable_without_backfill(env):
    database, _, gate, _, request_scope = env
    database.intents.update_one({"action": "generate_otp"}, {"$unset": {"qualification_id": ""}})
    assert gate.otp_request_evidence(request_scope)._qualification_id is None
    assert "qualification_id" not in database.intents.find_one({"action": "generate_otp"})


def test_saved_timely_customer_otp_can_finish_after_queue_deadline_without_new_otp(env):
    database, device, _, _, _ = env
    received = database.jobs.find_one()["otp_received_at"]
    database.jobs.update_one({}, {"$set": {"customer_action_deadline_at": received + timedelta(seconds=1)}})
    device.now += 5
    assert run(env).state == "applied"
    assert database.intents.count_documents({"action": "generate_otp"}) == 1
    assert database.intents.count_documents({"action": "resend_otp"}) == 0


@pytest.mark.parametrize("outcome", ["otp_rejected", "otp_expired"])
def test_explicit_negative_results_are_distinct_and_never_back_or_resend(env, outcome):
    database, device, _, _, _ = env
    device.result = outcome
    before = database.jobs.find_one()
    assert run(env).state == outcome
    current = database.jobs.find_one()
    assert device.keys == ["DOWN", "OK"]
    assert current["state"] == ("awaiting_customer_otp" if outcome == "otp_rejected" else "awaiting_customer_resend")
    assert len(current["audit"]) == len(before["audit"]) + 1
    count = device.phone_device.executions, len(device.keys), len(device.reads)
    assert run(env).state == outcome
    assert database.jobs.find_one() == current
    assert count == (device.phone_device.executions, len(device.keys), len(device.reads))
    assert database.intents.count_documents({"action": "resend_otp"}) == 0


@pytest.mark.parametrize("action", ["open_otp_keypad", "clear_otp", "enter_otp", "submit_otp", "return_apps"])
def test_partial_restart_never_replays_any_input(env, action):
    database, device, gate, current, _ = env
    gate.perform(current, action, lambda: True)
    before = list(database.intents.find())
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert device.keys == [] and device.phone_device.executions == 0
    assert list(database.intents.find()) == before


def test_cancel_during_input_stops_before_submit_and_restart_holds(env):
    database, device, _, _, _ = env
    device.phone_device.before_execute = lambda: database.jobs.update_one({}, {"$set": {
        "customer_cancel_refund_pending": True}})
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert device.keys == [] and device.phone_device.executions == 1
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert device.phone_device.executions == 1


def test_positive_submit_without_completed_return_ack_does_not_replay_back(env):
    database, device, _, _, _ = env
    device.fail_at = 4
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert device.keys == ["DOWN", "OK", "OK", "BACK"]
    assert database.jobs.find_one().get("myjio_verified_at") is not None
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert len(device.keys) == 4


def test_unknown_native_keyboard_never_becomes_apps_ready(env):
    database, device, _, _, _ = env
    device.mutate = lambda value: value
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    assert device.keys == ["DOWN", "OK", "OK", "BACK", "BACK"]
    assert database.jobs.find_one()["state"] == "ready_verify_otp"
    assert "tv_apps_checkpoint" not in database.jobs.find_one()


def test_return_ack_can_reconcile_fresh_apps_without_repeating_input(env, monkeypatch):
    database, device, _, _, _ = env
    device.mutate = lambda value: value
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    count = device.phone_device.executions, len(device.keys)
    device.mutate = lambda value: replace(value, editor=replace(value.editor, tv_keyboard=False))
    assert run(env).state == "applied"
    assert count == (device.phone_device.executions, len(device.keys))
    job = database.jobs.find_one()
    database.jobs.update_one({}, {"$set": {"state": "completed"}})
    monkeypatch.setattr(device, "observe", lambda **kwargs: pytest.fail("factual repeat observed"))
    assert run(env).state == "already_applied"
    assert database.jobs.find_one()["audit"] == job["audit"]


def test_lost_apps_checkpoint_ack_recovers_factually_without_input(env, monkeypatch):
    database, device, _, _, _ = env
    original = type(database.jobs).find_one_and_update
    def lost(collection, query, update, *args, **kwargs):
        result = original(collection, query, update, *args, **kwargs)
        if collection.name == "jobs" and update.get("$set", {}).get("state") == "ready_stb":
            raise AutoReconnect("private lost ACK " + TARGET + CODE)
        return result
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", lost)
    with pytest.raises(api().TvVerifyFlowError) as error:
        run(env)
    assert TARGET not in str(error.value) and CODE not in str(error.value)
    assert database.jobs.find_one()["state"] == "ready_stb"
    count = device.phone_device.executions, len(device.keys), len(device.reads)
    assert run(env).state == "already_applied"
    assert count == (device.phone_device.executions, len(device.keys), len(device.reads))


def prepare_return_ack_without_checkpoint(env):
    _, device, _, _, _ = env
    qualified = device.mutate
    device.mutate = lambda value: value
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    device.mutate = qualified


@pytest.mark.parametrize("change", ["qualification", "missing_original", "request_marker"])
def test_recovery_cannot_promote_a_return_ack_without_original_continuity(env, change):
    database, device, gate, current, request_scope = env
    prepare_return_ack_without_checkpoint(env)
    options = {}
    if change == "qualification":
        database.jobs.update_one({}, {"$set": {"tv_qualification_id": "qualification-B"}})
        current = scope(database)
        options["qualification_id"] = "qualification-B"
    elif change == "missing_original":
        database.intents.update_one({"action": "generate_otp"}, {"$unset": {"qualification_id": ""}})
    else:
        database.jobs.update_one({}, {"$set": {"tv_otp_request_intent_id": "other-request"}})
    recovery_env = database, device, gate, current, request_scope
    before = database.jobs.find_one()
    counts = device.phone_device.executions, len(device.keys)
    with pytest.raises(api().TvVerifyFlowError):
        run(recovery_env, **options)
    assert database.jobs.find_one() == before
    assert counts == (device.phone_device.executions, len(device.keys))


def test_recovery_continuity_revoked_during_fresh_scene_cannot_promote(env):
    database, device, _, _, _ = env
    prepare_return_ack_without_checkpoint(env)
    qualified = device.mutate
    def revoked(value):
        database.jobs.update_one({}, {"$set": {"tv_otp_request_intent_id": "changed-during-observation"}})
        return qualified(value)
    device.mutate = revoked
    before = database.jobs.find_one()
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    current = database.jobs.find_one()
    assert current["state"] == "ready_verify_otp" and "tv_apps_checkpoint" not in current
    assert current["audit"] == before["audit"]


@pytest.mark.parametrize("field,value", [
    ("tv_otp_request_intent_id", "changed-at-cas"),
    ("otp_received_at", NOW + timedelta(days=1)),
    ("customer_action_deadline_at", NOW),
])
def test_recovery_policy_snapshot_is_bound_through_apps_cas(env, monkeypatch, field, value):
    database, _, _, _, _ = env
    prepare_return_ack_without_checkpoint(env)
    original = type(database.jobs).find_one_and_update
    def changed(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and update.get("$set", {}).get("state") == "ready_stb":
            collection.update_one({}, {"$set": {field: value}})
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", changed)
    before = database.jobs.find_one()
    with pytest.raises(api().TvVerifyFlowError):
        run(env)
    current = database.jobs.find_one()
    assert current["state"] == "ready_verify_otp" and "tv_apps_checkpoint" not in current
    assert current["audit"] == before["audit"]


def test_already_applied_terminal_fact_does_not_require_new_challenge_authority(env, monkeypatch):
    database, device, _, _, _ = env
    assert run(env).state == "applied"
    database.jobs.update_one({}, {"$set": {"state": "completed"}, "$unset": {
        "tv_otp_request_intent_id": "", "tv_otp_request_qualification_id": "", "lease_owner": ""}})
    before = database.jobs.find_one()
    # Remove CURRENT authority, not the immutable journal proof now referenced
    # by the new composed Submit. Corrupting that parent is not lease expiry.
    monkeypatch.setattr(device, "observe", lambda **kwargs: pytest.fail("historical fact observed"))
    assert run(env).state == "already_applied"
    assert database.jobs.find_one() == before
