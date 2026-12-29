"""SYNTHETIC layered OTP navigation, not native recognition or device proof."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
import json

import pytest

from tests.test_jio_tv_apps_return import ReturnDevice
from tests.test_jio_tv_input_journal import db, scope, NOW, OTP, MOBILE
from tests.test_jio_tv_otp_entry import OtpEditor, OLD_CODE
from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_scene import PhoneEvidence, TvScene
from workers.jio_tv_input_journal import TvInputJournal


def api():
    return import_module("workers.jio_tv_otp_keypad")


class LayerState:
    """Hand-defined external SYNTHETIC state transitions, never a reader."""

    def layers(self, start, phone_on_open, tv_on_open):
        self.navigation_focus = start
        self.phone_on_open, self.tv_on_open = phone_on_open, tv_on_open
        self.phone_layer = phone_on_open if start == "input" else False
        self.tv_layer = tv_on_open if start == "input" else False
        self.navigation_calls = []

    def move_layer(self, key):
        if key == "PHONE:BACK":
            assert self.phone_layer
            self.phone_layer = False
        elif self.tv_layer:
            assert key == "TV:BACK" and not self.phone_layer
            self.tv_layer = False
        elif self.navigation_focus == "submit":
            assert key == "TV:UP"
            self.navigation_focus = "input"
            self.phone_layer, self.tv_layer = self.phone_on_open, self.tv_on_open
        elif self.navigation_focus == "resend":
            assert key == "TV:LEFT"
            self.navigation_focus = "input"
            self.phone_layer, self.tv_layer = self.phone_on_open, self.tv_on_open
        elif self.navigation_focus == "input":
            assert key == "TV:BACK" and not self.phone_layer
            self.navigation_focus = "keypad:0"
        else:
            assert key == "TV:LEFT" and self.navigation_focus.startswith("keypad:")
            position = int(self.navigation_focus.split(":")[1])
            assert position > 0
            self.navigation_focus = f"keypad:{position - 1}"


class LayeredReturnDevice(ReturnDevice, LayerState):
    """Integration fixture: original paired captures, labelled synthetic layers.

    Main integration may assign database/now/mutate from its original flow_env.
    Once Delete is reached, entry/Submit/Profile/Apps use ReturnDevice unchanged.
    """

    def __init__(self, start="submit", phone_on_open=True, tv_on_open=True):
        super().__init__()
        self.layers(start, phone_on_open, tv_on_open)
        self.navigation_done = start == "keypad:0"

    def observe(self, *, after):
        if self.navigation_done:
            return super().observe(after=after)
        mutate, self.mutate = self.mutate, lambda value: value
        try:
            value = super().observe(after=after)
        finally:
            self.mutate = mutate
        # SYNTHETIC supplied layer facts; retain ALL original acquisition times,
        # sequences and source identities. This does not qualify a native reader.
        value = replace(value,
            phone_before=replace(value.phone_before, keyboard=self.phone_layer),
            phone=replace(value.phone, keyboard=self.phone_layer),
            editor=replace(value.editor, focus=self.navigation_focus, tv_keyboard=self.tv_layer))
        value = mutate(value)
        self.reads[-1] = value
        return value

    def _keypad_input(self, name, before_dispatch):
        self.prepare_key()
        before_dispatch()
        assert self.database.intents.find_one({"action": "open_otp_keypad", "state": "intent"})
        self.navigation_calls.append(name)
        if not self.freeze:
            self.move_layer(name)
            if self.navigation_focus == "keypad:0":
                self.navigation_done = True
                self.page, self.focus, self.cursor = "otp", "keypad", 0
        self.now += .05
        self.after_key()
        if self.fail_at == len(self.navigation_calls):
            raise TimeoutError("synthetic private input uncertainty")
        return self.ack

    def keypad_remote(self, key, *, before_dispatch):
        return self._keypad_input("TV:" + key, before_dispatch)

    def phone_back(self, *, before_dispatch):
        return self._keypad_input("PHONE:BACK", before_dispatch)


class Device(LayerState):
    """Fast complete TvScene fixtures; no image parsing required per case."""

    def __init__(self, database, start="submit", phone_on_open=True, tv_on_open=True):
        self.database, self.now, self.sequence = database, 100.0, 0
        self.layers(start, phone_on_open, tv_on_open)
        self.reads, self.watermarks = [], []
        self.mutate = lambda value: value
        self.guard_external, self.prepare_key, self.after_key = lambda: None, lambda: None, lambda: None
        self.ack, self.fail_at, self.callback_mode, self.freeze = None, None, "once", False
        self.outcome = "otp_sent"

    def gate(self):
        return TvInputJournal(self.database.jobs, self.database.leases, self.database.intents,
            clock=lambda: NOW + timedelta(seconds=self.now - 100))

    def observe(self, *, after):
        self.watermarks.append(after)
        self.sequence += 1
        start = self.now + .01
        before = PhoneEvidence("phone-session", "attempt", self.sequence * 2 - 1,
            start, start + .01, True, True, self.phone_layer)
        phone = PhoneEvidence("phone-session", "attempt", self.sequence * 2,
            start + .04, start + .05, True, True, self.phone_layer)
        self.now = start + .06
        value = TvScene("obs-session", "source-uuid", "attempt", self.sequence,
            start + .02, start + .03, self.now, phone, before, TvLocation(),
            TvReadout("otp", self.navigation_focus, self.outcome, OLD_CODE, self.tv_layer))
        value = self.mutate(value)
        self.reads.append(value)
        return value

    def _input(self, key, before_dispatch):
        self.prepare_key()
        if self.callback_mode != "missing":
            before_dispatch()
        if self.callback_mode == "twice":
            before_dispatch()
        assert self.database.intents.find_one({"action": "open_otp_keypad", "state": "intent"})
        self.navigation_calls.append(key)
        if not self.freeze:
            self.move_layer(key)
        self.now += .05
        self.after_key()
        if self.fail_at == len(self.navigation_calls):
            raise TimeoutError("private " + OTP)
        return self.ack

    def remote(self, key, *, before_dispatch):
        return self._input("TV:" + key, before_dispatch)

    def phone_back(self, *, before_dispatch):
        return self._input("PHONE:BACK", before_dispatch)

    def make(self, **overrides):
        options = dict(scope=scope(self.database),
            ports=api().TvOtpKeypadPorts(self.remote, self.phone_back),
            observe=self.observe, guard=lambda: self.guard_external(),
            source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
            context="attempt", clock=lambda: self.now)
        options.update(overrides)
        return api().TvOtpKeypadNavigator(self.gate(), **options)


@pytest.fixture
def device(db):
    OtpEditor().prepared(db)
    return Device(db)


@pytest.mark.parametrize("start,phone,tv,want", [
    ("submit", True, True, ["TV:UP", "PHONE:BACK", "TV:BACK", "TV:BACK"]),
    ("input", True, True, ["PHONE:BACK", "TV:BACK", "TV:BACK"]),
    ("resend", True, True, ["TV:LEFT", "PHONE:BACK", "TV:BACK", "TV:BACK"]),
    ("submit", False, True, ["TV:UP", "TV:BACK", "TV:BACK"]),
    ("input", True, False, ["PHONE:BACK", "TV:BACK"]),
    ("input", False, False, ["TV:BACK"]),
    ("keypad:3", False, False, ["TV:LEFT", "TV:LEFT", "TV:LEFT"]),
    ("keypad:0", False, False, []),
])
def test_real_navigator_reaches_delete_without_submit_resend_or_blind_extra_back(device, start, phone, tv, want):
    device.layers(start, phone, tv)
    before = device.database.jobs.find_one()
    result = device.make().open(after=99.0)
    assert device.navigation_calls == want
    assert result is device.reads[-1]
    assert result.editor.focus == "keypad:0"
    assert result.phone_keyboard is False and result.editor.tv_keyboard is False
    assert device.database.jobs.find_one() == before
    assert device.gate().receipt(scope(device.database), "open_otp_keypad").state == "transport_acked"
    assert sorted(row["action"] for row in device.database.intents.find()) == ["generate_otp", "open_otp_keypad"]
    assert device.watermarks[0] == 99.0
    assert all(value.started_at > after for value, after in zip(device.reads, device.watermarks))
    assert all(after > prior.observed_at for after, prior in zip(device.watermarks[1:], device.reads))
    raw = repr(result) + json.dumps(list(device.database.intents.find()), default=str)
    assert all(secret not in raw for secret in (OLD_CODE, MOBILE, OTP))


def test_zero_key_path_reserves_before_observation_and_cannot_replay(device):
    device.layers("keypad:0", False, False)
    def require_intent(value):
        assert device.database.intents.find_one({"action": "open_otp_keypad", "state": "intent"})
        return value
    device.mutate = require_intent
    navigator = device.make()
    navigator.open(after=99.0)
    for attempt in (navigator, device.make()):
        with pytest.raises(RuntimeError):
            attempt.open(after=device.now)
    assert device.navigation_calls == [] and len(device.reads) == 1


@pytest.mark.parametrize("boundary", ["initial", "post_action", "zero_key"])
@pytest.mark.parametrize("offset", [-.03, 0.0], ids=["older", "equal"])
def test_phone_before_acquisition_must_start_strictly_after_action_watermark(device, boundary, offset):
    if boundary == "zero_key":
        device.layers("keypad:0", False, False)
    def stale_pair(value):
        if boundary == "post_action" and not device.navigation_calls:
            return value
        watermark = device.watermarks[-1]
        start = watermark + offset
        return replace(value, phone_before=replace(value.phone_before,
            started_at=start, captured_at=start + .005))
    device.mutate = stale_pair
    before = device.database.jobs.find_one()
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == (["TV:UP"] if boundary == "post_action" else [])
    assert device.database.jobs.find_one() == before
    assert device.database.intents.find_one({"action": "open_otp_keypad"})["state"] == "intent"


@pytest.mark.parametrize("mutate", [
    lambda v: replace(v, source_session="other"),
    lambda v: replace(v, source_uuid="other"),
    lambda v: replace(v, context="other"),
    lambda v: replace(v, sequence=True),
    lambda v: replace(v, started_at=99.0),
    lambda v: replace(v, native=TvLocation("myjio_home", "home")),
    lambda v: replace(v, phone=replace(v.phone, keyboard=None)),
    lambda v: replace(v, phone=replace(v.phone, keyboard=1)),
    lambda v: replace(v, phone=replace(v.phone, keyboard=True)),
    lambda v: replace(v, phone=replace(v.phone, context="other")),
    lambda v: replace(v, phone=replace(v.phone, source_session="other")),
    lambda v: replace(v, phone=replace(v.phone, sequence=True)),
    lambda v: replace(v, phone_before=replace(v.phone_before, foreground=False)),
    lambda v: replace(v, phone_before=replace(v.phone_before, started_at=v.started_at)),
    lambda v: replace(v, editor=replace(v.editor, tv_keyboard=None)),
    lambda v: replace(v, editor=replace(v.editor, tv_keyboard=1)),
    lambda v: replace(v, editor=replace(v.editor, focus="unknown")),
    lambda v: replace(v, editor=replace(v.editor, page="number")),
    lambda v: replace(v, editor=replace(v.editor, outcome="unknown")),
    lambda v: replace(v, editor=replace(v.editor, outcome="loading")),
    lambda v: replace(v, editor=replace(v.editor, outcome="otp_expired")),
])
def test_unqualified_original_scene_cannot_authorize_first_key(device, mutate):
    device.mutate = mutate
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == []


@pytest.mark.parametrize("kind", ["tv", "phone", "after"])
def test_replayed_sequence_or_pre_action_capture_stops_before_next_key(device, kind):
    def mutate(value):
        if not device.navigation_calls:
            return value
        if kind == "tv":
            return replace(value, sequence=1)
        if kind == "phone":
            return replace(value, phone_before=replace(value.phone_before, sequence=1))
        return replace(value, started_at=device.watermarks[-1] - .01)
    device.mutate = mutate
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == ["TV:UP"]


@pytest.mark.parametrize("change", ["age", "cancel", "counter", "qualification", "confirmed", "lease", "challenge", "guard"])
@pytest.mark.parametrize("start", ["submit", "input"])
def test_port_preparation_rechecks_original_whole_scene_current_challenge_and_scope(device, change, start):
    device.layers(start, True, True)
    def revoke():
        if change == "age":
            # First phone sample expires although TV capture remains <=2s old.
            device.now = device.reads[-1].phone_before.started_at + 2.001
        elif change == "lease":
            device.database.leases.update_one({}, {"$set": {"owner": "foreign"}})
        elif change == "challenge":
            device.database.intents.update_one({"action": "generate_otp"}, {"$unset": {"provider_outcome": ""}})
        elif change == "guard":
            device.guard_external = lambda: False
        else:
            patch = {"cancel": {"customer_cancel_refund_pending": True},
                "counter": {"otp_expiry_requeues": 1}, "qualification": {"tv_qualification_id": "other"},
                "confirmed": {"otp_request_confirmed": False}}[change]
            device.database.jobs.update_one({}, {"$set": patch})
    device.prepare_key = revoke
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == []
    assert device.database.intents.find_one({"action": "open_otp_keypad"})["state"] == "intent"


@pytest.mark.parametrize("ack", [False, 0, 1, "known?", object()])
def test_uncertain_ack_holds_original_intent_and_restart_never_replays(device, ack):
    device.ack = ack
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == ["TV:UP"] and len(device.reads) == 1
    device.ack = True
    with pytest.raises(RuntimeError):
        device.make().open(after=device.now)
    assert device.navigation_calls == ["TV:UP"]


@pytest.mark.parametrize("mode,want", [("missing", ["TV:UP"]), ("twice", [])])
def test_missing_or_repeated_before_dispatch_callback_never_advances(device, mode, want):
    device.callback_mode = mode
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == want and len(device.reads) == 1
    assert device.database.intents.find_one({"action": "open_otp_keypad"})["state"] == "intent"


@pytest.mark.parametrize("boundary", [1, 2, 3, 4])
def test_lost_ack_at_any_layer_stops_and_cannot_restart(device, boundary):
    device.fail_at = boundary
    with pytest.raises(RuntimeError) as raised:
        device.make().open(after=99.0)
    assert OTP not in str(raised.value)
    calls = list(device.navigation_calls)
    with pytest.raises(RuntimeError):
        device.make().open(after=device.now)
    assert len(calls) == boundary and device.navigation_calls == calls


def test_concurrent_reentrant_and_cancelled_invocation_cannot_interleave_or_replay(device):
    navigator = device.make()
    def cancel():
        with pytest.raises(RuntimeError, match="^tv_otp_keypad_busy$"):
            navigator.open(after=device.now)
        with pytest.raises(RuntimeError):
            device.make().open(after=device.now)
        raise asyncio.CancelledError
    device.after_key = cancel
    with pytest.raises(asyncio.CancelledError):
        navigator.open(after=99.0)
    with pytest.raises(RuntimeError, match="^tv_otp_keypad_held$"):
        navigator.open(after=device.now)
    assert device.navigation_calls == ["TV:UP"]


@pytest.mark.parametrize("change", ["guard", "challenge", "confirmed"])
def test_invalid_initial_authorization_never_reserves_or_inputs(device, change):
    if change == "guard":
        device.guard_external = lambda: False
    elif change == "challenge":
        device.database.intents.delete_one({"action": "generate_otp"})
    else:
        device.database.jobs.update_one({}, {"$set": {"otp_request_confirmed": 1}})
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == []
    assert device.database.intents.count_documents({"action": "open_otp_keypad"}) == 0


def test_unchanged_layer_stops_instead_of_repeating_back(device):
    device.layers("input", True, True)
    device.freeze = True
    with pytest.raises(RuntimeError):
        device.make().open(after=99.0)
    assert device.navigation_calls == ["PHONE:BACK"]


def test_literal_true_ack_and_rejected_challenge_can_open_without_decrypt(device):
    device.ack, device.outcome = True, "otp_rejected"
    result = device.make().open(after=99.0)
    assert result.editor.focus == "keypad:0" and result.editor.outcome == "otp_rejected"


def test_real_paired_scene_fixture_retains_return_device_entry_and_submit_contract(db):
    device = LayeredReturnDevice()
    device.database = db
    device.prepared(db)
    navigator = api().TvOtpKeypadNavigator(device.gate(db), scope=scope(db),
        ports=api().TvOtpKeypadPorts(device.keypad_remote, device.phone_back),
        observe=device.observe, guard=lambda: device.guard_external(),
        source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
        context="attempt", clock=lambda: device.now)
    result = navigator.open(after=99.0)
    assert device.navigation_calls == ["TV:UP", "PHONE:BACK", "TV:BACK", "TV:BACK"]
    assert result is device.reads[-1] and result.editor.focus == "keypad:0"
    entered = device.make(db).replace(after=result.observed_at)
    assert device.verifier(db).verify(after=entered.observed_at).state == "number_verified"
    assert device.returner(db).restore(after=device.now).native.aha_ready is True
    assert device.keys == ["DOWN", "OK", "OK", "BACK", "BACK"]
    assert device.phone_device.executions == 2


def test_real_paired_fixture_preserves_caller_invalidation_of_synthetic_layers(db):
    device = LayeredReturnDevice(start="input")
    device.database = db
    device.prepared(db)
    device.mutate = lambda value: replace(value, editor=replace(value.editor, tv_keyboard=None))
    navigator = api().TvOtpKeypadNavigator(device.gate(db), scope=scope(db),
        ports=api().TvOtpKeypadPorts(device.keypad_remote, device.phone_back),
        observe=device.observe, guard=lambda: device.guard_external(),
        source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
        context="attempt", clock=lambda: device.now)
    with pytest.raises(RuntimeError):
        navigator.open(after=99.0)
    assert device.navigation_calls == []
