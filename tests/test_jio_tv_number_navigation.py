"""Offline observed native navigation; real scene parsers and durable journal."""
import asyncio
from dataclasses import replace
from importlib import import_module

import pytest

from tests.test_jio_tv_scene import Source
from tests.test_jio_tv_location import scene as native_scene
from tests.test_jio_tv_observer import scene as editor_scene
from tests.test_jio_tv_input_journal import db, journal, scope


def api():
    return import_module("workers.jio_tv_number_navigation")


class Device(Source):
    """External TV evolves from keys; recognizer never chooses the next state."""

    def __init__(self):
        super().__init__()
        self.page = "home"
        self.keys = []
        self.reads = []
        self.after_key = lambda: None
        self.mutate_read = lambda value: value
        self.ack = None
        self.freeze = False
        self.owner_guard = lambda: None
        self.navigator_guard_delay = 0
        self.navigator_guard_result = None
        self.scene_observer = self.observer()

    def guard_input(self):
        self.now += self.navigator_guard_delay
        self.owner_guard()
        return self.navigator_guard_result

    def observe(self, *, after):
        if self.page in {"number", "otp"}:
            self.image, self.words = editor_scene(self.page, digits="9000100004" if self.page == "number" else "654321")
        else:
            self.image, self.words = native_scene(self.page)
        value = asyncio.run(self.scene_observer.observe(after=after))
        self.reads.append((after, value))
        return self.mutate_read(value)

    def remote(self, key):
        transitions = {("home", "RIGHT"): "settings", ("settings", "DOWN"): "profile_tile",
                       ("profile_tile", "OK"): "profile", ("profile", "OK"): "number"}
        assert (self.page, key) in transitions  # provider or extra key fails the test
        self.keys.append(key)
        if not self.freeze:
            self.page = transitions[self.page, key]
        self.now += .05
        self.after_key()
        if isinstance(self.ack, BaseException):
            raise self.ack
        return self.ack

    def navigator(self):
        return api().TvNumberNavigator(observe=self.observe, remote=self.remote,
            guard=self.guard_input, source_session="obs-session", source_uuid="source-uuid",
            phone_session="phone-session", context="attempt", clock=lambda: self.now)


def test_observed_home_to_editor_uses_four_keys_and_preserves_exact_profile_number():
    device = Device()
    result = device.navigator().open(after=99.0)
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK"]
    assert result.editor.page == "number" and result.editor.focus == "keypad:0"
    assert result.editor.entry_digits == "9000100004"
    assert device.reads[3][1].native.registered_mobile == result.editor.entry_digits
    assert len(device.reads) == 5
    assert all(value.started_at > after for after, value in device.reads)
    assert "9000100004" not in repr(result)


@pytest.mark.parametrize("initial", ["settings", "profile_tile", "profile", "number", "otp", "apps"])
def test_cannot_adopt_some_other_editor_or_resume_from_an_unjournaled_partial_path(initial):
    device = Device()
    device.page = initial
    navigator = device.navigator()
    with pytest.raises(api().TvNumberNavigationError):
        navigator.open(after=99.0)
    assert device.keys == []
    with pytest.raises(api().TvNumberNavigationError, match="^tv_number_navigation_held$"):
        navigator.open(after=99.0)


@pytest.mark.parametrize("mutation", [
    {"source_session": "other-obs"}, {"source_uuid": "other-source"}, {"context": "other-order"},
    {"sequence": True}, {"sequence": 0}, {"started_at": 98.0}, {"captured_at": 101.0},
    {"started_at": float("nan")}, {"observed_at": 101.0},
])
def test_unowned_or_stale_scene_stops_before_the_first_key(mutation):
    device = Device()
    device.mutate_read = lambda value: replace(value, **mutation)
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == []


@pytest.mark.parametrize("mutation", [
    {"source_session": "other-phone"}, {"context": "other-order"}, {"sequence": 0},
    {"sequence": True}, {"unlocked": False}, {"foreground": False}, {"keyboard": True},
    {"keyboard": None}, {"captured_at": 101.0}, {"started_at": 98.0},
])
def test_unqualified_paired_phone_cannot_authorize_a_tv_key(mutation):
    device = Device()
    device.mutate_read = lambda value: replace(value, phone=replace(value.phone, **mutation))
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == []


@pytest.mark.parametrize("at", [1, 2, 3, 4])
def test_intermediate_capture_started_before_previous_key_completed_never_authorizes_next_key(at):
    device = Device()
    def mutation(value):
        if len(device.keys) == at:
            return replace(value, started_at=device.reads[-1][0] - .01)
        return value
    device.mutate_read = mutation
    navigator = device.navigator()
    with pytest.raises(api().TvNumberNavigationError):
        navigator.open(after=99.0)
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK"][:at]
    with pytest.raises(api().TvNumberNavigationError, match="^tv_number_navigation_held$"):
        navigator.open(after=99.0)


def test_replayed_phone_sequence_is_not_accepted_with_a_fresh_tv_capture():
    device = Device()
    device.mutate_read = lambda value: replace(value, phone=replace(value.phone, sequence=2))
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == ["RIGHT"]


@pytest.mark.parametrize("component", ["native", "editor"])
def test_unexpected_focus_never_triggers_a_blind_second_key(component):
    device = Device()
    def mutation(value):
        if not device.keys:
            return value
        if component == "native":
            return replace(value, native=replace(value.native, focus="unknown"))
        return replace(value, editor=replace(value.editor, page="otp", focus="submit"))
    device.mutate_read = mutation
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == ["RIGHT"]


@pytest.mark.parametrize("number", [None, "1098", "765432109O", "", "1234567890"])
def test_incomplete_or_invalid_profile_number_never_opens_number_editor(number):
    device = Device()
    device.mutate_read = lambda value: replace(value, native=replace(value.native, registered_mobile=number)) if len(device.keys) == 3 else value
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == ["RIGHT", "DOWN", "OK"]


@pytest.mark.parametrize("patch", [
    {"entry_digits": "9000100005"}, {"entry_digits": None}, {"entry_digits": ""},
    {"tv_keyboard": None}, {"tv_keyboard": True}, {"focus": "generate"}, {"outcome": "same_number"},
])
def test_editor_must_match_profile_exactly_and_have_confirmed_delete_focus(patch):
    device = Device()
    device.mutate_read = lambda value: replace(value, editor=replace(value.editor, **patch)) if len(device.keys) == 4 else value
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK"]


@pytest.mark.parametrize("ack", [False, 0, 1, "ok", TimeoutError("private-number-or-otp")])
def test_lost_or_nonliteral_ack_holds_after_one_input_without_retry(ack):
    device = Device()
    device.ack = ack
    navigator = device.navigator()
    with pytest.raises(api().TvNumberNavigationError, match="^tv_number_action_uncertain$") as raised:
        navigator.open(after=99.0)
    assert device.keys == ["RIGHT"] and len(device.reads) == 1
    assert "private-number-or-otp" not in str(raised.value)
    with pytest.raises(api().TvNumberNavigationError, match="^tv_number_navigation_held$"):
        navigator.open(after=99.0)
    assert device.keys == ["RIGHT"]


def test_unchanged_screen_holds_rather_than_trying_the_key_twice():
    device = Device()
    device.freeze = True
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == ["RIGHT"]


@pytest.mark.parametrize("result", [False, 0, 1, "ok"])
def test_nonliteral_guard_cannot_authorize_navigation(result):
    device = Device()
    device.navigator_guard_result = result
    with pytest.raises(api().TvNumberNavigationError):
        device.navigator().open(after=99.0)
    assert device.keys == []


def test_slow_immediate_guard_cannot_use_a_scene_that_became_stale():
    device = Device()
    def observed(**kwargs):
        result = device.observe(**kwargs)
        device.navigator_guard_delay = 2.1
        return result
    navigator = api().TvNumberNavigator(observe=observed, remote=device.remote,
        guard=device.guard_input, source_session="obs-session", source_uuid="source-uuid",
        phone_session="phone-session", context="attempt", clock=lambda: device.now)
    with pytest.raises(api().TvNumberNavigationError):
        navigator.open(after=99.0)
    assert device.keys == []


def test_asymmetric_pre_phone_evidence_expiry_during_late_guard_stops_before_first_key():
    device = Device()
    device.phone_delay = 1.0
    device.ocr_delay = .7
    phone = device.phone
    async def first_phone_slow():
        value = await phone()
        device.phone_delay = 0
        return value
    # Rebind observer ports, since Device constructs it once at creation.
    device.phone = first_phone_slow
    device.scene_observer = device.observer()
    def observed(**kwargs):
        result = device.observe(**kwargs)
        device.navigator_guard_delay = .3
        return result
    navigator = api().TvNumberNavigator(observe=observed, remote=device.remote,
        guard=device.guard_input, source_session="obs-session", source_uuid="source-uuid",
        phone_session="phone-session", context="attempt", clock=lambda: device.now)
    with pytest.raises(api().TvNumberNavigationError, match="^tv_number_scene_stale$"):
        navigator.open(after=99.0)
    assert device.keys == []


def test_cancelled_input_keeps_instance_held_without_attempting_a_fresh_path():
    device = Device()
    device.ack = asyncio.CancelledError()
    navigator = device.navigator()
    with pytest.raises(asyncio.CancelledError):
        navigator.open(after=99.0)
    with pytest.raises(api().TvNumberNavigationError, match="^tv_number_navigation_held$"):
        navigator.open(after=99.0)
    assert device.keys == ["RIGHT"]


def test_reentrant_call_is_busy_and_does_not_interleave_another_key_path():
    device = Device()
    navigator = device.navigator()
    def interleave():
        with pytest.raises(api().TvNumberNavigationError, match="^tv_number_navigation_busy$"):
            navigator.open(after=99.0)
    device.after_key = interleave
    navigator.open(after=99.0)
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK"]


def test_success_is_single_use_even_without_a_durable_caller():
    device = Device()
    navigator = device.navigator()
    navigator.open(after=99.0)
    with pytest.raises(api().TvNumberNavigationError, match="^tv_number_navigation_held$"):
        navigator.open(after=99.0)
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK"]


def test_real_journal_reserves_before_first_key_and_blocks_new_instance_replay(db):
    device = Device()
    gate, current = journal(db), scope(db)
    initial_job = db.jobs.find_one()
    def owned():
        gate.require_owned(current)
        assert db.intents.find_one()["state"] == "intent"
    device.owner_guard = owned
    def execute():
        device.navigator().open(after=99.0)
        return True
    assert gate.perform(current, "open_number_editor", execute).state == "transport_acked"
    with pytest.raises(import_module("workers.jio_tv_input_journal").TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(scope(db), "open_number_editor", execute)
    assert db.jobs.find_one() == initial_job
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK"]


@pytest.mark.parametrize("at", [1, 2, 3])
def test_journal_cancel_during_navigation_stops_next_key_and_keeps_uncertain_lane(db, at):
    device = Device()
    gate, current = journal(db), scope(db)
    device.owner_guard = lambda: gate.require_owned(current)
    def cancel():
        if len(device.keys) == at:
            db.jobs.update_one({}, {"$set": {"customer_cancel_refund_pending": True}})
    device.after_key = cancel
    def execute():
        device.navigator().open(after=99.0)
        return True
    with pytest.raises(import_module("workers.jio_tv_input_journal").TvJournalError):
        gate.perform(current, "open_number_editor", execute)
    assert device.keys == ["RIGHT", "DOWN", "OK"][:at]
    assert db.intents.find_one()["state"] == "intent"
