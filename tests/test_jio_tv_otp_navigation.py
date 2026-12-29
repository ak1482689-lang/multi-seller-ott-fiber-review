"""Guarded navigation against a stateful fake of the external TV/phone UI."""
from dataclasses import replace
import importlib

import pytest


def api():
    return importlib.import_module("workers.jio_tv_otp_navigation")


class Device:
    def __init__(self, module, focus="submit", *, phone_on_open=True, tv_on_open=True):
        self.module = module
        self.focus = focus
        self.phone = False
        self.tv = False
        self.phone_on_open = phone_on_open
        self.tv_on_open = tv_on_open
        self.outcome = "otp_rejected"
        self.now = 10.0
        self.sequence = 0
        self.observations = 0
        self.calls = []
        self.resends = 0
        self.freeze = False
        self.ack_lost = False
        self.view_override = lambda view: view
        self.guard_override = lambda: None

    def observe(self):
        self.observations += 1
        self.sequence += 1
        self.now += 0.01
        view = self.module.OtpView(
            source_session="capture-test", sequence=self.sequence,
            captured_at=self.now, challenge="synthetic-challenge",
            page="otp", focus=self.focus, phone_keyboard=self.phone,
            tv_keyboard=self.tv, outcome=self.outcome,
        )
        return self.view_override(view)

    def open_input(self):
        self.focus = "input"
        self.phone = self.phone_on_open
        self.tv = self.tv_on_open

    def remote(self, key):
        assert not self.phone, "Remote input must not be sent behind the phone keyboard"
        self.calls.append("TV:" + key)
        if not self.freeze:
            if self.tv:
                assert key == "BACK"
                self.tv = False
            elif key == "UP" and self.focus == "submit":
                self.open_input()
            elif key == "LEFT" and self.focus == "resend":
                self.open_input()
            elif key == "RIGHT" and self.focus == "input":
                self.focus = "resend"
            elif key == "BACK" and self.focus == "input":
                self.focus = "keypad:0"
            elif key == "LEFT" and self.focus.startswith("keypad:"):
                self.focus = "keypad:" + str(int(self.focus.split(":")[1]) - 1)
            elif key == "DOWN" and (self.focus == "resend" or self.focus.startswith("keypad:")):
                self.focus = "submit"
            elif key == "DOWN" and self.focus == "input":
                self.focus = "keypad:0"
            elif key == "OK" and self.focus == "resend":
                self.resends += 1
                # Real page can retain its old OTP-sent banner after the click.
                self.outcome = "otp_sent"
            else:
                raise AssertionError(f"Unsupported fake transition: {self.focus}/{key}")
        if self.ack_lost:
            raise TimeoutError("sensitive transport detail must not escape")

    def phone_back(self):
        assert self.phone, "A blind local Back could leave Jio Home"
        self.calls.append("PHONE:BACK")
        if not self.freeze:
            self.phone = False

    def navigator(self, **options):
        return self.module.OtpNavigator(
            observe=self.observe, remote=self.remote, phone_back=self.phone_back,
            guard=lambda: self.guard_override(), clock=lambda: self.now,
            source_session="capture-test", challenge="synthetic-challenge", **options,
        )


@pytest.mark.parametrize("start,want", [
    ("submit", ["TV:UP", "PHONE:BACK", "TV:BACK", "TV:BACK"]),
    ("resend", ["TV:LEFT", "PHONE:BACK", "TV:BACK", "TV:BACK"]),
    ("keypad:0", []),
    ("keypad:3", ["TV:LEFT", "TV:LEFT", "TV:LEFT"]),
])
def test_correction_returns_to_delete_without_resending_or_submitting(start, want):
    device = Device(api(), start)
    view = device.navigator().navigate("keypad")
    assert view.focus == "keypad:0"
    assert device.calls == want
    assert device.resends == 0


@pytest.mark.parametrize("phone,tv,want", [
    (False, False, ["TV:UP", "TV:BACK"]),
    (True, False, ["TV:UP", "PHONE:BACK", "TV:BACK"]),
    (False, True, ["TV:UP", "TV:BACK", "TV:BACK"]),
])
def test_missing_keyboard_layers_do_not_add_blind_back_presses(phone, tv, want):
    device = Device(api(), phone_on_open=phone, tv_on_open=tv)
    assert device.navigator().navigate("keypad").focus == "keypad:0"
    assert device.calls == want


@pytest.mark.parametrize("start,want", [
    ("resend", ["TV:DOWN"]),
    ("keypad:0", ["TV:DOWN"]),
    ("submit", []),
])
def test_submit_navigation_only_selects_button_never_presses_ok(start, want):
    device = Device(api(), start)
    assert device.navigator().navigate("submit").focus == "submit"
    assert device.calls == want


def test_resend_button_is_reached_through_two_keyboard_layers_without_clicking_it():
    device = Device(api())
    assert device.navigator().navigate("resend").focus == "resend"
    assert device.calls == ["TV:UP", "PHONE:BACK", "TV:BACK", "TV:RIGHT"]
    assert device.resends == 0


def test_resend_request_requires_explicit_permission_before_any_ui_or_capture_access():
    module = api()
    device = Device(module)
    with pytest.raises(module.TvNavigationError) as failure:
        device.navigator().navigate("request_resend")
    assert failure.value.code == "resend_not_authorized"
    assert device.observations == 0
    assert device.calls == []


def test_authorized_resend_is_one_press_and_old_sent_banner_never_proves_new_receipt():
    module = api()
    device = Device(module)
    navigator = device.navigator()
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("request_resend", resend_authorized=True)
    assert failure.value.code == "resend_unconfirmed"
    assert device.calls == ["TV:UP", "PHONE:BACK", "TV:BACK", "TV:RIGHT", "TV:OK"]
    assert device.resends == 1
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("request_resend", resend_authorized=True)
    assert failure.value.code == "navigation_held"
    assert device.resends == 1


def test_unknown_ack_never_replays_navigation_or_leaks_device_exception():
    module = api()
    device = Device(module)
    device.ack_lost = True
    navigator = device.navigator()
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("keypad")
    assert failure.value.code == "action_uncertain"
    assert "sensitive" not in str(failure.value)
    assert failure.value.__cause__ is None
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("keypad")
    assert failure.value.code == "navigation_held"
    assert device.calls == ["TV:UP"]


@pytest.mark.parametrize("changes,code", [
    ({"source_session": "different-source"}, "wrong_context"),
    ({"challenge": "different-order"}, "wrong_context"),
    ({"captured_at": 1.0}, "stale_observation"),
    ({"captured_at": 11.0}, "stale_observation"),
    ({"captured_at": float("nan")}, "invalid_observation"),
    ({"captured_at": True}, "invalid_observation"),
    ({"sequence": True}, "invalid_observation"),
    ({"sequence": -1}, "invalid_observation"),
    ({"phone_keyboard": None}, "invalid_observation"),
    ({"tv_keyboard": None}, "invalid_observation"),
    ({"phone_keyboard": 0}, "invalid_observation"),
    ({"phone_keyboard": True}, "invalid_observation"),
    ({"tv_keyboard": True}, "invalid_observation"),
    ({"page": "profile"}, "otp_page_changed"),
    ({"page": "number"}, "otp_page_changed"),
    ({"focus": "unknown"}, "invalid_observation"),
    ({"focus": "keypad:-1"}, "invalid_observation"),
    ({"focus": "keypad:11"}, "invalid_observation"),
    ({"outcome": []}, "invalid_observation"),
    ({"outcome": "loading"}, "provider_busy"),
    ({"outcome": "updated"}, "otp_page_changed"),
])
def test_untrusted_stale_or_changed_observation_cannot_move_device(changes, code):
    module = api()
    device = Device(module)
    device.view_override = lambda view: replace(view, **changes)
    with pytest.raises(module.TvNavigationError) as failure:
        device.navigator().navigate("keypad")
    assert failure.value.code == code
    assert device.calls == []


def test_explicit_expiry_is_not_corrected_on_an_old_challenge():
    module = api()
    device = Device(module)
    device.outcome = "otp_expired"
    with pytest.raises(module.TvNavigationError) as failure:
        device.navigator().navigate("keypad")
    assert failure.value.code == "otp_expired"
    assert device.calls == []


def test_unchanged_focus_after_a_back_press_is_held_not_pressed_repeatedly():
    module = api()
    device = Device(module, "input")
    device.phone = True
    device.tv = True
    device.freeze = True
    with pytest.raises(module.TvNavigationError) as failure:
        device.navigator().navigate("keypad")
    assert failure.value.code == "focus_unchanged"
    assert device.calls == ["PHONE:BACK"]


def test_repeated_frame_after_input_holds_without_a_second_back():
    module = api()
    device = Device(module)
    device.view_override = lambda view: replace(view, sequence=1)
    navigator = device.navigator()
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("keypad")
    assert failure.value.code == "stale_observation"
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("keypad")
    assert failure.value.code == "navigation_held"
    assert device.calls == ["TV:UP"]


def test_cancellation_or_lost_order_guard_is_checked_between_actions():
    module = api()
    device = Device(module)
    def guard():
        if device.calls:
            raise PermissionError("private order details must not escape")
    device.guard_override = guard
    with pytest.raises(module.TvNavigationError) as failure:
        device.navigator().navigate("keypad")
    assert failure.value.code == "authorization_lost"
    assert device.calls == ["TV:UP"]
    assert "private" not in str(failure.value)


def test_navigation_has_a_finite_action_budget():
    module = api()
    device = Device(module)
    with pytest.raises(module.TvNavigationError) as failure:
        device.navigator(max_steps=1).navigate("keypad")
    assert failure.value.code == "step_budget_exhausted"
    assert device.calls == ["TV:UP"]


def test_slow_authorization_cannot_make_an_old_frame_safe_to_act_on():
    module = api()
    device = Device(module)
    count = [0]
    def guard():
        count[0] += 1
        if count[0] == 3:  # authorization immediately before the first input
            device.now += 3.0
    device.guard_override = guard
    with pytest.raises(module.TvNavigationError) as failure:
        device.navigator().navigate("keypad")
    assert failure.value.code == "stale_observation"
    assert device.calls == []


def test_malformed_post_input_observation_holds_before_another_action():
    module = api()
    device = Device(module)
    device.view_override = lambda view: replace(view, outcome=[]) if device.calls else view
    navigator = device.navigator()
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("keypad")
    assert failure.value.code == "invalid_observation"
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("keypad")
    assert failure.value.code == "navigation_held"
    assert device.calls == ["TV:UP"]


def test_post_action_frame_must_be_captured_after_the_action_finished():
    module = api()
    device = Device(module)
    original_remote = device.remote
    def slow_remote(key):
        original_remote(key)
        device.now += 0.5
    device.remote = slow_remote
    device.view_override = lambda view: replace(view, captured_at=view.captured_at - 0.4) if device.calls else view
    navigator = device.navigator()
    with pytest.raises(module.TvNavigationError) as failure:
        navigator.navigate("keypad")
    assert failure.value.code == "stale_observation"
    assert device.calls == ["TV:UP"]
    with pytest.raises(module.TvNavigationError, match="navigation_held"):
        navigator.navigate("keypad")


def test_equal_capture_timestamp_is_not_a_new_observation_even_if_sequence_increases():
    module = api()
    device = Device(module)
    first_time = [None]
    def same_time(view):
        if first_time[0] is None:
            first_time[0] = view.captured_at
        return replace(view, captured_at=first_time[0])
    device.view_override = same_time
    with pytest.raises(module.TvNavigationError, match="stale_observation"):
        device.navigator().navigate("keypad")
    assert device.calls == ["TV:UP"]


def test_observation_repr_does_not_publish_source_or_order_identifiers():
    device = Device(api())
    representation = repr(device.observe())
    assert "capture-test" not in representation
    assert "synthetic-challenge" not in representation
