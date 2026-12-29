"""Offline app-stage authorization through the real worker/ADB tap chain."""

from importlib import import_module
from types import SimpleNamespace
from unittest.mock import patch

import pytest

# These expectations are independent of the worker's coordinate/step tables.
POINT_KEYS = {
    (145, 398): "BACK", (540, 398): "HOME", (880, 398): "APPS",
    (540, 1660): "UP", (780, 1897): "RIGHT", (540, 1897): "OK",
    (540, 2134): "DOWN", (300, 1897): "LEFT",
}


class AppRig:
    """Finite external effects; no worker, remote-key, or tap method is replaced."""

    def __init__(self, api):
        self.api = api
        self.now = 100.0
        self.events = []
        self.gates = []
        self.sleeps = []
        self.movement_end = None
        self.pending_key = None
        self.receipt = True
        self.deny_action = None
        self.callback_error = None
        self.worker = object.__new__(api.JioWorker)
        self.worker.config = SimpleNamespace(
            device_id="synthetic-device", stb_clear_data_enabled=True,
            stb_hotstar_post_clear_enabled=False,
            live_profile_ack=api.VERIFIED_STB_PROFILE,
            settings_sequence=("HOME", "LEFT", "LEFT", "LEFT", "RIGHT", "RIGHT", "RIGHT", "OK"),
            list_normalize_up_count=30, row_step_delay_ms=10,
            tv_key_delay_ms=62, step_delay_ms=800,
            app_down_count=lambda target: {
                "jiohotstar": 8, "hoichoi": 6, "sonyliv": 22, "zee5": 27,
            }[target],
        )
        self.worker._app_list_ready_until_monotonic = float("inf")
        self.worker._durable_app_list_loaded = False
        device = self.worker.device = api.AdbDevice(self.worker.config)
        # Device preparation/context and finite row traversal are external
        # boundaries. The sensitive path stays _tv_key -> remote_key ->
        # tap_reference -> tap -> shell, including its real delay behavior.
        device.require_unlocked = lambda: self.events.append(("unlocked",))
        device.require_foreground = self.foreground
        device.screen_size = self.screen_size
        device.remote_repeat = self.rows
        device.shell = self.shell
        self.worker._ensure_jio_remote_ready = lambda: self.events.append(("remote-ready",))

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        assert 0 <= seconds <= 12
        self.events.append(("sleep", seconds))
        self.sleeps.append(seconds)
        self.now += seconds
        if self.pending_key in {"UP", "DOWN"}:
            self.movement_end = self.now
        self.pending_key = None

    def foreground(self, package):
        assert package == "com.jio.home"
        self.now += 0.17
        self.events.append(("foreground", package))

    def screen_size(self):
        self.now += 0.13
        self.events.append(("size",))
        return (1080, 2400)

    def rows(self, key, count, *, expected_package, delay_ms):
        assert (expected_package, delay_ms) == ("com.jio.home", 10)
        assert (key, count) in {("UP", 120), ("DOWN", 8), ("DOWN", 6), ("DOWN", 22), ("DOWN", 27)}
        assert self.worker._app_list_ready_until_monotonic == 0.0
        self.now += 0.3
        self.movement_end = self.now
        self.events.append(("rows", key, count))

    def shell(self, *args, timeout=30):
        if args == ("svc", "bluetooth", "enable"):
            self.events.append(("bluetooth",))
            return ""
        if args in {("command", "-v", "monkey"), ("toybox", "timeout", "--help")}:
            # Real experimental prelaunch may probe support in the legacy
            # route. It must not even probe when an app-action gate is used.
            self.events.append(("native-probe", args))
            return ""
        assert len(args) == 4 and args[:2] == ("input", "tap"), args
        key = POINT_KEYS[(int(args[2]), int(args[3]))]
        self.events.append(("key", key))
        self.now += 0.11
        self.pending_key = key
        return ""

    def ownership(self):
        self.events.append(("ownership", self.now))
        self.now += 0.19

    def gate(self, *, target_app, action, after):
        self.events.append(("gate", action))
        self.gates.append((target_app, action, after, self.movement_end, self.now))
        if self.callback_error is not None:
            raise self.callback_error
        return False if action == self.deny_action else self.receipt

    def activate(self):
        self.events.append(("activation",))

    def run(self, target="sonyliv", *, clear=True, opened=True, gated=True):
        options = {"before_app_action": self.gate} if gated else {}
        self.worker.clear_and_open_app(
            target, clear_data=clear, open_app=opened,
            before_sensitive_step=self.ownership, on_activation_step=self.activate,
            **options,
        )

    def inputs(self):
        return [event[1] for event in self.events if event[0] == "key"]

    def dispatch_trace(self):
        return ["gate:" + event[1] if event[0] == "gate" else event[1] if event[0] == "key" else "activation"
                for event in self.events if event[0] in {"gate", "key", "activation"}]


@pytest.fixture
def make_rig(monkeypatch):
    # Import does not consult local .env / .env.worker secret files.
    with patch("dotenv.load_dotenv", return_value=False):
        api = import_module("workers.jio_stb_worker")

    def make():
        rig = AppRig(api)
        monkeypatch.setattr(api, "time", rig)
        return rig

    return make


@pytest.mark.parametrize("target, rows, tail, waits", [
    ("jiohotstar", 8, ["OK", "OK", "BACK", "BACK", "BACK"], [2.0, 0.75, 0.816, 12.0, 5.0, 5.0]),
    ("hoichoi", 6, ["BACK", "UP", "OK", "BACK"], [2.0, 0.75, 0.816, 10.0]),
    ("sonyliv", 22, ["BACK", "BACK", "OK", "BACK"], [2.0, 0.75, 0.816, 10.0]),
    ("zee5", 27, ["OK", "DOWN", "DOWN", "OK", "BACK", "UP", "OK", "BACK"], [2.0, 0.75, 0.816, 10.0, 5.0]),
])
def test_all_apps_gate_each_sensitive_ok_once_without_changing_rows_or_exit(make_rig, target, rows, tail, waits):
    # Catches missing/reordered/duplicated gates, changed coordinates, offsets,
    # waits, sensitive taps, or an activation receipt preceding Open.
    rig = make_rig()
    rig.run(target)

    assert [event for event in rig.events if event[0] == "rows"] == [("rows", "UP", 120), ("rows", "DOWN", rows)]
    assert rig.dispatch_trace() == [
        "gate:select_target", "OK", "DOWN", "gate:clear_data", "OK",
        "UP", "gate:confirm_clear", "OK", "UP", "gate:open", "OK", "activation", *tail,
    ]
    assert [gate[:2] for gate in rig.gates] == [
        (target, "select_target"), (target, "clear_data"), (target, "confirm_clear"), (target, "open"),
    ]
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == waits


def test_watermark_is_after_movement_before_old_ownership_but_gate_is_after_phone_preparation(make_rig):
    # Catches capturing a stale pre-movement watermark, delaying capture until
    # after ownership, or invoking the gate before size/foreground preparation.
    rig = make_rig()
    rig.run()

    for _target, _action, after, movement_end, at_gate in rig.gates:
        assert type(after) is float
        assert after == movement_end
        assert after < at_gate
    gate_positions = [index for index, event in enumerate(rig.events) if event[0] == "gate"]
    for index in gate_positions:
        assert rig.events[index - 2:index] == [("size",), ("foreground", "com.jio.home")]
        assert rig.events[index + 1] == ("key", "OK")


@pytest.mark.parametrize("clear, opened, keys, actions, waits, activation_count", [
    (False, False, ["OK"], ["select_target"], [2.0], 0),
    (True, False, ["OK", "DOWN", "OK", "UP", "OK"], ["select_target", "clear_data", "confirm_clear"], [2.0, 0.75, 0.94], 0),
    (False, True, ["OK", "UP", "OK", "BACK", "BACK", "OK", "BACK"], ["select_target", "open"], [2.0, 10.0], 1),
])
def test_disabled_clear_or_open_does_not_invent_a_gate_tap_or_receipt(make_rig, clear, opened, keys, actions, waits, activation_count):
    # Catches accidentally clearing/opening an excluded stage or reporting
    # activation without an actual Open input.
    rig = make_rig()
    rig.run(clear=clear, opened=opened)

    assert rig.inputs() == keys
    assert [gate[1] for gate in rig.gates] == actions
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == waits
    assert rig.events.count(("activation",)) == activation_count


def test_hotstar_postclear_is_gated_only_after_return_and_each_focus_movement(make_rig):
    # Catches performing ordinary preclear, gating cleanup before app return,
    # or missing/duplicating either postclear sensitive OK.
    rig = make_rig()
    rig.worker.config.stb_hotstar_post_clear_enabled = True
    rig.run("jiohotstar")

    assert rig.dispatch_trace() == [
        "gate:select_target", "OK", "UP", "gate:open", "OK", "activation",
        "OK", "OK", "BACK", "BACK", "DOWN", "gate:post_clear_data", "OK",
        "UP", "gate:post_confirm_clear", "OK", "BACK",
    ]
    assert [gate[:2] for gate in rig.gates] == [
        ("jiohotstar", "select_target"), ("jiohotstar", "open"),
        ("jiohotstar", "post_clear_data"), ("jiohotstar", "post_confirm_clear"),
    ]
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == [2.0, 12.0, 5.0, 5.0, 0.75, 2.002]
    assert all(gate[2] == gate[3] < gate[4] for gate in rig.gates)


@pytest.mark.parametrize("denied, postclear, keys, actions, activation_count", [
    ("select_target", False, [], ["select_target"], 0),
    ("clear_data", False, ["OK", "DOWN"], ["select_target", "clear_data"], 0),
    ("confirm_clear", False, ["OK", "DOWN", "OK", "UP"], ["select_target", "clear_data", "confirm_clear"], 0),
    ("open", False, ["OK", "DOWN", "OK", "UP", "OK", "UP"], ["select_target", "clear_data", "confirm_clear", "open"], 0),
    ("post_clear_data", True, ["OK", "UP", "OK", "OK", "OK", "BACK", "BACK", "DOWN"], ["select_target", "open", "post_clear_data"], 1),
    ("post_confirm_clear", True, ["OK", "UP", "OK", "OK", "OK", "BACK", "BACK", "DOWN", "OK", "UP"], ["select_target", "open", "post_clear_data", "post_confirm_clear"], 1),
])
def test_denial_at_each_stage_stops_before_its_ok_and_all_later_input(make_rig, denied, postclear, keys, actions, activation_count):
    # Catches a replay/fallback, delayed denial, later cleanup input, or an
    # activation receipt issued after Open itself was refused.
    rig = make_rig()
    rig.worker.config.stb_hotstar_post_clear_enabled = postclear
    rig.deny_action = denied

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run("jiohotstar")

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == keys
    assert [gate[1] for gate in rig.gates] == actions
    assert rig.events[-1] == ("gate", denied)
    assert rig.events.count(("activation",)) == activation_count


@pytest.mark.parametrize("receipt", [False, None, 1, "yes"])
def test_only_literal_true_can_authorize_selection(make_rig, receipt):
    # Catches treating truthiness or integer equality as authorization.
    rig = make_rig()
    rig.receipt = receipt

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == []
    assert rig.events[-1] == ("gate", "select_target")
    assert ("activation",) not in rig.events


def test_private_callback_exception_is_sanitized_without_dispatch_or_receipt(make_rig):
    # Catches leaking a trusted caller's private exception or continuing input.
    rig = make_rig()
    rig.callback_error = RuntimeError("private-order-phone-proof")

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert "private-order-phone-proof" not in str(caught.value)
    assert rig.inputs() == []
    assert rig.events[-1] == ("gate", "select_target")
    assert ("activation",) not in rig.events


@pytest.mark.parametrize("invalid", [False, "private-not-a-callback"])
def test_invalid_app_hook_fails_before_any_device_preparation(make_rig, invalid):
    # Catches a falsy noncallable bypass or validation after external effects.
    rig = make_rig()

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.worker.clear_and_open_app("sonyliv", clear_data=True, open_app=True, before_app_action=invalid)

    assert caught.value.code == "app_action_unverified"
    assert "private" not in str(caught.value)
    assert rig.events == []


def test_app_hook_bypasses_experimental_batch_but_absent_hook_keeps_legacy_probe(make_rig):
    # Catches entering an unguarded experimental batch with the hook present,
    # or globally disabling the existing opt-in legacy experimental route.
    guarded = make_rig()
    guarded.worker.config.experimental_fast_mode = True
    guarded.run(clear=False, opened=False)
    assert guarded.dispatch_trace() == ["gate:select_target", "OK"]
    assert not [event for event in guarded.events if event[0] == "native-probe"]

    legacy = make_rig()
    legacy.worker.config.experimental_fast_mode = True
    legacy.run(clear=False, opened=False, gated=False)
    assert legacy.dispatch_trace() == ["OK"]
    assert [event for event in legacy.events if event[0] == "native-probe"] == [
        ("native-probe", ("command", "-v", "monkey")),
        ("native-probe", ("toybox", "timeout", "--help")),
    ]
    assert legacy.sleeps == guarded.sleeps == [0.062, 2.0]
