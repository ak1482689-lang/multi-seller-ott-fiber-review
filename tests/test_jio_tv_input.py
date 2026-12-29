"""Synthetic typing transport; no phone, provider, database or real credentials."""
from importlib import import_module
from pathlib import Path
import re

import pytest


POINTS = {"LEFT": (100, 300), "RIGHT": (300, 300), "OK": (200, 300)}


def api():
    return import_module("workers.jio_tv_input")


def test_compiler_preserves_mixed_key_order_without_embedding_digit_text():
    plan = api().compile_key_batch(("RIGHT", "OK", "LEFT", "OK"), POINTS)
    assert plan.tap_count == 4 and plan.programmed_ms == 180
    assert re.findall(r"Tap\((\d+),(\d+),(\d+)\)", plan.script) == [
        ("300", "300", "35"), ("200", "300", "35"),
        ("100", "300", "35"), ("200", "300", "35"),
    ]
    assert "count= 16\n" in plan.script
    assert plan.script.count("UserWait(10)") == 4
    assert "Tap(" not in repr(plan)


@pytest.mark.parametrize("keys", [(), ("DOWN",), ("BACK",), ("HOME",), ("WAIT:1",),
                                   ("right",), (True,), "RIGHT", ("OK",) * 121])
def test_compiler_rejects_empty_overlong_or_nontyping_commands(keys):
    with pytest.raises(api().TvInputError, match="tv_input_invalid"):
        api().compile_key_batch(keys, POINTS)


@pytest.mark.parametrize("points", [{}, {**POINTS, "OK": (True, 300)},
    {**POINTS, "OK": (-1, 300)}, {**POINTS, "OK": (200, 5001)},
    {**POINTS, "OK": POINTS["LEFT"]}, {**POINTS, "OK": (200.0, 300)},
    {**POINTS, "OK": (200,)}, {**POINTS, "DOWN": (200, 400)}])
def test_compiler_requires_three_distinct_bounded_integer_control_points(points):
    with pytest.raises(api().TvInputError, match="tv_input_invalid"):
        api().compile_key_batch(("OK",), points)


class Device:
    """External phone fake consumes the real generated script and updates a TV."""
    def __init__(self):
        self.script = None
        self.local_path = None
        self.removed = []
        self.executions = 0
        self.cursor = 0
        self.entry = ""
        self.after_push = lambda: None
        self.result = None
        self.fail = False
        self.bad_context = False
        self.limit = None
        self.private_directory = None
        self.require_private_upload = False
        self.cleanup_failed = False
        self.before_execute = lambda: None

    def require_unlocked(self):
        if self.bad_context:
            raise RuntimeError("private-device-error")

    def _require_remote_context(self, package):
        assert package == "com.jio.home"
        self.require_unlocked()

    def run(self, *args, timeout):
        assert args[0] == "push"
        if self.require_private_upload:
            assert self.private_directory is not None
            assert args[2] == self.private_directory + "/input.txt"
        self.local_path = Path(args[1])
        self.script = self.local_path.read_text(encoding="ascii")
        self.after_push()
        return ""

    def shell(self, *args, timeout):
        if args[:3] == ("command", "-v", "monkey"):
            return "/system/bin/monkey"
        if args[:3] == ("toybox", "timeout", "--help"):
            return "usage: timeout [-s SIGNAL] DURATION COMMAND"
        if args[0] == "chmod":
            assert args[1] == "600"
            return ""
        if args[:3] == ("mkdir", "-m", "700"):
            self.private_directory = args[3]
            return ""
        if args[0] == "rmdir":
            assert args[1] == self.private_directory
            self.private_directory = None
            return ""
        if args[:2] == ("rm", "-f"):
            if self.cleanup_failed:
                raise RuntimeError("private-cleanup-error")
            self.removed.append(args[2])
            return ""
        assert args[:4] == ("toybox", "timeout", "-s", "KILL")
        self.executions += 1
        self.limit = int(args[4])
        self.before_execute()
        if self.fail:
            raise TimeoutError("private-device-error")
        taps = re.findall(r"Tap\((\d+),(\d+),35\)", self.script)
        for x, y in taps:
            point = int(x), int(y)
            if point == POINTS["RIGHT"]:
                self.cursor += 1
            elif point == POINTS["LEFT"]:
                self.cursor -= 1
            elif point == POINTS["OK"]:
                self.entry += str(self.cursor) if self.cursor != 10 else "0"
            else:
                raise AssertionError("Unexpected tap")
        return self.result if self.result is not None else (
            f"Events injected: {len(taps) * 4}\n"
            ":Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n// Monkey finished")


class Clock:
    def __init__(self):
        self.now = 100.0
        self.waits = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.waits.append(seconds)
        self.now += seconds


def transport(device, guard=lambda: None, clock=None):
    clock = clock or Clock()
    return api().TvKeyTransport(device, guard=guard, clock=clock, sleep=clock.sleep), clock


def test_real_planner_and_transport_type_exact_sequence_once_and_delete_temp_files():
    from workers.jio_tv_keypad import plan_digits
    device = Device()
    runner, clock = transport(device)
    result = runner.send(plan_digits("321").keys, POINTS)
    assert device.entry == "321" and device.cursor == 1 and device.executions == 1
    assert result.tap_count == 8 and result.acknowledged is True
    assert result.completed_at == 100.0
    assert clock.waits == []
    assert not device.local_path.exists() and len(device.removed) == 1


def test_guard_revoked_during_upload_cannot_execute_any_script():
    device = Device()
    revoked = False
    def guard():
        if revoked:
            raise RuntimeError("private-order-error")
    def revoke():
        nonlocal revoked
        revoked = True
    device.after_push = revoke
    runner, clock = transport(device, guard)
    with pytest.raises(api().TvInputError, match="tv_input_blocked") as error:
        runner.send(("RIGHT", "OK"), POINTS)
    assert "private" not in str(error.value)
    assert device.executions == 0 and clock.waits == []
    assert not device.local_path.exists() and len(device.removed) == 1


def test_dispatch_hook_checks_after_upload_before_monkey_and_never_after_typing():
    device = Device()
    runner, clock = transport(device)
    seen = []
    def check():
        assert device.script is not None and device.private_directory is not None
        seen.append(device.executions)
    runner.send(("RIGHT", "OK"), POINTS, before_dispatch=check)
    assert seen == [0] and device.entry == "1" and device.executions == 1


@pytest.mark.parametrize("decision", [False, 0, 1, "ok"])
def test_unconfirmed_dispatch_hook_stops_before_physical_input(decision):
    device = Device()
    runner, clock = transport(device)
    with pytest.raises(api().TvInputError):
        runner.send(("RIGHT", "OK"), POINTS, before_dispatch=lambda: decision)
    assert device.executions == 0 and device.entry == ""


@pytest.mark.parametrize("ack", ["", "Events injected: 4\n// Monkey finished",
    "Events injected: 8\n:Dropped: keys=0 pointers=1 trackballs=0 flips=0 rotations=0\n// Monkey finished",
    "Events injected: 8\n:Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n// Monkey finished\n** Error",
    "Events injected: 4\nEvents injected: 8\n:Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n// Monkey finished"])
def test_uncertain_ack_never_replays_input_and_keeps_the_fence_until_device_bound(ack):
    device = Device()
    device.result = ack
    runner, clock = transport(device)
    with pytest.raises(api().TvInputError, match="tv_input_uncertain"):
        runner.send(("RIGHT", "OK"), POINTS)
    assert device.executions == 1 and device.entry == "1"
    assert clock.now >= 100 + device.limit + 2
    with pytest.raises(api().TvInputError, match="tv_input_held"):
        runner.send(("RIGHT", "OK"), POINTS)
    assert device.executions == 1 and device.entry == "1"
    assert not device.local_path.exists() and len(device.removed) == 1


def test_timeout_is_sanitized_and_never_falls_back_to_individual_taps():
    device = Device()
    device.fail = True
    runner, clock = transport(device)
    with pytest.raises(api().TvInputError, match="tv_input_uncertain") as error:
        runner.send(("OK",), POINTS)
    assert "private" not in str(error.value)
    assert device.executions == 1 and clock.now >= 100 + device.limit + 2
    with pytest.raises(api().TvInputError, match="tv_input_held"):
        runner.send(("OK",), POINTS)
    assert device.executions == 1


def test_missing_foreground_context_blocks_without_any_phone_execution():
    device = Device()
    device.bad_context = True
    runner, _ = transport(device)
    with pytest.raises(api().TvInputError, match="tv_input_blocked"):
        runner.send(("OK",), POINTS)
    assert device.executions == 0 and device.script is None


def test_action_script_is_private_on_phone_before_upload_not_only_after_chmod():
    device = Device()
    device.require_private_upload = True
    runner, _ = transport(device)
    runner.send(("OK",), POINTS)
    assert device.executions == 1 and device.private_directory is None


@pytest.mark.parametrize("decision", [False, 1, 0, "yes"])
def test_nonexplicit_guard_decision_blocks_before_upload(decision):
    device = Device()
    runner, _ = transport(device, lambda: decision)
    with pytest.raises(api().TvInputError, match="tv_input_blocked"):
        runner.send(("OK",), POINTS)
    assert device.script is None and device.executions == 0


def test_cleanup_failure_holds_completed_input_instead_of_repeating_it():
    device = Device()
    device.cleanup_failed = True
    runner, _ = transport(device)
    with pytest.raises(api().TvInputError, match="tv_input_cleanup_pending") as error:
        runner.send(("RIGHT", "OK"), POINTS)
    assert "private" not in str(error.value)
    assert device.entry == "1" and device.executions == 1
    with pytest.raises(api().TvInputError, match="tv_input_held"):
        runner.send(("RIGHT", "OK"), POINTS)
    assert device.executions == 1


def test_overlapping_send_on_same_transport_cannot_interleave_keypad_sequences():
    device = Device()
    runner, _ = transport(device)
    def overlap():
        with pytest.raises(api().TvInputError, match="tv_input_busy"):
            runner.send(("RIGHT", "OK"), POINTS)
    device.after_push = overlap
    runner.send(("RIGHT", "OK"), POINTS)
    assert device.entry == "1" and device.executions == 1


def test_delayed_device_launch_cannot_consume_the_uncertain_fence_deadline():
    device, clock = Device(), Clock()
    device.fail = True
    device.before_execute = lambda: setattr(clock, "now", clock.now + 4)
    runner, _ = transport(device, clock=clock)
    with pytest.raises(api().TvInputError, match="tv_input_uncertain"):
        runner.send(("OK",), POINTS)
    # Dispatch failed at104; a5s runner could start just before that failure.
    # Keep its whole bound plus2s margin, not just the107 pre-dispatch deadline.
    assert clock.now >= 111
    assert device.executions == 1


@pytest.mark.parametrize("interrupt", [SystemExit, KeyboardInterrupt])
def test_drain_interruption_is_deferred_until_the_device_cannot_still_be_typing(interrupt):
    class InterruptedClock(Clock):
        def sleep(self, seconds):
            if not self.waits:
                self.waits.append(seconds)
                raise interrupt()
            super().sleep(seconds)
    device, clock = Device(), InterruptedClock()
    device.fail = True
    runner, _ = transport(device, clock=clock)
    with pytest.raises(interrupt):
        runner.send(("OK",), POINTS)
    assert clock.now >= 107 and device.executions == 1
    with pytest.raises(api().TvInputError, match="tv_input_held"):
        runner.send(("OK",), POINTS)
    assert device.executions == 1
