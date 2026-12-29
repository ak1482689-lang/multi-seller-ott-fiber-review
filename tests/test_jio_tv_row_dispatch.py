"""Offline ownership races through the real finite-row/tap transport."""

import asyncio
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import patch

import pytest


class RowRig:
    def __init__(self, api):
        self.api = api
        self.now = 100.0
        self.events = []
        self.owned = True
        self.receipt = True
        self.revoke = None
        self.foregrounds = 0
        self.push_error = None
        self.native_error = None
        self.bad_ack = False
        self.revoke_after_launch = False
        self.interrupt_drain = False
        self.expected_count = 3
        self.device = api.AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="SYNTHETIC"))
        self.device._remote_script_support_ready = True
        self.device.screen_size = self.size
        self.device.require_foreground = self.foreground
        self.device.soft_keyboard_visible = lambda: False
        self.device.run = self.push
        self.device.shell = self.shell

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.events.append(("sleep", seconds))
        if self.interrupt_drain and seconds > 1:
            self.interrupt_drain = False
            self.now += 0.5
            raise KeyboardInterrupt()
        self.now += seconds

    def size(self):
        self.events.append(("size",))
        self.now += 0.2
        if self.revoke == "size":
            self.owned = False
        return (1080, 2400)

    def foreground(self, package):
        assert package == "com.jio.home"
        self.foregrounds += 1
        self.events.append(("foreground", self.foregrounds))
        self.now += 0.2
        if self.revoke == f"foreground:{self.foregrounds}":
            self.owned = False

    def push(self, *args, timeout):
        assert args[0] == "push" and timeout == 15
        self.events.append(("push",))
        self.now += 0.4
        if self.revoke == "push":
            self.owned = False
        if self.push_error is not None:
            raise self.push_error
        return ""

    def shell(self, *args, timeout=30):
        if args[:2] == ("input", "tap"):
            self.events.append(("tap", int(args[2]), int(args[3])))
            return ""
        if args[:2] == ("rm", "-f"):
            self.events.append(("remove",))
            return ""
        assert args[:4] == ("toybox", "timeout", "-s", "KILL"), args
        self.events.append(("launch", self.now, int(args[4])))
        if self.revoke_after_launch:
            self.owned = False
        if self.native_error is not None:
            self.now += 0.25
            raise self.native_error
        count = 1 if self.bad_ack else self.expected_count
        return (f"Events injected: {count * 4}\n"
                ":Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n"
                "// Monkey finished")

    def guard(self):
        self.events.append(("guard", self.owned))
        if isinstance(self.receipt, BaseException):
            raise self.receipt
        return self.receipt if self.owned else False

    def run(self, key="DOWN", count=3, delay=10, **kwargs):
        self.device.remote_repeat(key, count, expected_package="com.jio.home",
                                  delay_ms=delay, before_dispatch=self.guard, **kwargs)

    def inputs(self):
        return [event for event in self.events if event[0] in {"launch", "tap"}]


@pytest.fixture
def rig(monkeypatch):
    with patch("dotenv.load_dotenv", return_value=False):
        api = import_module("workers.jio_stb_worker")
    value = RowRig(api)
    monkeypatch.setattr(api, "time", value)
    return value


def test_guard_runs_after_upload_and_last_context_before_one_native_launch(rig):
    # Catches checking ownership only before size/probe/upload/context work.
    rig.run()
    assert [event[0] for event in rig.events] == [
        "size", "foreground", "push", "foreground", "guard", "launch", "remove", "foreground",
    ]
    assert rig.inputs() == [("launch", pytest.approx(101.0), 5)]


@pytest.mark.parametrize("revoke", ["size", "push", "foreground:2"])
def test_ownership_changed_during_preparation_never_launches_or_falls_back(rig, revoke):
    # Catches continuing with the callback's stale pre-preparation receipt.
    rig.revoke = revoke
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()
    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == []
    assert rig.events[-2:] == [("guard", False), ("remove",)]


@pytest.mark.parametrize("receipt", [False, None, 1, "yes", RuntimeError("PRIVATE-OWNER")])
def test_refused_or_failed_dispatch_guard_is_not_prelaunch_fallback(rig, receipt):
    # Catches truthiness authorization, leaking callback text, or broad fallback.
    rig.receipt = receipt
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()
    assert caught.value.code == "app_action_unverified"
    assert "PRIVATE" not in str(caught.value)
    assert rig.inputs() == []
    assert len([event for event in rig.events if event[0] == "guard"]) == 1


def test_noncallable_row_guard_rejects_before_any_preparation(rig):
    # Catches entering device preparation before validating the optional port.
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.device.remote_repeat("DOWN", 3, expected_package="com.jio.home",
                                 delay_ms=10, before_dispatch=True)
    assert caught.value.code == "app_action_unverified"
    assert rig.events == []


@pytest.mark.parametrize("fallback", ["unsupported", "push-failed"])
def test_prelaunch_fallback_guards_each_real_tap_after_foreground(rig, fallback):
    # Catches one pre-loop check allowing later taps after job cancellation.
    if fallback == "unsupported":
        rig.device._remote_script_support_ready = False
    else:
        rig.push_error = rig.api.WorkerError("adb_command_failed", "synthetic upload")
    rig.revoke = "foreground:4"  # before second fallback tap, AFTER its preparation
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()
    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == [("tap", 540, 2134)]
    for index, event in enumerate(rig.events):
        if event[0] == "tap":
            assert rig.events[index - 2:index] == [("foreground", 3), ("guard", True)]
    assert rig.events[-1] == ("guard", False)


def test_next_native_chunk_rechecks_owner_instead_of_replaying_or_continuing(rig):
    # Catches carrying a first chunk's grant into another native launch.
    rig.expected_count = 7
    rig.revoke_after_launch = True
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(count=8, delay=1000)
    assert caught.value.code == "app_action_unverified"
    assert len(rig.inputs()) == 1 and rig.inputs()[0][0] == "launch"
    assert [event for event in rig.events if event[0] == "guard"] == [
        ("guard", True), ("guard", False),
    ]


def test_guarded_partial_up_holds_without_legacy_idempotent_replay(rig):
    # Catches applying old hard-top UP fallback to a once-only scoped phase.
    rig.bad_ack = True
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(key="UP")
    assert caught.value.code == "remote_rows_uncertain"
    assert len(rig.inputs()) == 1 and rig.inputs()[0][0] == "launch"


@pytest.mark.parametrize("error", [
    "transport", asyncio.CancelledError(), KeyboardInterrupt(), SystemExit(2), OSError("PRIVATE-TRANSPORT"),
])
def test_uncertain_guarded_native_runner_drains_to_bound_without_more_input(rig, error):
    # Catches releasing a retained physical resource while a native script can run.
    original = rig.api.WorkerError("adb_timeout", "PRIVATE-TRANSPORT") if error == "transport" else error
    rig.native_error = original
    expected = rig.api.WorkerError if isinstance(original, (rig.api.WorkerError, OSError)) else type(original)
    with pytest.raises(expected) as caught:
        rig.run()
    if expected is rig.api.WorkerError:
        assert caught.value.code == "remote_rows_uncertain"
        assert "PRIVATE" not in str(caught.value)
    launch = rig.inputs()[0]
    assert rig.now >= launch[1] + launch[2] + 2
    assert len(rig.inputs()) == 1
    assert not any(event[0] == "foreground" for event in rig.events[rig.events.index(launch) + 1:])


def test_repeated_control_interrupt_during_guard_drain_does_not_release_early(rig):
    # Catches a second interrupt escaping the mandatory finite resource drain.
    rig.native_error = asyncio.CancelledError()
    rig.interrupt_drain = True
    with pytest.raises(asyncio.CancelledError):
        rig.run()
    launch = rig.inputs()[0]
    assert rig.now >= launch[1] + launch[2] + 2
    assert len(rig.inputs()) == 1


def test_guard_cancellation_before_launch_needs_no_native_drain_or_fallback(rig):
    # Catches converting an undispatched cancellation into input or retry.
    rig.receipt = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        rig.run()
    assert rig.inputs() == []
    assert not any(event[0] == "sleep" for event in rig.events)


def test_real_worker_row_adapter_cannot_drop_dispatch_guard(rig):
    # Catches a guard accepted by worker but omitted at the actual transport.
    worker = object.__new__(rig.api.JioWorker)
    worker.config = SimpleNamespace(row_step_delay_ms=10)
    worker.device = rig.device
    rig.revoke = "push"
    with pytest.raises(rig.api.WorkerError) as caught:
        worker._remote_rows("DOWN", 3, before_dispatch=rig.guard)
    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == []
