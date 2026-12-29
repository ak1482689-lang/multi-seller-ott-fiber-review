"""Offline last-moment app guard at the real existing ADB tap boundary."""
from types import SimpleNamespace
from unittest.mock import patch

import pytest

with patch("dotenv.load_dotenv", return_value=False):
    from workers.jio_stb_worker import (
        JIOHOME_PACKAGE,
        AdbDevice,
        JioWorker,
        WorkerError,
    )


@pytest.fixture
def device(monkeypatch):
    events = []
    value = AdbDevice(SimpleNamespace(step_delay_ms=0))

    def shell(*args, **kwargs):
        events.append(args)
        if args == ("wm", "size"):
            return "Physical size: 540x1200"
        return ""

    def foreground(package):
        events.append(("foreground", package))

    value.shell = shell
    value.require_foreground = foreground
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", lambda value: events.append(("sleep", value)))
    return value, events


def test_reference_dispatch_checks_app_only_after_size_and_foreground_preparation(device):
    value, events = device

    def guard():
        events.append(("app_verified",))
        return True

    value.tap_reference(540, 1200, expected_package=JIOHOME_PACKAGE, before_dispatch=guard)

    assert events == [("wm", "size"), ("foreground", "com.jio.home"),
                      ("app_verified",), ("input", "tap", "270", "600")]


def test_remote_ok_keeps_guard_until_actual_scaled_input(device):
    value, events = device

    def guard():
        events.append(("app_verified",))
        return True

    value.remote_key("OK", expected_package=JIOHOME_PACKAGE, delay_ms=62, before_dispatch=guard)

    assert events == [("wm", "size"), ("foreground", "com.jio.home"),
                      ("app_verified",), ("input", "tap", "270", "948"), ("sleep", 0.062)]


def test_worker_tv_key_does_not_run_guard_before_device_preparation(device):
    value, events = device
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(tv_key_delay_ms=62)
    worker.device = value

    def guard():
        events.append(("app_verified",))
        return True

    worker._tv_key("OK", before_dispatch=guard)

    assert events == [("wm", "size"), ("foreground", "com.jio.home"),
                      ("app_verified",), ("input", "tap", "270", "948"), ("sleep", 0.062)]


@pytest.mark.parametrize("decision", [False, None, 0, 1, "approved", object()])
def test_only_literal_true_can_authorize_a_guarded_tap(device, decision):
    value, events = device

    with pytest.raises(WorkerError) as caught:
        value.tap(10, 20, expected_package=JIOHOME_PACKAGE, before_dispatch=lambda: decision)

    assert caught.value.code == "app_action_unverified"
    assert events == [("foreground", "com.jio.home")]


def test_app_identity_changed_during_foreground_preparation_prevents_tap(device):
    value, events = device
    state = {"app": "sonyliv"}

    def foreground(package):
        events.append(("foreground", package))
        state["app"] = "zee5"

    value.require_foreground = foreground
    with pytest.raises(WorkerError) as caught:
        value.remote_key("OK", expected_package=JIOHOME_PACKAGE,
                         before_dispatch=lambda: state["app"] == "sonyliv")

    assert caught.value.code == "app_action_unverified"
    assert events == [("wm", "size"), ("foreground", "com.jio.home")]


def test_private_guard_exception_never_becomes_public_worker_error(device):
    value, events = device

    def guard():
        raise RuntimeError("synthetic-private-app-context")

    with pytest.raises(WorkerError) as caught:
        value.tap(10, 20, before_dispatch=guard)

    assert caught.value.code == "app_action_unverified"
    assert "synthetic-private" not in str(caught.value)
    assert caught.value.__suppress_context__ is True
    assert events == []


@pytest.mark.parametrize("guard", [False, 1, "guard"])
def test_invalid_guard_rejects_before_any_foreground_or_input(device, guard):
    value, events = device

    with pytest.raises(WorkerError) as caught:
        value.tap(10, 20, expected_package=JIOHOME_PACKAGE, before_dispatch=guard)

    assert caught.value.code == "app_action_unverified"
    assert events == []


def test_guarded_wait_cannot_silently_discard_app_guard(device):
    value, events = device

    with pytest.raises(WorkerError) as caught:
        value.remote_key("WAIT:12", before_dispatch=lambda: True)

    assert caught.value.code == "app_action_unverified"
    assert events == []


def test_foreground_failure_blocks_guard_and_input(device):
    value, events = device

    def foreground(_package):
        raise WorkerError("wrong_foreground", "Synthetic foreground mismatch")

    def guard():
        events.append(("unexpected_guard",))
        return True

    value.require_foreground = foreground
    with pytest.raises(WorkerError) as caught:
        value.tap(10, 20, expected_package=JIOHOME_PACKAGE, before_dispatch=guard)

    assert caught.value.code == "wrong_foreground"
    assert events == []


def test_interrupted_app_check_does_not_tap_or_retry(device):
    value, events = device

    def guard():
        events.append(("interrupted",))
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        value.tap(10, 20, before_dispatch=guard)

    assert events == [("interrupted",)]


def test_unguarded_remote_preserves_existing_dispatch_and_pacing(device):
    value, events = device

    value.remote_key("OK", expected_package=JIOHOME_PACKAGE, delay_ms=62)

    assert events == [("wm", "size"), ("foreground", "com.jio.home"),
                      ("input", "tap", "270", "948"), ("sleep", 0.062)]
