"""Opt-in, bounded TV prelaunch input; postlaunch pacing lives in the worker.

App Info gets a 2000ms render wait after selection. Clear/confirmation pacing
and postlaunch controls stay independent. Transport/rendering add wall time.
"""
from __future__ import annotations

import logging
import sys
import tempfile
import time
import uuid
from pathlib import Path

logger = logging.getLogger("jio_stb_worker")
TV_PRELAUNCH_TAP_MS = 35
TV_PRELAUNCH_BUDGET_MS = 3000
TV_APP_INFO_WAIT_MS = 2000
TV_PRELAUNCH_DEVICE_BOUND_SECONDS = 8
PHONE_CLEAR_DEVICE_BOUND_SECONDS = 5
TV_PRELAUNCH_FENCE_MARGIN_SECONDS = 2


def _worker_api():
    # The deployed worker is started as a file (__main__), not python -m.
    # Reimporting it would create a second WorkerError class that its own
    # except WorkerError clauses cannot catch.
    main = sys.modules.get("__main__")
    if (Path(getattr(main, "__file__", "")).name == "jio_stb_worker.py"
            and hasattr(main, "WorkerError")):
        return main
    from workers import jio_stb_worker
    return jio_stb_worker


def tv_prelaunch_steps(clear_before: bool, open_app: bool) -> tuple[tuple[str, int], ...]:
    """Only select App Info, optionally clear, and optionally select Open."""
    WorkerError = _worker_api().WorkerError

    if type(clear_before) is not bool or type(open_app) is not bool:
        raise WorkerError("invalid_remote_sequence", "Invalid TV prelaunch options")
    # App Info must render before the Clear Data row receives input.
    steps = [("OK", TV_APP_INFO_WAIT_MS)]
    if clear_before:
        # Direction changes stay quick; OK transitions need TV response time.
        steps.extend((("DOWN", 5), ("OK", 750), ("UP", 5), ("OK", 980)))
    if open_app:
        steps.extend((("UP", 5), ("OK", 10)))
    return tuple(steps)


def baseline_tv_prelaunch_waits(clear_before: bool, open_app: bool, key_delay_ms: int) -> tuple[float, float, float]:
    """Two-second App Info wait, retaining previous clear-transition pacing.

    Existing key delays are counted, not changed. ADB command execution and TV
    rendering remain extra wall time. These waits end before the Open receipt.
    """
    WorkerError = _worker_api().WorkerError
    if type(clear_before) is not bool or type(open_app) is not bool or type(key_delay_ms) is not int or key_delay_ms < 50:
        raise WorkerError("invalid_remote_sequence", "Invalid TV prelaunch timing")
    key_count = 1 + 4 * int(clear_before) + 2 * int(open_app)
    available = TV_PRELAUNCH_BUDGET_MS - key_count * key_delay_ms
    if clear_before:
        # Keep the old clear-confirmation/settle waits; only the App Info
        # rendering wait changes from one second to two.
        info, confirmation = TV_APP_INFO_WAIT_MS, 750
        cleared = available - 1000 - confirmation
        if cleared < 0:
            raise WorkerError("invalid_remote_sequence", "TV key pacing exceeds the three-second prelaunch budget")
    else:
        info, confirmation, cleared = TV_APP_INFO_WAIT_MS, 0, 0
        if available < 1000:
            raise WorkerError("invalid_remote_sequence", "TV key pacing exceeds the three-second prelaunch budget")
    return info / 1000, confirmation / 1000, cleared / 1000


def hotstar_post_clear_waits(key_delay_ms: int) -> tuple[float, float]:
    """Three-second clear budget when Hotstar has returned to App Info.

    This optional route is already on App Info: do not select the app again
    or add time to its unchanged launch/exit steps. Count the four key delays
    and reserve enough time for the confirmation before selecting Clear.
    """
    WorkerError = _worker_api().WorkerError
    if type(key_delay_ms) is not int or key_delay_ms < 50:
        raise WorkerError("invalid_remote_sequence", "Invalid Hotstar cleanup timing")
    confirmation = 750
    cleared = TV_PRELAUNCH_BUDGET_MS - 4 * key_delay_ms - confirmation
    if cleared < 750:
        raise WorkerError("invalid_remote_sequence", "TV key pacing exceeds the three-second cleanup budget")
    return confirmation / 1000, cleared / 1000


def tv_prelaunch_script(points, steps) -> str:
    """Reject any script that extends beyond the exact prelaunch patterns."""
    WorkerError = _worker_api().WorkerError

    try:
        normalized_steps = tuple(steps)
        normalized_points = tuple(points)
    except TypeError:
        raise WorkerError("invalid_remote_sequence", "Invalid TV prelaunch script") from None
    allowed = [tv_prelaunch_steps(clear, opened) for clear in (False, True) for opened in (False, True)]
    if (normalized_steps not in allowed
            or len(normalized_points) != len(normalized_steps)
            or any(not isinstance(point, (tuple, list)) or len(point) != 2
                   or any(type(value) is not int or not 0 <= value <= 5000 for value in point)
                   for point in normalized_points)):
        raise WorkerError("invalid_remote_sequence", "Unsafe TV prelaunch script")
    # Exact patterns above constrain keys, waits and action count. Reject bool
    # waits too: Python equality otherwise treats True as an integer value.
    if any(not isinstance(step, tuple) or len(step) != 2
           or type(step[0]) is not str or type(step[1]) is not int
           for step in normalized_steps):
        raise WorkerError("invalid_remote_sequence", "Unsafe TV prelaunch script")
    body = [f"Tap({x},{y},{TV_PRELAUNCH_TAP_MS})\nUserWait({wait_ms})"
            for (x, y), (_, wait_ms) in zip(normalized_points, normalized_steps)]
    return (f"type= user\ncount= {len(normalized_steps) * 4}\nspeed= 1.0\nstart data >>\n"
            + "\n".join(body) + "\n")


def run_tv_prelaunch(device, clear_before: bool, open_app: bool, before_input=None) -> bool:
    """Return False only before launch; never replay an uncertain native run."""
    api = _worker_api()
    JIOHOME_PACKAGE, REFERENCE_HEIGHT, REFERENCE_WIDTH = api.JIOHOME_PACKAGE, api.REFERENCE_HEIGHT, api.REFERENCE_WIDTH
    WorkerError = api.WorkerError

    steps = tv_prelaunch_steps(clear_before, open_app)
    width, height = device.screen_size()
    if type(width) is not int or type(height) is not int or width <= 0 or height <= 0:
        raise WorkerError("invalid_remote_sequence", "Invalid TV prelaunch screen size")
    points = []
    for key, _ in steps:
        x, y = device.REMOTE_COORDS[key]
        points.append((round(x * width / REFERENCE_WIDTH), round(y * height / REFERENCE_HEIGHT)))
    return _run_native_script(
        device, tv_prelaunch_script(points, steps), len(steps) * 4,
        expected_package=JIOHOME_PACKAGE, before_input=before_input,
        remote_context=True, error_code="tv_prelaunch_uncertain", prefix="tv_prelaunch",
    )


def run_fast_clear(device, centers, expected_package, before_input=None) -> bool:
    """Select-all/delete with no secret in the script; caller proves empty."""
    api = _worker_api()
    MYJIO_PACKAGE, WorkerError = api.MYJIO_PACKAGE, api.WorkerError

    if expected_package != MYJIO_PACKAGE:
        raise WorkerError("invalid_remote_sequence", "Experimental clearing requires MyJio")
    try:
        points = tuple(centers)
    except TypeError:
        raise WorkerError("otp_input_incomplete", "Invalid experimental clear coordinates") from None
    if not 1 <= len(points) <= 6 or any(
        not isinstance(point, (tuple, list)) or len(point) != 2
        or any(type(value) is not int or not 0 <= value <= 5000 for value in point)
        for point in points
    ):
        raise WorkerError("otp_input_incomplete", "Invalid experimental clear coordinates")
    # Monkey's DispatchKey arguments are downTime,eventTime,action,keyCode,
    # repeat,metaState,deviceId,scanCode. CTRL_ON=4096 applies to the A down/up
    # pair, not two sequential unmodified input keyevents. Compose support is
    # not assumed: callers must inspect a fresh tree before entering a secret.
    body = []
    for x, y in points:
        body.extend((
            f"Tap({x},{y},35)", "UserWait(5)",
            "DispatchKey(0,0,0,29,0,4096,0,0)",
            "DispatchKey(0,0,1,29,0,4096,0,0)",
            "DispatchKey(0,0,0,67,0,0,0,0)",
            "DispatchKey(0,0,1,67,0,0,0,0)",
        ))
    script = (f"type= user\ncount= {len(points) * 8}\nspeed= 1.0\nstart data >>\n"
              + "\n".join(body) + "\n")
    return _run_native_script(
        device, script, len(points) * 8,
        expected_package=expected_package, before_input=before_input,
        remote_context=False, error_code="experimental_input_uncertain", prefix="fast_clear",
    )


def _run_native_script(device, script, event_count, *, expected_package, before_input,
                       remote_context, error_code, prefix) -> bool:
    """Keep finite native scripts fenced; never fallback after execution starts."""
    WorkerError = _worker_api().WorkerError
    # TV transitions now schedule three seconds of input. Allow startup
    # overhead without extending the shorter phone-field clear timeout.
    device_bound_seconds = (
        TV_PRELAUNCH_DEVICE_BOUND_SECONDS if remote_context else PHONE_CLEAR_DEVICE_BOUND_SECONDS
    )

    remote = f"/data/local/tmp/jio_{prefix}_{uuid.uuid4().hex}.txt"
    execution_started = False
    runner_ended = False
    guard_failed = False
    runner_guard_until = 0.0

    def guard() -> None:
        nonlocal guard_failed
        try:
            if before_input is not None:
                before_input()
            if remote_context:
                device._require_remote_context(expected_package)
            else:
                device.require_foreground(expected_package)
        except Exception:
            guard_failed = True
            raise

    try:
        support = getattr(device, "_remote_script_support_ready", None)
        if support is False:
            return False
        if support is not True:
            available = device.shell("command", "-v", "monkey", timeout=5)
            limiter = device.shell("toybox", "timeout", "--help", timeout=5)
            support = (
                isinstance(available, str) and available.strip().endswith("/monkey")
                and isinstance(limiter, str) and "usage: timeout" in limiter
                and "-s SIGNAL" in limiter and "DURATION COMMAND" in limiter
            )
            device._remote_script_support_ready = support
            if not support:
                return False
        with tempfile.TemporaryDirectory(prefix="jio-tv-prelaunch-") as directory:
            local = Path(directory) / "prelaunch.txt"
            local.write_text(script, encoding="ascii")
            guard()
            device.run("push", str(local), remote, timeout=15)
            try:
                guard()
                execution_started = True
                runner_guard_until = time.monotonic() + (
                    device_bound_seconds + TV_PRELAUNCH_FENCE_MARGIN_SECONDS
                )
                result = device.shell(
                    "toybox", "timeout", "-s", "KILL", str(device_bound_seconds),
                    "monkey", "-p", expected_package, "-f", remote, "-v", "1",
                    timeout=device_bound_seconds + 5,
                )
                runner_ended = True
                if not device._remote_script_completed(result, event_count // 4):
                    raise WorkerError(error_code, "Experimental input was not fully confirmed")
                guard()
            finally:
                try:
                    device.shell("rm", "-f", remote, timeout=5)
                except WorkerError:
                    pass
    except Exception as exc:
        if execution_started:
            if not runner_ended:
                remaining = runner_guard_until - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
            raise WorkerError(
                error_code,
                "Experimental input ended uncertainly; do not replay it automatically",
            ) from None
        if guard_failed or not isinstance(exc, (WorkerError, OSError)):
            raise
        logger.warning(
            "Experimental input unavailable before execution; using baseline (%s)",
            exc.code if isinstance(exc, WorkerError) else type(exc).__name__,
        )
        return False
    return True
