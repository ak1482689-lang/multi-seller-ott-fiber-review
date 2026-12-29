"""Opt-in finite keypad transport; not connected to any running order backend.

The caller owns a device/job fence, calibrated points, fresh visual field/focus
evidence and durable attempt receipts. An input ACK is NOT verified TV entry.
Never retry/recreate this transport to bypass a held or uncertain attempt.
"""
from dataclasses import dataclass, field
from pathlib import Path
import math
import re
import tempfile
import threading
import time
import uuid
from types import FunctionType, CodeType
import inspect


class TvInputError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class KeyBatch:
    script: str = field(repr=False)
    tap_count: int
    programmed_ms: int


@dataclass(frozen=True)
class InputReceipt:
    tap_count: int
    completed_at: float
    acknowledged: bool = True


@dataclass(frozen=True, repr=False)
class TvPreparedTypingBoundary:
    """One full guard BEFORE the controller's fresh scene, then local checks.

    Both callbacks run on every dispatch. No saved authorization, timestamps,
    shared expiry or retry permission is carried to another input action.
    """
    prepare: object = field(repr=False)
    confirm: object = field(repr=False)
    _seal: object = field(init=False, repr=False)

    def __post_init__(self):
        if not callable(self.prepare) or not callable(self.confirm):
            raise TvInputError('tv_input_invalid')
        object.__setattr__(self, '_seal', (self.prepare, self.confirm))

    def require_intact(self):
        if self.prepare is not self._seal[0] or self.confirm is not self._seal[1]:
            raise TvInputError('tv_input_invalid')


class TvPreparedTypingDispatch:
    """Only the existing real number/OTP entry callbacks use the split guard."""
    def __init__(self, entry, callback):
        from workers.jio_tv_number_entry import TvNumberEntry
        from workers.jio_tv_otp_entry import TvOtpEntry
        if type(entry) not in {TvNumberEntry, TvOtpEntry}:
            raise TvInputError('tv_input_invalid')
        codes = [value for value in type(entry)._batch.__code__.co_consts
                 if isinstance(value, CodeType) and value.co_name == 'before_dispatch']
        if (type(callback) is not FunctionType
                or len(codes) != 1 or callback.__code__ is not codes[0]
                or inspect.getclosurevars(callback).nonlocals.get('self') is not entry):
            raise TvInputError('tv_input_invalid')
        self._entry, self._callback, self._used = entry, callback, False
        self._seal = (entry, callback, entry._scope, entry._journal, entry._cursor,
                      entry._external_guard, entry._transport, entry._owned_snapshot)

    def require_transport(self, transport):
        entry = self._entry
        if (self._used or transport is not entry._transport or entry._held
                or any(actual is not expected for actual, expected in zip(
                    (entry, self._callback, entry._scope, entry._journal, entry._cursor,
                     entry._external_guard, entry._transport, entry._owned_snapshot), self._seal))):
            raise TvInputError('tv_input_invalid')

    def __call__(self):
        self.require_transport(self._entry._transport)
        self._used = True
        return self._callback()


def compile_key_batch(keys, points, *, tap_interval_ms=45, focus_generate=False, menu_route=False) -> KeyBatch:
    allowed = {"LEFT", "RIGHT", "OK"}
    if type(focus_generate)is not bool or type(menu_route)is not bool:raise TvInputError('tv_input_invalid')
    if menu_route:
        # Reuse the finite keypad compiler for the already calibrated benign
        # MyJio menu paths only. This cannot compile Generate/Submit or typing.
        if (focus_generate or tap_interval_ms!=500 or type(keys)is not tuple
                or keys not in {('RIGHT','DOWN','OK'),('DOWN','OK'),('OK',),
                    ('RIGHT','DOWN','OK','OK'),('DOWN','OK','OK'),('OK','OK')}):
            raise TvInputError('tv_input_invalid')
        allowed={'RIGHT','DOWN','OK'}
    if focus_generate:
        # One terminal focus move, never a Generate/Submit OK. All other
        # keyboard batches retain their exact allowed key set and pacing.
        if (not isinstance(keys,(tuple,list))or len(keys)<2 or tuple(keys[-2:])!=('OK','DOWN')
                or 'DOWN'in keys[:-1]or tap_interval_ms!=45):raise TvInputError('tv_input_invalid')
        allowed.add('DOWN')
    if (not isinstance(keys, (tuple, list)) or not 1 <= len(keys) <= 120
            or any(type(key) is not str or key not in allowed for key in keys)
            or not isinstance(points, dict) or set(points) != allowed
            or type(tap_interval_ms)is not int or tap_interval_ms not in {45,500}):
        raise TvInputError("tv_input_invalid")
    if any(not isinstance(point, (tuple, list)) or len(point) != 2
           or any(type(value) is not int or not 0 <= value <= 5000 for value in point)
           for point in points.values()):
        raise TvInputError("tv_input_invalid")
    if len({tuple(point) for point in points.values()}) != len(allowed):
        raise TvInputError("tv_input_invalid")
    intervals=[tap_interval_ms]*len(keys)
    if menu_route and keys[0]=='RIGHT':
        # Settings changes the TV tab asynchronously. The old per-button
        # Android runner implicitly supplied this settle time; the compiled
        # runner must retain it explicitly, without an extra TV observation.
        # All other menu taps retain their requested 0.5-second cadence.
        intervals[0]=1500
    if focus_generate:intervals[-2]=500 # Last digit -> focus move; no extra fixed wait after verification.
    steps = [f"Tap({points[key][0]},{points[key][1]},35)\nUserWait({interval-35})" for key,interval in zip(keys,intervals)]
    return KeyBatch(f"type= user\ncount= {len(keys) * 4}\nspeed= 1.0\nstart data >>\n"
                    + "\n".join(steps) + "\n", len(keys), sum(intervals))


def _complete(result, count):
    if not isinstance(result, str) or len(result) > 64 * 1024:
        return False
    events = re.findall(r"(?m)^Events injected:\s*(\d+)\s*$", result)
    drops = re.findall(r"(?m)^:Dropped: keys=(\d+) pointers=(\d+) trackballs=(\d+) "
                       r"flips=(\d+) rotations=(\d+)\s*$", result)
    return (events == [str(count * 4)] and drops == [("0", "0", "0", "0", "0")]
            and "// Monkey finished" in result
            and not re.search(r"aborted|injection failed|securityexception|remoteexception|"
                              r"runtimeexception|crash|\*\* Error|interrupted in sleep", result, re.I))


class TvKeyTransport:
    def __init__(self, device, *, guard, clock=time.monotonic, sleep=time.sleep,before_native=None,tap_interval_ms=45,
                 typing_boundary=None):
        if (not callable(guard) or not callable(clock) or not callable(sleep)
                or (before_native is not None and not callable(before_native))
                or (typing_boundary is not None and (type(typing_boundary) is not TvPreparedTypingBoundary
                    or before_native is None))
                or type(tap_interval_ms)is not int or tap_interval_ms not in {45,500}):
            raise TvInputError("tv_input_invalid")
        self._device, self._guard, self._clock, self._sleep = device, guard, clock, sleep
        self._held = False
        self._before_native=before_native
        self._typing_boundary=self._original_typing_boundary=typing_boundary
        self._tap_interval_ms=self._original_tap_interval_ms=tap_interval_ms
        self._lock = threading.Lock()

    def _context(self):
        decision = self._guard()
        if decision is not None and decision is not True:
            raise TvInputError("tv_input_blocked")
        self._device.require_unlocked()
        self._device._require_remote_context("com.jio.home")
        decision = self._guard()
        if decision is not None and decision is not True:
            raise TvInputError("tv_input_blocked")

    def send(self, keys, points, *, before_dispatch=None) -> InputReceipt:
        return self._send(keys,points,before_dispatch=before_dispatch,typing=False)

    def send_typing(self, keys, points, *, before_dispatch=None) -> InputReceipt:
        """Old45ms keypad typing, SAME fence/held transport; menus stay unchanged."""
        return self._send(keys,points,before_dispatch=before_dispatch,typing=True)

    def send_number_to_generate(self, keys, points, *, before_dispatch) -> InputReceipt:
        """Type, settle for 500ms and move focus only; no provider request."""
        if not callable(before_dispatch):raise TvInputError('tv_input_invalid')
        return self._send(keys,points,before_dispatch=before_dispatch,typing=True,focus_generate=True)

    def _send(self, keys, points, *, before_dispatch,typing,focus_generate=False) -> InputReceipt:
        if not self._lock.acquire(blocking=False):
            raise TvInputError("tv_input_busy")
        remote, remote_directory, started, acknowledged, until = None, None, False, False, 0.0
        phase='typing_eligibility'
        first_detail=None
        def diagnostic(error):
            from workers.jio_tv_verify import verify_failure,TvVerifyFailure
            reason=verify_failure(error).reason
            fields=BaseException.__dict__['__dict__'].__get__(error)
            if fields.get('code')=='adb_timeout':reason='tv_input_adb_timeout'
            elif fields.get('code')=='adb_command_failed':reason='tv_input_adb_command_failed'
            elif fields.get('code')in{'phone_locked','remote_app_not_foreground','phone_not_ready'}:
                reason='tv_input_phone_context_unconfirmed'
            if reason=='unavailable'and isinstance(error,TimeoutError):reason='tv_input_adb_timeout'
            return TvVerifyFailure(phase,reason)
        try:
            if self._held:
                raise TvInputError("tv_input_held")
            if before_dispatch is not None and not callable(before_dispatch):
                raise TvInputError("tv_input_invalid")
            if self._tap_interval_ms!=self._original_tap_interval_ms:raise TvInputError('tv_input_invalid')
            if self._typing_boundary is not self._original_typing_boundary:
                raise TvInputError('tv_input_invalid')
            boundary = (self._typing_boundary if typing
                        and type(before_dispatch) is TvPreparedTypingDispatch else None)
            if boundary is not None:
                boundary.require_intact()
                before_dispatch.require_transport(self)
            plan = compile_key_batch(keys, points,tap_interval_ms=45 if typing else self._tap_interval_ms,
                focus_generate=focus_generate)
            phase='typing_initial_context';self._context()
            phase='typing_monkey_probe'
            available = self._device.shell("command", "-v", "monkey", timeout=20)
            phase='typing_limiter_probe'
            limiter = self._device.shell("toybox", "timeout", "--help", timeout=20)
            if (not isinstance(available, str) or not available.strip().endswith("/monkey")
                    or not isinstance(limiter, str) or "usage: timeout" not in limiter
                    or "-s SIGNAL" not in limiter or "DURATION COMMAND" not in limiter):
                raise TvInputError("tv_input_unavailable")
            with tempfile.TemporaryDirectory(prefix="jio-tv-input-") as directory:
                local = Path(directory) / "input.txt"
                local.write_text(plan.script, encoding="ascii")
                remote_directory = f"/data/local/tmp/jio_tv_input_{uuid.uuid4().hex}"
                remote = remote_directory + "/input.txt"
                phase='typing_directory';self._device.shell("mkdir", "-m", "700", remote_directory, timeout=5)
                phase='typing_upload'
                self._device.run("push", str(local), remote, timeout=15)
                phase='typing_permissions'
                self._device.shell("chmod", "600", remote, timeout=5)
                phase='typing_uploaded_context';self._context()  # upload cannot carry an earlier authorization
                device_bound = math.ceil(plan.programmed_ms / 1000) + 4
                if boundary is not None:
                    phase='typing_boundary_prepare'
                    boundary.require_intact()
                    if boundary.prepare() is not True:raise TvInputError('tv_input_blocked')
                if before_dispatch is not None:
                    phase='typing_controller_guard'
                    decision = before_dispatch()
                    if decision is not None and decision is not True:
                        raise TvInputError("tv_input_blocked")
                if boundary is not None:
                    phase='typing_boundary_confirm'
                    boundary.require_intact()
                    if boundary.confirm() is not True:raise TvInputError('tv_input_blocked')
                elif self._before_native is not None:
                    phase='typing_native_guard'
                    if self._before_native() is not True:raise TvInputError("tv_input_blocked")
                until = self._clock() + device_bound + 2
                started = True
                phase='typing_native_execution'
                result = self._device.shell("toybox", "timeout", "-s", "KILL", str(device_bound),
                                            "monkey", "-p", "com.jio.home", "-f", remote,
                                            "-v", "1", timeout=device_bound + 5)
                acknowledged = _complete(result, plan.tap_count)
                if not acknowledged:
                    raise TvInputError("tv_input_uncertain")
                phase='typing_post_context';self._context()
                return InputReceipt(plan.tap_count, self._clock())
        except BaseException as error:
            self._held = True
            detail=diagnostic(error)
            first_detail=detail
            BaseException.__dict__['__dict__'].__get__(error)['tv_verify_diagnostic']=detail
            if started and not acknowledged:
                # Host disconnect/timeout is not a device-side stop. The caller
                # keeps its lease while the finite runner and margin drain.
                # Launch may have been delayed until just before failure;
                # pre-dispatch host time is not a confirmed device start.
                until = max(until, self._clock() + device_bound + 2)
                interruption = None
                while self._clock() < until:
                    try:
                        self._sleep(until - self._clock())
                    except BaseException as wait_error:
                        if not isinstance(wait_error, Exception):
                            interruption = wait_error
                        continue
                if interruption is not None:
                    raise interruption from None
            if not isinstance(error, Exception):
                raise
            if isinstance(error, TvInputError) and not started:
                raise
            held=TvInputError("tv_input_uncertain" if started else "tv_input_blocked")
            held.tv_verify_diagnostic=detail
            held.native_input_started=started
            held.native_input_acknowledged=acknowledged
            raise held from None
        finally:
            try:
                if remote is not None:
                    try:
                        self._device.shell("rm", "-f", remote, timeout=5)
                        self._device.shell("rmdir", remote_directory, timeout=5)
                    except Exception as error:
                        self._held = True
                        phase='typing_file_cleanup'
                        held=TvInputError("tv_input_cleanup_pending")
                        held.tv_verify_diagnostic=first_detail if first_detail is not None else diagnostic(error)
                        held.file_cleanup_pending=True
                        raise held from None
            finally:
                self._lock.release()
