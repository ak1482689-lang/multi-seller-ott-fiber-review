"""Opt-in read-only phone batch, NOT a job runtime/input authorization.

Fresh remote ownership/idle checks bracket one finite passive batch. Exact
local transport/scope is checked around EVERY read. Both boot, policy and
foreground endpoints are retained; no cached database result is represented
as a fresh per-read check. A job/lease/scope change detected at final admission
invalidates the whole result before any consumer can use it.

The distinct snapshot type cannot satisfy PhoneEvidence/TvScene input proof.
Production input guards remain separate and unchanged. A qualified decoder,
original acquisition freshness and a final live input fence remain necessary.
"""
import asyncio
from dataclasses import dataclass, field
import math
import re
import time
from uuid import UUID

from workers.jio_tv_phone_raw import TvPhoneRawRead, _read_command

READS = (
    ("boot_before", ("cat", "/proc/sys/kernel/random/boot_id")),
    ("policy_before", ("dumpsys", "window", "policy")),
    ("foreground_before", ("dumpsys", "window", "displays")),
    ("ime_window", ("dumpsys", "window", "windows")),
    ("foreground_after", ("dumpsys", "window", "displays")),
    ("policy_after", ("dumpsys", "window", "policy")),
    ("boot_after", ("cat", "/proc/sys/kernel/random/boot_id")),
)


class TvPassivePhoneError(RuntimeError):
    def __init__(self, code="tv_passive_phone_held"):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class TvPassivePhoneSnapshot:
    source_session: str = field(repr=False)
    context: str = field(repr=False)
    device_id: str = field(repr=False)
    phone_serial: str = field(repr=False)
    boot_id: str = field(repr=False)
    sequence: int
    started_at: float
    captured_at: float
    admitted_at: float
    reads: tuple = field(repr=False)
    authority_model: str = "passive-bracketed-v1"


def _name(value):
    return type(value) is str and 1 <= len(value) <= 160 and not any(ord(c) < 32 for c in value)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _exact_foreground(raw):
    text = raw.decode("utf-8")
    fields = []
    for key, kind in (("mCurrentFocus", "Window"), ("mFocusedApp", "ActivityRecord")):
        values = re.findall(r"(?m)^[ \t]*" + key + "=" + kind
            + r"\{[^\r\n]*?\bu\d+\s+([A-Za-z0-9_.]+)/", text)
        if len(values) != 1 or len(re.findall(r"(?m)^[ \t]*" + key + "=", text)) != 1:
            raise ValueError
        fields.extend(values)
    if fields != ["com.jio.home", "com.jio.home"]:
        raise ValueError


class TvPassivePhoneReader:
    """Serialized single-scope stream; any failure/cancel permanently holds.

    authority is an async fresh remote-read guard, not a favorable boolean
    from a cached result. local_scope is a synchronous immutable-scope check.
    Neither this API nor a returned snapshot grants input/queue admission.
    Caller must retain and drain this object under its exact exclusive fence.
    """
    def __init__(self, *, adb_path, phone_serial, device_id, boot_id, source_session,
                 context, authority, local_scope, clock=time.monotonic, timeout=2.0):
        try:
            if (type(adb_path) is not str or not adb_path or "\0" in adb_path
                    or not all(_name(v) for v in (phone_serial, device_id, source_session, context))
                    or not all(callable(port) for port in (authority, local_scope, clock))
                    or not _finite(timeout) or not .05 <= timeout <= 2
                    or type(boot_id) is not str):
                raise ValueError
            parsed = str(UUID(boot_id))
            if boot_id.lower() != parsed:
                raise ValueError
        except Exception:
            raise TvPassivePhoneError("tv_passive_phone_config_invalid") from None
        self._identity = (adb_path, phone_serial, device_id, parsed, source_session, context)
        self._authority, self._local, self._clock, self._timeout = authority, local_scope, clock, timeout
        self._busy = self._held = False
        self._sequence = 0
        self._last_capture = self._last_clock = -math.inf

    def _now(self):
        value = self._clock()
        if not _finite(value) or value < self._last_clock:
            raise ValueError
        self._last_clock = value
        return value

    def _local_current(self, started):
        before = self._now()
        if self._local() is not True:
            raise ValueError
        now = self._now()
        if now < before or now - started > self._timeout:
            raise ValueError

    async def capture(self):
        if self._held:
            raise TvPassivePhoneError()
        if self._busy:
            raise TvPassivePhoneError("tv_passive_phone_busy")
        self._busy = True
        try:
            started = self._now()
            if started <= self._last_capture:
                raise ValueError
            path, serial, device, boot, session, context = self._identity
            reads, total = [], 0
            async with asyncio.timeout(self._timeout):
                self._local_current(started)
                if await self._authority() is not True:
                    raise ValueError
                self._local_current(started)
                for name, tail in READS:
                    self._local_current(started)
                    read_start = self._now()
                    limit = min(65536, 262144 - total)
                    raw = await _read_command((path, "-s", serial, "shell", "toybox", "timeout",
                        "-s", "KILL", "1", *tail), max_bytes=limit)
                    captured = self._now()
                    self._local_current(started)
                    if type(raw) is not bytes or not 1 <= len(raw) <= limit:
                        raise ValueError
                    if name.startswith("boot_") and raw.decode("ascii").strip().lower() != boot:
                        raise ValueError
                    if name.startswith("foreground_"):
                        _exact_foreground(raw)
                    total += len(raw)
                    reads.append(TvPhoneRawRead(name, read_start, captured, raw))
                if await self._authority() is not True:
                    raise ValueError
                self._local_current(started)
                admitted = self._now()
                if admitted - started > self._timeout:
                    raise ValueError
            self._sequence += 1
            self._last_capture = captured
            return TvPassivePhoneSnapshot(session, context, device, serial, boot, self._sequence,
                started, captured, admitted, tuple(reads))
        except asyncio.CancelledError:
            self._held = True
            raise asyncio.CancelledError() from None
        except Exception:
            self._held = True
            raise TvPassivePhoneError() from None
        except BaseException:
            self._held = True
            raise
        finally:
            # _read_command retains/reaps the native child before unwinding.
            self._busy = False
