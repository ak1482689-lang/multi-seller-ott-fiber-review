"""Fenced typed phone acquisition seam, NOT a native decoder or device runner.

Ports must already be separately qualified, bounded, read-only async adapters.
They must report explicit lock/IME evidence, never favorable defaults inferred
from missing dump fields. Synthetic callers cannot establish those prerequisites.
"""
import asyncio
from dataclasses import dataclass, field
import math
import time
from typing import Callable
from uuid import UUID

from workers.jio_tv_scene import PhoneEvidence


class TvPhoneEvidenceError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvPhoneEvidencePorts:
    boot: Callable = field(repr=False)
    unlocked: Callable = field(repr=False)
    foreground: Callable = field(repr=False)
    keyboard: Callable = field(repr=False)


def _finite(value):
    return type(value) in {int, float} and math.isfinite(value)


def _boot(value):
    if not isinstance(value, str):
        raise ValueError
    return str(UUID(value))


class TvPhoneEvidenceReader:
    """One serialized acquisition stream pinned to qualified boot/session scope.

    Failure/cancellation holds this instance. Busy rejection does not affect its
    active read. Original acquisition times survive all subsequent guard work;
    no retry, reconnect, new session or physical qualification is performed here.
    """

    def __init__(self, *, ports, guard, source_session, context, boot_id,
                 clock=time.monotonic, max_age=2.0):
        try:
            if (not isinstance(ports, TvPhoneEvidencePorts)
                    or any(not callable(port) for port in
                        (ports.boot, ports.unlocked, ports.foreground, ports.keyboard, guard, clock))
                    or any(not isinstance(value, str) or not 1 <= len(value) <= 160
                        for value in (source_session, context))
                    or not _finite(max_age) or not 0 < max_age <= 2):
                raise ValueError
            self._boot_id = _boot(boot_id)
        except Exception:
            raise TvPhoneEvidenceError("tv_phone_evidence_config_invalid") from None
        self._ports, self._guard, self._clock = ports, guard, clock
        self._source_session, self._context, self._max_age = source_session, context, max_age
        self._busy = self._held = False
        self._sequence, self._last_capture = 0, -math.inf
        self._last_clock = -math.inf

    def _now(self):
        value = self._clock()
        if not _finite(value) or value < self._last_clock:
            raise ValueError
        self._last_clock = value
        return value

    async def _authorize(self):
        result = await self._guard()
        if result is not None and result is not True:
            raise ValueError

    async def read(self):
        if self._held:
            raise TvPhoneEvidenceError("tv_phone_evidence_held")
        if self._busy:
            raise TvPhoneEvidenceError("tv_phone_evidence_busy")
        self._busy = True
        try:
            ports = self._ports
            acquisitions = (("boot", ports.boot), ("unlocked", ports.unlocked),
                ("foreground", ports.foreground), ("keyboard", ports.keyboard),
                ("foreground", ports.foreground), ("unlocked", ports.unlocked),
                ("boot", ports.boot))
            started_at = captured_at = keyboard = None
            for index, (name, port) in enumerate(acquisitions):
                await self._authorize()
                if index == 0:
                    started_at = self._now()
                    if started_at <= self._last_capture:
                        raise ValueError
                value = await port()
                if index == 6:
                    # Acquisition END, not the completion of a later guard.
                    captured_at = self._now()
                await self._authorize()
                if name == "boot":
                    if _boot(value) != self._boot_id:
                        raise ValueError
                elif name == "unlocked":
                    if value is not True:
                        raise ValueError
                elif name == "foreground":
                    if not isinstance(value, str) or value != "com.jio.home":
                        raise ValueError
                else:
                    if type(value) is not bool:
                        raise ValueError
                    keyboard = value
            now = self._now()
            if (not started_at <= captured_at <= now
                    or now - started_at > self._max_age):
                raise ValueError
            sample = PhoneEvidence(self._source_session, self._context, self._sequence + 1,
                started_at, captured_at, True, True, keyboard)
            self._last_capture, self._sequence = captured_at, sample.sequence
            return sample
        except asyncio.CancelledError:
            self._held = True
            # Preserve cancellation, not an adapter's arbitrary private text.
            raise asyncio.CancelledError() from None
        except Exception:
            self._held = True
            # Includes exceptions supplied by ports/guards/clocks, even if a
            # foreign adapter happens to raise this module's public error type.
            raise TvPhoneEvidenceError("tv_phone_evidence_unavailable") from None
        finally:
            self._busy = False
