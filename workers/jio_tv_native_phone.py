"""Explicit native phone-to-existing-scene adapter, default unconstructed.

No source/schema qualification is invented here. A trusted factory must supply
its separately admitted original schema/boot/device binding and a current
schema_guard; customer/buyer values or a constructor cannot establish them.
The existing scene still checks original causal times, source identity and
fresh ownership, and every input has its separate final authorization.
"""
import asyncio
import math
import time

from workers.jio_tv_passive_phone import TvPassivePhoneReader
from workers.jio_tv_phone_state import PhoneSnapshotBinding, decode_passive_phone
from workers.jio_tv_scene import PhoneEvidence


class TvNativePhoneError(RuntimeError):
    def __init__(self, code="tv_native_phone_unqualified"):
        self.code = code
        super().__init__(code)


class TvNativePhoneAdapter:
    """One owned reader, explicit action watermark, no default live enablement.

    Connect to TvSceneObserver through a closure retaining that phase's exact
    completed-action watermark: phone=lambda: adapter.read(after=watermark).
    Observer and adapter independently enforce original acquisition freshness.
    Unknown/shown keyboard or locked/asleep evidence cannot claim ready. This
    adapter only provides a phone sample; it does not authorize TV/app input.
    """
    def __init__(self, *, reader, binding, schema_guard, clock=time.monotonic):
        if (type(reader) is not TvPassivePhoneReader or type(binding) is not PhoneSnapshotBinding
                or not callable(schema_guard) or not callable(clock)):
            raise TvNativePhoneError("tv_native_phone_config_invalid")
        self._reader, self._binding, self._schema_guard, self._clock = reader, binding, schema_guard, clock
        self._busy = self._held = False
        self._last_sequence = 0

    async def read(self, *, after):
        if self._busy:
            raise TvNativePhoneError("tv_native_phone_busy")
        if self._held:
            raise TvNativePhoneError()
        self._busy = True
        try:
            if type(after) not in (int, float) or not math.isfinite(after) or self._schema_guard() is not True:
                raise ValueError
            sample = await self._reader.capture()
            if self._schema_guard() is not True:
                raise ValueError
            state = decode_passive_phone(sample, binding=self._binding, after=after, now=self._clock())
            if (state.screen_on is not True or state.keyguard_clear is not True
                    or state.keyboard_visible is not False or state.sequence <= self._last_sequence):
                raise ValueError
            self._last_sequence = state.sequence
            return PhoneEvidence(self._binding.source_session, self._binding.context, state.sequence,
                state.started_at, state.captured_at, True, True, False)
        except asyncio.CancelledError:
            self._held = True
            raise asyncio.CancelledError() from None
        except Exception:
            self._held = True
            raise TvNativePhoneError() from None
        except BaseException:
            self._held = True
            raise
        finally:
            self._busy = False
