"""Complete native phone observations for an explicit visual TV composition.

One facts-only before sample and one complete-PNG after sample can share the
existing phone/TV/phone scene clock. Each read owns/drains its finite child.
No input, lease change, queue admission or background polling exists here.
"""
import asyncio
from dataclasses import dataclass, field
import inspect
import math
import time
from uuid import uuid4

from workers.jio_tv_framed_phone import _binding, NativeFactsBytes, native_facts_tail
from workers.jio_tv_phone_batch import validate_native_bracket
from workers.jio_tv_phone_pipe import collect_pipe_command
from workers.jio_tv_phone_png import (PhonePngFrameBytes,native_png_frame_tail,
    CompressedPhonePngBytes,native_compressed_png_tail)
from workers.jio_tv_phone import PhoneLauncherView, PhoneSample
from workers.jio_tv_remote_pixels import parse_remote_pixels
from workers.jio_tv_scene import PhoneEvidence
from workers.jio_tv_observer import _await_owned


class TvVisualPhoneError(RuntimeError):
    def __init__(self, code='tv_visual_phone_unqualified'):
        if code not in {'tv_visual_phone_unqualified','tv_visual_phone_busy','tv_visual_phone_config_invalid',
                'tv_visual_phone_capture_failed','tv_visual_phone_state_changed','tv_visual_phone_decode_failed',
                'tv_visual_phone_deadline'}:
            code='tv_visual_phone_unqualified'
        self.code=code
        super().__init__(code)


def _finite(value):
    return type(value) in (int,float) and math.isfinite(value)


@dataclass(frozen=True)
class VisualPhoneSnapshot:
    binding: object = field(repr=False)
    sequence: int
    started_at: float
    captured_at: float
    admitted_at: float
    before: tuple = field(repr=False)
    following: tuple = field(repr=False)
    view: PhoneLauncherView = field(repr=False)
    has_pixels: bool


class TvVisualPhoneReader:
    def __init__(self, *, adb_path, binding, authority, local_scope, clock=time.perf_counter,
                 decode_gallery=None, sequence_start=0,compressed=False):
        try:
            _binding(binding)
            if (type(adb_path) is not str or not adb_path or '\0' in adb_path
                    or any(not callable(v) for v in (authority,local_scope,clock))
                    or (decode_gallery is not None and not callable(decode_gallery))
                    or type(sequence_start) is not int or not 0<=sequence_start<=10**12
                    or type(compressed)is not bool):
                raise ValueError
        except Exception:
            raise TvVisualPhoneError('tv_visual_phone_config_invalid') from None
        self._path,self._binding=adb_path,binding
        self._authority,self._local,self._clock=authority,local_scope,clock
        self._gallery=decode_gallery
        self._compressed=compressed
        self._sequence=sequence_start
        self._held=self._busy=False
        self._last_clock=self._last_capture=-math.inf
        self._idle=asyncio.Event();self._idle.set()

    def _now(self):
        value=self._clock()
        if not _finite(value) or value<self._last_clock:
            raise ValueError
        self._last_clock=value
        return value

    def _current(self, started):
        if self._held or self._local() is not True or not 0<=self._now()-started<=2:
            raise ValueError

    async def capture(self, *, pixels, after=None):
        if self._held or self._busy:
            raise TvVisualPhoneError('tv_visual_phone_busy' if self._busy else 'tv_visual_phone_unqualified')
        self._busy=True;self._idle.clear()
        phase='tv_visual_phone_unqualified'
        try:
            started=self._now()
            if (type(pixels) is not bool or started<=self._last_capture
                    or (after is not None and (not _finite(after) or not after<started))):
                raise ValueError
            async with asyncio.timeout(2):
                self._current(started)
                if await self._authority() is not True:
                    raise ValueError
                self._current(started)
                nonce=uuid4().hex
                collector=(CompressedPhonePngBytes(nonce)if self._compressed else PhonePngFrameBytes(nonce))if pixels else NativeFactsBytes(nonce)
                tail=(native_compressed_png_tail(nonce)if self._compressed else native_png_frame_tail(nonce))if pixels else native_facts_tail(nonce)
                phase='tv_visual_phone_capture_failed'
                observed=await collect_pipe_command((self._path,'-s',self._binding.phone_serial,*tail),collector)
                captured=self._now()
                before,png,following=observed if pixels else (observed[0],None,observed[1])
                phase='tv_visual_phone_state_changed'
                validate_native_bracket(before,following,self._binding.boot_id)
                view=PhoneLauncherView()
                if pixels:
                    phase='tv_visual_phone_decode_failed'
                    # A custom gallery decoder cannot manufacture Remote proof.
                    view=parse_remote_pixels(png,ime_visible=False)
                    if view.page=='unknown' and self._gallery is not None:
                        view=self._gallery(png)
                        if inspect.isawaitable(view):
                            view=await view
                        if type(view) is not PhoneLauncherView or view.page not in {'unknown','apps','jio_apps'}:
                            raise ValueError
                    if type(view) is not PhoneLauncherView:
                        raise ValueError
                phase='tv_visual_phone_deadline'
                self._current(started)
                if await self._authority() is not True:
                    raise ValueError
                self._current(started)
                admitted=self._now()
                self._sequence+=1
                self._last_capture=captured
                return VisualPhoneSnapshot(self._binding,self._sequence,started,captured,admitted,
                    before,following,view,pixels)
        except asyncio.CancelledError:
            self._held=True
            raise asyncio.CancelledError() from None
        except Exception:
            self._held=True
            raise TvVisualPhoneError(phase) from None
        except BaseException:
            self._held=True
            raise
        finally:
            self._busy=False;self._idle.set()

    async def controls(self, *, after):
        sample=await self.capture(pixels=True,after=after)
        return PhoneSample(self._binding.source_session,self._binding.context,sample.sequence,
            sample.admitted_at,sample.view,started_at=sample.started_at)

    async def close(self):
        self._held=True
        await _await_owned(self._idle.wait())


class TvVisualPhonePair:
    def __init__(self, *, adb_path,binding,authority,local_scope,clock=time.perf_counter,
                 sequence_start=0,decode_gallery=None,compressed=False):
        self._reader=TvVisualPhoneReader(adb_path=adb_path,binding=binding,authority=authority,
            local_scope=local_scope,clock=clock,sequence_start=sequence_start,decode_gallery=decode_gallery,
            compressed=compressed)
        self._binding,self._clock,self._sequence_start=binding,clock,sequence_start
        self._index=0;self._entered=self._drained=False
        self.controls=None

    @property
    def drained(self):
        return self._drained and not self._reader._busy

    async def __aenter__(self):
        if self._entered:
            raise TvVisualPhoneError()
        self._entered=True
        return self

    async def __aexit__(self,*_):
        await self._reader.close()
        self._drained=True

    async def capture(self):
        if not self._entered or self._index>=2:
            raise TvVisualPhoneError()
        sample=await self._reader.capture(pixels=self._index==1)
        self._index+=1
        if sample.has_pixels:
            self.controls=PhoneSample(self._binding.source_session,self._binding.context,sample.sequence,
                sample.admitted_at,sample.view,started_at=sample.started_at)
        return sample


class TvVisualPhoneAdapter:
    def __init__(self, *, reader,binding,schema_guard,clock=time.perf_counter):
        if (type(reader) is not TvVisualPhonePair or reader._binding!=binding
                or reader._clock is not clock or not callable(schema_guard)):
            raise TvVisualPhoneError('tv_visual_phone_config_invalid')
        self._reader,self._binding,self._guard,self._clock=reader,binding,schema_guard,clock
        self._last=reader._sequence_start
        self._busy=self._held=False

    async def read(self, *, after):
        if self._busy or self._held:
            raise TvVisualPhoneError()
        self._busy=True
        try:
            if not _finite(after) or self._guard() is not True:
                raise TvVisualPhoneError()
            sample=await self._reader.capture()
            now=self._clock()
            if (self._guard() is not True or type(sample) is not VisualPhoneSnapshot
                    or sample.binding!=self._binding or type(sample.sequence) is not int
                    or sample.sequence<=self._last
                    or not all(_finite(v) for v in (sample.started_at,sample.captured_at,sample.admitted_at,now))
                    or not after<sample.started_at<=sample.captured_at<=sample.admitted_at<=now
                    or now-sample.started_at>2):
                raise TvVisualPhoneError()
            validate_native_bracket(sample.before,sample.following,self._binding.boot_id)
            self._last=sample.sequence
            return PhoneEvidence(self._binding.source_session,self._binding.context,sample.sequence,
                sample.started_at,sample.admitted_at,True,True,False)
        except asyncio.CancelledError:
            self._held=True;raise
        except TvVisualPhoneError:
            self._held=True;raise
        except Exception:
            self._held=True;raise TvVisualPhoneError() from None
        finally:
            self._busy=False
