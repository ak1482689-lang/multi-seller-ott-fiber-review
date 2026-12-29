"""Explicit phone-only read session; no OBS/OCR, native input or TV authority.

For a separately fenced phone-gallery qualification, not a replacement for a
paired TV scene. Each observation uses the SAME validated two-phase producer,
original clock/boot/context and owned drain. No cached or failed-read fallback.
"""
import asyncio
import math
import threading

from workers.jio_tv_framed_phone import _binding
from workers.jio_tv_phone_state import PhoneSnapshotBinding
from workers.jio_tv_compact_visual import TvCompactVisualPair,read_bundled_controls
from workers.jio_tv_async_owner import TvAsyncOwner


class PhoneSessionError(RuntimeError):
    def __init__(self,code='tv_phone_session_unqualified'):
        self.code=code;super().__init__(code)


class TvPhoneControlSession:
    def __init__(self,*,binding,adb_path,authority,clock,decode_gallery=None):
        try:
            if type(binding)is not PhoneSnapshotBinding:raise ValueError
            _binding(binding)
            if (type(adb_path)is not str or not adb_path or'\0'in adb_path
                    or not callable(authority)or not callable(clock)
                    or(decode_gallery is not None and not callable(decode_gallery))):raise ValueError
        except Exception:raise PhoneSessionError()from None
        self._binding=binding;self._adb=adb_path;self._authority=authority;self._clock=clock
        self._gallery=decode_gallery;self._sequence=0;self._after=-math.inf
        self._thread=threading.get_ident();self._loop=None;self._pair=None
        self._held=self._busy=self._closed=False;self._last_phone_controls=None
        self._drained=False;self._owner_opened=False
        self._last_phone_origin=None

    @property
    def binding(self):return self._binding

    @property
    def clock(self):return self._clock

    @property
    def drained(self):return self._drained

    def _context(self):
        return threading.get_ident()==self._thread and(self._loop is None or asyncio.get_running_loop()is self._loop)

    def _local(self):
        return self._context()and not self._held and not self._closed and self._authority(self.binding)is True

    async def _guard(self):
        if self._local()is not True:raise PhoneSessionError()
        return True

    @property
    def last_phone_controls(self):
        if self._held or self._closed or self._busy:raise PhoneSessionError()
        return self._last_phone_controls

    def phone_controls_origin(self,sample):
        """Exact retained original acquisition start, NOT input authority."""
        saved=self._last_phone_origin
        if(threading.get_ident()!=self._thread or self._held or self._closed or self._busy
                or saved is None or sample is not saved[0]or sample is not self._last_phone_controls
                or(sample.source_session,sample.context,sample.sequence,sample.started_at,sample.captured_at,sample.view)!=saved[1:7]
                or sample.view is not saved[6]or(sample.view.page,sample.view.controls,sample.view.phone_keyboard)!=saved[8:]
                or sample.view.controls is not saved[9]):raise PhoneSessionError()
        return saved[7]

    async def observe_phone(self,*,after):
        if not self._context():raise PhoneSessionError('tv_phone_session_context')
        if self._busy or self._held or self._closed:raise PhoneSessionError()
        self._loop=asyncio.get_running_loop();self._busy=True;self._last_phone_origin=None
        try:
            await self._guard()
            now=self.clock()
            if(type(after)not in(int,float)or not math.isfinite(after)or after<self._after
                    or after>now):raise PhoneSessionError()
            self._after=after
            self._pair=TvCompactVisualPair(adb_path=self._adb,binding=self.binding,
                authority=self._guard,local_scope=self._local,clock=self.clock,
                decode_gallery=self._gallery,sequence_start=self._sequence,window_bundle=True)
            sample=await read_bundled_controls(self._pair,after=after)
            await self._guard()
            if self.clock()-sample.started_at>2:raise PhoneSessionError()
            self._sequence=sample.sequence;self._last_phone_controls=sample
            self._last_phone_origin=(sample,sample.source_session,sample.context,sample.sequence,
                sample.started_at,sample.captured_at,sample.view,sample.started_at,
                sample.view.page,sample.view.controls,sample.view.phone_keyboard)
            return sample
        except BaseException as error:
            self._held=True
            # read_bundled_controls owns/drains every entered child even on
            # cancellation. A failed/unproved drain cannot become a receipt.
            if self._pair is not None and not self._pair.drained:
                if self._pair._entered or self._pair._launch is not None:
                    raise PhoneSessionError('tv_phone_session_drain_unproved')from None
            if not isinstance(error,Exception):raise
            raise PhoneSessionError(getattr(error,'code','tv_phone_session_unqualified'))from None
        finally:self._busy=False

    async def close(self):
        if not self._context()or self._busy:raise PhoneSessionError('tv_phone_session_context')
        self._closed=True
        self._last_phone_origin=None
        if(self._pair is not None and not self._pair.drained
                and(self._pair._entered or self._pair._launch is not None)):
            raise PhoneSessionError('tv_phone_session_drain_unproved')
        self._drained=True

    def open_owner(self):
        if self._owner_opened or self._closed or self._held or self._loop is not None:raise PhoneSessionError()
        self._owner_opened=True
        return TvAsyncOwner(finalize=self.close)
