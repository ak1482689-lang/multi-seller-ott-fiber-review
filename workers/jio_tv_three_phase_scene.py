"""Opt-in PNG/TV derivation overlap, then fresh phone POST-facts last.

Old observer/producer defaults remain unchanged. No image timestamp is moved
to post-facts, no frame/ready cache or larger freshness cap. All producers must
drain on failure/cancellation before this exact source/phone owner can close.
"""
import asyncio
import logging
import time

from workers.jio_tv_observer import TvReadout,_await_owned
from workers.jio_tv_scene import (TvSceneObserver,TvSceneError,TvScene,PhoneEvidence,
    PhoneVisualEvidence,_finite)
from workers.jio_tv_three_phase_phone import TvThreePhasePhone,ThreePhasePhoneSnapshot
from workers.jio_tv_warm_phone import TvWarmPhoneError


def _signature(value,names):
    return tuple((type(getattr(value,name)),getattr(value,name))for name in names)


_PHONE=('source_session','context','sequence','started_at','captured_at','unlocked','foreground','keyboard')
_VISUAL=('source_session','context','sequence','started_at','captured_at','admitted_at')
_FRAME=('session','source_uuid','sequence','started_at','captured_at','width','height')


class ThreePhasePhoneAdapter:
    def __init__(self,*,reader,binding,schema_guard,clock):
        if (type(reader)is not TvThreePhasePhone or reader._binding is not binding
                or reader._clock is not clock or not callable(schema_guard)):raise TvWarmPhoneError('tv_three_phase_config_invalid')
        self._reader,self._binding,self._guard,self._clock=reader,binding,schema_guard,clock
        self._last=reader._sequence_start;self._held=self._busy=False

    async def _sample(self,after,visual):
        if self._busy or self._held:raise TvWarmPhoneError('tv_three_phase_held')
        self._busy=True
        try:
            phase=self._reader._index
            if (phase not in((1,)if visual else(0,2))or self._guard()is not True):raise ValueError
            value=await self._reader.capture();now=self._clock()
            if (self._guard()is not True or type(value)is not ThreePhasePhoneSnapshot
                    or value.binding is not self._binding or value.phase!=phase
                    or value.representation!=('native-three-phase-binary-phone-v4'if self._reader._binary_raw_phone else
                        'native-three-phase-raw-phone-v3'if self._reader._raw_phone_image
                        else'native-three-phase-phone-v2')
                    or type(value.sequence)is not int or value.sequence<=self._last
                    or not all(_finite(item)for item in(after,value.started_at,value.captured_at,value.admitted_at,now))
                    or not after<value.started_at<=value.captured_at<=value.admitted_at<=now
                    or now-value.started_at>self._reader._phase_budget() or self._reader.owns_phase(value)is not True
                    or(value.keyboard is not None if visual else type(value.keyboard)is not bool)):
                raise ValueError
            self._last=value.sequence;return value
        except BaseException as error:
            self._held=True
            if not isinstance(error,Exception):raise
            raise TvWarmPhoneError('tv_three_phase_unqualified')from None
        finally:self._busy=False

    async def read(self,*,after):
        value=await self._sample(after,False)
        return PhoneEvidence(self._binding.source_session,self._binding.context,value.sequence,
            value.started_at,value.admitted_at,True,True,value.keyboard)

    async def visual(self,*,after):
        value=await self._sample(after,True)
        return PhoneVisualEvidence(self._binding.source_session,self._binding.context,value.sequence,
            value.started_at,value.captured_at,value.admitted_at)


class TvThreePhaseSceneObserver(TvSceneObserver):
    def __init__(self,*,phone_visual,trace_failed_read=False,**options):
        if not callable(phone_visual)or options.get('overlap_readback',False)is not False:
            raise TvSceneError('tv_scene_config_invalid')
        super().__init__(**options)
        self._phone_visual=phone_visual;self._last_visual=(0,float('-inf'))
        self._trace_failed_read=trace_failed_read is True

    async def _read_visual(self,before,after):
        await self._authorize();value=await self._phone_visual();await self._authorize()
        if (type(value)is not PhoneVisualEvidence or value.source_session!=self._phone_session
                or value.context!=self._context or type(value.sequence)is not int
                or value.sequence!=before.sequence+1 or value.sequence<=self._last_visual[0]
                or not _finite(value.admitted_at)or not value.captured_at<=value.admitted_at<=self._now()):
            raise TvSceneError('tv_scene_visual_unowned')
        self._recent(value.started_at,value.captured_at,max(after,before.captured_at,self._last_visual[1]))
        return value,_signature(value,_VISUAL)

    async def observe(self,*,after,wait_only_unknown=False):
        if type(wait_only_unknown)is not bool:raise TvSceneError('tv_scene_unknown')
        if self._held:raise TvSceneError('tv_scene_held')
        if self._busy:raise TvSceneError('tv_scene_busy')
        if not _finite(after)or after<self._after or after>self._now():raise TvSceneError('tv_scene_stale')
        self._busy=True;self._last_app_observation=None;self._after=after;visual_task=None
        # Diagnostic clock only. No new sample, authority check, retry, or
        # change to existing frame or lease clocks. Parallel spans may overlap.
        trace=self._trace_failed_read
        timings={}
        phase='phone_pre';started=mark=time.perf_counter() if trace else 0
        def advance(next_phase):
            nonlocal phase,mark
            if trace:
                now=time.perf_counter();timings[phase]=round(1000*(now-mark));mark=now
            phase=next_phase
        async def timed_visual(before):
            tick=time.perf_counter()
            try:return await self._read_visual(before,after)
            finally:timings['phone_visual']=round(1000*(time.perf_counter()-tick))
        failure=None;completed=False
        try:
            before=await self._read_phone(after)
            before_signature=_signature(before,_PHONE)
            advance('pre_capture_guard')
            await self._authorize();self._recent(before.started_at,before.captured_at,after)
            visual_task=asyncio.create_task(timed_visual(before) if trace else self._read_visual(before,after))
            advance('obs_frame')
            frame=await self._capture()
            # A completed failed image cannot produce a scene. Do not start
            # unrelated OCR/guard work that can mask that original failure.
            # Successful/pending images retain every existing authorization;
            # failure/cancellation still reaches the owned drain below.
            if visual_task.done():
                advance('phone_visual_result_after_capture');visual_task.result()
            advance('capture_admission')
            await self._authorize()
            self._check_frame(frame,max(after,before.captured_at))
            frame_signature=_signature(frame,_FRAME);original_png=frame.png
            advance('ocr')
            words=await self._recognize(frame.png)
            if visual_task.done():
                advance('phone_visual_result_after_ocr');visual_task.result()
            advance('ocr_admission')
            await self._authorize()
            self._check_frame(frame,max(after,before.captured_at))
            advance('tv_derivation')
            native,editor,app_view=self._derive_frame(frame,words)
            recognized_at=self._now()
            if(app_view is None and native.page=='unknown'and editor.page=='unknown'
                    and editor!=TvReadout(outcome='loading')and not wait_only_unknown):raise TvSceneError('tv_scene_unknown')
            advance('phone_visual_join')
            visual,visual_signature=await visual_task
            # POST-facts cannot be requested before BOTH complete image and
            # all TV/OCR/pixel derivation. Image stays its original phase1.
            advance('phone_post')
            following=await self._read_phone(max(recognized_at,visual.admitted_at))
            following_signature=_signature(following,_PHONE)
            advance('scene_admission')
            if (following.sequence!=visual.sequence+1 or before.keyboard is not following.keyboard):
                raise TvSceneError('tv_scene_phone_changed')
            await self._authorize()
            if (_signature(before,_PHONE)!=before_signature or _signature(visual,_VISUAL)!=visual_signature
                    or _signature(following,_PHONE)!=following_signature
                    or _signature(frame,_FRAME)!=frame_signature or frame.png is not original_png):
                raise TvSceneError('tv_scene_visual_unowned')
            self._recent(before.started_at,before.captured_at,after)
            self._check_frame(frame,max(after,before.captured_at))
            self._recent(visual.started_at,visual.captured_at,before.captured_at)
            self._recent(following.started_at,following.captured_at,max(recognized_at,visual.admitted_at))
            observed=self._now();self._last_frame=frame.sequence,frame.captured_at
            self._last_visual=visual.sequence,visual.captured_at
            value=TvScene(frame.session,frame.source_uuid,self._context,frame.sequence,
                frame.started_at,frame.captured_at,observed,following,before,native,editor,visual,
                freshness_policy=self._freshness_policy)
            if app_view is not None:self._last_app_observation=(value,app_view)
            completed=True
            return value
        except BaseException as error:
            self._held=True
            if not isinstance(error,Exception):raise
            if trace:
                failure=phase
                advance('cleanup')
            if isinstance(error,TvSceneError):raise
            raise TvSceneError('tv_scene_unavailable')from None
        finally:
            try:
                if visual_task is not None:
                    if not visual_task.done():visual_task.cancel()
                    await _await_owned(asyncio.gather(visual_task,return_exceptions=True))
            finally:
                self._busy=False
                if trace and completed:
                    advance('done')
                    try:
                        logging.getLogger(__name__).info(
                            'jio_tv_approved_read result=ready elapsed_ms=%d spans_ms=%s',
                            round(1000*(time.perf_counter()-started)),timings)
                    except Exception:pass
                if failure is not None:
                    advance('done')
                    try:
                        logging.getLogger(__name__).warning(
                            'jio_tv_approved_read stalled_at=%s elapsed_ms=%d spans_ms=%s',
                            failure,round(1000*(time.perf_counter()-started)),timings)
                    except Exception:pass
