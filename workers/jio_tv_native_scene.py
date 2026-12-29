"""Retained native scene resources for an explicitly qualified TV runtime.

This is NOT a production input factory or admission setting. The trusted caller
must separately admit the physical source/schema/device association and retain
the job/device fence. Source authority here is read authorization, never a
favorable job/input grant. Controllers still recheck their real ownership and
ORIGINAL scene age immediately before physical dispatch.
"""
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
import math
import logging
import threading
import time

from workers.jio_tv_async_owner import TvAsyncOwner
from workers.jio_tv_framed_phone import _binding
from workers.jio_tv_obs import ObsCapture, ObsSettings, _qualified_png_quality
from workers.jio_tv_ocr_process import WarmLocalOcrProcess
from workers.jio_tv_observer import _await_owned
from workers.jio_tv_phone_state import PhoneSnapshotBinding
from workers.jio_tv_scene import TvSceneObserver,TvScene,PhoneVisualEvidence
from workers.jio_tv_three_phase_phone import TvThreePhasePhone
from workers.jio_tv_three_phase_scene import TvThreePhaseSceneObserver,ThreePhasePhoneAdapter
from workers.jio_tv_scene_read_bracket import TvSceneReadBracket,TvSceneReadBracketFailure
from workers.jio_tv_freshness import seal_freshness,freshness_limit,scene_freshness,TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy
from workers.jio_tv_phone import PhoneSample
from workers.jio_tv_warm_phone import TvWarmPhonePair, TvWarmPhonePairAdapter
from workers.jio_tv_visual_phone import TvVisualPhoneReader,TvVisualPhonePair,TvVisualPhoneAdapter
from workers.jio_tv_compact_visual import TvCompactVisualPair,TvCompactVisualAdapter,read_bundled_controls


class TvNativeSceneError(RuntimeError):
    def __init__(self, code="tv_native_scene_unqualified"):
        self.code = code
        super().__init__(code)


class _FreshReadRequired(BaseException):
    """Internal control signal: no input and no expired scene is returned."""


@dataclass(frozen=True)
class TvNativeSceneFailure:
    """Bounded non-private diagnostic only, never readiness or input proof."""
    phase: str
    reason: str


_SAFE_FAILURE_REASONS=frozenset({
    'tv_warm_phone_open_timeout','tv_warm_phone_greeting_eof','tv_warm_phone_greeting_invalid',
    'tv_warm_phone_open_unowned','tv_warm_phone_spawn_failed','tv_warm_phone_open_failed',
    'tv_compact_phone_authority','tv_compact_phone_read_failed','tv_compact_phone_wire_invalid',
    'tv_compact_phone_state_changed','tv_compact_phone_exit_unproved','tv_compact_phone_facts_over_limit',
    'tv_compact_phone_image_invalid','tv_compact_phone_controls_unqualified','tv_compact_phone_deadline',
    'tv_scene_stale','tv_scene_unowned','tv_scene_phone_unowned','tv_scene_frame_unowned',
    'tv_scene_unknown','tv_scene_phone_changed','tv_scene_readback_unordered','tv_scene_app_unqualified',
    'tv_scene_app_conflict','tv_native_scene_drain_unproved','tv_scene_visual_unowned',
    'tv_three_phase_held','tv_three_phase_authority','tv_three_phase_read_failed','tv_three_phase_wire_invalid',
    'tv_three_phase_state_changed','tv_three_phase_image_invalid','tv_three_phase_exit_unproved',
    'tv_three_phase_controls_unqualified','tv_three_phase_deadline','tv_three_phase_unqualified',
    'tv_scene_read_bracket_held','tv_three_phase_native_failed','tv_freshness_policy_unqualified',
    'tv_ocr_timeout','tv_ocr_process_failed','tv_ocr_config_invalid',
    'obs_transport_unavailable','obs_frame_timeout','obs_request_failed','obs_source_changed','obs_source_unqualified',
    'obs_source_inactive','obs_route_changed','obs_route_unqualified','obs_protocol_invalid',
    'obs_auth_required','obs_server_disabled','obs_config_unavailable','obs_dependency_missing'})


def _name(value):
    return type(value) is str and 1 <= len(value) <= 160 and all(ord(c) >= 32 for c in value)


@dataclass(frozen=True)
class TvNativeSceneBinding:
    qualification_id: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone: PhoneSnapshotBinding = field(repr=False)

    def require_valid(self):
        try:
            _binding(self.phone)
            if not _name(self.qualification_id) or not _name(self.source_uuid):
                raise ValueError
        except Exception:
            raise TvNativeSceneError("tv_native_scene_config_invalid") from None


@dataclass(frozen=True)
class TvNativeSceneIdentity:
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone_session: str = field(repr=False)
    context: str = field(repr=False)
    qualification_id: str = field(repr=False)


class TvNativeSceneSession:
    """One OBS/OCR lifetime, fresh two-sample phone child PER observation.

    Never reconnect a failed source, restart its epochs, rebase a watermark or
    reset phone sequences. Read-only source authority is checked throughout;
    the outer runtime owns the real job/device fence until final cleanup.
    """
    def __init__(self, *, binding, obs_settings, source_name, adb_path, authority,
                 ocr_options=None, clock=time.perf_counter, capture_factory=ObsCapture,
                 ocr_factory=WarmLocalOcrProcess, phone_factory=TvWarmPhonePair,
                 visual_phone=False,decode_gallery=None,visual_compressed=False,visual_compact=False,
                 visual_window_bundle=False,decode_app_frame=None,obs_png_quality=None,allow_phone_keyboard=False,
                 three_phase_visual=False,read_authorization=None,freshness_policy=None,raw_phone_image=False,
                 separate_phone_warmup=False,binary_raw_phone=False,retry_expired_read=False,
                 retry_standby_read=False):
        try:
            if type(binding) is not TvNativeSceneBinding or type(obs_settings) is not ObsSettings:
                raise ValueError
            binding.require_valid()
            self._freshness_policy=freshness_policy
            self._freshness_seal=seal_freshness(freshness_policy,qualification_id=binding.qualification_id)
            if freshness_policy is not None and(not three_phase_visual or read_authorization is None):raise ValueError
            if type(freshness_policy)is TvStandbyFreshnessPolicy and retry_standby_read is not True:raise ValueError
            if (not _name(source_name) or type(adb_path) is not str or not adb_path or "\0" in adb_path
                    or any(not callable(port) for port in (authority, clock, capture_factory, ocr_factory, phone_factory))
                    or type(visual_phone) is not bool or type(visual_compressed)is not bool
                    or type(visual_compact)is not bool or(visual_compact and not visual_phone)
                    or(type(visual_window_bundle)is not bool or(visual_window_bundle and not visual_compact))
                    or(type(allow_phone_keyboard)is not bool or(allow_phone_keyboard and not
                        (visual_phone and visual_compact and visual_window_bundle)))
                    or(type(three_phase_visual)is not bool or(three_phase_visual and not
                        (visual_phone and visual_compact and visual_window_bundle)))
                    or(type(raw_phone_image)is not bool or(raw_phone_image and not three_phase_visual))
                    or(type(separate_phone_warmup)is not bool or(separate_phone_warmup and
                        (not three_phase_visual or read_authorization is None)))
                    or(type(binary_raw_phone)is not bool or(binary_raw_phone and
                        (not raw_phone_image or read_authorization is None)))
                    or(type(retry_expired_read)is not bool or(retry_expired_read and(
                        not separate_phone_warmup or not raw_phone_image
                        or type(freshness_policy)not in(TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy))))
                    or type(retry_standby_read)is not bool or(retry_standby_read and not retry_expired_read)
                    or(read_authorization is not None and(not three_phase_visual
                        or type(read_authorization)is not TvSceneReadBracket
                        or read_authorization.binding is not binding
                        or read_authorization.authority is not authority
                        or read_authorization.clock is not clock
                        or read_authorization.freshness_policy is not freshness_policy))
                    or not _qualified_png_quality(obs_png_quality)
                    or (decode_gallery is not None and not callable(decode_gallery))
                    or (decode_app_frame is not None and not callable(decode_app_frame))
                    or (ocr_options is not None and (type(ocr_options) is not dict
                        or not set(ocr_options) <= {"timeout", "startup_timeout", "dependency_dir", "python_executable"}))):
                raise ValueError
        except Exception:
            raise TvNativeSceneError("tv_native_scene_config_invalid") from None
        self._binding, self._clock = binding, clock
        self._settings, self._source_name, self._adb = obs_settings, source_name, adb_path
        self._authority = authority
        self._capture_factory, self._ocr_factory, self._phone_factory = capture_factory, ocr_factory, phone_factory
        self._ocr_options = dict(ocr_options or {})
        self._visual_phone,self._decode_gallery=visual_phone,decode_gallery
        self._visual_compressed=visual_compressed
        self._visual_compact=visual_compact
        self._visual_window_bundle=visual_window_bundle
        self._allow_phone_keyboard=allow_phone_keyboard
        self._three_phase_visual=three_phase_visual
        self._raw_phone_image=self._original_raw_phone_image=raw_phone_image
        self._retry_expired_read=self._original_retry_expired_read=retry_expired_read
        self._retry_standby_read=self._original_retry_standby_read=retry_standby_read
        self._separate_phone_warmup=self._original_separate_phone_warmup=separate_phone_warmup
        self._binary_raw_phone=self._original_binary_raw_phone=binary_raw_phone
        self._read_authorization=read_authorization
        self._original_read_authorization=read_authorization
        self._read_authorization_replacement=None
        self._decode_app_frame=decode_app_frame
        self._clear_confirmation_target=None
        self._obs_png_quality=obs_png_quality
        self._last_phone_controls=None
        self._last_phone_origin=None
        self._last_scene_phone=None
        self._control_reader=None
        self._thread = threading.current_thread()
        self._loop = None
        self._stack = AsyncExitStack()
        self._capture = self._ocr = self._observer = self._adapter = None
        self._pair = None
        self._identity = None
        self._used = self._held = self._busy = self._closing = self._closed = False
        self._close_attempted = self._drained = False
        self._idle = asyncio.Event()
        self._idle.set()
        self._phone_sequence = 0
        self._last_clock = self._after = -math.inf
        self._failure = None
        self.read_retry_count=0
        self.unknown_read_retry_count=0

    @property
    def last_failure(self):
        # Readable after owned cleanup; exposes no source, account, native
        # output, exception message, timestamps or exception objects.
        return self._failure

    def _record_failure(self, phase, error):
        if self._failure is not None:
            return
        reason='unavailable';seen=set()
        # Sanitizing layers deliberately hide exception messages. Retain
        # ONLY an exact known public reason from the original bounded chain.
        while isinstance(error,BaseException)and id(error)not in seen and len(seen)<6:
            # Do not execute an exception's custom code property/getattr from
            # inside cleanup. Known producers store their public code as data.
            seen.add(id(error));attributes=BaseException.__dict__['__dict__'].__get__(error)
            code=attributes.get('code')if type(attributes)is dict else None
            if type(code)is str and code in _SAFE_FAILURE_REASONS:
                reason=code
            error=BaseException.__dict__['__context__'].__get__(error)
        self._failure=TvNativeSceneFailure(phase,reason)
        public_phase=phase if type(phase)is str and phase in{
            'open_source_authority','open_capture','open_source_identity','open_source_route','open_OCR','open_capture_refresh',
            'open_final_source_guard','open_observer','scene_eligibility','phone_pair_open',
            'phone_pair_authorization','phone_pair_warmup_boundary','paired_scene','phone_pair_drain',
            'paired_phone_initial_guard','paired_phone_binding','paired_phone_age','paired_phone_final_guard',
            'paired_phone_post_guard_binding','paired_phone_post_guard_age','app_observation_binding','phone_controls_binding',
            'final_scene_guard','whole_scene_age','read_authorization_finish','phone_eligibility',
            'phone_controls_read','final_phone_guard','whole_phone_age'}else'unavailable'
        try:
            logging.getLogger(__name__).warning('jio_tv_scene held phase=%s reason=%s',public_phase,reason)
        except Exception:pass

    def _now(self):
        value = self.clock()
        if (type(value) not in (float, int) or not math.isfinite(value)
                or value < self._last_clock):
            raise TvNativeSceneError()
        self._last_clock = value
        return value

    @property
    def binding(self):
        return self._binding

    @property
    def clock(self):
        return self._clock

    @property
    def freshness_policy(self):return self._freshness_policy

    def freshness_seconds(self):
        return freshness_limit(self._freshness_policy,self._freshness_seal,
            qualification_id=self.binding.qualification_id)

    def _same_context(self):
        return (threading.current_thread() is self._thread
            and (self._loop is None or asyncio.get_running_loop() is self._loop))

    def _same_source(self):
        return (self._retry_expired_read is self._original_retry_expired_read
            and self._retry_standby_read is self._original_retry_standby_read
            and self._raw_phone_image is self._original_raw_phone_image
            and self._separate_phone_warmup is self._original_separate_phone_warmup
            and self._binary_raw_phone is self._original_binary_raw_phone
            and (self._identity is None or (self._capture._session==self._identity.source_session
            and self._capture._source_uuid==self._identity.source_uuid==self.binding.source_uuid)))

    def _authorize_read(self):
        bracket=self._original_read_authorization
        if self._read_authorization is not bracket:
            if bracket is not None:bracket.abort()
            raise TvNativeSceneError()
        if bracket is None:return self._authority(self.binding)
        if (bracket.binding is not self.binding or bracket.authority is not self._authority
                or bracket.clock is not self.clock):
            bracket.abort();raise TvNativeSceneError()
        return bracket.authorize(self.binding)

    async def _guard(self):
        self.freshness_seconds()
        if (not self._same_context() or not self._same_source() or self._held or self._closing or self._closed
                or self._authorize_read() is not True):
            raise TvNativeSceneError()
        self.binding.require_valid()
        return True

    @property
    def identity(self):
        if self._identity is None or self._held or self._closing or self._closed:
            raise TvNativeSceneError()
        return self._identity

    @property
    def drained(self):
        return self._drained is True

    async def _drain_resources(self):
        self._last_scene_phone=None
        self._last_phone_origin=None
        if self._close_attempted:
            if not self._drained:
                raise TvNativeSceneError("tv_native_scene_drain_unproved")
            return
        self._close_attempted = True
        try:
            await _await_owned(self._stack.aclose())
            if self._control_reader is not None:
                await self._control_reader.close()
            if self._pair is not None and self._pair.drained is not True:
                raise TvNativeSceneError("tv_native_scene_drain_unproved")
            self._drained = self._closed = True
        except asyncio.CancelledError:
            self._held = True
            # Cancellation is not an affirmative cleanup receipt.
            raise asyncio.CancelledError() from None
        except Exception:
            self._held = True
            raise TvNativeSceneError("tv_native_scene_drain_unproved") from None

    async def open(self, *, before_capture=None):
        if self._used or self._busy or self._closed or (before_capture is not None and not callable(before_capture)):
            raise TvNativeSceneError()
        self._used = self._busy = True
        self._idle.clear()
        phase='open_source_authority'
        try:
            self._loop = asyncio.get_running_loop()
            await self._guard()
            if before_capture is not None:
                phase='open_OCR'
                self._ocr=await self._stack.enter_async_context(self._ocr_factory(**self._ocr_options))
                phase='open_capture_refresh'
                await self._guard()
                # Startup is before source refresh and before any frame clock.
                # A failed startup cannot touch the source or dispatch input.
                if before_capture()!='ready':raise TvNativeSceneError()
                await self._guard()
            capture_options={'clock':self.clock,'batch_capture':True}
            if (type(self._freshness_policy) in (TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy)
                    and self.freshness_seconds()==20):
                # Owner-approved 20s response bound, only on the qualified 20s
                # frame path. Handshake/source RPCs retain 2s. Original whole-
                # scene freshness, timestamps and lease deadlines still apply.
                capture_options['frame_response_seconds']=20
            if self._obs_png_quality is not None:
                capture_options['png_compression_quality']=self._obs_png_quality
            phase='open_capture'
            capture = self._capture_factory(self._settings,self._source_name,**capture_options)
            self._capture = self._stack.enter_context(capture)
            phase='open_source_identity'
            if self._capture._source_uuid != self.binding.source_uuid:
                raise TvNativeSceneError()
            phase='open_source_route'
            route = self._capture.inspect_source_route()
            if route.program != "enabled_direct":
                raise TvNativeSceneError()
            if before_capture is None:
                phase='open_OCR'
                self._ocr = await self._stack.enter_async_context(self._ocr_factory(**self._ocr_options))
            phase='open_final_source_guard'
            await self._guard()
            phase='open_observer'
            self._identity = TvNativeSceneIdentity(self._capture._session, self.binding.source_uuid,
                self.binding.phone.source_session, self.binding.phone.context, self.binding.qualification_id)
            self._observer=self._new_observer()
            return True
        except BaseException as error:
            self._record_failure(phase,error)
            self._held = True
            await self._drain_resources()
            if not isinstance(error, Exception):
                raise
            from workers.jio_tv_verify import verify_failure
            held = TvNativeSceneError()
            held.tv_verify_diagnostic = verify_failure(error, phase=phase)
            raise held from None
        finally:
            self._busy = False
            self._idle.set()

    async def _phone(self):
        if self._adapter is None:
            raise TvNativeSceneError()
        return await self._adapter.read(after=self._after)

    async def _visual(self):
        if not self._three_phase_visual or type(self._adapter)is not ThreePhasePhoneAdapter:
            raise TvNativeSceneError()
        return await self._adapter.visual(after=self._after)

    def _new_observer(self):
        observer=TvThreePhaseSceneObserver if self._three_phase_visual else TvSceneObserver
        options=({'phone_visual':self._visual,'trace_failed_read':self._retry_standby_read or (
                    type(self._freshness_policy)is TvFunctionalFreshnessPolicy and self.freshness_seconds()==20)}
                 if self._three_phase_visual else{'overlap_readback':True})
        return observer(capture=self._capture.capture_async,recognize=self._ocr.recognize,
            phone=self._phone,guard=self._guard,source_session=self._identity.source_session,
            source_uuid=self._identity.source_uuid,phone_session=self._identity.phone_session,
            context=self._identity.context,clock=self.clock,**options,freshness_policy=self._freshness_policy,
            decode_app_frame=self._decode_bound_app_frame if self._decode_app_frame is not None else None,
            app_qualification_id=self.binding.qualification_id if self._decode_app_frame is not None else None)

    def _retryable_read_failure(self,failure,*,early=False):
        if type(failure)is not TvSceneReadBracketFailure or failure.reason!='read_deadline_exceeded':return False
        return (failure.phase in {'finish_before','finish_after_guard'}
            or early and failure.phase in {'authorize_before','begin_before','begin_after_guard'})

    def _discard_expired_read(self,phase,*,keypad_read=False):
        try:return self._replace_expired_read(phase,keypad_read=keypad_read)
        except Exception:return False  # Diagnostic recovery must never skip owned cleanup.

    def owns_read_authorization_handoff(self, previous):
        """Local association only; NEVER freshness, ownership or input proof.

        Ports may follow only the exact predecessor replaced by this session's
        existing expired-READ recovery. Arbitrary pointer swaps, changed ports,
        source epochs or failed replacement reads still hold. No old sample,
        time, key acknowledgement or provider result is carried forward.
        """
        current=self._original_read_authorization
        if (threading.current_thread()is not self._thread or self._held or self._closed
                or self._closing or self._busy or not self._same_source()
                or self._read_authorization is not current):return False
        if previous is current:return True
        fact=self._read_authorization_replacement
        if(type(fact)is not tuple or len(fact)!=7 or fact[0]is not previous
                or fact[1]is not current or type(fact[5])is not int
                or fact[5]!=self.read_retry_count or type(previous)is not TvSceneReadBracket
                or type(current)is not TvSceneReadBracket):return False
        old_ports,new_ports,failure=fact[2:5]
        if (previous._ports is not old_ports or current._ports is not new_ports
                or previous.last_failure is not failure or type(fact[6])is not bool
                or not self._retryable_read_failure(failure,early=fact[6])
                or not previous._held or previous._active or previous._warming or previous._busy
                or current._held or current._active or current._warming or current._busy
                or current.binding is not self.binding or current.authority is not self._authority
                or current.clock is not self.clock or current.freshness_policy is not self._freshness_policy):return False
        for bracket,ports in ((previous,old_ports),(current,new_ports)):
            if (type(ports)is not tuple or len(ports)!=6
                    or any(a is not b for a,b in zip((bracket.binding,bracket.authority,
                        bracket._local,bracket._expiry,bracket.clock,bracket._utc),ports))):return False
        if any(a is not b for a,b in zip(old_ports,new_ports)):return False
        return (current._last_clock>=previous._last_clock and current._last_utc is not None
            and previous._last_utc is not None and current._last_utc>=previous._last_utc)

    def _replace_expired_read(self,phase,*,keypad_read=False):
        """One NEW read bracket, never revive an expired permit/source/frame.

        A fully drained phone child and exact read-deadline failure are
        required. Only idle standby or explicit keypad navigation can retry
        an early read deadline. This never repeats a navigation key.
        The OBS/OCR source epoch stays open and unchanged. New PRE,
        image and POST follow a fresh full authority check; input callbacks,
        provider receipts, original lease and5s scene limits remain untouched.
        """
        old=self._original_read_authorization
        early=self._retry_standby_read or keypad_read
        if (not self._retry_expired_read or not self._same_context()or not self._same_source()
                or self._held or self._closed or self._closing or self._close_attempted
                or phase not in ({'read_authorization_finish','paired_scene','phone_pair_warmup_boundary',
                    'final_scene_guard'}if early else {'read_authorization_finish'})
                or type(old)is not TvSceneReadBracket
                or self._read_authorization is not old or old.binding is not self.binding
                or old.authority is not self._authority or old.clock is not self.clock
                or old.freshness_policy is not self._freshness_policy
                or type(self._freshness_policy)not in(TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy)
                or not old._held or old._active or old._warming or old._busy
                or self._pair is None or self._pair.drained is not True
                or(self._adapter is not None and not early)):return False
        fact=old.last_failure
        if(not self._retryable_read_failure(fact,early=early)
                or any(current is not expected for current,expected in zip(
                    (old.binding,old.authority,old._local,old._expiry,old.clock,old._utc),old._ports))):return False
        observer=self._observer
        if type(observer)is not TvThreePhaseSceneObserver or observer._busy:return False
        if observer._held:
            if not early:return False
            # Only the read child has been discarded. Use a NEW observer on
            # the exact same live capture/OCR resources, without lowering any
            # sequence/timestamp floors or releasing old controls to input.
            replacement=self._new_observer()
            replacement._last_frame=observer._last_frame
            replacement._last_phone=observer._last_phone
            replacement._last_visual=observer._last_visual
            replacement._after=observer._after
            self._observer=replacement
            self._phone_sequence=max(self._phone_sequence,observer._last_phone[0],observer._last_visual[0])
        new=TvSceneReadBracket(binding=old.binding,authority=old.authority,local_scope=old._local,
            lease_until=old._expiry,clock=old.clock,utc_clock=old._utc,freshness_policy=self._freshness_policy)
        # Preserve monotonic/UTC floors across independent reads. A clock
        # reversal cannot be hidden by construction of the new bracket.
        new._last_clock=old._last_clock;new._last_utc=old._last_utc
        self._last_scene_phone=self._last_phone_controls=self._last_phone_origin=None
        self._observer._last_app_observation=None
        self._adapter=None
        self.read_retry_count+=1
        self._read_authorization_replacement=(old,new,old._ports,new._ports,old.last_failure,self.read_retry_count,early)
        self._read_authorization=self._original_read_authorization=new
        try:logging.getLogger(__name__).warning('jio_tv_scene discarded expired read; acquiring one new frame')
        except Exception:pass
        return True

    async def observe_keypad(self,*,after):
        """One read-only reacquisition for the already owned OTP keypad phase."""
        if not self._retry_expired_read:raise TvNativeSceneError()
        return await self._observe_with_retry(after=after,wait_only_unknown=False,keypad_read=True)

    async def observe(self, *, after, wait_only_unknown=False):
        return await self._observe_with_retry(after=after,wait_only_unknown=wait_only_unknown,keypad_read=False)

    async def _observe_with_retry(self,*,after,wait_only_unknown,keypad_read):
        # ONE extra pure observation, shared with the existing expired-read
        # budget. A transient unrecognized frame may finish its full paired
        # read privately, but is NEVER returned as an input-authorizing scene.
        retry_unknown=(not wait_only_unknown and not keypad_read
            and self._retry_expired_read is True and self._original_retry_expired_read is True
            and type(self._freshness_policy)is TvFunctionalFreshnessPolicy
            and self.freshness_seconds()==20)
        for attempt in range(2):
            try:
                value=await self._observe_once(after=after,wait_only_unknown=wait_only_unknown or retry_unknown,
                    allow_read_retry=attempt==0,keypad_read=keypad_read)
            except _FreshReadRequired:
                after=self._now()  # New acquisition watermark, not a rebased old sample.
                continue
            if retry_unknown:
                from workers.jio_tv_observer import TvReadout
                app=self._observer.last_app_observation
                unknown=(app is None and value.native.page=='unknown'and value.editor.page=='unknown'
                    and value.editor!=TvReadout(outcome='loading'))
                if unknown:
                    # The first pair is drained, all source/lease/clock floors
                    # stay intact, and a NEW full guard runs before capture.
                    self._last_scene_phone=self._last_phone_controls=self._last_phone_origin=None
                    if attempt==0:
                        self.unknown_read_retry_count+=1;after=self._now()
                        continue
                    error=TvNativeSceneError('tv_scene_unknown')
                    self._record_failure('paired_scene',error)
                    self._held=True;await self._drain_resources()
                    from workers.jio_tv_verify import TvVerifyFailure
                    error.tv_verify_diagnostic=TvVerifyFailure('paired_scene','tv_scene_unknown')
                    raise error from None
            return value
        raise TvNativeSceneError()

    async def _observe_once(self, *, after, wait_only_unknown=False,allow_read_retry=False,keypad_read=False):
        if type(wait_only_unknown)is not bool:raise TvNativeSceneError()
        if self._busy:
            raise TvNativeSceneError("tv_native_scene_busy")
        if self._observer is None or self._held or self._closed or self._closing:
            raise TvNativeSceneError()
        self._busy = True
        self._last_scene_phone=None
        self._last_phone_origin=None
        self._idle.clear()
        phase='scene_eligibility'
        try:
            if self._separate_phone_warmup is not self._original_separate_phone_warmup:
                raise TvNativeSceneError()
            if (type(after) not in (float, int) or not math.isfinite(after)
                    or after < self._after or after > self._now()):
                raise TvNativeSceneError()
            self._after = after
            await self._guard()
            phase='phone_pair_open'
            if self._three_phase_visual:
                pair_factory=TvThreePhasePhone
                pair_options={'decode_gallery':self._decode_gallery,'allow_phone_keyboard':self._allow_phone_keyboard,
                    'freshness_policy':self._freshness_policy}
                if self._raw_phone_image:pair_options['raw_phone_image']=True
                if self._binary_raw_phone:pair_options['binary_raw_phone']=True
            else:
                pair_factory=(TvCompactVisualPair if self._visual_compact else TvVisualPhonePair)if self._visual_phone else self._phone_factory
                pair_options={'decode_gallery':self._decode_gallery,'compressed':self._visual_compressed} if self._visual_phone else {}
                if self._visual_window_bundle:pair_options['window_bundle']=True
                if self._allow_phone_keyboard:pair_options['allow_phone_keyboard']=True
            if self._read_authorization is not None:
                # Warmup is read-only too. Its local callbacks must be inside
                # the SAME bounded bracket, not six fresh network roundtrips
                # inside the phone greeting deadline. Start BEFORE allocating
                # a pair so a denied PRE guard owns no undrained child object.
                # Default greeting still counts toward the original2s/3s.
                # Explicit separate warmup gets its own finite greeting-only
                # stage; no scene sample exists before the next fresh guard.
                phase='phone_pair_authorization'
                if self._separate_phone_warmup:self._read_authorization.begin_phone_warmup()
                else:self._read_authorization.begin()
            phase='phone_pair_open'
            self._pair = pair_factory(adb_path=self._adb, binding=self.binding.phone,
                    authority=self._guard, local_scope=self._local, clock=self.clock,
                    sequence_start=self._phone_sequence,**pair_options)
            async with self._pair as reader:
                if self._separate_phone_warmup:
                    # Greeting only: no earlier sample/controls may be rebased
                    # into this observation. Keep exact native reader/binding.
                    phase='phone_pair_warmup_boundary'
                    if (type(reader)is not TvThreePhasePhone or reader._binding is not self.binding.phone
                            or reader._entered is not True or type(reader._index)is not int or reader._index!=0
                            or type(reader._samples)is not list or len(reader._samples)!=3
                            or any(value is not None for value in reader._samples)
                            or type(reader._seals)is not list or len(reader._seals)!=3
                            or any(value is not None for value in reader._seals)
                            or reader.controls is not None):raise TvNativeSceneError()
                    self._read_authorization.begin_after_phone_warmup()
                adapter=(ThreePhasePhoneAdapter if self._three_phase_visual else
                    (TvCompactVisualAdapter if self._visual_compact else TvVisualPhoneAdapter)if self._visual_phone else TvWarmPhonePairAdapter)
                self._adapter = adapter(reader=reader, binding=self.binding.phone,
                    schema_guard=self._local, clock=self.clock)
                phase='paired_scene'
                value = (await self._observer.observe(after=after,wait_only_unknown=True)
                    if wait_only_unknown else await self._observer.observe(after=after))
                if self._three_phase_visual:
                    image=reader._samples[1];visual=value.phone_visual
                    if (type(visual)is not PhoneVisualEvidence or not reader.owns_phase(image)
                            or (visual.source_session,visual.context,visual.sequence,visual.started_at,
                                visual.captured_at,visual.admitted_at)!=(image.binding.source_session,
                                image.binding.context,image.sequence,image.started_at,image.captured_at,image.admitted_at)
                            or value.phone.sequence!=image.sequence+1
                            or not image.admitted_at<value.phone.started_at):
                        raise TvNativeSceneError()
                phase='phone_pair_drain'
            self._adapter = None
            if reader.drained is not True:
                raise TvNativeSceneError("tv_native_scene_drain_unproved")
            phase='final_scene_guard'
            await self._guard()
            # Closing the finite child cannot relabel the original scene as
            # fresh. Include cleanup/final read authorization in its age.
            if not self._local():
                raise TvNativeSceneError()
            now = self._now()
            phase='whole_scene_age'
            if now - value.phone_before.started_at > scene_freshness(value,self._freshness_policy,self._freshness_seal):
                raise TvNativeSceneError()
            phase='phone_controls_binding'
            self._phone_sequence = value.phone.sequence
            if self._visual_phone:
                self._last_phone_controls=reader.controls
                self._last_scene_phone=(value,reader.controls)
                sample=reader.controls
                self._last_phone_origin=(sample,sample.source_session,sample.context,sample.sequence,
                    sample.started_at,sample.captured_at,sample.view,value.phone_before.started_at,
                    sample.view.page,sample.view.controls,sample.view.phone_keyboard)
            if self._read_authorization is not None:
                phase='read_authorization_finish';self._read_authorization.finish()
                if (not self._same_context()or not self._same_source()or self._held or self._closed or self._closing
                        or self._now()-value.phone_before.started_at>self.freshness_seconds()):raise TvNativeSceneError()
            return value
        except BaseException as error:
            if self._original_read_authorization is not None:self._original_read_authorization.abort()
            if allow_read_retry and self._discard_expired_read(phase,keypad_read=keypad_read):
                raise _FreshReadRequired()from None
            self._record_failure(phase,error)
            old=self._original_read_authorization
            if type(old)is TvSceneReadBracket and type(old.last_failure)is TvSceneReadBracketFailure:
                from workers.jio_tv_scene_read_bracket import _PHASES,_REASONS
                fact=old.last_failure
                if fact.phase in _PHASES and fact.reason in _REASONS:
                    try:logging.getLogger(__name__).warning('jio_tv_read_bracket held phase=%s reason=%s',fact.phase,fact.reason)
                    except Exception:pass
            self._held = True
            await self._drain_resources()
            if not isinstance(error, Exception):
                raise
            from workers.jio_tv_verify import verify_failure
            held = TvNativeSceneError()
            held.tv_verify_diagnostic = verify_failure(error, phase=phase)
            raise held from None
        finally:
            self._adapter = None
            self._busy = False
            self._idle.set()

    @property
    def last_phone_controls(self):
        # Read-only saved observation, never a fresh sample or input grant.
        if not self._visual_phone or self._held or self._closed or self._closing:
            raise TvNativeSceneError()
        return self._last_phone_controls

    def phone_controls_origin(self,sample):
        """Original WHOLE scene start of exact controls, not a new timestamp.

        Retaining source metadata after the finite child drains neither revives
        its closed phase receipt nor grants input. Next read/failure/close and
        any changed object/source/context invalidate this association.
        """
        saved=self._last_phone_origin
        if(threading.current_thread()is not self._thread or self._held or self._closed or self._closing or self._busy
                or not self._same_source()or saved is None or sample is not saved[0]or sample is not self._last_phone_controls
                or(sample.source_session,sample.context,sample.sequence,sample.started_at,sample.captured_at,sample.view)!=saved[1:7]
                or sample.view is not saved[6]or(sample.view.page,sample.view.controls,sample.view.phone_keyboard)!=saved[8:]
                or sample.view.controls is not saved[9]):raise TvNativeSceneError()
        return saved[7]

    async def take_paired_phone(self,scene,*,completed_standby_read=False,completed_bounded_read=False):
        """Consume the exact completed scene's phone companion once, no capture.

        Original times/source/sequence remain unchanged. This association is
        invalidated by any next observation, failure or closure. It is not a
        fresh read, input permission or fallback after a failed acquisition.
        """
        if not self._same_context():
            raise TvNativeSceneError('tv_native_scene_context_invalid')
        if (not self._visual_phone or self._observer is None or self._busy
                or self._held or self._closed or self._closing):
            raise TvNativeSceneError()
        self._busy=True;self._idle.clear()
        saved=self._last_scene_phone;self._last_scene_phone=None
        phase='paired_phone_initial_guard'
        try:
            if (type(completed_bounded_read)is not bool or completed_bounded_read and(
                    not self._retry_expired_read or not self._three_phase_visual
                    or type(self._freshness_policy)is not TvFunctionalFreshnessPolicy
                    or self.freshness_seconds()!=20
                    or type(self._original_read_authorization)is not TvSceneReadBracket)
                    or type(completed_standby_read)is not bool or completed_standby_read and(
                    self._retry_standby_read is not True or not self._three_phase_visual
                    or type(self._original_read_authorization)is not TvSceneReadBracket)):
                raise TvNativeSceneError()
            if self._original_read_authorization is None:
                await self._guard()  # Default path unchanged.
            phase='paired_phone_binding'
            if type(saved)is not tuple or len(saved)!=2 or type(scene)is not TvScene or saved[0]is not scene:
                raise ValueError
            sample=saved[1];identity=self.identity
            def paired_same():
                if (not self._same_context()or not self._same_source()or self._held or self._closed or self._closing
                        or self._read_authorization is not self._original_read_authorization):return False
                if self._original_read_authorization is not None:
                    bracket=self._original_read_authorization
                    if (bracket.binding is not self.binding or bracket.authority is not self._authority
                            or bracket.clock is not self.clock or bracket._held or bracket._active
                            or((completed_standby_read or completed_bounded_read)
                                and(bracket._warming or bracket.last_failure is not None))):return False
                image=scene.phone_visual if self._three_phase_visual else scene.phone
                if self._three_phase_visual:
                    if (type(self._pair)is not TvThreePhasePhone or not self._pair.completed_controls_match(sample)
                            or type(image)is not PhoneVisualEvidence or scene.phone.sequence!=image.sequence+1
                            or sample.captured_at!=image.captured_at
                            or not image.captured_at<=image.admitted_at<scene.phone.started_at
                            or sample.view.phone_keyboard is not scene.phone.keyboard):return False
                    image_end=image.admitted_at
                else:
                    if scene.phone_visual is not None:return False
                    image_end=scene.phone.captured_at
                return (type(sample)is PhoneSample and sample is self._last_phone_controls
                    and sample.sequence==image.sequence and sample.source_session==identity.phone_session
                    and sample.context==identity.context and scene.source_session==identity.source_session
                    and scene.source_uuid==identity.source_uuid and scene.context==identity.context
                    and image.source_session==sample.source_session and image.context==sample.context
                    and scene.phone.source_session==sample.source_session and scene.phone.context==sample.context
                    and sample.started_at==image.started_at
                    and scene.phone_before.started_at<sample.started_at<=sample.captured_at
                        <=image_end<=scene.phone.captured_at<=scene.observed_at<=self._now())
            if not paired_same():raise ValueError
            phase='paired_phone_age'
            if self._now()-scene.phone_before.started_at>scene_freshness(scene,self._freshness_policy,self._freshness_seal):
                raise TvNativeSceneError('tv_scene_stale')
            # In explicit bounded-read mode this READ-only association gets
            # one fresh full authority check at its final boundary, rather
            # than the same network check on both sides of pure validation.
            # Consume-before-I/O, original age and all input guards remain.
            phase='paired_phone_final_guard'
            if not (completed_standby_read or completed_bounded_read):
                await self._guard()
            # Exact one-use association only: the successfully completed
            # standby/qualified20 read has JUST finished its full authority bracket.
            # No native I/O/permission is granted here. The following stage,
            # final physical dispatch and READY persistence keep their fresh
            # full guards. All default/order/OTP callers retain the guard.
            phase='paired_phone_post_guard_binding'
            if not paired_same():raise ValueError
            phase='paired_phone_post_guard_age'
            if self._now()-scene.phone_before.started_at>self.freshness_seconds():
                raise TvNativeSceneError('tv_scene_stale')
            return sample
        except BaseException as error:
            # The retained owner sanitizes exception chains. Preserve the
            # FIRST fixed phase/reason before cleanup, just as observe() does.
            # No exception text, native data, timings or new I/O are retained.
            self._record_failure(phase,error)
            self._held=True;await self._drain_resources()
            if not isinstance(error,Exception):raise
            raise TvNativeSceneError('tv_native_phone_pair_unqualified')from None
        finally:
            self._busy=False;self._idle.set()

    async def observe_app(self, *, target_app, action, after):
        # Reject unsupported configuration BEFORE any native source read.
        from workers.jio_tv_app_observation import expected_app_view
        if self._decode_app_frame is None:
            raise TvNativeSceneError('tv_native_app_observer_unavailable')
        try:
            expected = expected_app_view(target_app, action)
        except Exception:
            raise TvNativeSceneError('tv_native_app_observer_unavailable') from None
        value = await self.observe(after=after)
        try:
            observed = self._observer.last_app_observation
            if (type(observed) is not tuple or len(observed) != 2 or observed[0] is not value
                    or (observed[1].page, observed[1].focus, observed[1].target_app) != expected
                    or observed[1].qualification_id != self.binding.qualification_id
                    or not self._local() or self._now()-value.phone_before.started_at > scene_freshness(value,self._freshness_policy,self._freshness_seal)):
                raise ValueError
            return observed
        except BaseException as error:
            self._record_failure('app_observation_binding',error)
            self._held = True
            await self._drain_resources()
            if not isinstance(error, Exception):
                raise
            raise TvNativeSceneError('tv_native_app_observer_unavailable') from None

    def _decode_bound_app_frame(self,frame,words):
        """Generic dialog target comes ONLY from this epoch's actual native ACK."""
        from workers.jio_tv_apps_decoder import TvAppsFrameDecoder
        from workers.jio_tv_app_observation import TvAppFrameReadout
        result=self._decode_app_frame(frame,words)
        if result is not None:
            if type(result)is not TvAppFrameReadout:return result
            if(result.view.page!='app_info'or result.view.target_app!=self._clear_confirmation_target):
                self._clear_confirmation_target=None
            return result
        if(type(self._decode_app_frame)is TvAppsFrameDecoder
                and self._clear_confirmation_target is not None):
            return self._decode_app_frame.decode_confirmation(frame,words,target_app=self._clear_confirmation_target)
        return None

    def note_app_dispatch_ack(self,proof,*,target_app,action,after,executor):
        """Trusted finite executor calls after its exact successful native ACK.

        Not a public target setter, observation, provider receipt or replay
        grant. A new session starts empty; another app/Apps page clears it.
        """
        from workers.jio_tv_app_proof import TvAppDispatchProof
        from workers.jio_tv_activation_executor import TvActivationExecutor
        if(threading.current_thread()is not self._thread or self._held or self._closed or self._closing or self._busy
                or type(executor)is not TvActivationExecutor or executor._session is not self
                or not executor._active or not executor._busy or not executor._native_drained or not executor._client_drained
                or getattr(executor._device,'_tv_activation_executor',None)is not executor
                or executor._acknowledged_app_proof!=(proof,target_app,action,after)
                or type(proof)is not TvAppDispatchProof or proof._identity!=vars(self.identity)
                or proof._freshness_policy is not self.freshness_policy
                or not self._same_source()or self._observer is None):raise TvNativeSceneError()
        observed=self._observer.last_app_observation
        if(type(observed)is not tuple or len(observed)!=2
                or observed!=(proof._scene,proof._view)):raise TvNativeSceneError()
        # Bookkeeping of an ACTUAL acknowledged dispatch, not permission to
        # act using an old frame. Validate the unchanged proof at its exact
        # final approval instant; the next action needs a NEW current proof.
        dispatched=executor._acknowledged_dispatch_at
        if(type(dispatched)not in(int,float)or not math.isfinite(dispatched)
                or not after<dispatched<=self._now()):raise TvNativeSceneError()
        proof.require_current(target_app=target_app,action=action,after=after,now=dispatched)
        if action in{'clear_data','post_clear_data'}:
            self._clear_confirmation_target=target_app
        elif action in{'confirm_clear','post_confirm_clear','open','select_target'}:
            self._clear_confirmation_target=None
    async def observe_phone(self, *, after):
        if (not self._visual_phone or self._observer is None or self._busy
                or self._held or self._closed or self._closing):
            raise TvNativeSceneError()
        self._busy=True;self._idle.clear()
        self._last_scene_phone=None
        self._last_phone_origin=None
        phase='phone_eligibility'
        try:
            await self._guard()
            phase='phone_controls_read'
            origin=None;last_sequence=None
            raw_phone=(self._three_phase_visual and self._raw_phone_image and (
                self._retry_standby_read and type(self._freshness_policy)is TvStandbyFreshnessPolicy
                or self._retry_expired_read and type(self._freshness_policy)is TvFunctionalFreshnessPolicy
                    and self.freshness_seconds()==20))
            if raw_phone:
                # Phone-only menus reuse the SAME qualified raw producer.
                # No OBS capture, OCR, cached controls or new TV checkpoint.
                bracket=self._read_authorization
                if type(bracket)is not TvSceneReadBracket:raise ValueError
                bracket.begin_phone_warmup()
                self._pair=TvThreePhasePhone(adb_path=self._adb,binding=self.binding.phone,
                    authority=self._guard,local_scope=self._local,clock=self.clock,
                    decode_gallery=self._decode_gallery,sequence_start=self._phone_sequence,
                    allow_phone_keyboard=self._allow_phone_keyboard,raw_phone_image=True,
                    freshness_policy=self._freshness_policy)
                async with self._pair as reader:
                    bracket.begin_after_phone_warmup()
                    before=await reader.capture()
                    if before.started_at<=after:raise ValueError
                    await reader.capture()
                    post=await reader.capture()
                bracket.finish()
                sample=reader.controls
                if not reader.completed_controls_match(sample):raise ValueError
                origin=before.started_at;last_sequence=post.sequence
            elif self._visual_window_bundle:
                self._pair=TvCompactVisualPair(adb_path=self._adb,binding=self.binding.phone,
                    authority=self._guard,local_scope=self._local,clock=self.clock,
                    decode_gallery=self._decode_gallery,sequence_start=self._phone_sequence,window_bundle=True,
                    allow_phone_keyboard=self._allow_phone_keyboard,
                    freshness_policy=self._freshness_policy,qualification_id=self.binding.qualification_id)
                sample=await read_bundled_controls(self._pair,after=after)
            else:
                self._control_reader=TvVisualPhoneReader(adb_path=self._adb,binding=self.binding.phone,
                    authority=self._guard,local_scope=self._local,clock=self.clock,
                    decode_gallery=self._decode_gallery,sequence_start=self._phone_sequence,
                    compressed=self._visual_compressed)
                try:
                    sample=await self._control_reader.controls(after=after)
                finally:
                    await self._control_reader.close()
            phase='final_phone_guard'
            await self._guard()
            phase='whole_phone_age'
            if self._now()-(sample.started_at if origin is None else origin)>self.freshness_seconds():
                raise TvNativeSceneError()
            phase='phone_controls_binding'
            self._phone_sequence=sample.sequence if last_sequence is None else last_sequence
            self._last_phone_controls=sample
            self._last_phone_origin=(sample,sample.source_session,sample.context,sample.sequence,
                sample.started_at,sample.captured_at,sample.view,sample.started_at if origin is None else origin,
                sample.view.page,sample.view.controls,sample.view.phone_keyboard)
            return sample
        except BaseException as error:
            self._record_failure(phase,error)
            self._held=True
            await self._drain_resources()
            if not isinstance(error,Exception):raise
            from workers.jio_tv_verify import verify_failure
            held=TvNativeSceneError()
            held.tv_verify_diagnostic=verify_failure(error,phase=phase)
            raise held from None
        finally:
            self._busy=False;self._idle.set()

    def _local(self):
        return (self._same_context() and self._same_source() and not self._held
            and not self._closed and not self._closing
            and self._authorize_read() is True)

    async def close(self):
        if not self._same_context():
            raise TvNativeSceneError("tv_native_scene_context_invalid")
        self._closing = True
        await _await_owned(self._idle.wait())
        await self._drain_resources()

    def open_owner(self):
        """Same owner object is supplied to TvJobRuntime; no default worker hook."""
        owner = TvAsyncOwner(finalize=self.close)
        try:
            owner.call(self.open)
            return owner
        except BaseException:
            owner.close()
            raise
