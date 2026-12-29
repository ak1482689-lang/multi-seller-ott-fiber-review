"""Explicit prepare -> NEW native observation -> one finite guarded PHONE tap.

Slow host preparation runs BEFORE capture, never after aging its baseline.
The final device command STILL checks both current foreground fields before
input. Caller retains the physical fence through native drain/unknown ACK.
No defaults, queue admission, fallback, timestamp rebase or TV keys.
"""
import math
import shlex
import threading
import time
from dataclasses import dataclass
from uuid import uuid4
from workers.jio_tv_phone import PhoneSample
from workers.jio_tv_native_scene import TvNativeSceneSession
from workers.jio_tv_phone_session import TvPhoneControlSession
from workers.jio_tv_compact_visual import TvCompactVisualPair
from workers.jio_tv_three_phase_phone import TvThreePhasePhone
from workers.jio_tv_freshness import seal_freshness,freshness_limit,TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy

class PreparedPhoneTapError(RuntimeError):
    def __init__(self,code='tv_prepared_phone_tap_held'):
        self.code=code;super().__init__(code)


@dataclass(frozen=True)
class PreparedPhoneTapFailure:
    """Bounded diagnosis only; never raw exception/native output or a grant."""
    phase:str
    reason:str


_REMOTE_POINTS={'LEFT':(136,784),'RIGHT':(584,784),'OK':(360,784),
    'UP':(360,560),'DOWN':(360,1008),'BACK':(120,1232),'HOME':(600,1232)}

def _refuse(error,diagnostic=None):
    if not isinstance(error,Exception):raise error
    held=error if type(error)is PreparedPhoneTapError else PreparedPhoneTapError()
    if diagnostic is not None:held.tv_verify_diagnostic=diagnostic
    raise held from None


def _menu_plan(keys):
    from workers.jio_tv_input import compile_key_batch
    return compile_key_batch(keys,{key:_REMOTE_POINTS[key]for key in ('RIGHT','DOWN','OK')},
        tap_interval_ms=500,menu_route=True)

def _foreground_steps(read_command='toybox timeout -s KILL 1 dumpsys window displays'):
    # Deliberately exact demonstrated Window/ActivityRecord prefixes, not a
    # broad package substring or a guessed fallback to another field/schema.
    def extract(field,kind):
        return ('^[[:space:]]*'+field+'='+kind+'{[A-Za-z0-9][A-Za-z0-9]*[[:space:]][[:space:]]*'
            'u[0-9][0-9]*[[:space:]][[:space:]]*\\([A-Za-z0-9_.][A-Za-z0-9_.]*\\)/.*$')
    steps=['set -e','w="$('+read_command+')"']
    for name,field,kind in(('focus','mCurrentFocus','Window'),('app','mFocusedApp','ActivityRecord')):
        line_pattern='/^[[:space:]]*'+field+'=/p'
        steps.append(name+'_rows="$(printf \'%s\\n\' "$w" | toybox sed -n '+shlex.quote(line_pattern)+')"')
        steps.append('[ "$(printf \'%s\\n\' "$'+name+'_rows" | toybox wc -l)" -eq 1 ]')
        expression='s/'+extract(field,kind).replace('/','\\/')+'/\\1/p'
        steps.append(name+'="$(printf \'%s\\n\' "$'+name+'_rows" | toybox sed -n '+shlex.quote(expression)+')"')
    steps.extend(('[ "$focus" = "com.jio.home" ]','[ "$app" = "com.jio.home" ]'))
    return steps


def native_tap_tail(bounds,nonce,*,probe=False,builtin_foreground=False,functional_waits=False,menu_keys=None):
    if(type(bounds)is not tuple or len(bounds)!=4 or any(type(v)is not int for v in bounds)
            or not 0<=bounds[0]<bounds[2]<=720 or not 0<=bounds[1]<bounds[3]<=1600
            or type(nonce)is not str or len(nonce)!=32 or any(c not in'0123456789abcdef'for c in nonce)
            or type(probe)is not bool or type(builtin_foreground)is not bool
            or type(functional_waits)is not bool):raise PreparedPhoneTapError()
    if menu_keys is not None and(type(menu_keys)is not tuple
            or menu_keys not in{('RIGHT','DOWN','OK'),('DOWN','OK'),('OK',),
                ('RIGHT','DOWN','OK','OK'),('DOWN','OK','OK'),('OK','OK')}or probe
            or ((bounds[0]+bounds[2])//2,(bounds[1]+bounds[3])//2)!=_REMOTE_POINTS[menu_keys[0]]):
        raise PreparedPhoneTapError()
    if builtin_foreground:
        from workers.jio_tv_builtin_foreground import foreground_steps
        steps=foreground_steps()
    else:steps=_foreground_steps()
    batched=menu_keys is not None and functional_waits
    if batched:
        # One Android input runner, not one Java startup per button. The
        # existing compiler and completion verifier retain exact key order,
        # 0.5s cadence and no fallback/replay after an uncertain invocation.
        plan=_menu_plan(menu_keys)
        directory='/data/local/tmp/jio_phone_menu_'+nonce
        remote=directory+'/input.txt'
        steps.extend(('umask 077','mkdir '+shlex.quote(directory),
            "trap "+shlex.quote('rm -f '+remote+'; rmdir '+directory)+" EXIT",
            "printf '%s' "+shlex.quote(plan.script)+' > '+shlex.quote(remote),
            'monkey -p com.jio.home -f '+shlex.quote(remote)+' -v 1'))
    elif not probe:steps.append('input tap '+str((bounds[0]+bounds[2])//2)+' '+str((bounds[1]+bounds[3])//2))
    if menu_keys is not None and not batched:
        for key in menu_keys[1:]:
            steps.extend(('sleep 0.5'if functional_waits else'sleep 0.2',
                'input tap '+str(_REMOTE_POINTS[key][0])+' '+str(_REMOTE_POINTS[key][1])))
    steps.append("printf 'JIO-PHONE-"+('PROBE-'if probe else'TAP-')+nonce+"\\n'")
    # ADB joins shell argv: quote the ENTIRE body as one sh -c operand so no
    # conditional/input can escape the finite outer timeout or set -e shell.
    seconds=str(math.ceil(plan.programmed_ms/1000)+4)if batched else('5'if functional_waits else'2')
    return('shell','-T','-e','none','toybox timeout -s KILL '+seconds+' sh -c '+shlex.quote('; '.join(steps)))

class PreparedPhoneTap:
    def __init__(self,*,session,device,guard,clock,sleep=time.sleep,builtin_foreground=False,functional_waits=False):
        if(type(session)not in(TvNativeSceneSession,TvPhoneControlSession)or session.clock is not clock
                or type(builtin_foreground)is not bool
                or type(functional_waits)is not bool
                or not all(callable(v)for v in(guard,clock,sleep,device.require_foreground,device.run))):
            raise PreparedPhoneTapError()
        if type(session)is TvNativeSceneSession:
            if not(session._visual_phone and session._visual_compact and session._visual_window_bundle):raise PreparedPhoneTapError()
            self._binding=session.binding.phone;self._identity=session.identity
        else:self._binding=session.binding;self._identity=None
        self._session,self._device,self._config=session,device,device.config
        self._freshness_policy=session.freshness_policy if type(session)is TvNativeSceneSession else None
        self._freshness_seal=seal_freshness(self._freshness_policy)
        self._three_phase=(session._three_phase_visual if type(session)is TvNativeSceneSession else False)
        self._guard,self._clock,self._sleep=guard,clock,sleep
        self._thread=threading.current_thread();self._held=False;self._stamp=None;self._sample=None
        self._drain_clock=time.perf_counter
        self._values=None;self._whole=None;self._last_clock=-math.inf;self._last_sequence=0
        self._native_attempt_started=False
        self._builtin_foreground=self._original_builtin_foreground=builtin_foreground
        self._functional_waits=self._original_functional_waits=functional_waits
        self._last_dispatch_age_ms=None
        self._last_native_ack_elapsed_ms=None;self._last_ack_original_age_ms=None
        self._failure=None
        self._dispatching=False
        self._local()

    def _now(self):
        value=self._clock()
        if type(value)not in(int,float)or not math.isfinite(value)or value<self._last_clock:raise PreparedPhoneTapError()
        self._last_clock=value;return value

    def _local(self):
        freshness_limit(self._freshness_policy,self._freshness_seal)
        if type(self._session)is TvNativeSceneSession and self._session.freshness_policy is not self._freshness_policy:
            raise PreparedPhoneTapError()
        if type(self._session)is TvNativeSceneSession:self._session.freshness_seconds()
        config=self._config;binding=self._binding;session=self._session
        if(self._held or threading.current_thread()is not self._thread or self._device.config is not config
                or self._builtin_foreground is not self._original_builtin_foreground
                or self._functional_waits is not self._original_functional_waits
                or (config.adb_path,config.phone_serial,config.device_id)!=(session._adb,binding.phone_serial,binding.device_id)):
            raise PreparedPhoneTapError()
        if self._identity is not None:
            if(session.identity is not self._identity or session.binding.phone is not binding
                    or not session._same_source()or session._three_phase_visual is not self._three_phase):raise PreparedPhoneTapError()
        elif session.binding is not binding or session._held or session._closed:raise PreparedPhoneTapError()

    @staticmethod
    def _fingerprint(sample):
        return(sample.source_session,sample.context,sample.sequence,sample.started_at,sample.captured_at,sample.view,
            sample.view.page,sample.view.controls,sample.view.phone_keyboard)

    def prepare(self):
        try:
            if self._dispatching and self._native_attempt_started:raise PreparedPhoneTapError()
            self._local();self._sample=self._values=self._whole=None;self._stamp=None
            self._native_attempt_started=False
            if self._guard()is not True:raise PreparedPhoneTapError()
            self._device.require_foreground('com.jio.home')
            self._local()
            if self._guard()is not True:raise PreparedPhoneTapError()
            self._stamp=self._now();return True
        except BaseException as error:
            self._held=True;_refuse(error)

    @property
    def native_attempt_started(self):
        """Caller cleanup metadata only; NEVER input or successful-ACK proof."""
        return self._native_attempt_started

    @property
    def last_dispatch_original_age_ms(self):return self._last_dispatch_age_ms

    @property
    def last_native_ack_elapsed_ms(self):return self._last_native_ack_elapsed_ms

    @property
    def last_ack_original_age_ms(self):return self._last_ack_original_age_ms

    @property
    def last_failure(self):return self._failure

    @property
    def last_consumed_phone_sequence(self):
        """Actual consumed companion, including an explicit pre-input reread."""
        return self._last_sequence if self._native_attempt_started else None

    def note(self,sample,*,whole_started_at=None):
        try:
            self._local();pair=self._session._pair
            whole=self._session.phone_controls_origin(sample)
            if whole_started_at is not None and(type(whole_started_at)not in(int,float)
                    or not math.isfinite(whole_started_at)or whole_started_at!=whole):raise PreparedPhoneTapError()
            now=self._now()
            compact=(type(pair)is TvCompactVisualPair and pair._window_bundle is True)
            three_phase=(type(pair)is TvThreePhasePhone and type(self._session)is TvNativeSceneSession
                and self._three_phase and pair.completed_controls_match(sample))
            if(self._stamp is None or self._sample is not None or type(sample)is not PhoneSample
                    or sample is not self._session.last_phone_controls or not(compact or three_phase)
                    or not pair.drained or pair._binding is not self._binding
                    or sample.source_session!=self._binding.source_session or sample.context!=self._binding.context
                    or type(sample.sequence)is not int or sample.sequence<=self._last_sequence
                    or any(type(v)not in(int,float)or not math.isfinite(v)for v in(whole,sample.started_at,sample.captured_at))
                    or not self._stamp<whole<=sample.started_at<=sample.captured_at<=now
                    or now-whole>freshness_limit(self._freshness_policy,self._freshness_seal)
                    or sample.view.phone_keyboard is not False):raise PreparedPhoneTapError()
            self._sample=sample;self._whole=whole;self._values=self._fingerprint(sample);return sample
        except BaseException as error:
            self._held=True;_refuse(error)

    def _recent(self,bounds,*,remote_key=None,allow_age_expired=False):
        self._local();sample=self._sample;now=self._now()
        if type(self._session._pair)is TvThreePhasePhone and not self._session._pair.completed_controls_match(sample):
            raise PreparedPhoneTapError()
        if(sample is None or sample is not self._session.last_phone_controls
                or self._session.phone_controls_origin(sample)!=self._whole
                or self._fingerprint(sample)!=self._values
                or(not allow_age_expired and now-self._whole>freshness_limit(self._freshness_policy,self._freshness_seal))
                or sample.view.phone_keyboard is not False
                or sample.view.page not in{'remote','apps','jio_apps','installed_apps','jiohome_home','remote_reconnect'}):raise PreparedPhoneTapError()
        if(sample.view.page=='jiohome_home'and(type(self._session)is not TvNativeSceneSession
                or sample.view.controls!=(('open_remote',(32,264,184,431)),))):raise PreparedPhoneTapError()
        if(sample.view.page=='remote_reconnect'and(type(self._session)is not TvNativeSceneSession
                or self._session._retry_standby_read is not True
                or type(self._freshness_policy)is not TvStandbyFreshnessPolicy
                or sample.view.controls!=(('try_again',(416,1388,650,1462)),)
                or bounds!=(416,1388,650,1462)or remote_key is not None)):
            raise PreparedPhoneTapError()
        if remote_key is None:
            if sum(rect==bounds for _,rect in sample.view.controls)!=1:raise PreparedPhoneTapError()
        else:
            point=_REMOTE_POINTS.get(remote_key)if type(remote_key)is str else None
            if (type(self._session)is not TvNativeSceneSession or point is None
                    or bounds!=(point[0]-1,point[1]-1,point[0]+1,point[1]+1)
                    or sample.view.page!='remote'
                    or sample.view.controls!=(('apps',(544,280,656,392)),)):
                raise PreparedPhoneTapError()

    def tap(self,bounds,*,before_dispatch,allow_controller_refresh=False):
        return self._tap(bounds,before_dispatch=before_dispatch,
            allow_controller_refresh=allow_controller_refresh)

    def remote(self,key,*,before_dispatch,allow_controller_refresh=False):
        """Explicit measured D-pad on exact paired Remote, never a default.

        Caller must prepare BEFORE a NEW scene and note that exact companion.
        A phone-only session cannot authorize TV input. Existing controllers
        still supply current scene/job proof and durable no-replay intents.
        """
        point=_REMOTE_POINTS.get(key)if type(key)is str else None
        if point is None:
            self._held=True;raise PreparedPhoneTapError()
        return self._tap((point[0]-1,point[1]-1,point[0]+1,point[1]+1),
            before_dispatch=before_dispatch,remote_key=key,allow_controller_refresh=allow_controller_refresh)

    def remote_path(self,keys,*,before_dispatch,allow_controller_refresh=False):
        if type(keys)is not tuple or keys not in{('RIGHT','DOWN','OK'),('DOWN','OK'),('OK',),
                ('RIGHT','DOWN','OK','OK'),('DOWN','OK','OK'),('OK','OK')}:
            raise PreparedPhoneTapError()
        x,y=_REMOTE_POINTS[keys[0]]
        return self._tap((x-1,y-1,x+1,y+1),before_dispatch=before_dispatch,
            remote_key=keys[0],menu_keys=keys,allow_controller_refresh=allow_controller_refresh)

    def _tap(self,bounds,*,before_dispatch,remote_key=None,menu_keys=None,allow_controller_refresh=False):
        if self._dispatching:
            self._held=True;raise PreparedPhoneTapError()
        self._dispatching=True
        native_started=False
        native_bound=5 if self._functional_waits else 2
        stage='local_eligibility'
        try:
            # A terminal failure must retain whether its previous native
            # invocation happened; another refused call cannot erase it.
            self._local()
            self._native_attempt_started=False
            self._last_dispatch_age_ms=None
            stage='callback_shape'
            if(not callable(before_dispatch)or type(allow_controller_refresh)is not bool
                    or allow_controller_refresh and type(self._session)is not TvNativeSceneSession):raise PreparedPhoneTapError()
            stage='initial_scene'
            # Explicit controller composition may enter its final callback
            # after ownership IO aged an originally validated scene. Only AGE
            # is deferred here, never source/geometry/identity. The controller
            # must acquire its ONE genuine same-state pair; post-callback and
            # dispatch checks below still require the original freshness.
            self._recent(bounds,remote_key=remote_key,allow_age_expired=allow_controller_refresh)
            # Finish potentially slow real fence I/O BEFORE the controller's
            # final same-thread/one-shot authorization. That callback checks
            # its own sticky invalidity AFTER its I/O. A later guard could
            # otherwise invalidate it and still let native input happen.
            stage='ownership_guard'
            if self._guard()is not True:raise PreparedPhoneTapError()
            stage='controller_final'
            if before_dispatch()is not True:raise PreparedPhoneTapError()
            stage='post_controller_scene'
            self._recent(bounds,remote_key=remote_key)
            stage='command_construction'
            nonce=uuid4().hex
            tail=native_tap_tail(bounds,nonce,builtin_foreground=self._builtin_foreground,
                functional_waits=self._functional_waits,menu_keys=menu_keys)
            batched=menu_keys is not None and self._functional_waits
            if batched:native_bound=math.ceil(_menu_plan(menu_keys).programmed_ms/1000)+4
            stage='dispatch_scene'
            self._recent(bounds,remote_key=remote_key)
            stage='dispatch_clock'
            now=self._now()
            if now-self._whole>freshness_limit(self._freshness_policy,self._freshness_seal):raise PreparedPhoneTapError()
            self._last_dispatch_age_ms=round((now-self._whole)*1000)
            original_started=self._whole
            self._last_sequence=self._sample.sequence;self._sample=self._values=self._whole=self._stamp=None
            # Preserve the last native ACK metadata across a refused call
            # which starts no command; clear only for a genuinely new attempt.
            self._last_native_ack_elapsed_ms=None;self._last_ack_original_age_ms=None
            native_started=self._native_attempt_started=True
            stage='native_command'
            output=self._device.run(*tail,timeout=native_bound+3)
            stage='exact_ACK'
            if batched:
                from workers.jio_tv_input import _complete
                ack='JIO-PHONE-TAP-'+nonce
                if (type(output)is not str or len(output)>64*1024
                        or not output.endswith(ack) or output.count(ack)!=1
                        or not _complete(output[:-len(ack)],len(menu_keys))):
                    raise PreparedPhoneTapError('tv_prepared_phone_tap_ACK_uncertain')
            elif type(output)is not str or output.strip()!='JIO-PHONE-TAP-'+nonce:
                raise PreparedPhoneTapError('tv_prepared_phone_tap_ACK_uncertain')
            # The ACK follows the device-side foreground check AND input.
            # A slow USB/native operation cannot report confirmed transport
            # success outside the SAME original selected2s/3s window. Its
            # possible side effect is uncertain and must not be replayed.
            finished=self._now()
            self._last_native_ack_elapsed_ms=round((finished-now)*1000)
            self._last_ack_original_age_ms=round((finished-original_started)*1000)
            stage='original_ACK_deadline'
            if self._functional_waits:
                # Functional-first opt-in: original scene MUST still be fresh
                # at dispatch above. Wait for this exact ONE native ACK for a
                # separately bounded5s; never lend the old frame to another
                # key. Controllers must acquire a NEW observed transition.
                # This is not visually/provider-confirmed success or a retry.
                self._local()
                # Explicit20s menu-only routes may finish native work inside
                # the finite script-derived watchdog but deliver its nonce late
                # through Windows/USB. Retain that bounded factual ACK; it
                # grants no next key and requires a NEW final editor read.
                menu_ack20=(menu_keys is not None
                    and type(self._freshness_policy) in (TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy)
                    and freshness_limit(self._freshness_policy,self._freshness_seal)==20)
                if finished-now>(20 if menu_ack20 else native_bound):raise PreparedPhoneTapError('tv_prepared_phone_tap_ACK_stale')
            elif finished-original_started>freshness_limit(self._freshness_policy,self._freshness_seal):
                raise PreparedPhoneTapError('tv_prepared_phone_tap_ACK_stale')
            return True
        except BaseException as error:
            # Do not inspect arbitrary callback attributes/properties or save
            # commands/messages. Non-string/unrecognized codes are withheld.
            code=BaseException.__dict__['__dict__'].__get__(error).get('code')
            allowed={'adb_timeout','adb_unavailable','adb_command_failed',
                'tv_prepared_phone_tap_ACK_uncertain','tv_prepared_phone_tap_ACK_stale'}
            self._failure=PreparedPhoneTapFailure(stage,code if type(code)is str and code in allowed else'unavailable')
            from workers.jio_tv_verify import TvVerifyFailure
            reason={'adb_timeout':'tv_phone_adb_timeout','adb_unavailable':'tv_phone_adb_unavailable',
                'adb_command_failed':'tv_phone_adb_command_failed'}.get(self._failure.reason,self._failure.reason)
            diagnostic=TvVerifyFailure('phone_tap_'+stage,reason)
            self._held=True
            if native_started:
                # Finite2s device operation may have started after lost ACK.
                # Keep the caller's fence through2s+2s margin; never replay.
                end=self._drain_clock()+native_bound+2
                while self._drain_clock()<end:
                    try:self._sleep(max(0,end-self._drain_clock()))
                    except BaseException:continue
            _refuse(error,diagnostic)
        finally:self._dispatching=False
