"""Explicit worker ports for qualified TV request/verify composition.

Construction performs no native I/O or input. This is NOT a launcher default
or permission to enable the TV queue. Gallery recognition must be separately
qualified. Resend with an unqualified keyboard and activation/cleanup remain
unsupported, rather than falling through to the old flow.
"""
import math
import threading
import time

from workers.jio_tv_input import TvKeyTransport, TvPreparedTypingBoundary
from workers.jio_tv_native_scene import TvNativeSceneSession
from workers.jio_tv_phone import PhoneSample
from workers.jio_tv_request_flow import TvRequestPorts
from workers.jio_tv_verify_flow import TvVerifyPorts
from workers.jio_tv_otp_keypad import TvOtpKeypadPorts
from workers.jio_tv_resend import TvResendPorts
from workers.jio_tv_read_authority import TvNativeReadAuthority
from workers.jio_tv_freshness import seal_freshness,freshness_limit,TvFunctionalFreshnessPolicy


class TvNativePortsError(RuntimeError):
    def __init__(self,code='tv_native_ports_unqualified'):
        self.code=code;super().__init__(code)


_POINTS={'LEFT':(136,784),'RIGHT':(584,784),'OK':(360,784),
    'UP':(360,560),'DOWN':(360,1008),'BACK':(120,1232),'HOME':(600,1232)}


class TvNativePortBuilder:
    def __init__(self,*,clock,utc_clock,sleep=time.sleep,prepared_phone_taps=False,phone_keyboard_back=False,
                 resend_navigation=False,coalesced_request_reads=False,builtin_foreground_checks=False,
                 observed_myjio_entry=False,navigation_headroom_seconds=0.0,functional_input_waits=False,
                 coalesced_verify_reads=False,otp_input_keypad_down=False,retry_user_active=False,
                 refresh_launcher_dispatch=False,restore_phone_remote=False,verify_first_number_digit=False,
                 reuse_registered_number=False,standby_offer=None,direct_standby_editor=False,
                 phone_only_launcher_reads=False):
        if (not all(callable(v) for v in (clock,utc_clock,sleep))or type(prepared_phone_taps)is not bool
                or type(phone_keyboard_back)is not bool or type(resend_navigation)is not bool
                or type(coalesced_request_reads)is not bool
                or type(coalesced_verify_reads)is not bool
                or type(otp_input_keypad_down)is not bool
                or type(retry_user_active)is not bool
                or type(refresh_launcher_dispatch)is not bool
                or type(restore_phone_remote)is not bool
                or type(verify_first_number_digit)is not bool
                or type(reuse_registered_number)is not bool
                or type(direct_standby_editor)is not bool
                or type(phone_only_launcher_reads)is not bool
                or(phone_only_launcher_reads and not(prepared_phone_taps and coalesced_request_reads))
                or(standby_offer is not None and(not callable(standby_offer)
                    or not(prepared_phone_taps and coalesced_request_reads)))
                or(verify_first_number_digit and not(prepared_phone_taps and coalesced_request_reads))
                or(restore_phone_remote and(not refresh_launcher_dispatch or observed_myjio_entry))
                or(refresh_launcher_dispatch and not(prepared_phone_taps and coalesced_request_reads))
                or(otp_input_keypad_down and not phone_keyboard_back)
                or type(builtin_foreground_checks)is not bool
                or(builtin_foreground_checks and not prepared_phone_taps)
                or type(observed_myjio_entry)is not bool
                or(observed_myjio_entry and not(prepared_phone_taps and coalesced_request_reads))
                or type(navigation_headroom_seconds)not in(int,float)
                or not math.isfinite(navigation_headroom_seconds)or not 0<=navigation_headroom_seconds<=1
                or(navigation_headroom_seconds>0 and not(prepared_phone_taps and coalesced_request_reads))
                or type(functional_input_waits)is not bool
                or(functional_input_waits and not prepared_phone_taps)
                or(resend_navigation and not phone_keyboard_back)):
            raise TvNativePortsError('tv_native_ports_config_invalid')
        self.clock,self.utc_clock,self.sleep=clock,utc_clock,sleep
        self._prepared_phone_taps=prepared_phone_taps
        self._phone_keyboard_back=phone_keyboard_back
        self._resend_navigation=resend_navigation
        self._coalesced_request_reads=coalesced_request_reads
        self._coalesced_verify_reads=coalesced_verify_reads
        self._otp_input_keypad_down=otp_input_keypad_down
        self._retry_user_active=retry_user_active
        self._refresh_launcher_dispatch=refresh_launcher_dispatch
        self._restore_phone_remote=restore_phone_remote
        self._verify_first_number_digit=verify_first_number_digit
        self._reuse_registered_number=reuse_registered_number
        self._direct_standby_editor=direct_standby_editor
        self._phone_only_launcher_reads=phone_only_launcher_reads
        self._standby_offer=standby_offer
        self._builtin_foreground_checks=builtin_foreground_checks
        self._observed_myjio_entry=observed_myjio_entry
        self._navigation_headroom_seconds=navigation_headroom_seconds
        self._functional_input_waits=functional_input_waits

    def __call__(self,*args,**kwargs):
        # The native factory must pass its exact retained session explicitly.
        return self.prepare(*args,**kwargs)

    def prepare(self,worker,job,identity,observe_scene,guard,owner,*,session):
        return self._prepare(worker,job,identity,observe_scene,guard,owner,session=session,inspection=False)

    def prepare_cleanup(self,worker,job,identity,observe_scene,guard,owner,*,session):
        from workers.jio_tv_idle_cleanup import TvCleanupScope
        TvCleanupScope.from_job(job,owner=worker.config.worker_id,fencing_token=worker._device_fencing_token)
        return self._prepare(worker,job,identity,observe_scene,guard,owner,session=session,inspection=False,cleanup=True)

    def prepare_inspection(self,worker,request,identity,observe_scene,guard,owner,*,session):
        """Explicit private menu-only request, NEVER an OTP-job state alias.

        Caller supplies independent durable authority and current physical
        fences through guard. These ports expose neither number entry, OTP
        decryption/transport nor an activation action. Main factory never uses
        this entry point merely because a job has an inspection-like name.
        """
        if (type(request)is not dict or set(request)!={'_id','state','number_backend',
                'assigned_device_id','tv_qualification_id','lease_owner','device_fencing_token'}
                or request.get('state')!='ready_inspect_profile'
                or type(request.get('_id'))is not str or not 1<=len(request['_id'])<=160
                or any(type(request.get(key))is not str or not 1<=len(request[key])<=160
                    for key in ('lease_owner','assigned_device_id','tv_qualification_id'))
                or request.get('lease_owner')!=getattr(worker.config,'worker_id',None)
                or type(request.get('device_fencing_token'))is not int
                or request['device_fencing_token']<1
                or type(getattr(worker,'_device_fencing_token',None))is not int
                or request['device_fencing_token']!=getattr(worker,'_device_fencing_token',None)
                or self._phone_keyboard_back or self._resend_navigation or self._otp_input_keypad_down
                or self._retry_user_active or self._verify_first_number_digit or self._reuse_registered_number):
            raise TvNativePortsError('tv_native_inspection_config_invalid')
        return self._prepare(worker,request,identity,observe_scene,guard,owner,session=session,inspection=True)

    def _prepare(self,worker,job,identity,observe_scene,guard,owner,*,session,inspection,cleanup=False):
        if (type(session) is not TvNativeSceneSession or session.clock is not self.clock
                or session.identity is not identity or not session._visual_phone
                or not all(callable(v) for v in (observe_scene,guard,worker.decrypt,worker.device.tap))
                or job.get('number_backend')!='tv'):
            raise TvNativePortsError()
        thread=threading.get_ident()
        inspection_keys=tuple(sorted(job))if inspection else ()
        inspection_binding=tuple((key,type(job[key]),job[key])for key in inspection_keys)if inspection else None
        inspection_owner=None
        policy=session.freshness_policy;policy_seal=seal_freshness(policy,qualification_id=identity.qualification_id)
        config,device=worker.config,worker.device
        if inspection:inspection_owner=(config.worker_id,worker._device_fencing_token)
        serial,device_id=config.phone_serial,config.device_id
        phone=session.binding.phone
        keyboard_adb=getattr(config,'adb_path',None)
        if (phone.phone_serial!=serial or phone.device_id!=device_id
                or job.get('assigned_device_id')!=device_id
                or job.get('tv_qualification_id')!=identity.qualification_id):
            raise TvNativePortsError()
        if self._phone_keyboard_back and (session._allow_phone_keyboard is not True
                or keyboard_adb!=session._adb or not callable(getattr(device,'hide_phone_keyboard',None))):
            raise TvNativePortsError()
        last_tap=-math.inf
        used_samples=set()
        held=False

        def current():
            if inspection and (set(job)!=set(inspection_keys)
                    or tuple((key,type(job[key]),job[key])for key in inspection_keys)!=inspection_binding
                    or type(getattr(worker,'_device_fencing_token',None))is not int
                    or (config.worker_id,worker._device_fencing_token)!=inspection_owner):
                raise TvNativePortsError()
            if session.freshness_policy is not policy:raise TvNativePortsError()
            session.freshness_seconds()
            freshness_limit(policy,policy_seal,qualification_id=identity.qualification_id)
            if (held or threading.get_ident()!=thread or worker.config is not config
                    or worker.device is not device or device.config is not config
                    or config.phone_serial!=serial or config.device_id!=device_id
                    or(self._phone_keyboard_back and (config.adb_path!=keyboard_adb
                        or session._allow_phone_keyboard is not True))
                    or session.identity is not identity or guard() is not True):
                raise TvNativePortsError()
            return True

        def recent(sample,*,remote=False,keyboard_back=False,original=None):
            now=self.clock()
            if (type(sample) is not PhoneSample or sample.source_session!=identity.phone_session
                    or sample.context!=identity.context or type(sample.sequence) is not int
                    or not all(type(v) in (float,int) and math.isfinite(v)
                        for v in (sample.started_at,sample.captured_at,now))
                    or not last_tap<sample.started_at<=sample.captured_at<=now
                    or now-sample.started_at>freshness_limit(policy,policy_seal)
                    or (not keyboard_back and sample.view.phone_keyboard is not False)
                    or (remote and (sample.view.page!='remote'
                        or sample.view.controls!=(('apps',(544,280,656,392)),)))):
                raise TvNativePortsError()
            whole=session.phone_controls_origin(sample)
            if (type(whole)not in(int,float)or not math.isfinite(whole)
                    or not whole<=sample.started_at<=now
                    or now-whole>freshness_limit(policy,policy_seal)
                    or(original is not None and whole!=original)):
                raise TvNativePortsError()
            if keyboard_back:
                if (not self._phone_keyboard_back or sample is not session.last_phone_controls
                        or sample.view.phone_keyboard is not True
                        or (sample.view.page,sample.view.controls)!=('phone_keyboard',())
                        or not whole<=sample.started_at):
                    raise TvNativePortsError()
            return True

        def remote_ready():
            current();recent(session.last_phone_controls,remote=True)
            return True

        prepared=None
        if self._prepared_phone_taps:
            from workers.jio_tv_prepared_phone_tap import PreparedPhoneTap
            prepared=PreparedPhoneTap(session=session,device=device,guard=current,clock=self.clock,sleep=self.sleep,
                builtin_foreground=self._builtin_foreground_checks,functional_waits=self._functional_input_waits)
        from workers.jio_tv_mobile_change import is_number_replacement
        initial_request = (job.get('state')=='ready_request_otp'
            and (job.get('otp_expiry_requeues',0)==0 or is_number_replacement(job)))
        prepared_cleanup=(prepared is not None and cleanup)
        prepared_request=(prepared is not None and (inspection or initial_request))
        prepared_verify=(self._functional_input_waits and prepared is not None and job.get('state')=='ready_verify_otp')
        refresh_launch=self._refresh_launcher_dispatch and (prepared_request or prepared_cleanup or prepared_verify)
        read_authorization=session._original_read_authorization
        read_clock=self.clock
        native_read_authority=session._authority
        shared_read_guard=(read_authorization is not None
            and type(native_read_authority)is TvNativeReadAuthority
            and native_read_authority.binding is session.binding
            and native_read_authority.guard is guard)

        def handoff_local():
            nonlocal read_authorization
            if session.freshness_policy is not policy:raise TvNativePortsError()
            session.freshness_seconds()
            freshness_limit(policy,policy_seal,qualification_id=identity.qualification_id)
            # Local eligibility ONLY for the optional read association.
            # Actual input/current() callbacks below are never coalesced.
            if (held or threading.get_ident()!=thread or worker.config is not config
                    or worker.device is not device or device.config is not config
                    or config.phone_serial!=serial or config.device_id!=device_id
                    or not session.owns_read_authorization_handoff(read_authorization)
                    or session.clock is not read_clock or self.clock is not read_clock
                    or(shared_read_guard and(session._authority is not native_read_authority
                        or type(native_read_authority)is not TvNativeReadAuthority
                        or native_read_authority.binding is not session.binding
                        or native_read_authority.guard is not guard))
                    or(self._phone_keyboard_back and(config.adb_path!=keyboard_adb
                        or session._allow_phone_keyboard is not True))
                    or session.identity is not identity):raise TvNativePortsError()
            # Follow only the session's explicitly proved read-only successor.
            # The actual NEW scene/paired companion and every physical guard
            # are still validated below; this never revives a failed input.
            read_authorization=session._original_read_authorization

        def observe_phone():
            current()
            if ((inspection or prepared_request) and session._three_phase_visual
                    and not self._phone_only_launcher_reads):
                # Keep inspection AND production launcher gallery reads on
                # their SAME configured three-phase/raw/bounded producer.
                # session.observe_phone uses the older compact PNG reader;
                # it does not inherit the qualified raw-image path. Never
                # silently switch capture implementation after opening Apps.
                # This is a NEW paired acquisition, not a failed-read fallback
                # or re-labelled cached launcher scene. Original times and
                # the one-use companion association remain authoritative.
                scene=observe_scene(after=self.clock())
                return phone_from_scene(scene)
            value=owner.call(session.observe_phone,after=self.clock())
            current();recent(value)
            if prepared is not None:
                from workers.jio_tv_freshness import TvStandbyFreshnessPolicy
                if type(policy)is TvStandbyFreshnessPolicy:
                    prepared.note(value,whole_started_at=session.phone_controls_origin(value))
                else:prepared.note(value)
            return value

        def phone_from_scene(scene):
            nonlocal held
            try:
                if read_authorization is None:current()
                else:handoff_local()
                sample=(owner.call(session.take_paired_phone,scene,completed_standby_read=True)
                    if shared_read_guard and getattr(session,'_retry_standby_read',False) is True
                    else owner.call(session.take_paired_phone,scene,completed_bounded_read=True)
                    if shared_read_guard and getattr(session,'_retry_expired_read',False) is True
                        and type(policy)is TvFunctionalFreshnessPolicy
                        and freshness_limit(policy,policy_seal)==20
                    else owner.call(session.take_paired_phone,scene))
                # Only this typed exact SAME guard was freshly executed by
                # take_paired_phone's final authority. No success is cached or
                # reused for input. Unknown/custom authorities keep BOTH reads.
                if not shared_read_guard:current()
                if read_authorization is not None:handoff_local()
                keyboard_sample=(prepared_verify and self._phone_keyboard_back and sample.view.phone_keyboard is True)
                recent(sample,keyboard_back=keyboard_sample)
                if shared_read_guard:
                    origin=session.phone_controls_origin(sample);now=self.clock()
                    if (type(origin)not in(int,float)or type(now)not in(int,float)
                            or not math.isfinite(origin)or not math.isfinite(now)
                            or origin!=scene.phone_before.started_at or not 0<=now-origin<=freshness_limit(policy,policy_seal)):
                        raise TvNativePortsError()
                if prepared is not None and not keyboard_sample:
                    prepared.note(sample,whole_started_at=scene.phone_before.started_at)
                return sample
            except BaseException:
                if read_authorization is not None:held=True
                raise

        def phone_input_origin(sample):
            # Read the SAME sample's original paired acquisition clock. This
            # is pure association, not a new read, timestamp or input grant.
            handoff_local()
            return session.phone_controls_origin(sample)

        def observe_wait_scene(*,after):
            # READ ONLY, called only after this launcher's real MyJio ACK.
            # Unknown pixels stay unknown and cannot authorize any TV input.
            # Every source/phone/fence/freshness check still runs normally.
            current()
            value=owner.call(session.observe,after=after,wait_only_unknown=True)
            handoff_local()
            return value

        def dispatch(point,callback,sample,*,keyboard_back=False):
            nonlocal last_tap,held
            current();recent(sample,keyboard_back=keyboard_back)
            original=session.phone_controls_origin(sample)
            if not callable(callback) or sample.sequence in used_samples:
                raise TvNativePortsError()
            called=False;active=True;invalid=False
            def final():
                nonlocal called,invalid
                if called or not active or invalid or threading.get_ident()!=thread:
                    invalid=True
                    raise TvNativePortsError()
                called=True
                try:
                    current();recent(sample,keyboard_back=keyboard_back,original=original)
                    if callback() is not True:
                        raise TvNativePortsError()
                    # Potentially slow caller guards cannot relabel the sample.
                    current();recent(sample,keyboard_back=keyboard_back,original=original)
                    if not active or invalid or threading.get_ident()!=thread:
                        raise TvNativePortsError()
                except BaseException:
                    invalid=True
                    raise
                used_samples.add(sample.sequence)
                return True
            try:
                if keyboard_back:
                    ack=device.hide_phone_keyboard(expected_package='com.jio.home',before_dispatch=final)
                else:
                    ack=device.tap(*point,expected_package='com.jio.home',before_dispatch=final)
                if invalid or not called or (ack is not None and ack is not True):
                    raise TvNativePortsError()
                finished=self.clock()
                if type(finished) not in (int,float) or not math.isfinite(finished) or finished<sample.captured_at:
                    raise TvNativePortsError()
                # A later image/ACK cannot reset the WHOLE scene's first-facts
                # deadline. Apply it to remote and phone taps as well as Back.
                # Any possible input outside that original window is uncertain;
                # the held builder cannot be revived by another observation.
                if(session.phone_controls_origin(sample)!=original
                        or not 0<=finished-original<=freshness_limit(policy,policy_seal)):
                    raise TvNativePortsError()
                last_tap=finished
                current()
            except BaseException:
                held=True
                raise TvNativePortsError() from None
            finally:
                active=False

        def tap_phone(bounds,*,before_dispatch):
            nonlocal held,last_tap
            sample=session.last_phone_controls
            if (type(sample) is not PhoneSample or type(bounds) is not tuple or len(bounds)!=4
                    or not any(rect==bounds for _,rect in sample.view.controls)):
                raise TvNativePortsError()
            l,t,r,b=bounds
            if (any(type(v) is not int for v in bounds) or not 0<=l<r<=720 or not 0<=t<b<=1600):
                raise TvNativePortsError()
            if prepared is not None:
                try:
                    if refresh_launch:
                        # This exact typed adapter repeats the same local
                        # scene checks, then calls current() itself immediately
                        # BEFORE the controller's one-shot final callback.
                        # Avoid a redundant network guard aging the picture
                        # before that adapter can perform its prospective new
                        # scene check. No ownership check is removed at input.
                        handoff_local()
                        if(type(prepared)is not PreparedPhoneTap or prepared._guard is not current
                                or prepared._session is not session or prepared._device is not device
                                or prepared._sample is not sample):raise TvNativePortsError()
                    else:
                        current();recent(sample)
                    if sample.sequence in used_samples:raise TvNativePortsError()
                    result=prepared.tap(bounds,before_dispatch=before_dispatch,
                        allow_controller_refresh=bool(refresh_launch))
                    consumed=prepared.last_consumed_phone_sequence if refresh_launch else sample.sequence
                    if type(consumed)is not int or consumed in used_samples:raise TvNativePortsError()
                    used_samples.add(consumed);last_tap=self.clock();current()
                    return result
                except BaseException:
                    held=True;raise
            return dispatch(((l+r)//2,(t+b)//2),before_dispatch,sample)

        def remote(key,*,before_dispatch):
            nonlocal held,last_tap
            if prepared_request or prepared_verify or prepared_cleanup:
                try:
                    if type(key)is not str or key not in _POINTS:raise TvNativePortsError()
                    sample=session.last_phone_controls
                    if refresh_launch:
                        # The exact prepared adapter performs fresh ownership
                        # IO before the controller's one-shot final callback.
                        # A second remote_ready() IO here can expire a valid
                        # scene before that callback gets its ONE prospective
                        # identical-view refresh. Keep this handoff local, just
                        # like the qualified launcher tap above.
                        handoff_local()
                        if(type(prepared)is not PreparedPhoneTap or prepared._guard is not current
                                or prepared._session is not session or prepared._device is not device
                                or prepared._sample is not sample):raise TvNativePortsError()
                    else:remote_ready()
                    if sample.sequence in used_samples:raise TvNativePortsError()
                    result=prepared.remote(key,before_dispatch=before_dispatch,
                        allow_controller_refresh=bool(refresh_launch))
                    consumed=prepared.last_consumed_phone_sequence
                    if type(consumed)is not int or consumed<sample.sequence:raise TvNativePortsError()
                    used_samples.add(consumed);last_tap=self.clock();current()
                    return result
                except BaseException:
                    held=True;raise
            if type(key) is not str or key not in _POINTS:
                raise TvNativePortsError()
            remote_ready()
            return dispatch(_POINTS[key],before_dispatch,session.last_phone_controls)

        def remote_path(keys,*,before_dispatch):
            """Finite known menu paths to Profile/editor; no Generate/Submit."""
            nonlocal held,last_tap
            if type(keys)is not tuple or keys not in{('RIGHT','DOWN','OK'),('DOWN','OK'),('OK',),
                    ('RIGHT','DOWN','OK','OK'),('DOWN','OK','OK'),('OK','OK')}:
                raise TvNativePortsError()
            sample=session.last_phone_controls
            if refresh_launch:
                handoff_local()
                if(type(prepared)is not PreparedPhoneTap or prepared._guard is not current
                        or prepared._session is not session or prepared._device is not device
                        or prepared._sample is not sample):raise TvNativePortsError()
            else:remote_ready()
            if sample.sequence in used_samples:raise TvNativePortsError()
            try:
                result=prepared.remote_path(keys,before_dispatch=before_dispatch,
                    allow_controller_refresh=bool(refresh_launch))
                consumed=prepared.last_consumed_phone_sequence
                if type(consumed)is not int or consumed<sample.sequence:raise TvNativePortsError()
                used_samples.add(consumed)
                last_tap=self.clock();current()
                return result
            except BaseException:
                held=True;raise

        def phone_back(*,before_dispatch):
            return dispatch(None,before_dispatch,session.last_phone_controls,keyboard_back=True)

        if inspection:
            from workers.jio_tv_inspection import TvInspectionPorts
            return TvInspectionPorts(observe_scene=observe_scene,observe_phone=observe_phone,
                tap_phone=tap_phone,remote=remote,phone_from_scene=phone_from_scene,
                guard=guard,clock=self.clock,sleep=self.sleep,**vars(identity),freshness_policy=policy,
                prepare_phone_observation=prepared.prepare if prepared is not None else None,
                prepare_scene_observation=prepared.prepare if prepared_request else None,
                wait_for_navigation_transition=self._functional_input_waits,
                refresh_launcher_dispatch=bool(refresh_launch),
                phone_input_origin=phone_input_origin if refresh_launch else None,
                observe_wait_scene=observe_wait_scene if refresh_launch and self._functional_input_waits else None,
                home_wait_seconds=30.0 if self._functional_input_waits else 10.0,
                remote_path=remote_path if prepared_request else None)

        def confirm_prepared_typing():
            # Same qualified local handoff used by prepared Remote taps. The
            # full current() guard runs BEFORE the controller's one-shot fresh
            # scene callback; repeating its network IO afterward can expire
            # that very scene. Keep original source/phone/whole-scene age here.
            handoff_local()
            recent(session.last_phone_controls,remote=True)
            return True

        # Upload and full ownership IO precede the controller's final scene
        # check only for the already-qualified prepared number/OTP-entry path.
        # Other transports and non-typing batches retain remote_ready().
        transport=TvKeyTransport(device,guard=guard,clock=self.clock,sleep=self.sleep,
            tap_interval_ms=45,
            before_native=remote_ready,
            typing_boundary=(TvPreparedTypingBoundary(current,confirm_prepared_typing)
                             if prepared_request or prepared_verify else None))
        if cleanup:
            from workers.jio_tv_idle_cleanup import TvCleanupPorts
            return TvCleanupPorts(transport=transport,points={key:_POINTS[key]for key in ('LEFT','RIGHT','OK')},
                observe_scene=observe_scene,remote=remote,refresh_dispatch=True,guard=guard,
                prepare_scene_observation=prepared.prepare if prepared_cleanup else None,
                phone_from_scene=phone_from_scene if prepared_cleanup else None,
                clock=self.clock,utc_clock=self.utc_clock,freshness_policy=policy,**vars(identity))
        common=dict(observe_scene=observe_scene,remote=remote,transport=transport,
            points={key:_POINTS[key] for key in ('LEFT','RIGHT','OK')},
            decrypt_mobile=worker.decrypt,guard=guard,clock=self.clock,utc_clock=self.utc_clock,
            **vars(identity),freshness_policy=policy)
        if initial_request:
            from workers.jio_tv_request_guard_read import TvRequestGuardRead
            return TvRequestPorts(observe_phone=observe_phone,tap_phone=tap_phone,sleep=self.sleep,
                phone_from_scene=phone_from_scene,
                observed_myjio_entry=self._observed_myjio_entry,
                navigation_headroom_seconds=self._navigation_headroom_seconds,
                wait_for_navigation_transition=self._functional_input_waits,
                home_wait_seconds=30.0 if self._functional_input_waits else 10.0,
                retry_user_active=self._retry_user_active,
                refresh_launcher_dispatch=self._refresh_launcher_dispatch,
                phone_input_origin=phone_input_origin if refresh_launch else None,
                observe_wait_scene=observe_wait_scene if refresh_launch and self._functional_input_waits else None,
                restore_phone_remote=self._restore_phone_remote,
                verify_first_number_digit=self._verify_first_number_digit,
                reuse_registered_number=self._reuse_registered_number,
                direct_standby_editor=self._direct_standby_editor,
                checkpoint_only_launch=self._phone_only_launcher_reads,
                generate_focus_point=(_POINTS['DOWN']if self._direct_standby_editor and prepared_request
                    and self._coalesced_request_reads and not self._verify_first_number_digit else None),
                standby_offer=(lambda scope:self._standby_offer(worker,scope))if self._standby_offer is not None else None,
                remote_path=remote_path if prepared_request else None,
                owned_snapshot=TvRequestGuardRead(worker._tv_journal)if self._coalesced_request_reads else None,
                prepare_phone_observation=prepared.prepare if prepared is not None else None,
                prepare_scene_observation=prepared.prepare if prepared_request else None,**common)
        if job.get('state')=='ready_verify_otp':
            from workers.jio_tv_verify_guard_read import TvVerifyGuardRead
            return TvVerifyPorts(decrypt_otp=worker.decrypt,
                observe_keypad_scene=(lambda *,after:owner.call(session.observe_keypad,after=after))
                    if prepared_verify and self._coalesced_verify_reads and self._phone_keyboard_back
                    and session._original_retry_expired_read else None,
                owned_snapshot=TvVerifyGuardRead(worker._tv_journal)if self._coalesced_verify_reads else None,
                prepare_scene_observation=prepared.prepare if prepared_verify else None,
                phone_from_scene=phone_from_scene if prepared_verify else None,
                keypad_navigation=TvOtpKeypadPorts(remote=remote,phone_back=phone_back,
                    bare_input_keypad_down=self._otp_input_keypad_down,
                    refresh_dispatch=bool(prepared_verify and self._coalesced_verify_reads))
                    if self._phone_keyboard_back else None,**common)
        if (self._resend_navigation and job.get('state')=='ready_request_otp'
                and type(job.get('otp_expiry_requeues'))is int and job['otp_expiry_requeues']>0):
            # Wiring is NOT affirmative enabled/cooldown evidence. The Resend
            # controller still requires separately observed availability plus
            # its original challenge, customer consent and one-shot journal.
            return TvResendPorts(observe_scene=observe_scene,remote=remote,phone_back=phone_back,
                guard=guard,clock=self.clock,utc_clock=self.utc_clock,
                **{name:getattr(identity,name)for name in('source_session','source_uuid','phone_session','context')},
                freshness_policy=policy)
        raise TvNativePortsError('tv_native_ports_phase_unavailable')
