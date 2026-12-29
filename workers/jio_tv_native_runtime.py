"""Explicit job/worker/resource composition; NOT enabled by a default launcher.

The operator must separately qualify the actual TV/phone/source/input adapters.
This factory neither invents physical liveness nor opens sales, routes a queue,
chooses a mode, renews a lease, resets an intent or sends a customer prompt.
"""
from copy import deepcopy
from dataclasses import dataclass,field
from datetime import datetime,timezone
import hashlib
import inspect
import re
import threading
from uuid import UUID,uuid4
from pymongo.write_concern import WriteConcern

from utils.jio_owner_login import SOURCE,reserves_device
from workers.jio_tv_async_owner import TvAsyncOwner
from workers.jio_tv_input import TvKeyTransport
from workers.jio_tv_input_journal import TvActionScope,TvInputJournal
from workers.jio_tv_native_scene import TvNativeSceneBinding,TvNativeSceneSession
from workers.jio_tv_obs import ObsSettings, _qualified_png_quality
from workers.jio_tv_phone_state import PhoneSnapshotBinding
from workers.jio_tv_request_flow import TvRequestPorts
from workers.jio_tv_resend import TvResendPorts
from workers.jio_tv_runtime import TvJobRuntime
from workers.jio_tv_verify_flow import TvVerifyPorts
from workers.jio_tv_activation_flow import TvActivationPorts, _native_drain_confirmed
from workers.jio_tv_guard_read import read_native_guard
from workers.jio_tv_scene_read_bracket import TvSceneReadBracket
from workers.jio_tv_read_authority import TvNativeReadAuthority
from workers.jio_tv_freshness import seal_freshness,freshness_limit,TvFunctionalTaskWindowPolicy
from workers.jio_tv_idle_cleanup import TvCleanupScope, TvCleanupPorts, _query as cleanup_query


class TvNativeRuntimeError(RuntimeError):
    def __init__(self,code='tv_native_runtime_held'):
        self.code=code;super().__init__(code)


@dataclass(frozen=True)
class TvNativeRuntimeFailure:
    """Bounded stage metadata only; never private exception text or authority."""
    phase:str
    reason:str


def _name(value):
    return type(value) is str and 1<=len(value)<=160 and all(ord(c)>=32 for c in value)


def _utc(value):
    if not isinstance(value,datetime):raise ValueError
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


@dataclass(frozen=True)
class TvNativePhysicalBinding:
    qualification_id:str=field(repr=False)
    source_uuid:str=field(repr=False)
    device_id:str=field(repr=False)
    phone_serial_sha256:str=field(repr=False)
    boot_id:str=field(repr=False)

    def require_valid(self):
        if (not all(_name(value)for value in (self.qualification_id,self.source_uuid,self.device_id))
                or type(self.phone_serial_sha256) is not str
                or re.fullmatch('[a-f0-9]{64}',self.phone_serial_sha256) is None
                or type(self.boot_id) is not str or str(UUID(self.boot_id))!=self.boot_id):
            raise TvNativeRuntimeError('tv_native_runtime_config_invalid')


class TvNativeJobFactory:
    """One explicitly admitted native request/verify/resend runtime at a time.

    `prepare_ports` is a trusted local adapter builder, not buyer configuration.
    It MUST perform no physical input while building, retain exact device/job
    guards in its finite executors and use the supplied scene/clock/identity.
    Activation/cleanup need separate qualified adapters; unsupported phases hold.
    """
    def __init__(self,*,binding,obs_settings,source_name,authority,prepare_ports,
                 clock,utc_clock=lambda:datetime.now(timezone.utc),ocr_options=None,
                 scene_factory=TvNativeSceneSession,visual_phone=False,decode_gallery=None,visual_compressed=False,visual_compact=False,
                 prepare_activation_ports=None,visual_window_bundle=False,decode_app_frame=None,obs_png_quality=None,
                 allow_phone_keyboard=False,three_phase_visual=False,bounded_scene_reads=False,freshness_policy=None,
                 raw_phone_image=False,separate_phone_warmup=False,binary_raw_phone=False,private_continuation=None):
        try:
            if type(binding) is not TvNativePhysicalBinding or type(obs_settings) is not ObsSettings:
                raise ValueError
            binding.require_valid()
            self._freshness_policy=freshness_policy
            self._freshness_seal=seal_freshness(freshness_policy,qualification_id=binding.qualification_id)
            if freshness_policy is not None and(not three_phase_visual or not bounded_scene_reads):raise ValueError
            if private_continuation is not None:
                from workers.jio_tv_private_continuation import TvPrivateContinuation
                if type(private_continuation)is not TvPrivateContinuation:raise ValueError
            if type(freshness_policy)is TvFunctionalTaskWindowPolicy and private_continuation is None:
                raise ValueError  # No new task-window mode in Main/default composition.
            if (not _name(source_name) or any(not callable(port)for port in
                    (authority,prepare_ports,clock,utc_clock,scene_factory))
                    or type(visual_phone) is not bool or type(visual_compressed)is not bool
                    or type(visual_compact)is not bool or(visual_compact and not visual_phone)
                    or (decode_gallery is not None and not callable(decode_gallery))
                    or(prepare_activation_ports is not None and not callable(prepare_activation_ports))
                    or(type(visual_window_bundle)is not bool or(visual_window_bundle and not visual_compact))
                    or(type(allow_phone_keyboard)is not bool or(allow_phone_keyboard and not
                        (visual_phone and visual_compact and visual_window_bundle)))
                    or(type(three_phase_visual)is not bool or(three_phase_visual and not
                        (visual_phone and visual_compact and visual_window_bundle)))
                    or(type(bounded_scene_reads)is not bool or(bounded_scene_reads and not three_phase_visual))
                    or(type(raw_phone_image)is not bool or(raw_phone_image and not three_phase_visual))
                    or(type(separate_phone_warmup)is not bool or(separate_phone_warmup and not bounded_scene_reads))
                    or(type(binary_raw_phone)is not bool or(binary_raw_phone and
                        (not raw_phone_image or not bounded_scene_reads)))
                    or not _qualified_png_quality(obs_png_quality)
                    or(decode_app_frame is not None and not callable(decode_app_frame))
                    or (ocr_options is not None and type(ocr_options) is not dict)):
                raise ValueError
        except Exception:
            raise TvNativeRuntimeError('tv_native_runtime_config_invalid') from None
        self._binding,self._settings,self._source_name=binding,obs_settings,source_name
        self._authority,self._prepare,self._clock,self._utc=authority,prepare_ports,clock,utc_clock
        self._scene_factory,self._ocr_options=scene_factory,dict(ocr_options or {})
        self._visual_phone,self._decode_gallery=visual_phone,decode_gallery
        self._visual_compressed=visual_compressed
        self._visual_compact=visual_compact
        self._prepare_activation=prepare_activation_ports
        self._visual_window_bundle=visual_window_bundle
        self._allow_phone_keyboard=allow_phone_keyboard
        self._three_phase_visual=three_phase_visual
        self._raw_phone_image=self._original_raw_phone_image=raw_phone_image
        self._separate_phone_warmup=self._original_separate_phone_warmup=separate_phone_warmup
        self._binary_raw_phone=self._original_binary_raw_phone=binary_raw_phone
        self._private_continuation=self._original_private_continuation=private_continuation
        self._private_continuation_frozen=None if private_continuation is None else private_continuation.frozen()
        self._bounded_scene_reads=bounded_scene_reads
        self._decode_app_frame=decode_app_frame
        self._obs_png_quality=obs_png_quality
        self._lock=threading.Lock();self._held=False
        self._failure=None

    @property
    def last_failure(self):return self._failure

    def __call__(self,worker,job,*,private_guard=None):
        # An isolated dispatcher may add its exact case/reservation guard.
        # It is an extra runtime condition, NEVER a substitute for the native
        # physical guard, journal, source binding or completion/drain checks.
        if private_guard is not None and not callable(private_guard):
            raise TvNativeRuntimeError('tv_native_runtime_config_invalid')
        if not self._lock.acquire(blocking=False):
            raise TvNativeRuntimeError('tv_native_runtime_busy')
        session=owner=None;transferred=False;owns=True;marker=None;marker_saved=False;native_drained=False
        stage='private_scope'
        activation=None;activation_drain_check=None
        def release():
            nonlocal owns
            if owns:owns=False;self._lock.release()
        def require_private():
            if private_guard is None:return
            result=private_guard()
            if inspect.iscoroutine(result)and inspect.getcoroutinestate(result)==inspect.CORO_CREATED:
                result.close()
            if result is not True:raise TvNativeRuntimeError()
        try:
            if self._held or type(job) is not dict:raise ValueError
            require_private()
            stage='job_binding'
            snapshot=deepcopy(job)
            journal=getattr(worker,'_tv_journal',None)
            config=worker.config
            cleanup = snapshot.get('state') in {'awaiting_customer_resend', 'manual_review', 'cancelled'}
            scope = (TvCleanupScope.from_job(snapshot, owner=config.worker_id,
                fencing_token=worker._device_fencing_token) if cleanup else TvActionScope.from_job(snapshot))
            if (not isinstance(journal,TvInputJournal) or journal._jobs is not worker.jobs
                    or journal._leases is not worker.device_leases
                    or getattr(worker.device,'config',None) is not config
                    or snapshot.get('tv_qualification_id')!=self._binding.qualification_id
                    or snapshot.get('assigned_device_id')!=self._binding.device_id
                    or config.device_id!=self._binding.device_id
                    or not cleanup and config.worker_id!=snapshot.get('lease_owner')
                    or type(config.phone_serial) is not str
                    or hashlib.sha256(config.phone_serial.encode()).hexdigest()!=self._binding.phone_serial_sha256
                    or getattr(config,'dry_run',True) is not False
                    or type(getattr(worker,'_device_fencing_token',None)) is not int
                    or not cleanup and worker._device_fencing_token!=snapshot.get('device_fencing_token')
                    or snapshot.get('recovery_state') is not None):
                raise ValueError
            from workers.jio_tv_mobile_change import is_number_replacement
            phase=('cleanup' if cleanup else 'resend' if scope.phase=='request'
                and snapshot.get('otp_expiry_requeues',0)>0 and not is_number_replacement(snapshot) else scope.phase)
            if phase not in {'request','verify','resend','cleanup'}:raise ValueError
            def require_scope():
                if cleanup:
                    from utils.jio_customer_controls import idle_cleanup_busy_filter
                    if (journal._jobs.find_one(cleanup_query(scope._metadata), {'_id':1}) is None
                            or journal._jobs.find_one(idle_cleanup_busy_filter(_utc(self._utc())), {'_id':1}) is not None):
                        raise ValueError
                else:
                    journal.require_owned(scope)
            continuation=self._original_private_continuation
            if cleanup and (private_guard is not None or continuation is not None):raise ValueError
            from workers.jio_tv_shared_private_guard import TvPrivateScopeGuard,TvSharedNativeGuard
            shared_private=type(private_guard)is TvPrivateScopeGuard
            if shared_private:private_guard.require_binding(journal,self._binding,continuation)
            if type(self._freshness_policy)is TvFunctionalTaskWindowPolicy and not shared_private:raise ValueError
            if self._private_continuation is not continuation:raise ValueError
            pending={'device_id':self._binding.device_id,'state':'intent'}
            if continuation is not None:
                continuation.require_new_job(snapshot,self._binding,private_guard=private_guard,
                    journal=journal,now=_utc(self._utc()))
                if continuation.frozen()!=self._private_continuation_frozen:raise ValueError
                pending=continuation.pending_query()
            if journal._intents.find_one(pending, {'_id':1}) is not None:
                raise ValueError  # Resolve history factually, never through a fresh native factory.
            frozen=(config,worker.device,config.adb_path,config.phone_serial,config.device_id,
                config.worker_id,worker._device_fencing_token)
            read_receipt={'lease_until':None}
            def local_guard(*, check_authority=True):
                if(self._private_continuation is not continuation or continuation is not None
                        and continuation.frozen()!=self._private_continuation_frozen):raise TvNativeRuntimeError()
                if self._raw_phone_image is not self._original_raw_phone_image:raise TvNativeRuntimeError()
                if self._separate_phone_warmup is not self._original_separate_phone_warmup:raise TvNativeRuntimeError()
                if self._binary_raw_phone is not self._original_binary_raw_phone:raise TvNativeRuntimeError()
                freshness_limit(self._freshness_policy,self._freshness_seal,
                    qualification_id=self._binding.qualification_id)
                self._binding.require_valid()
                if (self._held or (check_authority and self._authority(self._binding) is not True)
                        or worker.config is not config or worker.device is not frozen[1]
                        or (worker.config,worker.device,worker.config.adb_path,worker.config.phone_serial,
                            worker.config.device_id,worker.config.worker_id,worker._device_fencing_token)!=frozen
                        or getattr(worker.device,'config',None) is not config
                        or getattr(worker,'_tv_native_undrained',None) is not None):
                    raise TvNativeRuntimeError()
                return True
            def current_guard(*, _activation=None):
                # Always fresh, including every controller/input call. The
                # optional scene-only bracket NEVER replaces this callback.
                # Preserve original double admission BEFORE the native marker
                # is written. Once this exact marker is owned, the first
                # boundary is local-only: all work below is READ ONLY. The
                # SAME uncached source authority still runs AFTER ownership
                # IO and BEFORE return/input; never reuse an earlier result.
                local_guard(check_authority=not marker_saved)
                options={}if continuation is None else{'private_continuation':continuation,'utc_clock':self._utc}
                activation_result=None
                if _activation is not None:
                    from workers.jio_tv_activation_guard_read import TvActivationGuardRead
                    from workers.jio_tv_activation_intent import TvActivationScope
                    if(type(_activation)is not tuple or len(_activation)!=2
                            or type(_activation[0])is not TvActivationGuardRead
                            or _activation[0]._journal is not journal
                            or type(_activation[1])is not TvActivationScope
                            or _activation[1]._metadata.get('_id')!=snapshot['_id']
                            or shared_private or continuation is not None):raise TvNativeRuntimeError()
                    current,lease,history,recovery=_activation[0].read(_activation[1],owners=worker.owner_logins)
                    activation_result=(current,lease,history)
                elif shared_private:
                    private_guard.require_binding(journal,self._binding,continuation)
                    lease,recovery=private_guard.native_snapshot()
                else:
                    lease,recovery=read_native_guard(worker.device_leases,worker.owner_logins,
                        device_id=self._binding.device_id,owner=config.worker_id,token=frozen[-1],**options)
                now=_utc(self._utc())
                if (type(lease) is not dict or 'focus_drain_state' in lease
                        or (lease.get('tv_native_drain_state')!=marker if marker_saved and not native_drained
                            else 'tv_native_drain_state' in lease)
                        or(native_drained and(session.drained is not True or owner is None
                            or not owner.owns_drain(owner.drain_receipt)))
                        or _utc(lease.get('lease_until'))<=now or reserves_device(recovery,now=now)
                        or (recovery and recovery.get('command_state')=='queued')
                        or self._authority(self._binding) is not True):
                    raise TvNativeRuntimeError()
                finished=_utc(self._utc())
                if (finished<now or _utc(lease.get('lease_until'))<=finished
                        or continuation is not None and not continuation.time_valid(finished)
                        or worker.config is not config or worker.device is not frozen[1]
                        or worker._device_fencing_token!=frozen[-1]
                        or worker.config.adb_path!=frozen[2] or worker.config.phone_serial!=frozen[3]
                        or worker.config.device_id!=frozen[4] or worker.config.worker_id!=frozen[5]):
                    raise TvNativeRuntimeError()
                read_receipt['lease_until']=_utc(lease.get('lease_until'))
                if type(self._freshness_policy)is TvFunctionalTaskWindowPolicy:
                    read_receipt['lease_until']=min(read_receipt['lease_until'],_utc(continuation.expires_at))
                return activation_result if activation_result is not None else True
            if shared_private:current_guard=TvSharedNativeGuard(current_guard,private_guard)
            from workers.jio_tv_activation_executor import TvBoundedExistingActivationBuilder
            if (not shared_private and continuation is None
                    and type(self._prepare_activation)is TvBoundedExistingActivationBuilder
                    and self._prepare_activation._coalesced_ownership_reads is True):
                from workers.jio_tv_activation_guard_read import TvActivationNativeGuard
                current_guard=TvActivationNativeGuard(current_guard,journal,snapshot['_id'])
            stage='physical_ownership'
            current_guard();require_scope();require_private()
            leases=worker.device_leases.with_options(write_concern=WriteConcern(w='majority',j=True))
            marker={'schema':1,'state':'retained','scope_sha256':hashlib.sha256(uuid4().bytes).hexdigest()}
            try:
                stage='native_marker'
                result=leases.update_one({'_id':self._binding.device_id,'owner':config.worker_id,
                    'fencing_token':frozen[-1],'lease_until':{'$gt':_utc(self._utc())},
                    'focus_drain_state':{'$exists':False},'tv_native_drain_state':{'$exists':False}},
                    {'$set':{'tv_native_drain_state':marker}})
                if result.acknowledged is not True or result.matched_count!=1:raise ValueError
                marker_saved=True
            except BaseException:
                # Even a lost ACK can have persisted the new marker. Never
                # blind-unset it or open native resources after uncertainty.
                self._held=True;worker._tv_native_undrained=self
                raise
            stage='scene_binding'
            current_guard();require_scope()
            phone=PhoneSnapshotBinding('native-phone-'+uuid4().hex,'native-job-'+uuid4().hex,
                self._binding.device_id,config.phone_serial,self._binding.boot_id)
            scene_binding=TvNativeSceneBinding(self._binding.qualification_id,self._binding.source_uuid,phone)
            read_authority=TvNativeReadAuthority(binding=scene_binding,guard=current_guard)
            if self._bounded_scene_reads:
                def local_read(expected):
                    if expected is not scene_binding:raise TvNativeRuntimeError()
                    # Intermediate READ checks are identity/expiry checks, not
                    # input authority. Rehashing the full source tree here on
                    # every pixel/phone callback consumed the entire frame
                    # budget. The bracket still invokes current_guard with
                    # fresh source hashes and DB ownership before AND after
                    # every observation; all input guards remain unchanged.
                    return local_guard(check_authority=False)
                scene_read=TvSceneReadBracket(binding=scene_binding,authority=read_authority,
                    local_scope=local_read,lease_until=lambda:read_receipt['lease_until'],
                    clock=self._clock,utc_clock=self._utc,freshness_policy=self._freshness_policy)
            scene_options=({'visual_phone':True,'decode_gallery':self._decode_gallery,
                'visual_compressed':self._visual_compressed,'visual_compact':self._visual_compact}
                if self._visual_phone else {})
            if self._visual_window_bundle:
                scene_options['visual_window_bundle']=True
            if self._allow_phone_keyboard:
                scene_options['allow_phone_keyboard']=True
            if self._three_phase_visual:
                scene_options['three_phase_visual']=True
            if self._raw_phone_image:scene_options['raw_phone_image']=True
            if self._bounded_scene_reads:scene_options['read_authorization']=scene_read
            if self._separate_phone_warmup:scene_options['separate_phone_warmup']=True
            if self._binary_raw_phone:scene_options['binary_raw_phone']=True
            if self._freshness_policy is not None:scene_options['freshness_policy']=self._freshness_policy
            if self._decode_app_frame is not None:
                scene_options['decode_app_frame']=self._decode_app_frame
            if self._obs_png_quality is not None:
                scene_options['obs_png_quality']=self._obs_png_quality
            stage='scene_construction'
            session=self._scene_factory(binding=scene_binding,obs_settings=self._settings,
                source_name=self._source_name,adb_path=config.adb_path,authority=read_authority,
                ocr_options=self._ocr_options,clock=self._clock,**scene_options)
            if type(session) is not TvNativeSceneSession:raise ValueError
            async def finalize():
                nonlocal native_drained
                try:
                    await session.close()
                    if not session.drained:raise ValueError
                    if activation is not None:
                        if (activation.native_drain_check is not activation_drain_check
                                or not _native_drain_confirmed(activation_drain_check)):
                            raise ValueError  # OBS/OCR close cannot prove native app work stopped.
                    result=leases.update_one({'_id':self._binding.device_id,'owner':config.worker_id,
                        'fencing_token':frozen[-1],'tv_native_drain_state':marker},
                        {'$unset':{'tv_native_drain_state':''}})
                    if result.acknowledged is not True or result.matched_count!=1:raise ValueError
                    # A post-drain completion write still needs the original
                    # physical lease, but must not demand a marker this exact
                    # finalizer has just cleared. No receipt, no permission.
                    native_drained=True
                except BaseException:
                    self._held=True
                    worker._tv_native_undrained=session
                    raise
                finally:release()
            owner=TvAsyncOwner(finalize=finalize)
            stage='scene_open'
            owner.call(session.open)
            identity=session.identity
            def observe_scene(*,after):return owner.call(session.observe,after=after)
            require_scope();current_guard()
            from workers.jio_tv_native_ports import TvNativePortBuilder
            stage='ports_construction'
            if type(self._prepare) is TvNativePortBuilder:
                build = self._prepare.prepare_cleanup if cleanup else self._prepare.prepare
                ports=build(worker,deepcopy(snapshot),identity,observe_scene,current_guard,owner,
                    session=session)
            else:
                ports=self._prepare(worker,deepcopy(snapshot),identity,observe_scene,current_guard,owner)
            expected={'request':TvRequestPorts,'verify':TvVerifyPorts,'resend':TvResendPorts,'cleanup':TvCleanupPorts}[phase]
            stage='ports_binding'
            if (type(ports) is not expected or ports.freshness_policy is not self._freshness_policy
                    or ports.observe_scene is not observe_scene
                    or ports.guard is not current_guard or ports.clock is not self._clock
                    or (phase!='resend' and ports.qualification_id!=identity.qualification_id)
                    or any(getattr(ports,name)!=getattr(identity,name)for name in
                        ('source_session','source_uuid','phone_session','context'))):
                raise ValueError
            if phase in {'request','verify','cleanup'} and (type(ports.transport) is not TvKeyTransport
                    or ports.transport._device is not worker.device or ports.transport._guard is not current_guard):
                raise ValueError
            activation=None
            registered_request = phase == 'request' and (
                ports.reuse_registered_number is True or ports.direct_standby_editor is True)
            if registered_request and self._prepare_activation is None:
                raise ValueError  # Do not park a no-OTP order without its common activation handoff.
            if (phase=='verify' or registered_request) and self._prepare_activation is not None:
                stage='activation_construction'
                # Only a separately qualified adapter may supply native app
                # ports. Build them against THIS retained session, before any
                # verification input; never reconstruct/rename a later epoch.
                metadata={key:deepcopy(snapshot[key])for key in('_id','state','number_backend',
                    'assigned_device_id','lease_owner','device_fencing_token','lease_until',
                    'tv_qualification_id','target_app','clear_app_data','open_app','otp_generation',
                    'otp_expiry_requeues','cycle_number','job_kind')if key in snapshot}
                activation_options = {'registered_number_request': True} if registered_request else {}
                candidate=self._prepare_activation(worker,metadata,identity,
                    observe_scene,current_guard,owner,session=session,**activation_options)
                if(type(candidate)is not TvActivationPorts or candidate.freshness_policy is not self._freshness_policy
                        or candidate.guard is not current_guard
                        or candidate.clock is not self._clock
                        or(candidate.native_drain_check is not None and not callable(candidate.native_drain_check))
                        or any(getattr(candidate,key)!=getattr(identity,key)for key in
                            ('qualification_id','source_session','source_uuid','phone_session','context'))):
                    raise ValueError
                activation=candidate
                activation_drain_check=activation.native_drain_check
            stage='runtime_construction'
            require_scope();current_guard();require_private()
            runtime=TvJobRuntime(journal,owner=owner,qualification_id=identity.qualification_id,
                private_guard=current_guard if private_guard is None else private_guard,activation_ports=activation,
                continue_after_verify=phase=='verify' and activation is not None,
                continue_registered_number=registered_request and activation is not None,**{phase+'_ports':ports})
            require_private()
            transferred=True
            return runtime
        except BaseException as error:
            attributes=BaseException.__dict__['__dict__'].__get__(error)
            code=attributes.get('code')
            allowed={'tv_native_runtime_held','tv_native_ports_unqualified','tv_native_ports_config_invalid',
                'tv_runtime_config_invalid','tv_native_scene_unqualified','tv_native_scene_drain_unproved',
                'tv_input_scope_lost','tv_input_journal_unavailable','tv_input_scope_invalid'}
            self._failure=TvNativeRuntimeFailure(stage,code if type(code)is str and code in allowed else'unavailable')
            if owner is not None:
                try:owner.close()
                except BaseException:
                    self._held=True;worker._tv_native_undrained=session
                    raise TvNativeRuntimeError('tv_native_runtime_drain_unproved') from None
            elif marker_saved:
                self._held=True;worker._tv_native_undrained=session or self
            if not isinstance(error,Exception):raise
            raise TvNativeRuntimeError() from None
        finally:
            if not transferred:release()
