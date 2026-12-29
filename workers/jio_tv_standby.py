"""Post-delivery menu-only parking, never OTP/activation or cached readiness.

The durable pointer describes an untouched or explicitly emptied editor, not
an authorization. A new order owns its own fence and reads the actual screen
before direct entry. Historical numbers never constitute registration proof.
Unknown input shares the production journal's existing per-device hold.
"""
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
from itertools import groupby
import re
from uuid import uuid4

from pymongo.write_concern import WriteConcern

from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout


class TvStandbyError(RuntimeError):
    def __init__(self):self.code='tv_standby_held';super().__init__(self.code)


class _YieldStandby(BaseException):
    # A completed finite stage is not a transport failure. Preserve this
    # control signal across PhoneLauncher's ordinary exception sanitization.
    pass


def _utc(value):
    if type(value)is not datetime:raise TvStandbyError()
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


def _number(value):return type(value)is str and re.fullmatch('[6-9][0-9]{9}',value)is not None


@dataclass(frozen=True,repr=False)
class TvStandbyOffer:
    row:dict=field(repr=False)
    store:object=field(repr=False)


@dataclass(frozen=True,repr=False)
class TvStandbyEditor:
    scene:object=field(repr=False)


class TvStandbyStore:
    def __init__(self,rows,*,binding,decrypt):
        if not callable(decrypt):raise TvStandbyError()
        binding.require_valid()
        self.rows=rows.with_options(write_concern=WriteConcern(w='majority',j=True))
        self.binding,self.decrypt=binding,decrypt

    def offer(self,scope=None):
        row=self.rows.find_one({'_id':self.binding.device_id})
        if row is None or row.get('state')!='ready':return None
        if(type(row.get('schema'))is not int or row['schema']!=1
                or row.get('qualification_id')!=self.binding.qualification_id
                or row.get('source_uuid')!=self.binding.source_uuid or row.get('boot_id')!=self.binding.boot_id
                or type(row.get('run_id'))is not str or not re.fullmatch('[a-f0-9]{32}',row['run_id'])
                or type(row.get('fence'))is not int or row['fence']<1
                or type(row.get('original_ciphertext'))is not str):raise TvStandbyError()
        if 'editor_blank'in row and type(row['editor_blank'])is not bool:raise TvStandbyError()
        _utc(row.get('ready_at'))
        if scope is not None:
            values=dict(scope._bindings)
            if(scope.phase!='request' or values['assigned_device_id']!=row['_id']
                    or values['tv_qualification_id']!=row['qualification_id']
                    or values['device_fencing_token']<=row['fence']
                    or values['_id']==row.get('completed_job_id')):raise TvStandbyError()
        original=self.decrypt(row['original_ciphertext'])
        if not _number(original):raise TvStandbyError()
        return TvStandbyOffer(deepcopy(row),self)

    def original(self,offer):
        if type(offer)is not TvStandbyOffer or offer.store is not self:raise TvStandbyError()
        value=self.decrypt(offer.row['original_ciphertext'])
        if not _number(value):raise TvStandbyError()
        return value

    def claim(self,offer,scope):
        self.original(offer)
        current=self.offer(scope)
        if current is None or current.row!=offer.row:raise TvStandbyError()
        values=dict(scope._bindings)
        result=self.rows.update_one({'_id':self.binding.device_id,'state':'ready',
            'run_id':offer.row['run_id'],'original_ciphertext':offer.row['original_ciphertext'],
            'fence':offer.row['fence']},{'$set':{'state':'adopting','consumer_job_id':values['_id'],
                'consumer_revision':scope._revision,'consumer_fence':values['device_fencing_token']}})
        if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()

    def consumed(self,offer,scope):
        self.original(offer)
        result=self.rows.update_one({'_id':self.binding.device_id,'run_id':offer.row['run_id'],
            'state':'adopting','consumer_job_id':dict(scope._bindings)['_id'],
            'consumer_revision':scope._revision,'consumer_fence':dict(scope._bindings)['device_fencing_token']},
            {'$set':{'state':'consumed'},
            '$unset':{'original_ciphertext':''}})
        if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()

    def stale(self,offer):
        self.original(offer)
        result=self.rows.update_one({'_id':self.binding.device_id,'run_id':offer.row['run_id'],
            'state':'ready'},{'$set':{'state':'stale'},'$unset':{'original_ciphertext':''}})
        if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()

    def editor_ready(self,scene):
        offer=self.offer()
        return(offer is not None and scene.native==TvLocation()
            and (scene.editor.page,scene.editor.focus,scene.editor.outcome)==('number','keypad:0','unknown')
            and scene.editor.tv_keyboard is False
            and scene.editor.entry_digits==(''if offer.row.get('editor_blank')is True else self.original(offer)))


def adopt_standby(journal,scope,ports,*,observe,guard):
    """Fresh request adopts an editor, or takes the legacy Back; never sends OTP."""
    from workers.jio_tv_number_navigation import TvSceneCursor,TvNumberNavigator
    from workers.jio_tv_unedited_editor_exit import TvUneditedEditorExit
    provider=ports.standby_offer
    if provider is None:return None
    offer=provider(scope)
    if offer is None:return None
    if type(offer)is not TvStandbyOffer:raise TvStandbyError()
    options={key:getattr(ports,key)for key in('source_session','source_uuid','phone_session','context','clock','freshness_policy')}
    cursor=TvSceneCursor(observe=observe,guard=guard,**options)
    initial=cursor._read(ports.clock())
    if initial.native in {TvLocation('applications_list','aha',aha_ready=True),TvLocation('myjio_home','home')}:
        offer.store.stale(offer)
        return None  # Operator moved it; use ordinary fresh launcher, never cached position.
    original=offer.store.original(offer);profile=None
    editor=initial.editor
    expected_digits=''if offer.row.get('editor_blank')is True else original
    if (getattr(ports,'direct_standby_editor',False)is True and initial.native==TvLocation()
            and(editor.page,editor.focus,editor.outcome)==('number','keypad:0','unknown')
            and editor.tv_keyboard is False and editor.entry_digits==expected_digits):
        def adopt():
            cursor._guard()
            # The original blank-editor pair was qualified above. Claiming
            # its durable bookmark is bookkeeping, NOT a physical input grant.
            # Slow reservation IO must not invalidate that historical fact.
            # Number entry obtains its OWN new full pair before any key.
            if cursor._now()<initial.observed_at:raise TvStandbyError()
            offer.store.claim(offer,scope)
            cursor._guard();offer.store.consumed(offer,scope)
            return True
        journal.perform(scope,'adopt_standby_editor',adopt)
        return TvStandbyEditor(initial)
    if(initial.native==TvLocation()and(editor.page,editor.focus,editor.outcome)==('number','keypad:0','unknown')
            and editor.tv_keyboard is False and editor.entry_digits==expected_digits):
        def leave():
            nonlocal profile
            guard();offer.store.claim(offer,scope)
            exit=TvUneditedEditorExit(observe=observe,remote=ports.remote,guard=guard,
                refresh_dispatch=ports.prepare_scene_observation is not None,
                wait_for_transition=ports.wait_for_navigation_transition,**options)
            if offer.row.get('editor_blank')is True:raise TvStandbyError()
            profile=exit.leave(after=ports.clock(),original_mobile=original)
            guard();offer.store.consumed(offer,scope)
            return True
        journal.perform(scope,'leave_standby_editor',leave)
    elif(initial.native.page,initial.native.focus)==('myjio_profile','registered_mobile'):
        if initial.native.registered_mobile!=original:raise TvStandbyError()
        # An owner may already have pressed Back. Still no historical number
        # becomes registration proof: the request inspects this Profile again.
        def acknowledge_profile():
            guard();offer.store.claim(offer,scope);offer.store.consumed(offer,scope)
            return True
        journal.perform(scope,'leave_standby_editor',acknowledge_profile);profile=initial
    else:raise TvStandbyError() # OTP, changed digits, another account or unknown page: NO input.
    return TvNumberNavigator.existing_entry(profile)


_ROWS={'aha':0,'hoichoi':3,'jiohotstar':5,'sonyliv':17,'zee5':22}


def _normal_recovery_sequence(sequence,*,checkpoint_only):
    # The admitted TV's top bar was live-qualified with THREE Left presses.
    # The old ten-Left prefix can wrap past its anchor. Correct only that
    # exact legacy prefix; retain every Right/OK/Down/wait and custom route.
    legacy=('HOME','WAIT:3','UP','UP')+('LEFT',)*10+('RIGHT',)*3
    if checkpoint_only is True and type(sequence)is tuple and sequence[:len(legacy)]==legacy:
        return sequence[:4]+('LEFT',)*3+sequence[14:]
    return sequence
_TERMINAL=('completed','delivered','cancelled','refunded','failed','expired','manual_review')


def _busy_filter():
    return {'$or':[{'state':{'$nin':list(_TERMINAL)}},{'otp_idle_cleanup_pending':True},
        {'tv_runtime_blocked':True},
        {'state':'cancelled','otp_request_confirmed':True,'otp_idle_cleanup_pending':{'$exists':False}}]}


def _completed_fact(completed,receipt,now):
    from workers.jio_tv_activation_open import TvActivationOpenCommitter
    _completed_state(completed,now)
    if(type(receipt)is not dict or receipt.get('state')!='completed'
            or receipt.get('action')!='activate_app'
            or receipt.get('_id')!=completed.get('tv_activation_intent_id')
            or receipt.get('job_id')!=completed['_id']
            or receipt.get('device_id')!=completed.get('assigned_device_id')
            or receipt.get('qualification_id')!=completed.get('tv_qualification_id')):
        raise TvStandbyError()
    fact=TvActivationOpenCommitter._completion_fact(receipt,receipt.get('open_receipt'),now)
    if(fact['cleanup_state']!='completed' or _utc(fact['recorded_at'])!=_utc(completed['completed_at'])
            or any(receipt['job_snapshot'].get(k)!=completed.get(k)for k in('target_app','cycle_number'))):
        raise TvStandbyError()
    return True


def _completed_state(completed,now):
    """Delivery acknowledgement advances a completion; it is not new input."""
    if completed.get('state')not in {'completed','delivered'}:raise TvStandbyError()
    if completed['state']=='delivered':
        handled=_utc(completed.get('bot_handled_at'))
        if(not _utc(completed.get('completed_at'))<=handled<=_utc(completed.get('updated_at'))<=now
                or _utc(completed.get('purge_at'))!=handled+timedelta(days=90)):
            raise TvStandbyError()


def _same_completed_source(expected,current,now):
    if(expected.get('state')not in {'completed','delivered'}
            or expected['state']=='delivered'and current.get('state')!='delivered'):
        return False
    _completed_state(current,now)
    return not any((_utc(current.get(k))!=_utc(v)if type(v)is datetime else
        current.get(k)!=v or type(current.get(k))is not type(v))for k,v in expected.items()if k!='state')


class TvStandbyService:
    """Menu-only parking after delivery OR a separately authorized idle connect."""
    def __init__(self,setup,journal,rows,*,live_jobs=None,blank_editor=False,checkpoint_only=False):
        from workers.jio_tv_input_journal import TvInputJournal
        if (not isinstance(journal,TvInputJournal)or type(blank_editor)is not bool
                or type(checkpoint_only)is not bool):raise TvStandbyError()
        self._blank_editor=blank_editor
        self._checkpoint_only=checkpoint_only
        self.setup,self.journal=setup,journal
        self.rows=rows.with_options(write_concern=WriteConcern(w='majority',j=True))
        self.live_jobs=journal._jobs if live_jobs is None else live_jobs
        self.triggers=self.rows.database[self.rows.name+'_triggers'].with_options(
            write_concern=WriteConcern(w='majority',j=True))
        self._next_poll=0.0
        self._connection_epoch=None
        self._connection_done=False
        self.last_read_failure=None
        if any(c.database!=journal._jobs.database for c in(self.rows,self.live_jobs,journal._leases,journal._intents)):
            raise TvStandbyError()

    def store(self,worker):return TvStandbyStore(self.rows,binding=self.setup.binding,decrypt=worker.decrypt)

    def park(self,worker,completed):
        return self._run(worker,completed,closing=False)

    def phone_reconnected(self):
        """Re-arm idle qualification after actual phone preflight, no input.

        Only transient presence bookkeeping is invalidated. Persisted partial
        work, held intents, source/fence guards and customer priority remain
        unchanged; tick still admits the existing recovery independently.
        """
        self._connection_epoch=None;self._connection_done=False;self._next_poll=0.0

    def _connection(self):
        """Read-only presence, never launch OBS because the owner closed it."""
        from workers.jio_obs_order_reset import ObsOrderOptions,WindowsObsProcess
        from workers.jio_tv_obs import ObsCapture
        options=ObsOrderOptions.from_environment()
        process=WindowsObsProcess(options.executable).running()
        if len(process)!=1:return None
        with ObsCapture(self.setup.settings,self.setup.source_name)as capture:
            capture._source_ready()
            if capture._source_uuid!=self.setup.binding.source_uuid:raise TvStandbyError()
        return(process,self.setup.binding.source_uuid,self.setup.binding.boot_id)

    def tick(self,worker):
        """Idle-loop hook: once per OBS connection/startup, never a fake order.

        The caller releases the physical lease. Busy jobs, recovery, mode and
        unknown inputs are checked again by the same fresh full stage guard.
        """
        if worker.config.dry_run or worker.number_backend()!='tv':
            self._connection_epoch=None;self._connection_done=False
            return False
        now=self.setup.clock()
        if now<self._next_poll:return False
        self._next_poll=now+5
        # Customer work wins BEFORE the potentially slow Windows process/OBS
        # connection probe. Waiting for an OTP is still a busy live session;
        # probing idle standby here delayed a newly supplied number/code.
        if getattr(worker,'_unavailable_number_lane',False):return False
        if self.live_jobs.find_one(_busy_filter(),{'_id':1})is not None:return False
        try:connection=self._connection()
        except Exception:connection=None
        if connection is None:
            self._connection_epoch=None;self._connection_done=False
            return False
        if self._connection_epoch!=connection:
            self._connection_epoch=connection;self._connection_done=False
        if self._connection_done:return False
        # A customer may arrive while the read-only connection probe ran.
        # Recheck before a lease, trigger or any preparation/input.
        if self.live_jobs.find_one(_busy_filter(),{'_id':1})is not None:return False
        previous=self.rows.find_one({'_id':self.setup.binding.device_id},{'state':1})
        if previous is not None and previous.get('state')not in {'ready','yielded','consumed','closed','stale'}:
            return False # Persistent unknown/partial work is never replayed.
        if getattr(worker,'_device_fencing_token',None)is None and worker.acquire_device_lease()is None:return False
        trigger=dict(_id=uuid4().hex,schema=1,kind='obs_idle_connect',
            device_id=self.setup.binding.device_id,qualification_id=self.setup.binding.qualification_id,
            source_uuid=self.setup.binding.source_uuid,boot_id=self.setup.binding.boot_id,
            connection_sha256=hashlib.sha256(repr(connection).encode()).hexdigest(),
            owner=worker.config.worker_id,fence=worker._device_fencing_token)
        result=self.triggers.insert_one(trigger)
        if result.acknowledged is not True:raise TvStandbyError()
        prepared=False
        try:
            prepared=self._run(worker,None,closing=False,idle_trigger=trigger)
            self._connection_done=prepared is True
            return prepared
        finally:
            # No rapid retries of an unavailable picture. Unknown input is a
            # persistent hold, never retried by this timer or a reconnect.
            self._next_poll=self.setup.clock()+(5 if prepared else 30)

    def close(self,worker):
        row=self.rows.find_one({'_id':self.setup.binding.device_id})
        if row is None or row.get('state')in {'consumed','closed','stale'}:return False
        if row.get('state')not in {'ready','yielded'}:raise TvStandbyError()
        idle_trigger=None
        completed=None
        if row.get('trigger_kind')=='obs_idle_connect':
            idle_trigger=self.triggers.find_one({'_id':row.get('idle_trigger_id')})
            if idle_trigger is None:raise TvStandbyError()
        else:
            completed=self.journal._jobs.find_one({'_id':row.get('completed_job_id')})
            if completed is None:raise TvStandbyError()
        if self._run(worker,completed,closing=True,idle_trigger=idle_trigger)is not True:raise TvStandbyError()
        return True

    def _run(self,worker,completed,*,closing,idle_trigger=None):
        from workers.jio_tv_async_owner import TvAsyncOwner
        from workers.jio_tv_apps_decoder import TvAppsFrameDecoder
        from workers.jio_tv_gallery_pixels import parse_gallery_launch_pixels
        from workers.jio_tv_native_scene import TvNativeSceneBinding,TvNativeSceneSession
        from workers.jio_tv_phone_state import PhoneSnapshotBinding
        from workers.jio_tv_read_authority import TvNativeReadAuthority
        from workers.jio_tv_scene_read_bracket import TvSceneReadBracket
        from workers.jio_tv_native_ports import TvNativePortBuilder
        from workers.jio_tv_number_navigation import TvNumberNavigator,TvSceneCursor
        from workers.jio_tv_phone import PhoneLauncher,TvHomeSample
        from workers.jio_tv_guard_read import selected_recovery
        from utils.jio_number_mode import MODE_DOCUMENT_ID
        from utils.jio_owner_login import reserves_device
        setup=self.setup;binding=setup.binding;config,device=worker.config,worker.device
        from workers.jio_tv_freshness import TvStandbyFreshnessPolicy
        self.last_read_failure=None
        fence=worker._device_fencing_token
        if(type(fence)is not int or fence<1 or config.dry_run is not False
                or worker.jobs is not self.journal._jobs or worker.device_leases is not self.journal._leases
                or device.config is not config):raise TvStandbyError()
        keys=('_id','state','completed_at','number_backend','assigned_device_id','tv_qualification_id',
            'target_app','cycle_number','tv_cleanup_state','tv_activation_intent_id')
        idle=idle_trigger is not None
        if idle:
            expected=deepcopy(idle_trigger)
            if(set(expected)!={'_id','schema','kind','device_id','qualification_id','source_uuid','boot_id',
                    'connection_sha256','owner','fence'}or expected['schema']!=1 or type(expected['schema'])is not int
                    or expected['kind']!='obs_idle_connect' or not re.fullmatch('[a-f0-9]{32}',str(expected['_id']))
                    or not re.fullmatch('[a-f0-9]{64}',str(expected['connection_sha256']))
                    or expected['device_id']!=binding.device_id or expected['qualification_id']!=binding.qualification_id
                    or expected['source_uuid']!=binding.source_uuid or expected['boot_id']!=binding.boot_id
                    or type(expected['fence'])is not int or expected['fence']<1
                    or type(expected['owner'])is not str or not expected['owner']):raise TvStandbyError()
            source=self.triggers
            pointer_source=dict(trigger_kind='obs_idle_connect',idle_trigger_id=expected['_id'])
        else:
            expected={k:deepcopy(completed.get(k))for k in keys}
            source=self.journal._jobs
            pointer_source=dict(completed_job_id=expected['_id'])
        if not idle and(expected['state']not in {'completed','delivered'}or expected['number_backend']!='tv'
                or expected['tv_cleanup_state']!='completed'or expected['target_app']not in _ROWS
                or expected['assigned_device_id']!=binding.device_id
                or expected['tv_qualification_id']!=binding.qualification_id):return False
        if not idle:_utc(expected['completed_at'])
        previous=self.rows.find_one({'_id':binding.device_id})
        # The live blank-editor recheck also hit the 5s read boundary. Admit
        # that idle-only checkpoint, not checkout, OTP or completed cleanup.
        extended_read=(self._checkpoint_only and idle and not closing and previous is not None
                       and ((previous.get('state')=='ready' and previous.get('editor_blank') is True)
                       or previous.get('state')=='stale' and (
                           previous.get('resume_main_checkpoint') is True
                           or previous.get('resume_normal_recovery') is True
                           or previous.get('resume_aha_checkpoint') is True
                           or previous.get('resume_editor_checkpoint') is True)))
        read_policy=TvStandbyFreshnessPolicy(binding.qualification_id) if extended_read else setup.policy
        if not closing and not idle and previous is not None and previous.get('completed_job_id')==expected['_id']:
            return False # No automatic replay after restart, including a held/partial attempt.
        if previous is not None and previous.get('state')not in{'ready','yielded','consumed','closed','stale'}:raise TvStandbyError()
        if idle and not closing and previous is not None and previous.get('state')=='ready':
            # Validate the historical pointer's full device/source/boot shape
            # before carrying it into a new connection's live read.
            offer=self.store(worker).offer()
            if offer is None or offer.row!=previous:raise TvStandbyError()
        run_id=uuid4().hex;pending=None;record=None;marker={'schema':1,'state':'standby','scope_sha256':hashlib.sha256(run_id.encode()).hexdigest()}
        source_delivered=not idle and expected['state']=='delivered'
        marker_saved=False;owner=session=None;started=setup.clock();lease_until=None;last_mode=None;last_pulse=started
        def local():
            return(worker.config is config and worker.device is device and device.config is config
                and worker._device_fencing_token==fence and config.device_id==binding.device_id)
        def read():
            nonlocal lease_until,last_mode,last_pulse,source_delivered
            if not local()or setup.authority(binding)is not True or setup.clock()-started>450:raise TvStandbyError()
            busy=_busy_filter()
            lookups=[('recovery',worker.owner_logins,[{'$match':{'_id':'default'}},{'$limit':2}]),
                ('mode',worker.mode_control,[{'$match':{'_id':MODE_DOCUMENT_ID}},{'$limit':2}]),
                ('completed',source,[{'$match':{'_id':expected['_id']}},{'$limit':2}]),
                ('activation',self.journal._intents,[{'$match':{'_id':expected.get('tv_activation_intent_id','')}},{'$limit':2}]),
                ('own',self.journal._intents,[{'$match':{'_id':pending or ''}},{'$limit':2}]),
                ('busy',self.live_jobs,[{'$match':busy},{'$limit':1}]),
                ('foreign',self.journal._intents,[{'$match':{'device_id':binding.device_id,'state':'intent',
                    '_id':{'$ne':pending or ''}}},{'$limit':1}])]
            pipeline=[{'$match':{'_id':binding.device_id,'owner':config.worker_id,'fencing_token':fence}},{'$limit':2}]
            pipeline +=[{'$lookup':{'from':collection.name,'pipeline':query,'as':'_standby_'+name}}
                for name,collection,query in lookups]
            rows=list(self.journal._leases.aggregate(pipeline,maxTimeMS=1000,batchSize=2));now=datetime.now(timezone.utc)
            if len(rows)!=1:raise TvStandbyError()
            row=rows[0];modes=row.pop('_standby_mode',[]);sources=row.pop('_standby_completed',[])
            activation=row.pop('_standby_activation',[]);own=row.pop('_standby_own',[])
            recovery=selected_recovery(row.pop('_standby_recovery',None),binding.device_id)
            busy_rows=row.pop('_standby_busy',None);foreign=row.pop('_standby_foreign',None)
            if(len(modes)!=1 or modes[0].get('applied_backend')!='tv'
                    or len(sources)!=1 or (any((_utc(sources[0].get(k))!=_utc(v)if type(v)is datetime else
                        sources[0].get(k)!=v or type(sources[0].get(k))is not type(v))for k,v in expected.items())if idle
                        else not _same_completed_source(expected,sources[0],now))
                    or(len(activation)!=1 if not idle else bool(activation))
                    or(pending is None and own or pending is not None and(len(own)!=1 or set(own[0])!=set(record)or any(
                        (_utc(own[0].get(k))!=_utc(v)if type(v)is datetime else own[0].get(k)!=v
                        or type(own[0].get(k))is not type(v))for k,v in record.items())))
                    or type(busy_rows)is not list or type(foreign)is not list or foreign
                    or type(row.get('fencing_token'))is not int or row['fencing_token']!=fence
                    or row.get('owner')!=config.worker_id or 'focus_drain_state'in row
                    or(row.get('tv_native_drain_state')!=marker if marker_saved else 'tv_native_drain_state'in row)
                    or _utc(row.get('lease_until'))<=now or reserves_device(recovery,now=now)
                    or recovery and recovery.get('command_state')=='queued'
                    or not local()or setup.authority(binding)is not True):raise TvStandbyError()
            if not idle:
                if source_delivered and sources[0].get('state')!='delivered':raise TvStandbyError()
                _completed_fact(sources[0],activation[0],now)
                source_delivered=sources[0]['state']=='delivered'
            lease_until=_utc(row['lease_until']);last_mode=modes[0]
            if lease_until<=datetime.now(timezone.utc):raise TvStandbyError()
            if idle and hasattr(worker,'status')and setup.clock()-last_pulse>=20:
                # This OWN, freshly validated menu preparation is queueable
                # work, not an offline device. Keep its existing non-held
                # heartbeat fresh without bypassing heartbeat's drain guard
                # or publishing a fake READY/clearing any error.
                worker.status.update_one({'_id':config.worker_id,'number_backend':'tv',
                    'state':{'$in':['online','ready','working']},'dry_run':False,
                    'last_error_code':{'$exists':False}},
                    {'$set':{'last_seen_at':now,'updated_at':now}})
                last_pulse=setup.clock()
            return bool(busy_rows)
        def guard():read();return True
        def stage(name,body):
            nonlocal pending,record
            if read()or not closing and last_mode.get('desired_backend')!='tv':raise _YieldStandby()
            if(lease_until-datetime.now(timezone.utc)).total_seconds()<30:raise _YieldStandby()
            pending=hashlib.sha256(('tv-standby-v1:'+run_id+':'+name).encode()).hexdigest()
            record=dict(_id=pending,schema=1,action='standby_'+name,state='intent',
                device_id=binding.device_id,qualification_id=binding.qualification_id,
                owner=config.worker_id,fence=fence,run_id=run_id,reserved_at=datetime.now(timezone.utc))
            if idle:record.update(idle_trigger_id=expected['_id'],trigger_kind='obs_idle_connect')
            else:record.update(job_id=expected['_id'],cycle_number=expected['cycle_number'])
            record['reserved_at']=record['reserved_at'].replace(microsecond=record['reserved_at'].microsecond//1000*1000)
            result=self.journal._intents.insert_one(record)
            if result.acknowledged is not True:raise TvStandbyError()
            guard();value=body();guard()
            result=self.journal._intents.update_one({'_id':pending,'state':'intent','run_id':run_id,'fence':fence},
                {'$set':{'state':'transport_acked','acknowledged_at':datetime.now(timezone.utc)}})
            if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()
            pending=None
            return value
        def save(state,**values):
            result=self.rows.update_one({'_id':binding.device_id,'run_id':run_id},
                {'$set':{'state':state,**values}})
            if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()
        def require_remote_connection():
                # Phone-only: no OBS/OCR or TV navigation in this recovery.
                ports.prepare_phone_observation();sample=ports.observe_phone()
                if sample.view.page in {'apps','jio_apps','installed_apps'}:
                    # A stopped launcher can leave its PUBLIC phone sheet
                    # open. Reuse the original bounded phone-only restore,
                    # inside this recovery stage's existing durable intent.
                    # No Android/TV Back, relaunch or Aha screenshot is added.
                    def no_tv_read():raise TvStandbyError()
                    restore=PhoneLauncher(observe_phone=ports.observe_phone,observe_tv=no_tv_read,
                        tap=ports.tap_phone,prepare_launch=guard,guard=guard,
                        phone_session=phone.source_session,tv_session=session.identity.source_session,
                        context=phone.context,clock=setup.clock,sleep=ports.sleep,
                        prepare_phone_observation=ports.prepare_phone_observation,
                        freshness_policy=read_policy,checkpoint_only=True)
                    _,sample=restore._restore_initial_remote(None,sample,lambda body:body())
                if sample.view.page=='remote_reconnect':
                    # The original recovery stage already owns its durable
                    # intent. Reconnect only this exact same-device sheet,
                    # with the existing one-shot prepared PHONE tap. No TV
                    # key or automatic retry of uncertain input is possible.
                    expected=(('try_again',(416,1388,650,1462)),)
                    if (not idle or closing or config.stb_device_label!='Family Room TV'
                            or sample.view.controls!=expected):raise TvStandbyError()
                    def reconnect_guard():
                        guard()
                        if session.last_phone_controls is not sample:raise TvStandbyError()
                        return True
                    ports.tap_phone(expected[0][1],before_dispatch=reconnect_guard)
                    # A successful Try Again tap starts the Bluetooth/STB
                    # handshake, not a connected Remote. Its demonstrated
                    # recovery takes longer than two seconds. Settle ONLY
                    # this error path, then require a new strict Remote read.
                    ports.sleep(8)
                    ports.prepare_phone_observation()
                    sample=ports.observe_phone()
                    # A remaining/repeated sheet or picker is NOT a working
                    # Remote. Bound recovery to one tap, never click again.
                if sample.view.page!='remote' or sample.view.phone_keyboard is not False:
                    raise TvStandbyError()
        def recover_apps():
            # The existing normal sequence, with the existing CURRENT Remote
            # coordinates. No TV screenshot/OCR between these menu taps.
            from workers.jio_tv_native_ports import _POINTS
            guard()
            if self._checkpoint_only:
                require_remote_connection()
            else:
                worker._ensure_jio_remote_ready()
            guard()
            if device.screen_size()!=(720,1600):raise TvStandbyError()
            batch_unavailable=False
            sequence=_normal_recovery_sequence(config.settings_sequence,checkpoint_only=self._checkpoint_only)
            for key,repeated in groupby(sequence):
                count=sum(1 for _ in repeated)
                guard()
                if key.upper().startswith('WAIT:'):
                    for _ in range(count):device.remote_key(key,expected_package='com.jio.home')
                else:
                    if key not in _POINTS:raise TvStandbyError()
                    batched=False
                    if self._checkpoint_only and count>1 and not batch_unavailable:
                        # Reuse the existing bounded, no-replay Monkey transport.
                        # 35ms native tap +465ms gap keeps the same 0.5s cadence.
                        # With a dispatch guard, False means execution never
                        # started; an uncertain dispatched run raises instead.
                        result=device._scripted_remote_rows(key,_POINTS[key],count,465,
                            expected_package='com.jio.home',before_dispatch=guard)
                        if result is True:batched=True
                        elif result is False:batch_unavailable=True
                        else:raise TvStandbyError()
                    if not batched:
                        for index in range(count):
                            if index:guard()
                            device.tap(*_POINTS[key],expected_package='com.jio.home',before_dispatch=guard)
                            ports.sleep(.5)
            return True
        try:
            if read()or not closing and last_mode.get('desired_backend')!='tv':return False
            prior_query={'_id':binding.device_id}
            if previous is None:
                result=self.rows.insert_one({'_id':binding.device_id,'run_id':run_id,'schema':1,
                    'state':'closing'if closing else'preparing',**pointer_source})
                if result.acknowledged is not True:raise TvStandbyError()
            else:
                prior_query.update(run_id=previous.get('run_id'),state=previous.get('state'))
                result=self.rows.replace_one(prior_query,{'_id':binding.device_id,'run_id':run_id,'schema':1,
                    'state':'closing'if closing else'preparing',**pointer_source})
                if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()
            result=self.journal._leases.update_one({'_id':binding.device_id,'owner':config.worker_id,
                'fencing_token':fence,'tv_native_drain_state':{'$exists':False},'focus_drain_state':{'$exists':False}},
                {'$set':{'tv_native_drain_state':marker}})
            if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()
            marker_saved=True
            if idle and not closing:
                # USB reconnect may leave Android Home in front. Reuse the
                # installed app's PUBLIC launcher, never a private activity,
                # force-stop, permission bypass or guessed Remote coordinates.
                device.require_unlocked();guard()
                if device.foreground_package()!='com.jio.home':
                    def resume_remote_app():
                        guard();device.resume_package('com.jio.home');guard()
                        device.require_foreground('com.jio.home')
                        return True
                    stage('resume_jiohome',resume_remote_app)
                # The ensuing paired visual read still has to recognize the
                # actual Remote controls; package identity is not readiness.
            if not self._checkpoint_only:setup.reset(guard)
            phone=PhoneSnapshotBinding('standby-phone-'+run_id,'standby-'+run_id,binding.device_id,config.phone_serial,binding.boot_id)
            bound=TvNativeSceneBinding(binding.qualification_id,binding.source_uuid,phone)
            authority=TvNativeReadAuthority(binding=bound,guard=guard)
            bracket=TvSceneReadBracket(binding=bound,authority=authority,local_scope=lambda b:b is bound and local(),
                lease_until=lambda:lease_until,clock=setup.clock,utc_clock=lambda:datetime.now(timezone.utc),freshness_policy=read_policy)
            def gallery(png):
                view=parse_gallery_launch_pixels(png,ime_visible=False)
                if idle and view.page=='unknown':
                    from workers.jio_tv_remote_pixels import parse_home_remote_tile
                    view=parse_home_remote_tile(png,ime_visible=False)
                    if view.page=='unknown':
                        from workers.jio_tv_remote_pixels import parse_lost_remote_pixels
                        view=parse_lost_remote_pixels(png,ime_visible=False,
                            device_label=config.stb_device_label)
                return view
            session=TvNativeSceneSession(binding=bound,obs_settings=setup.settings,source_name=setup.source_name,
                adb_path=config.adb_path,authority=authority,
                ocr_options=setup.ocr,clock=setup.clock,
                visual_phone=True,visual_compact=True,visual_window_bundle=True,three_phase_visual=True,
                raw_phone_image=True,allow_phone_keyboard=True,separate_phone_warmup=True,read_authorization=bracket,
                freshness_policy=read_policy,obs_png_quality=80,retry_expired_read=True,
                retry_standby_read=idle and not closing,
                decode_gallery=gallery,
                decode_app_frame=TvAppsFrameDecoder(qualification_id=binding.qualification_id))
            owner=TvAsyncOwner(finalize=session.close)
            if self._checkpoint_only:owner.call(session.open,before_capture=lambda:setup.reset(guard))
            else:owner.call(session.open)
            envelope=dict(_id='standby-'+run_id,state='ready_inspect_profile',number_backend='tv',
                assigned_device_id=binding.device_id,tv_qualification_id=binding.qualification_id,
                lease_owner=config.worker_id,device_fencing_token=fence)
            builder=TvNativePortBuilder(clock=setup.clock,utc_clock=lambda:datetime.now(timezone.utc),
                prepared_phone_taps=True,coalesced_request_reads=True,builtin_foreground_checks=True,
                refresh_launcher_dispatch=True,functional_input_waits=True,
                phone_only_launcher_reads=self._checkpoint_only)
            observe_raw=lambda **kw:owner.call(session.observe,**kw)
            ports=builder.prepare_inspection(worker,envelope,session.identity,observe_raw,guard,owner,session=session)
            latest={'scene':None,'view':None}
            def observe(*,after):
                ports.prepare_scene_observation();value=observe_raw(after=after);ports.phone_from_scene(value)
                pair=session._observer.last_app_observation
                latest.update(scene=value,view=pair[1]if type(pair)is tuple and pair[0]is value else None)
                return value
            options=dict(observe=observe,guard=guard,source_session=session.identity.source_session,
                source_uuid=binding.source_uuid,phone_session=phone.source_session,context=phone.context,
                clock=setup.clock,freshness_policy=read_policy,refresh_dispatch=True,
                input_headroom_seconds=.35 if self._checkpoint_only else 0.0)
            cursor=TvNumberNavigator(remote=ports.remote,wait_for_transition=True,**options)
            idle_first=existing_entry=None
            def normalize():
                value=idle_first if idle_first is not None else cursor._read(setup.clock())
                view=latest['view']
                if existing_entry is not None and value.native==existing_entry:return True
                if value.native==TvLocation('myjio_home','home'):return True
                if(view is not None and view.page=='app_info'and view.target_app in _ROWS
                        and(idle or view.target_app==expected['target_app'])):
                    value=app_step(value,'BACK',signature(view));view=latest['view']
                if view is None or view.page!='applications_list':raise TvStandbyError()
                position=_ROWS.get('aha'if view.focus=='aha'else view.target_app)
                if position is None:raise TvStandbyError()
                while position:
                    # Choose the LOWEST reachable known row, not an unknown intermediate.
                    dest=min(n for n in _ROWS.values()if n<position and position-n<=14)
                    value=app_step(value,'UP',signature(latest['view']),count=position-dest)
                    view=latest['view'];actual=_ROWS.get('aha'if view is not None and view.focus=='aha'else getattr(view,'target_app',None))
                    if actual!=dest:raise TvStandbyError()
                    position=dest
                if value.native!=TvLocation('applications_list','aha',aha_ready=True):raise TvStandbyError()
                return True
            def recover_to_aha():
                nonlocal idle_first,existing_entry
                recover_apps()
                # A transport acknowledgement proves keys were delivered,
                # not that the Apps list or Aha actually has focus.
                value=cursor._read(setup.clock())
                if value.native!=TvLocation('applications_list','aha',aha_ready=True):
                    view=latest['view']
                    if(view is None or view.page not in {'app_info','applications_list'}
                            or view.target_app not in _ROWS):raise TvStandbyError()
                    # The unchanged fixed route can retain the previous app's
                    # selection. Reuse the SAME original app normalization;
                    # transport ACK alone must never manufacture an Aha proof.
                    idle_first=value;existing_entry=None
                    normalize()
                    value=latest['scene']
                if (value.native!=TvLocation('applications_list','aha',aha_ready=True)
                        or session.last_phone_controls.view.page!='remote'):
                    raise TvStandbyError()
                return True
            def clear_editor(value):
                original=value.editor.entry_digits
                if (value.native!=TvLocation()or value.editor.page!='number'
                        or value.editor.focus!='keypad:0'or value.editor.outcome!='unknown'
                        or value.editor.tv_keyboard is not False or not _number(original)):
                    raise TvStandbyError()
                def remote(_key,*,before_dispatch):
                    return device._scripted_remote_rows('OK',(360,784),len(original),10,
                        expected_package='com.jio.home',before_dispatch=before_dispatch)
                # One reserved finite Delete batch; ACK uncertainty is NEVER
                # retried. Exact empty readback is required before READY.
                completed=cursor._dispatch(value,remote,'OK')
                cleared=cursor._read(completed)
                if(cleared.native!=TvLocation()or cleared.editor!=TvReadout(
                        page='number',focus='keypad:0',entry_digits='',tv_keyboard=False)):
                    raise TvStandbyError()
                return cleared
            def signature(view):return None if view is None else(view.page,view.focus,view.target_app)
            def app_step(value,key,expected_view,*,count=None):
                def remote(_key,*,before_dispatch):
                    def final():
                        if before_dispatch()is not True or signature(latest['view'])!=expected_view:raise TvStandbyError()
                        cursor._recent(latest['scene']);return True
                    if count is None:return ports.remote(_key,before_dispatch=final)
                    return device._scripted_remote_rows('UP',(360,560),count,465,
                        expected_package='com.jio.home',before_dispatch=final)
                cursor._recent(value);guard();done=cursor._dispatch(value,remote,key)
                return cursor._read(done)
            if closing:
                original=None
                if previous.get('state')=='ready':
                    original=worker.decrypt(previous['original_ciphertext'])
                    if not _number(original):raise TvStandbyError()
                def leave_editor():
                    value=cursor._read(setup.clock())
                    if value.editor.page=='number':
                        expected_digits=''if previous.get('editor_blank')is True else original
                        if (original is None or value.editor.entry_digits!=expected_digits
                                or value.editor.focus not in {'keypad:0','generate'}
                                or value.editor.outcome not in {'unknown','same_number'}):raise TvStandbyError()
                        value=cursor._step(value,'BACK')
                        cursor._expect_native(value,'myjio_profile','registered_mobile')
                        if value.native.registered_mobile!=original:raise TvStandbyError()
                    for _ in range(4):
                        if value.native==TvLocation('applications_list','aha',aha_ready=True):return True
                        if value.native.page not in{'myjio_profile','myjio_settings','myjio_home'}:raise TvStandbyError()
                        value=cursor._step(value,'BACK')
                    raise TvStandbyError()
                stage('close_editor',leave_editor);save('closed');return True
            # On reconnect/restart, an exact existing untouched parked editor
            # needs a new live observation, NOT another launch or Back key.
            resume_home=(self._checkpoint_only and idle and previous is not None
                         and previous.get('resume_main_checkpoint') is True)
            resume_aha=(self._checkpoint_only and idle and previous is not None
                        and previous.get('resume_aha_checkpoint') is True)
            resume_editor=(self._checkpoint_only and idle and previous is not None
                           and previous.get('state')=='stale' and previous.get('resume_editor_checkpoint') is True)
            known_editor=(previous is not None and previous.get('state')=='ready') or resume_editor
            if self._checkpoint_only and idle and not closing and (known_editor or resume_home or resume_aha):
                # A historical editor pointer cannot prove a live phone
                # connection. On this idle reconnect only, inspect PHONE
                # controls first so a lost Remote does not masquerade as a
                # TV-reader failure. Never add a TV checkpoint here.
                ports.prepare_phone_observation();phone_sample=ports.observe_phone()
                if phone_sample.view.page=='remote_reconnect':
                    stage('reconnect_saved_remote',require_remote_connection)
                elif phone_sample.view.page not in{'remote','jiohome_home'}:
                    raise TvStandbyError()
            if self._checkpoint_only and not closing and not (idle and (known_editor or resume_home or resume_aha)):
                if idle:
                    stage('recover_apps',recover_to_aha)
                else:
                    # A completed original app exit already lands in Apps.
                    # Reuse its existing fresh app-specific normalization to
                    # Aha, not HOME -> Settings -> Apps all over again. An
                    # unknown page still holds; a receipt is never UI proof.
                    stage('normalize_apps',normalize)
            idle_first=(cursor._read(setup.clock()) if idle and not closing
                and(not self._checkpoint_only or known_editor or resume_home or resume_aha) else None)
            if resume_home and(idle_first.native!=TvLocation('myjio_home','home')
                    or session.last_phone_controls.view.page!='remote'):raise TvStandbyError()
            if resume_aha and(idle_first.native!=TvLocation('applications_list','aha',aha_ready=True)
                    or session.last_phone_controls.view.page!='remote'):raise TvStandbyError()
            observed_home=(self._checkpoint_only and idle_first is not None
                and idle_first.native==TvLocation('myjio_home','home')
                and session.last_phone_controls.view.page=='remote')
            recovered_apps=self._checkpoint_only
            if idle_first is not None and idle_first.native==TvLocation('stb_home','home'):
                # Reuse the SAME calibrated normal recovery sequence and
                # Remote transport, before the existing Aha -> MyJio flow.
                # No activation, Clear Data, number, Generate or OTP here.
                if session.last_phone_controls.view.page!='remote':raise TvStandbyError()
                stage('recover_apps',recover_to_aha)
                # Aha was verified once after the fixed sequence. The phone
                # launcher still owns its separate Remote/menu operations.
                idle_first=None;recovered_apps=True
            if idle_first is not None and session.last_phone_controls.view.page=='jiohome_home':
                # Reuse the existing one-shot, fresh paired phone-tap adapter.
                # Only this standby decoder admits the public Home tile. It
                # cannot authorize a D-pad/TV key or bypass Remote readback.
                def recovery_pair():
                    value=observe(after=setup.clock())
                    return(TvHomeSample(value.source_session,value.context,value.sequence,value.observed_at,
                        value.native.page,value.native.focus,started_at=value.phone_before.started_at),
                        session.last_phone_controls)
                recovery=PhoneLauncher(observe_phone=ports.observe_phone,observe_tv=lambda:recovery_pair()[0],
                    tap=ports.tap_phone,prepare_launch=guard,guard=guard,phone_session=phone.source_session,
                    tv_session=session.identity.source_session,context=phone.context,clock=setup.clock,sleep=ports.sleep,
                    observe_pair=recovery_pair,
                    prepare_phone_observation=ports.prepare_phone_observation,refresh_dispatch=True,
                    freshness_policy=read_policy,input_origin=ports.phone_input_origin)
                def open_remote():
                    # Reserving the stage includes storage IO. Acquire a NEW
                    # Home observation after that reservation, not the first
                    # (now possibly old) diagnostic picture above.
                    observe(after=setup.clock())
                    if session.last_phone_controls.view.page!='jiohome_home':raise TvStandbyError()
                    recovery._tap(session.last_phone_controls,'open_remote')
                    return True
                stage('open_remote',open_remote)
                idle_first=cursor._read(setup.clock())
                if session.last_phone_controls.view.page!='remote':raise TvStandbyError()
            if idle and not closing and idle_first is not None and previous is not None and (previous.get('state')=='ready' or resume_editor):
                original=worker.decrypt(previous['original_ciphertext'])
                if not _number(original):raise TvStandbyError()
                current=idle_first
                if resume_editor and(current.native!=TvLocation()or current.editor!=TvReadout(
                        page='number',focus='keypad:0',entry_digits=original,tv_keyboard=False)):
                    raise TvStandbyError() # Candidate only; no navigation or old menu replay.
                blank=previous.get('editor_blank')is True
                expected_digits=''if blank else original
                if(self._blank_editor and current.native==TvLocation()and current.editor.page=='number'
                        and current.editor.focus=='generate'and current.editor.outcome in {'unknown','same_number'}
                        and current.editor.tv_keyboard is False and current.editor.entry_digits==expected_digits):
                    def restore_focus():
                        value=cursor._read(setup.clock())
                        if (value.native!=TvLocation()or value.editor.page!='number'
                                or value.editor.focus!='generate'or value.editor.entry_digits!=expected_digits
                                or value.editor.outcome not in {'unknown','same_number'}
                                or value.editor.tv_keyboard is not False):raise TvStandbyError()
                        value=cursor._step(value,'BACK')
                        if value.native!=TvLocation('myjio_profile','registered_mobile',registered_mobile=original):raise TvStandbyError()
                        value=cursor._step(value,'OK')
                        if value.editor!=TvReadout(page='number',focus='keypad:0',entry_digits=original,tv_keyboard=False):
                            raise TvStandbyError()
                        return value
                    current=stage('restore_editor_focus',restore_focus)
                    blank=False;expected_digits=original
                if(current.native==TvLocation()and current.editor.page=='number'
                        and current.editor.focus=='keypad:0'and current.editor.outcome=='unknown'
                        and current.editor.tv_keyboard is False
                        and current.editor.entry_digits==expected_digits):
                    if self._blank_editor and not blank:
                        stage('clear_editor',lambda:clear_editor(cursor._read(setup.clock())))
                        blank=True
                    save('ready',qualification_id=binding.qualification_id,source_uuid=binding.source_uuid,
                        boot_id=binding.boot_id,fence=fence,original_ciphertext=previous['original_ciphertext'],
                        editor_blank=blank,ready_at=datetime.now(timezone.utc))
                    return True
                if current.editor.page!='unknown':raise TvStandbyError()
            existing_entry=None
            if(idle_first is not None and idle_first.native.page in{'myjio_settings','myjio_profile'}
                    and session.last_phone_controls.view.page=='remote'):
                existing_entry=TvNumberNavigator.existing_entry(idle_first)
            if not recovered_apps:stage('normalize_apps',normalize)
            def home_scene(value,*,wait_only=False):
                allowed={TvLocation('applications_list','aha',aha_ready=True),TvLocation('myjio_home','home'),TvLocation('myjio_loading')}
                if wait_only:allowed.add(TvLocation())
                if value.native not in allowed or value.editor not in{TvReadout(),TvReadout(tv_keyboard=False)}:raise TvStandbyError()
                return TvHomeSample(value.source_session,value.context,value.sequence,value.observed_at,
                    value.native.page,value.native.focus,started_at=value.phone_before.started_at)
            def pair():
                value=observe(after=setup.clock());return home_scene(value),session.last_phone_controls
            launcher=PhoneLauncher(observe_phone=ports.observe_phone,observe_tv=lambda:home_scene(observe(after=setup.clock())),
                tap=ports.tap_phone,prepare_launch=guard,guard=guard,phone_session=phone.source_session,
                tv_session=session.identity.source_session,context=phone.context,clock=setup.clock,sleep=ports.sleep,
                observe_pair=pair,prepare_phone_observation=ports.prepare_phone_observation,
                refresh_dispatch=True,freshness_policy=read_policy,input_origin=ports.phone_input_origin,
                home_wait_seconds=30,observe_wait_tv=lambda:home_scene(ports.observe_wait_scene(after=setup.clock()),wait_only=True),
                checkpoint_only=self._checkpoint_only)
            if existing_entry is None and not observed_home:
                launcher.launch(reserve=lambda body:stage('launch_myjio',body)is not False,
                    reserve_existing_home=lambda body:stage('observe_myjio_home',body)is not False,reread_existing_home=True,
                    reserve_phone_restore=lambda body:stage('restore_phone_remote',body)is not False)
            def editor():
                editor_options={**options,'refresh_dispatch':True} if self._checkpoint_only else options
                nav=TvNumberNavigator(remote=ports.remote,remote_path=ports.remote_path,
                    direct_editor_paths=ports.remote_path is not None,wait_for_transition=True,**editor_options)
                initial=latest['scene'] if self._checkpoint_only else None
                if self._checkpoint_only and existing_entry is None:
                    if initial is None or initial.native!=TvLocation('myjio_home','home'):raise TvStandbyError()
                    value=nav.open(after=initial.phone_before.started_at,initial_scene=initial,
                        refresh_expired_home=True)
                else:value=nav.open(after=setup.clock(),expected_entry=existing_entry)
                if not _number(value.editor.entry_digits):raise TvStandbyError()
                return value
            value=stage('open_editor',editor)
            cipher=worker.fernet.encrypt(value.editor.entry_digits.encode()).decode()
            if self._blank_editor:
                value=stage('clear_editor',lambda:clear_editor(
                    value if self._checkpoint_only else cursor._read(setup.clock())))
            save('ready',qualification_id=binding.qualification_id,source_uuid=binding.source_uuid,
                boot_id=binding.boot_id,fence=fence,original_ciphertext=cipher,
                editor_blank=self._blank_editor,ready_at=datetime.now(timezone.utc))
            return True
        except _YieldStandby:
            if pending is not None:raise TvStandbyError()
            if closing:
                # The single exit stage has NOT started. Preserve the exact
                # previous unedited pointer (including its ciphertext/run),
                # so a later fresh switch can still leave it safely.
                result=self.rows.replace_one({'_id':binding.device_id,'run_id':run_id},previous)
                if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()
            else:save('yielded')
            return False
        except BaseException:
            # Already sanitized by the native reader (phase/reason only), not
            # screenshots, phone numbers, passwords, OTPs or raw exceptions.
            self.last_read_failure=getattr(session,'last_failure',None)
            if marker_saved:
                try:
                    # Before the first input intent, a missing/black picture
                    # may recover later. Never mark an uncertain input safe.
                    effects=list(self.journal._intents.find({'run_id':run_id},{'action':1,'state':1}).limit(20))
                    changed=bool(effects)
                    phone_only=(idle and not closing and effects and all(
                        value.get('state')=='transport_acked'and value.get('action')in{
                            'standby_resume_jiohome','standby_open_remote'}for value in effects))
                    # Opening the PUBLIC phone Remote can reveal a device
                    # picker. No TV key has been sent. Keep its ACK history,
                    # defer rather than selecting a different/unknown STB,
                    # and permit a NEW read after the owner reconnects it.
                    safe_idle=idle and not closing and(not changed or phone_only)
                    if safe_idle and previous is not None:
                        result=self.rows.replace_one({'_id':binding.device_id,'run_id':run_id},previous)
                        if result.acknowledged is not True or result.matched_count!=1:raise TvStandbyError()
                    else:save('stale'if safe_idle else'held')
                except Exception:pass
            raise
        finally:
            drained=False
            try:
                if owner is not None:
                    receipt=owner.close();drained=session.drained and owner.owns_drain(receipt)
                else:drained=session is None
            finally:
                if marker_saved and drained:
                    result=self.journal._leases.update_one({'_id':binding.device_id,'owner':config.worker_id,
                        'fencing_token':fence,'tv_native_drain_state':marker},{'$unset':{'tv_native_drain_state':''}})
                    if result.acknowledged is not True or result.matched_count!=1:worker._tv_native_undrained=session or self
                elif marker_saved:worker._tv_native_undrained=session or self
