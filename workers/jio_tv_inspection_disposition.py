"""Explicit closed private menu-inspection abandonment, NEVER ACK or replay.

Separate from schema2 Submit/schema4 activation. One exact majority CAS may
retire ONLY the audited schema5 launch stage after independent safe cleanup.
Original identity/history remains. No scheduler/native/production caller.
"""
from copy import deepcopy
from dataclasses import dataclass,fields
from datetime import datetime,timezone
import hashlib
import re

from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_inspection_journal import _FIELDS
from workers.jio_tv_read_handoff import metadata_digest
from workers.jio_tv_unknown_disposition import STATE,FIELD,_exact_record_query

_ERROR='tv_inspection_disposition_invalid'
_ROW=frozenset(('_id','schema','scope_schema','action','state','job_id','device_id','qualification_id',
    'owner','fencing_token','inspection_binding','reserved_at'))


def _utc(value):
    if type(value)is not datetime:raise ValueError(_ERROR)
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


def _name(value):return type(value)is str and 1<=len(value)<=160 and all(ord(c)>=32 for c in value)
def _hash(value):return type(value)is str and re.fullmatch('[a-f0-9]{64}',value)is not None


def _validate(original,job,history,start,cleanup,now,action='launch_myjio'):
    if (action not in('launch_myjio','inspect_profile')
            or type(original)is not dict or set(original)!=_FIELDS|{
            'private_menu_inspection','lease_until','created_at','historical_verified_case'}
            or original.get('private_menu_inspection')is not True
            or original.get('state')!='ready_inspect_profile'or original.get('number_backend')!='tv'
            or any(not _name(original.get(key))for key in _FIELDS-{'device_fencing_token'})
            or type(original.get('device_fencing_token'))is not int or original['device_fencing_token']<1
            or not _name(original.get('historical_verified_case'))
            or not _utc(original['created_at'])<_utc(original['lease_until'])
            or type(job)is not dict or type(history)is not list
            or len(history)!=(1 if action=='launch_myjio'else 2)
            or any(type(row)is not dict for row in history)or type(start)is not dict or type(cleanup)is not dict):
        raise ValueError(_ERROR)
    expected=deepcopy(original)
    expected.update(state='manual_review',closed_at=job.get('closed_at'),
        inspection_result=('incomplete_launch_unknown_no_replay'if action=='launch_myjio'
            else'incomplete_profile_unknown_no_replay'),input_retry_authorized=False,
        recovery_receipt=job.get('recovery_receipt'))
    for key in('lease_owner','lease_until'):expected.pop(key)
    receipt=job.get('recovery_receipt')
    if (metadata_digest(expected)!=metadata_digest(job)or not _name(receipt)
            or not receipt.endswith('.json')or any(c in receipt for c in'/\\:')
            or not _utc(original['created_at'])<=_utc(job.get('closed_at'))<=_utc(now)):
        raise ValueError(_ERROR)
    matches=[row for row in history if row.get('action')==action]
    if len(matches)!=1:raise ValueError(_ERROR)
    row=matches[0]
    identity=hashlib.sha256(('tv-menu-inspection-v1:'+original['_id']+':'+action).encode()).hexdigest()
    expected_row=dict(_id=identity,schema=1,scope_schema=5,action=action,state='intent',
        job_id=original['_id'],device_id=original['assigned_device_id'],qualification_id=original['tv_qualification_id'],
        owner=original['lease_owner'],fencing_token=original['device_fencing_token'],
        inspection_binding={key:original[key]for key in _FIELDS},reserved_at=row.get('reserved_at'))
    if (set(row)!=_ROW or metadata_digest(row)!=metadata_digest(expected_row)
            or not _utc(original['created_at'])<=_utc(row.get('reserved_at'))<=_utc(job['closed_at'])):
        raise ValueError(_ERROR)
    if action=='inspect_profile':
        _validate_profile_close(original,job,history,row,start,cleanup)
        return row
    if (start.get('state')not in('MENU_INSPECTION_NATIVE_OR_SCREEN_HOLD_NO_BLIND_RESUME',
                'NEW_BATCHED_MENU_INSPECTION_RESTORE_HELD_NO_BLIND_RESUME')
            or type(start.get('phone_TV_inputs'))is not int or start['phone_TV_inputs']!=1
            or start.get('flow_failure_stage')!='launch_myjio'
            or start.get('restore_held_reason')!='953_safe_current_Aha_Remote_unconfirmed_NO_resume'
            or metadata_digest(start.get('input_attempts'))!=metadata_digest([dict(kind='phone',
                action='qualified_phone_control',state='transport_acked',native_started=True)])
            or any(type(start.get(key))is not int or start[key]!=0 for key in(
                'number_editor_or_activation_actions','SMS_OTP_provider_actions','main_customer_order_writes',
                'installed_source_or_config_writes'))):
        raise ValueError(_ERROR)
    if (cleanup.get('state')!='SAME_NORMAL_TASK_RESUMED_AWAIT_NEW_READY'
            or any(cleanup.get(key)is not True for key in(
                'old_inspection_not_replayed','old_journal_rows_untouched','fresh_Aha_Remote_confirmed',
                'exact_own_marker_and_fence_released','same_original_task_resume_ACK'))
            or any(type(cleanup.get(key))is not int or cleanup[key]!=0 for key in(
                'TV_keys','number_or_OTP_or_activation'))):
        raise ValueError(_ERROR)
    if start['state']=='MENU_INSPECTION_NATIVE_OR_SCREEN_HOLD_NO_BLIND_RESUME':
        if (any(cleanup.get(key)is not True for key in('READ_ONLY_reconciliation',
                    'earlier_X_command_result_unknown_not_repeated'))
                or type(cleanup.get('phone_inputs'))is not int or cleanup['phone_inputs']!=0
                or 'phone_X_intent'in cleanup):
            raise ValueError(_ERROR)
    else:
        # A separate audited cleanup did ONE observed X, received its exact
        # transport ACK, then independently proved Remote + refreshed TV Aha.
        # Do not relabel this as READ-ONLY or adopt the older unknown X.
        if (start.get('ONE_FRESH_batch_per_native_guard')is not True
                or start.get('new_independent_menu_only_request')is not True
                or start.get('native_guard_failure')!=dict(stage='original_deadlines_after_reads',
                    kind='RuntimeError',reason='953_original_deadline_expired_NO_renewal')
                or any(key in cleanup for key in('READ_ONLY_reconciliation',
                    'earlier_X_command_result_unknown_not_repeated','held_type'))
                or cleanup.get('phone_X_intent')is not True
                or type(cleanup.get('phone_inputs'))is not int or cleanup['phone_inputs']!=1
                or type(cleanup.get('OBS_source_cycles'))is not int or cleanup['OBS_source_cycles']!=1):
            raise ValueError(_ERROR)
    return row


def _validate_profile_close(original,job,history,row,start,cleanup):
    """Only the demonstrated ACKed launch -> unknown Profile stage -> BACK cleanup.

    This does not retire a return/activation/OTP, manufacture a Profile read or
    authorize another stage. The prior launch's original exact ACK is retained.
    """
    previous=next(value for value in history if value is not row)
    expected=dict(_id=hashlib.sha256(('tv-menu-inspection-v1:'+original['_id']+':launch_myjio').encode()).hexdigest(),
        schema=1,scope_schema=5,action='launch_myjio',state='transport_acked',job_id=original['_id'],
        device_id=original['assigned_device_id'],qualification_id=original['tv_qualification_id'],
        owner=original['lease_owner'],fencing_token=original['device_fencing_token'],
        inspection_binding={key:original[key]for key in _FIELDS},reserved_at=previous.get('reserved_at'),
        transport_acked_at=previous.get('transport_acked_at'))
    phone=dict(kind='phone',action='qualified_phone_control',state='transport_acked',native_started=True)
    if (metadata_digest(previous)!=metadata_digest(expected)
            or not _utc(original['created_at'])<=_utc(previous['reserved_at'])
                <=_utc(previous['transport_acked_at'])<=_utc(row['reserved_at'])<=_utc(job['closed_at'])
            or start.get('state')!='FRESH_HOST_MENU_INSPECTION_RESTORE_HELD_NO_BLIND_RESUME'
            or start.get('flow_failure_stage')!='inspect_profile'
            or start.get('restore_held_reason')!='953_safe_current_Aha_Remote_unconfirmed_NO_resume'
            or start.get('ONE_FRESH_batch_per_native_guard')is not True
            or start.get('new_independent_menu_only_request')is not True
            or type(start.get('phone_TV_inputs'))is not int or start['phone_TV_inputs']!=3
            or metadata_digest(start.get('input_attempts'))!=metadata_digest([phone,phone,
                dict(kind='remote',action='RIGHT',state='transport_acked',native_started=True)])
            or any(type(start.get(key))is not int or start[key]!=0 for key in(
                'number_editor_or_activation_actions','SMS_OTP_provider_actions','main_customer_order_writes',
                'installed_source_or_config_writes'))):
        raise ValueError(_ERROR)
    if (cleanup.get('state')!='NEW_OWNED_DB_READ_CLOSED_SAME_NORMAL_WORKER_FRESH_READY'
            or any(cleanup.get(key)is not True for key in('only_BACK_allowed','old_stage_not_replayed',
                'old_journal_rows_untouched','fresh_Aha_Remote_confirmed','exact_own_native_marker_released',
                'own_new_fence_released','same_original_task_resume_ACK','only_owned_host_reader_drained'))
            or any(key in cleanup for key in('held_type','held_reason','host_reader_drain_unconfirmed',
                'read_resources_drain_unconfirmed'))
            or type(cleanup.get('phone_TV_inputs'))is not int or cleanup['phone_TV_inputs']!=1
            or type(cleanup.get('OBS_source_cycles'))is not int or cleanup['OBS_source_cycles']!=1
            or any(type(cleanup.get(key))is not int or cleanup[key]!=0 for key in(
                'number_or_OTP_or_activation','SMS_OTP_provider_actions','main_customer_order_writes',
                'installed_source_or_config_writes'))
            or metadata_digest(cleanup.get('cleanup_attempts'))!=metadata_digest([dict(key='BACK',state='transport_acked')])
            or metadata_digest(cleanup.get('scenes'))!=metadata_digest([dict(page='myjio_settings',focus='settings'),
                dict(page='applications_list',focus='aha')])
            or metadata_digest(cleanup.get('restored'))!=metadata_digest(dict(fresh_ready=True,same_original_task=True,
                backend='adb',last_error_code=None))):
        raise ValueError(_ERROR)


@dataclass(frozen=True,repr=False)
class TvInspectionDisposition:
    case_id:str
    device_id:str
    intent_id:str
    original_job_sha256:str
    closed_job_sha256:str
    original_row_sha256:str
    start_report_sha256:str
    cleanup_report_sha256:str
    authority_id:str
    authority_sha256:str
    decided_at:datetime
    action:str='launch_myjio'

    def metadata(self):
        if (type(self.action)is not str or self.action not in('launch_myjio','inspect_profile')
                or not all(_name(value)for value in(self.case_id,self.device_id,self.authority_id))
                or not all(_hash(value)for value in(self.intent_id,self.original_job_sha256,self.closed_job_sha256,
                    self.original_row_sha256,self.start_report_sha256,self.cleanup_report_sha256,self.authority_sha256))
                or self.decided_at!=_utc(self.decided_at)or self.decided_at.microsecond%1000):
            raise ValueError(_ERROR)
        return dict(schema=1,decision='owner_abandoned_unknown_inspection_no_replay',action=self.action,
            prior_state='intent',native_effect='unknown',input_retry_authorized=False,OTP_performed=False,
            authority_id=self.authority_id,authority_sha256=self.authority_sha256,
            original_job_sha256=self.original_job_sha256,closed_job_sha256=self.closed_job_sha256,
            original_row_sha256=self.original_row_sha256,start_report_sha256=self.start_report_sha256,
            cleanup_report_sha256=self.cleanup_report_sha256,decided_at=self.decided_at)

    def frozen(self):
        self.metadata();return tuple(getattr(self,key.name)for key in fields(self))

    def audit(self,*,original,job,history,start,cleanup,now,disposed=False):
        self.metadata();rows=deepcopy(history)
        if disposed:
            candidates=[row for row in rows if type(row)is dict and row.get('_id')==self.intent_id]if type(rows)is list else[]
            if (len(candidates)!=1 or candidates[0].get('state')!=STATE
                    or metadata_digest(candidates[0].pop(FIELD,None))!=metadata_digest(self.metadata())):
                raise ValueError(_ERROR)
            candidates[0]['state']='intent'
        row=_validate(original,job,rows,start,cleanup,now,self.action)
        if (self.case_id!=original['_id']or self.device_id!=original['assigned_device_id']or self.intent_id!=row['_id']
                or not _utc(job['closed_at'])<=self.decided_at<=_utc(now)
                or tuple(metadata_digest(value)for value in(original,job,row,start,cleanup))!=(
                    self.original_job_sha256,self.closed_job_sha256,self.original_row_sha256,
                    self.start_report_sha256,self.cleanup_report_sha256)):
            raise ValueError(_ERROR)
        return row


def plan_inspection_disposition(*,original,job,history,start,cleanup,authority_id,authority_sha256,now,action='launch_myjio'):
    try:
        row=_validate(original,job,history,start,cleanup,now,action)
        value=TvInspectionDisposition(original['_id'],original['assigned_device_id'],row['_id'],
            *(metadata_digest(value)for value in(original,job,row,start,cleanup)),authority_id,authority_sha256,
            _utc(now).replace(microsecond=now.microsecond//1000*1000),action)
        value.audit(original=original,job=job,history=history,start=start,cleanup=cleanup,now=now)
        return value
    except Exception:raise ValueError(_ERROR)from None


def dispose_inspection_stage(journal,decision,*,original,start,cleanup,authorize,guard,
                             clock=lambda:datetime.now(timezone.utc)):
    if (type(journal)is not TvInputJournal or type(decision)is not TvInspectionDisposition
            or journal._jobs.name!='jio_tv_private_acceptance_jobs'
            or journal._intents.name!='jio_tv_private_acceptance_intents'
            or journal._jobs.database!=journal._leases.database or journal._intents.database!=journal._leases.database
            or not all(callable(value)for value in(authorize,guard,clock))):
        raise ValueError(_ERROR)
    sealed=(decision.frozen(),*(metadata_digest(value)for value in(original,start,cleanup)))
    indexes=journal._intents.index_information();lane=indexes.get('tv_one_uncertain_input_per_device',{})
    concern=journal._intents.write_concern.document
    if (concern.get('w')!='majority'or concern.get('j')is not True
            or lane.get('key')!=[('device_id',1)]or lane.get('unique')is not True
            or lane.get('partialFilterExpression')!={'state':'intent'}
            or any(key in lane for key in('collation','sparse'))or any('expireAfterSeconds'in value for value in indexes.values())):
        raise ValueError(_ERROR)
    index_sha=metadata_digest(indexes)
    def require():
        if (authorize(decision)is not True or guard()is not True
                or sealed!=(decision.frozen(),*(metadata_digest(value)for value in(original,start,cleanup)))
                or metadata_digest(journal._intents.index_information())!=index_sha):
            raise ValueError('tv_inspection_disposition_revoked')
    def audit(disposed=False):
        return decision.audit(original=original,job=journal._jobs.find_one({'_id':decision.case_id}),
            history=list(journal._intents.find({'job_id':decision.case_id})),start=start,cleanup=cleanup,
            now=clock(),disposed=disposed)
    require();row=audit();expected={**deepcopy(row),'state':STATE,FIELD:decision.metadata()}
    require();uncertain=False
    try:
        response=journal._intents.update_one(_exact_record_query(row),{'$set':{'state':STATE,FIELD:decision.metadata()}})
        uncertain=response.acknowledged is not True or response.matched_count!=1
    except Exception:uncertain=True
    try:
        if metadata_digest(journal._intents.find_one({'_id':decision.intent_id}))!=metadata_digest(expected):raise ValueError
        require();audit(disposed=True)
    except Exception:raise ValueError('tv_inspection_disposition_readback_unconfirmed')from None
    return dict(state=STATE,native_effect='unknown',replay_authorized=False,OTP_performed=False,
        write_readback_confirmed=True,ack_was_uncertain=uncertain)
