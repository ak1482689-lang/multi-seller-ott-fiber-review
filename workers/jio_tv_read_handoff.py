"""One audited closed private-case exception for READ-ONLY qualification.

Not input, provider success, lease acquisition or a production-job exemption.
Trusted local composition supplies the separately audited owner handoff report;
neither a terminal job nor a matching name by itself creates this binding.
Every guard call rereads and hashes the exact closed case/history. An explicit
owner-approved UNKNOWN/no-replay disposition may retain the original bytes as
audited history; default bindings never accept that transition implicitly.
"""
from dataclasses import dataclass, field, fields
from datetime import datetime, timezone
import hashlib
import re

from bson import BSON
from workers.jio_tv_request_reference import TvOtpRequestRef


ACKED=("launch_myjio","open_number_editor","clear_mobile","enter_mobile","generate_otp",
    "open_otp_keypad","clear_otp","enter_otp")
_REQUEST=set(ACKED[:5])


def _name(value):
    return type(value)is str and 1<=len(value)<=160 and all(ord(c)>=32 for c in value)


def _utc(value):
    if not isinstance(value,datetime):raise ValueError('invalid_handoff_metadata')
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


def _canonical(value):
    if type(value)is dict:
        if any(type(key)is not str for key in value):raise ValueError('invalid_handoff_metadata')
        return {key:_canonical(value[key])for key in sorted(value)}
    if type(value)is list:return [_canonical(item)for item in value]
    return value


def metadata_digest(value):
    """Private bytes are never returned/logged; BSON preserves numeric types."""
    return hashlib.sha256(BSON.encode({'value':_canonical(value)})).hexdigest()


def _case(job):
    if (type(job)is not dict or not _name(job.get('_id'))or not _name(job.get('assigned_device_id'))
            or job.get('state')!='manual_review'or job.get('number_backend')!='tv'
            or job.get('private_functional_test')is not True or job.get('provider_result')!='unknown'
            or job.get('input_retry_authorized')is not False or job.get('private_number_verified')is not False
            or job.get('failure_code')!='private_owner_Aha_handoff_Submit_result_unknown_no_replay'
            or job.get('owner_handoff')!='Aha ready'or job.get('owner_handoff_basis')!=
                'owner_confirmed_Downloaded_Apps_Aha_only_not_provider_evidence'
            or not _name(job.get('recovery_receipt'))or not job['recovery_receipt'].endswith('.json')
            or any(c in job['recovery_receipt']for c in('/','\\',':'))
            or type(job.get('device_fencing_token'))is not int or job['device_fencing_token']<1
            or type(job.get('otp_generation'))is not int or job['otp_generation']<1
            or type(job.get('otp_expiry_requeues'))is not int or job['otp_expiry_requeues']!=0
            or job.get('cycle_number')is not None and(type(job['cycle_number'])is not int or job['cycle_number']<0)
            or not _name(job.get('tv_qualification_id'))
            or any(key.endswith('_ciphertext')or key in{'lease_owner','lease_until'}for key in job)
            or job.get('otp_idle_cleanup_pending')is True
            or any(job.get(key)is not None for key in('myjio_verified_at','tv_verified_intent_id',
                'tv_verified_recorded_at','tv_apps_checkpoint','tv_activation_step_at',
                'activation_delivery_done_at','same_mobile_reused_at'))):
        raise ValueError('invalid_closed_private_handoff')
    return _utc(job.get('closed_at'))


def _history(job,history):
    if type(history)is not list or len(history)!=9 or any(type(row)is not dict for row in history):
        raise ValueError('invalid_closed_private_handoff')
    actions={row.get('action'):row for row in history}
    if set(actions)!=set(ACKED)|{'submit_otp'}:raise ValueError('invalid_closed_private_handoff')
    owner=actions['submit_otp'].get('owner');closed=_case(job)
    if not _name(owner):raise ValueError('invalid_closed_private_handoff')
    for action,row in actions.items():
        if (type(row.get('_id'))is not str or re.fullmatch('[0-9a-f]{64}',row['_id'])is None
                or type(row.get('schema'))is not int or row['schema']!=1
                or type(row.get('scope_schema'))is not int or row['scope_schema']!=2
                or row.get('job_id')!=job['_id']or row.get('device_id')!=job['assigned_device_id']
                or row.get('owner')!=owner or row.get('qualification_id')!=job['tv_qualification_id']
                or type(row.get('fence'))is not int or row['fence']!=job['device_fencing_token']
                or 'cycle_number'not in row or type(row['cycle_number'])is not type(job.get('cycle_number'))
                or row['cycle_number']!=job.get('cycle_number')
                or type(row.get('otp_expiry_requeues'))is not int or row['otp_expiry_requeues']!=0
                or type(row.get('otp_generation'))is not int or row['otp_generation']!=
                    job['otp_generation']-(1 if action in _REQUEST else 0)
                or row.get('state')!=('intent'if action=='submit_otp'else'transport_acked')
                or _utc(row.get('reserved_at'))>closed):raise ValueError('invalid_closed_private_handoff')
        if action=='submit_otp':
            if any(key in row for key in('provider_outcome','provider_observed_at','provider_recorded_at',
                    'transport_acked_at','completion_receipt')):raise ValueError('invalid_closed_private_handoff')
            ref=TvOtpRequestRef.from_metadata(row.get('parent_request'))
            if(ref.action!='generate_otp'or ref.intent_id!=actions['generate_otp']['_id']
                    or ref.otp_generation!=job['otp_generation']-1 or ref.otp_expiry_requeues!=0):
                raise ValueError('invalid_closed_private_handoff')
        else:
            if not _utc(row['reserved_at'])<=_utc(row.get('transport_acked_at'))<=closed:
                raise ValueError('invalid_closed_private_handoff')
            if action!='generate_otp'and any(key in row for key in('provider_outcome','parent_request')):
                raise ValueError('invalid_closed_private_handoff')
    request=actions['generate_otp']
    observed,recorded=_utc(request.get('provider_observed_at')),_utc(request.get('provider_recorded_at'))
    # The historical private diagnostic used a schema1 numeric5 descriptor.
    # The LIVE parser deliberately refuses THAT legacy encoding (new explicit
    # functional5s uses schema2+mode). Preserve/check this closed metadata only;
    # NEVER reconstruct a live policy, provider authority or input grant here.
    limit=2
    if 'provider_freshness'in request:
        descriptor=request['provider_freshness']
        if(type(descriptor)is not dict or type(descriptor.get('schema'))is not int
                or type(descriptor.get('qualification_id'))is not str
                or descriptor['qualification_id']!=job['tv_qualification_id']
                or type(descriptor.get('seconds'))is not int
                or metadata_digest(job.get('tv_otp_request_freshness'))!=metadata_digest(descriptor)):
            raise ValueError('invalid_closed_private_handoff')
        # Closed-history encodings only. This never constructs a live policy,
        # extends an OTP deadline or lends old provider metadata to an input.
        legacy=(set(descriptor)=={'schema','qualification_id','seconds'}
            and descriptor['schema']==1 and descriptor['seconds']in{3,5})
        modern=(set(descriptor)=={'schema','qualification_id','seconds','mode'}
            and type(descriptor.get('mode'))is str and (
                descriptor['schema']==2 and descriptor['seconds'] in {5,20}
                    and descriptor['mode']==f"tv_functional_{descriptor['seconds']}s"
                or descriptor['schema']==3 and descriptor['seconds']==900 and descriptor['mode']=='tv_functional_task_window'))
        if not(legacy or modern):raise ValueError('invalid_closed_private_handoff')
        limit=descriptor['seconds']
    elif 'tv_otp_request_freshness'in job:raise ValueError('invalid_closed_private_handoff')
    if (request.get('provider_outcome')!='otp_sent'or 'parent_request'in request
            or not 0<=(recorded-observed).total_seconds()<=limit or recorded>closed
            or job.get('tv_otp_request_intent_id')!=request['_id']
            or job.get('tv_otp_request_qualification_id')!=job['tv_qualification_id']
            or _utc(job.get('tv_otp_requested_at'))!=observed
            or _utc(job.get('tv_otp_request_recorded_at'))!=recorded):
        raise ValueError('invalid_closed_private_handoff')
    return owner,actions['submit_otp']['_id']


@dataclass(frozen=True,repr=False)
class TvReadOnlyHandoff:
    case_id:str
    device_id:str
    old_owner:str
    old_fence:int
    closed_at:datetime
    recovery_receipt:str
    receipt_sha256:str
    case_sha256:str
    history_sha256:str
    pending_submit_id:str
    disposition:object=field(default=None,repr=False)

    def require_scope(self,device_id,owner,token):
        if self.disposition is not None:
            from workers.jio_tv_unknown_disposition import TvUnknownInputDisposition
            if type(self.disposition)is not TvUnknownInputDisposition:
                raise ValueError('invalid_closed_private_handoff')
            self.disposition.require_handoff(self)
        if (any(not _name(value)for value in(self.case_id,self.device_id,self.old_owner,self.recovery_receipt))
                or any(type(value)is not str or re.fullmatch('[0-9a-f]{64}',value)is None for value in(
                    self.receipt_sha256,self.case_sha256,self.history_sha256,self.pending_submit_id))
                or type(self.old_fence)is not int or self.old_fence<1
                or _utc(self.closed_at)!=self.closed_at
                or device_id!=self.device_id or type(token)is not int or token<=self.old_fence
                or not _name(owner)or owner==self.old_owner):
            raise ValueError('invalid_closed_private_handoff')

    def exclusion(self):
        return {'_id':self.pending_submit_id,'job_id':self.case_id,'device_id':self.device_id,
            'owner':self.old_owner,'fence':self.old_fence,'action':'submit_otp'}

    def validate_rows(self,cases,history,cleanup,*,now):
        if(type(cases)is not list or len(cases)!=1 or type(history)is not list
                or type(cleanup)is not list or cleanup):raise ValueError('invalid_closed_private_handoff')
        if self.disposition is not None:
            from workers.jio_tv_unknown_disposition import TvUnknownInputDisposition
            if type(self.disposition)is not TvUnknownInputDisposition:
                raise ValueError('invalid_closed_private_handoff')
            history=self.disposition.audit_original_history(self,history,now=now)
        job=cases[0];owner,pending=_history(job,history)
        if (job['_id']!=self.case_id or job['assigned_device_id']!=self.device_id
                or job['device_fencing_token']!=self.old_fence or owner!=self.old_owner
                or pending!=self.pending_submit_id or job['recovery_receipt']!=self.recovery_receipt
                or _case(job)!=self.closed_at or self.closed_at>_utc(now)
                or metadata_digest(job)!=self.case_sha256
                or metadata_digest(sorted(history,key=lambda row:row['_id']))!=self.history_sha256):
            raise ValueError('invalid_closed_private_handoff')

    def frozen_metadata(self):
        return tuple(getattr(self,item.name)for item in fields(self)if item.name!='disposition')+(None
            if self.disposition is None else self.disposition.frozen(),)


def bind_audited_handoff(*,job,history,cleanup,report):
    """Trusted local audit boundary, NOT buyer config or an automatic grant.

    Caller must load the exact privately retained original handoff report and
    separately qualify a NEW idle READ scope. No files, DB or input are touched.
    """
    try:
        if(type(report)is not dict or cleanup is not None
                or type(report.get('owner_answer'))is not str
                or report['owner_answer']not in{'Aha ready','Aha + Remote ready'}or report.get('provider_result')!='unknown'
                or type(report.get('state'))is not str or not report['state'].endswith('_CLOSED_SAME_NORMAL_WORKER_FRESH_READY')
                or report.get('resume_task')!='original_response_ACK'
                or any(report.get(key)is not True for key in('original_Submit_intent_untouched',
                    'private_case_closed_for_review','active_private_payload_purged','owned_resources_drained','own_fence_released'))
                or any(type(report.get(key))is not int or report[key]!=0 for key in(
                    'phone_TV_inputs','new_OTP_or_Submit_or_Resend','installed_source_or_settings_changes'))
                or report.get('restored')!={'fresh_ready':True,'same_original_task':True,'backend':'adb','last_error_code':None}
                or any(type(report['restored'].get(key))is not bool for key in('fresh_ready','same_original_task'))):
            raise ValueError
        owner,pending=_history(job,history)
        return TvReadOnlyHandoff(job['_id'],job['assigned_device_id'],owner,job['device_fencing_token'],
            _case(job),job['recovery_receipt'],metadata_digest(report),metadata_digest(job),
            metadata_digest(sorted(history,key=lambda row:row['_id'])),pending)
    except Exception:raise ValueError('invalid_closed_private_handoff')from None
