"""Independently authorized NEW private case after an audited manual handoff.

Not a production exception or authority derived from READ permission. The new
owner request, exact new case/mobile/source/fence and old unchanged history are
all mandatory. Old Submit remains UNKNOWN/INTENT and can NEVER be replayed.
"""
from dataclasses import dataclass,field,fields
from datetime import datetime,timezone
import hashlib
import re

from workers.jio_tv_read_handoff import TvReadOnlyHandoff


def _name(value):return type(value)is str and 1<=len(value)<=160 and all(ord(c)>=32 for c in value)


def _utc(value):
    if type(value)is not datetime:raise ValueError('private_continuation_invalid')
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


@dataclass(frozen=True,repr=False)
class TvPrivateContinuation:
    retired:TvReadOnlyHandoff=field(repr=False)
    case_id:str=field(repr=False)
    qualification_id:str=field(repr=False)
    device_id:str=field(repr=False)
    owner:str=field(repr=False)
    token:int=field(repr=False)
    source_uuid:str=field(repr=False)
    mobile_revision:str=field(repr=False)
    target_app:str=field(repr=False)
    clear_app_data:bool=field(repr=False)
    open_app:bool=field(repr=False)
    issued_at:datetime=field(repr=False)
    expires_at:datetime=field(repr=False)
    audit_authority:object=field(repr=False)
    new_request_authority:object=field(repr=False)

    def __post_init__(self):
        if(type(self.retired)is not TvReadOnlyHandoff
                or not all(_name(x)for x in(self.case_id,self.qualification_id,self.device_id,self.owner,self.source_uuid))
                or self.case_id==self.retired.case_id or self.qualification_id==self.retired.case_id
                or type(self.token)is not int or type(self.mobile_revision)is not str
                or not re.fullmatch('[a-f0-9]{64}',self.mobile_revision)
                or self.target_app not in {'sonyliv','hoichoi','jiohotstar','zee5'}
                or type(self.clear_app_data)is not bool or type(self.open_app)is not bool
                or not all(callable(x)for x in(self.audit_authority,self.new_request_authority))
                or not 0<(_utc(self.expires_at)-_utc(self.issued_at)).total_seconds()<=900):
            raise ValueError('private_continuation_invalid')
        self.retired.require_scope(self.device_id,self.owner,self.token)

    def frozen(self):return tuple(getattr(self,x.name)for x in fields(self))

    def time_valid(self,now):return _utc(self.issued_at)<=_utc(now)<_utc(self.expires_at)

    def authorize(self,*,device_id,owner,token,now):
        before=self.frozen();old=self.retired.frozen_metadata()
        self.__post_init__()
        if ((device_id,owner,token)!=(self.device_id,self.owner,self.token)
                or type(token)is not int or not self.time_valid(now)
                or self.audit_authority(self.retired)is not True
                or self.new_request_authority(self)is not True
                or self.frozen()!=before or self.retired.frozen_metadata()!=old):
            raise ValueError('private_continuation_revoked')
        return True

    def require_new_job(self,job,binding,*,private_guard,journal,now):
        if (not callable(private_guard)
                or journal._jobs.name!='jio_tv_private_acceptance_jobs'
                or journal._intents.name!='jio_tv_private_acceptance_intents'
                or journal._jobs.database!=journal._leases.database
                or journal._intents.database!=journal._leases.database
                or (binding.qualification_id,binding.device_id,binding.source_uuid)!=
                    (self.qualification_id,self.device_id,self.source_uuid)):
            raise ValueError('private_continuation_requires_independent_new_private_scope')
        self.validate_job(job)
        return self.authorize(device_id=self.device_id,owner=self.owner,token=self.token,now=now)

    def validate_job(self,job):
        lease_owned=(type(job)is dict and job.get('lease_owner')==self.owner)
        empty_handoff=(type(job)is dict and 'lease_owner'not in job and job.get('lease_until')is None
            and job.get('state')in{'ready_request_otp','awaiting_customer_otp','ready_verify_otp'})
        if (type(job)is not dict or job.get('_id')!=self.case_id
                or job.get('tv_private_case_id')!=self.case_id or job.get('private_functional_test')is not True
                or job.get('tv_qualification_id')!=self.qualification_id or job.get('number_backend')!='tv'
                or job.get('assigned_device_id')!=self.device_id or not(lease_owned or empty_handoff)
                or type(job.get('device_fencing_token'))is not int or job['device_fencing_token']!=self.token
                or type(job.get('mobile_ciphertext'))is not str
                or job.get('target_app')!=self.target_app
                or job.get('clear_app_data')is not self.clear_app_data or job.get('open_app')is not self.open_app
                or hashlib.sha256(('tv-mobile-v1:'+job['mobile_ciphertext']).encode()).hexdigest()!=self.mobile_revision):
            raise ValueError('private_continuation_new_case_changed')

    def pending_query(self,*,include_current=True):
        result={'device_id':self.device_id,'state':'intent','$nor':[self.retired.exclusion()]}
        if not include_current:result['job_id']={'$ne':self.case_id}
        return result

    def extend_pipeline(self,pipeline):
        def whole(collection,query,name,limit):
            return {'$lookup':{'from':collection,'pipeline':[{'$match':query},{'$limit':limit}],'as':name}}
        return list(pipeline)+[
            whole('jio_tv_private_acceptance_jobs',{'_id':self.retired.case_id},'_continuation_old',2),
            whole('jio_tv_private_acceptance_intents',{'job_id':self.retired.case_id},'_continuation_history',10),
            whole('jio_tv_private_functional_cleanup',{'_id':self.retired.case_id+':abandon'},'_continuation_cleanup',1),
            whole('jio_tv_private_acceptance_intents',self.pending_query(include_current=False),'_continuation_foreign',1),
            whole('jio_tv_private_acceptance_jobs',{'_id':self.case_id},'_continuation_current',2),
        ]

    def extract(self,row,*,now):
        value=dict(row)
        self.retired.validate_rows(value.pop('_continuation_old',None),
            value.pop('_continuation_history',None),value.pop('_continuation_cleanup',None),now=now)
        if value.pop('_continuation_foreign',None)!=[]:raise ValueError('private_continuation_foreign_input')
        current=value.pop('_continuation_current',None)
        if type(current)is not list or len(current)!=1:raise ValueError('private_continuation_new_case_missing')
        self.validate_job(current[0])
        self.authorize(device_id=self.device_id,owner=self.owner,token=self.token,now=now)
        return value
