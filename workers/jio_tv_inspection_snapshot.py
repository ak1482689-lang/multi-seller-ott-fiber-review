"""ONE fresh bounded private-inspection read, never input/recovery authority.

No cache, writes, retries or lease/expiry renewal. Trusted composition STILL
validates current marker/deadlines, exact request, audited historical hashes,
physical source and paused native resources after this read. Lookups are NOT
claimed to be a cross-collection atomic snapshot or proof of native drain.
"""
from datetime import datetime, timezone
from copy import deepcopy
import re

from bson.int64 import Int64

from utils.jio_number_mode import in_flight_number_filter
from utils.jio_owner_login import SOURCE


class TvInspectionSnapshotError(RuntimeError):
    def __init__(self):
        self.code='tv_inspection_snapshot_unavailable'
        super().__init__(self.code)


def _name(value):
    return type(value)is str and 1<=len(value)<=160 and all(ord(c)>=32 for c in value)


def _collection(value):
    return _name(value)and re.fullmatch('[A-Za-z_][A-Za-z0-9_]*',value)is not None


def _utc(value):
    if type(value)is not datetime:raise TvInspectionSnapshotError()
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


_ARR=('owners','customer_busy','private_busy','uncertain_foreign','request','retired_jobs','retired_history')
_PREFIX='_tv_inspect_'


def inspection_snapshot_pipeline(*,device_id,owner,token,request_id,reviewed_case_ids,now,
                                 owner_collection,job_collection,private_collection,intent_collection):
    if (not all(_name(value)for value in(device_id,owner,request_id))
            or type(token)is not int or token<1 or type(reviewed_case_ids)is not tuple
            or not 1<=len(reviewed_case_ids)<=4 or len(set(reviewed_case_ids))!=len(reviewed_case_ids)
            or any(not _name(value)or value==request_id for value in reviewed_case_ids)
            or not all(_collection(value)for value in(owner_collection,job_collection,private_collection,intent_collection))):
        raise TvInspectionSnapshotError()
    now=_utc(now)
    pipeline=[{'$match':{'_id':device_id,'owner':owner,'fencing_token':token}},{'$limit':1},
        {'$addFields':{_PREFIX+'owner_id':{'$literal':'default'},_PREFIX+'request_id':{'$literal':request_id},
            _PREFIX+'retired_ids':{'$literal':list(reviewed_case_ids)}}}]
    def lookup(collection,name,query,limit,projection=None):
        steps=[{'$match':query},{'$limit':limit}]
        if projection is not None:steps.append({'$project':projection})
        pipeline.append({'$lookup':{'from':collection,'pipeline':steps,'as':_PREFIX+name}})
    pipeline.append({'$lookup':{'from':owner_collection,'localField':_PREFIX+'owner_id',
        'foreignField':'_id','as':_PREFIX+'owners'}})
    # Preserve both original global Main exclusions, not merely this device.
    lookup(job_collection,'customer_busy',{'$or':[in_flight_number_filter(),{'lease_until':{'$gt':now}}]},1,{'_id':1})
    lookup(private_collection,'private_busy',{'assigned_device_id':device_id,'_id':{'$ne':request_id},'$or':[
        {'state':{'$nin':['completed','delivered','cancelled','manual_review','failed']}},
        {'lease_until':{'$gt':now}},{'otp_idle_cleanup_pending':True},
        {'state':'cancelled','otp_request_confirmed':True,'otp_idle_cleanup_pending':{'$exists':False}}]},1,{'_id':1})
    lookup(intent_collection,'uncertain_foreign',{'device_id':device_id,'state':'intent','job_id':{'$ne':request_id}},1,{'_id':1})
    pipeline.append({'$lookup':{'from':private_collection,'localField':_PREFIX+'request_id','foreignField':'_id',
        'as':_PREFIX+'request'}})
    pipeline.append({'$lookup':{'from':private_collection,'localField':_PREFIX+'retired_ids','foreignField':'_id',
        'as':_PREFIX+'retired_jobs'}})
    lookup(intent_collection,'retired_history',{'job_id':{'$in':list(reviewed_case_ids)}},41)
    pipeline.append({'$project':{_PREFIX+'owner_id':0,_PREFIX+'request_id':0,_PREFIX+'retired_ids':0}})
    return pipeline


def read_inspection_snapshot(leases,owners,jobs,private_jobs,intents,*,device_id,owner,token,request_id,
                             reviewed_case_ids,utc_clock=lambda:datetime.now(timezone.utc)):
    """Read facts only; no method on the returned dictionary grants an input."""
    try:
        if (any(value.database!=leases.database for value in(owners,jobs,private_jobs,intents))
                or private_jobs.name!='jio_tv_private_acceptance_jobs'
                or intents.name!='jio_tv_private_acceptance_intents' or not callable(utc_clock)):
            raise ValueError
        started=_utc(utc_clock())
        pipeline=inspection_snapshot_pipeline(device_id=device_id,owner=owner,token=token,request_id=request_id,
            reviewed_case_ids=reviewed_case_ids,now=started,owner_collection=owners.name,job_collection=jobs.name,
            private_collection=private_jobs.name,intent_collection=intents.name)
        rows=list(leases.aggregate(pipeline,maxTimeMS=1000,batchSize=2))
        finished=_utc(utc_clock())
        if finished<started or len(rows)!=1 or type(rows[0])is not dict:raise ValueError
        lease=deepcopy(rows[0]);parts={key:lease.pop(_PREFIX+key,None)for key in _ARR}
        if (lease.get('_id')!=device_id or type(lease.get('_id'))is not str
                or lease.get('owner')!=owner or type(lease.get('owner'))is not str
                or type(lease.get('fencing_token'))not in(int,Int64)or lease['fencing_token']!=token
                or _utc(lease.get('lease_until'))<=finished
                or any(type(value)is not list or any(type(row)is not dict for row in value)for value in parts.values())
                or len(parts['owners'])>1 or len(parts['request'])>1
                or parts['request']and(type(parts['request'][0].get('_id'))is not str
                    or parts['request'][0]['_id']!=request_id)
                or any(len(parts[key])>1 for key in('customer_busy','private_busy','uncertain_foreign'))
                or len(parts['retired_jobs'])!=len(reviewed_case_ids)or len(parts['retired_history'])>40
                or {row.get('_id')for row in parts['retired_jobs']}!=set(reviewed_case_ids)
                or any(type(row.get('_id'))is not str or row.get('job_id')not in reviewed_case_ids
                    for row in parts['retired_history'])):
            raise ValueError
        recovery=parts['owners'][0]if parts['owners']else None
        if recovery is not None and (recovery.get('_id')!='default' or any(
                recovery.get(key)is not None and type(recovery[key])is not str for key in('source','device_id'))):
            raise ValueError
        selected=(recovery if recovery is not None and recovery.get('source')==SOURCE
            and recovery.get('device_id')==device_id else None)
        # No favorable empty-busy or historical validation is inferred here.
        # The trusted current guard must check EVERY field after this return.
        return {'lease':lease,'owner_recovery':selected,'customer_busy':parts['customer_busy'],
            'private_busy':parts['private_busy'],'uncertain_foreign':parts['uncertain_foreign'],
            'request':parts['request'][0]if parts['request']else None,'retired_jobs':parts['retired_jobs'],
            'retired_history':parts['retired_history'],'started_at':started,'finished_at':finished}
    except Exception:
        raise TvInspectionSnapshotError()from None
