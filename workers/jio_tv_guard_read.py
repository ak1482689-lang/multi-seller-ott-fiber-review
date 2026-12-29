"""One bounded fresh read of physical lease + owner recovery, never input proof.

Same database only, no cache, writes, fallback or renewal. The factory still
checks TTL, drain markers, recovery state and local identity AFTER this I/O.
Aggregation is not claimed to be a cross-collection atomic transaction.
"""
from bson.int64 import Int64
from datetime import datetime,timezone

from utils.jio_owner_login import SOURCE


class TvGuardReadError(RuntimeError):
    def __init__(self):super().__init__('tv_native_guard_read_unavailable')


def _name(value):
    return type(value)is str and 1<=len(value)<=160 and all(ord(ch)>=32 for ch in value)


def selected_recovery(rows,device_id):
    """Validate the same exact default-owner lookup for either fresh reader."""
    if(type(rows)is not list or len(rows)>1 or any(type(row)is not dict for row in rows)):
        raise TvGuardReadError()
    candidate=rows[0]if rows else None
    if candidate is not None and candidate.get('_id')!='default':raise TvGuardReadError()
    if candidate is not None and any(candidate.get(key)is not None
            and type(candidate[key])is not str for key in('source','device_id')):
        raise TvGuardReadError()
    return(candidate if candidate is not None and candidate.get('source')==SOURCE
        and candidate.get('device_id')==device_id else None)


def guard_pipeline(*,device_id,owner,token,owner_collection):
    if (not all(_name(value)for value in(device_id,owner,owner_collection))
            or type(token)is not int or token<1):raise TvGuardReadError()
    return [
        {'$match':{'_id':device_id,'owner':owner,'fencing_token':token}},
        {'$limit':1},
        {'$addFields':{'_tv_guard_lookup_id':{'$literal':'default'}}},
        {'$lookup':{'from':owner_collection,'localField':'_tv_guard_lookup_id',
            'foreignField':'_id','as':'_tv_guard_recovery'}},
        {'$project':{'_tv_guard_lookup_id':0}},
    ]


def read_native_guard(leases,owners,*,device_id,owner,token,private_continuation=None,utc_clock=None):
    try:
        if leases.database!=owners.database:raise ValueError
        pipeline=guard_pipeline(device_id=device_id,owner=owner,token=token,owner_collection=owners.name)
        if private_continuation is not None:
            from workers.jio_tv_private_continuation import TvPrivateContinuation
            if type(private_continuation)is not TvPrivateContinuation:raise ValueError
            utc_clock=utc_clock or(lambda:datetime.now(timezone.utc))
            if not callable(utc_clock):raise ValueError
            started=utc_clock()
            private_continuation.authorize(device_id=device_id,owner=owner,token=token,
                now=started)
            pipeline=private_continuation.extend_pipeline(pipeline)
        rows=list(leases.aggregate(pipeline,maxTimeMS=1000,batchSize=2))
        if not rows:return None,None
        if len(rows)!=1 or type(rows[0])is not dict:raise ValueError
        lease=dict(rows[0]);recovery=lease.pop('_tv_guard_recovery',None)
        if private_continuation is not None:
            observed=utc_clock()
            if observed<started:raise ValueError
            lease=private_continuation.extract(lease,now=observed)
            finished=utc_clock()
            if finished<observed or not private_continuation.time_valid(finished):raise ValueError
        if (lease.get('_id')!=device_id or type(lease.get('_id'))is not str
                or lease.get('owner')!=owner or type(lease.get('owner'))is not str
                or type(lease.get('fencing_token'))not in (int,Int64) or lease['fencing_token']!=token
                ):
            raise ValueError
        # A default recovery row for another device/source was absent from
        # the previous find_one filter too; never treat it as this owner job.
        return lease,selected_recovery(recovery,device_id)
    except Exception:
        raise TvGuardReadError()from None
