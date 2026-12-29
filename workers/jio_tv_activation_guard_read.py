"""Fresh job/lease/history read for ONE input boundary; never cached authority.

The existing factual validators run unchanged over this bounded read-only view.
It does not renew a lease, alter a receipt/time, perform input or write data.
Mongo lookup is not claimed to be a transaction-wide snapshot.
"""
from copy import deepcopy
from bson import ObjectId
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_activation_binding import _same


class TvActivationGuardReadError(RuntimeError):
    def __init__(self):
        self.code='tv_activation_scope_lost';super().__init__(self.code)


def ensure_history_read_index(journal):
    """Explicit startup preparation, NOT part of a read/input callback."""
    if not isinstance(journal,TvInputJournal):raise TvActivationGuardReadError()
    journal._intents.create_index([('job_id',1),('cycle_number',1)],name='tv_history_job_cycle_v1')


class _Rows:
    def __init__(self,rows,job,cycle):
        if type(rows)is not list or len(rows)>128:raise TvActivationGuardReadError()
        seen=set()
        for row in rows:
            if(type(row)is not dict or type(row.get('_id'))not in(str,ObjectId)
                    or row['_id']in seen or not _same(row.get('job_id'),job)
                    or not _same(row.get('cycle_number'),cycle)):raise TvActivationGuardReadError()
            seen.add(row['_id'])
        self._rows=deepcopy(rows)

    def find(self,query):
        if(type(query)is not dict or not query or not set(query)<={'_id','job_id','cycle_number','action'}):
            raise TvActivationGuardReadError()
        def matches(row):
            for key,want in query.items():
                if type(want)is dict:
                    if(set(want)!={'$in'}or type(want['$in'])is not list or len(want['$in'])>32
                            or any(type(v)is not str for v in want['$in'])):raise TvActivationGuardReadError()
                    if not any(_same(row.get(key),v)for v in want['$in']):return False
                elif not _same(row.get(key),want):return False
            return True
        result=[row for row in self._rows if matches(row)]
        return deepcopy(result)

    def find_one(self,query):
        result=self.find(query)
        if len(result)>1:raise TvActivationGuardReadError()
        return deepcopy(result[0])if result else None


class _History(TvInputJournal):
    """No live collection or write method is used by factual history readers."""
    def __init__(self,source,rows,job,cycle):
        self._source=source;self._clock=source._clock;self._intents=_Rows(rows,job,cycle)


class TvActivationGuardRead:
    def __init__(self,journal):
        if(not isinstance(journal,TvInputJournal)
                or journal._jobs.database!=journal._leases.database
                or journal._intents.database!=journal._leases.database
                or not callable(getattr(journal._jobs,'aggregate',None))):raise TvActivationGuardReadError()
        self._journal=journal
        self._frozen=(journal,journal._jobs,journal._leases,journal._intents,journal._clock)

    def _same(self):
        j=self._journal
        return all(a is b for a,b in zip((j,j._jobs,j._leases,j._intents,j._clock),self._frozen))

    def read(self,scope,*,owners=None):
        try:
            j=self._journal
            if type(scope)is not TvActivationScope or not self._same():raise ValueError
            meta=scope._metadata;job=meta['_id'];cycle=meta.get('cycle_number');started=j._now()
            if owners is not None and owners.database!=j._jobs.database:raise ValueError
            pipeline=[
                {'$match':{'_id':job}},{'$limit':2},
                {'$lookup':{'from':j._leases.name,'pipeline':[
                    {'$match':{'_id':meta['assigned_device_id']}},{'$limit':2}],
                    'as':'_tv_activation_lease'}},
                {'$lookup':{'from':j._intents.name,'pipeline':[
                    {'$match':{'job_id':job,'cycle_number':cycle}},{'$limit':129}],
                    'as':'_tv_activation_history'}},
            ]
            if owners is not None:
                pipeline.insert(-1,{'$lookup':{'from':owners.name,'pipeline':[
                    {'$match':{'_id':'default'}},{'$limit':2}], 'as':'_tv_activation_recovery'}})
            rows=list(j._jobs.aggregate(pipeline,maxTimeMS=1000,batchSize=2))
            finished=j._now()
            if finished<started or len(rows)!=1 or type(rows[0])is not dict or not self._same():raise ValueError
            current=deepcopy(rows[0]);leases=current.pop('_tv_activation_lease',None)
            history=current.pop('_tv_activation_history',None)
            if(type(leases)is not list or len(leases)!=1 or type(leases[0])is not dict
                    or not _same(current.get('_id'),job)
                    or not _same(leases[0].get('_id'),meta['assigned_device_id'])):raise ValueError
            recovery=None
            if owners is not None:
                from workers.jio_tv_guard_read import selected_recovery
                if(not _same(leases[0].get('owner'),meta['lease_owner'])
                        or not _same(leases[0].get('fencing_token'),meta['device_fencing_token'])):raise ValueError
                recovery=selected_recovery(current.pop('_tv_activation_recovery',None),meta['assigned_device_id'])
            result=(current,leases[0],_History(j,history,job,cycle))
            return result+(recovery,)if owners is not None else result
        except TvActivationGuardReadError:raise
        except Exception:raise TvActivationGuardReadError()from None


class TvActivationNativeGuard:
    """Same native callback + ONE fresh physical/order read, never a cache.

    Only the native factory supplies this adapter. Its native callback still
    validates source hashes, original drain marker, recovery, live expiry and
    local identity AFTER the combined read. Default/custom guards stay separate.
    """
    def __init__(self,native,journal,job_id,*,private=None,local=None):
        if(not callable(native)or not isinstance(journal,TvInputJournal)or type(job_id)not in(str,ObjectId)
                or private is not None and not callable(private)or local is not None and not callable(local)):
            raise TvActivationGuardReadError()
        self._native,self._journal,self._job,self._private=native,journal,job_id,private
        self._local=local
        self._seal=(native,journal,job_id,journal._jobs,journal._leases,journal._intents,journal._clock,private,local)

    def _intact(self):
        j=self._journal
        if any(a is not b for a,b in zip((self._native,j,self._job,j._jobs,j._leases,j._intents,j._clock,self._private,self._local),self._seal)):
            raise TvActivationGuardReadError()

    def with_private(self,private):
        self._intact()
        if self._private is not None or private is self:raise TvActivationGuardReadError()
        return TvActivationNativeGuard(self._native,self._journal,self._job,private=private,local=self._local)

    def with_local(self,local):
        self._intact()
        if self._local is not None:raise TvActivationGuardReadError()
        return TvActivationNativeGuard(self._native,self._journal,self._job,private=self._private,local=local)

    def _require_local(self):
        if self._local is not None and self._local()is not True:raise TvActivationGuardReadError()

    def _require_private(self):
        if self._private is not None and self._private()is not True:raise TvActivationGuardReadError()

    def __call__(self):
        self._intact();self._require_local();value=self._native();self._require_private();self._require_local();self._intact()
        if value is not True:raise TvActivationGuardReadError()
        return True

    def read_owned(self,reader,scope):
        self._intact();self._require_local()
        if(type(reader)is not TvActivationGuardRead or reader._journal is not self._journal
                or type(scope)is not TvActivationScope or not _same(scope._metadata.get('_id'),self._job)):
            raise TvActivationGuardReadError()
        # The extra private reservation remains fresh BEFORE the combined
        # final native/order/history query, as in the separate-reader path.
        self._require_private();self._require_local();self._intact()
        value=self._native(_activation=(reader,scope));self._require_local();self._intact()
        if type(value)is not tuple or len(value)!=3:raise TvActivationGuardReadError()
        return value
