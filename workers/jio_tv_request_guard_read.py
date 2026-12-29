"""Explicit request-only fresh job/lease read, not cached input authority.

It replaces redundant job/device lookups inside ONE request callback only.
The caller still runs its native/private guard before this read, validates
request state/deadline/payload afterward and checks the original scene at the
physical dispatch boundary. No transaction-wide atomicity is claimed.
"""
from datetime import datetime,timezone

from workers.jio_tv_input_journal import TvActionScope,TvInputJournal,TvJournalError


def _utc(value):
    if not isinstance(value,datetime):raise TvJournalError('tv_input_scope_lost')
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


class TvRequestGuardRead:
    def __init__(self,journal):
        if(not isinstance(journal,TvInputJournal)
                or journal._jobs.database!=journal._leases.database
                or not callable(getattr(journal._jobs,'aggregate',None))):
            raise TvJournalError('tv_input_scope_invalid')
        self._journal=journal
        self._frozen=(journal,journal._jobs,journal._leases,journal._clock)

    def _same(self):
        journal=self._journal
        return all(actual is expected for actual,expected in zip(
            (journal,journal._jobs,journal._leases,journal._clock),self._frozen))

    def check_flow_guard(self,scope,guard):
        """Run the exact owning flow's complete fresh check once, no cache."""
        from types import MethodType
        from workers.jio_tv_request_flow import TvRequestFlow
        if (type(guard)is not MethodType or type(guard.__self__)is not TvRequestFlow
                or guard.__func__ is not TvRequestFlow._owned):return False
        flow=guard.__self__;ports=flow._ports
        if (flow._journal is not self._journal or flow._scope is not scope
                or ports.owned_snapshot is not self):return False
        if not self._same():raise TvJournalError('tv_input_scope_lost')
        decision=guard()
        if (decision is not None and decision is not True or flow._ports is not ports
                or flow._scope is not scope or flow._journal is not self._journal
                or ports.owned_snapshot is not self or not self._same()):
            raise TvJournalError('tv_input_scope_lost')
        return True

    def read(self,scope):
        try:
            journal=self._journal
            if(not self._same()
                    or type(scope)is not TvActionScope or scope.phase!='request'):raise ValueError
            values=dict(scope._bindings);now=journal._now()
            query={**values,'customer_cancelled_at':{'$exists':False},
                'customer_cancel_refund_pending':{'$ne':True},'lease_until':{'$type':'date','$gt':now}}
            if values['otp_expiry_requeues']==0:query['otp_expiry_requeues']={'$in':[None,0]}
            row=list(journal._jobs.aggregate([
                {'$match':query},{'$limit':1},
                {'$lookup':{'from':journal._leases.name,'pipeline':[
                    {'$match':{'_id':values['assigned_device_id'],'owner':values['lease_owner'],
                        'fencing_token':values['device_fencing_token'],'lease_until':{'$type':'date','$gt':now}}},
                    {'$limit':1},{'$project':{'_id':1,'owner':1,'fencing_token':1,'lease_until':1}}],
                    'as':'_tv_request_lease'}},
            ],maxTimeMS=1000,batchSize=2))
            finished=journal._now()
            if finished<now or len(row)!=1 or type(row[0])is not dict:raise ValueError
            current=dict(row[0]);leases=current.pop('_tv_request_lease',None)
            if type(leases)is not list or len(leases)!=1 or type(leases[0])is not dict:raise ValueError
            lease=leases[0]
            if(TvActionScope.from_job(current)!=scope or 'customer_cancelled_at'in current
                    or current.get('customer_cancel_refund_pending')is True
                    or type(lease.get('_id'))is not str or lease['_id']!=values['assigned_device_id']
                    or type(lease.get('owner'))is not str or lease['owner']!=values['lease_owner']
                    or type(lease.get('fencing_token'))is not int or lease['fencing_token']!=values['device_fencing_token']
                    or _utc(lease.get('lease_until'))<=finished or _utc(current.get('lease_until'))<=finished
                    or not self._same()):raise ValueError
            return current,lease
        except TvJournalError:raise
        except Exception:raise TvJournalError('tv_input_scope_lost')from None
