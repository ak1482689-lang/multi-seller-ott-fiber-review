"""Fresh first-Generate verify snapshot; never cached/input/OTP authority.

Coalesce redundant job, device lease and ORIGINAL accepted Generate reads in
one bounded database call. Existing verify policy still validates every field
afterward; final dispatch keeps original picture freshness and one-use guards.
Resend lineage is deliberately not supported by this optional reader.
"""
from workers.jio_tv_input_journal import TvActionScope,TvInputJournal,TvJournalError,TvOtpRequestEvidence
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_receipt_freshness import receipt_policy,recording_limit,policy_matches,REQUEST_FRESHNESS


class TvVerifyGuardRead:
    def __init__(self,journal):
        if(not isinstance(journal,TvInputJournal)
                or journal._jobs.database!=journal._leases.database
                or journal._jobs.database!=journal._intents.database
                or not callable(getattr(journal._jobs,'aggregate',None))):
            raise TvJournalError('tv_input_scope_invalid')
        self._journal=journal
        self._frozen=(journal,journal._jobs,journal._leases,journal._intents,journal._clock)

    def _same(self):
        j=self._journal
        return all(a is b for a,b in zip((j,j._jobs,j._leases,j._intents,j._clock),self._frozen))

    def check_flow_guard(self,scope,guard,*,request_ref):
        """Keep one full fresh owning-flow check per entry callback, no cache."""
        from types import MethodType
        from workers.jio_tv_verify_flow import TvVerifyFlow
        if (type(guard)is not MethodType or type(guard.__self__)is not TvVerifyFlow
                or guard.__func__ is not TvVerifyFlow._owned):return False
        flow=guard.__self__;ports=flow._ports
        if (flow._journal is not self._journal or flow._scope is not scope
                or ports.owned_snapshot is not self or flow._request_ref!=request_ref):return False
        if not self._same():raise TvJournalError('tv_input_scope_lost')
        decision=guard()
        if (decision is not None and decision is not True or flow._ports is not ports
                or flow._scope is not scope or flow._journal is not self._journal
                or ports.owned_snapshot is not self or flow._request_ref!=request_ref or not self._same()):
            raise TvJournalError('tv_input_scope_lost')
        return True

    def read(self,scope,*,request_ref):
        try:
            j=self._journal
            if not self._same()or type(scope)is not TvActionScope or scope.phase!='verify':raise ValueError
            if type(request_ref)is not TvOtpRequestRef:raise ValueError
            ref=TvOtpRequestRef.from_metadata(request_ref.to_metadata());values=dict(scope._bindings)
            if(ref.action!='generate_otp'or ref.otp_expiry_requeues!=0 or values['otp_expiry_requeues']!=0
                    or values['otp_generation']!=ref.otp_generation+1):raise ValueError
            previous={**values,'state':'ready_request_otp','otp_generation':ref.otp_generation,
                'otp_expiry_requeues':ref.otp_expiry_requeues}
            previous.pop('otp_ciphertext',None);request=TvActionScope.from_job(previous)
            if j._action(request,ref.action)!=ref.intent_id:raise ValueError
            now=j._now()
            query={**values,'otp_expiry_requeues':{'$in':[None,0]},'otp_request_confirmed':True,
                'customer_cancelled_at':{'$exists':False},'customer_cancel_refund_pending':{'$ne':True},
                'lease_until':{'$type':'date','$gt':now}}
            rows=list(j._jobs.aggregate([
                {'$match':query},{'$limit':1},
                {'$lookup':{'from':j._leases.name,'pipeline':[
                    {'$match':{'_id':values['assigned_device_id'],'owner':values['lease_owner'],
                        'fencing_token':values['device_fencing_token'],'lease_until':{'$type':'date','$gt':now}}},
                    {'$limit':2}],'as':'_tv_verify_lease'}},
                {'$lookup':{'from':j._intents.name,'pipeline':[
                    {'$match':{'_id':ref.intent_id}},{'$limit':2}],'as':'_tv_verify_request'}},
            ],maxTimeMS=1000,batchSize=2))
            finished=j._now()
            if finished<now or len(rows)!=1 or type(rows[0])is not dict:raise ValueError
            current=dict(rows[0]);leases=current.pop('_tv_verify_lease',None);parents=current.pop('_tv_verify_request',None)
            if(any(type(v)is not list or len(v)!=1 or type(v[0])is not dict for v in(leases,parents))):raise ValueError
            lease,record=leases[0],parents[0]
            if(TvActionScope.from_job(current)!=scope or current.get('otp_request_confirmed')is not True
                    or 'customer_cancelled_at'in current or current.get('customer_cancel_refund_pending')is True
                    or type(lease.get('_id'))is not str or lease['_id']!=values['assigned_device_id']
                    or type(lease.get('owner'))is not str or lease['owner']!=values['lease_owner']
                    or type(lease.get('fencing_token'))is not int or lease['fencing_token']!=values['device_fencing_token']
                    or j._metadata_time(lease.get('lease_until'))<=finished
                    or j._metadata_time(current.get('lease_until'))<=finished):raise ValueError
            j._validate_intent_metadata(request,ref.action,record)
            qualification=values['tv_qualification_id']
            if(record.get('_id')!=ref.intent_id or record.get('state')!='transport_acked'
                    or record.get('provider_outcome')!='otp_sent'or 'parent_request'in record
                    or record.get('device_id')!=values['assigned_device_id']
                    or type(qualification)is not str or not 1<=len(qualification)<=160
                    or type(record.get('qualification_id'))is not str or record['qualification_id']!=qualification):raise ValueError
            observed=j._metadata_time(record.get('provider_observed_at'))
            recorded=j._metadata_time(record.get('provider_recorded_at'))
            policy=receipt_policy(record,qualification_id=qualification)
            limit=recording_limit(record,qualification_id=qualification)
            if not 0<=(recorded-observed).total_seconds()<=limit or recorded>finished or not self._same():raise ValueError
            if(current.get('tv_otp_request_intent_id')!=ref.intent_id
                    or current.get('tv_otp_request_qualification_id')!=qualification
                    or j._metadata_time(current.get('tv_otp_requested_at'))!=observed
                    or j._metadata_time(current.get('tv_otp_request_recorded_at'))!=recorded
                    or not policy_matches(current,policy,qualification_id=qualification,field=REQUEST_FRESHNESS)
                    or('tv_otp_request_ref'in current and TvOtpRequestRef.from_metadata(current['tv_otp_request_ref'])!=ref)):
                raise ValueError
            return current,lease,TvOtpRequestEvidence(ref.intent_id,observed,recorded,
                values['assigned_device_id'],qualification,policy)
        except TvJournalError:raise
        except Exception:raise TvJournalError('tv_input_scope_lost')from None
