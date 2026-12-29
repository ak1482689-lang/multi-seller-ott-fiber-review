"""One fresh bounded read of the existing private-test reservation conditions.

No caching, new lease, input grant or cross-collection transaction is claimed.
The dispatcher still validates exact case/revision/reservation and both local
scope and completion-time lease expiry. Native input retains its independent
source, physical guard, journal and original scene freshness checks.
"""


def reservation_pipeline(*,device_id,owner,token,job_id,active_states,owner_source,private_continuation=None,native_details=False):
    if type(native_details)is not bool or native_details and private_continuation is None:raise ValueError
    def lookup(collection,query,alias,projection=None):
        return {'$lookup':{'from':collection,'pipeline':[
            {'$match':query},{'$limit':1},{'$project':projection or{'_id':1}}],'as':alias}}
    busy=[{'state':{'$in':list(active_states)}},{'otp_idle_cleanup_pending':True}]
    result=[
        {'$match':{'_id':device_id,'owner':owner,'fencing_token':token}},
        {'$limit':1},{'$project':{'_id':1,'owner':1,'fencing_token':1,'lease_until':1}},
        lookup('jio_automation_jobs',{'$or':busy+[
            {'state':'cancelled','otp_request_confirmed':True,'otp_idle_cleanup_pending':{'$exists':False}}]},'_active'),
        lookup('jio_owner_login',{'_id':'default','device_id':device_id,'source':owner_source},'_owners',
            {'_id':1,'source':1,'device_id':1,'state':1,'command_state':1,'reserves_device':1,'expires_at':1}),
        lookup('jio_tv_private_acceptance_jobs',{'_id':{'$ne':job_id},'$or':busy},'_other'),
        lookup('jio_tv_private_acceptance_intents',{'device_id':device_id,'state':'intent',
            'job_id':{'$ne':job_id}},'_intents'),
        lookup('jio_tv_private_acceptance_jobs',{'_id':job_id},'_current',
            {'_id':1,'tv_private_case_id':1,'assigned_device_id':1,'number_backend':1,'tv_qualification_id':1,
                'target_app':1,'clear_app_data':1,'open_app':1,'mobile_ciphertext':1,'tv_private_dispatch':1}),
    ]
    if native_details:
        result[2]['$project'].update(focus_drain_state=1,tv_native_drain_state=1)
    if private_continuation is not None:
        result[6]['$lookup']['pipeline'][0]['$match']['$nor']=[private_continuation.retired.exclusion()]
        result=private_continuation.extend_pipeline(result)
    return result
