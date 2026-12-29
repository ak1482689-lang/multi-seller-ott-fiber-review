"""Causal exact same-number rejection, never generic error/OTP success."""
from dataclasses import dataclass
from datetime import timezone
from workers.jio_tv_input_journal import TvActionScope
from workers.jio_tv_activation_binding import _id, _same
from workers.jio_tv_request_handoff import _utc
from workers.jio_tv_receipt_freshness import policy_fields, recording_limit
from workers.jio_tv_freshness import qualified_freshness, freshness_limit
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator


@dataclass(frozen=True)
class TvSameNumberReceipt:
    state:str='same_number'


def record_rejection(journal,scope,*,observed_at,before_confirm,policy):
    """Trusted requester's just-observed Generate rejection; no job mutation."""
    journal.require_owned(scope)
    row=journal._intents.find_one({'_id':_id(scope._revision,'generate_otp')})
    journal._validate_intent_metadata(scope,'generate_otp',row)
    values=dict(scope._bindings)
    assert row['state']=='transport_acked' and 'provider_outcome'not in row
    assert all(_same(row.get(k),v)for k,v in {'owner':values['lease_owner'],
        'fence':values['device_fencing_token'],'device_id':values['assigned_device_id'],
        'qualification_id':values['tv_qualification_id']}.items())
    assert before_confirm()is True
    recorded=journal._now()
    seal=qualified_freshness(policy,values['tv_qualification_id'])
    assert 0<=(recorded-observed_at).total_seconds()<=freshness_limit(policy,seal)
    assert _utc(row['reserved_at'],bson=True)<=_utc(observed_at)<=recorded
    ack=journal._intents.update_one({**row,'provider_outcome':{'$exists':False}},
        {'$set':dict(provider_outcome='same_number',provider_observed_at=observed_at,
            provider_recorded_at=recorded,**policy_fields(policy,qualification_id=values['tv_qualification_id']))})
    assert ack.acknowledged is True and ack.matched_count==1
    journal.require_owned(scope)
    return TvSameNumberReceipt()


def same_number_history(journal,job):
    """Read exact original request facts. Never sends/replays or renews them."""
    scope=TvActionScope.from_job({**job,'state':'ready_request_otp'})
    generated=journal._intents.find_one({'_id':_id(scope._revision,'generate_otp')})
    if generated is None:return False
    values=dict(scope._bindings)
    now=journal._now()
    actions={'clear_mobile','enter_mobile','generate_otp'}
    history={}
    for action in actions:
        row=journal._intents.find_one({'_id':_id(scope._revision,action)})
        journal._validate_intent_metadata(scope,action,row)
        assert row['state']=='transport_acked' and all(_same(row.get(k),v)for k,v in {
            'owner':values['lease_owner'],'fence':values['device_fencing_token'],
            'device_id':values['assigned_device_id'],'qualification_id':values['tv_qualification_id']}.items())
        assert _utc(row['reserved_at'],bson=True)<=_utc(row['transport_acked_at'],bson=True)<=now
        history[action]=row
    assert generated['provider_outcome']=='same_number'
    observed=_utc(generated['provider_observed_at'],bson=True)
    recorded=_utc(generated['provider_recorded_at'],bson=True)
    assert _utc(generated['reserved_at'],bson=True)<=observed<=recorded<=now
    assert observed<=_utc(generated['transport_acked_at'],bson=True)<=recorded
    assert (_utc(history['clear_mobile']['transport_acked_at'],bson=True)
        <=_utc(history['enter_mobile']['reserved_at'],bson=True)
        <=_utc(history['enter_mobile']['transport_acked_at'],bson=True)
        <=_utc(generated['reserved_at'],bson=True))
    assert (recorded-observed).total_seconds()<=recording_limit(generated,qualification_id=values['tv_qualification_id'])
    return True


def return_same_number_profile(journal,scope,*,ports,observe,guard):
    """ONE Back only after causal rejection + exact full-number readback."""
    current=journal._jobs.find_one({'_id':dict(scope._bindings)['_id']})
    assert same_number_history(journal,current)is True
    cursor=TvNumberNavigator(remote=ports.remote,observe=observe,guard=guard,
        source_session=ports.source_session,source_uuid=ports.source_uuid,
        phone_session=ports.phone_session,context=ports.context,clock=ports.clock,
        freshness_policy=ports.freshness_policy,refresh_dispatch=ports.prepare_scene_observation is not None,
        wait_for_transition=ports.wait_for_navigation_transition)
    target=scope.read_mobile(ports.decrypt_mobile)
    def leave():
        value=cursor._read(ports.clock())
        assert value.native==TvLocation()
        assert (value.editor.page,value.editor.focus,value.editor.entry_digits,
                value.editor.tv_keyboard)==('number','generate',target,False)
        assert value.editor.outcome in {'same_number','unknown'}
        profile=cursor._step(value,'BACK')
        assert profile.native==TvLocation('myjio_profile','registered_mobile',registered_mobile=target)
        return True
    journal.perform(scope,'return_same_number_profile',leave)
