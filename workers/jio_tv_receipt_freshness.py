"""Original confirmation policy metadata, never fresh-scene/input authority.

An absent field retains the historical 2s recording gap. Only an explicitly
qualified policy can create the optional descriptor; null, arbitrary numeric
limits and mismatched qualifications fail closed. Reads never refresh times.
"""
from workers.jio_tv_freshness import (
    TvFreshnessError, TvFreshnessPolicy, TvFunctionalFreshnessPolicy, TvFunctionalTaskWindowPolicy,
    freshness_limit, qualified_freshness,
)


PROVIDER_FRESHNESS = "provider_freshness"
REQUEST_FRESHNESS = "tv_otp_request_freshness"
_KEYS = frozenset(("schema", "qualification_id", "seconds"))
_FUNCTIONAL_KEYS=_KEYS|{'mode'}


def policy_fields(policy, *, qualification_id, field=PROVIDER_FRESHNESS):
    seal = qualified_freshness(policy, qualification_id)
    limit = freshness_limit(policy, seal, qualification_id=qualification_id)
    if policy is None:return {}
    metadata={"schema":1,"qualification_id":policy.qualification_id,"seconds":limit}
    if type(policy)is TvFunctionalFreshnessPolicy:
        metadata.update(schema=2,mode=f'tv_functional_{limit}s')
    elif type(policy)is TvFunctionalTaskWindowPolicy:
        metadata.update(schema=3,mode='tv_functional_task_window')
    return {field:metadata}


def receipt_policy(record, *, qualification_id, field=PROVIDER_FRESHNESS):
    if field not in record:
        return None
    value = record[field]
    if type(value)is not dict or type(value.get('schema'))is not int:
        raise TvFreshnessError()
    if set(value)==_KEYS and value['schema']==1:
        policy=TvFreshnessPolicy(value['qualification_id'],value['seconds'])
    elif(set(value)==_FUNCTIONAL_KEYS and value['schema']==2
            and type(value['seconds'])is int and value['seconds'] in {5,20}
            and type(value['mode'])is str and value['mode']==f"tv_functional_{value['seconds']}s"):
        policy=TvFunctionalFreshnessPolicy(value['qualification_id'],value['seconds'])
    elif(set(value)==_FUNCTIONAL_KEYS and value['schema']==3
            and type(value['mode'])is str and value['mode']=='tv_functional_task_window'):
        policy=TvFunctionalTaskWindowPolicy(value['qualification_id'],value['seconds'])
    else:raise TvFreshnessError()
    # Reconstruct only the exact supported policy, not an untrusted max-age.
    policy_fields(policy, qualification_id=qualification_id, field=field)
    return policy


def recording_limit(record, *, qualification_id, field=PROVIDER_FRESHNESS):
    policy = receipt_policy(record, qualification_id=qualification_id, field=field)
    seal = qualified_freshness(policy, qualification_id)
    return freshness_limit(policy, seal, qualification_id=qualification_id)


def policy_matches(record, policy, *, qualification_id, field=PROVIDER_FRESHNESS):
    actual = receipt_policy(record, qualification_id=qualification_id, field=field)
    return (policy_fields(actual, qualification_id=qualification_id, field=field)
        == policy_fields(policy, qualification_id=qualification_id, field=field))


def policy_snapshot(record, *, qualification_id, field=REQUEST_FRESHNESS):
    """Typed exact CAS, including absence and numeric descriptor leaf types."""
    policy = receipt_policy(record, qualification_id=qualification_id, field=field)
    fields = policy_fields(policy, qualification_id=qualification_id, field=field)
    if not fields:
        return {field: {"$exists": False}}
    metadata = fields[field]
    query = {field: {"$exists": True, "$eq": metadata, "$type": "object",
        "$not": {"$type": "array"}}}
    query.update({field + "." + key: {"$exists": True, "$eq": value,
        "$type": "int" if type(value) is int else "string", "$not": {"$type": "array"}}
        for key, value in metadata.items()})
    return query
