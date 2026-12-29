"""Explicit private UNKNOWN-effect abandonment; never ACK, success or replay.

Only an independently approved, audited and drained private test may retire
its single unknown Submit lane. Original identity, metadata and one-shot _id
remain. The owner decision is recorded atomically on THAT same journal row.
No scheduler, TTL, automatic retry, native input or production caller exists.
"""
from copy import deepcopy
from dataclasses import dataclass, fields, replace
from datetime import datetime, timezone
import re

from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_read_handoff import TvReadOnlyHandoff, metadata_digest

STATE = 'abandoned_unknown_no_replay'
FIELD = 'unknown_disposition'


def _utc(value):
    if type(value) is not datetime:
        raise ValueError('tv_unknown_disposition_invalid')
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _hash(value):
    return type(value) is str and re.fullmatch('[a-f0-9]{64}', value) is not None


@dataclass(frozen=True, repr=False)
class TvUnknownInputDisposition:
    case_id: str
    device_id: str
    intent_id: str
    old_owner: str
    old_fence: int
    handoff_sha256: str
    original_intent_sha256: str
    authority_id: str
    authority_sha256: str
    decided_at: datetime

    def metadata(self):
        if (not all(type(value) is str and 1 <= len(value) <= 160
                    and all(ord(char) >= 32 for char in value)
                    for value in (self.case_id, self.device_id, self.old_owner, self.authority_id))
                or not all(_hash(value) for value in (self.intent_id, self.handoff_sha256,
                    self.original_intent_sha256, self.authority_sha256))
                or type(self.old_fence) is not int or self.old_fence < 1
                or self.decided_at != _utc(self.decided_at)
                or self.decided_at.microsecond % 1000):
            raise ValueError('tv_unknown_disposition_invalid')
        return dict(schema=1, decision='owner_abandoned_unknown_no_replay',
            prior_state='intent', provider_result='unknown', input_retry_authorized=False,
            authority_id=self.authority_id, authority_sha256=self.authority_sha256,
            original_intent_sha256=self.original_intent_sha256,
            handoff_sha256=self.handoff_sha256, decided_at=self.decided_at)

    def frozen(self):
        self.metadata()
        return tuple(getattr(self, item.name) for item in fields(self))

    def require_handoff(self, handoff):
        self.metadata()
        if (type(handoff) is not TvReadOnlyHandoff
                or (handoff.case_id, handoff.device_id, handoff.pending_submit_id,
                    handoff.old_owner, handoff.old_fence, handoff.receipt_sha256)
                != (self.case_id, self.device_id, self.intent_id, self.old_owner,
                    self.old_fence, self.handoff_sha256)
                or _utc(handoff.closed_at) > self.decided_at):
            raise ValueError('tv_unknown_disposition_invalid')

    def audit_original_history(self, handoff, history, *, now):
        """Reconstruct ONLY audit bytes, never live evidence or an ACK receipt."""
        self.require_handoff(handoff)
        if self.decided_at > _utc(now) or type(history) is not list:
            raise ValueError('tv_unknown_disposition_invalid')
        rows = deepcopy(history)
        matches = [row for row in rows if type(row) is dict and row.get('_id') == self.intent_id]
        if len(matches) != 1:
            raise ValueError('tv_unknown_disposition_invalid')
        row = matches[0]
        if (row.get('state') != STATE
                or metadata_digest(row.pop(FIELD, None)) != metadata_digest(self.metadata())):
            raise ValueError('tv_unknown_disposition_invalid')
        row['state'] = 'intent'
        if metadata_digest(row) != self.original_intent_sha256:
            raise ValueError('tv_unknown_disposition_invalid')
        return rows


def plan_unknown_disposition(handoff, *, job, history, authority_id, authority_sha256, now):
    """Pure plan; caller must still supply fresh authority and quiescent guard."""
    if type(handoff) is not TvReadOnlyHandoff or handoff.disposition is not None:
        raise ValueError('tv_unknown_disposition_invalid')
    now = _utc(now)
    handoff.validate_rows([job], history, [], now=now)
    old = next(row for row in history if row['_id'] == handoff.pending_submit_id)
    result = TvUnknownInputDisposition(handoff.case_id, handoff.device_id, old['_id'],
        handoff.old_owner, handoff.old_fence, handoff.receipt_sha256,
        metadata_digest(old), authority_id, authority_sha256,
        now.replace(microsecond=(now.microsecond // 1000) * 1000))
    result.require_handoff(handoff)
    return result


def bind_disposed_handoff(handoff, disposition):
    if (type(handoff) is not TvReadOnlyHandoff or handoff.disposition is not None
            or type(disposition) is not TvUnknownInputDisposition):
        raise ValueError('tv_unknown_disposition_invalid')
    disposition.require_handoff(handoff)
    return replace(handoff, disposition=disposition)


def _exact_record_query(record):
    """Exact keys/primitive types, not Mongo numeric coercion or partial shape."""
    query, counts = {}, []
    def walk(row, path=''):
        counts.append({'$eq':[{'$size':{'$objectToArray':'$'+path if path else '$$ROOT'}}, len(row)]})
        for name, value in row.items():
            if type(name) is not str or not name or '.' in name or name.startswith('$'):
                raise ValueError('tv_unknown_disposition_invalid')
            key = path+'.'+name if path else name
            kind = {str:'string', int:'int', bool:'bool', datetime:'date', dict:'object'}.get(type(value))
            if kind is None:
                raise ValueError('tv_unknown_disposition_invalid')
            query[key] = {'$exists':True, '$eq':deepcopy(value), '$type':kind, '$not':{'$type':'array'}}
            if type(value) is dict:
                walk(value, key)
    walk(record)
    query['$expr'] = {'$and':counts}
    return query


def dispose_unknown_input(journal, handoff, disposition, *, authorize, guard,
                          clock=lambda: datetime.now(timezone.utc)):
    """One majority CAS; uncertain ACK is read back, NEVER blindly written again.

    guard must freshly prove idle jobs, a NEW owned fence and the same original
    worker/native resources paused and drained. authorize independently checks
    the owner's retained exact decision; a terminal name is not authority.
    """
    if (type(journal) is not TvInputJournal or type(handoff) is not TvReadOnlyHandoff
            or type(disposition) is not TvUnknownInputDisposition
            or journal._jobs.name != 'jio_tv_private_acceptance_jobs'
            or journal._intents.name != 'jio_tv_private_acceptance_intents'
            or journal._jobs.database != journal._leases.database
            or journal._intents.database != journal._leases.database
            or handoff.disposition is not None
            or not all(callable(value) for value in (authorize, guard, clock))):
        raise ValueError('tv_unknown_disposition_invalid')
    disposition.require_handoff(handoff)
    sealed = disposition.frozen(), handoff.frozen_metadata()
    def require():
        if (authorize(disposition) is not True or guard() is not True
                or sealed != (disposition.frozen(), handoff.frozen_metadata())
                or not disposition.decided_at <= _utc(clock())):
            raise ValueError('tv_unknown_disposition_revoked')
    require()
    job = journal._jobs.find_one({'_id':handoff.case_id})
    history = list(journal._intents.find({'job_id':handoff.case_id}))
    handoff.validate_rows([job], history, [], now=clock())
    old = next(row for row in history if row['_id'] == disposition.intent_id)
    if metadata_digest(old) != disposition.original_intent_sha256:
        raise ValueError('tv_unknown_disposition_invalid')
    expected = {**deepcopy(old), 'state':STATE, FIELD:disposition.metadata()}
    require()
    uncertain = False
    try:
        response = journal._intents.update_one(_exact_record_query(old),
            {'$set':{'state':STATE, FIELD:disposition.metadata()}})
        if response.acknowledged is not True or response.matched_count != 1:
            uncertain = True
    except Exception:
        uncertain = True
    # This exact readback is mandatory even after acknowledged writes. No retry
    # occurs if it is absent, old, corrupted, timed out or another decision won.
    try:
        current = journal._intents.find_one({'_id':disposition.intent_id})
        if metadata_digest(current) != metadata_digest(expected):
            raise ValueError
        require()
        bound = bind_disposed_handoff(handoff, disposition)
        current_history = list(journal._intents.find({'job_id':handoff.case_id}))
        current_job = journal._jobs.find_one({'_id':handoff.case_id})
        bound.validate_rows([current_job], current_history, [], now=clock())
    except Exception:
        raise ValueError('tv_unknown_disposition_readback_unconfirmed') from None
    return {'state':STATE, 'provider_result':'unknown', 'replay_authorized':False,
            'write_readback_confirmed':True, 'ack_was_uncertain':uncertain}
