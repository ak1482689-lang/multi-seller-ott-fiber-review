"""Explicit private activation abandonment; no input, ACK or replay authority.

The consumed OTP remains a confirmed historical fact. ONLY the independently
approved, closed and drained activation intent may become UNKNOWN/no-replay.
No production caller, scheduler, automatic retry or activation executor exists.
"""
from copy import deepcopy
from dataclasses import dataclass, fields
from datetime import datetime, timezone
import re

from bson import ObjectId

from workers.jio_tv_activation_binding import _same, read_apps_activation
from workers.jio_tv_activation_intent import (
    _BLOCKED, _NAMES, _ROW_KEYS, TvActivationScope,
)
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_read_handoff import metadata_digest
from workers.jio_tv_unknown_disposition import FIELD, STATE

_ACKED = frozenset(('launch_myjio', 'open_number_editor', 'clear_mobile',
    'enter_mobile', 'generate_otp', 'open_otp_keypad', 'clear_otp', 'enter_otp',
    'submit_otp', 'return_apps'))
_REASON = 'private1097_verified_activation_unconfirmed_no_replay'
_ERROR = 'tv_activation_disposition_invalid'


def _utc(value):
    if type(value) is not datetime:
        raise ValueError(_ERROR)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _name(value):
    return type(value) is str and 1 <= len(value) <= 160 and all(ord(c) >= 32 for c in value)


def _digest(value):
    return type(value) is str and re.fullmatch('[a-f0-9]{64}', value) is not None


def _ordered(history):
    if type(history) is not list or any(type(row) is not dict or not _digest(row.get('_id')) for row in history):
        raise ValueError(_ERROR)
    return sorted(history, key=lambda row: row['_id'])


def _audit(journal, verified_job, closed_job, history, report, *, now):
    """Historical facts only. Never reconstruct a live scope or refresh time."""
    now = _utc(now)
    if (type(journal) is not TvInputJournal or type(verified_job) is not dict
            or type(closed_job) is not dict or type(report) is not dict
            or verified_job.get('state') != 'ready_stb'
            or verified_job.get('private_functional_test') is not True
            or verified_job.get('target_app') != 'sonyliv'
            or verified_job.get('clear_app_data') is not True or verified_job.get('open_app') is not True
            or not _name(verified_job.get('_id')) or not _name(verified_job.get('assigned_device_id'))
            or not _name(verified_job.get('lease_owner'))
            or type(verified_job.get('device_fencing_token')) is not int
            or verified_job['device_fencing_token'] < 1
            or 'otp_ciphertext' in verified_job
            or any(verified_job.get(key) is not None for key in _BLOCKED)
            or not _utc(verified_job['myjio_verified_at']) <= _utc(closed_job.get('closed_at')) <= now):
        raise ValueError(_ERROR)
    # Exact transformation performed by the audited safe close, not an arbitrary
    # terminal job whose name happens to match. All known verification survives.
    receipt = closed_job.get('recovery_receipt')
    if not _name(receipt) or not receipt.endswith('.json') or any(c in receipt for c in '/\\:'):
        raise ValueError(_ERROR)
    expected = deepcopy(verified_job)
    expected.update(state='manual_review', closed_at=closed_job['closed_at'], failure_code=_REASON,
        activation_result='unknown', input_retry_authorized=False, recovery_receipt=receipt)
    for key in ('mobile_ciphertext', 'otp_ciphertext', 'lease_owner', 'lease_until'):
        expected.pop(key, None)
    if not _same(expected, closed_job):
        raise ValueError(_ERROR)
    if (report.get('state') != 'NEW_OWNED_DB_READ_CLOSED_SAME_NORMAL_WORKER_FRESH_READY'
            or not _same(report.get('restored'), dict(fresh_ready=True, same_original_task=True,
                backend='adb', last_error_code=None))
            or any(report.get(key) is not True for key in (
                'verified_number_preserved', 'activation_unknown_not_replayed',
                'fresh_Aha_Remote_observed', 'private1097_closed_for_activation_review',
                'verified_Profile_Apps_checkpoint_preserved', 'all_eleven_history_rows_unchanged',
                'pending_activation_intent_not_ACKed_or_replayed', 'owned_native_resources_drained',
                'active_private_payload_purged', 'own_new_fence_released', 'same_original_task_resume_ACK'))
            or any(type(report.get(key)) is not int or report[key] != 0 for key in (
                'phone_TV_inputs', 'SMS_OTP_provider_actions', 'main_customer_order_writes',
                'installed_source_or_config_writes'))):
        raise ValueError(_ERROR)
    rows = _ordered(history)
    if len(rows) != 11 or len({row['_id'] for row in rows}) != 11:
        raise ValueError(_ERROR)
    actions = {row.get('action'): row for row in rows}
    if set(actions) != _ACKED | {'activate_app'}:
        raise ValueError(_ERROR)
    for action, row in actions.items():
        if (not _same(row.get('job_id'), verified_job['_id'])
                or not _same(row.get('device_id'), verified_job['assigned_device_id'])
                or not _same(row.get('qualification_id'), verified_job['tv_qualification_id'])
                or not _same(row.get('owner'), verified_job['lease_owner'])
                or not _same(row.get('cycle_number'), verified_job.get('cycle_number'))
                or not _same(row.get('schema'), 1)):
            raise ValueError(_ERROR)
        if action != 'activate_app':
            if (not _same(row.get('scope_schema'), 2) or row.get('state') != 'transport_acked'
                    or not _same(row.get('fence'), verified_job['device_fencing_token'])
                    or metadata_digest(journal._intents.find_one({'_id': row['_id']})) != metadata_digest(row)
                    or not _utc(row['reserved_at']) <= _utc(row['transport_acked_at']) <= _utc(closed_job['closed_at'])):
                raise ValueError(_ERROR)
    # Resolves ORIGINAL real provider and return receipts from the live journal.
    # This reader does not require or recreate an OTP, lease or native session.
    evidence = read_apps_activation(journal, verified_job)
    original = actions['activate_app']
    snapshot = {**{key: deepcopy(verified_job[key]) for key in (*_NAMES, *_BLOCKED) if key in verified_job},
        'mobile_revision': evidence._metadata['activation_binding']['mobile_revision']}
    if (set(original) != _ROW_KEYS or original.get('state') != 'intent'
            or not _same(original.get('scope_schema'), 4)
            or not _same(original.get('fencing_token'), verified_job['device_fencing_token'])
            or not _same(original.get('job_snapshot'), snapshot)
            or original['_id'] != TvActivationScope(snapshot).intent_id
            or not _utc(verified_job['tv_apps_checkpoint']['recorded_at']) <= _utc(original.get('created_at')) <= _utc(closed_job['closed_at'])):
        raise ValueError(_ERROR)
    return original


@dataclass(frozen=True, repr=False)
class TvUnknownActivationDisposition:
    case_id: str
    device_id: str
    intent_id: str
    old_owner: str
    old_fence: int
    verified_job_sha256: str
    closed_job_sha256: str
    history_sha256: str
    report_sha256: str
    original_intent_sha256: str
    authority_id: str
    authority_sha256: str
    decided_at: datetime

    def metadata(self):
        if (not all(_name(value) for value in (self.case_id, self.device_id, self.old_owner, self.authority_id))
                or not all(_digest(value) for value in (self.intent_id, self.verified_job_sha256,
                    self.closed_job_sha256, self.history_sha256, self.report_sha256,
                    self.original_intent_sha256, self.authority_sha256))
                or type(self.old_fence) is not int or self.old_fence < 1
                or self.decided_at != _utc(self.decided_at) or self.decided_at.microsecond % 1000):
            raise ValueError(_ERROR)
        return dict(schema=1, decision='owner_abandoned_unknown_activation_no_replay', prior_state='intent',
            action='activate_app', provider_result='unknown', input_retry_authorized=False,
            authority_id=self.authority_id, authority_sha256=self.authority_sha256,
            original_intent_sha256=self.original_intent_sha256, verified_job_sha256=self.verified_job_sha256,
            closed_job_sha256=self.closed_job_sha256, history_sha256=self.history_sha256,
            report_sha256=self.report_sha256, decided_at=self.decided_at)

    def frozen(self):
        self.metadata()
        return tuple(getattr(self, item.name) for item in fields(self))

    def audit(self, journal, *, verified_job, job, history, report, now, disposed=False):
        self.metadata()
        rows = deepcopy(_ordered(history))
        if disposed:
            matches = [row for row in rows if row['_id'] == self.intent_id]
            if (len(matches) != 1 or matches[0].get('state') != STATE
                    or metadata_digest(matches[0].pop(FIELD, None)) != metadata_digest(self.metadata())):
                raise ValueError(_ERROR)
            matches[0]['state'] = 'intent'
        original = _audit(journal, verified_job, job, rows, report, now=now)
        if (self.decided_at > _utc(now) or _utc(job['closed_at']) > self.decided_at
                or (self.case_id, self.device_id, self.intent_id, self.old_owner, self.old_fence) != (
                    verified_job['_id'], verified_job['assigned_device_id'], original['_id'],
                    verified_job['lease_owner'], verified_job['device_fencing_token'])
                or (metadata_digest(verified_job), metadata_digest(job), metadata_digest(rows),
                    metadata_digest(report), metadata_digest(original)) != (
                    self.verified_job_sha256, self.closed_job_sha256, self.history_sha256,
                    self.report_sha256, self.original_intent_sha256)):
            raise ValueError(_ERROR)
        return original


def plan_activation_disposition(journal, *, verified_job, job, history, report,
                                authority_id, authority_sha256, now):
    """Read-only plan, never an independent owner/native authorization."""
    try:
        original = _audit(journal, verified_job, job, history, report, now=now)
        value = TvUnknownActivationDisposition(verified_job['_id'], verified_job['assigned_device_id'],
            original['_id'], verified_job['lease_owner'], verified_job['device_fencing_token'],
            metadata_digest(verified_job), metadata_digest(job), metadata_digest(_ordered(history)),
            metadata_digest(report), metadata_digest(original), authority_id, authority_sha256,
            _utc(now).replace(microsecond=now.microsecond // 1000 * 1000))
        value.audit(journal, verified_job=verified_job, job=job, history=history, report=report, now=now)
        return value
    except Exception:
        raise ValueError(_ERROR) from None


def _exact_activation_query(record):
    """Exact object keysets and BSON types, including permitted null markers."""
    query, counts = {}, []
    def walk(row, path=''):
        counts.append({'$eq': [{'$size': {'$objectToArray': '$' + path if path else '$$ROOT'}}, len(row)]})
        for key, value in row.items():
            if type(key) is not str or not key or '.' in key or key.startswith('$'):
                raise ValueError(_ERROR)
            name = path + '.' + key if path else key
            kind = {str: 'string', int: 'int', bool: 'bool', datetime: 'date',
                dict: 'object', type(None): 'null', ObjectId: 'objectId'}.get(type(value))
            if kind is None:
                raise ValueError(_ERROR)
            query[name] = {'$exists': True, '$eq': deepcopy(value), '$type': kind, '$not': {'$type': 'array'}}
            if type(value) is dict:
                walk(value, name)
    walk(record)
    query['$expr'] = {'$and': counts}
    return query


def dispose_unknown_activation(journal, decision, *, verified_job, report, authorize, guard,
                               clock=lambda: datetime.now(timezone.utc)):
    """One majority CAS plus exact readback; unknown ACK is NEVER retried."""
    if (type(journal) is not TvInputJournal or type(decision) is not TvUnknownActivationDisposition
            or journal._jobs.name != 'jio_tv_private_acceptance_jobs'
            or journal._intents.name != 'jio_tv_private_acceptance_intents'
            or journal._jobs.database != journal._leases.database
            or journal._intents.database != journal._leases.database
            or journal._intents.write_concern.document.get('w') != 'majority'
            or journal._intents.write_concern.document.get('j') is not True
            or not all(callable(value) for value in (authorize, guard, clock))):
        raise ValueError(_ERROR)
    sealed = decision.frozen(), metadata_digest(verified_job), metadata_digest(report)
    indexes = journal._intents.index_information()
    lane = indexes.get('tv_one_uncertain_input_per_device', {})
    if (lane.get('key') != [('device_id', 1)] or lane.get('unique') is not True
            or lane.get('partialFilterExpression') != {'state': 'intent'}
            or any(key in lane for key in ('collation', 'sparse'))
            or any('expireAfterSeconds' in value for value in indexes.values())):
        raise ValueError(_ERROR)
    index_digest = metadata_digest(indexes)
    def require():
        if (authorize(decision) is not True or guard() is not True
                or sealed != (decision.frozen(), metadata_digest(verified_job), metadata_digest(report))
                or metadata_digest(journal._intents.index_information()) != index_digest
                or not decision.decided_at <= _utc(clock())):
            raise ValueError('tv_activation_disposition_revoked')
    def audit(*, disposed=False):
        job = journal._jobs.find_one({'_id': decision.case_id})
        history = list(journal._intents.find({'job_id': decision.case_id}))
        return decision.audit(journal, verified_job=verified_job, job=job, history=history,
            report=report, now=clock(), disposed=disposed)
    require()
    old = audit()
    expected = {**deepcopy(old), 'state': STATE, FIELD: decision.metadata()}
    require()
    uncertain = False
    try:
        response = journal._intents.update_one(_exact_activation_query(old),
            {'$set': {'state': STATE, FIELD: decision.metadata()}})
        uncertain = response.acknowledged is not True or response.matched_count != 1
    except Exception:
        uncertain = True
    try:
        current = journal._intents.find_one({'_id': decision.intent_id})
        # BSON stores UTC dates without tzinfo. Compare encoded factual values,
        # not Python's unequal naive/aware representation of the same instant.
        if metadata_digest(current) != metadata_digest(expected):
            raise ValueError
        require()
        audit(disposed=True)
    except Exception:
        raise ValueError('tv_activation_disposition_readback_unconfirmed') from None
    return dict(state=STATE, provider_result='unknown', replay_authorized=False,
        number_verification_preserved=True, write_readback_confirmed=True, ack_was_uncertain=uncertain)
