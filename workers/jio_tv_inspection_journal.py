"""Private inspection stage reservations, not number/OTP/activation grants.

Same shared per-device uncertain-input lane and permanent operation IDs. A
trusted guard must independently prove current authority, source and ownership
at every call; a matching private request name by itself is never permission.
"""
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import re
import threading

from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_read_handoff import metadata_digest
from workers.jio_tv_unknown_disposition import _exact_record_query

_ORDER = ('launch_myjio', 'inspect_profile', 'return_apps')
_FIELDS = frozenset(('_id', 'state', 'number_backend', 'assigned_device_id', 'tv_qualification_id',
    'lease_owner', 'device_fencing_token'))


def inspection_native_lease_filter(request, *, retained_marker):
    """Select ONLY this inspection's already-retained native fence.

    An idle/release filter deliberately requires NO native marker and therefore
    cannot validate a native session after it acquires its own marker. This
    pure exact selector is NOT a claim, renewal, drain or input authorization.
    Callers must also reread expiry, request, independent authority and source.
    """
    if (type(request)is not dict or set(request)!=_FIELDS
            or request.get('state')!='ready_inspect_profile' or request.get('number_backend')!='tv'
            or any(type(request.get(key))is not str or not 1<=len(request[key])<=160
                for key in _FIELDS-{'device_fencing_token'})
            or type(request.get('device_fencing_token'))is not int or request['device_fencing_token']<1
            or type(retained_marker)is not dict or set(retained_marker)!={'schema','state','scope_sha256'}
            or type(retained_marker.get('schema'))is not int or retained_marker['schema']!=1
            or retained_marker.get('state')!='retained' or type(retained_marker.get('state'))is not str
            or type(retained_marker.get('scope_sha256'))is not str
            or re.fullmatch('[a-f0-9]{64}',retained_marker['scope_sha256'])is None):
        raise TvInspectionJournalError()
    return {'_id':request['assigned_device_id'],'owner':request['lease_owner'],
        'fencing_token':request['device_fencing_token'],'focus_drain_state':{'$exists':False},
        'tv_native_drain_state':deepcopy(retained_marker),
        'tv_native_drain_state.schema':{'$eq':1,'$type':'int','$not':{'$type':'array'}}}


class TvInspectionJournalError(RuntimeError):
    def __init__(self, code='tv_inspection_journal_held'):
        self.code = code
        super().__init__(code)


def _utc(value):
    if type(value) is not datetime:
        raise TvInspectionJournalError()
    value = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


class TvInspectionJournal:
    def __init__(self, journal, *, request, guard, clock=lambda: datetime.now(timezone.utc)):
        if (type(journal) is not TvInputJournal or type(request) is not dict or set(request) != _FIELDS
                or request.get('state') != 'ready_inspect_profile' or request.get('number_backend') != 'tv'
                or any(type(request.get(key)) is not str or not 1 <= len(request[key]) <= 160
                    for key in _FIELDS - {'device_fencing_token'})
                or type(request.get('device_fencing_token')) is not int or request['device_fencing_token'] < 1
                or not callable(guard) or not callable(clock)
                or journal._jobs.name != 'jio_tv_private_acceptance_jobs'
                or journal._intents.name != 'jio_tv_private_acceptance_intents'
                or journal._jobs.database != journal._leases.database
                or journal._intents.database != journal._leases.database):
            raise TvInspectionJournalError('tv_inspection_journal_config_invalid')
        self._journal, self._request = journal, deepcopy(request)
        self._guard, self._clock = guard, clock
        self._step, self._held = 0, False
        self._acked = []
        self._lock = threading.Lock()
        self._index()

    def _index(self):
        concern = self._journal._intents.write_concern.document
        indexes = self._journal._intents.index_information()
        lane = indexes.get('tv_one_uncertain_input_per_device', {})
        if (concern.get('w') != 'majority' or concern.get('j') is not True
                or lane.get('key') != [('device_id', 1)] or lane.get('unique') is not True
                or lane.get('partialFilterExpression') != {'state': 'intent'}
                or any(key in lane for key in ('collation', 'sparse'))
                or any('expireAfterSeconds' in index for index in indexes.values())):
            raise TvInspectionJournalError()

    def _owned(self):
        if self._guard() is not True:
            raise TvInspectionJournalError()
        now = _utc(self._clock())
        job = self._journal._jobs.find_one({'_id': self._request['_id']})
        if (type(job) is not dict or any(type(job.get(key)) is not type(value) or job.get(key) != value
                for key, value in self._request.items()) or job.get('private_menu_inspection') is not True
                or _utc(job.get('lease_until')) <= now):
            raise TvInspectionJournalError()
        lease = self._journal._leases.find_one({'_id': self._request['assigned_device_id']})
        if (type(lease) is not dict or lease.get('owner') != self._request['lease_owner']
                or type(lease.get('fencing_token')) is not int
                or lease['fencing_token'] != self._request['device_fencing_token']
                or _utc(lease.get('lease_until')) <= _utc(self._clock())):
            raise TvInspectionJournalError()
        if self._guard() is not True:
            raise TvInspectionJournalError()

        now = _utc(self._clock())
        if _utc(job['lease_until']) <= now or _utc(lease['lease_until']) <= now:
            raise TvInspectionJournalError()

    def _id(self, stage):
        return hashlib.sha256(('tv-menu-inspection-v1:' + self._request['_id'] + ':' + stage).encode()).hexdigest()

    def perform(self, stage, execute):
        if not self._lock.acquire(blocking=False):
            raise TvInspectionJournalError()
        try:
            if self._held or self._step >= len(_ORDER) or stage != _ORDER[self._step] or not callable(execute):
                raise TvInspectionJournalError()
            self._index(); self._owned()
            identities = [self._id(value) for value in _ORDER]
            existing = list(self._journal._intents.find({'job_id': self._request['_id']}))
            # Restart must never lend earlier transport ACKs to a new launch.
            if (len(existing) != self._step or {row.get('_id') for row in existing} != set(identities[:self._step])
                    or metadata_digest(sorted(existing,key=lambda row:row['_id'])) != metadata_digest(
                        sorted(self._acked,key=lambda row:row['_id']))):
                raise TvInspectionJournalError()
            row = dict(_id=self._id(stage), schema=1, scope_schema=5, action=stage, state='intent',
                job_id=self._request['_id'], device_id=self._request['assigned_device_id'],
                qualification_id=self._request['tv_qualification_id'], owner=self._request['lease_owner'],
                fencing_token=self._request['device_fencing_token'], inspection_binding=deepcopy(self._request),
                reserved_at=_utc(self._clock()))
            self._held = True  # Held before the first potentially ambiguous insert.
            response = self._journal._intents.insert_one(row)
            if response.acknowledged is not True or metadata_digest(self._journal._intents.find_one(
                    {'_id': row['_id']})) != metadata_digest(row):
                raise TvInspectionJournalError()
            self._owned()
            if execute() is not True:
                raise TvInspectionJournalError()
            self._owned()
            acked = _utc(self._clock())
            if acked < row['reserved_at']:
                raise TvInspectionJournalError()
            response = self._journal._intents.update_one(_exact_record_query(row),
                {'$set': dict(state='transport_acked', transport_acked_at=acked)})
            expected = {**row, 'state': 'transport_acked', 'transport_acked_at': acked}
            if (response.acknowledged is not True or response.matched_count != 1
                    or metadata_digest(self._journal._intents.find_one({'_id': row['_id']})) != metadata_digest(expected)):
                raise TvInspectionJournalError()
            self._owned()
            self._acked.append(deepcopy(expected))
            self._step += 1
            self._held = False
            return True
        except BaseException as error:
            self._held = True
            if not isinstance(error, Exception) or type(error) is TvInspectionJournalError:
                raise
            raise TvInspectionJournalError() from None
        finally:
            self._lock.release()
