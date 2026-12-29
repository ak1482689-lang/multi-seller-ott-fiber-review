"""Journaled retries ONLY after a fresh, exact MyJio userIsActive rejection.

Not a general retry adapter: no Submit, Resend, timeout or lost-ACK replay.
The original Generate intent stays reserved throughout. A new process cannot
adopt these tickets; normal perform() restart/replay protection is unchanged.
"""
from datetime import datetime, timedelta
import secrets
import threading

from workers.jio_tv_input_journal import TvInputJournal, TvActionScope, TvJournalError


class TvTemporaryRetry:
    INTERVAL = 10
    MAX_ATTEMPTS = 90  # still subject to the original job/device deadlines

    def __init__(self, journal, scope):
        if (type(journal) is not TvInputJournal or type(scope) is not TvActionScope
                or scope.phase != 'request' or dict(scope._bindings)['otp_expiry_requeues'] not in {0, 1}):
            raise TvJournalError('tv_temporary_retry_invalid')
        if dict(scope._bindings)['otp_expiry_requeues'] == 1:
            try:
                from workers.jio_tv_mobile_change import require_replacement_receipt
                require_replacement_receipt(journal, scope, before=journal._now())
            except Exception:
                raise TvJournalError('tv_temporary_retry_invalid') from None
        self._journal, self._scope = journal, scope
        self._token, self._index, self._ticket = secrets.token_hex(16), 0, None
        self._lock = threading.Lock()
        self._last_time = journal._now()

    def _now(self):
        now = self._journal._now()
        if now < self._last_time:
            raise TvJournalError('tv_temporary_retry_clock')
        self._last_time = now
        return now

    def _query(self):
        values = dict(self._scope._bindings)
        return {'_id': self._journal._action(self._scope, 'generate_otp'),
            'schema': 1, 'scope_schema': 2, 'action': 'generate_otp', 'state': 'intent',
            'job_id': values['_id'], 'device_id': values['assigned_device_id'],
            'owner': values['lease_owner'], 'fence': values['device_fencing_token'],
            'qualification_id': values['tv_qualification_id'],
            'otp_generation': values['otp_generation'], 'cycle_number': values['cycle_number'],
            'otp_expiry_requeues': values['otp_expiry_requeues'], 'parent_request': {'$exists': False},
            'provider_outcome': {'$exists': False}}

    def _write(self, query, value):
        try:
            result = self._journal._intents.update_one(query, {'$set': {'temporary_retry': value}})
            if result.acknowledged is not True or result.matched_count != 1:
                raise ValueError
        except Exception:
            # Unknown write outcome is held, NEVER permission to retry a key.
            raise TvJournalError('tv_temporary_retry_held') from None

    def reject(self, observed_at, *, before_record):
        """Caller proves exact fresh rejection + same target after ACKed OK."""
        if not self._lock.acquire(blocking=False):
            raise TvJournalError('tv_temporary_retry_busy')
        try:
            return self._reject(observed_at, before_record=before_record)
        finally:
            self._lock.release()

    def _reject(self, observed_at, *, before_record):
        if not callable(before_record) or self._ticket is not None:
            raise TvJournalError('tv_temporary_retry_invalid')
        self._journal.require_owned(self._scope)
        result = before_record()
        if result is not None and result is not True:
            raise TvJournalError('tv_temporary_retry_invalid')
        now = self._now()
        if (not isinstance(observed_at, datetime) or observed_at.tzinfo is None
                or observed_at.utcoffset() is None or observed_at > now
                or self._index >= self.MAX_ATTEMPTS - 1):
            raise TvJournalError('tv_temporary_retry_exhausted')
        query = self._query()
        query['temporary_retry'] = ({'$exists': False} if self._index == 0 else
            {'run': self._token, 'index': self._index, 'state': 'dispatching'})
        ticket = {'run': self._token, 'index': self._index, 'state': 'rejected',
            'reason': 'userIsActive', 'observed_at': observed_at,
            'not_before': now + timedelta(seconds=self.INTERVAL)}
        self._write(query, ticket)
        self._journal.require_owned(self._scope)
        self._ticket = ticket

    def reserve(self):
        """Consume this rejection once, only AFTER its durable 10s cooldown."""
        if not self._lock.acquire(blocking=False):
            raise TvJournalError('tv_temporary_retry_busy')
        try:
            return self._reserve()
        finally:
            self._lock.release()

    def _reserve(self):
        if self._ticket is None:
            raise TvJournalError('tv_temporary_retry_invalid')
        self._journal.require_owned(self._scope)
        if self._now() < self._ticket['not_before']:
            raise TvJournalError('tv_temporary_retry_early')
        query = self._query()
        query['temporary_retry'] = self._ticket
        value = {'run': self._token, 'index': self._index + 1, 'state': 'dispatching'}
        self._write(query, value)
        self._journal.require_owned(self._scope)
        self._index += 1
        self._ticket = None
