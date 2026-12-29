"""Exact current Profile match -> Aha, without an OTP or a new activation UI.

Opt-in request-path proof only. A number typed into an editor, a masked number,
old order success or a screenshot never substitutes for the current Profile.
The original activation scope/runner/completion are reused after this handoff.
"""
from copy import deepcopy
from dataclasses import dataclass

from pymongo import ReturnDocument

from workers.jio_tv_activation_binding import (
    TvAppsActivationEvidence, _FACT, _BINDING, _IDENTITY, _projection, _same, _id,
)
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_request_handoff import _snapshot, _utc
from workers.jio_tv_freshness import TvFunctionalTaskWindowPolicy


class TvRegisteredNumberError(RuntimeError):
    def __init__(self):
        self.code = 'tv_registered_number_unconfirmed'
        super().__init__(self.code)


@dataclass(frozen=True)
class TvRegisteredNumberReceipt:
    state: str = 'applied'


_PROOF = 'registered_profile'
_PROOF_AFTER='registered_profile_after_same_number'
_NO_OTP = ('otp_ciphertext', 'otp_correction_ciphertext', 'otp_received_at',
    'otp_submit_started_at', 'otp_verify_submit_started_at', 'otp_verify_input_completed_at',
    'tv_otp_request_ref', 'tv_otp_request_intent_id', 'tv_otp_requested_at',
    'tv_otp_request_recorded_at', 'otp_expires_at', 'otp_postcheck_pending')
_SENSITIVE_ACTIONS = ('open_number_editor', 'clear_mobile', 'enter_mobile',
    'generate_otp', 'resend_otp', 'open_otp_keypad', 'clear_otp', 'enter_otp', 'submit_otp')
_BEFORE = ('myjio_verified_at', 'tv_verified_recorded_at', 'tv_verified_intent_id',
    'tv_apps_checkpoint', 'number_verification_method', 'customer_cancelled_at',
    'customer_cancel_refunded_at', 'customer_cancel_refund_retry_at', 'recovery_state', 'tv_activation_step_at',
    'activation_delivery_done_at', 'completed_at', 'delivered_at')


def _no_otp(journal, job,*,after_rejection=False):
    if (type(job) is not dict or type(job.get('otp_expiry_requeues', 0)) is not int
            or job.get('otp_expiry_requeues', 0) != 0
            or job.get('otp_request_confirmed') is not None and job['otp_request_confirmed'] is not False
            or any(job.get(key) is not None for key in _NO_OTP)):
        raise TvRegisteredNumberError()
    attempts = job.get('attempts', {})
    if (type(attempts) is not dict or any(type(key) is not str or not key or '.' in key or key.startswith('$')
            or type(value) is not int or value < 0 for key, value in attempts.items())
            or any(attempts.get(key, 0) != 0 for key in ('request_otp', 'verify_otp'))):
        raise TvRegisteredNumberError()
    sensitive=list(journal._intents.find({'job_id':job['_id'],'cycle_number':job.get('cycle_number'),
        'action':{'$in':list(_SENSITIVE_ACTIONS)}}))
    if bool(sensitive)is not after_rejection:raise TvRegisteredNumberError()
    if sensitive:
        from workers.jio_tv_same_number import same_number_history
        if not same_number_history(journal,job):raise TvRegisteredNumberError()
        original=TvActionScope.from_job({**job,'state':'ready_request_otp'})
        permitted={'open_number_editor','clear_mobile','enter_mobile','generate_otp'}
        for row in sensitive:
            if(row['action']not in permitted or row['_id']!=_id(original._revision,row['action'])
                    or row['state']!='transport_acked'):raise TvRegisteredNumberError()
            journal._validate_intent_metadata(original,row['action'],row)
            values=dict(original._bindings)
            if any(not _same(row.get(k),v)for k,v in {'owner':values['lease_owner'],
                    'fence':values['device_fencing_token'],'device_id':values['assigned_device_id'],
                    'qualification_id':values['tv_qualification_id']}.items()):raise TvRegisteredNumberError()
        returned=journal._intents.find_one({'_id':_id(original._revision,'return_same_number_profile')})
        if returned is None or returned.get('state')!='transport_acked':raise TvRegisteredNumberError()
        journal._validate_intent_metadata(original,'return_same_number_profile',returned)
        values=dict(original._bindings)
        if any(not _same(returned.get(k),v)for k,v in {'owner':values['lease_owner'],
                'fence':values['device_fencing_token'],'device_id':values['assigned_device_id'],
                'qualification_id':values['tv_qualification_id']}.items()):raise TvRegisteredNumberError()
        if not _utc(returned['reserved_at'],bson=True)<=_utc(returned['transport_acked_at'],bson=True)<=journal._now():
            raise TvRegisteredNumberError()
        generated=journal._intents.find_one({'_id':_id(original._revision,'generate_otp')})
        if _utc(returned['reserved_at'],bson=True)<_utc(generated['provider_recorded_at'],bson=True):
            raise TvRegisteredNumberError()


def read_registered_activation(journal, job):
    """Factual no-OTP provenance; no input, refreshed times or fabricated Submit."""
    try:
        if not isinstance(journal, TvInputJournal):
            raise ValueError
        projection = _projection(job, minimum_generation=0)
        fact = job['tv_apps_checkpoint']
        binding = fact['activation_binding']
        _no_otp(journal,job,after_rejection=binding.get('number_proof')==_PROOF_AFTER)
        if (type(fact) is not dict or set(fact) != _FACT or not _same(fact['schema'], 2)
                or fact['state'] != 'applications_list_top'
                or any(type(fact[key]) is not str or not 1 <= len(fact[key]) <= 160 for key in _IDENTITY)
                or type(binding) is not dict or set(binding) != _BINDING | {'number_proof'}
                or not _same(binding['schema'], 2) or binding['number_proof'] not in {_PROOF,_PROOF_AFTER}
                or binding['request_ref'] is not None
                or any(not _same(binding[key], value) for key, value in projection.items())
                or fact['qualification_id'] != projection['qualification_id']
                or job.get('number_verification_method') != 'existing_registered_number'):
            raise ValueError
        # Reconstruct ONLY the original request's read-only identity. There was
        # no OTP scope, accepted challenge, generation increment or Submit.
        original = {**job, 'state': 'ready_request_otp'}
        scope = TvActionScope.from_job(original)
        if scope.phase != 'request' or scope._revision != binding['verify_revision']:
            raise ValueError
        now = _utc(journal._now())
        rows = []
        for action, field in (('observe_registered_mobile', 'verified_intent_id'),
                              ('return_registered_apps', 'return_intent_id')):
            expected_id = _id(scope._revision, action)
            row = journal._intents.find_one({'_id': expected_id})
            expected = dict(schema=1, scope_schema=2, action=action, state='transport_acked',
                job_id=projection['job_id'], cycle_number=projection['cycle_number'],
                otp_generation=projection['otp_generation'], otp_expiry_requeues=0,
                device_id=projection['device_id'], qualification_id=projection['qualification_id'],
                owner=job['lease_owner'], fence=job['device_fencing_token'])
            if (fact[field] != expected_id or type(row) is not dict
                    or any(not _same(row.get(key), value) for key, value in expected.items())
                    or not _utc(row['reserved_at'], bson=True)
                    <= _utc(row['transport_acked_at'], bson=True) <= now):
                raise ValueError
            rows.append(row)
        matched = _utc(job['myjio_verified_at'], bson=True)
        recorded = _utc(fact['recorded_at'], bson=True)
        if (not _utc(rows[0]['reserved_at'], bson=True) <= matched
                <= _utc(rows[0]['transport_acked_at'], bson=True)
                <= _utc(rows[1]['reserved_at'], bson=True)
                <= _utc(rows[1]['transport_acked_at'], bson=True) <= recorded <= now
                or _utc(fact['return_acknowledged_at'], bson=True)
                    != _utc(rows[1]['transport_acked_at'], bson=True)
                or job.get('tv_verified_intent_id') != fact['verified_intent_id']
                or _utc(job['tv_verified_recorded_at'], bson=True) != recorded):
            raise ValueError
        return TvAppsActivationEvidence('confirmed', binding['target_app'], binding['clear_app_data'],
            binding['open_app'], deepcopy(fact))
    except Exception:
        raise TvRegisteredNumberError() from None


class TvRegisteredNumberHandoff:
    def __init__(self, journal, *, ports, observe, guard):
        if not callable(guard):
            raise TvRegisteredNumberError()
        self._journal, self._ports, self._observe, self._request_guard = journal, ports, observe, guard
        self._used = False

    def run(self, scope):
        try:
            if self._used or type(scope) is not TvActionScope or scope.phase != 'request':
                raise ValueError
            self._used = True
            p = self._ports
            after_rejection=self._journal._intents.find_one({'_id':_id(scope._revision,'generate_otp')})is not None
            def guard():
                self._journal.require_owned(scope)
                decision = self._request_guard()
                if decision is not None and decision is not True:
                    raise ValueError
                current = self._journal._jobs.find_one({'_id': dict(scope._bindings)['_id']})
                _no_otp(self._journal,current,after_rejection=after_rejection)
                if (TvActionScope.from_job(current) != scope
                        or any(current.get(key) is not None for key in _BEFORE)
                        or current.get('customer_cancel_refund_pending') is True):
                    raise ValueError
                now = _utc(p.utc_clock())
                if current.get('customer_action_deadline_at') is not None and _utc(
                        current['customer_action_deadline_at'], bson=True) <= now:
                    raise ValueError
                return True
            cursor = TvNumberNavigator(remote=p.remote, observe=self._observe, guard=guard,
                source_session=p.source_session, source_uuid=p.source_uuid,
                phone_session=p.phone_session, context=p.context, clock=p.clock,
                freshness_policy=p.freshness_policy,
                refresh_dispatch=p.prepare_scene_observation is not None,
                wait_for_transition=p.wait_for_navigation_transition,
                transition_timeout_seconds=25 if type(p.freshness_policy) is TvFunctionalTaskWindowPolicy else 10)
            target = scope.read_mobile(p.decrypt_mobile)
            expected = TvLocation('myjio_profile', 'registered_mobile', registered_mobile=target)
            matched = None
            def confirm():
                nonlocal matched
                value = cursor._read(p.clock())
                if value.native != expected or value.editor not in {TvReadout(), TvReadout(tv_keyboard=False)}:
                    raise ValueError
                matched = _utc(p.utc_clock())
                return True
            guard()
            self._journal.perform(scope, 'observe_registered_mobile', confirm)
            def leave():
                value = cursor._read(p.clock())
                if value.native != expected:
                    raise ValueError
                value = cursor._step(value, 'BACK')
                if (value.native.page != 'myjio_settings' or value.native.focus not in {'profile', 'settings'}):
                    raise ValueError
                value = cursor._step(value, 'BACK')
                if value.native == TvLocation('myjio_home', 'home'):
                    value = cursor._step(value, 'BACK')
                if value.native != TvLocation('applications_list', 'aha', aha_ready=True):
                    raise ValueError
                if value.editor not in {TvReadout(), TvReadout(tv_keyboard=False)}:
                    raise ValueError
                return True
            self._journal.perform(scope, 'return_registered_apps', leave)
            guard()
            current = self._journal._jobs.find_one({'_id': dict(scope._bindings)['_id']})
            now = _utc(p.utc_clock())
            if _utc(current['lease_until'], bson=True) <= now:
                raise ValueError
            projection = _projection(current, minimum_generation=0)
            binding = dict(schema=2, **projection, verify_revision=scope._revision,
                request_ref=None, number_proof=_PROOF_AFTER if after_rejection else _PROOF)
            returned = self._journal._intents.find_one({'_id': _id(scope._revision, 'return_registered_apps')})
            fact = dict(schema=2, state='applications_list_top',
                **{key: getattr(p, key) for key in _IDENTITY},
                verified_intent_id=_id(scope._revision, 'observe_registered_mobile'),
                return_intent_id=returned['_id'], return_acknowledged_at=returned['transport_acked_at'],
                recorded_at=now, activation_binding=binding)
            fields = dict(state='ready_stb', tv_apps_checkpoint=fact,
                myjio_verified_at=matched, tv_verified_recorded_at=now,
                tv_verified_intent_id=fact['verified_intent_id'],
                number_verification_method='existing_registered_number',
                customer_actions_closed_at=now, customer_actions_closed_reason='verified_number', updated_at=now)
            read_registered_activation(self._journal, {**current, **fields})
            names = set(dict(scope._bindings)) | set(_NO_OTP) | set(_BEFORE) | {
                'lease_until', 'attempts', 'otp_request_confirmed', 'customer_cancel_refund_pending',
                'target_app', 'clear_app_data', 'open_app', 'customer_actions_closed_at',
                'customer_actions_closed_reason', 'customer_action_deadline_at'}
            query = {key: _snapshot(current, key) for key in names}
            for key in current.get('attempts', {}):
                query['attempts.' + key] = _snapshot(current['attempts'], key)
            query['lease_until']['$gt'] = now
            guard()
            fresh = _utc(p.utc_clock())
            query['lease_until']['$gt'] = fresh
            if current.get('customer_action_deadline_at') is not None:
                query['customer_action_deadline_at']['$gt'] = fresh
            saved = self._journal._jobs.find_one_and_update(query,
                {'$set': fields, '$unset': dict.fromkeys(_NO_OTP, ''),
                 '$push': {'audit': {'state': 'ready_stb', 'at': now,
                    'note': 'Exact current registered number matched; no OTP sent. Returned to Apps/Aha.'}}},
                return_document=ReturnDocument.AFTER)
            if saved is None:
                raise ValueError
            read_registered_activation(self._journal, saved)
            return TvRegisteredNumberReceipt()
        except BaseException as error:
            if not isinstance(error, Exception):
                raise
            raise TvRegisteredNumberError() from None
