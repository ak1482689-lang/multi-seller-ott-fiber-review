"""Customer-authorized replacement of an unsubmitted TV OTP request only.

Never submit/reuse the old code or recreate its input authority. The worker
checks original accepted history and current no-Submit state before ONE Back
to the old number's editor, then reuses ordinary number entry/Generate.
"""
from copy import deepcopy
import hashlib
import logging
from bson import Int64

from utils.jio_customer_controls import pre_otp_controls_allowed, mobile_change_count, customer_window_elapsed
from workers.jio_tv_activation_binding import _same
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, _scope_revisions
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator
from workers.jio_tv_request_handoff import TvRequestHandoffPlan, _snapshot, _utc
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_resend_handoff import _parent, _REQUEST_FIELDS


class TvMobileChangeError(RuntimeError):
    def __init__(self):
        self.code='tv_mobile_change_unconfirmed'
        super().__init__(self.code)


def _revision(cipher):
    if type(cipher) is not str or not 16 <= len(cipher) <= 8192:
        raise TvMobileChangeError()
    return hashlib.sha256(('tv-mobile-v1:' + cipher).encode()).hexdigest()


def is_number_replacement(job):
    return type(job) is dict and type(job.get('tv_mobile_change')) is dict


def _replacement_parent(job):
    if job.get('otp_expiry_requeues', 0) == 0:
        return _parent(job)
    parent = TvOtpRequestRef.from_metadata(job.get('tv_otp_request_ref'))
    if (type(job.get('otp_expiry_requeues')) is not int or job['otp_expiry_requeues'] != 1
            or type(job.get('otp_generation')) is not int
            or parent.action != 'resend_otp' or parent.otp_expiry_requeues != 1
            or parent.otp_generation + 1 != job['otp_generation']
            or parent.intent_id != job.get('tv_otp_request_intent_id')):
        raise TvMobileChangeError()
    return parent


def require_replacement_receipt(journal, scope, *, before):
    """Historical new-number consent fact only; never a second SMS permission."""
    if type(scope) is not TvActionScope or scope.phase != 'request':
        raise TvMobileChangeError()
    values = dict(scope._bindings)
    return _read_replacement_receipt(journal, values,
        proof_id=journal._action(scope, 'observe_number_replacement'), before=before)


def read_replacement_receipt(journal, job, *, generation, before):
    """Read immutable replacement history AFTER lease/OTP loss; no live scope."""
    if (type(job) is not dict or type(generation) is not int or generation < 0
            or job.get('number_backend') != 'tv'):
        raise TvMobileChangeError()
    _revision(job.get('mobile_ciphertext'))
    values = {**job, 'otp_generation': generation}
    revision, _ = _scope_revisions(values, 'request')
    proof_id = hashlib.sha256(('tv-input-v1:' + revision + ':observe_number_replacement').encode()).hexdigest()
    return _read_replacement_receipt(journal, values, proof_id=proof_id, before=before)


def _read_replacement_receipt(journal, values, *, proof_id, before):
    row = journal._intents.find_one({'_id': proof_id})
    expected = dict(schema=1, scope_schema=2, action='observe_number_replacement', state='transport_acked',
        job_id=values['_id'], cycle_number=values.get('cycle_number'), otp_generation=values['otp_generation'],
        otp_expiry_requeues=1, device_id=values.get('assigned_device_id'), qualification_id=values.get('tv_qualification_id'))
    if (type(values.get('otp_expiry_requeues')) is not int or values['otp_expiry_requeues'] != 1 or type(row) is not dict
            or any(not _same(row.get(key), value) for key, value in expected.items())
            or not _utc(row['reserved_at'], bson=True) <= _utc(row['transport_acked_at'], bson=True) <= _utc(before)):
        raise TvMobileChangeError()
    return row


def plan_mobile_change(job, *, user_id, new_ciphertext, now):
    """Bot-only metadata CAS; no device/OTP action, deadline or resend reset."""
    try:
        if (type(job) is not dict or job.get('number_backend') != 'tv'
                or type(user_id) is not int or type(job.get('user_id')) not in {int, Int64}
                or job['user_id'] != user_id or not pre_otp_controls_allowed(job)
                or mobile_change_count(job) != 0 or job.get('tv_mobile_change') is not None
                or customer_window_elapsed(job, _utc(now))):
            raise ValueError
        # A fresh unstarted queued order needs no old on-screen OTP handoff.
        if job.get('otp_request_confirmed') is not True:
            if (job.get('state') not in {'preparing', 'ready_request_otp'}
                    or any(job.get(key) is not None for key in _REQUEST_FIELDS)
                    or job.get('otp_postcheck_pending') is True):
                raise ValueError
            return TvRequestHandoffPlan({'number_backend': _snapshot(job, 'number_backend')}, {})
        if job.get('state') not in {'awaiting_customer_otp', 'awaiting_customer_resend'}:
            raise ValueError
        # A number replacement is distinct from Resend on the same number.
        # Keep the one-Resend counter spent and bind the exact old challenge.
        parent = _replacement_parent(job)
        if (type(job.get('otp_expiry_requeues', 0)) is not int
                or job.get('otp_expiry_requeues', 0) not in {0, 1}):
            raise ValueError
        if _revision(job['mobile_ciphertext']) == _revision(new_ciphertext):
            raise ValueError
        marker = dict(schema=1, old_mobile_ciphertext=job['mobile_ciphertext'],
            old_generation=job['otp_generation'], old_request=parent.to_metadata(),
            new_mobile_revision=_revision(new_ciphertext), requested_at=_utc(now))
        query = {key: _snapshot(job, key) for key in (
            'number_backend', 'assigned_device_id', 'tv_qualification_id', 'otp_request_confirmed',
            'otp_expiry_requeues', 'tv_mobile_change', *_REQUEST_FIELDS)}
        return TvRequestHandoffPlan(query, {'$set': {'tv_mobile_change': marker},
            '$unset': dict.fromkeys((*_REQUEST_FIELDS, 'tv_otp_outcome', 'tv_resend_authorization'), '')})
    except Exception:
        raise TvMobileChangeError() from None


def restore_changed_number_editor(journal, scope, *, ports, observe, guard):
    """New replacement request owns this input; old challenge is history ONLY."""
    phase='eligibility'
    try:
        if type(scope) is not TvActionScope or scope.phase != 'request':
            raise ValueError
        current = journal._jobs.find_one({'_id': dict(scope._bindings)['_id']})
        marker = deepcopy(current.get('tv_mobile_change'))
        expected_keys = {'schema', 'old_mobile_ciphertext', 'old_generation', 'old_request',
            'new_mobile_revision', 'requested_at'}
        if (type(marker) is not dict or set(marker) != expected_keys
                or type(marker['schema']) is not int or marker['schema'] != 1
                or type(marker['old_generation']) is not int
                or marker['old_generation'] + 1 != dict(scope._bindings)['otp_generation']
                or marker['new_mobile_revision'] != _revision(dict(scope._bindings)['mobile_ciphertext'])
                or _utc(marker['requested_at'], bson=True) > _utc(ports.utc_clock())
                or type(current.get('mobile_change_count')) is not int or current['mobile_change_count'] != 1):
            raise ValueError
        parent = TvOtpRequestRef.from_metadata(marker['old_request'])
        old_values = dict(scope._bindings)
        old_values.update(mobile_ciphertext=marker['old_mobile_ciphertext'],
            otp_generation=parent.otp_generation, otp_expiry_requeues=parent.otp_expiry_requeues)
        old = TvActionScope.from_job(old_values)
        if ((parent.action, parent.otp_expiry_requeues) not in {('generate_otp', 0), ('resend_otp', 1)}
                or parent.otp_expiry_requeues != dict(scope._bindings)['otp_expiry_requeues']
                or parent.otp_generation + 1 != marker['old_generation']
                or TvInputJournal._action(old, parent.action) != parent.intent_id):
            raise ValueError
        accepted = journal.request_evidence_for(old, reference=parent)
        if (accepted is None or accepted._device_id != old_values['assigned_device_id']
                or accepted._qualification_id != ports.qualification_id
                or accepted.recorded_at > _utc(marker['requested_at'], bson=True)):
            raise ValueError
        old_mobile = old.read_mobile(ports.decrypt_mobile)
        if old_mobile == scope.read_mobile(ports.decrypt_mobile):
            raise ValueError
        def current_guard():
            decision = guard()
            if decision is not None and decision is not True:
                raise ValueError
            saved = journal._jobs.find_one({'_id': old_values['_id']})
            if (not _same(saved.get('tv_mobile_change'), marker)
                    or type(saved.get('mobile_change_count')) is not int or saved['mobile_change_count'] != 1
                    or saved.get('otp_request_confirmed') is True
                    or journal._intents.find_one({'job_id': old_values['_id'],
                        'cycle_number': old_values['cycle_number'], 'action': 'submit_otp'}) is not None):
                raise ValueError
            return True
        options=dict(observe=observe, remote=ports.remote, guard=current_guard,
            source_session=ports.source_session, source_uuid=ports.source_uuid,
            phone_session=ports.phone_session, context=ports.context, clock=ports.clock,
            freshness_policy=ports.freshness_policy, wait_for_transition=ports.wait_for_navigation_transition,
            refresh_dispatch=ports.prepare_scene_observation is not None)
        cursor = TvNumberNavigator(**options)
        editor = None
        if parent.otp_expiry_requeues == 1:
            # Record validation under the NEW request scope, before any Back
            # or Generate. Activation can distinguish it from an illicit second
            # Resend without keeping old ciphertext or inventing OTP history.
            journal.perform(scope, 'observe_number_replacement', current_guard)
        def restore():
            nonlocal editor,phase
            phase='read_old_challenge'
            value = cursor._read(ports.clock())
            if value.editor.page == 'otp':
                if (value.native != TvLocation()or value.editor.tv_keyboard is not False
                        or value.editor.outcome not in {'otp_sent', 'otp_expired'}
                        or value.editor.focus not in {'input', 'submit', *('keypad:' + str(i) for i in range(11))}):
                    raise ValueError
                phase='leave_old_challenge'
                value = cursor._step(value, 'BACK')
            if(value.native.page,value.native.focus)==('myjio_profile','registered_mobile'):
                # The demonstrated TV build returns OTP -> real Profile,
                # not always to the old draft editor. Reuse ordinary existing
                # Profile navigation: NEW exact Profile read, one OK, then
                # full registered-number/editor continuity. No Home relaunch,
                # extra Back, typing, OTP or activation belongs to this leg.
                phase='open_profile_editor'
                expected=TvNumberNavigator.existing_entry(value)
                navigator=TvNumberNavigator(**options)
                editor=navigator.open(after=ports.clock(),expected_entry=expected)
                current_guard()
                return True
            phase='validate_old_draft_editor'
            if (value.native != TvLocation() or value.editor.page != 'number'
                    or value.editor.focus != 'keypad:0' or value.editor.outcome != 'unknown'
                    or value.editor.tv_keyboard is not False or value.editor.entry_digits != old_mobile):
                raise ValueError
            editor = value
            return True
        journal.perform(scope, 'restore_changed_number_editor', restore)
        current_guard()
        return editor
    except BaseException as error:
        if not isinstance(error, Exception):
            raise
        # Retain a useful bounded diagnosis, never native output, numbers,
        # ciphertext, OTP, raw exception messages or cached screen payloads.
        attributes=BaseException.__dict__['__dict__'].__get__(error)
        code=attributes.get('code')if type(attributes)is dict else None
        allowed={'tv_number_transition_unconfirmed','tv_number_readback_unconfirmed',
            'tv_number_editor_unconfirmed','tv_number_scene_stale','tv_number_scene_unowned',
            'tv_number_unowned','tv_number_action_uncertain','tv_input_scope_lost',
            'tv_input_already_reserved','tv_input_action_uncertain','tv_input_journal_unavailable',
            'tv_async_owner_unavailable','tv_native_scene_unqualified'}
        logging.getLogger(__name__).warning('TV Change Number held phase=%s reason=%s',
            phase,code if type(code)is str and code in allowed else'unavailable')
        raise TvMobileChangeError() from None
