"""Causal reserved Generate OTP; local controller, NOT production dispatch.

Qualified bounded physical ports and current source/STB liveness are mandatory
caller obligations. Remote must invoke before_dispatch after preparation on the
calling thread, immediately before input. No legacy-hook fallback is allowed.
Only explicit exact userIsActive rejection can opt into journaled 10s retries.
No number/OTP verification, resend, recovery replay, customer
prompt, job transition, activation or live-mode enablement happens here.
"""
import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import math
import re
import threading
import time

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator, TvNumberNavigationError
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_freshness import qualified_freshness
from workers.jio_tv_scene import TvScene,PhoneEvidence


class TvRequestError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def require_owner_entry_resume(journal, scope, now, *, inside_request=False):
    """Explicit short-lived owner reconciliation, never automatic ACK/retype.

    Original unknown entry remains UNKNOWN/no-replay. A NEW observation must
    qualify the full target before the original Generate controller can run.
    No pre-existing Generate/Resend may be adopted by this recovery.
    """
    from workers.jio_tv_request_handoff import _utc
    try:
        if (type(journal)is not TvInputJournal or type(scope)is not TvActionScope or scope.phase!='request'
                or journal._jobs.name!='jio_automation_jobs'
                or journal._intents.name!='jio_tv_production_intents' or type(inside_request)is not bool):
            raise ValueError
        journal.require_owned(scope)
        values=dict(scope._bindings)
        row=journal._jobs.find_one({'_id':values['_id']})
        marker=row.get('tv_owner_entry_resume') if type(row)is dict else None
        keys={'schema','case_id','entry_intent_id','scope_revision','approved_at','expires_at',
              'no_retype','request_once','manual_challenge_abandoned'}
        if (type(marker)is not dict or set(marker)!=keys or type(marker['schema'])is not int or marker['schema']!=1
                or type(marker['case_id'])is not str or not re.fullmatch('[a-f0-9]{32}',marker['case_id'])
                or marker['scope_revision']!=scope._revision
                or marker['entry_intent_id']!=journal._action(scope,'enter_mobile')
                or any(marker[key]is not True for key in('no_retype','request_once','manual_challenge_abandoned'))
                or row.get('tv_runtime_blocked')is True or row.get('otp_request_confirmed')is True
                or any(row.get(key)is not None for key in('otp_received_at','myjio_verified_at','completed_at',
                    'tv_otp_request_ref','tv_otp_request_intent_id','tv_activation_step_at'))):
            raise ValueError
        approved=_utc(marker['approved_at'],bson=True);expiry=_utc(marker['expires_at'],bson=True)
        if not approved<=_utc(now)<expiry or not 0<(expiry-approved).total_seconds()<=600:
            raise ValueError
        old=journal._intents.find_one({'_id':marker['entry_intent_id']})
        if (type(old)is not dict or old.get('state')!='unknown_no_replay_closed'
                or old.get('action')!='enter_mobile' or old.get('job_id')!=values['_id']
                or old.get('device_id')!=values['assigned_device_id'] or old.get('replay_authorized')is not False
                or old.get('closure_case')!=marker['case_id']
                or (not inside_request and journal.receipt(scope,'generate_otp')is not None)
                or journal.receipt(scope,'resend_otp')is not None):
            raise ValueError
        return marker
    except Exception:
        raise TvRequestError('tv_request_owner_resume_unconfirmed')from None


@dataclass(frozen=True)
class TvRequestFailure:
    phase:str
    reason:str
    page:str
    focus:str
    outcome:str


class TvOtpRequester:
    def __init__(self, *, journal, scope, decrypt_mobile, observe, remote, guard,
                 source_session, source_uuid, phone_session, context,
                 clock=time.monotonic, utc_clock=lambda: datetime.now(timezone.utc), max_reads=8,freshness_policy=None,
                 wait_for_transition=False,owned_snapshot=None,retry_user_active=False,sleep=time.sleep,
                 refresh_dispatch=False):
        from workers.jio_tv_request_guard_read import TvRequestGuardRead
        if (not isinstance(journal, TvInputJournal) or not isinstance(scope, TvActionScope)
                or scope.phase != "request" or type(max_reads) is not int or not 1 <= max_reads <= 32
                or type(wait_for_transition)is not bool
                or type(refresh_dispatch)is not bool
                or type(retry_user_active)is not bool or not callable(sleep)
                or (retry_user_active and (type(journal)is not TvInputJournal
                    or dict(scope._bindings)['otp_expiry_requeues'] not in {0, 1}))
                or(owned_snapshot is not None and(type(owned_snapshot)is not TvRequestGuardRead
                    or owned_snapshot._journal is not journal))
                or any(not callable(port) for port in (decrypt_mobile, remote, guard, clock, utc_clock))):
            raise TvRequestError("tv_request_config_invalid")
        if retry_user_active and dict(scope._bindings)['otp_expiry_requeues'] == 1:
            try:
                from workers.jio_tv_mobile_change import require_replacement_receipt
                require_replacement_receipt(journal, scope, before=utc_clock())
            except Exception:
                raise TvRequestError('tv_request_config_invalid') from None
        self._journal, self._scope, self._decrypt = journal, scope, decrypt_mobile
        self._remote, self._external_guard, self._clock = remote, guard, clock
        self._utc_clock = utc_clock
        qualified_freshness(freshness_policy,dict(scope._bindings).get('tv_qualification_id'))
        self._freshness_policy=freshness_policy
        self._max_reads = max_reads
        self._owned_snapshot=owned_snapshot
        self._retry_user_active, self._sleep = retry_user_active, sleep
        self._cursor = TvNumberNavigator(observe=observe, remote=remote, wait_for_transition=wait_for_transition,guard=self._owned,
            refresh_dispatch=refresh_dispatch,
            transition_timeout_seconds=30 if wait_for_transition else 10,
            transition_max_reads=8 if wait_for_transition else 4,
            source_session=source_session, source_uuid=source_uuid,
            phone_session=phone_session, context=context, clock=clock,freshness_policy=freshness_policy)
        self._lock = threading.Lock()
        self._held = False
        self._failure=None
        self._last_public=('unknown','unknown','unknown')

    @property
    def last_failure(self):return self._failure

    def _note(self,value):
        editor=value.editor
        allowed=({'number','otp','unknown','success'},
            {'unknown','input','generate','submit','resend',*('keypad:'+str(key)for key in range(11))},
            {'unknown','loading','otp_sent','otp_expired','otp_rejected','same_number','updated','user_active','session_missing'})
        self._last_public=tuple(item if type(item)is str and item in choices else'unknown'
            for item,choices in zip((editor.page,editor.focus,editor.outcome),allowed))
        return value

    def _owned(self):
        check=(self._journal.require_owned if self._owned_snapshot is None else self._owned_snapshot.read)
        if self._owned_snapshot is None:check(self._scope)
        decision = self._external_guard()
        if decision is not None and decision is not True:
            raise TvRequestError("tv_request_unowned")
        check(self._scope)

    def _now(self):
        value = self._clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvRequestError("tv_request_stale")
        return value

    @staticmethod
    def _number(value, target, focus):
        editor = value.editor
        if (value.native != TvLocation()
                or (editor.page, editor.focus, editor.outcome) != ("number", focus, "unknown")
                or editor.entry_digits != target or editor.tv_keyboard is not False):
            raise TvRequestError("tv_request_target_unconfirmed")

    def _step(self, value, key, *, generate=False):
        try:
            if generate and self._retry_user_active:
                # A repeated rejection can look identical. Require a genuinely
                # new post-ACK frame, not a different page or another blind key.
                self._owned()
                if (self._cursor._refresh_dispatch
                        and self._now() - value.phone_before.started_at > self._cursor._max_age):
                    # Entry/focus was qualified before durable reservation.
                    # Fresh ownership IO can age it before we even enter the
                    # prepared adapter. Reacquire ONCE here, before any key,
                    # requiring the identical full field/focus/source state.
                    # The final native callback still checks its own boundary;
                    # no failed/attempted Generate is retried by this read.
                    signature = self._cursor._view_signature(value)
                    fresh = self._note(self._cursor._read(self._now()))
                    if self._cursor._view_signature(fresh) != signature:
                        raise TvRequestError('tv_request_target_unconfirmed')
                    value = fresh
                self._cursor._recent(value)
                completed = self._cursor._dispatch(value, self._remote, key)
                return self._note(self._cursor._read(completed))
            return self._note(self._cursor._step(value,key))
        except BaseException as error:
            # perform() deliberately hides arbitrary executor exceptions. Keep
            # the first finite controller reason BEFORE that durable boundary,
            # without exception text, private digits, or dynamic properties.
            code=BaseException.__dict__['__dict__'].__get__(error).get('code')
            allowed={'tv_number_scene_stale','tv_number_scene_unowned','tv_number_unowned',
                'tv_number_transition_unconfirmed','tv_number_action_uncertain',
                'tv_input_scope_lost','tv_native_ports_unqualified','tv_prepared_phone_tap_held',
                'tv_request_flow_scope_lost','tv_request_flow_customer_timeout'}
            if self._failure is None:
                self._failure=TvRequestFailure('Generate_transition'if key=='OK'else'Generate_focus',
                    code if type(code)is str and code in allowed else'unavailable',*self._last_public)
            if isinstance(error,TvNumberNavigationError)and error.code=='tv_number_action_uncertain':
                raise TvRequestError('tv_request_action_uncertain')from None
            raise

    def _require_private_observed_entry(self):
        """An explicit private no-input observation is not a typing ACK.

        Public/customer requests retain their original clear/type receipts.
        This opt-in only continues an unsent, independently observed private
        draft under its current scope. Generate remains journaled once and
        the ordinary fresh full-number/source/focus/dispatch checks still run.
        """
        from workers.jio_tv_private_dispatch import PRIVATE_JOBS, PRIVATE_INTENTS
        journal = self._journal
        if (type(journal) is not TvInputJournal or journal._jobs.name != PRIVATE_JOBS
                or journal._intents.name != PRIVATE_INTENTS
                or journal._jobs.database != journal._intents.database
                or journal._jobs.database != journal._leases.database):
            raise TvRequestError('tv_request_entry_unconfirmed')
        values = dict(self._scope._bindings)
        row = journal._jobs.find_one({'_id': values['_id']})
        if (not isinstance(row, dict) or row.get('private_owner_test_only') is not True
                or row.get('tv_private_case_id') != row['_id']
                or row.get('state') != 'ready_request_otp'
                or type(row.get('otp_generation')) is not int or row['otp_generation'] != 0
                or row.get('otp_expiry_requeues', 0) != 0
                or row.get('otp_request_confirmed') is True
                or any(row.get(key) is not None for key in (
                    'otp_ciphertext', 'otp_received_at', 'myjio_verified_at', 'completed_at',
                    'tv_otp_request_ref', 'tv_otp_request_intent_id', 'tv_activation_step_at'))):
            raise TvRequestError('tv_request_entry_unconfirmed')
        journal.require_owned(self._scope)
        journal.require_device_lane_clear(values['assigned_device_id'])
        receipt = journal.receipt(self._scope, 'observe_private_number_entry')
        if (receipt is None or receipt.state != 'transport_acked'
                or journal.receipt(self._scope, 'generate_otp') is not None
                or journal.receipt(self._scope, 'resend_otp') is not None):
            raise TvRequestError('tv_request_entry_unconfirmed')

    def request(self, *, after, focused_entry=None, observed_private_entry=False, observed_owner_entry=False):
        if not self._lock.acquire(blocking=False):
            raise TvRequestError("tv_request_busy")
        stage='entry_checks'
        try:
            if self._held:
                raise TvRequestError("tv_request_held")
            if (type(observed_private_entry)is not bool or type(observed_owner_entry)is not bool
                    or observed_private_entry and observed_owner_entry
                    or (observed_private_entry or observed_owner_entry)and focused_entry is None):
                raise TvRequestError('tv_request_entry_unconfirmed')
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise TvRequestError("tv_request_stale")
            self._owned()
            if observed_private_entry:
                self._require_private_observed_entry()
            elif observed_owner_entry:
                require_owner_entry_resume(self._journal,self._scope,self._utc_clock())
                self._journal.require_device_lane_clear(dict(self._scope._bindings)['assigned_device_id'])
                receipt=self._journal.receipt(self._scope,'observe_owner_number_entry')
                if receipt is None or receipt.state!='transport_acked':
                    raise TvRequestError('tv_request_owner_resume_unconfirmed')
            else:
                for action in ("clear_mobile", "enter_mobile"):
                    receipt = self._journal.receipt(self._scope, action)
                    if receipt is None or receipt.state != "transport_acked":
                        raise TvRequestError("tv_request_entry_unconfirmed")
            target = self._scope.read_mobile(self._decrypt)
            if focused_entry is None:
                value=self._note(self._cursor._read(after))
                position=10 if target[-1]=='0'else int(target[-1])
                self._number(value,target,f'keypad:{position}')
            else:
                # Only the result of the same already-ACKed entry is wired
                # here: its original focus/number, time and source, not an
                # independent view captured before typing.
                if(type(focused_entry)is not TvScene or type(focused_entry.phone_before)is not PhoneEvidence
                        or focused_entry.observed_at!=after
                        or focused_entry.source_session!=self._cursor._source_session
                        or focused_entry.source_uuid!=self._cursor._source_uuid
                        or focused_entry.context!=self._cursor._context
                        or focused_entry.phone_before.source_session!=self._cursor._phone_session
                        or type(focused_entry.phone_before.started_at)not in(int,float)
                        or not math.isfinite(focused_entry.phone_before.started_at)
                        or not focused_entry.phone_before.started_at<after):
                    raise TvRequestError('tv_request_target_unconfirmed')
                self._number(focused_entry,target,'generate')
            accepted = None
            same_number=False
            observed_at = None
            retry_started = self._now()

            def observation_utc(scene):
                now, utc_now = self._now(), self._utc_clock()
                if (not isinstance(utc_now, datetime) or utc_now.tzinfo is None
                        or utc_now.utcoffset() is None or now < scene.observed_at):
                    raise TvRequestError('tv_request_stale')
                return utc_now.astimezone(timezone.utc) - timedelta(seconds=now - scene.observed_at)

            def retry_ready(scene):
                if (scene.native != TvLocation() or scene.editor.page != 'number'
                        or scene.editor.focus != 'generate'
                        or scene.editor.outcome not in {'unknown', 'user_active'}
                        or scene.editor.entry_digits != target or scene.editor.tv_keyboard is not False):
                    raise TvRequestError('tv_request_target_unconfirmed')

            def wait_retry(rejection, retry):
                self._cursor._recent(rejection)
                def before_record():
                    self._owned()
                    self._cursor._recent(rejection)
                retry.reject(observation_utc(rejection), before_record=before_record)
                wait_started = self._now()
                for _ in range(100):
                    self._owned()
                    now = self._now()
                    if now < wait_started or now - retry_started >= 900:
                        raise TvRequestError('tv_request_temporary_limit')
                    remaining = 10 - (now - wait_started)
                    if remaining <= 0:
                        break
                    self._sleep(min(1, remaining))
                else:
                    raise TvRequestError('tv_request_temporary_limit')
                # Old toast may have disappeared; read the same target/focus
                # again, preserving source/keyboard/whole-scene freshness.
                ready = self._note(self._cursor._read(self._now()))
                retry_ready(ready)
                retry.reserve()
                return ready

            def generate():
                nonlocal accepted, observed_at,stage,same_number
                stage='Generate_focus'
                if focused_entry is None:
                    ready=self._step(value,'DOWN')
                else:
                    self._owned()
                    now=self._now()
                    if now<after:raise TvRequestError('tv_request_stale')
                    # Do not age/re-read the scene just to move focus again.
                    # If reservation/guard took too long, acquire a new scene
                    # after that IO and require the SAME exact target/focus.
                    if now-focused_entry.phone_before.started_at>self._cursor._max_age:
                        ready=self._note(self._cursor._read(now))
                    else:
                        ready=self._note(self._cursor._accept(focused_entry,focused_entry.phone_before.started_at))
                self._number(ready, target, "generate")
                stage='Generate_transition'
                following = self._step(ready, "OK", generate=True)
                from workers.jio_tv_temporary_retry import TvTemporaryRetry
                retry = TvTemporaryRetry(self._journal, self._scope) if self._retry_user_active else None
                stage='acceptance'
                loading_reads = 0
                while True:
                    if following.native != TvLocation():
                        raise TvRequestError("tv_request_acceptance_unconfirmed")
                    editor = following.editor
                    if editor.page == 'number' and editor.outcome == 'session_missing':
                        # A specific provider failure is not an OTP receipt.
                        # Preserve its fixed diagnostic across the journal's
                        # uncertain-action wrapper, without replaying Generate.
                        from workers.jio_tv_verify import TvVerifyFailure
                        self._failure = TvRequestFailure('Generate_outcome',
                            'tv_request_session_missing', *self._last_public)
                        error = TvRequestError('tv_request_session_missing')
                        error.tv_verify_diagnostic = TvVerifyFailure(
                            'generate_outcome', 'tv_request_session_missing')
                        raise error
                    if (editor.page,editor.focus,editor.outcome,editor.entry_digits,editor.tv_keyboard)==(
                            'number','generate','same_number',target,False):
                        accepted=following;observed_at=observation_utc(following);same_number=True
                        return True
                    if editor.outcome == 'user_active' and retry is not None:
                        retry_ready(following)
                        stage = 'temporary_user_active'
                        ready = wait_retry(following, retry)
                        following = self._step(ready, 'OK', generate=True)
                        loading_reads = 0
                        stage = 'acceptance'
                        continue
                    if editor == TvReadout(outcome="loading"):
                        loading_reads += 1
                        if loading_reads >= self._max_reads:
                            raise TvRequestError("tv_request_loading")
                        following = self._note(self._cursor._read(self._now()))
                        continue
                    if (retry is not None and editor.page == 'number'
                            and editor.focus == 'generate' and editor.outcome == 'unknown'):
                        # Slow provider transition is WAIT-ONLY, never itself
                        # evidence of rejection or permission for another OK.
                        retry_ready(following)
                        loading_reads += 1
                        if loading_reads >= self._max_reads:
                            raise TvRequestError('tv_request_acceptance_unconfirmed')
                        following = self._note(self._cursor._read(self._now()))
                        continue
                    if ((editor.page, editor.focus, editor.outcome) != ("otp", "input", "otp_sent")
                            or editor.entry_digits != "" or editor.tv_keyboard is not False):
                        raise TvRequestError("tv_request_acceptance_unconfirmed")
                    accepted = following
                    # Project the actual completed observation, not a later DB
                    # write, into UTC. Monotonic freshness remains authoritative.
                    observed_at = observation_utc(accepted)
                    return True
                raise TvRequestError("tv_request_acceptance_unconfirmed")

            self._journal.perform(self._scope, "generate_otp", generate)
            # Confirmation itself performs fresh journal ownership IO, then
            # invokes before_confirm's full current guard + original-scene
            # check immediately BEFORE its CAS. Repeating those checks here
            # only ages the SAME causal observation before that mandatory
            # final boundary. Keep original timestamps/limits; never rerequest.
            stage='confirmation'
            def before_confirm():
                self._owned()
                self._cursor._recent(accepted)
                return True

            if same_number:
                from workers.jio_tv_same_number import record_rejection
                return record_rejection(self._journal,self._scope,observed_at=observed_at,
                    before_confirm=before_confirm,policy=self._freshness_policy)

            result = self._journal.confirm_otp_request(self._scope,
                observed_at=observed_at, before_confirm=before_confirm,
                freshness_policy=self._freshness_policy)
            self._owned()
            # The original observation was checked immediately BEFORE its
            # durable confirmation. A slow successful ACK cannot make that
            # historical fact disappear. Keep CURRENT authority, not the age
            # of an old picture: this receipt grants no next input/prompt.
            return result
        except BaseException as error:
            code=BaseException.__dict__['__dict__'].__get__(error).get('code')
            allowed={'tv_request_acceptance_unconfirmed','tv_request_target_unconfirmed','tv_request_action_uncertain',
                'tv_request_loading','tv_request_stale','tv_request_temporary_limit','tv_input_action_uncertain','tv_input_scope_lost',
                'tv_input_provider_receipt_unavailable',
                'tv_number_transition_unconfirmed','tv_number_scene_stale'}
            if self._failure is None:
                self._failure=TvRequestFailure(stage,code if type(code)is str and code in allowed else'unavailable',*self._last_public)
            if not isinstance(error,Exception)or isinstance(error,(TvRequestError,TvNumberNavigationError,TvJournalError)):raise
            raise TvRequestError('tv_request_unavailable')from None
        finally:
            self._held = True
            self._lock.release()
