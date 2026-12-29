"""One-shot causal Submit and Profile readback; NOT a production backend.

Qualified bounded observation/input ports retain the device fence through all
uncertain execution. Remote MUST invoke before_dispatch after preparation and
immediately before input. No resend, Apps return, job mutation or live wiring.
"""
import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import math
import threading
import time

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor, TvNumberNavigationError
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_freshness import qualified_freshness
from workers.jio_tv_verify_guard_read import TvVerifyGuardRead


class TvVerifyError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvVerifyFailure:
    """Fixed labels only; never exception messages, OCR, numbers or OTPs."""
    phase: str
    reason: str


_FAILURE_PHASES=frozenset({'ownership','entry_receipts','entry_read','submit_focus','submit_press',
    'submit_outcome','success_confirm','profile_read','journal_ack','provider_commit',
    'open_keypad','clear_enter_otp','verified_checkpoint','return_apps','verify_flow','runtime','generate_outcome',
    'number_entry_eligibility','number_entry_clear','number_entry_empty_read','number_entry_final_guard',
    'number_entry_dispatch','number_entry_readback','number_entry_match','number_entry_commit',
    'phone_pair_open','phone_pair_authorization','phone_pair_warmup_boundary','paired_scene',
    'phone_pair_drain','final_scene_guard','whole_scene_age','phone_controls_binding','read_authorization_finish',
    'phone_eligibility','phone_controls_read','final_phone_guard','whole_phone_age',
    'cleanup_readback','typing_eligibility','typing_initial_context','typing_monkey_probe','typing_limiter_probe',
    'typing_directory','typing_upload','typing_permissions','typing_uploaded_context','typing_boundary_prepare',
    'typing_controller_guard','typing_boundary_confirm','typing_native_guard','typing_native_execution',
    'typing_post_context','typing_file_cleanup',
    *('phone_tap_'+name for name in ('local_eligibility','callback_shape','initial_scene',
        'ownership_guard','controller_final','post_controller_scene','command_construction',
        'dispatch_scene','dispatch_clock','native_command','exact_ACK','original_ACK_deadline'))})
_FAILURE_CODES=frozenset({'tv_number_scene_stale','tv_number_scene_unowned','tv_number_unowned',
    'tv_number_transition_unconfirmed','tv_number_action_uncertain','tv_input_scope_lost',
    'tv_input_journal_unavailable','tv_input_action_uncertain','tv_input_already_reserved',
    'tv_input_challenge_unconfirmed','tv_input_provider_receipt_unavailable',
    'tv_native_ports_unqualified','tv_prepared_phone_tap_held','tv_prepared_phone_tap_ACK_stale',
    'tv_prepared_phone_tap_ACK_uncertain','tv_phone_adb_timeout','tv_phone_adb_unavailable','tv_phone_adb_command_failed',
    'tv_scene_stale','tv_scene_unknown','tv_scene_phone_changed','tv_scene_read_bracket_held',
    'tv_verify_code_unconfirmed','tv_verify_result_unconfirmed','tv_verify_success_focus_unconfirmed',
    'tv_verify_profile_unconfirmed','tv_verify_entry_unconfirmed','tv_verify_unowned',
    'tv_verify_old_rejection_visible','tv_otp_attempts_exceeded','tv_verify_stale',
    'tv_verify_action_uncertain','tv_verify_flow_scope_lost','tv_verify_flow_challenge_unconfirmed',
    'tv_verify_flow_customer_timeout','tv_verify_flow_recovery_required','tv_runtime_scope_lost',
    'tv_request_session_missing',
    'tv_number_entry_unconfirmed','tv_number_entry_input_uncertain','tv_number_entry_unowned',
    'tv_number_entry_stale','tv_number_entry_invalid','tv_number_entry_unavailable',
    'tv_input_invalid','tv_input_blocked','tv_input_unavailable','tv_input_uncertain','tv_input_cleanup_pending',
    'tv_warm_phone_open_timeout','tv_warm_phone_greeting_eof','tv_warm_phone_greeting_invalid',
    'tv_warm_phone_open_unowned','tv_warm_phone_spawn_failed','tv_warm_phone_open_failed',
    'tv_request_owner_resume_unconfirmed','tv_request_target_unconfirmed','tv_request_entry_unconfirmed',
    'tv_three_phase_held','tv_three_phase_authority','tv_three_phase_read_failed','tv_three_phase_wire_invalid',
    'tv_three_phase_state_changed','tv_three_phase_image_invalid','tv_three_phase_exit_unproved',
    'tv_three_phase_controls_unqualified','tv_three_phase_deadline','tv_three_phase_unqualified',
    'tv_three_phase_native_failed','tv_native_scene_unqualified','tv_ocr_timeout','tv_ocr_process_failed',
    'tv_cleanup_attempt_unresolved','tv_cleanup_editor_unconfirmed','tv_cleanup_scope_lost',
    'tv_cleanup_stale','tv_cleanup_write_uncertain','tv_cleanup_held',
    'tv_input_adb_timeout','tv_input_adb_command_failed','tv_input_phone_context_unconfirmed',
    'obs_frame_timeout','obs_transport_unavailable','obs_request_failed','obs_source_changed',
    'obs_source_unqualified','obs_source_inactive','obs_route_changed','obs_protocol_invalid'})


def verify_failure(error,phase='runtime'):
    """Preserve a safe inner reason across from-None wrappers, no property access."""
    phase=phase if type(phase)is str and phase in _FAILURE_PHASES else'runtime'
    seen=set();reason='unavailable'
    for _ in range(12):
        if not isinstance(error,BaseException)or id(error)in seen:break
        seen.add(id(error))
        fields=BaseException.__dict__['__dict__'].__get__(error)
        saved=fields.get('tv_verify_diagnostic')
        if (type(saved)is TvVerifyFailure and type(saved.phase)is str and saved.phase in _FAILURE_PHASES
                and type(saved.reason)is str and saved.reason in _FAILURE_CODES|{'unavailable'}):return saved
        code=fields.get('code')
        if type(code)is str and code in _FAILURE_CODES:reason=code
        error=BaseException.__dict__['__context__'].__get__(error)
    return TvVerifyFailure(phase,reason)


class TvOtpVerifier:
    def __init__(self, *, journal, scope, decrypt_otp, decrypt_mobile, observe, remote, guard,
                 source_session, source_uuid, phone_session, context, clock=time.monotonic,
                 utc_clock=lambda: datetime.now(timezone.utc), max_reads=8, request_ref=None,freshness_policy=None,
                 owned_snapshot=None,refresh_dispatch=False):
        if (not isinstance(journal, TvInputJournal) or not isinstance(scope, TvActionScope)
                or scope.phase != "verify" or type(max_reads) is not int or not 1 <= max_reads <= 32
                or type(refresh_dispatch)is not bool
                or (request_ref is not None and not isinstance(request_ref, TvOtpRequestRef))
                or any(not callable(port) for port in (decrypt_otp, decrypt_mobile, remote, guard, clock, utc_clock))):
            raise TvVerifyError("tv_verify_config_invalid")
        if owned_snapshot is not None and(type(owned_snapshot)is not TvVerifyGuardRead
                or owned_snapshot._journal is not journal or type(request_ref)is not TvOtpRequestRef
                or request_ref.action!='generate_otp' or request_ref.otp_expiry_requeues!=0
                or dict(scope._bindings)['otp_expiry_requeues']!=0):
            # The optional reader only qualifies an original Generate parent.
            # Never silently fall back/adopt a Resend or another journal.
            raise TvVerifyError('tv_verify_config_invalid')
        try:
            if request_ref is not None:
                TvOtpRequestRef.from_metadata(request_ref.to_metadata())
        except Exception:
            raise TvVerifyError("tv_verify_config_invalid") from None
        self._journal, self._scope = journal, scope
        self._request_ref = request_ref
        self._owned_snapshot=owned_snapshot
        self._decrypt_otp, self._decrypt_mobile = decrypt_otp, decrypt_mobile
        self._remote, self._guard, self._clock, self._utc_clock = remote, guard, clock, utc_clock
        self._max_reads, self._held, self._lock = max_reads, False, threading.Lock()
        qualified_freshness(freshness_policy,dict(scope._bindings).get('tv_qualification_id'))
        self._freshness_policy = freshness_policy
        self._refresh_dispatch=refresh_dispatch
        self._failure=None;self._phase='ownership'
        self._cursor = TvSceneCursor(observe=observe, guard=self._owned,
            source_session=source_session, source_uuid=source_uuid, phone_session=phone_session,
            context=context, clock=clock,freshness_policy=freshness_policy,refresh_dispatch=refresh_dispatch)

    @property
    def last_failure(self):return self._failure

    def _owned(self):
        if self._owned_snapshot is not None:
            decision=self._guard()
            if decision is not None and decision is not True:
                raise TvVerifyError('tv_verify_unowned')
            # Same opt-in typed reader already used by the flow/keypad. Every
            # callback performs a NEW bounded job/lease/accepted-parent query
            # AFTER external authorization, never cached eligibility. Final
            # scene freshness and native/journal/confirmation guards remain.
            self._owned_snapshot.read(self._scope,request_ref=self._request_ref)
            return
        self._journal.require_owned(self._scope, confirmed_otp=True)
        decision = self._guard()
        if decision is not None and decision is not True:
            raise TvVerifyError("tv_verify_unowned")
        if self._request_ref is None:
            self._journal.require_owned(self._scope, confirmed_otp=True)
        else:
            self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)

    def _now(self):
        value = self._clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvVerifyError("tv_verify_stale")
        return value

    @staticmethod
    def _otp(value, code, focus, outcomes):
        editor = value.editor
        if editor.page=='otp' and editor.outcome=='otp_attempts_exceeded':
            raise TvVerifyError('tv_otp_attempts_exceeded')
        if (value.native != TvLocation() or (editor.page, editor.focus) != ("otp", focus)
                or editor.entry_digits != code or editor.tv_keyboard is not False
                or editor.outcome not in outcomes):
            raise TvVerifyError("tv_verify_code_unconfirmed")

    def _step(self, value, key):
        if self._refresh_dispatch:
            # Reuse the original cursor's one-shot pre-input refresh. A slow
            # prepared adapter may age a previously accepted screen; acquire
            # ONE genuinely new identical view before the first key, never
            # redate a frame or repeat a possibly dispatched Submit.
            try:
                self._owned()
                completed=self._cursor._dispatch(value,self._remote,key)
                return self._cursor._read(completed)
            except BaseException as error:
                if self._failure is None:self._failure=verify_failure(error,self._phase)
                raise
        active,called,invalid=True,False,False
        owner_thread=threading.current_thread()
        def before_dispatch():
            nonlocal called,invalid
            if not active or called or invalid or threading.current_thread()is not owner_thread:
                invalid=True
                raise TvVerifyError("tv_verify_action_uncertain")
            called=True
            try:
                self._owned()
                self._cursor._recent(value)
                if not active or invalid or threading.current_thread()is not owner_thread:
                    raise TvVerifyError("tv_verify_action_uncertain")
            except BaseException:
                invalid=True
                raise
            return True
        self._owned()
        self._cursor._recent(value)
        try:
            acknowledged = self._remote(key, before_dispatch=before_dispatch)
            if invalid or not called or (acknowledged is not None and acknowledged is not True):
                raise ValueError
            completed = self._now()
            if completed < value.observed_at:
                raise ValueError
        except asyncio.CancelledError:
            raise
        except Exception:
            raise TvVerifyError("tv_verify_action_uncertain") from None
        finally:
            active=False
        return self._cursor._read(completed)

    def _result(self, value, code, mobile):
        for index in range(self._max_reads):
            if value.native != TvLocation():
                raise TvVerifyError("tv_verify_result_unconfirmed")
            editor = value.editor
            if editor == TvReadout(outcome="loading"):
                pass
            elif editor.page == "success":
                if editor != TvReadout(page="success", focus="confirm", outcome="updated", tv_keyboard=False):
                    raise TvVerifyError("tv_verify_success_focus_unconfirmed")
                self._phase='success_confirm'
                profile = self._step(value, "OK")
                self._phase='profile_read'
                # A popup alone never proves the intended number was updated.
                if (profile.editor not in {TvReadout(), TvReadout(tv_keyboard=False)} or profile.native != TvLocation(
                        page="myjio_profile", focus="registered_mobile", registered_mobile=mobile)):
                    raise TvVerifyError("tv_verify_profile_unconfirmed")
                return profile, "number_verified"
            elif editor.page == "otp" and editor.outcome == "otp_attempts_exceeded":
                # ONLY this fresh post-Submit read can be a causal negative
                # fact. A lockout seen before Submit still stops in _otp();
                # it cannot invent an attempted input or a provider receipt.
                if (editor.focus != "submit" or editor.entry_digits != code
                        or editor.tv_keyboard is not False):
                    raise TvVerifyError("tv_verify_code_unconfirmed")
                return value, "otp_attempts_exceeded"
            else:
                self._otp(value, code, "submit", {"otp_sent", "otp_rejected", "otp_expired"})
                if editor.outcome != "otp_sent":
                    return value, editor.outcome
            if index + 1 < self._max_reads:
                value = self._cursor._read(self._now())
        raise TvVerifyError("tv_verify_result_unconfirmed")

    def verify(self, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvVerifyError("tv_verify_busy")
        try:
            if self._held:
                raise TvVerifyError("tv_verify_held")
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise TvVerifyError("tv_verify_stale")
            self._phase='ownership';self._owned()
            if self._request_ref is None:
                self._journal.require_otp_challenge(self._scope)
            else:
                self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)
            self._phase='entry_receipts'
            for action in ("clear_otp", "enter_otp"):
                receipt = self._journal.receipt(self._scope, action)
                if receipt is None or receipt.state != "transport_acked":
                    raise TvVerifyError("tv_verify_entry_unconfirmed")
            code = self._scope.read_otp(self._decrypt_otp)
            mobile = self._scope.read_mobile(self._decrypt_mobile)
            position = 10 if code[-1] == "0" else int(code[-1])
            self._phase='entry_read';value = self._cursor._read(after)
            for index in range(self._max_reads):
                self._otp(value, code, f"keypad:{position}", {"otp_sent", "otp_rejected"})
                if value.editor.outcome == "otp_sent":
                    break
                if index + 1 == self._max_reads:
                    raise TvVerifyError("tv_verify_old_rejection_visible")
                value = self._cursor._read(self._now())

            accepted = outcome = observed_at = None
            def submit():
                nonlocal accepted, outcome, observed_at
                self._phase='submit_focus';ready = self._step(value, "DOWN")
                self._otp(ready, code, "submit", {"otp_sent"})
                self._phase='submit_press';following=self._step(ready, "OK")
                self._phase='submit_outcome';accepted,outcome=self._result(following,code,mobile)
                now, utc = self._now(), self._utc_clock()
                if (not isinstance(utc, datetime) or utc.tzinfo is None
                        or utc.utcoffset() is None or now < accepted.observed_at):
                    raise TvVerifyError("tv_verify_stale")
                observed_at = utc.astimezone(timezone.utc) - timedelta(seconds=now - accepted.observed_at)
                return True

            self._phase='journal_ack'
            self._journal.perform(self._scope, "submit_otp", submit, parent_request=self._request_ref)
            self._phase='provider_commit'
            def before_confirm():
                self._owned()
                self._cursor._recent(accepted)
            before_confirm()
            receipt = self._journal.confirm_otp_submit(self._scope, outcome=outcome,
                observed_at=observed_at, before_confirm=before_confirm,
                freshness_policy=self._freshness_policy)
            # Before-CAS source/scene checks remain above and inside the
            # journal. After an acknowledged write, return its ORIGINAL fact
            # under current ownership; do not require the old picture again.
            # Apps return/next input still needs its own new qualified scene.
            self._owned()
            return receipt
        except asyncio.CancelledError:
            raise
        except (TvVerifyError, TvNumberNavigationError, TvJournalError) as error:
            if self._failure is None:self._failure=verify_failure(error,self._phase)
            error.tv_verify_diagnostic=self._failure
            raise
        except Exception as error:
            if self._failure is None:self._failure=verify_failure(error,self._phase)
            held=TvVerifyError("tv_verify_unavailable");held.tv_verify_diagnostic=self._failure
            raise held from None
        finally:
            self._held = True
            self._lock.release()
