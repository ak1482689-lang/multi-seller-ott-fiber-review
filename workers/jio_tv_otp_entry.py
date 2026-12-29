"""Journaled OTP-field replacement; NOT Submit, recovery or a live backend.

Starts only at already qualified OTP/Delete with both keyboards hidden. The
caller supplies qualified bounded physical/scene ports and retains the device
fence through uncertain execution. No Resend, job transition or success claim.
"""
import asyncio
import math
import re
import threading
import time

from workers.jio_tv_input import InputReceipt, TvKeyTransport, compile_key_batch, TvPreparedTypingDispatch
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_keypad import plan_clear, plan_digits
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor, TvNumberNavigationError
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_freshness import qualified_freshness, scene_freshness
from workers.jio_tv_verify_guard_read import TvVerifyGuardRead


class TvOtpEntryError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


class TvOtpEntry:
    def __init__(self, *, journal, scope, decrypt_otp, transport, points, observe,
                 guard, source_session, source_uuid, phone_session, context,
                 clock=time.monotonic, request_ref=None,freshness_policy=None,owned_snapshot=None):
        if (not isinstance(journal, TvInputJournal) or not isinstance(scope, TvActionScope)
                or scope.phase != "verify" or not isinstance(transport, TvKeyTransport)
                or (request_ref is not None and not isinstance(request_ref, TvOtpRequestRef))
                or (owned_snapshot is not None and(type(owned_snapshot)is not TvVerifyGuardRead
                    or owned_snapshot._journal is not journal or not owned_snapshot._same()
                    or type(request_ref)is not TvOtpRequestRef or request_ref.action!='generate_otp'
                    or request_ref.otp_expiry_requeues!=0 or dict(scope._bindings)['otp_expiry_requeues']!=0))
                or any(not callable(port) for port in (decrypt_otp, guard, clock))):
            raise TvOtpEntryError("tv_otp_entry_config_invalid")
        try:
            compile_key_batch(("OK",), points)
            if request_ref is not None:
                TvOtpRequestRef.from_metadata(request_ref.to_metadata())
        except Exception:
            raise TvOtpEntryError("tv_otp_entry_config_invalid") from None
        self._journal, self._scope, self._decrypt = journal, scope, decrypt_otp
        self._request_ref = request_ref
        self._owned_snapshot=owned_snapshot
        self._transport, self._points = transport, {key: tuple(point) for key, point in points.items()}
        self._external_guard, self._clock = guard, clock
        qualified_freshness(freshness_policy,dict(scope._bindings).get('tv_qualification_id'))
        self._cursor = TvSceneCursor(observe=observe, guard=self._owned,
            source_session=source_session, source_uuid=source_uuid, phone_session=phone_session,
            context=context, clock=clock,freshness_policy=freshness_policy)
        self._lock = threading.Lock()
        self._held = False

    def _owned(self):
        if self._owned_snapshot is not None:
            if self._owned_snapshot.check_flow_guard(self._scope,self._external_guard,request_ref=self._request_ref):
                return
            decision=self._external_guard()
            if decision is not None and decision is not True:
                raise TvOtpEntryError('tv_otp_entry_unowned')
            # Same qualified fresh job/lease/challenge query as the flow and
            # keypad, AFTER external checks, on every callback. No cache.
            self._owned_snapshot.read(self._scope,request_ref=self._request_ref)
            return
        self._journal.require_owned(self._scope, confirmed_otp=True)
        decision = self._external_guard()
        if decision is not None and decision is not True:
            raise TvOtpEntryError("tv_otp_entry_unowned")
        if self._request_ref is None:
            self._journal.require_owned(self._scope, confirmed_otp=True)
        else:
            self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)

    def _now(self):
        value = self._clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvOtpEntryError("tv_otp_entry_stale")
        return value

    @staticmethod
    def _expect(value, digits, position):
        editor = value.editor
        if editor.page=='otp' and editor.outcome=='otp_attempts_exceeded':
            raise TvOtpEntryError('tv_otp_attempts_exceeded')
        if (value.native != TvLocation() or editor.page != "otp"
                or editor.focus != f"keypad:{position}"
                or editor.outcome not in {"otp_sent", "otp_rejected"}
                or editor.tv_keyboard is not False or editor.entry_digits != digits):
            raise TvOtpEntryError("tv_otp_entry_unconfirmed")

    def _batch(self, value, plan, wanted,*,typing=False):
        dispatch_value = None
        def before_dispatch():
            nonlocal dispatch_value
            if dispatch_value is not None:
                raise TvOtpEntryError("tv_otp_entry_input_uncertain")
            self._owned()
            now = self._now()
            following = value
            if (plan.keys and now >= value.observed_at
                    and now - value.phone_before.started_at > self._cursor._max_age):
                # Keep fresh observations fast. If preparation expired one,
                # acquire NEW exact field/focus/outcome proof, not a new label
                # on old pixels. Its original whole paired2s limit is unchanged.
                following = self._cursor._read(now)
                self._expect(following, value.editor.entry_digits,
                             int(value.editor.focus.split(":", 1)[1]))
                if following.editor.outcome != value.editor.outcome:
                    raise TvOtpEntryError("tv_otp_entry_unconfirmed")
            self._cursor._recent(following)
            dispatch_value = following
        if plan.keys:
            send=self._transport.send_typing if typing else self._transport.send
            # Same sealed preparation/one-shot scene/local confirmation path
            # as number entry; no slow native ownership IO AFTER fresh pixels.
            dispatch=TvPreparedTypingDispatch(self,before_dispatch) if typing else before_dispatch
            result = send(plan.keys, self._points, before_dispatch=dispatch)
            if (dispatch_value is None or not isinstance(result, InputReceipt) or result.acknowledged is not True
                    or type(result.tap_count) is not int or result.tap_count != len(plan.keys)
                    or type(result.completed_at) not in {int, float} or not math.isfinite(result.completed_at)
                    or not dispatch_value.observed_at <= result.completed_at <= self._now()):
                raise TvOtpEntryError("tv_otp_entry_input_uncertain")
            after = result.completed_at
        else:
            # Empty is an observed field, not permission to invent a clear ACK.
            before_dispatch()
            after = self._now()
        following = (self._cursor._read_confirmation(after) if self._owned_snapshot is not None
                     else self._cursor._read(after))
        self._expect(following, wanted, plan.final_position)
        return following

    def replace(self, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvOtpEntryError("tv_otp_entry_busy")
        try:
            if self._held:
                raise TvOtpEntryError("tv_otp_entry_held")
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise TvOtpEntryError("tv_otp_entry_stale")
            self._owned()
            # The typed snapshot above has JUST validated this exact accepted
            # parent, current job and lease. Do not serially fetch them again;
            # every subsequent scene/dispatch callback obtains a NEW snapshot.
            if self._owned_snapshot is None:
                if self._request_ref is None:self._journal.require_otp_challenge(self._scope)
                else:self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)
            target = self._scope.read_otp(self._decrypt)
            value = self._cursor._read(after)
            old = value.editor.entry_digits
            if not isinstance(old, str) or re.fullmatch(r"(?:[0-9]{6})?", old) is None:
                raise TvOtpEntryError("tv_otp_entry_unconfirmed")
            self._expect(value, old, 0)
            prepared_blank=old=='' and self._owned_snapshot is not None
            def clear():
                if prepared_blank:
                    # The current empty scene needs no physical Delete and
                    # no second empty read for this durable NO-OP. It grants
                    # no input: typing obtains its own fresh scene below.
                    self._owned()
                else:self._batch(value, plan_clear(0, len(old)), "")
                return True
            self._journal.perform(self._scope, "clear_otp", clear)
            empty = None if prepared_blank else self._cursor._read(self._now())
            if not prepared_blank:self._expect(empty, "", 0)
            final = None
            def enter():
                nonlocal final
                start=empty
                if prepared_blank:
                    # After reservation, not an old pre-clear observation.
                    # The transport's final callback still requalifies a
                    # time-expired exact scene BEFORE any possible input.
                    start=self._cursor._read_confirmation(self._now())
                    self._expect(start,"",0)
                final = self._batch(start, plan_digits(target), target,typing=True)
                return True
            self._journal.perform(self._scope, "enter_otp", enter)
            self._owned()
            if self._owned_snapshot is None:self._cursor._recent(final)
            else:
                # Original post-ACK field evidence only, NEVER authority for
                # another key. Submit keeps its independent fresh gate/read.
                scene_freshness(final,self._cursor._freshness_policy,self._cursor._freshness_seal)
                if self._now()<final.observed_at:raise TvOtpEntryError('tv_otp_entry_stale')
            return final
        except asyncio.CancelledError:
            raise
        except (TvOtpEntryError, TvNumberNavigationError, TvJournalError):
            raise
        except Exception:
            raise TvOtpEntryError("tv_otp_entry_unavailable") from None
        finally:
            self._held = True
            self._lock.release()
