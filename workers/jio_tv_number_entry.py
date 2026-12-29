"""Journaled number-field replacement, deliberately not a live number backend.

Only finite typing batches (optionally ending with one focus-only DOWN) run
through the existing transport. Empty and
exact-target field observations are mandatory; no Generate/Submit/Resend/Back,
provider success, state advancement, cleanup recovery or production wiring.
Physical liveness/STB/keyboard qualification and actual device-fence retention
remain caller/adapter obligations, not inferred from synthetic composition.
"""
import asyncio
import math
import re
import threading
import time

from workers.jio_tv_input import InputReceipt, TvKeyTransport, compile_key_batch, TvPreparedTypingDispatch
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_keypad import KeypadPlan, plan_clear, plan_digits
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor, TvNumberNavigationError
from workers.jio_tv_freshness import qualified_freshness,scene_freshness
from workers.jio_tv_request_guard_read import TvRequestGuardRead


class TvNumberEntryError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


class TvNumberEntry:
    """One replacement attempt; durable clear/type intents prevent restart replay.

    `registered_mobile` is observed draft content (possibly empty), NOT proof
    that the new target is or is not registered with the provider.
    Target decryption is pinned to the scope's existing encrypted payload. The
    external guard additionally proves current source qualification/ownership;
    the journal guards the exact job/device/cancellation revision itself.
    """

    def __init__(self, *, journal, scope, decrypt_mobile, transport, points, observe,
                 guard, source_session, source_uuid, phone_session, context,
                 clock=time.monotonic,freshness_policy=None,verify_first_digit=False,allow_same_number=False,
                 generate_focus_point=None,owned_snapshot=None):
        if (not isinstance(journal, TvInputJournal) or not isinstance(scope, TvActionScope)
                or scope.phase != "request" or not isinstance(transport, TvKeyTransport)
                or not callable(decrypt_mobile) or not callable(guard) or not callable(clock)
                or type(verify_first_digit) is not bool or type(allow_same_number)is not bool
                or (owned_snapshot is not None and (type(owned_snapshot) is not TvRequestGuardRead
                    or owned_snapshot._journal is not journal or not owned_snapshot._same()))):
            raise TvNumberEntryError("tv_number_entry_config_invalid")
        try:
            compile_key_batch(("OK",), points)
            if generate_focus_point is not None:
                if verify_first_digit:raise ValueError
                compile_key_batch(('OK','DOWN'),{**points,'DOWN':generate_focus_point},focus_generate=True)
        except Exception:
            raise TvNumberEntryError("tv_number_entry_config_invalid") from None
        self._journal, self._scope, self._decrypt = journal, scope, decrypt_mobile
        self._transport, self._points = transport, {key: tuple(point) for key, point in points.items()}
        self._external_guard, self._clock = guard, clock
        self._owned_snapshot=owned_snapshot
        self._verify_first_digit = verify_first_digit
        self._allow_same_number=allow_same_number
        self._generate_focus_point=None if generate_focus_point is None else tuple(generate_focus_point)
        qualified_freshness(freshness_policy,dict(scope._bindings).get('tv_qualification_id'))
        self._cursor = TvSceneCursor(observe=observe, guard=self._owned,
            source_session=source_session, source_uuid=source_uuid, phone_session=phone_session,
            context=context, clock=clock,freshness_policy=freshness_policy)
        self._lock = threading.Lock()
        self._held = False
        self._failure = None
        self._stage = 'number_entry_eligibility'

    @property
    def last_failure(self):
        return self._failure

    def _remember_failure(self, error):
        # Called INSIDE each journal executor before perform() wraps it.
        # Fixed phase/code only, never private fields, raw exception text or
        # a fabricated successful typing/Generate receipt.
        from workers.jio_tv_verify import verify_failure,TvVerifyFailure
        if self._failure is None:
            detail=verify_failure(error)
            self._failure = (detail if detail.phase.startswith('typing_')else
                TvVerifyFailure(self._stage,detail.reason))
        BaseException.__dict__['__dict__'].__get__(error)['tv_verify_diagnostic'] = self._failure

    def _owned(self):
        if (self._owned_snapshot is not None
                and self._owned_snapshot.check_flow_guard(self._scope,self._external_guard)):
            return
        check=self._journal.require_owned if self._owned_snapshot is None else self._owned_snapshot.read
        if self._owned_snapshot is None:check(self._scope)
        decision = self._external_guard()
        if decision is not None and decision is not True:
            raise TvNumberEntryError("tv_number_entry_unowned")
        # The external check may be slow or observe a concurrent cancellation.
        # Only its completion, followed by a fresh job/device read, can authorize
        # dispatch or final return. Scene age is checked after both reads.
        check(self._scope)

    def _now(self):
        value = self._clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvNumberEntryError("tv_number_entry_stale")
        return value

    @staticmethod
    def _expect(value, digits, position):
        editor = value.editor
        focus='generate'if position=='generate'else f'keypad:{position}'
        if (value.native != TvLocation()
                or (editor.page, editor.focus, editor.outcome) != ("number", focus, "unknown")
                or editor.tv_keyboard is not False or editor.entry_digits != digits):
            raise TvNumberEntryError("tv_number_entry_unconfirmed")

    def _batch(self, value, plan, wanted,*,typing=False,focus_generate=False):
        dispatch_value = None
        def before_dispatch():
            nonlocal dispatch_value
            self._stage = 'number_entry_final_guard'
            if dispatch_value is not None:
                raise TvNumberEntryError("tv_number_entry_input_uncertain")
            self._owned()
            # Keep the already-fresh fast path. ONLY time-expired evidence may
            # be replaced by a genuinely NEW whole phone/TV/phone acquisition;
            # its exact field/focus must still match the already prepared keys.
            # A future/malformed scene is refused, not "fixed" by refreshing.
            now = self._now()
            following = value
            if now >= value.observed_at and now - value.phone_before.started_at > self._cursor._max_age:
                following = self._cursor._read(now)
                self._expect(following, value.editor.entry_digits,
                             int(value.editor.focus.split(":", 1)[1]))
            self._cursor._recent(following)
            dispatch_value = following
            self._stage = 'number_entry_dispatch'
        prepared_dispatch = TvPreparedTypingDispatch(self, before_dispatch)
        self._stage = 'number_entry_dispatch'
        if focus_generate:
            keys=plan.keys+('DOWN',)
            result=self._transport.send_number_to_generate(keys,{**self._points,'DOWN':self._generate_focus_point},
                before_dispatch=prepared_dispatch)
        else:
            keys=plan.keys
            send=self._transport.send_typing if typing else self._transport.send
            result=send(keys,self._points,before_dispatch=prepared_dispatch)
        if (dispatch_value is None or not isinstance(result, InputReceipt) or result.acknowledged is not True
                or type(result.tap_count) is not int or result.tap_count != len(keys)
                or type(result.completed_at) not in {int, float} or not math.isfinite(result.completed_at)
                or not dispatch_value.observed_at <= result.completed_at <= self._now()):
            raise TvNumberEntryError("tv_number_entry_input_uncertain")
        # This read confirms an already-ACKed batch. Slow ownership bookkeeping
        # must not erase a timely full-number observation and suggest retyping.
        # Its retained result never bypasses the next key's fresh dispatch gate.
        self._stage = 'number_entry_readback'
        following = self._cursor._read_confirmation(result.completed_at)
        self._stage = 'number_entry_match'
        self._expect(following,wanted,'generate'if focus_generate else plan.final_position)
        return following

    def replace(self, *, after, registered_mobile):
        if not self._lock.acquire(blocking=False):
            raise TvNumberEntryError("tv_number_entry_busy")
        try:
            if self._held:
                raise TvNumberEntryError("tv_number_entry_held")
            if (type(after) not in {int, float} or not math.isfinite(after) or after > self._now()
                    or not isinstance(registered_mobile, str)
                    or registered_mobile!=''and re.fullmatch(r"[6-9][0-9]{9}", registered_mobile) is None):
                raise TvNumberEntryError("tv_number_entry_invalid")
            self._owned()
            target = self._scope.read_mobile(self._decrypt)
            if target == registered_mobile and not self._allow_same_number:
                raise TvNumberEntryError("tv_number_entry_already_registered")
            # An already-qualified blank editor needs no physical Delete. In
            # prepared request mode reserve the no-op first, then obtain the
            # one actual empty/focus proof *inside* the new typing reservation.
            # No old editor snapshot ever authorizes a keypad batch.
            prepared_blank=registered_mobile=='' and self._owned_snapshot is not None
            value=None
            if not prepared_blank:
                value = self._cursor._read(after)
                self._expect(value, registered_mobile, 0)
            def clear():
                try:
                    self._stage = 'number_entry_clear'
                    if registered_mobile:self._batch(value, plan_clear(0, len(registered_mobile)), "",typing=True)
                    else:
                        # No physical clear is necessary. This historical no-op
                        # grants no input: the independent fresh empty read below
                        # is STILL mandatory before typing.
                        self._owned()
                        if not prepared_blank:self._expect(value,"",0)
                    return True
                except BaseException as error:
                    self._remember_failure(error)
                    raise
            self._journal.perform(self._scope, "clear_mobile", clear)
            # Re-observe after the durable clear ACK; a slow DB call must not
            # carry a now-stale empty-field observation into typing.
            empty = None if prepared_blank else self._cursor._read(self._now())
            if not prepared_blank:self._expect(empty, "", 0)
            final = None
            def enter():
                nonlocal final
                try:
                    self._stage = 'number_entry_empty_read'
                    start=empty
                    if prepared_blank:
                        # This is a candidate for a batch which has NOT reached
                        # native preparation yet, not an input authorization.
                        # Retain a timely empty-field observation across slow
                        # ownership IO, just like the post-ACK confirmation.
                        # _batch still reacquires an expired candidate and checks
                        # its original age immediately before native dispatch.
                        start=self._cursor._read_confirmation(self._now())
                        self._expect(start,"",0)
                    if self._verify_first_digit:
                        # A native key ACK does not prove that the STB has moved
                        # focus before the following OK. Split that first press
                        # from movement. Prove the empty field + first focus, then
                        # begin the full target with OK at that verified position.
                        # Full-screen OCR can omit an isolated single digit; do
                        # NOT infer it from focus or accept an ambiguous field.
                        # The full exact-number readback remains mandatory. All
                        # batches stay ONE intent, never a retype/retry grant.
                        first = plan_digits(target[0])
                        focused = self._batch(start,
                            KeypadPlan(first.keys[:-1], first.final_position, 0), "",typing=True)
                        final = self._batch(focused,
                            plan_digits(target, first.final_position), target,typing=True)
                    else:
                        final=self._batch(start,plan_digits(target),target,typing=True,
                            focus_generate=self._generate_focus_point is not None)
                    return True
                except BaseException as error:
                    self._remember_failure(error)
                    raise
            self._journal.perform(self._scope, "enter_mobile", enter)
            self._stage = 'number_entry_commit'
            self._owned()
            scene_freshness(final,self._cursor._freshness_policy,self._cursor._freshness_seal)
            if self._now()<final.observed_at:raise TvNumberEntryError('tv_number_entry_stale')
            # Return the original confirmed typing observation after its ACK,
            # never a new input grant. The focused path can keep that original
            # evidence only while fresh; slow ACKs never trigger retyping.
            return final
        except asyncio.CancelledError:
            raise
        except (TvNumberEntryError, TvNumberNavigationError, TvJournalError) as error:
            self._remember_failure(error)
            raise
        except Exception as error:
            self._remember_failure(error)
            raise TvNumberEntryError("tv_number_entry_unavailable") from None
        finally:
            self._held = True
            self._lock.release()
