"""Journaled layered OTP-to-Delete adapter, never native qualification.

The injected bounded ports retain the qualified exclusive lane. They must call
before_dispatch after preparation and immediately before input. No screenshots,
phone probe, native keyboard layout, Submit, Resend or queue mutation live here.
"""
import asyncio
from dataclasses import dataclass, field
import math
import threading
import time
from typing import Callable

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor
from workers.jio_tv_otp_navigation import OtpNavigator, OtpView
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_freshness import qualified_freshness, scene_freshness
from workers.jio_tv_verify_guard_read import TvVerifyGuardRead


class TvOtpKeypadError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvOtpKeypadPorts:
    remote: Callable = field(repr=False)
    phone_back: Callable = field(repr=False)
    bare_input_keypad_down: bool = False
    refresh_dispatch: bool = False


class TvOtpKeypadNavigator:
    """Single-use bridge preserving the WHOLE original paired action scene.

    A journal reservation precedes even a no-key navigation. Partial/lost ACKs
    stay held across instances/restarts; a fresh instance is not replay authority.
    """

    def __init__(self, journal, *, scope, ports, observe, guard, source_session,
                 source_uuid, phone_session, context, clock=time.monotonic, request_ref=None,freshness_policy=None,
                 owned_snapshot=None):
        if (not isinstance(journal, TvInputJournal) or not isinstance(scope, TvActionScope)
                or scope.phase != "verify" or not isinstance(ports, TvOtpKeypadPorts)
                or type(ports.bare_input_keypad_down)is not bool
                or type(ports.refresh_dispatch)is not bool
                or(ports.refresh_dispatch and(owned_snapshot is None or request_ref is None))
                or (request_ref is not None and not isinstance(request_ref, TvOtpRequestRef))
                or any(not callable(port) for port in (ports.remote, ports.phone_back, guard, clock))):
            raise TvOtpKeypadError("tv_otp_keypad_config_invalid")
        if owned_snapshot is not None and(type(owned_snapshot)is not TvVerifyGuardRead
                or owned_snapshot._journal is not journal or request_ref is None):
            raise TvOtpKeypadError('tv_otp_keypad_config_invalid')
        try:
            if request_ref is not None:
                TvOtpRequestRef.from_metadata(request_ref.to_metadata())
        except Exception:
            raise TvOtpKeypadError("tv_otp_keypad_config_invalid") from None
        self._journal, self._scope, self._ports = journal, scope, ports
        self._request_ref = request_ref
        self._owned_snapshot=owned_snapshot
        self._external_guard, self._clock = guard, clock
        qualified_freshness(freshness_policy,dict(scope._bindings).get('tv_qualification_id'))
        self._cursor = TvSceneCursor(observe=observe, guard=self._owned,
            source_session=source_session, source_uuid=source_uuid, phone_session=phone_session,
            context=context, clock=clock, allow_phone_keyboard=True,freshness_policy=freshness_policy,
            refresh_dispatch=ports.refresh_dispatch)
        self._source_session = source_session
        self._scene = self._after = None
        self._lock, self._held = threading.Lock(), False

    def _now(self):
        value = self._clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvOtpKeypadError("tv_otp_keypad_stale")
        return value

    def _owned(self):
        if self._owned_snapshot is not None:
            decision=self._external_guard()
            if decision is not None and decision is not True:
                raise TvOtpKeypadError('tv_otp_keypad_unowned')
            # Fresh original challenge/job/lease read on EVERY callback, not
            # cached authority. Caller and final dispatch freshness still run.
            self._owned_snapshot.read(self._scope,request_ref=self._request_ref)
            return
        self._journal.require_owned(self._scope, confirmed_otp=True)
        result = self._external_guard()
        # OtpNavigator's guard intentionally ignores returned booleans: denial
        # MUST raise, rather than trusting the underlying guard's return value.
        if result is not None and result is not True:
            raise TvOtpKeypadError("tv_otp_keypad_unowned")
        if self._request_ref is None:
            self._journal.require_otp_challenge(self._scope)
        else:
            self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)

    def _observe(self):
        value = self._cursor._read(self._after)
        editor = value.editor
        if editor.page=='otp' and editor.outcome=='otp_attempts_exceeded':
            raise TvOtpKeypadError('tv_otp_attempts_exceeded')
        if (value.phone_before.started_at <= self._after
                or value.native != TvLocation() or editor.page != "otp"
                or editor.outcome not in {"otp_sent", "otp_rejected"}
                or type(editor.tv_keyboard) is not bool):
            raise TvOtpKeypadError("tv_otp_keypad_unconfirmed")
        self._scene = value
        return OtpView(value.source_session, value.sequence, value.captured_at,
            self._scope._revision, editor.page, editor.focus, value.phone_keyboard,
            editor.tv_keyboard, editor.outcome)

    def _refresh_known_scene(self, value):
        if (self._ports.refresh_dispatch and self._now() >= value.observed_at
                and self._now() - value.phone_before.started_at > self._cursor._max_age):
            # A qualified read may age during subsequent ownership IO, even
            # before the prepared adapter gets control. Read ONCE, requiring
            # the same complete field/focus/layers on the same bound source.
            # Never repair timestamps or repeat a key whose result is unknown.
            signature = self._cursor._view_signature(value)
            fresh = self._cursor._read(self._now())
            if self._cursor._view_signature(fresh) != signature:
                raise TvOtpKeypadError('tv_otp_keypad_unconfirmed')
            self._scene = value = fresh
        self._cursor._recent(value)
        return value

    def _dispatch(self, key):
        value = self._scene
        if self._ports.refresh_dispatch and key is not None:
            # The exact prepared VERIFY path may obtain ONE new identical
            # paired scene if adapter/current-authority IO ages this initially
            # valid view before input. Reuse the shared sealed callback rather
            # than relabel timestamps or retry a refused/attempted key.
            # Phone-IME Back retains its original strict legacy callback below.
            self._owned();value=self._refresh_known_scene(value)
            completed=self._cursor._dispatch(value,self._ports.remote,key)
            self._owned()
            now=self._now()
            if now<completed:raise TvOtpKeypadError('tv_otp_keypad_stale')
            self._after=now
            return
        active,called,invalid=True,False,False
        owner_thread=threading.current_thread()

        def before_dispatch():
            nonlocal called,invalid
            if not active or called or invalid or threading.current_thread()is not owner_thread:
                invalid=True
                raise TvOtpKeypadError("tv_otp_keypad_input_uncertain")
            called=True
            try:
                self._owned()
                # Recheck WHOLE original acquisition AFTER port preparation.
                self._cursor._recent(value)
                if not active or invalid or threading.current_thread()is not owner_thread:
                    raise TvOtpKeypadError("tv_otp_keypad_input_uncertain")
            except BaseException:
                invalid=True
                raise
            return True

        try:
            if key is None:
                result = self._ports.phone_back(before_dispatch=before_dispatch)
            else:
                result = self._ports.remote(key, before_dispatch=before_dispatch)
            if invalid or not called or (result is not None and result is not True):
                raise TvOtpKeypadError("tv_otp_keypad_input_uncertain")
        finally:
            active=False
        self._owned()
        completed = self._now()
        if completed < value.observed_at:
            raise TvOtpKeypadError("tv_otp_keypad_stale")
        self._after = completed

    def open(self, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvOtpKeypadError("tv_otp_keypad_busy")
        try:
            if self._held:
                raise TvOtpKeypadError("tv_otp_keypad_held")
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise TvOtpKeypadError("tv_otp_keypad_stale")
            self._owned()
            self._after = after
            completed_scene = None

            def navigate():
                nonlocal completed_scene
                navigator = OtpNavigator(observe=self._observe,
                    remote=self._dispatch, phone_back=lambda: self._dispatch(None),
                    guard=self._owned, source_session=self._source_session,
                    challenge=self._scope._revision, clock=self._clock,max_age=self._cursor._max_age,
                    bare_input_keypad_down=self._ports.bare_input_keypad_down,
                    freshness_policy=self._cursor._freshness_policy,
                    qualification_id=dict(self._scope._bindings).get('tv_qualification_id'))
                navigator.navigate("keypad")
                self._owned()
                # Completion is read-only too: slow final ownership IO does
                # not justify another navigation key or an old-frame ACK.
                completed_scene = self._refresh_known_scene(self._scene)
                return True

            self._journal.perform(self._scope, "open_otp_keypad", navigate)
            self._owned()
            # navigate checked the ORIGINAL whole scene before acknowledging
            # completion. Slow journal-ACK/current-ownership IO must not reject
            # that historical fact by aging the SAME picture again. This is
            # NOT a new input grant: OTP entry acquires its own fresh pair and
            # every later dispatch still checks original scene/current owner.
            if completed_scene is None or self._scene is not completed_scene:
                raise TvOtpKeypadError('tv_otp_keypad_unconfirmed')
            scene_freshness(completed_scene,self._cursor._freshness_policy,self._cursor._freshness_seal)
            if self._cursor._now()<completed_scene.observed_at:
                raise TvOtpKeypadError('tv_otp_keypad_stale')
            return completed_scene
        except asyncio.CancelledError:
            raise
        except TvOtpKeypadError:
            raise
        except Exception:
            raise TvOtpKeypadError("tv_otp_keypad_held") from None
        finally:
            self._held = True
            self._lock.release()
