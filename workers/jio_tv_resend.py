"""Explicit one-shot Resend over qualified synthetic/native ports, not runtime.

Existing OCR cannot provide affirmative availability/cooldown evidence. No
actual phone/OBS producer, selector, prompt send or worker dispatch is enabled.
The caller retains an exclusive device lane throughout bounded port/database
operations, including uncertainty. Historical receipts grant no replay rights.
"""
import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import math
import threading
from typing import Callable

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_freshness import seal_freshness,freshness_limit,qualified_freshness
from workers.jio_tv_otp_navigation import OtpNavigator, OtpView
from workers.jio_tv_resend_handoff import (
    require_resend_authorization, TvResendCommitter,
)


class TvResendError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvResendPorts:
    observe_scene: Callable = field(repr=False)
    remote: Callable = field(repr=False)
    phone_back: Callable = field(repr=False)
    guard: Callable = field(repr=False)
    clock: Callable = field(repr=False)
    utc_clock: Callable = field(repr=False)
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone_session: str = field(repr=False)
    context: str = field(repr=False)
    freshness_policy:object=field(default=None,repr=False)


class TvResendFlow:
    def __init__(self, journal, *, ports):
        if (not isinstance(journal, TvInputJournal) or not isinstance(ports, TvResendPorts)
                or any(not callable(port) for port in (ports.observe_scene, ports.remote,
                    ports.phone_back, ports.guard, ports.clock, ports.utc_clock))):
            raise TvResendError("tv_resend_config_invalid")
        self._journal, self._ports = journal, ports
        self._scope = self._parent = self._scene = self._after = None
        self._held, self._lock = False, threading.Lock()
        try:
            self._freshness_seal=seal_freshness(ports.freshness_policy)
            self._cursor = TvSceneCursor(observe=ports.observe_scene, guard=self._owned,
                source_session=ports.source_session, source_uuid=ports.source_uuid,
                phone_session=ports.phone_session, context=ports.context,
                clock=ports.clock, allow_phone_keyboard=True,freshness_policy=ports.freshness_policy)
            self._committer = TvResendCommitter(journal, guard=self._external,
                clock=ports.utc_clock)
        except Exception:
            raise TvResendError("tv_resend_config_invalid") from None

    def _now(self):
        value = self._ports.clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvResendError("tv_resend_stale")
        return value

    def _external(self):
        freshness_limit(self._ports.freshness_policy,self._freshness_seal)
        decision = self._ports.guard()
        if decision is not None and decision is not True:
            raise TvResendError("tv_resend_unowned")

    def _owned(self):
        self._journal.require_owned(self._scope)
        # Literal Boolean only; 1 must not turn a denied/unknown guard into True.
        decision = self._ports.guard()
        if decision is not None and decision is not True:
            raise TvResendError("tv_resend_unowned")
        parent = require_resend_authorization(self._journal, self._scope,
            now=self._ports.utc_clock())
        if self._parent is not None and parent != self._parent:
            raise TvResendError("tv_resend_challenge_changed")
        if self._parent is None:
            self._parent = parent
        self._journal.require_owned(self._scope)

    def _read(self):
        value = self._cursor._read(self._after)
        if value.editor.page=='otp' and value.editor.outcome=='otp_attempts_exceeded':
            raise TvResendError('tv_otp_attempts_exceeded')
        # Capture START of the original phone-before must itself be post-action.
        if value.phone_before.started_at <= self._after or value.native != TvLocation():
            raise TvResendError("tv_resend_scene_unconfirmed")
        self._scene = value
        return value

    def _navigate_observation(self):
        value = self._read()
        editor = value.editor
        if (editor.page != "otp" or editor.outcome not in {
                "unknown", "otp_sent", "otp_rejected", "otp_expired"}
                or type(editor.tv_keyboard) is not bool):
            raise TvResendError("tv_resend_scene_unconfirmed")
        return OtpView(value.source_session, value.sequence, value.captured_at,
            self._scope._revision, editor.page, editor.focus, value.phone_keyboard,
            editor.tv_keyboard, editor.outcome)

    def _dispatch(self, key):
        value=self._scene
        active,called,invalid=True,False,False
        owner_thread=threading.current_thread()
        def before_dispatch():
            nonlocal called,invalid
            # Invocation-local cells: old, deferred, duplicate or foreign
            # callbacks never revive on another resend navigation step.
            if not active or called or invalid or threading.current_thread()is not owner_thread:
                invalid=True
                raise TvResendError("tv_resend_input_uncertain")
            called=True
            try:
                self._owned()
                self._cursor._recent(value)
                if not active or invalid or threading.current_thread()is not owner_thread:
                    raise TvResendError("tv_resend_input_uncertain")
            except BaseException:
                invalid=True
                raise
            return True
        try:
            if key is None:
                ack = self._ports.phone_back(before_dispatch=before_dispatch)
            else:
                ack = self._ports.remote(key, before_dispatch=before_dispatch)
            if invalid or not called or (ack is not None and ack is not True):
                raise TvResendError("tv_resend_input_uncertain")
        finally:
            active=False
        self._owned()
        completed = self._now()
        if completed < value.observed_at:
            raise TvResendError("tv_resend_stale")
        self._after = completed

    def _accepted(self):
        loading = False
        for _ in range(8):
            value = self._read()
            editor = value.editor
            if editor == TvReadout(outcome="loading"):
                loading = True
                self._after = value.observed_at
                continue
            if (not loading or value.phone_keyboard is not False
                    or (editor.page, editor.focus, editor.outcome) != ("otp", "input", "otp_sent")
                    or editor.entry_digits != "" or editor.tv_keyboard is not False
                    or editor.resend_enabled is not False):
                raise TvResendError("tv_resend_acceptance_unconfirmed")
            now, utc = self._now(), self._ports.utc_clock()
            if (not isinstance(utc, datetime) or utc.tzinfo is None or utc.utcoffset() is None
                    or now < value.observed_at):
                raise TvResendError("tv_resend_stale")
            return utc.astimezone(timezone.utc) - timedelta(seconds=now - value.observed_at)
        raise TvResendError("tv_resend_loading")

    def run(self, scope, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvResendError("tv_resend_busy")
        try:
            if self._held:
                raise TvResendError("tv_resend_held")
            if not isinstance(scope, TvActionScope) or scope.phase != "request":
                raise TvResendError("tv_resend_scope_invalid")
            self._scope = scope
            qualified_freshness(self._ports.freshness_policy,dict(scope._bindings).get('tv_qualification_id'))
            # Factual recovery must run before admission/lease checks. Never
            # navigate again because a previous job write lost its ACK.
            if self._journal.otp_request_evidence(scope, action="resend_otp") is not None:
                return self._committer.commit(scope)
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise TvResendError("tv_resend_stale")
            self._owned()
            self._after = after
            accepted_at = None
            def execute():
                nonlocal accepted_at
                navigator = OtpNavigator(observe=self._navigate_observation,
                    remote=self._dispatch, phone_back=lambda: self._dispatch(None),
                    guard=self._owned, source_session=self._ports.source_session,
                    challenge=scope._revision, clock=self._ports.clock,
                    max_age=freshness_limit(self._ports.freshness_policy,self._freshness_seal))
                navigator.navigate("resend")
                value = self._scene
                if (value.phone_keyboard is not False or value.editor.tv_keyboard is not False
                        or value.editor.resend_enabled is not True):
                    raise TvResendError("tv_resend_availability_unqualified")
                self._dispatch("OK")
                accepted_at = self._accepted()
                return True
            self._journal.perform(scope, "resend_otp", execute, parent_request=self._parent)
            def before_confirm():
                self._owned()
                self._cursor._recent(self._scene)
            self._journal.confirm_otp_request(scope, action="resend_otp",
                observed_at=accepted_at, before_confirm=before_confirm,
                freshness_policy=self._ports.freshness_policy)
            return self._committer.commit(scope)
        except asyncio.CancelledError:
            raise
        except TvResendError:
            raise
        except Exception:
            raise TvResendError("tv_resend_held") from None
        finally:
            self._held = True
            self._scope = self._parent = self._scene = self._after = None
            self._lock.release()
