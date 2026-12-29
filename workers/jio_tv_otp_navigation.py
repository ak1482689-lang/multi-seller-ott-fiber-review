"""Guarded OTP-page navigation, deliberately not wired to the live worker.

Ports must provide bounded fresh capture/device calls under the existing job
and device fences. Phone IME and TV IME evidence have different sources. This
module does not recognize screenshots, verify a number, type/submit an OTP,
accept a resend receipt or persist recovery state. Production integration must
journal an attempt BEFORE non-idempotent input and preserve holds on restart.
"""
from dataclasses import dataclass, field
import math
import re
import time
from typing import Callable
from workers.jio_tv_freshness import qualified_freshness,freshness_limit


class TvNavigationError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class OtpView:
    source_session: str = field(repr=False)
    sequence: int
    captured_at: float
    challenge: str = field(repr=False)
    page: str
    focus: str
    phone_keyboard: bool | None
    tv_keyboard: bool | None
    outcome: str = "unknown"


class OtpNavigator:
    """Move to a known focus, reading state after every acknowledged action.

    A held instance cannot be automatically retried. `request_resend` always
    holds after its one press: the old sent banner is not proof of a new OTP.
    A higher-level order/challenge journal must resolve that attempt separately.
    """

    def __init__(
        self, *, observe: Callable[[], OtpView], remote: Callable[[str], None],
        phone_back: Callable[[], None], guard: Callable[[], None],
        source_session: str, challenge: str, clock: Callable[[], float] = time.monotonic,
        max_age: float = 2.0, max_steps: int = 32,bare_input_keypad_down: bool = False,
        freshness_policy=None,qualification_id=None,
    ):
        seal=qualified_freshness(freshness_policy,qualification_id)
        maximum=10 if freshness_policy is None else freshness_limit(freshness_policy,seal,
            qualification_id=qualification_id)
        if (not isinstance(source_session, str) or not source_session
                or not isinstance(challenge, str) or not challenge
                or type(max_steps) is not int or not 1 <= max_steps <= 64
                or type(max_age) not in {float, int}
                or type(bare_input_keypad_down)is not bool
                or not math.isfinite(max_age) or not 0 < max_age <= maximum):
            raise ValueError("Invalid TV navigation configuration")
        self._observe = observe
        self._remote = remote
        self._phone_back = phone_back
        self._authorize = guard
        self._source_session = source_session
        self._challenge = challenge
        self._clock = clock
        self._max_age = max_age
        self._freshness_policy,self._freshness_seal,self._qualification=freshness_policy,seal,qualification_id
        self._max_steps = max_steps
        self._bare_input_keypad_down=bare_input_keypad_down
        self._last_sequence = -1
        self._last_captured_at = -math.inf
        self._action_completed_at = -math.inf
        self._held = False

    def _guard(self) -> None:
        try:
            self._authorize()
        except Exception:
            raise TvNavigationError("authorization_lost") from None

    def _check_recent(self, view: OtpView) -> None:
        if self._freshness_policy is not None:
            maximum=freshness_limit(self._freshness_policy,self._freshness_seal,
                qualification_id=self._qualification)
            if not 0<self._max_age<=maximum:raise TvNavigationError('invalid_observation')
        try:
            now = self._clock()
        except Exception:
            raise TvNavigationError("observation_unavailable") from None
        if type(now) not in {float, int} or not math.isfinite(now):
            raise TvNavigationError("invalid_observation")
        if not 0 <= now - view.captured_at <= self._max_age:
            raise TvNavigationError("stale_observation")

    def _read(self, goal: str, *, allow_loading: bool = False) -> OtpView:
        self._guard()
        try:
            view = self._observe()
        except Exception:
            raise TvNavigationError("observation_unavailable") from None
        self._guard()
        if not isinstance(view, OtpView):
            raise TvNavigationError("invalid_observation")
        if (view.source_session != self._source_session or view.challenge != self._challenge):
            raise TvNavigationError("wrong_context")
        if (type(view.sequence) is not int or view.sequence < 0
                or type(view.captured_at) not in {float, int}
                or not math.isfinite(view.captured_at)
                or type(view.phone_keyboard) is not bool or type(view.tv_keyboard) is not bool):
            raise TvNavigationError("invalid_observation")
        self._check_recent(view)
        if (view.sequence <= self._last_sequence
                or view.captured_at <= self._last_captured_at
                or view.captured_at <= self._action_completed_at):
            raise TvNavigationError("stale_observation")
        if view.page != "otp" or view.outcome == "updated":
            raise TvNavigationError("otp_page_changed")
        if view.outcome == 'otp_attempts_exceeded':
            # A provider lockout is NOT an expired code or a retryable sent
            # banner. No navigation/Submit/Resend may borrow this observation.
            raise TvNavigationError('tv_otp_attempts_exceeded')
        if (not isinstance(view.focus, str)
                or (view.focus not in {"input", "submit", "resend"}
                    and re.fullmatch(r"keypad:(?:[0-9]|10)", view.focus) is None)
                or ((view.phone_keyboard or view.tv_keyboard) and view.focus != "input")
                or not isinstance(view.outcome, str)
                or view.outcome not in {"unknown", "loading", "otp_sent", "otp_rejected", "otp_expired"}):
            raise TvNavigationError("invalid_observation")
        if view.outcome == "loading" and not allow_loading:
            raise TvNavigationError("provider_busy")
        if view.outcome == "otp_expired" and goal not in {"resend", "request_resend"}:
            raise TvNavigationError("otp_expired")
        self._last_sequence = view.sequence
        self._last_captured_at = view.captured_at
        return view

    @staticmethod
    def _signature(view: OtpView) -> tuple:
        return view.page, view.focus, view.phone_keyboard, view.tv_keyboard

    def _step(self, view: OtpView, key: str | None, goal: str) -> OtpView:
        self._guard()
        self._check_recent(view)
        try:
            if key is None:
                self._phone_back()
            else:
                self._remote(key)
            self._action_completed_at = self._clock()
        except Exception:
            self._held = True
            raise TvNavigationError("action_uncertain") from None
        try:
            following = self._read(goal)
        except TvNavigationError:
            self._held = True
            raise
        if self._signature(view) == self._signature(following):
            self._held = True
            raise TvNavigationError("focus_unchanged")
        return following

    def _request_resend(self, view: OtpView) -> None:
        self._guard()
        self._check_recent(view)
        # Latch before sending: a timeout may mean the provider received it.
        self._held = True
        try:
            self._remote("OK")
            self._action_completed_at = self._clock()
        except Exception:
            raise TvNavigationError("action_uncertain") from None
        self._read("request_resend", allow_loading=True)
        raise TvNavigationError("resend_unconfirmed")

    def navigate(self, goal: str, *, resend_authorized: bool = False) -> OtpView:
        if self._held:
            raise TvNavigationError("navigation_held")
        if not isinstance(goal, str) or goal not in {"keypad", "resend", "submit", "request_resend"}:
            raise ValueError("Invalid TV navigation goal")
        if goal == "request_resend" and resend_authorized is not True:
            raise TvNavigationError("resend_not_authorized")
        view = self._read(goal)
        destination = "keypad:0" if goal == "keypad" else "resend" if goal == "request_resend" else goal
        for count in range(self._max_steps + 1):
            if not view.phone_keyboard and not view.tv_keyboard and view.focus == destination:
                if goal == "request_resend":
                    self._request_resend(view)
                return view
            if count == self._max_steps:
                self._held = True
                raise TvNavigationError("step_budget_exhausted")
            if view.phone_keyboard:
                key = None  # local Android Back, never a TV remote press
            elif view.tv_keyboard:
                key = "BACK"
            elif view.focus == "submit":
                key = "UP"
            elif view.focus == "resend":
                key = "LEFT" if goal == "keypad" else "DOWN"
            elif view.focus == "input":
                # Native MyJio's visible bare input has a persistent number
                # strip: BACK cancels the whole OTP page (actual787). Its
                # explicit layout opt-in uses DOWN, then reads actual focus.
                # Phone/TV overlays above still use their original Back rules.
                key = ("DOWN"if self._bare_input_keypad_down else"BACK")if goal=="keypad" else "DOWN" if goal == "submit" else "RIGHT"
            else:  # a qualified keypad index; never wrap left through Delete
                key = "LEFT" if goal == "keypad" else "DOWN"
            view = self._step(view, key, goal)
        raise AssertionError("Unreachable bounded navigation state")
