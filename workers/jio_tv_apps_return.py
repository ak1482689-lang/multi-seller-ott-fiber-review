"""Verified Profile -> observed Settings/(optional Home) -> fresh Apps/Aha.

Not a production backend, persistent readiness flag or activation permission.
Qualified bounded ports must retain the device fence through uncertain input.
After restart, transport receipts never replace fresh source/scene recovery.
"""
import asyncio
import logging
import math
import threading
import time

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator, TvNumberNavigationError
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_freshness import qualified_freshness
from workers.jio_tv_verify_guard_read import TvVerifyGuardRead


class TvAppsReturnError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


class TvAppsReturn:
    def __init__(self, *, journal, scope, decrypt_mobile, observe, remote, guard,
                 source_session, source_uuid, phone_session, context, clock=time.monotonic, request_ref=None,freshness_policy=None,
                 wait_for_transition=False, owned_snapshot=None):
        if (not isinstance(journal, TvInputJournal) or not isinstance(scope, TvActionScope)
                or scope.phase != "verify" or any(not callable(port)
                    for port in (decrypt_mobile, remote, guard, clock))
                or (request_ref is not None and not isinstance(request_ref, TvOtpRequestRef))):
            raise TvAppsReturnError("tv_apps_return_config_invalid")
        if owned_snapshot is not None and (type(owned_snapshot) is not TvVerifyGuardRead
                or owned_snapshot._journal is not journal or type(request_ref) is not TvOtpRequestRef
                or request_ref.action != 'generate_otp' or request_ref.otp_expiry_requeues != 0
                or dict(scope._bindings)['otp_expiry_requeues'] != 0):
            raise TvAppsReturnError("tv_apps_return_config_invalid")
        try:
            if request_ref is not None:
                TvOtpRequestRef.from_metadata(request_ref.to_metadata())
        except Exception:
            raise TvAppsReturnError("tv_apps_return_config_invalid") from None
        self._journal, self._scope, self._decrypt = journal, scope, decrypt_mobile
        self._request_ref = request_ref
        self._owned_snapshot = owned_snapshot
        self._remote, self._external_guard, self._clock = remote, guard, clock
        qualified_freshness(freshness_policy,dict(scope._bindings).get('tv_qualification_id'))
        self._cursor = TvNumberNavigator(remote=remote, wait_for_transition=wait_for_transition,
            observe=observe, guard=self._owned,
            source_session=source_session, source_uuid=source_uuid, phone_session=phone_session,
            context=context, clock=clock,freshness_policy=freshness_policy)
        self._held, self._lock = False, threading.Lock()

    def _owned(self):
        if self._owned_snapshot is not None:
            decision = self._external_guard()
            if decision is not None and decision is not True:
                raise TvAppsReturnError("tv_apps_return_unowned")
            # Same typed snapshot as Submit: one NEW bounded job/lease/parent
            # read AFTER the external guard, not cached success or weaker
            # ownership. Avoid redundant queries aging the selected picture.
            self._owned_snapshot.read(self._scope, request_ref=self._request_ref)
            return
        self._journal.require_owned(self._scope, confirmed_otp=True)
        decision = self._external_guard()
        if decision is not None and decision is not True:
            raise TvAppsReturnError("tv_apps_return_unowned")
        if self._request_ref is None:
            self._journal.require_owned(self._scope, confirmed_otp=True)
        else:
            self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)

    def _now(self):
        value = self._clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvAppsReturnError("tv_apps_return_stale")
        return value

    @staticmethod
    def _expect(value, *locations):
        if value.editor not in {TvReadout(), TvReadout(tv_keyboard=False)} or value.native not in locations:
            raise TvAppsReturnError("tv_apps_return_transition_unconfirmed")

    def _back(self, value):
        # Reuse the existing bounded navigation primitive. After an exact ACK,
        # a still-changing page may be READ again; never send the Back again.
        return self._cursor._step(value, "BACK")

    @staticmethod
    def _record_failure(phase, error):
        # Fixed labels only: neither arbitrary exception text nor UI payload.
        code = BaseException.__dict__["__dict__"].__get__(error).get("code")
        allowed = {"tv_apps_return_transition_unconfirmed", "tv_number_scene_stale",
            "tv_number_scene_unowned", "tv_number_transition_unconfirmed",
            "tv_number_action_uncertain", "tv_input_action_uncertain",
            "tv_input_scope_lost", "tv_input_already_reserved", "tv_input_journal_unavailable"}
        try:
            logging.getLogger(__name__).warning("TV Apps return held phase=%s reason=%s",
                phase, code if type(code) is str and code in allowed else "unavailable")
        except Exception:
            pass  # Logging is not input authority and cannot replace the HOLD.

    def restore(self, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvAppsReturnError("tv_apps_return_busy")
        phase = "eligibility"
        try:
            if self._held:
                raise TvAppsReturnError("tv_apps_return_held")
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise TvAppsReturnError("tv_apps_return_stale")
            self._owned()
            if self._request_ref is None:
                self._journal.require_otp_challenge(self._scope)
            else:
                self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)
            receipt = self._journal.otp_submit_receipt(self._scope)
            if receipt is None or receipt.state != "number_verified":
                raise TvAppsReturnError("tv_apps_return_number_unverified")
            target = self._scope.read_mobile(self._decrypt)
            phase = "read_verified_profile"
            value = self._cursor._read(after)
            self._expect(value, TvLocation(page="myjio_profile", focus="registered_mobile", registered_mobile=target))
            final = None
            def leave():
                nonlocal final, phase
                phase = "profile_to_settings"
                settings = self._back(value)
                self._expect(settings, TvLocation(page="myjio_settings", focus="profile"),
                    TvLocation(page="myjio_settings", focus="settings"))
                phase = "settings_to_apps"
                final = self._back(settings)
                # If Home is actually observed after Settings, only that
                # exact fresh, scoped page may authorize a
                # third Back. Never retry a frozen/unknown page or press a
                # fourth Back; stop immediately at verified Apps/Aha.
                # This candidate edge still needs physical qualification.
                if final.native == TvLocation(page="myjio_home", focus="home"):
                    phase = "home_to_apps"
                    self._expect(final, TvLocation(page="myjio_home", focus="home"))
                    final = self._back(final)
                phase = "confirm_apps"
                self._expect(final, TvLocation(page="applications_list", focus="aha", aha_ready=True))
                return True
            def tracked_leave():
                try:
                    return leave()
                except Exception as error:
                    # Preserve the first actual transition failure before the
                    # journal intentionally replaces it with a generic code.
                    self._record_failure(phase, error)
                    raise
            phase = "reserve_return"
            self._journal.perform(self._scope, "return_apps", tracked_leave)
            phase = "final_scope"
            self._owned()
            self._cursor._recent(final)
            return final
        except asyncio.CancelledError:
            raise
        except (TvAppsReturnError, TvNumberNavigationError, TvJournalError) as error:
            self._record_failure(phase, error)
            raise
        except Exception:
            raise TvAppsReturnError("tv_apps_return_unavailable") from None
        finally:
            self._held = True
            self._lock.release()
