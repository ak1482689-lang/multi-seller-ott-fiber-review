"""Owner-initiated website login recovery, not a login-forever workaround.

Payloads match Jio's public login UI (sendOtp/validateOtp/validateFiberLogin).
Candidate cookies are encrypted separately. No live worker session is replaced
until fresh GETs prove the same bound Fiber service. OTPs are never persisted.
"""
from __future__ import annotations

import copy
from pathlib import Path
import re
import time

import httpx

from workers.jio_web_api import (
    ORIGIN, AUTH_PATH, JioWebApiClient, JioWebError, SessionVault, _mobile, _service_key,
)

LOGIN_PAGE = "/selfcare/login/"
SEND_PATH = "/api/jio-login-service/login/sendOtp"
VERIFY_PATH = "/api/jio-login-service/login/validateOtp"
SELECT_PATH = "/api/jio-login-service/login/validateFiberLogin"
LINK_PATH = "/api/jio-link-account-service/linkaccount/manageLinkedAccounts"
LINKED_PATH = "/api/jio-link-account-service/linkaccount/fetch-linked-accounts/ALL?flowType=SWITCH_ACCOUNT"
CUSTOMER_PATH = "/api/jio-dashboard-service/dashboard/react/customer/"


class OwnerLoginRecovery:
    def __init__(self, vault: SessionVault, *, transport=None, clock=time.time):
        self.vault, self.transport, self.clock = vault, transport, clock
        # The same key protects both files; the login challenge is never used
        # for a customer number-change challenge or uploaded to GitHub.
        self.candidate = object.__new__(SessionVault)
        self.candidate.path = Path(str(vault.path) + ".login.enc")
        self.candidate.fernet = vault.fernet

    def _client(self, state):
        return JioWebApiClient(state, self.candidate.save, transport=self.transport, clock=self.clock)

    def cancel(self) -> dict:
        """Retire unsubmitted owner input; never erase an uncertain POST."""
        with self.vault.locked():
            if self.candidate.path.exists():
                state = self.candidate.load()
                login = state.get("login") or {}
                link = state.get("owner_fiber_link") or {}
                if (login.get("phase") in {"request_uncertain", "verify_uncertain", "select_uncertain"}
                        or link.get("phase") in {"request_uncertain", "verify_uncertain"}):
                    raise JioWebError("web_login_uncertain")
                state["login"] = {"phase": "complete", "disposition": "owner_cancelled"}
                state.pop("owner_fiber_link", None)
                self.candidate.save(state)
            return {"state": "cancelled"}

    def status(self) -> dict:
        """Explicit, read-only reconciliation; never request/submit an OTP."""
        with self.vault.locked():
            original = self.vault.load()
            pending = original.get("pending") or {}
            if pending.get("phase") == "requested" and self.clock() < pending.get("expires_at", 0):
                raise JioWebError("web_challenge_active")
            state = self.candidate.load() if self.candidate.path.exists() else None
            challenge = (state or {}).get("login") or {}
            if state and _service_key(state["service_id"]) != _service_key(original["service_id"]):
                raise JioWebError("web_account_changed")
            if challenge.get("phase") == "requested" and self.clock() < challenge.get("expires_at", 0):
                return {"state": "owner_otp_required", "mobile_last4": challenge.get("mobile", "")[-4:],
                        "expires_at": challenge["expires_at"]}
            link = (state or {}).get("owner_fiber_link") or {}
            if link.get("phase") == "requested" and self.clock() < link.get("expires_at", 0):
                return {"state": "fiber_otp_required", "mobile_last4": link.get("mobile_last4", ""),
                        "expires_at": link["expires_at"]}
            candidate = state if challenge.get("phase") in {
                "authenticated", "verify_uncertain", "select_uncertain",
            } else None
            with self._client(candidate or copy.deepcopy(original)) as api:
                try:
                    # Persist legitimate cookie rotation only to the correct
                    # local vault, never replace the active vault on mismatch.
                    if candidate is None:
                        api.persist = self.vault.save
                    if candidate and link.get("phase") in {"request_uncertain", "verify_uncertain"}:
                        if api._request(AUTH_PATH).get("loginFlag") not in (True, "true"):
                            return {"state": "expired"}
                        if not self._select_linked(api, original):
                            return {"state": "manual_review"}
                    result = api.check_session()
                except JioWebError as exc:
                    if exc.code == "web_session_expired":
                        if candidate and challenge.get("phase") == "authenticated":
                            # A failed separate candidate must not hide a
                            # still-valid original worker session. Unknown
                            # verification phases are deliberately excluded.
                            with JioWebApiClient(copy.deepcopy(original), self.vault.save,
                                                 transport=self.transport, clock=self.clock) as active:
                                try:
                                    result = active.check_session()
                                except JioWebError as original_error:
                                    if original_error.code != "web_session_expired":
                                        raise
                                else:
                                    state["login"] = {"phase": "complete", "disposition": "valid_active_session_reused"}
                                    state.pop("owner_fiber_link", None)
                                    self.candidate.save(state)
                                    return {"state": "connected", **result}
                        return {"state": "expired"}
                    if candidate and exc.code == "web_account_changed" and challenge.get("flow") == "MOBILE":
                        # A fresh auth GET proved the interrupted login; its
                        # Fiber link is still a distinct, explicit next step.
                        challenge["phase"] = "authenticated"
                        api._save()
                        return {"state": "fiber_link_required"}
                    raise
                if candidate:
                    result = self._promote(api, original)
                elif state and challenge.get("phase") == "requested":
                    state["login"] = {"phase": "complete", "disposition": "valid_active_session_reused"}
                    state.pop("owner_fiber_link", None)
                    self.candidate.save(state)
                return {"state": "connected", **result}

    def _post(self, api, path, payload):
        if path not in {SEND_PATH, VERIFY_PATH, SELECT_PATH, LINK_PATH}:
            raise JioWebError("web_response_invalid")
        try:
            response = api.client.post(path, json=payload)
        except httpx.HTTPError:
            raise JioWebError("web_login_uncertain") from None
        api._save()
        if response.status_code == 429:
            raise JioWebError("provider_otp_limit")
        if response.status_code == 403 or 300 <= response.status_code < 400:
            raise JioWebError("web_login_manual")
        try:
            body = response.json()
        except ValueError:
            raise JioWebError("web_login_manual") from None
        if not isinstance(body, dict):
            raise JioWebError("web_response_invalid")
        # Jio's fetch wrapper puts the raw JSON in response.data; it is not
        # a server-side {data: ...} envelope. Its error parser uses errorMessage.
        error = " ".join(str(body.get(k, "")) for k in ("errorCode", "errorMessage", "error", "message")).casefold()
        if any(code in error for code in ("send_otp_locked", "send_otp_currently_locked", "exceeded_max_otp_validation")):
            raise JioWebError("provider_otp_limit")
        if (path == VERIFY_PATH or (path == LINK_PATH and payload.get("eventType") == "ADD_ACCOUNT")) and any(code in error for code in (
            "incorrect otp", "invalid otp", "invalid_otp", "otp_invalid", "verify_otp_failure", "otp_authentication_failed",
        )):
            raise JioWebError("customer_otp_rejected")
        if (response.status_code != 200 or body.get("error") or body.get("errorCode")
                or body.get("errorMessage") or body.get("success") is False
                or str(body.get("status", "")).casefold() in {"error", "failed", "failure"}):
            raise JioWebError("web_login_manual")
        return body

    def _get(self, api, path):
        if path != LINKED_PATH and not re.fullmatch(re.escape(CUSTOMER_PATH) + r"[A-Za-z0-9_-]{1,80}", path):
            raise JioWebError("web_response_invalid")
        try:
            response = api.client.get(path)
        except httpx.HTTPError:
            raise JioWebError("web_read_unavailable") from None
        api._save()
        if response.status_code == 401 or 300 <= response.status_code < 400:
            raise JioWebError("web_session_expired")
        if response.status_code == 403:
            raise JioWebError("web_login_manual")
        if response.status_code == 429:
            raise JioWebError("provider_otp_limit")
        try:
            body = response.json()
        except ValueError:
            raise JioWebError("web_response_invalid") from None
        if (response.status_code != 200 or not isinstance(body, dict)
                or any(body.get(k) for k in ("error", "errorCode", "errorMessage"))):
            raise JioWebError("web_response_invalid")
        return body

    def _select_linked(self, api, original):
        """Only the exact bound Fiber; never choose an arbitrary Mobile row."""
        body = self._get(api, LINKED_PATH)
        groups = body.get("userList")
        if not isinstance(groups, list):
            raise JioWebError("web_response_invalid")
        matches = [row for group in groups if isinstance(group, dict)
                   for row in (group.get("linked") or []) if isinstance(row, dict)
                   and _service_key(row.get("displayServiceId", "")) == _service_key(original["service_id"])]
        if not matches:
            return False
        if len(matches) != 1 or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", str(matches[0].get("partyId", ""))):
            raise JioWebError("web_account_changed")
        self._get(api, CUSTOMER_PATH + str(matches[0]["partyId"]))
        return True

    def start(self, mobile: str, *, flow="JIOFIBER", force=False) -> dict:
        """Explicit owner action only; never send login SMS in a retry loop."""
        mobile = _mobile(mobile)
        if flow not in {"JIOFIBER", "MOBILE"}:
            raise JioWebError("web_login_manual")
        with self.vault.locked():
            original = self.vault.load()
            pending = original.get("pending") or {}
            if pending.get("phase") == "requested" and self.clock() < pending.get("expires_at", 0):
                # Even a harmless-looking profile/login check can disturb an
                # active number-change OTP context. Recovery waits until idle.
                raise JioWebError("web_challenge_active")
            previous = None
            if self.candidate.path.exists():
                previous = self.candidate.load()
                challenge = previous.get("login") or {}
                if _service_key(previous["service_id"]) != _service_key(original["service_id"]):
                    raise JioWebError("web_account_changed")
                if (previous.get("owner_fiber_link") or {}).get("phase") in {"request_uncertain", "verify_uncertain"}:
                    # Login expiry does not resolve a possibly accepted link
                    # mutation. Preserve that evidence for GET reconciliation.
                    raise JioWebError("web_login_uncertain")
                if challenge.get("phase") in {"verify_uncertain", "select_uncertain"}:
                    raise JioWebError("web_login_uncertain")
                if challenge.get("phase") == "authenticated":
                    # A completed Mobile login may be waiting for Fiber
                    # linking. An old local label is not proof that Jio still
                    # accepts it; explicit reconnect can replace it only after
                    # a definitive expired-auth GET (not a network failure).
                    with self._client(previous) as active:
                        auth = active._request(AUTH_PATH)
                        if auth.get("loginFlag") in (True, "true"):
                            return {"state": "fiber_link_required"}
                if challenge.get("phase") != "complete" and self.clock() < challenge.get("expires_at", 0):
                    if challenge.get("phase") == "requested" and challenge.get("mobile") == mobile and challenge.get("flow") == flow:
                        return {"state": "owner_otp_required", "mobile_last4": mobile[-4:]}
                    raise JioWebError("web_challenge_active")
            if not force:
                # Recovery must not become a repeated fresh-login loop that
                # replaces an already valid login (and may log out a browser).
                # Network/access/account errors are NOT evidence of expiry.
                current = copy.deepcopy(original)
                with JioWebApiClient(current, lambda _data: None,
                                     transport=self.transport, clock=self.clock) as active:
                    try:
                        result = active.check_session()
                    except JioWebError as exc:
                        if exc.code != "web_session_expired":
                            raise
                    else:
                        active.persist = self.vault.save
                        active._save()  # keep legitimate cookie rotation
                        if previous and (previous.get("login") or {}).get("phase") in {"requested", "authenticated"}:
                            previous["login"] = {"phase": "complete", "disposition": "valid_active_session_reused"}
                            previous.pop("owner_fiber_link", None)
                            self.candidate.save(previous)
                        return {"state": "already_authenticated", **result}
            state = {"version": 1, "service_id": original["service_id"],
                     "user_agent": original.get("user_agent"), "cookies": [],
                     "login": {"phase": "request_uncertain", "mobile": mobile, "flow": flow,
                               "expires_at": self.clock() + 300}}
            with self._client(state) as api:
                # Normal first-party bootstrap; do not bypass a challenge.
                api.client.headers["Referer"] = ORIGIN + LOGIN_PAGE
                try:
                    page = api.client.get(LOGIN_PAGE)
                except httpx.HTTPError:
                    raise JioWebError("web_read_unavailable") from None
                if page.status_code != 200:
                    raise JioWebError("web_login_manual")
                api._save()
                data = self._post(api, SEND_PATH, {"mobileNumber": mobile,
                                  "loginFlowType": flow, "alternateNumber": ""})
                if data.get("linkedServiceIdMap") or not isinstance(data.get("maskedValue"), str) or not data["maskedValue"]:
                    raise JioWebError("web_login_manual")
                state["login"]["phase"] = "requested"
                api._save()
            return {"state": "owner_otp_required", "mobile_last4": mobile[-4:]}

    def _promote(self, api, original):
        result = api.check_session()  # full service binding, not just loginFlag
        merged = copy.deepcopy(original)
        merged["cookies"] = copy.deepcopy(api.session["cookies"])
        merged["user_agent"] = api.session.get("user_agent")
        merged["login_recovered_at"] = self.clock()
        pending = merged.get("pending") or {}
        if (pending.get("phase") in {"verify_uncertain", "verify_accepted"}
                and api._checked_mobile == pending.get("mobile")):
            merged["api_number_change_verified"] = True
            merged["pending"] = None
        # Keep any unconfirmed mutation; a new login is NOT its success proof.
        self.vault.save(merged)
        api.session["login"] = {"phase": "complete"}
        api.session.pop("owner_fiber_link", None)
        api._save()
        return result

    def finish(self, otp: str | None = None) -> dict:
        """Restart after an uncertain response performs GET reconciliation only."""
        if otp is not None and not re.fullmatch(r"[0-9]{6}", otp):
            raise JioWebError("invalid_otp")
        with self.vault.locked():
            original = self.vault.load()
            state = self.candidate.load()
            if _service_key(original["service_id"]) != _service_key(state["service_id"]):
                raise JioWebError("web_account_changed")
            challenge = state.get("login") or {}
            with self._client(state) as api:
                api.client.headers["Referer"] = ORIGIN + LOGIN_PAGE
                if challenge.get("phase") == "requested":
                    if self.clock() >= challenge.get("expires_at", 0) or otp is None:
                        raise JioWebError("web_login_context_missing")
                    challenge["phase"] = "verify_uncertain"
                    api._save()
                    try:
                        data = self._post(api, VERIFY_PATH, {"otp": otp})
                    except JioWebError as exc:
                        if exc.code == "customer_otp_rejected":
                            challenge["phase"] = "requested"
                            api._save()
                        raise
                    addresses = data.get("jioFiberAddresssMap")
                    if addresses:
                        if not isinstance(addresses, list):
                            raise JioWebError("web_login_manual")
                        matches = [item for item in addresses if isinstance(item, dict)
                                   and _service_key(item.get("serviceId", "")) == _service_key(original["service_id"])]
                        if len(matches) != 1:
                            raise JioWebError("web_account_changed")
                        challenge["phase"] = "select_uncertain"
                        api._save()
                        self._post(api, SELECT_PATH, {"serviceId": matches[0]["serviceId"]})
                    challenge["phase"] = "authenticated"
                    api._save()
                elif challenge.get("phase") not in {"verify_uncertain", "select_uncertain", "authenticated", "complete"}:
                    raise JioWebError("web_login_context_missing")
                try:
                    return {"state": "connected", **self._promote(api, original)}
                except JioWebError as exc:
                    if exc.code == "web_account_changed" and challenge.get("flow") == "MOBILE":
                        return {"state": "fiber_link_required"}
                    raise

    def link_start(self) -> dict:
        """Owner-confirmed normal Fiber linking; never resend in a loop."""
        with self.vault.locked():
            original = self.vault.load()
            pending = original.get("pending") or {}
            if pending.get("phase") == "requested" and self.clock() < pending.get("expires_at", 0):
                raise JioWebError("web_challenge_active")
            state = self.candidate.load()
            if (_service_key(state["service_id"]) != _service_key(original["service_id"])
                    or (state.get("login") or {}).get("phase") != "authenticated"):
                raise JioWebError("web_login_context_missing")
            link = state.get("owner_fiber_link") or {}
            if link.get("phase") == "requested" and self.clock() < link.get("expires_at", 0):
                return {"state": "fiber_otp_required", "mobile_last4": link.get("mobile_last4", ""),
                        "expires_at": link["expires_at"]}
            if link.get("phase") in {"request_uncertain", "verify_uncertain"}:
                raise JioWebError("web_login_uncertain")
            with self._client(state) as api:
                if api._request(AUTH_PATH).get("loginFlag") not in (True, "true"):
                    raise JioWebError("web_session_expired")
                if self._select_linked(api, original):
                    return {"state": "connected", **self._promote(api, original)}
                service = _service_key(original["service_id"])
                if not re.fullmatch(r"[0-9]{10}|[0-9]{12}", service):
                    raise JioWebError("web_account_changed")
                state["owner_fiber_link"] = {"phase": "request_uncertain", "expires_at": self.clock() + 300,
                                              "bound_service_id": original["service_id"]}
                api._save()
                data = self._post(api, LINK_PATH, {"eventType": "SERVICEID", "value": service, "flowType": "FIBER"})
                masked = data.get("maskedMobileNo")
                if not isinstance(masked, str) or not masked:
                    raise JioWebError("web_login_manual")
                suffix = re.search(r"[0-9]{4}$", masked)
                state["owner_fiber_link"].update(phase="requested", mobile_last4=suffix.group() if suffix else "")
                api._save()
                return {"state": "fiber_otp_required", "mobile_last4": state["owner_fiber_link"]["mobile_last4"],
                        "expires_at": state["owner_fiber_link"]["expires_at"]}

    def link_finish(self, otp: str | None = None) -> dict:
        if otp is not None and not re.fullmatch(r"[0-9]{6}", otp):
            raise JioWebError("invalid_otp")
        with self.vault.locked():
            original, state = self.vault.load(), self.candidate.load()
            link = state.get("owner_fiber_link") or {}
            if (_service_key(state["service_id"]) != _service_key(original["service_id"])
                    or _service_key(link.get("bound_service_id", "")) != _service_key(original["service_id"])):
                raise JioWebError("web_account_changed")
            with self._client(state) as api:
                if link.get("phase") == "requested":
                    if otp is None or self.clock() >= link.get("expires_at", 0):
                        raise JioWebError("web_login_context_missing")
                    link["phase"] = "verify_uncertain"
                    api._save()
                    try:
                        self._post(api, LINK_PATH, {"eventType": "ADD_ACCOUNT", "value": otp, "flowType": "FIBER"})
                    except JioWebError as exc:
                        if exc.code == "customer_otp_rejected":
                            link["phase"] = "requested"
                            api._save()
                        raise
                elif link.get("phase") not in {"request_uncertain", "verify_uncertain"}:
                    raise JioWebError("web_login_context_missing")
                # An acknowledgement/addressMap is not proof. If Jio requires
                # another account-selection POST, use its normal website UI
                # instead of guessing a provider-defined eventType.
                if not self._select_linked(api, original):
                    raise JioWebError("web_login_manual")
                return {"state": "connected", **self._promote(api, original)}
