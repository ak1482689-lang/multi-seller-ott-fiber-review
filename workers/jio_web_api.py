"""Authenticated Jio web RMN flow, independent of Android/ADB.

The protocol was observed in the owner's Jio HAR. It is not a public API
contract. Sessions and pending requests are encrypted; responses never go to
logs. A successful OTP response alone is not proof of a number update.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
import getpass
import hashlib
import hmac
from http.cookies import SimpleCookie
import json
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Callable
from urllib.parse import urlsplit

from cryptography.fernet import Fernet, InvalidToken
import httpx

ORIGIN = "https://www.jio.com"
AUTH_PATH = "/api/jio-authenticate-service/authenticate/authJsonData"
SETTINGS_PATH = "/api/jio-dashboard-service/dashboard/react/settings"
PROFILE_PATH = "/api/jio-customerprofile-service/customerprofile/retrieveCustomer"
UPDATE_PATH = "/api/jio-customerprofile-service/customerprofile/updateCustomer"
OTP_REQUESTED = "otp_requested"
MOBILE_ALREADY_REGISTERED = "mobile_already_registered"
PROFILE_POLL_INITIAL_SECONDS = 0.2
PROFILE_POLL_MAX_SECONDS = 0.2
PROFILE_CONFIRMATION_READ_LIMIT = 20
PROFILE_CONFIRMATION_BUDGET_SECONDS = 20

MESSAGES = {
    "web_session_missing": "Import an authenticated Jio HAR with cookies into the encrypted session vault.",
    "web_session_invalid": "The encrypted Jio session is invalid. Import a new authenticated session.",
    "web_session_expired": "The Jio web session expired. Recover owner login with login-start/login-verify, or import a refreshed website session.",
    "web_access_blocked": "Jio rejected web API access. Check the normal Jio website login.",
    "web_account_changed": "The selected Jio service differs from the service bound to this session.",
    "web_response_invalid": "Jio returned an unexpected response; this action was not confirmed.",
    "web_read_unavailable": "Jio profile could not be read. Retry the read before proceeding.",
    "web_otp_request_uncertain": "The OTP request outcome is uncertain. No duplicate request was sent.",
    "web_otp_context_missing": "No confirmed OTP request for this number is available in this session.",
    "web_update_pending": "Jio has not yet confirmed the new registered number in the profile.",
    "web_previous_update_pending": "A previous number update is unresolved. Check its profile result first.",
    "web_vault_write_failed": "The encrypted Jio session could not be saved; no new action can proceed.",
    "web_challenge_active": "The current Jio API OTP window must finish before the backend can switch.",
    "web_mode_unverified": "Complete a verified API registered-number change on the test account before enabling this backend.",
    "provider_otp_limit": "Jio's OTP limit is active. Wait before requesting another OTP.",
    "customer_otp_rejected": "The Jio OTP was rejected. Enter the correct six-digit OTP.",
    "provider_otp_expired": "Jio explicitly reported that this OTP expired. Request one fresh Jio OTP.",
    "invalid_mobile": "Enter a valid ten-digit Indian mobile number.",
    "invalid_otp": "Enter only the six-digit Jio OTP.",
    "web_session_busy": "Another Jio session action is running. Wait and retry; nothing was submitted.",
    "web_login_required": "Owner Jio login verification is required. Use login-start or the normal Jio website.",
    "web_login_uncertain": "The login response is uncertain. Check the session before any manual retry.",
    "web_login_context_missing": "No active owner login challenge is available. Start a fresh owner login.",
    "web_login_manual": "Jio requires an additional website verification or account-selection step. Complete normal website login.",
    "web_test_close_blocked": "Only an owner-reviewed ad-hoc test attempt can be closed; an order-bound attempt must remain protected.",
}


class JioWebError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(MESSAGES[code])


def _mobile(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[6-9][0-9]{9}", value):
        raise JioWebError("invalid_mobile")
    return value


def _service_key(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value).casefold())


def _har_json(entry: dict) -> dict:
    content = (entry.get("response") or {}).get("content") or {}
    try:
        text = content.get("text", "")
        if content.get("encoding") == "base64":
            text = base64.b64decode(text, validate=True).decode("utf-8")
        result = json.loads(text)
        return result if isinstance(result, dict) else {}
    except (ValueError, TypeError, UnicodeError):
        return {}


def session_from_har(path: Path) -> dict:
    """Only first-party Jio cookies; never import an OTP or profile/address."""
    try:
        if path.stat().st_size > 50_000_000:
            raise JioWebError("web_session_invalid")
        entries = json.loads(path.read_text(encoding="utf-8-sig"))["log"]["entries"]
    except (OSError, ValueError, KeyError, TypeError):
        raise JioWebError("web_session_invalid") from None
    cookies: dict[str, dict] = {}
    service_id = None
    user_agent = "JioWebNumberClient/1.0"
    for entry in entries:
        request = entry.get("request") or {}
        uri = urlsplit(request.get("url", ""))
        if uri.scheme != "https" or uri.netloc != "www.jio.com" or not uri.path.startswith("/api/"):
            continue
        headers = {str(h.get("name", "")).lower(): str(h.get("value", ""))
                   for h in request.get("headers", [])}
        agent = headers.get("user-agent", "")
        if agent and len(agent) <= 512 and "\n" not in agent and "\r" not in agent:
            user_agent = agent
        for cookie in request.get("cookies", []):
            name, value = cookie.get("name"), cookie.get("value")
            if isinstance(name, str) and isinstance(value, str) and name and len(value) <= 16_384:
                cookies[name] = {"name": name, "value": value, "path": "/", "secure": True}
        raw = headers.get("cookie", "")
        if raw:
            parsed = SimpleCookie()
            try:
                parsed.load(raw)
            except Exception:
                raise JioWebError("web_session_invalid") from None
            for name, morsel in parsed.items():
                cookies[name] = {"name": name, "value": morsel.value, "path": "/", "secure": True}
        if uri.path == SETTINGS_PATH and (entry.get("response") or {}).get("status") == 200:
            found = (_har_json(entry).get("userDetail") or {}).get("displayServiceId")
            if isinstance(found, str) and _service_key(found):
                service_id = found
    if not cookies:
        raise JioWebError("web_session_missing")
    if not service_id or len(cookies) > 256:
        raise JioWebError("web_session_invalid")
    return {"version": 1, "service_id": service_id, "user_agent": user_agent,
            "cookies": list(cookies.values()), "pending": None}


class SessionVault:
    def __init__(self, path: Path, key: str):
        self.path = path
        try:
            self.fernet = Fernet(key.encode("ascii"))
        except (ValueError, UnicodeError):
            raise JioWebError("web_session_invalid") from None

    def load(self) -> dict:
        try:
            data = json.loads(self.fernet.decrypt(self.path.read_bytes()))
            if data.get("version") != 1 or not data.get("service_id") or not data.get("cookies"):
                raise JioWebError("web_session_invalid")
            return data
        except FileNotFoundError:
            raise JioWebError("web_session_missing") from None
        except (OSError, InvalidToken, ValueError, TypeError, AttributeError):
            raise JioWebError("web_session_invalid") from None

    def save(self, data: dict) -> None:
        temporary = None
        try:
            encrypted = self.fernet.encrypt(json.dumps(data, separators=(",", ":")).encode("utf-8"))
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=self.path.parent, prefix=".jio-vault-", delete=False) as output:
                temporary = output.name
                output.write(encrypted)
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, self.path)
        except OSError:
            raise JioWebError("web_vault_write_failed") from None
        finally:
            if temporary and os.path.exists(temporary):
                try:
                    os.unlink(temporary)
                except OSError:
                    pass

    @contextmanager
    def locked(self):
        """Cross-process lock, including CLI recovery and the scheduled worker.

        File existence is not the lock: the OS releases it after a crash. Do
        not wait behind a live OTP action or overwrite its newer checkpoint.
        """
        handle = None
        acquired = False
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            handle = open(str(self.path) + ".lock", "a+b")
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            try:
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise JioWebError("web_session_busy") from None
            acquired = True
            yield self
        except OSError:
            raise JioWebError("web_vault_write_failed") from None
        finally:
            if handle:
                if acquired:
                    handle.seek(0)
                    if os.name == "nt":
                        import msvcrt
                        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                    else:
                        import fcntl
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                handle.close()


class JioConnectionPool(httpx.BaseTransport):
    """Worker-owned keep-alive sockets, never a shared cookie/session jar."""

    def __init__(self, transport=None):
        self.transport = transport or httpx.HTTPTransport(
            retries=0, limits=httpx.Limits(max_connections=2, max_keepalive_connections=2,
                                         keepalive_expiry=300))

    def handle_request(self, request):
        return self.transport.handle_request(request)

    def close(self):
        # A per-action client closes, but the worker owns the connection pool.
        # Every action still loads the current encrypted vault and fresh jar.
        pass

    def shutdown(self):
        self.transport.close()


class JioWebApiClient:
    def __init__(self, session: dict, persist: Callable[[dict], None], *, transport=None,
                 clock=time.time, sleep=time.sleep, otp_timeout=900,
                 performance_clock=time.perf_counter):
        self.session = session
        self.persist = persist
        self.clock, self.sleep, self.otp_timeout = clock, sleep, otp_timeout
        self.performance_clock = performance_clock
        self._action_started = None
        self.timings = []  # bounded, secret-free, memory-only diagnostic data
        jar = httpx.Cookies()
        for cookie in session.get("cookies", []):
            jar.set(cookie["name"], cookie["value"], domain="www.jio.com", path=cookie.get("path", "/"))
        self.client = httpx.Client(
            base_url=ORIGIN, cookies=jar, transport=transport,
            timeout=httpx.Timeout(20, connect=10), follow_redirects=False,
            headers={"Accept": "application/json", "Origin": ORIGIN,
                     "Referer": ORIGIN + "/selfcare/dashboard/settings/",
                     "User-Agent": session.get("user_agent") or "JioWebNumberClient/1.0"},
        )

    @classmethod
    def from_vault(cls, vault: SessionVault, **kwargs):
        api = cls(vault.load(), vault.save, **kwargs)
        candidate = object.__new__(SessionVault)
        candidate.path = Path(str(vault.path) + ".login.enc")
        candidate.fernet = vault.fernet
        try:
            if candidate.path.exists():
                api._login_recovery_active = (candidate.load().get("login") or {}).get("phase") != "complete"
        except Exception:
            api.client.close()
            raise
        return api

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.client.close()

    def _save(self):
        started = self.performance_clock()
        self.session["cookies"] = [
            {"name": c.name, "value": c.value, "path": c.path, "secure": True}
            for c in self.client.cookies.jar if c.domain.lstrip(".") in {"jio.com", "www.jio.com"}
        ]
        try:
            self.persist(self.session)
        finally:
            self._record_timing("vault_write", started)

    def _record_timing(self, stage, started, **fields):
        self.timings.append({"stage": stage,
                             "elapsed_ms": round((self.performance_clock() - started) * 1000, 2),
                             **fields})
        del self.timings[:-128]

    def _callback(self, callback, stage):
        if callback is not None:
            started = self.performance_clock()
            try:
                callback()
            finally:
                self._record_timing(stage, started)

    def _cookie_fingerprint(self) -> str:
        # Stored only inside the encrypted pending record. A new owner login
        # or imported session cannot silently inherit another login's OTP.
        # Match the vault loader's name/path canonicalization even when Jio
        # rotates a cookie between parent/subdomain scopes in one response.
        values = {(c.name, c.path): c.value for c in self.client.cookies.jar
                  if c.domain.lstrip(".") in {"jio.com", "www.jio.com"}}
        cookies = sorted((name, value, path) for (name, path), value in values.items())
        return hashlib.sha256(json.dumps(cookies, separators=(",", ":")).encode()).hexdigest()

    def _bind_challenge(self, pending: dict) -> None:
        pending.update({"bound_service_id": self.session["service_id"],
                        "cookie_fingerprint": self._cookie_fingerprint()})

    def _require_challenge_context(self, pending: dict, *, customer_deadline_accepted=False) -> str:
        # Account and full previous number were checked BEFORE requesting the
        # OTP. Rechecking the profile here can reset Jio's server-side pending
        # request, as observed in the owner-approved diagnostic. Validate the
        # encrypted, short-lived service/cookie binding instead; confirmation
        # after verification still requires a fresh full account/profile read.
        if _service_key(pending.get("bound_service_id", "")) != _service_key(self.session["service_id"]):
            raise JioWebError("web_otp_context_missing")
        fingerprint = pending.get("cookie_fingerprint")
        if not isinstance(fingerprint, str) or not hmac.compare_digest(fingerprint, self._cookie_fingerprint()):
            raise JioWebError("web_otp_context_missing")
        if customer_deadline_accepted is not True and self.clock() >= pending.get("expires_at", 0):
            raise JioWebError("web_otp_context_missing")
        return _mobile(pending.get("previous_mobile"))

    def _request(self, path: str, *, payload=None) -> dict:
        if path not in {AUTH_PATH, SETTINGS_PATH, PROFILE_PATH, UPDATE_PATH}:
            raise JioWebError("web_response_invalid")
        started = self.performance_clock()
        label = {AUTH_PATH: "authentication", SETTINGS_PATH: "service_binding",
                 PROFILE_PATH: "profile", UPDATE_PATH: "number_update"}[path]
        dispatch_ms = (round((started - self._action_started) * 1000, 2)
                       if payload is not None and self._action_started is not None else None)
        try:
            # Standard revalidation headers, not a guessed alternate endpoint.
            # A stale cached profile must not hide a completed provider update.
            response = (self.client.get(path, headers={"Cache-Control": "no-cache", "Pragma": "no-cache"})
                        if payload is None and path == PROFILE_PATH else
                        self.client.get(path) if payload is None else self.client.post(path, json=payload))
        except httpx.HTTPError:
            self._record_timing("http", started, endpoint=label,
                                method="GET" if payload is None else "POST", status=None,
                                dispatch_ms=dispatch_ms)
            raise JioWebError("web_otp_request_uncertain" if payload is not None else "web_read_unavailable") from None
        age = response.headers.get("age", "")
        self._record_timing("http", started, endpoint=label,
                            method="GET" if payload is None else "POST", status=response.status_code,
                            dispatch_ms=dispatch_ms,
                            cache_age_seconds=int(age) if age.isascii() and age.isdigit() and len(age) < 10 else None,
                            cache_hit="hit" in response.headers.get("x-cache", "").casefold())
        cookies = [{"name": c.name, "value": c.value, "path": c.path, "secure": True}
                   for c in self.client.cookies.jar if c.domain.lstrip(".") in {"jio.com", "www.jio.com"}]
        if payload is not None or cookies != self.session.get("cookies"):
            # Reads with unchanged cookies need no redundant encrypted fsync.
            # Every mutating boundary and any legitimate rotation still saves.
            self._save()
        if response.status_code == 401 or 300 <= response.status_code < 400:
            raise JioWebError("web_session_expired")
        if response.status_code == 403:
            raise JioWebError("web_access_blocked")
        if response.status_code == 429:
            raise JioWebError("provider_otp_limit")
        try:
            body = response.json()
        except ValueError:
            raise JioWebError("web_response_invalid") from None
        if not isinstance(body, dict):
            raise JioWebError("web_response_invalid")
        # Never expose the provider body. Count a wrong OTP only on a clear
        # provider rejection, not on a timeout, HTML page, or generic failure.
        error = " ".join(str(body.get(k, "")) for k in ("errorCode", "errorMessage", "error", "message")).casefold()
        if payload is not None:
            # Secret-free protocol evidence for live test diagnostics. Keep
            # POST metadata across subsequent profile GETs; never store OTP,
            # phone, cookies, provider message or reference value here.
            self.last_mutation_metadata = {
                "http_status": response.status_code,
                "event_type": payload.get("eventType"),
                "error_fields": [key for key in ("error", "errorCode", "errorMessage", "message") if body.get(key)],
                "has_otp_flag": "otpFlag" in body,
                "reference_present": bool(body.get("refNumber")),
            }
        # Codes surfaced by the website's RegisteredMobileNumber/VerifyOtp UI.
        # An explicit quota rejection must not count as an incorrect OTP.
        if any(code in error for code in (
            "send_otp_locked_msg", "send_otp_currently_locked", "exceeded_max_otp_validation",
        )):
            raise JioWebError("provider_otp_limit")
        verifying_otp = payload and payload.get("eventType") == "REG_MOBILE_NO_OTP"
        ambiguous_expiry = any(marker in error for marker in ("invalid or expired", "incorrect or expired", "invalid/expired"))
        if verifying_otp and not ambiguous_expiry and any(marker in error for marker in (
            "otp_expired", "otp expired", "otp has expired", "otp is expired", "otp_expiry",
        )):
            raise JioWebError("provider_otp_expired")
        if verifying_otp and any(
            text in error for text in (
                "invalid otp", "incorrect otp", "otp_invalid", "invalid_otp",
                "verify_otp_failure", "otp_authentication_failed",
            )
        ):
            raise JioWebError("customer_otp_rejected")
        if (response.status_code != 200 or body.get("error") or body.get("errorCode") or body.get("errorMessage")
                or body.get("success") is False or str(body.get("status", "")).casefold() in {"error", "failed", "failure"}):
            raise JioWebError("web_response_invalid")
        return body

    def profile(self) -> str:
        pending = self.session.get("pending") or {}
        if pending.get("phase") == "requested" and self.clock() < pending.get("expires_at", 0):
            raise JioWebError("web_challenge_active")
        body = self._request(PROFILE_PATH)
        values = [str(field.get("entityValue", "")) for field in body.get("customerDataList", [])
                  if isinstance(field, dict) and field.get("entityType") == "REG_MOBILE_NO"]
        if len(values) != 1:
            raise JioWebError("web_response_invalid")
        digits = re.sub(r"\D", "", values[0])
        if digits.startswith("91") and len(digits) == 12:
            digits = digits[2:]
        return _mobile(digits)

    def _check_bound_service(self):
        settings = self._request(SETTINGS_PATH)
        service_id = (settings.get("userDetail") or {}).get("displayServiceId")
        if not service_id or _service_key(service_id) != _service_key(self.session["service_id"]):
            raise JioWebError("web_account_changed")
        return service_id

    def check_session(self) -> dict:
        pending = self.session.get("pending") or {}
        if pending.get("phase") == "requested" and self.clock() < pending.get("expires_at", 0):
            raise JioWebError("web_challenge_active")
        auth = self._request(AUTH_PATH)
        if auth.get("loginFlag") is not True and auth.get("loginFlag") != "true":
            raise JioWebError("web_session_expired")
        service_id = self._check_bound_service()
        mobile = self.profile()
        self._checked_mobile = mobile
        return {"authenticated": True, "service_last4": _service_key(service_id)[-4:], "mobile_last4": mobile[-4:]}

    def ensure_idle_context(self, *, require_auth=True) -> dict:
        """Read-only reconciliation before switching, never replay a POST."""
        pending = self.session.get("pending") or {}
        if pending.get("phase") == "requested" and self.clock() < pending.get("expires_at", 0):
            # A mode-change/read must not destroy an in-progress OTP window.
            raise JioWebError("web_challenge_active")
        # Returning to the phone must remain possible when web login expires,
        # provided there is no unresolved mutation. A naturally expired,
        # unsubmitted challenge cannot have changed the registered number.
        if not require_auth and (not pending or (
            pending.get("phase") == "requested" and self.clock() >= pending.get("expires_at", 0)
        )):
            if pending:
                self.session["pending"] = None
                self._save()
            return {"idle": True}
        result = self.check_session()
        if not pending:
            if require_auth and self.session.get("api_number_change_verified") is not True:
                raise JioWebError("web_mode_unverified")
            return result
        phase = pending.get("phase")
        if phase in {"verify_uncertain", "verify_accepted"}:
            if self._checked_mobile != pending.get("mobile"):
                raise JioWebError("web_previous_update_pending")
            self.session["api_number_change_verified"] = True
        elif phase == "request_uncertain":
            raise JioWebError("web_otp_request_uncertain")
        elif phase == "requested":
            if self.clock() < pending.get("expires_at", 0):
                raise JioWebError("web_challenge_active")
        else:
            raise JioWebError("web_session_invalid")
        self.session["pending"] = None
        self._save()
        if require_auth and self.session.get("api_number_change_verified") is not True:
            raise JioWebError("web_mode_unverified")
        return result

    def approve_confirmed_test(self, *, before_save=None) -> dict:
        """Explicit operator release of a genuinely confirmed diagnostic.

        This does not infer success from an HTTP acknowledgement. The encrypted
        flag is written only by a completed full-number test; ordinary mode
        validation continues to reject it until this deliberate release.
        Only fresh GETs run here: no login, SMS or number-change POST.
        """
        if self.session.get("diagnostic_number_change_confirmed") is not True:
            raise JioWebError("web_mode_unverified")
        if getattr(self, "_login_recovery_active", False):
            raise JioWebError("web_login_required")
        pending = self.session.get("pending")
        if pending:
            raise JioWebError("web_previous_update_pending")
        result = self.check_session()  # full auth + exact bound Fiber service
        if before_save is not None:
            before_save()
        self.session["api_number_change_verified"] = True
        self.session["production_api_approval"] = {
            "source": "owner_reviewed_confirmed_test", "approved_at": self.clock(),
            "service_id": self.session["service_id"],
        }
        self._save()
        return result

    def challenge_active(self, mobile: str, *, request_id: str | None) -> bool:
        pending = self.session.get("pending") or {}
        if (getattr(self, "_login_recovery_active", False) or not request_id
                or pending.get("request_id") != request_id
                or pending.get("mobile") != _mobile(mobile)
                or pending.get("phase") != "requested"):
            return False
        try:
            self._require_challenge_context(pending)
        except JioWebError:
            return False
        return True

    def close_test_attempt(self, expected_current: str) -> dict:
        """Explicit owner review only, not automatic timeout/success inference.

        Preserve the complete encrypted attempt history. Never allow this
        diagnostic action to abandon a paid order's request identity.
        """
        expected_current = _mobile(expected_current)
        pending = self.session.get("pending") or {}
        if (pending.get("request_id") is not None
                or pending.get("phase") not in {"verify_accepted", "verify_uncertain"}):
            raise JioWebError("web_test_close_blocked")
        result = self.check_session()
        if self._checked_mobile != expected_current:
            raise JioWebError("web_account_changed")
        if self._checked_mobile == pending.get("mobile"):
            self.session["api_number_change_verified"] = True
            disposition = "profile_confirmed"
        elif self._checked_mobile == pending.get("previous_mobile"):
            disposition = "owner_closed_unconfirmed_test"
        else:
            raise JioWebError("web_account_changed")
        self.session.setdefault("manual_test_history", []).append({
            "attempt": dict(pending), "disposition": disposition,
            "reviewed_at": self.clock(), "observed_mobile": self._checked_mobile,
        })
        self.session["pending"] = None
        self._save()
        return {**result, "disposition": disposition}

    def request_otp(self, mobile: str, *, before_input=None, before_submit=None,
                    allow_current_otp_resend=False, request_id=None) -> str:
        self._action_started = self.performance_clock()
        mobile = _mobile(mobile)
        if getattr(self, "_login_recovery_active", False):
            raise JioWebError("web_login_required")
        self._callback(before_input, "input_fence")
        pending = self.session.get("pending") or {}
        phase = pending.get("phase")
        active = phase == "requested" and self.clock() < pending.get("expires_at", 0)
        if active:
            if pending.get("request_id") is not None and request_id is None:
                raise JioWebError("web_otp_context_missing")
            current = self._require_challenge_context(pending)
        else:
            self.check_session()
            current = self._checked_mobile
        if current == mobile:
            return MOBILE_ALREADY_REGISTERED
        if phase in {"verify_uncertain", "verify_accepted"}:
            if current == pending.get("mobile"):
                self.session["pending"] = None
                self._save()
            else:
                raise JioWebError("web_previous_update_pending")
        elif phase == "request_uncertain":
            raise JioWebError("web_otp_request_uncertain")
        elif (phase == "requested" and pending.get("mobile") == mobile
              and self.clock() < pending.get("expires_at", 0)
              and (request_id == pending.get("request_id")
                   or (request_id is None and not allow_current_otp_resend))):
            return OTP_REQUESTED
        self._callback(before_submit, "submit_checkpoint")
        resend = bool(allow_current_otp_resend and active
                      and pending.get("mobile") == mobile
                      and pending.get("previous_mobile") == current)
        request_event = "REG_MOBILE_NO_OTP_RESEND" if resend else "REG_MOBILE_NO"
        self.session["pending"] = {"mobile": mobile, "previous_mobile": current,
                                   "phase": "request_uncertain", "started_at": self.clock(),
                                   "request_id": request_id}
        self._save()
        if before_input:
            try:
                self._callback(before_input, "input_fence")
            except Exception:
                self.session["pending"] = None
                self._save()
                raise
        try:
            body = self._request(UPDATE_PATH, payload={"eventType": request_event, "value": None if resend else mobile})
        except JioWebError as exc:
            if exc.code in {"provider_otp_limit", "web_session_expired", "web_access_blocked"}:
                self.session["pending"] = None
                self._save()
            raise
        if body.get("eventType") != request_event or body.get("otpFlag") is not True:
            raise JioWebError("web_otp_request_uncertain")
        self.session["pending"].update({"phase": "requested", "expires_at": self.clock() + self.otp_timeout})
        self._bind_challenge(self.session["pending"])
        self._save()
        return OTP_REQUESTED

    def verify_otp(self, mobile: str, otp: str, *, before_input=None, before_submit=None,
                   after_submit=None, on_rejection=None, submitted_before=False,
                   poll_attempts=PROFILE_CONFIRMATION_READ_LIMIT, request_id=None,
                   customer_deadline_accepted=False) -> None:
        self._action_started = self.performance_clock()
        mobile = _mobile(mobile)
        if not isinstance(otp, str) or not re.fullmatch(r"[0-9]{6}", otp):
            raise JioWebError("invalid_otp")
        if getattr(self, "_login_recovery_active", False):
            raise JioWebError("web_login_required")
        self._callback(before_input, "input_fence")
        pending = self.session.get("pending") or {}
        # Validate order/generation BEFORE any read or mutation. Do not let an
        # already-registered number clear another order's pending request.
        if pending and request_id != pending.get("request_id"):
            raise JioWebError("web_otp_context_missing")
        if pending and pending.get("mobile") != mobile:
            raise JioWebError("web_otp_context_missing")
        if pending.get("phase") == "requested" and submitted_before:
            # The durable job says a POST may already have reached Jio. Mark
            # read-only recovery before checking the account; never replay it.
            pending["phase"] = "verify_uncertain"
            self._save()
        active = pending.get("phase") == "requested" and not submitted_before
        if active:
            # The worker may have accepted this exact generation before its
            # customer deadline. Its per-input ownership fence still runs;
            # elapsed local time alone does not prove provider OTP expiry.
            self._checked_mobile = self._require_challenge_context(
                pending, customer_deadline_accepted=customer_deadline_accepted)
        else:
            self.check_session()
        if not active and self._checked_mobile == mobile:
            if pending.get("mobile") == mobile and pending.get("phase") in {"verify_uncertain", "verify_accepted"}:
                self.session["api_number_change_verified"] = True
            self.session["pending"] = None
            self._save()
            return
        if request_id is not None and pending.get("request_id") != request_id:
            raise JioWebError("web_otp_context_missing")
        if pending.get("mobile") != mobile or pending.get("phase") not in {"requested", "verify_uncertain", "verify_accepted"}:
            raise JioWebError("web_otp_context_missing")
        if pending["phase"] == "requested":
            if pending.get("provider_otp_expired") is True:
                raise JioWebError("provider_otp_expired")
            if submitted_before:
                # DB checkpoint says the worker may have submitted already.
                # Observe the profile rather than resubmitting after a crash.
                pending["phase"] = "verify_uncertain"
                self._save()
            else:
                if customer_deadline_accepted is not True and self.clock() >= pending.get("expires_at", 0):
                    raise JioWebError("web_otp_context_missing")
                self._callback(before_submit, "submit_checkpoint")
                pending["phase"] = "verify_uncertain"
                self._save()
                self._callback(before_input, "input_fence")
                try:
                    body = self._request(UPDATE_PATH, payload={"eventType": "REG_MOBILE_NO_OTP", "value": otp})
                except JioWebError as exc:
                    if exc.code in {"customer_otp_rejected", "provider_otp_expired"}:
                        pending["phase"] = "requested"
                        if exc.code == "provider_otp_expired":
                            pending["provider_otp_expired"] = True
                        # The response may legitimately rotate Jio cookies.
                        # Keep this same confirmed request, never generate a
                        # second OTP or fetch the profile before correction.
                        self._bind_challenge(pending)
                        self._save()
                        if exc.code == "customer_otp_rejected":
                            self._callback(on_rejection, "rejection_checkpoint")
                        raise
                    if exc.code not in {"web_otp_request_uncertain", "web_response_invalid"}:
                        raise
                else:
                    if (body.get("eventType") == "REG_MOBILE_NO_OTP" and body.get("otpFlag") is False
                            and isinstance(body.get("refNumber"), str) and body["refNumber"].strip()):
                        pending.update({"phase": "verify_accepted", "reference": body["refNumber"]})
                        self._save()
                        self._callback(after_submit, "accepted_checkpoint")
        # Confirm the same full bound service after submitting; an OTP
        # acknowledgement alone is still not a successful number change.
        accepted_now = active and pending.get("phase") == "verify_accepted"
        if active and not accepted_now:
            self.check_session()  # uncertain response: retain full recovery checks
        # Short, active-order burst only; never an unbounded background poll
        # or repeat OTP POST. Stop starting reads after this budget is spent.
        attempts = max(1, min(poll_attempts, PROFILE_CONFIRMATION_READ_LIMIT))
        deadline = self.performance_clock() + PROFILE_CONFIRMATION_BUDGET_SECONDS
        for attempt in range(attempts):
            if attempt and self.performance_clock() >= deadline:
                break
            self._callback(before_input, "input_fence")
            current = self.profile() if accepted_now or attempt > 0 else self._checked_mobile
            self.timings.append({"stage": "profile_observation", "attempt": attempt + 1,
                                 "target_confirmed": current == mobile})
            del self.timings[:-128]
            if current == mobile:
                if accepted_now:
                    # Check the full bound service before success. The accepted
                    # authenticated POST already checked session validity; do
                    # not spend two GETs before the first fresh profile read.
                    self._check_bound_service()
                self.session["api_number_change_verified"] = True
                self.session["pending"] = None
                self._save()
                return
            if current != pending.get("previous_mobile"):
                raise JioWebError("web_account_changed")
            if attempt + 1 < attempts:
                started = self.performance_clock()
                remaining = deadline - started
                if remaining <= 0:
                    break
                delay = min(PROFILE_POLL_INITIAL_SECONDS * (2 ** min(attempt, 4)),
                            PROFILE_POLL_MAX_SECONDS, remaining)
                self.sleep(delay)
                self._record_timing("confirmation_wait", started, requested_ms=round(delay * 1000))
        raise JioWebError("web_update_pending")


def main(argv=None) -> int:
    from dotenv import load_dotenv
    load_dotenv(Path.cwd() / ".env.worker", override=False)
    load_dotenv(override=False)
    parser = argparse.ArgumentParser(description="Jio web number flow; OTP and cookies are never printed.")
    parser.add_argument("--session", type=Path, default=Path(os.getenv("JIO_WEB_SESSION_PATH", ".jio-web-session.enc")))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("import-har").add_argument("har", type=Path)
    commands.add_parser("check")
    login = commands.add_parser("login-start", help="Request owner login OTP; never automatic SMS")
    login.add_argument("--mobile", required=True)
    login.add_argument("--flow", choices=["JIOFIBER", "MOBILE"], default="JIOFIBER")
    login.add_argument("--force-login", action="store_true", help="Explicit diagnostic new login even if active; may invalidate another browser login")
    commands.add_parser("login-verify", help="Enter fresh owner Jio login OTP without echo")
    commands.add_parser("login-check", help="Read-only recovery after an uncertain login response")
    close = commands.add_parser("close-test-attempt", help="Explicit owner review; preserve history, never close a paid-order attempt")
    close.add_argument("--expected-current", required=True)
    close.add_argument("--confirm", action="store_true", required=True)
    for command in ("request-otp", "verify-otp"):
        commands.add_parser(command).add_argument("--mobile", required=True)
    args = parser.parse_args(argv)
    try:
        vault = SessionVault(args.session, os.getenv("JIO_AUTOMATION_ENCRYPTION_KEY", ""))
        if args.command.startswith("login-"):
            from workers.jio_web_login import OwnerLoginRecovery
            recovery = OwnerLoginRecovery(vault)
            if args.command == "login-start":
                result = recovery.start(args.mobile, flow=args.flow, force=args.force_login)
                if result["state"] == "already_authenticated":
                    print("Existing Jio login reused; no login SMS sent; registered mobile ..." + result["mobile_last4"])
                else:
                    print("Owner Jio login OTP requested for ..." + result["mobile_last4"] + "; use login-verify.")
            else:
                otp = getpass.getpass("Enter the fresh six-digit owner Jio login OTP: ") if args.command == "login-verify" else None
                result = recovery.finish(otp)
                print("Owner login restored; same service ..." + result["service_last4"] + "; registered mobile ..." + result["mobile_last4"])
            return 0
        with vault.locked():
            return _run_session_command(args, vault)
    except JioWebError as exc:
        print(exc.code + ": " + str(exc))
        return 2


def _run_session_command(args, vault):
    if args.command == "import-har":
        # Check only with GETs before storing the authenticated session.
        session = session_from_har(args.har)
        if vault.path.exists():
            previous = vault.load()
            if _service_key(previous["service_id"]) == _service_key(session["service_id"]):
                session["api_number_change_verified"] = previous.get("api_number_change_verified") is True
            pending = previous.get("pending")
            if pending:
                if _service_key(previous["service_id"]) != _service_key(session["service_id"]):
                    raise JioWebError("web_account_changed")
                # Refreshing credentials must not erase an uncertain
                # submitted update or a worker's request identity.
                session["pending"] = pending
        with JioWebApiClient(session, lambda _data: None) as api:
            result = api.check_session()
            pending = session.get("pending") or {}
            if (pending.get("phase") in {"verify_uncertain", "verify_accepted"}
                    and api._checked_mobile == pending.get("mobile")):
                session["api_number_change_verified"] = True
                session["pending"] = None
            api._save()
        vault.save(session)
        # An explicit, authenticated import also completes a stuck owner
        # login recovery, but never erases the number-update checkpoint.
        from workers.jio_web_login import OwnerLoginRecovery
        recovery = OwnerLoginRecovery(vault)
        if recovery.candidate.path.exists():
            # This is an explicit fresh authenticated import. Even a damaged
            # old login candidate must not brick recovery of the main vault.
            candidate = {"version": 1, "service_id": session["service_id"],
                         "cookies": session["cookies"]}
            candidate["login"] = {"phase": "complete"}
            recovery.candidate.save(candidate)
        print("Encrypted Jio session imported; service ..." + result["service_last4"])
    else:
        with JioWebApiClient.from_vault(vault) as api:
            if args.command == "check":
                result = api.check_session()
                print("Jio session active; registered mobile ..." + result["mobile_last4"])
            elif args.command == "close-test-attempt":
                result = api.close_test_attempt(args.expected_current)
                print("Test history preserved; " + result["disposition"] + "; registered mobile ..." + result["mobile_last4"])
            elif args.command == "request-otp":
                print(api.request_otp(args.mobile))
            else:
                api.verify_otp(args.mobile, getpass.getpass("Enter the six-digit Jio OTP: "))
                print("Registered number confirmed from the fresh Jio profile.")
    return 0


if __name__ == "__main__":
    # Recovery imports this module by its package name. Use that same module's
    # exception class in CLI mode rather than a second __main__ class identity.
    from workers.jio_web_api import main as canonical_main
    raise SystemExit(canonical_main())
