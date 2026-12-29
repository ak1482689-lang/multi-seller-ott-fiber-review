"""Owner session recovery: synthetic HTTP only, never send real SMS."""
import copy
import json
from unittest.mock import Mock

from cryptography.fernet import Fernet
import httpx
import pytest

from workers.jio_web_api import (
    AUTH_PATH, SETTINGS_PATH, PROFILE_PATH, JioWebApiClient, JioWebError, SessionVault,
)
from workers.jio_web_login import OwnerLoginRecovery, LOGIN_PAGE, SEND_PATH, VERIFY_PATH, SELECT_PATH


@pytest.fixture
def login(tmp_path):
    vault = SessionVault(tmp_path / ".jio-web-session.enc", Fernet.generate_key().decode())
    original = {"version": 1, "service_id": "+919000100000",
                "cookies": [{"name": "session", "value": "original-secret", "path": "/"}],
                "pending": {"phase": "verify_accepted", "mobile": "9000100018",
                            "previous_mobile": "9000100011", "request_id": "paid-order:0:0"}}
    vault.save(original)
    provider = {"posts": [], "mobile": "9000100011", "service": "+919000100000",
                "send": {"maskedValue": "******0000"}, "verify": {}, "wrong": False,
                "timeout": None, "status": 200, "login": True, "original_login": False}
    clock = [100]

    def handle(request):
        assert request.url.host == "www.jio.com" and request.url.scheme == "https"
        if request.url.path == LOGIN_PAGE:
            return httpx.Response(200, text="<html>Normal Jio login</html>",
                                  headers={"set-cookie": "bootstrap=synthetic; Path=/; Secure"})
        if request.method == "GET":
            authenticated = provider["login"] and ("original-secret" not in request.headers.get("cookie", "") or provider["original_login"])
            if "expired-candidate" in request.headers.get("cookie", ""):
                authenticated = False
            data = {AUTH_PATH: {"loginFlag": authenticated},
                    SETTINGS_PATH: {"userDetail": {"displayServiceId": provider["service"]}},
                    PROFILE_PATH: {"customerDataList": [{"entityType": "REG_MOBILE_NO", "entityValue": provider["mobile"]}]}}
            return httpx.Response(200, json=data[request.url.path])
        payload = json.loads(request.content)
        provider["posts"].append((request.url.path, payload))
        if provider["timeout"] == request.url.path:
            raise httpx.ReadTimeout("secret-body-must-not-leak", request=request)
        if request.url.path == VERIFY_PATH and provider["wrong"]:
            return httpx.Response(400, json={"errorCode": "VERIFY_OTP_FAILURE"})
        data = provider["send"] if request.url.path == SEND_PATH else provider["verify"]
        return httpx.Response(provider["status"], json=data,
                              headers={"set-cookie": "session=new-synthetic-secret; Path=/; Secure"})

    recovery = OwnerLoginRecovery(vault, transport=httpx.MockTransport(handle), clock=lambda: clock[0])
    return recovery, vault, original, provider, clock, handle


def test_login_preserves_unconfirmed_customer_update_and_never_stores_otp(login):
    recovery, vault, original, provider, _, _ = login
    result = recovery.start("9000100011")
    assert result == {"state": "owner_otp_required", "mobile_last4": "0000"}
    assert vault.load() == original
    assert recovery.finish("123456")["mobile_last4"] == "0000"
    assert vault.load()["pending"] == original["pending"]
    assert vault.load().get("api_number_change_verified") is not True
    assert "123456" not in json.dumps(recovery.candidate.load())
    assert "123456" not in json.dumps(vault.load())
    assert b"new-synthetic-secret" not in recovery.candidate.path.read_bytes()
    assert provider["posts"] == [(SEND_PATH, {"mobileNumber": "9000100011", "loginFlowType": "JIOFIBER", "alternateNumber": ""}),
                                 (VERIFY_PATH, {"otp": "123456"})]


def test_login_same_bound_account_reconciles_verified_number_with_gets_only(login):
    recovery, vault, _, provider, _, _ = login
    recovery.start("9000100011")
    provider["mobile"] = "9000100018"
    recovery.finish("123456")
    assert vault.load()["pending"] is None
    assert vault.load()["api_number_change_verified"] is True
    assert all(path in {SEND_PATH, VERIFY_PATH} for path, _ in provider["posts"])


def test_duplicate_start_does_not_send_second_sms(login):
    recovery, _, _, provider, _, _ = login
    recovery.start("9000100011")
    recovery.start("9000100011")
    assert len(provider["posts"]) == 1
    with pytest.raises(JioWebError, match="window"):
        recovery.start("9000100021")
    assert len(provider["posts"]) == 1


def test_wrong_owner_otp_can_be_corrected_without_resending_sms(login):
    recovery, _, _, provider, _, _ = login
    recovery.start("9000100011")
    provider["wrong"] = True
    with pytest.raises(JioWebError) as exc:
        recovery.finish("123456")
    assert exc.value.code == "customer_otp_rejected"
    assert recovery.candidate.load()["login"]["phase"] == "requested"
    provider["wrong"] = False
    recovery.finish("654321")
    assert [path for path, _ in provider["posts"]].count(SEND_PATH) == 1


@pytest.mark.parametrize("otp", ["12345", "1234567", "12x456", "１２３４５６", "123 45"])
def test_invalid_otp_never_calls_provider(login, otp):
    recovery, _, _, provider, _, _ = login
    with pytest.raises(JioWebError) as exc:
        recovery.finish(otp)
    assert exc.value.code == "invalid_otp"
    assert provider["posts"] == []


def test_timeout_after_verification_is_read_only_on_restart(login):
    recovery, _, _, provider, _, _ = login
    recovery.start("9000100011")
    provider["timeout"] = VERIFY_PATH
    with pytest.raises(JioWebError) as exc:
        recovery.finish("123456")
    assert exc.value.code == "web_login_uncertain"
    assert "secret" not in str(exc.value)
    provider["timeout"] = None
    recovery.finish()  # Fresh login/profile GETs, never another OTP POST.
    assert len(provider["posts"]) == 2


def test_recovery_does_not_guess_another_fiber_account(login):
    recovery, vault, original, provider, _, _ = login
    recovery.start("9000100011")
    provider["verify"] = {"jioFiberAddresssMap": [{"serviceId": "9000100003"}]}
    with pytest.raises(JioWebError) as exc:
        recovery.finish("123456")
    assert exc.value.code == "web_account_changed"
    assert vault.load() == original
    assert SELECT_PATH not in [path for path, _ in provider["posts"]]


def test_exact_bound_fiber_only_is_selected_from_multiple_accounts(login):
    recovery, _, _, provider, _, _ = login
    recovery.start("9000100011")
    provider["verify"] = {"jioFiberAddresssMap": [{"serviceId": "9000100003"}, {"serviceId": "+919000100000"}]}
    recovery.finish("123456")
    assert provider["posts"][-1] == (SELECT_PATH, {"serviceId": "+919000100000"})


def test_login_authenticated_flag_is_not_enough_without_same_service(login):
    recovery, vault, original, provider, _, _ = login
    recovery.start("9000100011")
    provider["service"] = "9000100003"
    with pytest.raises(JioWebError) as exc:
        recovery.finish("123456")
    assert exc.value.code == "web_account_changed"
    assert vault.load() == original


def test_expired_owner_challenge_does_not_submit_otp(login):
    recovery, _, _, provider, clock, _ = login
    recovery.start("9000100011")
    clock[0] = 401
    with pytest.raises(JioWebError) as exc:
        recovery.finish("123456")
    assert exc.value.code == "web_login_context_missing"
    assert len(provider["posts"]) == 1


@pytest.mark.parametrize("status,code", [(403, "web_login_manual"), (429, "provider_otp_limit")])
def test_provider_challenge_and_limits_require_manual_action(login, status, code):
    recovery, vault, original, provider, _, _ = login
    provider["status"] = status
    with pytest.raises(JioWebError) as exc:
        recovery.start("9000100011")
    assert exc.value.code == code
    assert vault.load() == original


def test_active_customer_otp_blocks_new_owner_login(login):
    recovery, vault, original, provider, _, _ = login
    original["pending"].update(phase="requested", expires_at=400)
    vault.save(original)
    # The guard must act before even checking an otherwise valid login.
    provider["original_login"] = True
    recovery._client = Mock(side_effect=AssertionError("No profile/login HTTP during active OTP"))
    with pytest.raises(JioWebError) as exc:
        recovery.start("9000100011")
    assert exc.value.code == "web_challenge_active"
    assert provider["posts"] == []


def test_customer_mutation_is_blocked_during_owner_login_but_reads_are_allowed(login):
    recovery, vault, _, provider, _, handle = login
    recovery.start("9000100011")
    provider["original_login"] = True
    with JioWebApiClient.from_vault(vault, transport=httpx.MockTransport(handle)) as api:
        assert api.check_session()["authenticated"] is True
        with pytest.raises(JioWebError) as exc:
            api.request_otp("9000100018")
        assert exc.value.code == "web_login_required"


def test_os_lock_blocks_second_actor_then_releases_after_error(login):
    _, vault, _, _, _, _ = login
    with pytest.raises(RuntimeError):
        with vault.locked():
            with pytest.raises(JioWebError) as exc:
                with vault.locked():
                    pass
            assert exc.value.code == "web_session_busy"
            raise RuntimeError("test")
    with vault.locked():
        assert vault.load()["version"] == 1


def test_completed_login_does_not_block_an_explicit_new_owner_login(login):
    recovery, _, _, provider, _, _ = login
    recovery.start("9000100011")
    recovery.finish("123456")
    assert recovery.candidate.load()["login"] == {"phase": "complete"}
    recovery.start("9000100011", force=True)
    assert [path for path, _ in provider["posts"]].count(SEND_PATH) == 2


def test_valid_session_is_reused_without_login_sms_or_cookie_reset(login):
    recovery, vault, original, provider, _, _ = login
    provider["original_login"] = True
    result = recovery.start("9000100011")
    assert result["state"] == "already_authenticated"
    assert provider["posts"] == []
    assert not recovery.candidate.path.exists()
    assert vault.load()["pending"] == original["pending"]


def test_account_mismatch_never_triggers_an_automatic_relogin(login):
    recovery, vault, original, provider, _, _ = login
    provider["original_login"] = True
    provider["service"] = "+919000100001"
    with pytest.raises(JioWebError) as exc:
        recovery.start("9000100011")
    assert exc.value.code == "web_account_changed"
    assert provider["posts"] == []
    assert vault.load() == original


def test_uncertain_login_cannot_replace_vault_when_authentication_failed(login):
    recovery, vault, original, provider, _, _ = login
    recovery.start("9000100011")
    provider["timeout"] = VERIFY_PATH
    with pytest.raises(JioWebError):
        recovery.finish("123456")
    provider["login"] = False
    with pytest.raises(JioWebError) as exc:
        recovery.finish()
    assert exc.value.code == "web_session_expired"
    assert vault.load() == original
    assert len(provider["posts"]) == 2


def test_expired_authenticated_candidate_allows_explicit_fresh_login(login):
    recovery, vault, original, provider, clock, _ = login
    candidate = copy.deepcopy(original)
    candidate["login"] = {"phase": "authenticated", "flow": "MOBILE", "expires_at": 90}
    candidate["owner_fiber_link"] = {"phase": "requested", "expires_at": 90}
    recovery.candidate.save(candidate)
    provider["login"] = False
    result = recovery.start("9000100011", flow="MOBILE")
    assert result["state"] == "owner_otp_required"
    assert provider["posts"] == [(SEND_PATH, {"mobileNumber": "9000100011", "loginFlowType": "MOBILE", "alternateNumber": ""})]
    assert vault.load() == original


def test_uncertain_candidate_does_not_restart_or_send_another_sms(login):
    recovery, _, original, provider, _, _ = login
    candidate = copy.deepcopy(original)
    candidate["login"] = {"phase": "verify_uncertain", "expires_at": 90}
    recovery.candidate.save(candidate)
    provider["login"] = False
    with pytest.raises(JioWebError) as exc:
        recovery.start("9000100011", flow="MOBILE")
    assert exc.value.code == "web_login_uncertain"
    assert provider["posts"] == []


def test_status_of_active_owner_challenge_never_reloads_profile(login):
    recovery, _, _, provider, _, _ = login
    recovery.start("9000100011")
    recovery._client = Mock(side_effect=AssertionError("OTP challenge must not be disturbed"))
    status = recovery.status()
    assert status["state"] == "owner_otp_required"
    assert status["mobile_last4"] == "0000"
    assert status["expires_at"] == 400
    assert len(provider["posts"]) == 1


def test_status_exposes_expired_auth_without_leaking_cookie_or_mobile(login):
    recovery, _, _, provider, _, _ = login
    provider["login"] = False
    status = recovery.status()
    assert status == {"state": "expired"}
    assert "secret" not in json.dumps(status) and "9000100011" not in json.dumps(status)
    assert provider["posts"] == []


@pytest.fixture
def linked_login(tmp_path):
    vault = SessionVault(tmp_path / "session.enc", Fernet.generate_key().decode())
    original = {"version": 1, "service_id": "+919000100000", "cookies": [
        {"name": "session", "value": "old-session", "path": "/"}], "pending": None}
    vault.save(original)
    state = {"selected": "9000100011", "linked": False, "posts": [], "wrong": False,
             "uncertain": False, "gets": []}
    linked_path = "/api/jio-link-account-service/linkaccount/fetch-linked-accounts/ALL?flowType=SWITCH_ACCOUNT"
    manage_path = "/api/jio-link-account-service/linkaccount/manageLinkedAccounts"

    def handle(request):
        path = request.url.path
        if request.method == "GET":
            state["gets"].append(path)
            if path == LOGIN_PAGE:
                return httpx.Response(200, text="Normal login", headers={"set-cookie": "session=new-session; Path=/; Secure"})
            if path == "/api/jio-link-account-service/linkaccount/fetch-linked-accounts/ALL":
                assert request.url.query == b"flowType=SWITCH_ACCOUNT"
                return httpx.Response(200, json={"userList": [{"type": "FIBER", "linked": ([
                    {"displayServiceId": "+919000100000", "partyId": "fiber-party"}] if state["linked"] else [])}]})
            if path == "/api/jio-dashboard-service/dashboard/react/customer/fiber-party":
                state["selected"] = "+919000100000"
                return httpx.Response(200, json={})
            data = {AUTH_PATH: {"loginFlag": "old-session" not in request.headers.get("cookie", "")},
                    SETTINGS_PATH: {"userDetail": {"displayServiceId": state["selected"]}},
                    PROFILE_PATH: {"customerDataList": [{"entityType": "REG_MOBILE_NO", "entityValue": "9000100018"}]}}
            return httpx.Response(200, json=data[path])
        payload = json.loads(request.content)
        state["posts"].append((path, payload))
        if path == SEND_PATH:
            return httpx.Response(200, json={"maskedValue": "******0000"})
        if path == VERIFY_PATH:
            return httpx.Response(200, json={})
        assert path == manage_path
        if payload["eventType"] == "SERVICEID":
            assert payload == {"eventType": "SERVICEID", "value": "916000000000", "flowType": "FIBER"}
            return httpx.Response(200, json={"maskedMobileNo": "******1111"})
        assert payload["eventType"] == "ADD_ACCOUNT" and payload["flowType"] == "FIBER"
        if state["wrong"]:
            return httpx.Response(400, json={"errorMessage": "Incorrect OTP"})
        state["linked"] = True
        if state["uncertain"]:
            raise httpx.ReadTimeout("do-not-log-secret", request=request)
        return httpx.Response(200, json={"customerId": "fiber-party"})

    recovery = OwnerLoginRecovery(vault, transport=httpx.MockTransport(handle), clock=lambda: 100)
    return recovery, vault, state, manage_path


def test_mobile_login_and_wrong_then_correct_fiber_link_otp(linked_login):
    recovery, vault, state, path = linked_login
    recovery.start("9000100011", flow="MOBILE")
    assert recovery.finish("123456")["state"] == "fiber_link_required"
    assert recovery.link_start() == {"state": "fiber_otp_required", "mobile_last4": "1111", "expires_at": 400}
    count = len(state["posts"])
    assert recovery.link_start()["state"] == "fiber_otp_required"
    assert len(state["posts"]) == count
    state["wrong"] = True
    with pytest.raises(JioWebError) as exc:
        recovery.link_finish("654321")
    assert exc.value.code == "customer_otp_rejected"
    state["wrong"] = False
    assert recovery.link_finish("123456")["state"] == "connected"
    assert state["selected"] == "+919000100000"
    assert not any(code in json.dumps(vault.load()) + json.dumps(recovery.candidate.load()) for code in ("123456", "654321"))
    assert [payload["eventType"] for endpoint, payload in state["posts"] if endpoint == path].count("SERVICEID") == 1


def test_already_linked_exact_fiber_is_selected_without_link_sms(linked_login):
    recovery, _, state, path = linked_login
    recovery.start("9000100011", flow="MOBILE")
    assert recovery.finish("123456")["state"] == "fiber_link_required"
    state["linked"] = True
    assert recovery.link_start()["state"] == "connected"
    assert not any(endpoint == path for endpoint, _ in state["posts"])


def test_uncertain_link_verification_reconciles_without_replaying_otp(linked_login):
    recovery, _, state, _ = linked_login
    recovery.start("9000100011", flow="MOBILE")
    recovery.finish("123456")
    recovery.link_start()
    state["uncertain"] = True
    with pytest.raises(JioWebError) as exc:
        recovery.link_finish("123456")
    assert exc.value.code == "web_login_uncertain"
    count = len(state["posts"])
    assert recovery.link_finish()["state"] == "connected"
    assert len(state["posts"]) == count


def test_cancel_unsubmitted_owner_challenge_preserves_original_worker_session(login):
    recovery, vault, original, provider, _, handle = login
    recovery.start("9000100011")
    assert recovery.cancel() == {"state": "cancelled"}
    assert vault.load() == original
    provider["original_login"] = True
    with JioWebApiClient.from_vault(vault, transport=httpx.MockTransport(handle)) as api:
        assert api._login_recovery_active is False
    assert len(provider["posts"]) == 1


def test_cancel_cannot_discard_uncertain_owner_verification(login):
    recovery, vault, original, provider, _, _ = login
    recovery.start("9000100011")
    provider["timeout"] = VERIFY_PATH
    with pytest.raises(JioWebError):
        recovery.finish("123456")
    with pytest.raises(JioWebError) as exc:
        recovery.cancel()
    assert exc.value.code == "web_login_uncertain"
    assert recovery.candidate.load()["login"]["phase"] == "verify_uncertain"
    assert vault.load() == original


def test_status_can_reconcile_uncertain_link_without_another_post(linked_login):
    recovery, _, state, _ = linked_login
    recovery.start("9000100011", flow="MOBILE")
    recovery.finish("123456")
    recovery.link_start()
    state["uncertain"] = True
    with pytest.raises(JioWebError):
        recovery.link_finish("123456")
    count = len(state["posts"])
    assert recovery.status()["state"] == "connected"
    assert len(state["posts"]) == count


@pytest.mark.parametrize("operation", ["start", "status"])
@pytest.mark.parametrize("phase", ["authenticated", "requested"])
def test_valid_active_session_is_not_left_blocked_by_an_expired_candidate(login, operation, phase):
    recovery, vault, original, provider, _, handle = login
    candidate = copy.deepcopy(original)
    candidate["cookies"] = [{"name": "session", "value": "expired-candidate", "path": "/"}]
    candidate["login"] = {"phase": phase, "flow": "MOBILE", "expires_at": 90}
    recovery.candidate.save(candidate)
    provider["original_login"] = True
    result = recovery.start("9000100011", flow="MOBILE") if operation == "start" else recovery.status()
    assert result["state"] == ("already_authenticated" if operation == "start" else "connected")
    with JioWebApiClient.from_vault(vault, transport=httpx.MockTransport(handle)) as api:
        assert api._login_recovery_active is False
    assert provider["posts"] == []


@pytest.mark.parametrize("phase", ["request_uncertain", "verify_uncertain"])
def test_expired_login_does_not_erase_uncertain_fiber_link(login, phase):
    recovery, vault, original, provider, _, _ = login
    candidate = copy.deepcopy(original)
    candidate["login"] = {"phase": "authenticated", "flow": "MOBILE", "expires_at": 90}
    candidate["owner_fiber_link"] = {"phase": phase, "expires_at": 90, "bound_service_id": original["service_id"]}
    recovery.candidate.save(candidate)
    provider["login"] = False
    with pytest.raises(JioWebError) as exc:
        recovery.start("9000100011", flow="MOBILE")
    assert exc.value.code == "web_login_uncertain"
    assert recovery.candidate.load()["owner_fiber_link"]["phase"] == phase
    assert provider["posts"] == [] and vault.load() == original
