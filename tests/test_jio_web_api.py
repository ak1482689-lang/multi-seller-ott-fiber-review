"""Jio HAR protocol/restart tests; no live OTP, cookie, or account is used."""
import copy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from cryptography.fernet import Fernet
import httpx
import pytest

from workers.jio_web_api import (
    AUTH_PATH, SETTINGS_PATH, PROFILE_PATH, UPDATE_PATH, ORIGIN,
    JioWebApiClient, JioWebError, SessionVault, session_from_har,
)
from workers.jio_stb_worker import JioWorker, WorkerError

OLD = "9000100011"
NEW = "9000100018"


class Provider:
    def __init__(self):
        self.mobile = OLD
        self.service = "+919000100000"
        self.posts = []
        self.paths = []
        self.login = "true"
        self.request_response = {"eventType": "REG_MOBILE_NO", "otpFlag": True, "refNumber": None}
        self.verify_response = {"eventType": "REG_MOBILE_NO_OTP", "otpFlag": False, "refNumber": "MR_TEST_ONLY"}
        self.update_on_verify = True
        self.timeout_request = False
        self.timeout_verify = False
        self.verify_status = 200

    def handle(self, request):
        assert request.url.scheme == "https" and request.url.host == "www.jio.com"
        self.paths.append(request.url.path)
        if request.method == "GET":
            body = {
                AUTH_PATH: {"loginFlag": self.login},
                SETTINGS_PATH: {"userDetail": {"displayServiceId": self.service}},
                PROFILE_PATH: {"customerDataList": [{"entityType": "REG_MOBILE_NO", "entityValue": self.mobile}]},
            }[request.url.path]
            return httpx.Response(200, json=body)
        assert request.url.path == UPDATE_PATH
        payload = json.loads(request.content)
        self.posts.append(payload)
        if payload["eventType"] in {"REG_MOBILE_NO", "REG_MOBILE_NO_OTP_RESEND"}:
            if self.timeout_request:
                raise httpx.ReadTimeout("secret provider detail must not be exposed", request=request)
            body = dict(self.request_response)
            if payload["eventType"] == "REG_MOBILE_NO_OTP_RESEND":
                body["eventType"] = "REG_MOBILE_NO_OTP_RESEND"
            return httpx.Response(200, json=body)
        if self.timeout_verify:
            if self.update_on_verify:
                self.mobile = NEW
            raise httpx.ReadTimeout("secret OTP must not be exposed", request=request)
        if self.update_on_verify and self.verify_status == 200 and not self.verify_response.get("errorCode"):
            self.mobile = NEW
        return httpx.Response(self.verify_status, json=self.verify_response)


@pytest.fixture
def scenario():
    provider = Provider()
    session = {"version": 1, "service_id": provider.service,
               "cookies": [{"name": "session", "value": "synthetic-secret", "path": "/"}], "pending": None}
    saved = []

    def client(data=None):
        return JioWebApiClient(data or session, lambda data: saved.append(copy.deepcopy(data)),
                               transport=httpx.MockTransport(provider.handle),
                               clock=lambda: 100, sleep=Mock())
    return provider, session, saved, client


def test_request_verify_and_fresh_profile_confirmation(scenario):
    provider, session, saved, make = scenario
    before, after = Mock(), Mock()
    with make() as api:
        assert api.request_otp(NEW, before_submit=before) == "otp_requested"
        api.verify_otp(NEW, "123456", after_submit=after)
    assert provider.posts == [{"eventType": "REG_MOBILE_NO", "value": NEW},
                              {"eventType": "REG_MOBILE_NO_OTP", "value": "123456"}]
    before.assert_called_once()
    after.assert_called_once()
    assert session["pending"] is None
    assert all("123456" not in json.dumps(snapshot) for snapshot in saved)


def test_explicit_confirmed_test_release_uses_only_fresh_gets(scenario):
    provider, session, saved, make = scenario
    session["diagnostic_number_change_confirmed"] = True
    session["api_number_change_verified"] = False
    guard = Mock()
    with make() as api:
        api.approve_confirmed_test(before_save=guard)
    assert session["api_number_change_verified"] is True
    assert provider.paths == [AUTH_PATH, SETTINGS_PATH, PROFILE_PATH]
    assert provider.posts == []
    guard.assert_called_once()
    assert saved[-1]["production_api_approval"]["source"] == "owner_reviewed_confirmed_test"


@pytest.mark.parametrize("pending", [None, {"phase": "requested"}, {"phase": "verify_accepted"}])
def test_unproven_or_pending_release_cannot_bypass_safety(scenario, pending):
    provider, session, saved, make = scenario
    session["pending"] = pending
    session["diagnostic_number_change_confirmed"] = pending is not None
    with make() as api, pytest.raises(JioWebError):
        api.approve_confirmed_test()
    assert not session.get("api_number_change_verified")
    assert provider.paths == [] and provider.posts == []


def test_release_rechecks_service_and_fence_before_approval(scenario):
    provider, session, saved, make = scenario
    session["diagnostic_number_change_confirmed"] = True
    provider.service = "+919000100002"
    with make() as api, pytest.raises(JioWebError) as failure:
        api.approve_confirmed_test()
    assert failure.value.code == "web_account_changed"
    assert not session.get("api_number_change_verified")
    assert provider.posts == []
    provider.service = session["service_id"]
    with make() as api, pytest.raises(WorkerError):
        api.approve_confirmed_test(before_save=Mock(side_effect=WorkerError("job_state_changed", "test")))
    assert not session.get("api_number_change_verified")


def test_same_registered_number_skips_otp_and_post(scenario):
    provider, _, _, make = scenario
    with make() as api:
        assert api.request_otp(OLD) == "mobile_already_registered"
    assert provider.posts == []


def test_confirmed_request_survives_restart_without_duplicate_sms(scenario):
    provider, session, _, make = scenario
    with make() as api:
        api.request_otp(NEW)
    with make(copy.deepcopy(session)) as api:
        assert api.request_otp(NEW) == "otp_requested"
    assert len(provider.posts) == 1


def test_timeout_after_request_never_confirms_or_replays(scenario):
    provider, session, _, make = scenario
    provider.timeout_request = True
    with make() as api, pytest.raises(JioWebError) as caught:
        api.request_otp(NEW)
    assert caught.value.code == "web_otp_request_uncertain"
    assert "secret" not in str(caught.value)
    with make(copy.deepcopy(session)) as api, pytest.raises(JioWebError, match="uncertain"):
        api.request_otp(NEW)
    assert len(provider.posts) == 1


def test_explicit_resend_generation_sends_once_and_restart_does_not_repeat(scenario):
    provider, session, _, make = scenario
    with make() as api:
        api.request_otp(NEW, request_id="order:0:0")
        api.request_otp(NEW, request_id="order:1:1", allow_current_otp_resend=True)
    with make(copy.deepcopy(session)) as api:
        api.request_otp(NEW, request_id="order:1:1", allow_current_otp_resend=True)
    assert len(provider.posts) == 2
    assert provider.posts[1] == {"eventType": "REG_MOBILE_NO_OTP_RESEND", "value": None}


def test_other_order_cannot_submit_this_challenge(scenario):
    provider, _, _, make = scenario
    with make() as api:
        api.request_otp(NEW, request_id="owner-order")
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456", request_id="different-order")
        assert caught.value.code == "web_otp_context_missing"
    assert len(provider.posts) == 1


@pytest.mark.parametrize("bad", ["12345", "1234567", "123 456", "12a456", "１２３４５６", ""])
def test_bad_length_and_non_ascii_otp_never_reaches_provider(scenario, bad):
    provider, _, _, make = scenario
    with make() as api, pytest.raises(JioWebError) as error:
        api.verify_otp(NEW, bad)
    assert error.value.code == "invalid_otp"
    assert provider.posts == []


@pytest.mark.parametrize("code", ["VERIFY_OTP_FAILURE", "OTP_AUTHENTICATION_FAILED", "invalid_otp"])
def test_wrong_then_correct_whole_otp_is_fast_and_uses_one_sms(scenario, code):
    provider, _, _, make = scenario
    noticed = Mock()
    provider.verify_response = {"errorCode": code}
    with make() as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError) as error:
            api.verify_otp(NEW, "000000", on_rejection=noticed)
        assert error.value.code == "customer_otp_rejected"
        noticed.assert_called_once()
        api.sleep.assert_not_called()
        provider.verify_response = {"eventType": "REG_MOBILE_NO_OTP", "otpFlag": False, "refNumber": "MR_TEST_ONLY"}
        api.verify_otp(NEW, "654321")
        api.sleep.assert_not_called()
    assert provider.posts == [
        {"eventType": "REG_MOBILE_NO", "value": NEW},
        {"eventType": "REG_MOBILE_NO_OTP", "value": "000000"},
        {"eventType": "REG_MOBILE_NO_OTP", "value": "654321"},
    ]


def test_number_replacement_rejects_old_order_challenge(scenario):
    provider, _, _, make = scenario
    replacement = "9000100021"
    with make() as api:
        api.request_otp(NEW, request_id="test-order:g0")
        api.request_otp(replacement, request_id="test-order:g1")
        with pytest.raises(JioWebError) as error:
            api.verify_otp(NEW, "123456", request_id="test-order:g0")
        assert error.value.code == "web_otp_context_missing"
    assert provider.posts == [
        {"eventType": "REG_MOBILE_NO", "value": NEW},
        {"eventType": "REG_MOBILE_NO", "value": replacement},
    ]


@pytest.mark.parametrize("phase,code", [
    ("verify_accepted", "web_previous_update_pending"),
    ("verify_uncertain", "web_previous_update_pending"),
    ("request_uncertain", "web_otp_request_uncertain"),
    ("requested", "web_challenge_active"),
])
def test_uncertain_or_active_api_context_blocks_backend_switch_without_post(scenario, phase, code):
    provider, session, _, make = scenario
    session["pending"] = {"phase": phase, "mobile": NEW, "expires_at": 200}
    with make() as api, pytest.raises(JioWebError) as error:
        api.ensure_idle_context()
    assert error.value.code == code
    assert provider.posts == []
    assert session["pending"]["phase"] == phase


def test_confirmed_update_can_clear_context_using_only_fresh_get(scenario):
    provider, session, _, make = scenario
    provider.mobile = NEW
    session["pending"] = {"phase": "verify_accepted", "mobile": NEW}
    with make() as api:
        api.ensure_idle_context()
    assert session["pending"] is None
    assert provider.posts == []


def test_idle_phone_fallback_works_with_expired_api_login(scenario):
    provider, _, _, make = scenario
    provider.login = "false"
    with make() as api:
        assert api.ensure_idle_context(require_auth=False) == {"idle": True}
    assert provider.paths == []


def test_authenticated_but_untested_session_cannot_enable_production_api_mode(scenario):
    _, session, _, make = scenario
    with make() as api, pytest.raises(JioWebError) as error:
        api.ensure_idle_context()
    assert error.value.code == "web_mode_unverified"
    session["api_number_change_verified"] = True
    with make() as api:
        assert api.ensure_idle_context()["authenticated"] is True


@pytest.mark.parametrize("code", ["SEND_OTP_LOCKED_MSG", "SEND_OTP_CURRENTLY_LOCKED", "EXCEEDED_MAX_OTP_VALIDATION"])
def test_provider_limit_does_not_become_wrong_otp_or_success(scenario, code):
    provider, _, _, make = scenario
    noticed = Mock()
    with make() as api:
        api.request_otp(NEW)
        provider.verify_response = {"errorCode": code}
        with pytest.raises(JioWebError) as error:
            api.verify_otp(NEW, "000000", on_rejection=noticed)
    assert error.value.code == "provider_otp_limit"
    noticed.assert_not_called()


def test_hold_resumes_only_its_matching_web_challenge(scenario):
    _, _, _, make = scenario
    with make() as api:
        api.request_otp(NEW, request_id="held-order")
        assert api.challenge_active(NEW, request_id="held-order") is True
        assert api.challenge_active(NEW, request_id="other-order") is False


def test_failed_durable_session_write_blocks_otp_post(scenario):
    provider, session, _, _ = scenario
    def fail_save(_data):
        raise JioWebError("web_vault_write_failed")
    with JioWebApiClient(session, fail_save, transport=httpx.MockTransport(provider.handle)) as api:
        with pytest.raises(JioWebError) as caught:
            api.request_otp(NEW)
    assert caught.value.code == "web_vault_write_failed"
    assert provider.posts == []


@pytest.mark.parametrize("body", [
    {"eventType": "REG_MOBILE_NO", "otpFlag": "true"},
    {"eventType": "REG_MOBILE_NO", "otpFlag": False},
    {"eventType": "OTHER", "otpFlag": True},
    {"success": False, "message": "internal rejection"},
])
def test_http_200_is_not_otp_dispatch_proof(scenario, body):
    provider, _, _, make = scenario
    provider.request_response = body
    with make() as api, pytest.raises(JioWebError):
        api.request_otp(NEW)


def test_wrong_otp_then_whole_replacement_code(scenario):
    provider, session, _, make = scenario
    reject = Mock()
    with make() as api:
        api.request_otp(NEW)
        provider.verify_response = {"errorCode": "INVALID_OTP"}
        provider.verify_status = 400
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "111111", on_rejection=reject)
        assert caught.value.code == "customer_otp_rejected"
        assert session["pending"]["phase"] == "requested"
        provider.verify_response = {"eventType": "REG_MOBILE_NO_OTP", "otpFlag": False, "refNumber": "MR_TEST"}
        provider.verify_status = 200
        api.verify_otp(NEW, "222222")
    reject.assert_called_once()
    assert [x["value"] for x in provider.posts[1:]] == ["111111", "222222"]


@pytest.mark.parametrize("otp", ["12345", "1234567", "12x456", "１２３４５６", "123 456"])
def test_invalid_otp_never_reaches_provider(scenario, otp):
    provider, _, _, make = scenario
    with make() as api, pytest.raises(JioWebError) as caught:
        api.verify_otp(NEW, otp)
    assert caught.value.code == "invalid_otp"
    assert provider.paths == []


def test_accepted_verification_waits_and_restart_only_reads_profile(scenario):
    provider, session, _, make = scenario
    provider.update_on_verify = False
    with make() as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456", poll_attempts=2)
        assert caught.value.code == "web_update_pending"
    assert session["pending"]["phase"] == "verify_accepted"
    provider.mobile = NEW
    with make(copy.deepcopy(session)) as api:
        api.verify_otp(NEW, "123456", submitted_before=True)
    assert len(provider.posts) == 2


def test_lost_verify_response_can_confirm_by_profile_without_replay(scenario):
    provider, _, _, make = scenario
    provider.timeout_verify = True
    with make() as api:
        api.request_otp(NEW)
        api.verify_otp(NEW, "123456")
    assert provider.mobile == NEW and len(provider.posts) == 2


def test_unresolved_previous_update_blocks_different_customer(scenario):
    provider, _, _, make = scenario
    provider.update_on_verify = False
    with make() as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError):
            api.verify_otp(NEW, "123456", poll_attempts=1)
        with pytest.raises(JioWebError) as caught:
            api.request_otp("9000100021")
        assert caught.value.code == "web_previous_update_pending"
    assert len(provider.posts) == 2


@pytest.mark.parametrize("login", [False, "false", None, 1])
def test_expired_or_invalid_login_blocks_all_mutations(scenario, login):
    provider, _, _, make = scenario
    provider.login = login
    with make() as api, pytest.raises(JioWebError) as caught:
        api.request_otp(NEW)
    assert caught.value.code == "web_session_expired"
    assert provider.posts == []


def test_wrong_selected_account_blocks_number_change(scenario):
    provider, _, _, make = scenario
    provider.service = "+919000100001"
    with make() as api, pytest.raises(JioWebError) as caught:
        api.request_otp(NEW)
    assert caught.value.code == "web_account_changed"
    assert provider.posts == []


def test_cancel_fence_before_post_sends_nothing(scenario):
    provider, session, _, make = scenario
    guard = Mock(side_effect=[None, WorkerError("job_state_changed", "cancelled")])
    with make() as api, pytest.raises(WorkerError):
        api.request_otp(NEW, before_input=guard)
    assert provider.posts == [] and session["pending"] is None


def test_vault_is_encrypted_and_wrong_key_rejected(tmp_path):
    path = tmp_path / "session.enc"
    key = Fernet.generate_key().decode()
    vault = SessionVault(path, key)
    data = {"version": 1, "service_id": "synthetic-service", "cookies": [{"name": "s", "value": "secret-cookie"}]}
    vault.save(data)
    assert b"secret-cookie" not in path.read_bytes()
    assert vault.load() == data
    with pytest.raises(JioWebError):
        SessionVault(path, Fernet.generate_key().decode()).load()


def test_sanitized_har_rejected_and_only_jio_session_imported(tmp_path):
    def entry(host, cookie=""):
        return {"request": {"url": host + SETTINGS_PATH, "headers": [{"name": "Cookie", "value": cookie}]},
                "response": {"status": 200, "content": {"text": json.dumps({"userDetail": {"displayServiceId": "test-fiber"}})}}}
    path = tmp_path / "sample.har"
    path.write_text(json.dumps({"log": {"entries": [entry(ORIGIN)]}}))
    with pytest.raises(JioWebError) as caught:
        session_from_har(path)
    assert caught.value.code == "web_session_missing"
    path.write_text(json.dumps({"log": {"entries": [entry("https://unrelated.example", "s=bad"),
                                                      entry(ORIGIN, "s=synthetic-session; x=second")]}}))
    data = session_from_har(path)
    assert {c["name"]: c["value"] for c in data["cookies"]} == {"s": "synthetic-session", "x": "second"}
    assert "bad" not in json.dumps(data)


@pytest.mark.parametrize("registered,cleared", [(OLD, False), (NEW, True)])
def test_import_refreshed_session_preserves_unconfirmed_update(tmp_path, monkeypatch, registered, cleared):
    from workers import jio_web_api as module
    key = Fernet.generate_key().decode()
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", key)
    vault = SessionVault(tmp_path / "test-session.enc", key)
    pending = {"phase": "verify_accepted", "mobile": NEW, "request_id": "test-order"}
    session = {"version": 1, "service_id": "test-fiber", "user_agent": "test",
               "cookies": [{"name": "session", "value": "test-secret", "path": "/"}], "pending": pending}
    vault.save(session)
    monkeypatch.setattr(module, "session_from_har", Mock(return_value={**session, "pending": None}))

    class ImportClient:
        def __init__(self, data, _persist):
            self._checked_mobile = registered

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def check_session(self):
            return {"service_last4": "test", "mobile_last4": registered[-4:]}

        def _save(self):
            pass

    monkeypatch.setattr(module, "JioWebApiClient", ImportClient)
    assert module.main(["--session", str(vault.path), "import-har", "synthetic.har"]) == 0
    assert vault.load()["pending"] == (None if cleared else pending)


def test_import_cannot_move_pending_update_to_another_account(tmp_path, monkeypatch):
    from workers import jio_web_api as module
    key = Fernet.generate_key().decode()
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", key)
    vault = SessionVault(tmp_path / "test-session.enc", key)
    previous = {"version": 1, "service_id": "test-fiber", "cookies": [{"name": "s", "value": "test"}],
                "pending": {"phase": "verify_uncertain", "mobile": NEW}}
    vault.save(previous)
    monkeypatch.setattr(module, "session_from_har", Mock(return_value={**previous, "service_id": "other-service"}))
    assert module.main(["--session", str(vault.path), "import-har", "synthetic.har"]) == 2
    assert vault.load() == previous


def test_web_worker_number_actions_and_preflight_do_not_touch_adb():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(number_backend="web", worker_id="test-web-worker")
    worker.device = Mock()
    worker.client = Mock()
    worker.heartbeat = Mock()
    worker._web_call = Mock(return_value="otp_requested")
    worker.preflight()
    assert worker.request_otp(NEW) == "otp_requested"
    worker.verify_otp(NEW, "123456")
    worker.prepare_myjio_mobile_entry()
    assert worker.prepare_expired_otp_standby_if_idle() is False
    worker.postcheck_waiting_otp_request()
    assert worker.device.mock_calls == []


def test_worker_rejects_backend_switch_during_an_active_otp():
    import mongomock
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(number_backend="web", dry_run=False, worker_id="test-worker")
    worker.heartbeat = Mock()
    worker.fail_job = Mock()
    job = {"_id": "test-order", "state": "ready_verify_otp", "number_backend": "adb",
           "lease_owner": "test-worker"}
    worker.jobs = mongomock.MongoClient(tz_aware=True).db.jobs
    worker.jobs.insert_one(job)
    worker.process_job(job)
    assert worker.fail_job.call_args.args[2].code == "web_backend_changed"


@pytest.mark.parametrize("active", [True, False])
def test_worker_hold_uses_web_context_without_phone_ui(active):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(number_backend="web", worker_id="test-worker")
    worker.device = Mock()
    worker._require_device_input_owned = Mock()
    worker.jobs = SimpleNamespace(find_one=Mock(side_effect=[{"_id": "held"}, None, None]), update_one=Mock())
    worker.decrypt = Mock(return_value=NEW)
    worker._web_call = Mock(return_value=active)
    worker.heartbeat = Mock()
    now = datetime.now(timezone.utc)
    job = {"_id": "held", "state": "otp_retry_hold", "otp_generation": 1,
           "mobile_ciphertext": "encrypted", "otp_expires_at": now + timedelta(minutes=1),
           "web_request_id": "held:0:0", "otp_expiry_requeues": 0}
    worker.resume_held_customer_otp(job)
    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["state"] == ("awaiting_customer_otp" if active else "awaiting_customer_resend")
    assert worker.device.mock_calls == []


def test_submitted_web_update_expiry_does_not_start_another_otp():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(number_backend="web")
    worker.fail_job, worker.wait_for_customer_resend = Mock(), Mock()
    now = datetime.now(timezone.utc)
    worker.defer_verify_interruption(
        {"_id": "test", "otp_expires_at": now - timedelta(seconds=1), "otp_verify_submit_started_at": now},
        WorkerError("otp_not_verified", "not confirmed"),
    )
    assert worker.fail_job.call_args.args[2].code == "web_update_unconfirmed"
    worker.wait_for_customer_resend.assert_not_called()


def test_owner_can_close_unconfirmed_ad_hoc_test_without_faking_api_proof(scenario):
    provider, session, _, make = scenario
    session["pending"] = {"phase": "verify_accepted", "mobile": NEW,
                          "previous_mobile": OLD, "reference": "synthetic-reference", "request_id": None}
    with make() as api:
        result = api.close_test_attempt(OLD)
    assert result["disposition"] == "owner_closed_unconfirmed_test"
    assert session["pending"] is None
    assert session.get("api_number_change_verified") is not True
    assert session["manual_test_history"][0]["attempt"]["mobile"] == NEW
    assert provider.posts == []


@pytest.mark.parametrize("request_id", ["paid-order:0:0", "", "order-bound"])
def test_diagnostic_close_never_abandons_an_order_bound_attempt(scenario, request_id):
    provider, session, _, make = scenario
    session["pending"] = {"phase": "verify_accepted", "mobile": NEW,
                          "previous_mobile": OLD, "request_id": request_id}
    with make() as api, pytest.raises(JioWebError) as caught:
        api.close_test_attempt(OLD)
    assert caught.value.code == "web_test_close_blocked"
    assert session["pending"] is not None
    assert provider.paths == []


def test_owner_review_requires_exact_fresh_current_number(scenario):
    _, session, _, make = scenario
    session["pending"] = {"phase": "verify_uncertain", "mobile": NEW, "previous_mobile": OLD}
    with make() as api, pytest.raises(JioWebError) as caught:
        api.close_test_attempt("9000100021")
    assert caught.value.code == "web_account_changed"
    assert session["pending"] is not None


def test_owner_review_can_only_prove_api_change_when_full_target_is_read(scenario):
    provider, session, _, make = scenario
    provider.mobile = NEW
    session["pending"] = {"phase": "verify_accepted", "mobile": NEW, "previous_mobile": OLD}
    with make() as api:
        result = api.close_test_attempt(NEW)
    assert result["disposition"] == "profile_confirmed"
    assert session["api_number_change_verified"] is True
    assert provider.posts == []


@pytest.mark.parametrize("status", [200, 400])
def test_error_message_only_wrong_otp_is_explicit_rejection_not_uncertain(scenario, status):
    provider, session, saved, make = scenario
    provider.verify_response = {"errorMessage": "OTP_AUTHENTICATION_FAILED"}
    provider.verify_status = status
    provider.update_on_verify = False
    rejected = Mock()
    with make() as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456", on_rejection=rejected)
        assert caught.value.code == "customer_otp_rejected"
        assert api.last_mutation_metadata["error_fields"] == ["errorMessage"]
        assert "123456" not in json.dumps(api.last_mutation_metadata)
    rejected.assert_called_once()
    assert session["pending"]["phase"] == "requested"
    assert all("123456" not in json.dumps(data) for data in saved)


def test_error_message_only_quota_is_not_counted_as_wrong_otp(scenario):
    provider, session, _, make = scenario
    provider.verify_response = {"errorMessage": "EXCEEDED_MAX_OTP_VALIDATION"}
    provider.verify_status = 400
    rejected = Mock()
    with make() as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456", on_rejection=rejected)
    assert caught.value.code == "provider_otp_limit"
    rejected.assert_not_called()


def test_wrong_otp_has_one_post_no_pre_reads_or_artificial_wait(scenario):
    provider, session, _, make = scenario
    provider.verify_response = {"errorMessage": "Incorrect OTP"}
    provider.verify_status = 400
    rejected = Mock()
    with make() as api:
        api.request_otp(NEW)
        start = len(provider.paths)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "000000", on_rejection=rejected)
        assert caught.value.code == "customer_otp_rejected"
        assert provider.paths[start:] == [UPDATE_PATH]
        assert session["pending"]["phase"] == "requested"
        api.sleep.assert_not_called()
    rejected.assert_called_once()


def test_duplicate_request_and_hold_do_not_reload_active_profile(scenario):
    provider, _, _, make = scenario
    with make() as api:
        api.request_otp(NEW, request_id="order:0:0")
        start = len(provider.paths)
        assert api.request_otp(NEW, request_id="order:0:0") == "otp_requested"
        assert api.challenge_active(NEW, request_id="order:0:0") is True
        assert provider.paths[start:] == []


def test_resend_preserves_context_without_profile_reads(scenario):
    provider, _, _, make = scenario
    with make() as api:
        api.request_otp(NEW, request_id="order:0:0")
        start = len(provider.paths)
        assert api.request_otp(NEW, request_id="order:1:1", allow_current_otp_resend=True) == "otp_requested"
        assert provider.paths[start:] == [UPDATE_PATH]
    assert provider.posts[-1]["eventType"] == "REG_MOBILE_NO_OTP_RESEND"


def test_wrong_then_correct_across_new_clients_uses_same_bound_request(scenario):
    provider, session, _, make = scenario
    with make() as api:
        api.request_otp(NEW, request_id="order:0:0")
    provider.verify_response, provider.verify_status = {"errorMessage": "Invalid OTP"}, 400
    with make(copy.deepcopy(session)) as api:
        with pytest.raises(JioWebError):
            api.verify_otp(NEW, "000000", request_id="order:0:0")
        rejected_state = copy.deepcopy(api.session)
    provider.verify_response = {"eventType": "REG_MOBILE_NO_OTP", "otpFlag": False, "refNumber": "MR_TEST"}
    provider.verify_status = 200
    start = len(provider.paths)
    with make(rejected_state) as api:
        api.verify_otp(NEW, "123456", request_id="order:0:0")
        api.sleep.assert_not_called()
    assert provider.paths[start] == UPDATE_PATH
    assert provider.posts[0]["eventType"] == "REG_MOBILE_NO"
    assert len(provider.posts) == 3


@pytest.mark.parametrize("change", ["service", "cookies", "missing_binding", "expired"])
def test_stale_rebound_or_legacy_challenge_cannot_submit_an_otp(scenario, change):
    provider, session, _, make = scenario
    with make() as api:
        api.request_otp(NEW)
    data = copy.deepcopy(session)
    if change == "service":
        data["service_id"] = "+919000100001"
    elif change == "cookies":
        data["cookies"][0]["value"] = "different-login"
    elif change == "missing_binding":
        data["pending"].pop("bound_service_id")
    else:
        data["pending"]["expires_at"] = 99
    start = len(provider.paths)
    with make(data) as api, pytest.raises(JioWebError) as caught:
        api.verify_otp(NEW, "123456")
    assert caught.value.code == "web_otp_context_missing"
    assert provider.paths[start:] == []


def test_registered_target_does_not_erase_another_order_pending_record(scenario):
    provider, session, _, make = scenario
    with make() as api:
        api.request_otp(NEW, request_id="owner-order")
        provider.mobile = NEW
        before = copy.deepcopy(session["pending"])
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456", request_id="different-order")
    assert caught.value.code == "web_otp_context_missing"
    assert session["pending"] == before and len(provider.posts) == 1


def test_active_otp_blocks_diagnostic_reads_and_mode_checks_without_http(scenario):
    provider, _, _, make = scenario
    with make() as api:
        api.request_otp(NEW)
        start = len(provider.paths)
        for action in (api.check_session, api.ensure_idle_context):
            with pytest.raises(JioWebError) as caught:
                action()
            assert caught.value.code == "web_challenge_active"
        assert provider.paths[start:] == []


def test_fast_confirmation_has_only_200ms_pauses_and_is_bounded(scenario):
    provider, _, _, make = scenario
    provider.update_on_verify = False
    with make() as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456", poll_attempts=6)
        assert caught.value.code == "web_update_pending"
        assert [call.args[0] for call in api.sleep.call_args_list] == [0.2] * 5
    assert len(provider.posts) == 2


def test_cookie_rotation_binding_survives_restarting_the_client(scenario):
    provider, session, _, make = scenario
    def rotate(request):
        response = provider.handle(request)
        if request.method == "POST":
            response.headers["set-cookie"] = "session=rotated-secret; Domain=.jio.com; Path=/; Secure"
        return response
    with JioWebApiClient(session, lambda _data: None, transport=httpx.MockTransport(rotate),
                         clock=lambda: 100, sleep=Mock()) as api:
        api.request_otp(NEW)
    with make(copy.deepcopy(session)) as api:
        api.verify_otp(NEW, "123456")
    assert provider.mobile == NEW and len(provider.posts) == 2


def test_shared_socket_pool_does_not_share_cookies_between_clients():
    from workers.jio_web_api import JioConnectionPool
    headers = []
    def handle(request):
        headers.append(request.headers.get("cookie"))
        return httpx.Response(200, json={}, headers={"set-cookie": "private=first; Path=/"})
    transport = httpx.MockTransport(handle)
    close = transport.close = Mock()
    pool = JioConnectionPool(transport)
    with httpx.Client(transport=pool) as first:
        first.get(ORIGIN)
    with httpx.Client(transport=pool) as second:
        second.get(ORIGIN)
    assert headers == [None, None]
    close.assert_not_called()
    pool.shutdown()
    close.assert_called_once()


def test_worker_keeps_sockets_but_reloads_encrypted_challenge_each_action(scenario, tmp_path, monkeypatch):
    from workers import jio_web_api as module
    provider, state, _, _ = scenario
    key = Fernet.generate_key().decode()
    vault = SessionVault(tmp_path / "session.enc", key)
    vault.save(state)
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(web_session_path=str(vault.path), encryption_key=key,
                                     otp_timeout_seconds=300)
    pool = module.JioConnectionPool(httpx.MockTransport(provider.handle))
    factory = Mock(return_value=pool)
    monkeypatch.setattr(module, "JioConnectionPool", factory)
    assert worker._web_call("request_otp", NEW, request_id="order:0:0") == "otp_requested"
    saved = vault.load()
    assert saved["pending"]["bound_service_id"] == state["service_id"]
    assert saved["pending"]["cookie_fingerprint"]
    worker._web_call("verify_otp", NEW, "123456", request_id="order:0:0")
    factory.assert_called_once()
    assert vault.load()["pending"] is None
    pool.shutdown()


def test_worker_does_not_reuse_a_challenge_after_external_login_replacement(scenario, tmp_path, monkeypatch):
    from workers import jio_web_api as module
    provider, state, _, _ = scenario
    key = Fernet.generate_key().decode()
    vault = SessionVault(tmp_path / "session.enc", key)
    vault.save(state)
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(web_session_path=str(vault.path), encryption_key=key,
                                     otp_timeout_seconds=300)
    pool = module.JioConnectionPool(httpx.MockTransport(provider.handle))
    monkeypatch.setattr(module, "JioConnectionPool", lambda: pool)
    worker._web_call("request_otp", NEW, request_id="order:0:0")
    updated = vault.load()
    updated["cookies"][0]["value"] = "externally-replaced-login"
    vault.save(updated)
    with pytest.raises(WorkerError) as caught:
        worker._web_call("verify_otp", NEW, "123456", request_id="order:0:0")
    assert caught.value.code == "web_otp_context_missing"
    assert len(provider.posts) == 1
    pool.shutdown()


def test_accepted_update_reads_target_first_then_checks_full_service(scenario):
    provider, _, _, make = scenario
    with make() as api:
        api.request_otp(NEW)
        start = len(provider.paths)
        api.verify_otp(NEW, "123456")
        api.sleep.assert_not_called()
    assert provider.paths[start:] == [UPDATE_PATH, PROFILE_PATH, SETTINGS_PATH]


def test_successful_post_cannot_hide_a_changed_bound_service(scenario):
    provider, session, _, _ = scenario
    def switch_after_post(request):
        response = provider.handle(request)
        if request.method == "POST" and json.loads(request.content).get("eventType") == "REG_MOBILE_NO_OTP":
            provider.service = "+919000100001"
        return response
    with JioWebApiClient(session, lambda _: None, transport=httpx.MockTransport(switch_after_post),
                         clock=lambda: 100) as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456")
        assert caught.value.code == "web_account_changed"
    assert session.get("api_number_change_verified") is not True
    assert session["pending"]["phase"] == "verify_accepted"


def test_uncertain_post_keeps_full_authentication_recovery_checks(scenario):
    provider, _, _, make = scenario
    provider.timeout_verify = True
    with make() as api:
        api.request_otp(NEW)
        start = len(provider.paths)
        api.verify_otp(NEW, "123456")
    assert provider.paths[start:] == [UPDATE_PATH, AUTH_PATH, SETTINGS_PATH, PROFILE_PATH]


def test_identical_profile_cookies_need_no_redundant_disk_writes(scenario):
    _, _, saved, make = scenario
    with make() as api:
        api.check_session()
        start = len(saved)
        for _ in range(3):
            assert api.profile() == OLD
        assert len(saved) == start


def test_fresh_profile_requests_revalidate_and_timing_trace_has_no_secrets(scenario):
    provider, session, _, _ = scenario
    def fresh_profile(request):
        if request.url.path == PROFILE_PATH:
            assert request.headers["cache-control"] == "no-cache"
            assert request.headers["pragma"] == "no-cache"
        response = provider.handle(request)
        response.headers["age"] = "12"
        response.headers["x-cache"] = "HIT"
        return response
    with JioWebApiClient(session, lambda _: None, transport=httpx.MockTransport(fresh_profile),
                         clock=lambda: 100) as api:
        api.request_otp(NEW)
        api.verify_otp(NEW, "123456", before_input=lambda: None)
        trace = json.dumps(api.timings)
        assert "123456" not in trace and "synthetic-secret" not in trace
        assert OLD not in trace and NEW not in trace
        http = [event for event in api.timings if event["stage"] == "http"]
        assert all(event["cache_age_seconds"] == 12 and event["cache_hit"] for event in http)
        assert any(event["stage"] == "input_fence" for event in api.timings)
        assert any(event["stage"] == "profile_observation" and event["target_confirmed"] for event in api.timings)
        assert all(event.get("elapsed_ms", 0) >= 0 for event in api.timings)


def test_fast_confirmation_never_becomes_an_unbounded_read_or_post_loop(scenario):
    provider, _, _, make = scenario
    provider.update_on_verify = False
    with make() as api:
        api.request_otp(NEW)
        start = provider.paths.count(PROFILE_PATH)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456", poll_attempts=1000)
        assert caught.value.code == "web_update_pending"
        assert provider.paths.count(PROFILE_PATH) - start == 20
        assert len(api.timings) <= 128
        assert api.timings[0]["stage"]
        assert len(provider.posts) == 2
        assert api.session["pending"]["phase"] == "verify_accepted"


def test_slow_profile_reads_stop_new_reads_when_time_budget_is_spent(scenario):
    provider, session, _, _ = scenario
    provider.update_on_verify = False
    meter = [0.0]
    def handle(request):
        if request.url.path == PROFILE_PATH:
            meter[0] += 11
        return provider.handle(request)
    def sleep(delay):
        meter[0] += delay
    with JioWebApiClient(session, lambda _: None, transport=httpx.MockTransport(handle),
                         clock=lambda: 100, sleep=sleep, performance_clock=lambda: meter[0]) as api:
        api.request_otp(NEW)
        start = provider.paths.count(PROFILE_PATH)
        with pytest.raises(JioWebError) as caught:
            api.verify_otp(NEW, "123456")
        assert caught.value.code == "web_update_pending"
        assert provider.paths.count(PROFILE_PATH) - start == 2
        assert len(provider.posts) == 2
