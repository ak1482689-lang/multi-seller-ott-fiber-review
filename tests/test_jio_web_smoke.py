from contextlib import nullcontext
import copy
import json
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from workers import jio_web_smoke as smoke
from workers.jio_web_api import JioWebError
from workers.jio_stb_worker import WorkerError


OLD, NEW = "9000100011", "9000100018"


@pytest.fixture
def harness(monkeypatch):
    worker = SimpleNamespace(acquire_device_lease=Mock(return_value=1),
                             release_device_lease=Mock(), _require_device_input_owned=Mock(),
                             jobs=SimpleNamespace(find_one=Mock(return_value=None)))
    vault = SimpleNamespace(locked=lambda: nullcontext())
    first = Mock()
    first.__enter__ = Mock(return_value=first)
    first.__exit__ = Mock(return_value=False)
    first._checked_mobile = OLD
    first.session = {"service_id": "test-service", "api_number_change_verified": False}
    first.check_session.return_value = {"service_last4": "test", "mobile_last4": "0000"}
    first.close_test_attempt.return_value = {"disposition": "owner_closed_unconfirmed_test"}
    first.request_otp.return_value = "otp_requested"
    fresh = Mock()
    fresh.__enter__ = Mock(return_value=fresh)
    fresh.__exit__ = Mock(return_value=False)
    fresh._checked_mobile = NEW
    fresh.check_session.return_value = {"service_last4": "test", "mobile_last4": "1111"}
    factory = Mock(side_effect=[first, fresh])
    monkeypatch.setattr(smoke.JioWebApiClient, "from_vault", factory)
    return worker, vault, first, fresh, factory


def test_live_harness_uses_device_fence_and_requires_fresh_client_full_number(harness):
    worker, vault, first, fresh, factory = harness
    first.verify_otp.side_effect = [JioWebError("customer_otp_rejected"), None]
    messages = []
    result = smoke.run_test(worker, vault, NEW, OLD, close_reviewed=True, check_wrong=True,
                            read_otp=lambda _prompt: "123456", report=messages.append)
    assert result["mobile_last4"] == "1111"
    worker.release_device_lease.assert_called_once()
    first.close_test_attempt.assert_called_once_with(OLD)
    assert [call.args[1] for call in first.verify_otp.call_args_list] == ["000000", "123456"]
    assert factory.call_count == 2
    assert "123456" not in " ".join(messages)


def test_an_active_customer_order_blocks_the_entire_live_test(harness):
    worker, vault, _, _, factory = harness
    worker.jobs.find_one.return_value = {"_id": "paid-order"}
    with pytest.raises(WorkerError) as exc:
        smoke.run_test(worker, vault, NEW, OLD)
    assert exc.value.code == "active_order"
    factory.assert_not_called()
    worker.release_device_lease.assert_called_once()


def test_other_device_owner_means_no_sms_and_no_release_of_its_lease(harness):
    worker, vault, _, _, factory = harness
    worker.acquire_device_lease.return_value = None
    with pytest.raises(WorkerError) as exc:
        smoke.run_test(worker, vault, NEW, OLD)
    assert exc.value.code == "device_busy"
    factory.assert_not_called()
    worker.release_device_lease.assert_not_called()


def test_unconfirmed_verification_does_not_count_as_success(harness):
    worker, vault, first, _, factory = harness
    first.verify_otp.side_effect = JioWebError("web_update_pending")
    with pytest.raises(JioWebError) as exc:
        smoke.run_test(worker, vault, NEW, OLD, read_otp=lambda _: "123456", report=Mock())
    assert exc.value.code == "web_update_pending"
    assert factory.call_count == 1
    worker.release_device_lease.assert_called_once()


def test_wrong_otp_must_be_explicitly_rejected_before_correct_code_is_submitted(harness):
    worker, vault, first, _, _ = harness
    first.verify_otp.side_effect = JioWebError("provider_otp_limit")
    with pytest.raises(JioWebError) as exc:
        smoke.run_test(worker, vault, NEW, OLD, check_wrong=True,
                       read_otp=lambda _: "123456", report=Mock())
    assert exc.value.code == "provider_otp_limit"
    assert first.verify_otp.call_count == 1
    worker.release_device_lease.assert_called_once()


def test_default_cli_does_not_load_worker_or_send_sms(monkeypatch):
    factory = Mock()
    monkeypatch.setattr(smoke, "JioWorker", factory)
    assert smoke.main(["--mobile", NEW, "--expected-current", OLD]) == 2
    factory.assert_not_called()


def test_diagnostic_context_cannot_unlock_production_api_and_restores_checks(harness):
    worker, vault, first, _, _ = harness
    original_check = first.check_session

    def verified(*_args, **_kwargs):
        assert first.check_session is original_check
        assert first.check_session()["service_last4"] == "test"
        first.session["api_number_change_verified"] = True

    first.verify_otp.side_effect = verified
    smoke.run_test(worker, vault, NEW, OLD, preserve_request_context=True,
                   read_otp=lambda _: "123456", report=Mock())
    assert first.check_session is original_check
    assert first.session["api_number_change_verified"] is False
    assert first.session["diagnostic_number_change_confirmed"] is True
    worker.release_device_lease.assert_called_once()


def test_real_client_diagnostic_preserves_one_request_across_wrong_then_correct(monkeypatch):
    """Synthetic provider guards the HTTP sequence; no live service is used."""
    from workers.jio_web_api import AUTH_PATH, SETTINGS_PATH, PROFILE_PATH, UPDATE_PATH, JioWebApiClient

    state = {"version": 1, "service_id": "test-service",
             "cookies": [{"name": "session", "value": "synthetic-secret", "path": "/"}],
             "pending": None, "api_number_change_verified": False}
    calls = []
    current = OLD
    context_open = False

    def provider(request):
        nonlocal current, context_open
        calls.append((request.method, request.url.path))
        if request.method == "GET":
            # This is a test of the approved website sequence, not a claim
            # about an officially documented Jio context-reset contract.
            if context_open:
                pytest.fail("An intermediate GET broke the diagnostic OTP request sequence")
            body = {
                AUTH_PATH: {"loginFlag": True},
                SETTINGS_PATH: {"userDetail": {"displayServiceId": "test-service"}},
                PROFILE_PATH: {"customerDataList": [{"entityType": "REG_MOBILE_NO", "entityValue": current}]},
            }[request.url.path]
            return httpx.Response(200, json=body)
        assert request.url.path == UPDATE_PATH
        payload = json.loads(request.content)
        if payload["eventType"] == "REG_MOBILE_NO":
            context_open = True
            return httpx.Response(200, json={"eventType": "REG_MOBILE_NO", "otpFlag": True})
        assert context_open and payload["eventType"] == "REG_MOBILE_NO_OTP"
        if payload["value"] != "123456":
            return httpx.Response(400, json={"errorMessage": "Incorrect OTP"})
        current, context_open = NEW, False
        return httpx.Response(200, json={"eventType": "REG_MOBILE_NO_OTP", "otpFlag": False, "refNumber": "MR_SYNTHETIC"})

    def persist(updated):
        state.clear()
        state.update(copy.deepcopy(updated))

    monkeypatch.setattr(JioWebApiClient, "from_vault", staticmethod(
        lambda _vault: JioWebApiClient(copy.deepcopy(state), persist,
                                      transport=httpx.MockTransport(provider), sleep=Mock())))
    worker = SimpleNamespace(acquire_device_lease=Mock(return_value=1),
                             release_device_lease=Mock(), _require_device_input_owned=Mock(),
                             jobs=SimpleNamespace(find_one=Mock(return_value=None)))
    vault = SimpleNamespace(locked=lambda: nullcontext())
    messages = []
    result = smoke.run_test(worker, vault, NEW, OLD, check_wrong=True,
                            preserve_request_context=True, read_otp=lambda _: "123456",
                            report=messages.append)
    first_post = calls.index(("POST", UPDATE_PATH))
    assert calls[first_post:first_post + 3] == [("POST", UPDATE_PATH)] * 3
    assert result["mobile_last4"] == "1111"
    assert state["pending"] is None
    assert state["api_number_change_verified"] is False
    assert state["diagnostic_number_change_confirmed"] is True
    assert "123456" not in json.dumps(state) and "123456" not in " ".join(messages)
    worker.release_device_lease.assert_called_once()
