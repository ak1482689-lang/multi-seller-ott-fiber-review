"""Provider rejection must never masquerade as a sent/required customer OTP."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from handlers import jio_automation
from reseller_gateway import service
from tests.conftest import FakeCursor
from utils.jio_customer_controls import (
    BLOCKED_OTP_REQUEST_FAILURES,
    confirmed_otp_request,
)


def _job(**fields):
    return {"_id": "JIO-TRUTH", "order_id": "ORD-TRUTH", "user_id": 123,
            "state": "awaiting_customer_otp", "otp_generation": 2,
            "mobile_last4": "1234", "otp_expires_at": datetime.now(timezone.utc) + timedelta(minutes=4),
            **fields}


@pytest.mark.parametrize("confirmation", [None, False, True, 0, 1, "true", "false", [], {}])
def test_confirmation_is_explicit_boolean_only(confirmation):
    assert confirmed_otp_request({"otp_request_confirmed": confirmation}) is (confirmation is True)
    assert confirmed_otp_request({}) is False


@pytest.mark.parametrize("code", sorted(BLOCKED_OTP_REQUEST_FAILURES))
def test_explicit_provider_error_overrides_stale_confirmation(code):
    job = _job(otp_request_confirmed=True, failure_code=code)
    assert confirmed_otp_request(job) is False
    assert service._public_state(job)["status"] == "queued"


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmation", [None, False, 1, "true"])
async def test_no_otp_prompt_or_prompt_claim_without_confirmed_screen(monkeypatch, confirmation):
    jobs = SimpleNamespace(find_one_and_update=AsyncMock(), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    bot = SimpleNamespace(send_message=AsyncMock())
    await jio_automation._prompt_for_otp(
        SimpleNamespace(bot=bot), _job(otp_request_confirmed=confirmation), datetime.now(timezone.utc),
    )
    jobs.find_one_and_update.assert_not_awaited()
    jobs.update_one.assert_not_awaited()
    bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_prompt_claim_does_not_trust_stale_confirmation_snapshot(monkeypatch):
    jobs = SimpleNamespace(find_one_and_update=AsyncMock(return_value=None), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    bot = SimpleNamespace(send_message=AsyncMock())
    await jio_automation._prompt_for_otp(
        SimpleNamespace(bot=bot), _job(otp_request_confirmed=True), datetime.now(timezone.utc),
    )
    selector = jobs.find_one_and_update.await_args.args[0]
    assert selector["otp_request_confirmed"] is True
    assert selector["otp_generation"] == 2
    bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmation", [None, False, 1, "true"])
async def test_ott_early_code_is_not_stored_or_accepted(monkeypatch, confirmation):
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=_job(otp_request_confirmed=confirmation)),
                           update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    encrypt = Mock()
    monkeypatch.setattr(jio_automation, "encrypt_secret", encrypt)
    message = SimpleNamespace(text="123456", reply_text=AsyncMock(), delete=AsyncMock())
    context = SimpleNamespace(user_data={"awaiting": "jio_otp:JIO-TRUTH"},
                              bot=SimpleNamespace(send_message=AsyncMock()))
    update = SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message)
    assert await jio_automation.maybe_handle_jio_otp(update, context, "jio_otp:JIO-TRUTH") is True
    assert "Do not send an OTP now" in message.reply_text.await_args.args[0]
    assert context.user_data["awaiting"] is None
    encrypt.assert_not_called()
    jobs.update_one.assert_not_awaited()
    context.bot.send_message.assert_not_awaited()
    message.delete.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmation", [None, False, 1, "true"])
async def test_gateway_early_code_is_rejected_before_encryption(monkeypatch, confirmation):
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=_job(otp_request_confirmed=confirmation)),
                           find_one_and_update=AsyncMock())
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    encrypt = Mock()
    monkeypatch.setattr(service, "encrypt_secret", encrypt)
    with pytest.raises(ValueError, match="otp_not_required"):
        await service.submit_external_otp("ORD-TRUTH", "123456", "otp-key")
    encrypt.assert_not_called()
    jobs.find_one_and_update.assert_not_awaited()


@pytest.mark.asyncio
async def test_gateway_otp_cas_cannot_win_after_confirmation_changes(monkeypatch):
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=_job(otp_request_confirmed=True)),
                           find_one_and_update=AsyncMock(return_value=None))
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(service, "encrypt_secret", lambda _: "encrypted-only")
    with pytest.raises(ValueError, match="otp_state_changed"):
        await service.submit_external_otp("ORD-TRUTH", "123456", "otp-key")
    query = jobs.find_one_and_update.await_args.args[0]
    assert query["otp_request_confirmed"] is True
    assert query["otp_generation"] == 2


@pytest.mark.asyncio
async def test_customer_explicit_resend_resets_provider_window_without_reopening_refund(monkeypatch):
    now = datetime.now(timezone.utc)
    job = _job(state="awaiting_customer_resend", otp_expiry_requeues=0,
               otp_accepted_at=now, customer_actions_closed_at=now)
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=job),
                           update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    query = SimpleNamespace(data="jio_resend:JIO-TRUTH", from_user=SimpleNamespace(id=123),
                            answer=AsyncMock(), edit_message_text=AsyncMock())
    await jio_automation.jio_resend_otp_callback(SimpleNamespace(callback_query=query),
                                               SimpleNamespace(user_data={}))
    unset = jobs.update_one.await_args.args[1]["$unset"]
    assert set(jio_automation.OTP_PROVIDER_RECOVERY_FIELDS) <= unset.keys()
    assert "otp_postcheck_error_retries" in unset
    assert "otp_accepted_at" not in unset and "customer_actions_closed_at" not in unset
    assert "invalid_otp_entries_total" not in unset and "otp_hold_count" not in unset
    assert "otp_hold_started_at" not in unset and "otp_hold_until" not in unset
    assert "otp_idle_cleanup_pending" in unset


@pytest.mark.parametrize("confirmation", [None, False, True, 1, "true"])
def test_gateway_exposes_otp_required_only_after_confirmation(confirmation):
    result = service._public_state(_job(otp_request_confirmed=confirmation))
    assert result["status"] == ("otp_required" if confirmation is True else "queued")
    assert result["otp_request_confirmed"] is (confirmation is True)
    assert result["otp_request_pending"] is (confirmation is not True)


@pytest.mark.parametrize("naive", [False, True])
def test_gateway_retry_timestamp_is_safe_utc_metadata(naive):
    retry_at = datetime(2026, 10, 7, 4, 0, tzinfo=timezone.utc)
    if naive:
        retry_at = retry_at.replace(tzinfo=None)
    result = service._public_state(_job(state="ready_request_otp", otp_request_confirmed=False,
        next_attempt_at=retry_at, failure_code="provider_request_unavailable", mobile_ciphertext="SECRET"))
    assert result["next_attempt_at"] == "2026-10-07T04:00:00+00:00"
    assert result["retry_interval_seconds"] == 60
    assert result["status"] == "queued"
    assert "SECRET" not in repr(result)


def _empty_reconcile_jobs():
    return SimpleNamespace(find=lambda _: FakeCursor([]), update_many=AsyncMock(),
                           find_one_and_update=AsyncMock(return_value=None), update_one=AsyncMock())


@pytest.mark.asyncio
async def test_unconfirmed_expiry_is_not_customer_timeout_or_resend(monkeypatch):
    jobs = _empty_reconcile_jobs()
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    await jio_automation.reconcile_jio_automation_jobs(SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock())))
    transitions = [(call.args[0], call.args[1]) for call in jobs.update_many.await_args_list]
    uncertain = [(query, patch) for query, patch in transitions
                 if patch.get("$set", {}).get("failure_code") == "otp_request_unconfirmed"]
    assert len(uncertain) == 1
    query, patch = uncertain[0]
    assert {"otp_request_confirmed": {"$ne": True}} in query["$or"]
    assert "otp_expires_at" in query
    assert patch["$set"]["state"] == "manual_review"
    assert "lease_until" in patch["$unset"]
    for query, patch in transitions:
        if patch.get("$set", {}).get("failure_code") in {"customer_otp_expired", "customer_otp_timeout"}:
            assert query["otp_request_confirmed"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_code", ["provider_request_unavailable", "provider_request_failed"])
async def test_provider_delay_notice_is_not_otp_prompt_and_not_spammed(monkeypatch, failure_code):
    document = _job(state="ready_request_otp", otp_request_confirmed=False, failure_code=failure_code)
    jobs = _empty_reconcile_jobs()
    def find(query):
        eligible = query.get("failure_code") == {"$in": ["provider_request_unavailable", "provider_request_failed"]}
        already_notified = (document.get("provider_request_notice_generation") == document["otp_generation"]
                            and document.get("provider_request_notice_code") == failure_code)
        return FakeCursor([deepcopy(document)] if eligible and not already_notified else [])
    async def claim(_query, patch, **_kwargs):
        document.update(patch["$set"])
        return deepcopy(document)
    jobs.find = find
    jobs.find_one_and_update = AsyncMock(side_effect=claim)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    context = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))
    await jio_automation.reconcile_jio_automation_jobs(context)
    await jio_automation.reconcile_jio_automation_jobs(context)
    context.bot.send_message.assert_awaited_once()
    text = context.bot.send_message.await_args.kwargs["text"]
    assert "Do not send an OTP yet" in text
    assert "OTP sent" not in text
    assert "Reply with" not in text
    assert ("waits 1 minute" in text) is (failure_code == "provider_request_unavailable")
    assert "reply_markup" not in context.bot.send_message.await_args.kwargs
