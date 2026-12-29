"""Confirmation is a bounded UI approval; an OTP hold is not a refund window."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import ValidationError

from admin import orders as admin_orders
from handlers import jio_automation
from reseller_gateway import service
from reseller_gateway.models import ExternalMobileChangeRequest
from tests.test_jio_preotp_customer_controls import Jobs


def _job(**fields):
    return {"_id": "JIO-CONFIRM", "order_id": "ORD-CONFIRM", "user_id": 123,
            "state": "awaiting_customer_otp", "otp_generation": 2,
            "mobile_ciphertext": "encrypted-existing", "mobile_change_count": 0,
            "otp_request_confirmed": True, "mobile_last4": "1234",
            "otp_expires_at": datetime.now(timezone.utc) + timedelta(minutes=4), **fields}


def _query(data="jio_change:JIO-CONFIRM", user_id=123):
    return SimpleNamespace(data=data, from_user=SimpleNamespace(id=user_id), answer=AsyncMock(),
                           message=SimpleNamespace(reply_text=AsyncMock()), edit_message_text=AsyncMock())


def _context():
    return SimpleNamespace(user_data={}, bot=SimpleNamespace(send_message=AsyncMock()))


@pytest.mark.asyncio
async def test_change_button_only_shows_confirmation_and_does_not_request_number(monkeypatch):
    job = _job()
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=job), update_one=AsyncMock(),
                           find_one_and_update=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    query, context = _query(), _context()
    await jio_automation.jio_change_mobile_callback(SimpleNamespace(callback_query=query), context)
    text = query.message.reply_text.await_args.args[0]
    assert "Nothing changes until you confirm" in text
    assert "Send the new 10-digit" not in text
    assert "awaiting" not in context.user_data
    assert "jio_mobile_change_approved" not in context.user_data
    markup = query.message.reply_text.await_args.kwargs["reply_markup"]
    callbacks = [button.callback_data for row in markup.inline_keyboard for button in row]
    assert callbacks[0].startswith("jio_change_yes:")
    assert callbacks[1].startswith("jio_change_keep:")
    assert all(len(value.encode()) <= 64 for value in callbacks)
    assert "encrypted-existing" not in repr(context.user_data)
    jobs.update_one.assert_not_awaited()
    jobs.find_one_and_update.assert_not_awaited()


@pytest.mark.asyncio
async def test_confirm_yes_authorizes_input_once_without_consuming_number_quota(monkeypatch):
    job = _job()
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=job), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = _context()
    context.user_data["jio_mobile_change_confirmation"] = {
        **jio_automation._mobile_change_snapshot(job, 123, datetime.now(timezone.utc)), "nonce": "abc",
    }
    query = _query("jio_change_yes:abc")
    await jio_automation.jio_change_mobile_confirm_callback(SimpleNamespace(callback_query=query), context)
    assert context.user_data["awaiting"] == "jio_change_mobile:JIO-CONFIRM"
    assert context.user_data["jio_mobile_change_approved"]["mobile_change_count"] == 0
    assert "Send the new 10-digit" in query.edit_message_text.await_args.args[0]
    jobs.update_one.assert_not_awaited()
    await jio_automation.jio_change_mobile_confirm_callback(SimpleNamespace(callback_query=query), context)
    jobs.find_one.assert_awaited_once()
    assert "already used" in query.answer.await_args.args[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [
    {"otp_generation": 3}, {"mobile_ciphertext": "new-generation-secret"}, {"mobile_change_count": 1},
    {"otp_accepted_at": datetime(2026, 10, 7, tzinfo=timezone.utc)}, {"state": "otp_retry_hold"},
])
async def test_confirmation_cannot_authorize_a_changed_or_progressed_order(monkeypatch, change):
    context = _context()
    context.user_data["jio_mobile_change_confirmation"] = {
        **jio_automation._mobile_change_snapshot(_job(), 123, datetime.now(timezone.utc)), "nonce": "abc",
    }
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=_job(**change)), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    query = _query("jio_change_yes:abc")
    await jio_automation.jio_change_mobile_confirm_callback(SimpleNamespace(callback_query=query), context)
    assert "awaiting" not in context.user_data
    assert "jio_mobile_change_approved" not in context.user_data
    query.edit_message_text.assert_not_awaited()
    assert query.answer.await_args.kwargs["show_alert"] is True
    jobs.update_one.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["expired", "foreign", "missing"])
async def test_confirmation_is_bound_to_user_and_five_minute_window(monkeypatch, kind):
    context = _context()
    pending = {**jio_automation._mobile_change_snapshot(_job(), 123, datetime.now(timezone.utc)), "nonce": "abc"}
    if kind == "expired":
        pending["expires_at"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    if kind != "missing":
        context.user_data["jio_mobile_change_confirmation"] = pending
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=_job()), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    query = _query("jio_change_yes:abc", user_id=456 if kind == "foreign" else 123)
    await jio_automation.jio_change_mobile_confirm_callback(SimpleNamespace(callback_query=query), context)
    assert "awaiting" not in context.user_data
    assert "jio_mobile_change_approved" not in context.user_data
    query.edit_message_text.assert_not_awaited()
    jobs.update_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_keep_current_number_preserves_normal_otp_input(monkeypatch):
    context = _context()
    context.user_data["awaiting"] = "jio_otp:JIO-CONFIRM"
    context.user_data["jio_mobile_change_confirmation"] = {
        **jio_automation._mobile_change_snapshot(_job(), 123, datetime.now(timezone.utc)), "nonce": "abc",
    }
    jobs = SimpleNamespace(find_one=AsyncMock(), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    query = _query("jio_change_keep:abc")
    await jio_automation.jio_change_mobile_keep_callback(SimpleNamespace(callback_query=query), context)
    assert context.user_data["awaiting"] == "jio_otp:JIO-CONFIRM"
    assert "No number change or new OTP" in query.edit_message_text.await_args.args[0]
    jobs.find_one.assert_not_awaited()
    jobs.update_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_number_input_cannot_bypass_confirmation_after_restart(monkeypatch):
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=_job()), find_one_and_update=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = _context()
    context.user_data["awaiting"] = "jio_change_mobile:JIO-CONFIRM"
    message = SimpleNamespace(text="9000100022", reply_text=AsyncMock())
    await jio_automation.handle_jio_change_mobile_input(
        SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message), context,
    )
    jobs.find_one_and_update.assert_not_awaited()
    assert "confirmation expired" in message.reply_text.await_args.args[0]


@pytest.mark.asyncio
async def test_plain_otp_for_only_held_order_shows_lock_without_storing_code(monkeypatch):
    held = _job(state="otp_retry_hold", otp_hold_count=1,
                otp_hold_until=datetime.now(timezone.utc) + timedelta(minutes=30))
    jobs = SimpleNamespace(find_one=AsyncMock(
        side_effect=lambda selector, **_kwargs: held if selector.get("state") == "otp_retry_hold" else None,
    ), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    encrypt = Mock()
    monkeypatch.setattr(jio_automation, "encrypt_secret", encrypt)
    context = _context()
    message = SimpleNamespace(text="123456", reply_text=AsyncMock(), delete=AsyncMock())
    handled = await jio_automation.maybe_handle_jio_otp(
        SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message), context,
    )
    assert handled is True
    text = message.reply_text.await_args.args[0]
    assert "Four incorrect OTP" in text and "30 minutes" in text
    assert "Do not send another OTP" in text
    assert "two further" in text
    encrypt.assert_not_called()
    jobs.update_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_active_confirmed_order_takes_precedence_over_other_held_order(monkeypatch):
    jobs = SimpleNamespace(find_one=AsyncMock(return_value=_job()),
                           update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "encrypt_secret", lambda _: "encrypted-otp")
    context = _context()
    message = SimpleNamespace(text="123456", reply_text=AsyncMock(), delete=AsyncMock())
    assert await jio_automation.maybe_handle_jio_otp(
        SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message), context,
    ) is True
    jobs.find_one.assert_awaited_once()
    assert jobs.update_one.await_args.args[1]["$set"]["state"] == "ready_verify_otp"


@pytest.mark.asyncio
async def test_hold_notification_is_durable_and_idempotent(monkeypatch):
    now = datetime.now(timezone.utc)
    job = _job(state="otp_retry_hold", otp_hold_started_at=now, otp_hold_until=now + timedelta(minutes=30))
    jobs = Jobs(job)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = _context()
    await jio_automation._notify_otp_hold(context, job, now)
    await jio_automation._notify_otp_hold(context, job, now)
    context.bot.send_message.assert_awaited_once()
    assert "otp_hold_notice_sent_at" in jobs.document
    assert "otp_hold_notice_lock_until" not in jobs.document
    assert "reply_markup" not in context.bot.send_message.await_args.kwargs


def test_gateway_hold_state_is_queued_secret_free_and_not_refundable():
    now = datetime.now(timezone.utc)
    result = service._public_state(_job(state="otp_retry_hold", otp_accepted_at=now,
        otp_hold_started_at=now, otp_hold_until=now + timedelta(minutes=30), otp_hold_count=1,
        invalid_otp_entries_total=4, otp_ciphertext="secret-otp"))
    assert result["status"] == "queued"
    assert result["otp_temporarily_locked"] is True
    assert result["pre_otp_controls_allowed"] is False
    assert result["otp_hold_count"] == 1 and result["invalid_otp_entries_total"] == 4
    assert result["otp_hold_until"].endswith("+00:00")
    assert "secret-otp" not in repr(result) and "encrypted-existing" not in repr(result)


def test_hold_is_active_but_does_not_occupy_device_queue():
    assert "otp_retry_hold" in jio_automation.ACTIVE_STATES
    assert "otp_retry_hold" not in str(jio_automation.queue_occupancy_filter(datetime.now(timezone.utc)))


@pytest.mark.asyncio
async def test_owner_order_cancellation_selector_includes_held_jobs(monkeypatch):
    jobs = SimpleNamespace(update_many=AsyncMock())
    monkeypatch.setattr(admin_orders, "jio_automation_jobs_col", lambda: jobs)
    await admin_orders._cancel_active_jio_job("ORD-CONFIRM", 999, "Owner cancelled")
    selector = jobs.update_many.await_args.args[0]
    assert "otp_retry_hold" in selector["state"]["$in"]
    assert jobs.update_many.await_args.args[1]["$set"]["otp_idle_cleanup_pending"] is True


def test_expired_hold_shows_waiting_slot_not_an_indefinite_customer_lock():
    now = datetime.now(timezone.utc)
    job = _job(state="otp_retry_hold", otp_hold_until=now - timedelta(seconds=1))
    public = service._public_state(job)
    assert public["status"] == "queued"
    assert public["otp_temporarily_locked"] is False
    assert public["otp_waiting_device_slot"] is True
    text = jio_automation._otp_hold_text(job, now)
    assert "Pause ended" in text and "next free" in text
    assert "Remaining hold: about 0" not in text


@pytest.mark.parametrize("value", [-1, True, "2", 2.0])
def test_generation_snapshot_model_rejects_non_strict_or_negative_values(value):
    with pytest.raises(ValidationError):
        ExternalMobileChangeRequest(mobile="9000100022", expected_otp_generation=value)
