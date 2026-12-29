"""Customer Jio refund alerts against a synthetic wallet/ledger and Telegram sink."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import mongomock
import pytest
from telegram.error import NetworkError

from handlers import jio_automation as jio
from tests.test_supplier_catalog import Collection
from utils import delivery


class TelegramSink:
    def __init__(self):
        self.accepted = []
        self.fail_ids = set()
        self.pause_owner = None
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def send_message(self, **kwargs):
        recipient = kwargs["chat_id"]
        if recipient in self.fail_ids:
            raise NetworkError("Synthetic Telegram delivery failure")
        if recipient == self.pause_owner:
            self.entered.set()
            await self.release.wait()
        self.accepted.append(kwargs)
        return SimpleNamespace(message_id=len(self.accepted))

    def for_user(self, user_id):
        return [message for message in self.accepted if message["chat_id"] == user_id]


@pytest.fixture
def env(monkeypatch):
    db = mongomock.MongoClient(tz_aware=True).db
    cols = {name: Collection(db[name]) for name in ("orders", "users", "transactions", "jio_automation_jobs")}
    for module in (jio, delivery):
        for name, collection in cols.items():
            if hasattr(module, name + "_col") or name == "users":
                monkeypatch.setattr(module, name + "_col", lambda col=collection: col, raising=False)
    monkeypatch.setattr(jio, "SUPER_ADMIN_IDS", [7, 8])
    monkeypatch.setattr(jio, "JIO_AUTOMATION_ENABLED", False)
    # Coupon/stock reports are outside this test; the actual refund balance,
    # ledger, order CAS and job reconciliation remain real in-memory code.
    monkeypatch.setattr(delivery, "release_coupon_for_order", AsyncMock())
    db.users.insert_one({"_id": "u1", "user_id": 123, "full_name": "Buyer & Co",
                         "username": "buyer_test", "wallet_balance": 10})
    db.orders.insert_one({
        "_id": "ORD-REFUND", "user_id": 123, "status": "processing",
        "service_id": "s1", "plan_id": "p1", "service_name": "Hotstar <Fiber>",
        "fulfillment_mode": "jio_stb", "jio_automation_job_id": "JIO-REFUND",
        "final_price": 19, "payment_method": "wallet", "wallet_charge_state": "activated",
        "buyer_info": "9000100012", "stock_reserved": False,
    })
    db.jio_automation_jobs.insert_one({
        "_id": "JIO-REFUND", "order_id": "ORD-REFUND", "user_id": 123,
        "job_source": "ott", "state": "awaiting_customer_otp", "otp_generation": 1,
        "otp_request_confirmed": True, "attempts": {"verify_otp": 0},
        "mobile_ciphertext": "synthetic-secret-mobile", "otp_ciphertext": "synthetic-secret-otp",
        "mobile_last4": "0001", "lease_until": None, "audit": [],
    })
    bot = TelegramSink()
    context = SimpleNamespace(bot=bot, user_data={"awaiting": "jio_otp:JIO-REFUND"})
    query = SimpleNamespace(data="jio_cancel_confirm:JIO-REFUND", from_user=SimpleNamespace(id=123),
                            answer=AsyncMock(), edit_message_text=AsyncMock())
    return SimpleNamespace(db=db, cols=cols, bot=bot, context=context,
                           update=SimpleNamespace(callback_query=query))


def assert_one_refund(env):
    assert env.db.users.find_one({"user_id": 123})["wallet_balance"] == 29
    assert env.db.transactions.count_documents({"reason": "refund"}) == 1
    order = env.db.orders.find_one({"_id": "ORD-REFUND"})
    assert order["status"] == "refunded" and order["refund_amount"] == 19


async def test_refund_transition_marks_fiber_paid_alert_pending_without_a_notification_callback(env):
    assert await delivery.refund_order_to_wallet(
        "ORD-REFUND", "Synthetic cancellation", expected_status="processing")
    assert_one_refund(env)
    assert env.db.orders.find_one({"_id": "ORD-REFUND"}).get("fiber_paid_notice_pending") is True


async def test_confirmed_customer_refund_notifies_each_owner_with_customer_order_and_amount(env):
    # Removing the owner dispatch from the real cancellation path must fail.
    await jio.jio_cancel_confirm_callback(env.update, env.context)
    assert_one_refund(env)
    assert env.db.orders.find_one({"_id": "ORD-REFUND"}).get("fiber_paid_notice_pending") is True
    for owner_id in (7, 8):
        messages = env.bot.for_user(owner_id)
        assert len(messages) == 1
        message = messages[0]
        text = message["text"]
        assert "Jio Fiber refund" in text and "ORD-REFUND" in text and "₹19" in text
        assert "Buyer &amp; Co" in text and "buyer_test" in text and "123" in text
        assert "Hotstar &lt;Fiber&gt;" in text and "wallet" in text.lower()
        assert "before OTP" in text and "not completed" in text
        assert "synthetic-secret" not in text
        assert "Mobile: 9000100012" in text
        assert message["parse_mode"] == "HTML"
        buttons = [button for row in message["reply_markup"].inline_keyboard for button in row]
        assert any(button.callback_data == "order_view:ORD-REFUND" for button in buttons)
        assert any(button.url == "tg://user?id=123" for button in buttons)
    assert len(env.bot.for_user(123)) == 1
    assert "Mobile: 9000100012" in env.bot.for_user(123)[0]["text"]
    # A repeated callback is not a new refund or a new owner/customer receipt.
    await jio.jio_cancel_confirm_callback(env.update, env.context)
    assert len(env.bot.accepted) == 3
    assert_one_refund(env)


async def test_failed_owner_delivery_recovers_even_when_customer_receipt_was_sent_and_jio_is_off(env):
    # Removing the owner-pending reconciliation branch must fail here.
    env.bot.fail_ids = {8}
    await jio.jio_cancel_confirm_callback(env.update, env.context)
    assert len(env.bot.for_user(7)) == 1 and len(env.bot.for_user(123)) == 1
    env.bot.fail_ids.clear()
    env.db.jio_automation_jobs.update_one({}, {"$set": {
        "customer_cancel_refund_retry_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    await jio.reconcile_jio_automation_jobs(env.context)
    assert len(env.bot.for_user(7)) == len(env.bot.for_user(8)) == len(env.bot.for_user(123)) == 1
    assert_one_refund(env)
    await jio.reconcile_jio_automation_jobs(env.context)
    assert len(env.bot.accepted) == 3


async def test_customer_delivery_failure_does_not_hide_refund_from_owner_or_duplicate_owner_alerts(env):
    env.bot.fail_ids = {123}
    await jio.jio_cancel_confirm_callback(env.update, env.context)
    assert len(env.bot.for_user(7)) == len(env.bot.for_user(8)) == 1
    env.bot.fail_ids.clear()
    env.db.jio_automation_jobs.update_one({}, {"$set": {
        "customer_cancel_refund_retry_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    await jio.reconcile_jio_automation_jobs(env.context)
    assert len(env.bot.accepted) == 3
    assert_one_refund(env)


async def test_no_owner_success_alert_until_interrupted_refund_ledger_is_confirmed(env):
    now = datetime.now(timezone.utc)
    env.db.jio_automation_jobs.update_one({}, {"$set": {
        "state": "cancelled", "pre_otp_cancel_confirmed": True,
        "customer_cancelled_at": now, "customer_cancel_refund_pending": True,
        "customer_cancel_owner_notice_pending": True}})
    env.db.orders.update_one({}, {"$set": {"status": "refund_processing", "refund_original_status": "processing",
        "refund_reason": "Customer cancelled before OTP verification.", "refund_admin_id": None}})
    await jio._settle_customer_cancel_refund(env.context, env.db.jio_automation_jobs.find_one())
    assert env.bot.accepted == []
    assert env.db.users.find_one()["wallet_balance"] == 10
    await delivery.recover_refund_side_effects()
    env.db.jio_automation_jobs.update_one({}, {"$set": {
        "customer_cancel_refund_retry_at": now - timedelta(seconds=1)}})
    await jio.reconcile_jio_automation_jobs(env.context)
    assert len(env.bot.for_user(7)) == len(env.bot.for_user(8)) == 1
    assert_one_refund(env)


@pytest.mark.parametrize("changes", [
    {"job_source": "reseller_gateway"}, {"job_kind": "monthly_activation"},
    {"otp_accepted_at": datetime.now(timezone.utc)}, {"state": "completed"},
])
async def test_ineligible_cancel_never_generates_a_refund_or_success_alert(env, changes):
    env.db.jio_automation_jobs.update_one({}, {"$set": changes})
    await jio.jio_cancel_confirm_callback(env.update, env.context)
    assert env.bot.accepted == []
    assert env.db.users.find_one()["wallet_balance"] == 10
    assert env.db.transactions.count_documents({}) == 0


async def test_overlapping_cancel_callbacks_cannot_duplicate_owner_receipts_or_credit(env):
    env.bot.pause_owner = 7
    first = asyncio.create_task(jio.jio_cancel_confirm_callback(env.update, env.context))
    try:
        await asyncio.wait_for(env.bot.entered.wait(), timeout=1)
        await jio.jio_cancel_confirm_callback(env.update, env.context)
    finally:
        env.bot.release.set()
        await first
    assert len(env.bot.for_user(7)) == len(env.bot.for_user(8)) == 1
    assert_one_refund(env)
