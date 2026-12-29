"""A single paid Jio order enriches its existing private receipt in place."""
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import mongomock
import pytest
from cryptography.fernet import Fernet
from telegram.error import BadRequest, NetworkError

from handlers import jio_automation
from utils import notifications


def notice_order(**extra):
    return {"_id": "ORD-TEST", "user_id": 42,
            "processing_notice_chat_id": 42, "processing_notice_message_id": 77,
            **extra}


def test_combined_receipt_is_compact_complete_and_plain_text():
    text = notifications.build_jio_order_processing_message(
        "ORD-TEST", "Hotstar Super (Automatic)", "******8301",
        app_label="JioHotstar", duration="1 Month", amount_text="₹19",
        quantity=1, orders_ahead=0, otp_eta=(1, 2),
    )
    for required in ("Payment received", "Order confirmed", "Order ID: ORD-TEST",
                     "Hotstar Super (Automatic)", "1 Month", "₹19", "Quantity: 1",
                     "******8301", "Status: Processing", "JioHotstar",
                     "Queue position: #1", "Orders ahead: 0", "1–2 minutes",
                     "2–4 minutes", "only when this bot asks"):
        assert required in text
    assert len(text) < 650
    assert "admin may contact" not in text
    assert "setup started." not in text


def test_unavailable_queue_count_never_claims_first_in_line():
    text = notifications.build_jio_order_processing_message(
        "ORD-TEST", "Plan", "******8301", app_label="JioHotstar",
        orders_ahead=None, otp_eta=(1, 2),
    )
    assert "updating" in text and "#1" not in text
    assert "1–2 minutes" not in text


@pytest.mark.asyncio
async def test_receipt_anchor_is_durably_scoped_to_customer_and_open_order():
    update = AsyncMock(return_value=SimpleNamespace(matched_count=1))
    message = SimpleNamespace(message_id=77, chat=SimpleNamespace(id=42))
    assert await notifications.remember_order_processing_message(
        "ORD-TEST", 42, message,
        orders_factory=lambda: SimpleNamespace(update_one=update),
    ) is True
    selector, mutation = update.await_args.args
    assert selector == {"_id": "ORD-TEST", "user_id": 42,
                        "status": {"$in": ["pending", "processing"]}}
    assert mutation == {"$set": {"processing_notice_chat_id": 42,
                                 "processing_notice_message_id": 77}}


@pytest.mark.asyncio
@pytest.mark.parametrize("order_id,user_id,message_id,chat_id", [
    ("ORD-1, ORD-2", 42, 77, 42),
    ("ORD-TEST", 42, True, 42),
    ("ORD-TEST", 42, -1, 42),
    ("ORD-TEST", 42, 77, -100123),
    ("ORD-TEST", 42, 77, 999),
    ("ORD-TEST", True, 77, 1),
    ("ORD-TEST", 42, None, 42),
])
async def test_invalid_or_shared_receipts_are_never_attached(order_id, user_id, message_id, chat_id):
    factory = Mock()
    message = SimpleNamespace(message_id=message_id, chat=SimpleNamespace(id=chat_id))
    assert not await notifications.remember_order_processing_message(
        order_id, user_id, message, orders_factory=factory,
    )
    factory.assert_not_called()


@pytest.mark.asyncio
async def test_ui_metadata_failure_cannot_raise_or_replay_payment():
    update = AsyncMock(side_effect=RuntimeError("synthetic database outage"))
    assert not await notifications.remember_order_processing_message(
        "ORD-TEST", 42, SimpleNamespace(message_id=77, chat=SimpleNamespace(id=42)),
        orders_factory=lambda: SimpleNamespace(update_one=update),
    )
    update.assert_awaited_once()


@pytest.mark.asyncio
async def test_known_receipt_is_edited_not_duplicated():
    bot = SimpleNamespace(edit_message_text=AsyncMock(), send_message=AsyncMock())
    await notifications.notify_jio_order_queued(
        SimpleNamespace(bot=bot), notice_order(), "combined receipt", reply_markup="controls",
    )
    bot.edit_message_text.assert_awaited_once_with(
        chat_id=42, message_id=77, text="combined receipt", parse_mode=None,
        reply_markup="controls",
    )
    bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure,replace", [
    (BadRequest("Message is not modified"), False),
    (BadRequest("Message to edit not found"), True),
])
async def test_missing_receipt_replaces_but_not_modified_never_duplicates(failure, replace):
    bot = SimpleNamespace(edit_message_text=AsyncMock(side_effect=failure), send_message=AsyncMock())
    await notifications.notify_jio_order_queued(SimpleNamespace(bot=bot), notice_order(), "combined")
    assert bot.send_message.await_count == int(replace)


@pytest.mark.asyncio
async def test_ambiguous_edit_failure_cannot_create_an_extra_message():
    bot = SimpleNamespace(edit_message_text=AsyncMock(side_effect=NetworkError("synthetic timeout")),
                          send_message=AsyncMock())
    with pytest.raises(NetworkError):
        await notifications.notify_jio_order_queued(SimpleNamespace(bot=bot), notice_order(), "combined")
    bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_other_customers_message_is_never_edited():
    bot = SimpleNamespace(edit_message_text=AsyncMock(), send_message=AsyncMock())
    await notifications.notify_jio_order_queued(
        SimpleNamespace(bot=bot), notice_order(processing_notice_chat_id=999), "combined",
    )
    bot.edit_message_text.assert_not_awaited()
    assert bot.send_message.await_args.kwargs["chat_id"] == 42


@pytest.mark.asyncio
async def test_stored_checkout_receipt_is_reused_by_actual_jio_queue(monkeypatch):
    order_rows = mongomock.MongoClient().db.orders
    order_rows.insert_one({"_id": "ORD-TEST", "user_id": 42, "status": "pending",
                           "quantity": 1, "stock_reserved": True, "buyer_info": "9000100026",
                           "final_price": 19})
    orders = SimpleNamespace(update_one=AsyncMock(side_effect=order_rows.update_one),
                             find_one=AsyncMock(side_effect=order_rows.find_one))
    await notifications.remember_order_processing_message(
        "ORD-TEST", 42, SimpleNamespace(message_id=77, chat=SimpleNamespace(id=42)),
        orders_factory=lambda: orders,
    )
    jobs = SimpleNamespace(insert_one=AsyncMock(), update_one=AsyncMock(),
                           count_documents=AsyncMock(return_value=0))
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    bot = SimpleNamespace(send_message=AsyncMock(), edit_message_text=AsyncMock())
    plan = {"plan_id": "plan", "name": "Hotstar Super (Automatic)", "duration": "1 Month",
            "delivery_mode": "manual", "jio_automation": {"enabled": True, "target_app": "jiohotstar"}}
    assert await jio_automation.queue_jio_automation(
        order_rows.find_one({"_id": "ORD-TEST"}), {"_id": "service"}, plan,
        SimpleNamespace(bot=bot),
    ) is True
    bot.edit_message_text.assert_awaited_once()
    bot.send_message.assert_not_awaited()
    message = bot.edit_message_text.await_args.kwargs
    assert message["message_id"] == 77
    assert "Paid: ₹19" in message["text"]
    assert "Queue position: #1" in message["text"]
    assert "9000100026" in message["text"]
    assert "******8301" not in message["text"]
    callbacks = [button.callback_data for row in message["reply_markup"].inline_keyboard for button in row]
    assert "jio_change:JIO-ORD-TEST" in callbacks
    assert "jio_cancel:JIO-ORD-TEST" in callbacks


@pytest.mark.asyncio
async def test_wallet_checkout_remembers_receipt_before_fulfillment(monkeypatch):
    from handlers import catalog
    from tests.test_checkout_idempotency import _callback_update, _service
    from tests.conftest import FakeCollection

    update, query = _callback_update("pay_wallet:one-checkout")
    user_id = update.effective_user.id
    message = SimpleNamespace(message_id=77, chat=SimpleNamespace(id=user_id))
    query.edit_message_text.return_value = message
    events = []
    monkeypatch.setattr(catalog, "services_col", lambda: FakeCollection([_service()]))
    monkeypatch.setattr(catalog, "users_col", lambda: FakeCollection([{"_id": user_id, "user_id": user_id, "wallet_balance": 100}]))
    monkeypatch.setattr(catalog, "_create_order", AsyncMock(return_value="ORD-TEST"))
    monkeypatch.setattr(catalog, "charge_wallet_for_orders", AsyncMock())

    async def remember(order_id, target, receipt, **kwargs):
        assert (order_id, target, receipt) == ("ORD-TEST", user_id, message)
        events.append("remember")

    async def fulfill(*args):
        events.append("fulfill")

    monkeypatch.setattr(catalog, "remember_order_processing_message", remember)
    monkeypatch.setattr(catalog, "attempt_fulfillment", fulfill)
    await catalog.pay_wallet_callback(update, SimpleNamespace(user_data={"order_flow": {
        "service_id": "svc-1", "plan_id": "plan-1", "checkout_id": "one-checkout", "discount": 0,
    }}))
    assert events == ["remember", "fulfill"]
