"""Offline payment-first Fiber checkout; no SMS, device or real money calls."""
import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import mongomock
import pytest

from handlers import catalog, jio_automation, jio_paid_details as details
from tests.test_supplier_catalog import Collection as BaseCollection
from utils import crypto_checkout, delivery


class Collection(BaseCollection):
    async def count_documents(self, *args, **kwargs):
        return self.raw.count_documents(*args, **kwargs)

    def resolve_positional(self, selector, patch):
        # mongomock cannot resolve Mongo's positional `$` when the stock CAS
        # combines a dotted path and $elemMatch. Resolve that matched plan in
        # this in-memory adapter only; keep the real selector/CAS intact.
        if any("plans.$." in path for fields in patch.values() for path in fields):
            document = self.raw.find_one(selector)
            if document is None:
                return patch
            plan_id = selector.get("plans.plan_id") or selector.get("plans", {}).get("$elemMatch", {}).get("plan_id")
            index = next(i for i, plan in enumerate(document["plans"]) if plan["plan_id"] == plan_id)
            patch = {op: {key.replace("plans.$.", f"plans.{index}."): value
                          for key, value in fields.items()} for op, fields in patch.items()}
            # mongomock also ignores $pull on a nested numeric array path.
            for path, match in list(patch.get("$pull", {}).items()):
                if path == f"plans.{index}.fulfillment_reservations":
                    kept = [r for r in document["plans"][index].get("fulfillment_reservations", [])
                            if not all(r.get(key) == value for key, value in match.items())]
                    patch.setdefault("$set", {})[path] = kept
                    del patch["$pull"][path]
            if "$pull" in patch and not patch["$pull"]:
                del patch["$pull"]
        return patch

    async def find_one_and_update(self, selector, patch, **kwargs):
        return self.raw.find_one_and_update(selector, self.resolve_positional(selector, patch), **kwargs)

    async def update_one(self, selector, patch, **kwargs):
        return self.raw.update_one(selector, self.resolve_positional(selector, patch), **kwargs)


def fiber_service():
    return {"_id": "fiber", "name": "Hotstar Fiber", "is_active": True,
            "required_info": "Send activation mobile", "plans": [{
                "plan_id": "p1", "name": "Hotstar Automatic", "is_active": True,
                "delivery_mode": "manual", "duration": "1 Month", "price": 19,
                "stock": 5, "jio_automation": {"enabled": True, "target_app": "jiohotstar"},
            }]}


def paid_order(**extra):
    service = fiber_service()
    return {"_id": "ORD-FIBER", "user_id": 42, "service_id": "fiber", "plan_id": "p1",
            "service_name": "Hotstar Fiber — Hotstar Automatic", "quantity": 1,
            "final_price": 19, "status": "pending", "payment_method": "wallet",
            "wallet_charge_state": "activated", "paid_at": datetime.now(timezone.utc),
            "created_at": datetime.now(timezone.utc), "stock_reserved": False,
            **details.postpayment_fields(service["plans"][0], service), **extra}


def message_update(text, user_id=42):
    return SimpleNamespace(effective_user=SimpleNamespace(id=user_id),
                           message=SimpleNamespace(text=text, reply_text=AsyncMock()))


@pytest.mark.asyncio
@pytest.mark.parametrize('origin', [
    {'storefront_owner_id': 101, 'storefront_bot_id': 123456, 'storefront_quote_id': 'a' * 32},
    {'storefront_owner_id': 101}, {'storefront_bot_id': 123456},
    {'storefront_quote_id': 'a' * 32}, {'storefront_connection_revision': 1},
    {'payment_key': 'storefront:' + 'a' * 32},
])
async def test_unscoped_main_mobile_lookup_excludes_every_storefront_origin(env, origin):
    orders = env.cols['orders']
    orders.raw.update_one({}, {'$set': origin})
    e = message_update('9000100012')
    assert not await details.maybe_handle_paid_mobile(e, SimpleNamespace(user_data={}))
    assert orders.raw.find_one({})['jio_details_state'] == 'awaiting_mobile'


@pytest.mark.asyncio
async def test_unscoped_main_mobile_prefers_only_main_among_two_other_store_orders(env, monkeypatch):
    orders = env.cols['orders']
    for store, bot in ((101, 123456), (202, 654321)):
        orders.raw.insert_one(paid_order(_id=f'CHILD-{store}', storefront_owner_id=store, storefront_bot_id=bot))
    monkeypatch.setattr(delivery, 'attempt_fulfillment', AsyncMock(return_value='queued'))
    assert await details.maybe_handle_paid_mobile(message_update('9000100012'), env.context)
    assert orders.raw.find_one({'_id': 'ORD-FIBER'})['buyer_info'] == '9000100012'
    for store in (101, 202):
        assert orders.raw.find_one({'_id': f'CHILD-{store}'})['jio_details_state'] == 'awaiting_mobile'


def mixed_combo():
    fiber = fiber_service()
    regular = {"_id": "mail", "name": "Mail service", "is_active": True,
               "required_info": "Send your email", "plans": [{
                   "plan_id": "p2", "name": "Regular", "price": 20, "stock": None,
                   "delivery_mode": "manual", "duration": "1 Month", "is_active": True}]}
    items = [(fiber, fiber["plans"][0]), (regular, regular["plans"][0])]
    combo = {"_id": "combo", "name": "Mixed combo", "is_active": True,
             "combo_price": 30, "service_ids": ["fiber", "mail"]}
    return combo, items


@pytest.fixture
def env(monkeypatch):
    db = mongomock.MongoClient(tz_aware=True).db
    cols = {name: Collection(db[name]) for name in ("orders", "services", "pending_payments")}
    for module in (details, delivery, catalog, crypto_checkout):
        for name, col in cols.items():
            if hasattr(module, name + "_col"):
                monkeypatch.setattr(module, name + "_col", lambda col=col: col)
    db.services.insert_one(fiber_service())
    db.orders.insert_one(paid_order())
    context = SimpleNamespace(user_data={}, bot=SimpleNamespace(
        send_message=AsyncMock(return_value=SimpleNamespace(message_id=77, chat=SimpleNamespace(id=42))),
        edit_message_text=AsyncMock(return_value=SimpleNamespace(message_id=77, chat=SimpleNamespace(id=42))),
    ))
    for name in ("_queue_paid_order_notice", "_notify_admins", "record_stock_event",
                 "_maybe_alert_low_stock", "notify_manual_order_staff", "refund_order_to_wallet"):
        monkeypatch.setattr(delivery, name, AsyncMock())
    # Background low-stock alerts are unrelated to the tested state machine.
    monkeypatch.setattr(delivery, "_queue_background", lambda coroutine, *args: coroutine.close())
    monkeypatch.setattr(catalog, "_check_jio_renewal_mobile", AsyncMock(return_value=True))
    monkeypatch.setattr(jio_automation, "queue_jio_automation", AsyncMock(return_value=True))
    return SimpleNamespace(db=db, cols=cols, context=context)


def test_only_configured_fiber_gets_payment_first_and_frozen_terms():
    service = fiber_service()
    plan = service["plans"][0]
    flags = details.postpayment_fields(plan, service, origin_order_id="OLD")
    assert flags["jio_renewal_origin_order_id"] == "OLD"
    assert flags["fulfillment_duration"] == "1 Month"
    assert flags["jio_target_app"] == "jiohotstar"
    assert details.postpayment_fields({**plan, "jio_automation": {"enabled": False}}, service) == {}
    assert details.postpayment_fields({**plan, "delivery_mode": "auto"}, service) == {}


@pytest.mark.parametrize("proof", [
    {"paid_at": datetime.now(timezone.utc)}, {"wallet_charge_state": "activated"},
    {"payment_verified_by_admin_id": 7},
])
def test_recognized_payment_proof(proof):
    assert details.payment_proven(proof)


@pytest.mark.parametrize("proof", [{}, {"paid_at": "yesterday"},
    {"wallet_charge_state": "charging"}, {"payment_verified_by_admin_id": True}])
def test_screenshot_or_pending_payment_is_not_proof(proof):
    assert not details.payment_proven(proof)


def test_admin_approval_proof_accepts_mongo_int64_but_not_invalid_actors():
    from bson.int64 import Int64
    assert details.payment_proven({'payment_verified_by_admin_id': Int64(9000100006)})
    for value in (0, -1, True, False, 7.0, '7', 2**63):
        assert not details.payment_proven({'payment_verified_by_admin_id': value})


async def test_mobile_recovery_selectors_encode_for_real_mongo_signed_int64(env, monkeypatch):
    from bson import BSON
    original = env.cols['orders'].find

    def bson_checked_find(selector, *args, **kwargs):
        BSON.encode(selector)  # mongomock alone accepts out-of-range Mongo integers.
        return original(selector, *args, **kwargs)

    monkeypatch.setattr(env.cols['orders'], 'find', bson_checked_find)
    monkeypatch.setattr(delivery, 'attempt_fulfillment', AsyncMock(return_value='jio_automation'))
    assert await details.maybe_handle_paid_mobile(message_update('9000100014'), env.context)
    assert env.db.orders.find_one({'_id': 'ORD-FIBER'})['buyer_info'] == '9000100014'


async def test_paid_fiber_reserves_once_asks_mobile_then_queues_same_order(env):
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "awaiting_customer_details"
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "awaiting_customer_details"
    assert env.db.services.find_one()["plans"][0]["stock"] == 4
    jio_automation.queue_jio_automation.assert_not_awaited()
    env.context.bot.send_message.assert_awaited_once()
    text = env.context.bot.send_message.await_args.kwargs["text"]
    assert "Payment received" in text and "10-digit" in text and "charged again" in text
    assert env.context.user_data == {}  # A background/admin context is not the buyer's input session.
    update = message_update("9000100012")
    assert await details.maybe_handle_paid_mobile(update, env.context)
    order = env.db.orders.find_one()
    assert order["buyer_info"] == "9000100012" and order["jio_details_state"] == "provided"
    assert order["_id"] == "ORD-FIBER" and env.db.orders.count_documents({}) == 1
    assert env.db.services.find_one()["plans"][0]["stock"] == 4
    jio_automation.queue_jio_automation.assert_awaited_once()
    delivery.refund_order_to_wallet.assert_not_awaited()


async def test_unverified_upi_never_reserves_prompts_or_queues(env):
    env.db.orders.update_one({}, {"$set": {"paid_at": None, "wallet_charge_state": None,
                                          "payment_method": "upi", "screenshot_file_id": "image"}})
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "awaiting_payment"
    assert env.db.services.find_one()["plans"][0]["stock"] == 5
    env.context.bot.send_message.assert_not_awaited()
    jio_automation.queue_jio_automation.assert_not_awaited()
    delivery.refund_order_to_wallet.assert_not_awaited()


async def test_reenter_mobile_after_restart_and_duplicate_submission_do_not_queue_twice(env, monkeypatch):
    fulfill = AsyncMock(return_value="jio_automation")
    monkeypatch.setattr(delivery, "attempt_fulfillment", fulfill)
    assert await details.maybe_handle_paid_mobile(message_update("+919000100012"), env.context)
    assert not await details.maybe_handle_paid_mobile(message_update("9000100012"), env.context)
    fulfill.assert_awaited_once_with("ORD-FIBER", "p1", env.context)
    assert env.db.orders.find_one()["buyer_info"] == "9000100012"


@pytest.mark.parametrize("text", ["12345", "1234567", "900000000", "9000100012 hello", "9000100012!"])
async def test_explicit_mobile_input_rejects_invalid_number_without_changing_order(env, text, monkeypatch):
    fulfill = AsyncMock()
    monkeypatch.setattr(delivery, "attempt_fulfillment", fulfill)
    update = message_update(text)
    assert await details.maybe_handle_paid_mobile(update, env.context, order_id="ORD-FIBER")
    update.message.reply_text.assert_awaited_once()
    assert "buyer_info" not in env.db.orders.find_one()
    fulfill.assert_not_awaited()


async def test_plain_six_digit_otp_is_not_stolen(env):
    assert not await details.maybe_handle_paid_mobile(message_update("123456"), env.context)


async def test_mobile_and_otp_share_one_customer_budget_and_queue_wait_is_paused(env, monkeypatch):
    await details.request_paid_mobile(env.db.orders.find_one(), env.context)
    first = env.db.orders.find_one()
    deadline = first.get("jio_customer_deadline_at")
    assert isinstance(deadline, datetime)
    assert 899 <= (deadline - datetime.now(timezone.utc)).total_seconds() <= 900
    await details.request_paid_mobile(first, env.context, force=True)
    assert env.db.orders.find_one()["jio_customer_deadline_at"] == deadline
    # Spending 11 minutes entering the number leaves four minutes of customer
    # input time. No ticking deadline is carried through the device queue.
    env.db.orders.update_one({}, {"$set": {"jio_customer_deadline_at": datetime.now(timezone.utc) + timedelta(seconds=240)}})
    monkeypatch.setattr(delivery, "attempt_fulfillment", AsyncMock(return_value="jio_automation"))
    assert await details.maybe_handle_paid_mobile(message_update("9000100012"), env.context)
    saved = env.db.orders.find_one()
    assert 239 <= saved["jio_customer_input_remaining_seconds"] <= 240
    assert saved.get("jio_customer_wait_paused_at") is not None


async def test_late_mobile_goes_to_owner_review_without_queueing_or_refunding(env, monkeypatch):
    env.db.orders.update_one({}, {"$set": {"jio_customer_deadline_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    fulfill = AsyncMock()
    monkeypatch.setattr(delivery, "attempt_fulfillment", fulfill)
    assert await details.maybe_handle_paid_mobile(message_update("9000100012"), env.context)
    saved = env.db.orders.find_one()
    assert saved["jio_details_state"] == "manual_review"
    assert saved["jio_automation_state"] == "manual_review"
    assert "buyer_info" not in saved
    fulfill.assert_not_awaited()
    delivery.refund_order_to_wallet.assert_not_awaited()


async def test_multiple_paid_orders_require_explicit_selection(env, monkeypatch):
    env.db.orders.insert_one(paid_order(_id="ORD-SECOND"))
    fulfill = AsyncMock()
    monkeypatch.setattr(delivery, "attempt_fulfillment", fulfill)
    update = message_update("9000100012")
    assert await details.maybe_handle_paid_mobile(update, env.context)
    markup = update.message.reply_text.await_args.kwargs["reply_markup"]
    assert {b.callback_data for row in markup.inline_keyboard for b in row} == {
        "jio_paid_mobile:ORD-FIBER", "jio_paid_mobile:ORD-SECOND"}
    fulfill.assert_not_awaited()
    assert env.db.orders.count_documents({"buyer_info": {"$exists": True}}) == 0


@pytest.mark.parametrize('status', ['processing', 'completed', 'refunded'])
async def test_unscoped_second_number_never_silently_resumes_older_paid_mobile_wait(env, monkeypatch, status):
    newer = paid_order(_id='ORD-CURRENT', status=status, jio_details_state='provided',
                       buyer_info='9000100013', created_at=datetime.now(timezone.utc) + timedelta(seconds=1))
    env.db.orders.insert_one(newer)
    fulfill = AsyncMock(return_value='jio_automation')
    monkeypatch.setattr(delivery, 'attempt_fulfillment', fulfill)
    event = message_update('9000100014')
    assert await details.maybe_handle_paid_mobile(event, env.context)
    assert 'buyer_info' not in env.db.orders.find_one({'_id': 'ORD-FIBER'})
    assert env.db.orders.find_one({'_id': 'ORD-CURRENT'})['buyer_info'] == '9000100013'
    assert env.db.orders.count_documents({}) == 2
    fulfill.assert_not_awaited()
    text = event.message.reply_text.await_args.args[0]
    assert 'Choose' in text and 'not saved' in text.lower()
    markup = event.message.reply_text.await_args.kwargs['reply_markup']
    assert [b.callback_data for row in markup.inline_keyboard for b in row] == ['jio_paid_mobile:ORD-FIBER']


async def test_an_older_active_order_also_makes_latest_waiting_order_ambiguous(env, monkeypatch):
    env.db.orders.insert_one(paid_order(_id='ORD-OLDER-ACTIVE', status='processing',
        jio_details_state='provided', buyer_info='9000100013',
        created_at=datetime.now(timezone.utc) - timedelta(days=1)))
    fulfill = AsyncMock()
    monkeypatch.setattr(delivery, 'attempt_fulfillment', fulfill)
    event = message_update('9000100014')
    assert await details.maybe_handle_paid_mobile(event, env.context)
    assert 'buyer_info' not in env.db.orders.find_one({'_id': 'ORD-FIBER'})
    fulfill.assert_not_awaited()


async def test_explicit_older_paid_order_selection_remains_single_charge_free_fulfillment(env, monkeypatch):
    env.db.orders.insert_one(paid_order(_id='ORD-CURRENT', status='processing',
        jio_details_state='provided', buyer_info='9000100013'))
    fulfill = AsyncMock(return_value='jio_automation')
    monkeypatch.setattr(delivery, 'attempt_fulfillment', fulfill)
    await asyncio.gather(*(details.maybe_handle_paid_mobile(message_update('9000100014'), env.context,
        order_id='ORD-FIBER') for _ in range(2)))
    assert env.db.orders.find_one({'_id': 'ORD-FIBER'})['buyer_info'] == '9000100014'
    assert env.db.orders.find_one({'_id': 'ORD-CURRENT'})['buyer_info'] == '9000100013'
    assert env.db.orders.count_documents({}) == 2
    fulfill.assert_awaited_once_with('ORD-FIBER', 'p1', env.context)


@pytest.mark.parametrize('other', [
    {'user_id': 999}, {'storefront_owner_id': 101}, {'storefront_bot_id': 123456},
    {'storefront_quote_id': 'a' * 32}, {'storefront_connection_revision': 1},
    {'payment_key': 'storefront:' + 'a' * 32},
    {'paid_at': None, 'wallet_charge_state': None, 'payment_verified_by_admin_id': None},
])
async def test_foreign_unpaid_and_child_orders_do_not_make_main_single_order_ambiguous(env, monkeypatch, other):
    env.db.orders.insert_one(paid_order(_id='OTHER', status='processing', jio_details_state='provided',
        buyer_info='9000100013', created_at=datetime.now(timezone.utc) + timedelta(seconds=1), **other))
    fulfill = AsyncMock(return_value='jio_automation')
    monkeypatch.setattr(delivery, 'attempt_fulfillment', fulfill)
    assert await details.maybe_handle_paid_mobile(message_update('9000100014'), env.context)
    assert env.db.orders.find_one({'_id': 'ORD-FIBER'})['buyer_info'] == '9000100014'
    fulfill.assert_awaited_once_with('ORD-FIBER', 'p1', env.context)


@pytest.mark.parametrize("status,user_id,paid", [
    ("refunded", 42, True), ("cancelled", 42, True), ("completed", 42, True),
    ("pending", 999, True), ("pending", 42, False),
])
async def test_foreign_final_or_unpaid_order_cannot_accept_mobile(env, monkeypatch, status, user_id, paid):
    env.db.orders.update_one({}, {"$set": {"status": status}})
    if not paid:
        env.db.orders.update_one({}, {"$unset": {"paid_at": "", "wallet_charge_state": ""}})
    fulfill = AsyncMock()
    monkeypatch.setattr(delivery, "attempt_fulfillment", fulfill)
    assert await details.maybe_handle_paid_mobile(message_update("9000100012", user_id), env.context,
                                                 order_id="ORD-FIBER")
    assert "buyer_info" not in env.db.orders.find_one()
    fulfill.assert_not_awaited()


async def test_refund_racing_number_save_wins_without_fulfillment(env, monkeypatch):
    async def cancel_during_validation(*args, **kwargs):
        env.db.orders.update_one({}, {"$set": {"status": "refunded"}})
        return True
    monkeypatch.setattr(catalog, "_check_jio_renewal_mobile", cancel_during_validation)
    fulfill = AsyncMock()
    monkeypatch.setattr(delivery, "attempt_fulfillment", fulfill)
    assert await details.maybe_handle_paid_mobile(message_update("9000100012"), env.context)
    fulfill.assert_not_awaited()
    assert "buyer_info" not in env.db.orders.find_one()


async def test_renewal_lock_uses_saved_origin_after_payment(env, monkeypatch):
    env.db.orders.update_one({}, {"$set": {"jio_renewal_origin_order_id": "OLD"}})
    lock = AsyncMock(return_value=False)
    monkeypatch.setattr(catalog, "_check_jio_renewal_mobile", lock)
    await details.maybe_handle_paid_mobile(message_update("9000100012"), env.context)
    assert lock.await_args.kwargs == {"origin_order_id": "OLD"}
    assert "buyer_info" not in env.db.orders.find_one()


@pytest.mark.parametrize("result", ["manual", "manual_review", "retry_pending", "exception"])
async def test_saved_mobile_does_not_leave_stale_prompt_or_claim_completion(env, monkeypatch, result):
    fulfill = AsyncMock(side_effect=RuntimeError("offline") if result == "exception" else None,
                        return_value=result)
    monkeypatch.setattr(delivery, "attempt_fulfillment", fulfill)
    await details.maybe_handle_paid_mobile(message_update("9000100012"), env.context)
    text = env.context.bot.send_message.await_args.kwargs["text"]
    assert "Mobile saved" in text and "No additional payment" in text
    assert "completed" not in text.lower() and "Enter Mobile" not in text
    assert env.db.orders.find_one()["jio_details_resume_pending"] == (result in {"exception", "retry_pending"})


async def test_parallel_fulfillment_uses_expiring_lease_so_stock_cannot_decrement_twice(env, monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()
    original = delivery._claim_finite_manual_stock
    async def blocked(*args):
        entered.set()
        await release.wait()
        return await original(*args)
    monkeypatch.setattr(delivery, "_claim_finite_manual_stock", blocked)
    first = asyncio.create_task(delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context))
    await entered.wait()
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "retry_pending"
    release.set()
    assert await first == "awaiting_customer_details"
    assert env.db.services.find_one()["plans"][0]["stock"] == 4
    assert "jio_paid_fulfillment_lock" not in env.db.orders.find_one()


async def test_expired_handoff_lease_recovers_after_restart(env):
    env.db.orders.update_one({}, {"$set": {"jio_paid_fulfillment_lock": "dead-process",
        "jio_paid_fulfillment_lock_until": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "awaiting_customer_details"


async def test_catalog_duration_edit_does_not_change_paid_fiber_validity(env):
    env.db.orders.update_one({}, {"$set": {"jio_details_state": "provided", "buyer_info": "9000100012"}})
    env.db.services.update_one({}, {"$set": {"plans.0.duration": "6 Months"}})
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "jio_automation"
    assert jio_automation.queue_jio_automation.await_args.args[2]["duration"] == "1 Month"


@pytest.mark.parametrize("change", [{"plans.0.jio_automation.target_app": "sonyliv"},
                                   {"plans.0.delivery_mode": "auto"},
                                   {"plans.0.jio_automation.enabled": False}])
async def test_changed_paid_fiber_target_never_activates_different_service(env, change):
    env.db.services.update_one({}, {"$set": change})
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "manual_review"
    assert await delivery.attempt_fulfillment("ORD-FIBER", "p1", env.context) == "manual_review"
    delivery._notify_admins.assert_awaited_once()
    jio_automation.queue_jio_automation.assert_not_awaited()
    assert env.db.services.find_one()["plans"][0]["stock"] == 5


async def test_recovery_resumes_saved_mobile_or_unsent_prompt_on_existing_paid_order(env):
    assert await delivery.recover_processing_fulfillment_orders(env.context) == 1
    assert env.db.orders.find_one()["jio_details_resume_pending"] is False
    env.db.orders.update_one({}, {"$set": {"jio_details_resume_pending": True,
        "jio_details_state": "provided", "buyer_info": "9000100012"}})
    assert await delivery.recover_processing_fulfillment_orders(env.context) == 1
    assert env.db.services.find_one()["plans"][0]["stock"] == 4
    jio_automation.queue_jio_automation.assert_awaited_once()


async def test_concurrent_prompt_requests_send_one_receipt(env):
    order = env.db.orders.find_one()
    await asyncio.gather(details.request_paid_mobile(deepcopy(order), env.context),
                         details.request_paid_mobile(deepcopy(order), env.context))
    env.context.bot.send_message.assert_awaited_once()


async def test_create_order_clears_stale_draft_mobile_only_for_bot_fiber(env, monkeypatch):
    monkeypatch.setattr(catalog, "get_settings", AsyncMock(return_value={}))
    monkeypatch.setattr(catalog, "reserve_coupon_for_order", AsyncMock())
    monkeypatch.setattr(catalog, "generate_order_id", AsyncMock(return_value="ORD-NEW"))
    svc = fiber_service()
    flow = {"required_info_value": "9000100012", "renewal_origin_order_id": "OLD"}
    await catalog._create_order(42, svc, svc["plans"][0], flow,
                                initial_status="payment_pending", payment_method="wallet")
    order = env.db.orders.find_one({"_id": "ORD-NEW"})
    assert order["buyer_info"] is None and order["jio_details_state"] == "awaiting_mobile"
    assert order["jio_renewal_origin_order_id"] == "OLD" and order["fulfillment_duration"] == "1 Month"


async def test_payment_is_charged_before_postpaid_fiber_prompt(env, monkeypatch):
    events = []
    async def create(*args, **kwargs):
        events.append("create")
        return "ORD-FIBER"
    async def charge(*args, **kwargs):
        events.append("charge")
    async def fulfill(*args):
        events.append("ask_mobile")
        return "awaiting_customer_details"
    monkeypatch.setattr(catalog, "get_user_for_update", AsyncMock(return_value={"wallet_balance": 100}))
    monkeypatch.setattr(catalog, "_create_order", create)
    monkeypatch.setattr(catalog, "charge_wallet_for_orders", charge)
    monkeypatch.setattr(catalog, "attempt_fulfillment", fulfill)
    query = SimpleNamespace(data="pay_wallet:checkout", from_user=SimpleNamespace(id=42),
                            answer=AsyncMock(), edit_message_text=AsyncMock())
    update = SimpleNamespace(callback_query=query, effective_user=query.from_user)
    env.context.user_data["order_flow"] = {"service_id": "fiber", "plan_id": "p1", "checkout_id": "checkout"}
    await catalog.pay_wallet_callback(update, env.context)
    assert events == ["create", "charge", "ask_mobile"]


@pytest.mark.parametrize("method", ["wallet", "upi", "crypto"])
async def test_non_fiber_buttons_never_charge_before_required_details(env, monkeypatch, method):
    env.db.services.update_one({}, {"$set": {"plans.0.jio_automation.enabled": False}})
    monkeypatch.setattr(catalog, "get_settings", AsyncMock(return_value={}))
    create = AsyncMock()
    charge = AsyncMock()
    monkeypatch.setattr(catalog, "_create_order", create)
    monkeypatch.setattr(catalog, "charge_wallet_for_orders", charge)
    env.context.user_data["order_flow"] = {"service_id": "fiber", "plan_id": "p1", "checkout_id": "checkout"}
    query = SimpleNamespace(data=f"pay_{method}:checkout", from_user=SimpleNamespace(id=42),
                            answer=AsyncMock(), edit_message_text=AsyncMock(), message=SimpleNamespace())
    await getattr(catalog, f"pay_{method}_callback")(SimpleNamespace(callback_query=query), env.context)
    assert env.context.user_data["awaiting"] == "required_info"
    create.assert_not_awaited()
    charge.assert_not_awaited()


async def test_combo_collects_only_non_fiber_details_before_payment_choices(env, monkeypatch):
    from database import connection
    combo, items = mixed_combo()
    env.db.combos.insert_one(combo)
    monkeypatch.setattr(connection, "combos_col", lambda: Collection(env.db.combos))
    monkeypatch.setattr(catalog, "_get_combo_items", AsyncMock(return_value=(items, None)))
    monkeypatch.setattr(catalog, "get_settings", AsyncMock(return_value={}))
    render = AsyncMock()
    monkeypatch.setattr(catalog, "_render_combo_payment_methods", render)
    query = SimpleNamespace(data="buy_combo:combo", answer=AsyncMock(), edit_message_text=AsyncMock())
    await catalog.buy_combo_callback(SimpleNamespace(callback_query=query), env.context)
    assert env.context.user_data["awaiting"] == "combo_required_info"
    assert "Send your email" in query.edit_message_text.await_args.args[0]
    render.assert_not_awaited()
    await catalog.handle_combo_required_info_input(message_update("buyer@example.com"), env.context)
    assert env.context.user_data["awaiting"] is None
    assert env.context.user_data["combo_checkout"]["buyer_info_by_item"] == {"mail:p2": "buyer@example.com"}
    render.assert_awaited_once()
    assert env.db.orders.count_documents({}) == 1  # No order/payment started by detail collection.


@pytest.mark.parametrize("method", ["wallet", "upi", "crypto"])
async def test_stale_combo_payment_button_cannot_bypass_non_fiber_info(env, monkeypatch, method):
    from database import connection
    combo, items = mixed_combo()
    env.db.combos.insert_one(combo)
    monkeypatch.setattr(connection, "combos_col", lambda: Collection(env.db.combos))
    monkeypatch.setattr(catalog, "_get_combo_items", AsyncMock(return_value=(items, None)))
    monkeypatch.setattr(catalog, "get_settings", AsyncMock(return_value={}))
    create = AsyncMock()
    monkeypatch.setattr(catalog, "_create_combo_orders", create)
    env.context.user_data["combo_checkout"] = {"combo_id": "combo", "checkout_id": "checkout",
        "quoted_price": 30, "item_ids": catalog._combo_item_ids(items)}
    query = SimpleNamespace(data=f"combo_pay_{method}:checkout", from_user=SimpleNamespace(id=42),
        answer=AsyncMock(), edit_message_text=AsyncMock(), message=SimpleNamespace())
    await getattr(catalog, f"combo_pay_{method}_callback")(SimpleNamespace(callback_query=query), env.context)
    assert env.context.user_data["awaiting"] == "combo_required_info"
    create.assert_not_awaited()


async def test_combo_manifest_saves_non_fiber_info_but_defers_fiber_mobile(env, monkeypatch):
    combo, items = mixed_combo()
    monkeypatch.setattr(catalog, "combo_order_batches_col", lambda: Collection(env.db.batches))
    generated = iter(["ORD-COMBO-FIBER", "ORD-COMBO-MAIL"])
    async def new_id():
        return next(generated)
    monkeypatch.setattr(catalog, "generate_order_id", new_id)
    pairs = await catalog._create_combo_orders(42, combo, items, initial_status="payment_pending",
        payment_method="wallet", payment_key_base="combo-wallet:test",
        buyer_info_by_item={"mail:p2": "buyer@example.com"})
    assert len(pairs) == 2 and sum(share for _, _, share in pairs) == 30
    fiber = env.db.orders.find_one({"_id": "ORD-COMBO-FIBER"})
    regular = env.db.orders.find_one({"_id": "ORD-COMBO-MAIL"})
    assert fiber["jio_collect_after_payment"] and fiber["buyer_info"] is None
    assert regular["buyer_info"] == "buyer@example.com" and "jio_collect_after_payment" not in regular
    assert fiber["status"] == regular["status"] == "payment_pending"


async def test_combo_materialization_guard_rejects_missing_details_before_charging(env, monkeypatch):
    combo, items = mixed_combo()
    monkeypatch.setattr(catalog, "combo_order_batches_col", lambda: Collection(env.db.batches))
    with pytest.raises(ValueError, match="Required delivery information"):
        await catalog._create_combo_orders(42, combo, items)
    assert env.db.batches.count_documents({}) == 0


@pytest.mark.parametrize("result", ["awaiting_customer_details", "jio_automation", "manual"])
async def test_verified_crypto_can_pay_fiber_before_mobile_without_duplicate_receipt(env, monkeypatch, result):
    payment = {"_id": "PAY-TEST", "user_id": 42, "amount_inr": 19, "checkout_action": {
        "type": "product", "service_id": "fiber", "plan_id": "p1", "flow": {},
        "quoted_original_price": 19, "quoted_final_price": 19, "amount_inr": 19}}
    env.db.pending_payments.insert_one(payment)
    create = AsyncMock(return_value="ORD-FIBER")
    charge = AsyncMock()
    notify = AsyncMock()
    monkeypatch.setattr(catalog, "_create_order", create)
    monkeypatch.setattr(crypto_checkout, "charge_wallet_for_orders", charge)
    monkeypatch.setattr(crypto_checkout, "attempt_fulfillment", AsyncMock(return_value=result))
    monkeypatch.setattr(crypto_checkout, "notify_user_message", notify)
    assert await crypto_checkout.complete_verified_crypto_checkout(payment, env.context) == "completed"
    charge.assert_awaited_once()
    create.assert_awaited_once()
    assert notify.await_count == (1 if result == "manual" else 0)


async def test_api_checkout_keeps_existing_inline_mobile_contract(env, monkeypatch):
    monkeypatch.setattr(catalog, "get_settings", AsyncMock(return_value={}))
    monkeypatch.setattr(catalog, "reserve_coupon_for_order", AsyncMock())
    monkeypatch.setattr(catalog, "generate_order_id", AsyncMock(return_value="ORD-API"))
    service = fiber_service()
    await catalog._create_order(42, service, service["plans"][0], {"required_info_value": "9000100012"},
        initial_status="payment_pending", payment_method="wallet", payment_key="shop-api:" + "a" * 64,
        shop_api_metadata={"request_id": "SAR-" + "b" * 64, "key_id": "test-key"})
    order = env.db.orders.find_one({"_id": "ORD-API"})
    assert order["buyer_info"] == "9000100012" and "jio_collect_after_payment" not in order


async def test_prompt_uses_existing_private_receipt_and_retry_after_telegram_failure(env):
    env.db.orders.update_one({}, {"$set": {"processing_notice_chat_id": 42, "processing_notice_message_id": 77}})
    env.context.bot.edit_message_text.side_effect = RuntimeError("offline")
    await details.request_paid_mobile(env.db.orders.find_one(), env.context)
    assert env.db.orders.find_one()["jio_details_resume_pending"] is True
    assert "jio_details_prompted_at" not in env.db.orders.find_one()
    env.context.bot.edit_message_text.side_effect = None
    await details.request_paid_mobile(env.db.orders.find_one(), env.context)
    env.context.bot.send_message.assert_not_awaited()
    assert env.context.bot.edit_message_text.await_count == 2
    assert env.db.orders.find_one()["jio_details_resume_pending"] is False


async def test_resume_button_is_customer_scoped_and_sets_only_their_input_state(env):
    query = SimpleNamespace(data="jio_paid_mobile:ORD-FIBER", from_user=SimpleNamespace(id=999), answer=AsyncMock())
    await details.paid_mobile_callback(SimpleNamespace(callback_query=query), env.context)
    assert not env.context.user_data.get("awaiting")
    env.context.bot.send_message.assert_not_awaited()
    query.from_user.id = 42
    await details.paid_mobile_callback(SimpleNamespace(callback_query=query), env.context)
    assert env.context.user_data["awaiting"] == "jio_paid_mobile:ORD-FIBER"


async def test_admin_approval_waits_for_mobile_instead_of_sending_delivery_template(env, monkeypatch):
    from admin import orders as admin_orders
    monkeypatch.setattr(admin_orders, "orders_col", lambda: env.cols["orders"])
    monkeypatch.setattr(admin_orders, "services_col", lambda: env.cols["services"])
    complete = AsyncMock()
    monkeypatch.setattr(admin_orders, "complete_manual_order", complete)
    reply = AsyncMock()
    await admin_orders._start_order_complete("ORD-FIBER", env.context, reply, manual_action="saved")
    assert "waiting for the customer's activation mobile" in reply.await_args.args[0]
    complete.assert_not_awaited()
    assert not env.context.user_data.get("awaiting")


async def test_my_orders_shows_mobile_resume_only_to_paid_order_owner(env, monkeypatch):
    from handlers import user
    from tests.conftest import unwrap
    monkeypatch.setattr(user, "orders_col", lambda: env.cols["orders"])
    query = SimpleNamespace(data="my_order:ORD-FIBER", from_user=SimpleNamespace(id=42),
                            answer=AsyncMock(), edit_message_text=AsyncMock())
    await unwrap(user.my_order_view_callback)(SimpleNamespace(callback_query=query), env.context)
    markup = query.edit_message_text.await_args.kwargs["reply_markup"]
    assert "jio_paid_mobile:ORD-FIBER" in {b.callback_data for row in markup.inline_keyboard for b in row}
    query.from_user.id = 999
    await unwrap(user.my_order_view_callback)(SimpleNamespace(callback_query=query), env.context)
    assert "Order not found" in query.edit_message_text.await_args.args[0]


async def test_direct_manual_or_forum_delivery_cannot_skip_paid_mobile_step(env, monkeypatch):
    complete = AsyncMock(return_value=True)
    monkeypatch.setattr(delivery, "_complete_order", complete)
    assert not await delivery.complete_manual_order("ORD-FIBER", "template", "1 Month", env.context)
    complete.assert_not_awaited()


def test_recovery_index_is_limited_to_pending_paid_fiber_handoffs():
    import ast
    from pathlib import Path
    tree = ast.parse((Path(__file__).parents[1] / "database" / "connection.py").read_text(encoding="utf-8-sig"))
    matching = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute) and node.func.attr == "create_index"
                and any(kw.arg == "name" and isinstance(kw.value, ast.Constant)
                        and kw.value.value == "jio_paid_details_recovery" for kw in node.keywords)]
    assert len(matching) == 1
    filters = next(kw.value for kw in matching[0].keywords if kw.arg == "partialFilterExpression")
    assert ast.literal_eval(filters) == {"status": "pending", "jio_collect_after_payment": True,
                                       "jio_details_resume_pending": True}


async def test_existing_recovery_expires_unanswered_mobile_prompt_without_customer_message(env):
    env.db.orders.update_one({}, {"$set": {"jio_details_resume_pending": False,
        "jio_customer_deadline_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    await delivery.recover_processing_fulfillment_orders(env.context)
    saved = env.db.orders.find_one()
    assert saved["jio_details_state"] == "manual_review"
    assert saved["jio_automation_state"] == "manual_review"
    jio_automation.queue_jio_automation.assert_not_awaited()
    delivery.refund_order_to_wallet.assert_not_awaited()
