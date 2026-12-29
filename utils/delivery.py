"""
utils/delivery.py — shared order-fulfillment logic for auto / shared / manual
delivery modes. Used by handlers/catalog.py (instant wallet/crypto payment path)
and admin/orders.py (UPI-screenshot admin-approval path), so behaviour never
diverges between the two entry points.
"""
import asyncio
import logging
import html
import re
import uuid
from datetime import datetime, timedelta, timezone

from telegram.ext import ContextTypes
from pymongo import ReturnDocument

from config import SUPER_ADMIN_IDS
from database.connection import (
    services_col, orders_col, users_col, transactions_col, gift_campaigns_col,
    telegram_accounts_col, jio_automation_jobs_col,
    youtube_family_subscriptions_col,
)
from database.models import new_transaction, new_youtube_family_subscription
from utils.helpers import (
    compute_expiry,
    duration_to_days,
    format_datetime_local,
    format_price,
    get_settings,
    parse_finite_float,
    review_channel_is_private,
)
from utils.notifications import notify_order_delivered, notify_refund, notify_user_message, order_route
from utils.commerce import (
    WalletCreditError, credit_wallet_once, debit_wallet_once,
    release_coupon_for_order,
)
from utils.decorators import assigned_admin_ids, admin_can_view_customer_details
from utils.keyboards import add_row, grid_kb, make_button, manual_delivery_buttons, url_button
from utils.telegram_accounts import TelegramAccountError, decrypt_2fa
from utils.stock_history import record_stock_event
from utils.vip import sync_user_vip
from utils.user_identity import admin_identity_html, direct_user_url, review_identity_html
from utils.channel_offer import bot_offer_markup
from utils.referrals import (
    ReferralBalanceError,
    credit_referral_commission_once,
    reverse_referral_commission_once,
)
from utils.assisted_access import (
    assisted_access_button_text,
    assisted_access_can_request,
    assisted_access_completion_fields,
)
from utils.jio_order_display import is_fiber_order, mobile_line, order_mobile

logger = logging.getLogger(__name__)


def _queue_background(awaitable, label: str) -> None:
    """Run secondary notifications without delaying paid-order delivery."""
    task = asyncio.ensure_future(awaitable)

    def report_failure(done: asyncio.Future) -> None:
        if done.cancelled():
            return
        error = done.exception()
        if error is not None:
            logger.warning("Background task %s failed: %s", label, error)

    task.add_done_callback(report_failure)


def _has_refundable_payment(order: dict, expected_status: str) -> bool:
    """Fail closed for unverified UPI orders, regardless of the caller.

    A completed order is durable proof that fulfillment already happened. For
    pending/processing UPI orders, only the admin/payment transition may set a
    paid timestamp or verifier ID. A screenshot alone is never refundable.
    """
    if expected_status == "completed" or order.get("payment_method") != "upi":
        return True
    return bool(order.get("paid_at") or order.get("payment_verified_by_admin_id"))


async def _notify_admins(context: ContextTypes.DEFAULT_TYPE, text: str,
                         reply_markup=None, parse_mode: str | None = None):
    async def send_one(admin_id: int) -> bool:
        try:
            await context.bot.send_message(
                chat_id=admin_id, text=text,
                reply_markup=reply_markup, parse_mode=parse_mode,
            )
            return True
        except Exception:
            logger.warning("Could not notify admin %s", admin_id)
            return False
    results = await asyncio.gather(*(send_one(admin_id) for admin_id in SUPER_ADMIN_IDS))
    return sum(bool(result) for result in results)


def _order_quantity(order: dict) -> int:
    try:
        return max(1, int(order.get("quantity", 1)))
    except (TypeError, ValueError, OverflowError):
        return 1


def _prepaid_month_count(duration: str) -> int:
    """Return purchasable monthly activations without making a 1-year plan 13 months."""
    match = re.match(
        r"^\s*(\d+)\s*(day|days|month|months|year|years)\s*$",
        str(duration or ""),
        re.IGNORECASE,
    )
    if not match:
        return 1
    amount = max(1, int(match.group(1)))
    unit = match.group(2).casefold()
    if unit.startswith("year"):
        return amount * 12
    if unit.startswith("month"):
        return amount
    return max(1, (amount + 15) // 30)


async def _notify_order_refund(context: ContextTypes.DEFAULT_TYPE, order: dict,
                               reason: str | None = None) -> bool:
    """Send the same fully identified receipt for manual and automatic refunds."""
    amount = format_price(order.get("final_price", 0))
    return await notify_refund(
        context,
        order["user_id"],
        amount,
        order.get("service_name"),
        order_id=str(order.get("_id") or ""),
        quantity=_order_quantity(order),
        payment_method=order.get("payment_method"),
        paid_amount_text=amount,
        reason=reason,
        **order_route(order),
        **({"activation_mobile": order_mobile(order)} if is_fiber_order(order) else {}),
    )


async def _credit_refund_once(order: dict, amount: float, *, admin_id: int | None,
                              note: str | None) -> None:
    """Refund through this module's collections (also keeps unit fakes local)."""
    try:
        amount = round(parse_finite_float(amount, minimum=0), 2)
    except (TypeError, ValueError, OverflowError) as exc:
        raise WalletCreditError("Refund amount is invalid.", "invalid_amount") from exc
    if amount <= 0:
        return
    key = f"refund:{order['_id']}"
    existing = await transactions_col().find_one({"idempotency_key": key})
    if existing:
        await users_col().update_one(
            {"user_id": order["user_id"]}, {"$pull": {"wallet_credit_keys": key}},
        )
        return
    before = await users_col().find_one_and_update(
        {"user_id": order["user_id"], "wallet_credit_keys": {"$ne": key}},
        {
            "$inc": {"wallet_balance": amount},
            "$addToSet": {"wallet_credit_keys": key},
        },
        return_document=ReturnDocument.BEFORE,
    )
    applied_now = before is not None
    current = await users_col().find_one({"user_id": order["user_id"]})
    if not current:
        raise WalletCreditError("Refund buyer is missing.", "missing_user")
    if not applied_now and key not in current.get("wallet_credit_keys", []):
        raise WalletCreditError("Refund credit was rejected.", "credit_rejected")
    try:
        previous = (
            parse_finite_float(before.get("wallet_balance", 0.0))
            if before is not None
            else parse_finite_float(current.get("wallet_balance", 0.0)) - amount
        )
    except (TypeError, ValueError, OverflowError) as exc:
        if applied_now:
            await users_col().update_one(
                {"user_id": order["user_id"], "wallet_credit_keys": key},
                {"$inc": {"wallet_balance": -amount}, "$pull": {"wallet_credit_keys": key}},
            )
        raise WalletCreditError("Refund buyer balance is invalid.", "invalid_balance") from exc
    try:
        await transactions_col().insert_one(new_transaction(
            order["user_id"], "credit", amount, "refund", order["_id"],
            round(previous + amount, 2), admin_id=admin_id,
            previous_balance=previous, note=note, idempotency_key=key,
        ))
    except Exception as exc:
        if not await transactions_col().find_one({"idempotency_key": key}):
            if applied_now:
                await users_col().update_one(
                    {"user_id": order["user_id"], "wallet_credit_keys": key},
                    {"$inc": {"wallet_balance": -amount}, "$pull": {"wallet_credit_keys": key}},
                )
            raise WalletCreditError("Refund ledger is pending recovery.", "ledger_pending") from exc
    await users_col().update_one(
        {"user_id": order["user_id"]}, {"$pull": {"wallet_credit_keys": key}},
    )


async def notify_manual_order_staff(context: ContextTypes.DEFAULT_TYPE, order: dict) -> None:
    """Prefer the customer's forum topic; keep staff DMs as a safe fallback."""
    try:
        from support.order_service import post_manual_order_to_topic

        if await post_manual_order_to_topic(context.bot, order):
            return
    except Exception:
        logger.exception(
            "Could not post manual order %s to its support topic; using staff DM fallback",
            order.get("_id"),
        )

    recipients = await assigned_admin_ids(str(order.get("service_id")), "orders", on_duty_only=True)
    try:
        buyer = await users_col().find_one({"user_id": order["user_id"]}) or {}
    except Exception:
        buyer = {}

    async def notify_one(admin_id: int) -> None:
        can_view_customer = await admin_can_view_customer_details(admin_id)
        customer = "Customer: Hidden by owner"
        if can_view_customer:
            customer = admin_identity_html(
                order["user_id"], buyer.get("full_name"), buyer.get("username"),
            )
        required_info = order.get("buyer_info") or "Not provided"
        text = (
            f"🆕 New order needs manual delivery.\n"
            f"Order: <code>{html.escape(str(order['_id']))}</code>\n"
            f"Service: {html.escape(str(order['service_name']))}\n"
            f"Quantity: {_order_quantity(order)}\n"
            f"Amount: {format_price(order['final_price'])}\n"
            f"{customer}\n"
            f"Required info: {html.escape(str(required_info))}\n\n"
            "Use Saved Template for one-tap delivery, or Custom Delivery to type the exact message."
        )
        delivery_buttons = manual_delivery_buttons(str(order["_id"]))
        kb = grid_kb([
            *delivery_buttons,
            make_button("❌ Reject Order", f"order_reject:{order['_id']}", style="danger"),
            make_button("🛑 Cancel Order", f"order_cancel:{order['_id']}", style="danger"),
            *([make_button("💬 Open Support Topic", f"order_msg:{order['_id']}", style="primary")]
              if can_view_customer else []),
            make_button("🔎 Open Order", f"order_view:{order['_id']}", style="primary"),
        ], columns=1)
        if can_view_customer:
            kb = add_row(kb, [url_button(
                "👤 Open Customer Profile", direct_user_url(order["user_id"]), pad=False,
            )])
        try:
            await context.bot.send_message(
                chat_id=admin_id, text=text, parse_mode="HTML", reply_markup=kb,
            )
        except Exception:
            logger.warning("Could not notify assigned staff %s about order %s", admin_id, order.get("_id"))

    await asyncio.gather(*(notify_one(admin_id) for admin_id in recipients))


async def notify_new_order_staff(context: ContextTypes.DEFAULT_TYPE, order: dict,
                                 delivery_mode: str = "manual") -> None:
    """Send one durable paid-order alert to the owner/assigned staff bot DMs."""
    if not SUPER_ADMIN_IDS:
        return
    try:
        recipients = list(dict.fromkeys(await assigned_admin_ids(
            str(order.get("service_id")), "orders", on_duty_only=True,
        )))
    except Exception:
        logger.warning("Could not load paid-order recipients for %s", order.get("_id"), exc_info=True)
        return
    if not recipients:
        return

    if is_fiber_order(order):
        from utils.jio_paid_notice import notify_fiber_paid_order
        await notify_fiber_paid_order(
            context, order, orders_factory=orders_col, recipients=recipients,
            users_factory=users_col, can_view_customer=admin_can_view_customer_details,
        )
        return

    now = datetime.now(timezone.utc)
    try:
        claimed = await orders_col().find_one_and_update(
            {
                "_id": order["_id"],
                # Equality to null matches both new records and legacy records
                # where this notification field does not exist.
                "admin_new_order_notice_sent_at": None,
                "$or": [
                    {"admin_new_order_notice_locked_until": None},
                    {"admin_new_order_notice_locked_until": {"$exists": False}},
                    {"admin_new_order_notice_locked_until": {"$lt": now}},
                ],
            },
            {"$set": {
                "admin_new_order_notice_locked_until": now.replace(microsecond=0) + timedelta(minutes=2),
            }},
            return_document=ReturnDocument.AFTER,
        )
    except Exception:
        logger.warning("Could not claim paid-order notification for %s", order.get("_id"), exc_info=True)
        return
    if not claimed:
        return
    order = {**order, **claimed}
    already_delivered = set(order.get("admin_new_order_notice_recipient_ids") or [])
    targets = [admin_id for admin_id in recipients if admin_id not in already_delivered]

    mode_label = {
        "auto": "Automatic delivery",
        "shared": "Shared account delivery",
        "telegram": "Telegram account delivery",
        "manual": "Manual delivery",
    }.get(delivery_mode, delivery_mode.replace("_", " ").title())

    try:
        buyer = await users_col().find_one({"user_id": order["user_id"]}) or {}
    except Exception:
        buyer = {}

    async def notify_one(admin_id: int) -> int | None:
        can_view_customer = await admin_can_view_customer_details(admin_id)
        customer_line = (
            admin_identity_html(
                order["user_id"], buyer.get("full_name"), buyer.get("username"),
            )
            if can_view_customer else
            "Customer: Hidden by owner"
        )
        text = (
            "🛒 New Paid Order\n\n"
            f"Order: <code>{html.escape(str(order.get('_id')))}</code>\n"
            f"Service: {html.escape(str(order.get('service_name', 'Unknown')))}\n"
            f"Quantity: {_order_quantity(order)}\n"
            f"Amount: {format_price(order.get('final_price', 0))}\n"
            f"Payment: {html.escape(str(order.get('payment_method') or 'Unknown').upper())}\n"
            f"Delivery: {html.escape(mode_label)}\n"
            f"{customer_line}\n"
            f"Required info: {html.escape(str(order.get('buyer_info') or 'Not provided'))}"
        )
        buttons = []
        if delivery_mode == "manual":
            buttons.extend(manual_delivery_buttons(str(order["_id"])))
        buttons.extend([
            make_button("🛑 Cancel Order", f"order_cancel:{order['_id']}", style="danger"),
            *([make_button("💬 Open Support Topic", f"order_msg:{order['_id']}", style="primary")]
              if can_view_customer else []),
            make_button("🔎 Open Order", f"order_view:{order['_id']}", style="primary"),
        ])
        if can_view_customer and isinstance(order.get("user_id"), int):
            buttons.append(url_button(
                "👤 Open Customer Profile", direct_user_url(order["user_id"]), pad=False,
            ))
        try:
            await context.bot.send_message(
                chat_id=admin_id,
                text=text,
                parse_mode="HTML",
                reply_markup=grid_kb(buttons, columns=1),
            )
            return admin_id
        except Exception:
            logger.warning("Could not send paid-order %s to admin %s", order.get("_id"), admin_id)
            return None

    delivered = [
        admin_id for admin_id in await asyncio.gather(*(notify_one(admin_id) for admin_id in targets))
        if admin_id is not None
    ]
    update = {"$unset": {"admin_new_order_notice_locked_until": ""}}
    if delivered:
        update["$addToSet"] = {"admin_new_order_notice_recipient_ids": {"$each": delivered}}
    if all(admin_id in already_delivered or admin_id in delivered for admin_id in recipients):
        update["$set"] = {"admin_new_order_notice_sent_at": datetime.now(timezone.utc)}
    await orders_col().update_one(
        {"_id": order["_id"], "admin_new_order_notice_sent_at": None}, update,
    )


async def recover_paid_order_admin_notifications(
    context: ContextTypes.DEFAULT_TYPE, limit: int = 50,
) -> int:
    """Retry only notifications explicitly queued by the current paid flow.

    Legacy orders without the marker are excluded to avoid replaying old sale
    alerts during deployment. Individual recipients already notified are
    skipped by ``notify_new_order_staff``.
    """
    orders = await orders_col().find({
        "admin_new_order_notice_queued_at": {"$exists": True},
        "$or": [
            {"admin_new_order_notice_sent_at": None,
             "status": {"$in": ["pending", "processing", "completed"]}},
            {"fiber_paid_notice_pending": True,
             "status": {"$in": ["pending", "processing", "completed", "refunded", "cancelled", "rejected"]}},
        ],
    }).sort("admin_new_order_notice_queued_at", 1).to_list(length=limit)
    completed = 0
    for order in orders:
        try:
            service = await services_col().find_one({"_id": order.get("service_id")})
            plan = _find_plan(service, order.get("plan_id")) if service else None
            delivery_mode = (
                order.get("fulfillment_mode")
                or (plan or {}).get("delivery_mode")
                or "manual"
            )
            await notify_new_order_staff(context, order, delivery_mode)
            current = await orders_col().find_one({"_id": order["_id"]})
            if current and current.get("admin_new_order_notice_sent_at"):
                completed += 1
        except Exception:
            logger.exception("Could not recover paid-order admin notice %s", order.get("_id"))
    return completed


async def notify_order_status_staff(context: ContextTypes.DEFAULT_TYPE, order: dict,
                                    status: str, actor_admin_id: int | None = None) -> None:
    """Tell every assigned owner/staff member when somebody processes an order."""
    from storefronts.origin import has_origin
    if has_origin(order):
        try:
            from storefronts.reports import record_order_state
            await record_order_state(order['_id'])
        except Exception:
            # Secondary bookkeeping cannot roll back a successful delivery or
            # refund. Reports re-read canonical orders and repair missed rows.
            logger.warning('Store profit reconciliation pending for order %s', order.get('_id'))
    if not SUPER_ADMIN_IDS:
        return
    if is_fiber_order(order):
        await refresh_fiber_paid_notice(context, str(order["_id"]))
    # Status sync is a secondary notification.  A temporary staff lookup issue
    # must never roll back or fail an otherwise successful paid-order action.
    try:
        recipients = await assigned_admin_ids(str(order.get("service_id")), "orders")
    except Exception:
        logger.warning(
            "Could not load recipients for order %s status sync",
            order.get("_id"),
            exc_info=True,
        )
        return
    actor = f"Admin {actor_admin_id}" if actor_admin_id else "Automatic delivery"
    status_label = {
        "completed": "✅ Completed",
        "refunded": "💸 Refunded",
        "rejected": "❌ Rejected",
    }.get(status, status.replace("_", " ").title())
    text = (
        "🔄 Order Status Updated\n\n"
        f"Order: {order.get('_id')}\n"
        f"Service: {order.get('service_name', 'Unknown')}\n"
        f"Amount: {format_price(order.get('final_price', 0))}\n"
        f"Status: {status_label}\n"
        f"Processed by: {actor}\n\n"
        + (mobile_line(order) + "\n\n" if is_fiber_order(order) else "")
        +
        "This update is sent to every owner/staff member assigned to the service."
    )
    kb = grid_kb([
        make_button("🔎 Open Order", f"order_view:{order.get('_id')}", style="primary"),
    ], columns=1)

    async def notify_one(admin_id: int) -> None:
        try:
            await context.bot.send_message(chat_id=admin_id, text=text, reply_markup=kb)
        except Exception:
            logger.warning("Could not sync order %s status to admin %s", order.get("_id"), admin_id)

    await asyncio.gather(*(notify_one(admin_id) for admin_id in recipients))


async def refresh_fiber_paid_notice(context, order_id: str, *, state: str | None = None,
                                   orders_factory=None) -> None:
    """Secondary UI work only; uses the existing paid-notice recovery job."""
    try:
        col = (orders_factory or orders_col)()
        order = await col.find_one({"_id": order_id})
        if not isinstance(order, dict) or not is_fiber_order(order):
            return
        fields = {"fiber_paid_notice_pending": True}
        # This is UI bookkeeping only. A captured state argument is advisory;
        # never write it back over newer authoritative worker/order state.
        selector = {"_id": order_id}
        await col.update_one(selector, {"$set": fields, "$inc": {"fiber_paid_notice_request_version": 1}})
        if order.get("admin_new_order_notice_queued_at") or order.get("fiber_paid_notice_messages"):
            await notify_new_order_staff(context, order)
    except Exception:
        logger.warning("Fiber paid alert update pending for order %s", order_id)


async def _maybe_alert_low_stock(context: ContextTypes.DEFAULT_TYPE, service: dict, plan: dict,
                                  remaining: int, kind: str):
    """Phase 5: Stock Alert. Fires once when remaining stock crosses INTO the
    configured low-stock band (not on every sale while already inside it,
    which would spam the admin for a fast-selling plan) and again the moment
    it hits zero."""
    # Alerts are secondary bookkeeping and must never interrupt delivery of a
    # paid order. With no configured super-admin there is no alert recipient
    # (and no useful reason to perform another settings/database round-trip).
    if not SUPER_ADMIN_IDS:
        return

    try:
        from utils.admin_notify import notify_admin_low_stock

        settings = await get_settings()
        threshold = settings.get("low_stock_alert_threshold", 3)
        plan_name = plan.get("name", plan.get("plan_id"))
        if remaining == 0:
            await notify_admin_low_stock(context.bot, service["name"], plan_name, 0, kind)
        elif remaining == threshold:
            await notify_admin_low_stock(context.bot, service["name"], plan_name, remaining, kind)
    except Exception:
        logger.warning("Low-stock alert failed for service %s", service.get("_id"), exc_info=True)


async def _restore_manual_stock_once(order: dict) -> bool:
    """Return a rejected manual reservation to finite plan stock exactly once."""
    if not order.get("stock_reserved") or not order.get("plan_id"):
        return False
    service_snapshot = await services_col().find_one({"_id": order.get("service_id")})
    plan_snapshot = _find_plan(service_snapshot, order["plan_id"]) if service_snapshot else None
    if plan_snapshot and (
        plan_snapshot.get("delivery_mode", "manual") != "manual"
        or plan_snapshot.get("stock") is None
    ):
        # Unlimited/non-manual inventory has no finite unit to put back.
        await orders_col().update_one(
            {"_id": order["_id"]},
            {"$set": {"stock_restored": True, "stock_reserved": False}},
        )
        return False
    key = f"refund:{order['_id']}"
    quantity = _order_quantity(order)
    result = await services_col().update_one(
        {
            "_id": order.get("service_id"),
            "stock_restore_keys": {"$ne": key},
            "plans": {"$elemMatch": {
                "plan_id": order["plan_id"],
                "stock": {"$type": "number"},
                "$or": [
                    {"delivery_mode": "manual"},
                    {"delivery_mode": {"$exists": False}},
                ],
            }},
        },
        {
            "$inc": {"plans.$.stock": quantity},
            "$addToSet": {"stock_restore_keys": key},
        },
    )
    restored = bool(result.matched_count)
    if not restored:
        service = await services_col().find_one({"_id": order.get("service_id")})
        restored = bool(service and key in service.get("stock_restore_keys", []))
    await orders_col().update_one(
        {"_id": order["_id"]},
        {"$set": {"stock_restored": restored, "stock_reserved": False}},
    )
    if restored and plan_snapshot:
        before_stock = int(plan_snapshot.get("stock", 0) or 0)
        await record_stock_event(
            event_type="stock_returned",
            quantity_delta=quantity,
            balance_before=before_stock,
            balance_after=before_stock + quantity,
            service_id=order.get("service_id"),
            plan_id=order.get("plan_id"),
            order_id=order.get("_id"),
            reason="Finite manual stock returned after refund or rejection.",
            idempotency_key=f"manual-return:{order.get('_id')}",
        )
    if restored:
        # The stock-event/order fields are now the durable receipt. The array
        # key was needed only across the short mutation/recovery window.
        await services_col().update_one(
            {"_id": order.get("service_id")},
            {"$pull": {"stock_restore_keys": key}},
        )
    return restored


async def _reverse_referral_credit(order: dict, transaction: dict) -> None:
    amount = round(float(transaction.get("amount", 0.0)), 2)
    if amount <= 0:
        return
    original_key = transaction.get("idempotency_key") or str(transaction.get("_id"))
    await debit_wallet_once(
        transaction["user_id"], amount,
        f"referral_reversal:{original_key}", "referral_reversal", order["_id"],
        note=f"Reversed after refund of order {order['_id']}", allow_negative=True,
    )


async def _reverse_completed_order_side_effects(order: dict) -> None:
    """Reverse completed-order counters and referral credits idempotently."""
    order_id = order["_id"]
    amount = round(float(order.get("final_price", 0.0)), 2)

    # Same-document marker makes the buyer-stat decrement restart-safe.
    if order.get("buyer_stats_counted", True):
        await users_col().update_one(
            {
                "user_id": order["user_id"],
                "order_refund_stat_keys": {"$ne": order_id},
                "order_count": {"$gt": 0},
                "total_spent": {"$gte": amount},
            },
            {
                "$inc": {"total_spent": -amount, "order_count": -1},
                "$addToSet": {"order_refund_stat_keys": order_id},
            },
        )

    # Old QR orders did not increment service.total_sold; all other legacy
    # completed orders did. New orders carry an explicit flag.
    service_counted = order.get(
        "service_sale_counted", order.get("workflow_type") != "qr_scan",
    )
    if service_counted:
        await services_col().update_one(
            {
                "_id": order.get("service_id"),
                "sale_refund_keys": {"$ne": order_id},
                "total_sold": {"$gte": _order_quantity(order)},
            },
            {
                "$inc": {"total_sold": -_order_quantity(order)},
                "$addToSet": {"sale_refund_keys": order_id},
            },
        )

    await _quarantine_refunded_telegram_accounts(order)

    commission = await transactions_col().find_one({
        "idempotency_key": f"referral_commission:{order_id}", "type": "credit",
    })
    if commission:
        # This order completed before cash withdrawals existed, so its
        # commission belongs only to the original shopping-wallet ledger.
        await _reverse_referral_credit(order, commission)
    else:
        # New commissions live in the separate withdrawable referral balance.
        await reverse_referral_commission_once(order_id)

    reward = await transactions_col().find_one({
        "reason": "referral_reward", "ref_id": order_id, "type": "credit",
    })
    if reward:
        await _reverse_referral_credit(order, reward)

    for effect in order.get("referral_effects", []):
        campaign_id = effect.get("campaign_id")
        if campaign_id:
            await gift_campaigns_col().update_one(
                {
                    "_id": campaign_id,
                    "claimed_count": {"$gt": 0},
                    "refund_keys": {"$ne": order_id},
                },
                {
                    "$inc": {"claimed_count": -1},
                    "$addToSet": {"refund_keys": order_id},
                },
            )
    await orders_col().update_one(
        {"_id": order_id}, {"$set": {"refund_side_effects_complete": True}},
    )
    await users_col().update_one(
        {"user_id": order["user_id"]},
        {"$pull": {"order_refund_stat_keys": order_id}},
    )
    await services_col().update_one(
        {"_id": order.get("service_id")},
        {"$pull": {"sale_refund_keys": order_id}},
    )
    for effect in order.get("referral_effects", []):
        if effect.get("campaign_id"):
            await gift_campaigns_col().update_one(
                {"_id": effect["campaign_id"]},
                {"$pull": {"refund_keys": order_id}},
            )
    await orders_col().update_one(
        {"_id": order_id, "refund_side_effects_complete": True},
        {"$set": {"refund_markers_cleaned_at": datetime.now(timezone.utc)}},
    )


async def _quarantine_refunded_telegram_accounts(order: dict) -> None:
    if not order.get("telegram_account_id"):
        return
    # A refunded account must never return to ready stock. Keep its order link
    # and metadata for the admin's inventory/history view. Idempotent on retry.
    order_id = order["_id"]
    await telegram_accounts_col().update_many(
        {"order_id": order_id, "status": "assigned"},
        {"$set": {
            "status": "refunded_quarantine",
            "buyer_access_closed": True,
            "quarantined_at": datetime.now(timezone.utc),
            "quarantine_reason": "refunded_order",
        }},
    )
    invalid_id = order.get("telegram_session_invalid_account_id")
    if invalid_id:
        await telegram_accounts_col().update_one(
            {"_id": invalid_id, "order_id": order_id,
             "status": "refunded_quarantine"},
            {"$set": {
                "status": "session_invalid",
                "quarantine_reason": "collector_session_unauthorized",
            }},
        )


async def recover_refund_side_effects(limit: int = 1000) -> int:
    """Finish refunds/bookkeeping interrupted after the order was claimed."""
    processing = await orders_col().find({"status": "refund_processing"}).to_list(length=limit)
    for order in processing:
        try:
            original_status = str(order.get("refund_original_status") or "pending")
            if not _has_refundable_payment(order, original_status):
                await orders_col().update_one(
                    {"_id": order["_id"], "status": "refund_processing"},
                    {"$set": {
                        "status": original_status,
                        "payment_error": "refund blocked: UPI payment was not verified",
                    }},
                )
                continue
            amount = round(parse_finite_float(order.get("final_price", 0.0), minimum=0), 2)
            if amount > 0:
                await _credit_refund_once(
                    order, amount, admin_id=order.get("refund_admin_id"),
                    note=order.get("refund_reason"),
                )
            await orders_col().update_one(
                {"_id": order["_id"], "status": "refund_processing"},
                {"$set": {
                    "status": "refunded", "refunded_at": datetime.now(timezone.utc),
                    "refund_amount": amount, "payment_error": None,
                    **({"fiber_paid_notice_pending": True} if is_fiber_order(order) else {}),
                }},
            )
            order["coupon_reserved"] = order.get("coupon_reserved", True)
            await release_coupon_for_order(order)
            if order.get("refund_restore_reserved_stock"):
                await _restore_manual_stock_once(order)
            if order.get("refund_original_status") != "completed":
                await orders_col().update_one(
                    {"_id": order["_id"]},
                    {"$set": {"refund_side_effects_complete": True}},
                )
        except Exception:
            logger.exception("Could not recover refund credit for %s", order.get("_id"))

    stock_refunds = await orders_col().find({
        "status": "refunded",
        "refund_restore_reserved_stock": True,
        "stock_restored": {"$ne": True},
    }).to_list(length=limit)
    for order in stock_refunds:
        try:
            await _restore_manual_stock_once(order)
        except Exception:
            logger.exception("Could not recover stock restoration for %s", order.get("_id"))

    docs = await orders_col().find({
        "status": "refunded",
        "refund_original_status": "completed",
        "refund_side_effects_complete": {"$ne": True},
    }).to_list(length=limit)
    recovered = 0
    for order in docs:
        try:
            await _reverse_completed_order_side_effects(order)
        except Exception:
            logger.exception("Could not recover refund side effects for %s", order.get("_id"))
            continue
        recovered += 1
    return recovered


async def refund_order_to_wallet(order_id: str, reason_note: str, *,
                                 expected_status: str, admin_id: int | None = None,
                                 restore_reserved_stock: bool = False,
                                 require_telegram_unopened: bool = False) -> bool:
    """Claim and refund an order exactly once.

    The status transition is the idempotency lock. A concurrent admin click or
    second stock-empty worker cannot pass the same ``expected_status`` filter.
    """
    now = datetime.now(timezone.utc)
    candidate = await orders_col().find_one({"_id": order_id, "status": expected_status})
    if candidate is None or not _has_refundable_payment(candidate, expected_status):
        return False
    claim_filter: dict = {"_id": order_id, "status": expected_status}
    if expected_status != "completed" and (candidate.get("supplier_snapshot") or candidate.get("fulfillment_mode") == "supplier"):
        # A supplier POST can already have charged the owner's balance.
        # Require this field in the atomic refund claim, not a separate
        # job lookup which could race with the purchase request.
        from utils.supplier_fulfillment import SAFE_PURCHASE_STATES

        claim_filter["supplier_purchase_state"] = {"$in": list(SAFE_PURCHASE_STATES)}
    if expected_status != "completed" and candidate.get("payment_method") == "upi":
        # Recheck the verified marker in the atomic claim so a stale preview
        # can never authorize a refund after another transition.
        claim_filter["$or"] = [
            {"paid_at": {"$type": "date"}},
            {"payment_verified_by_admin_id": {"$type": "number"}},
        ]
    if expected_status == "completed":
        # A completion still repairing its counters/referral ledger must finish
        # before refund reversal starts, otherwise the two recovery flows can
        # cross and leave stats or referral money unreversed.
        claim_filter["completion_side_effects_state"] = {"$ne": "processing"}
        if require_telegram_unopened:
            claim_filter["telegram_account_id"] = {"$exists": True}
            claim_filter["telegram_delivery_completed_at"] = None
            claim_filter["telegram_otp_step"] = {"$in": [None, 0]}
            claim_filter["telegram_otp_code_claimed_at"] = None
    order = await orders_col().find_one_and_update(
        claim_filter,
        {"$set": {
            "status": "refund_processing",
            "refund_started_at": now,
            "refund_reason": reason_note,
            "refund_original_status": expected_status,
            "refund_side_effects_complete": False,
            "refund_restore_reserved_stock": restore_reserved_stock,
            "refund_admin_id": admin_id,
        }},
        return_document=ReturnDocument.BEFORE,
    )
    if order is None:
        return False

    try:
        amount = round(parse_finite_float(order.get("final_price", 0.0), minimum=0), 2)
    except (TypeError, ValueError, OverflowError):
        await orders_col().update_one(
            {"_id": order_id, "status": "refund_processing"},
            {"$set": {"status": expected_status, "payment_error": "refund stopped: invalid order amount"}},
        )
        raise RuntimeError(f"Cannot refund invalid amount for order {order_id}")
    try:
        if amount > 0:
            await _credit_refund_once(order, amount, admin_id=admin_id, note=reason_note)
    except WalletCreditError as exc:
        if exc.code in {"invalid_amount", "invalid_balance", "missing_user", "credit_rejected"}:
            await orders_col().update_one(
                {"_id": order_id, "status": "refund_processing"},
                {"$set": {"status": expected_status, "payment_error": f"refund failed: {exc.code}"}},
            )
        raise

    await orders_col().update_one(
        {"_id": order_id, "status": "refund_processing"},
        {"$set": {
            "status": "refunded", "refunded_at": now,
            "refund_amount": amount, "payment_error": None,
            **({"fiber_paid_notice_pending": True} if is_fiber_order(order) else {}),
        }},
    )
    if expected_status == "completed":
        try:
            from database.connection import staff_earnings_col
            await staff_earnings_col().update_one(
                {"_id": order_id},
                {"$set": {"review_required": True, "review_reason": "refunded_order", "review_flagged_at": now}},
            )
            from utils.staff_workflow import record_order_event_once
            await record_order_event_once(order_id, "refunded", "refunded", admin_id, at=now)
        except Exception:
            logger.exception("Could not flag staff earning for refunded order %s", order_id)
    order["coupon_reserved"] = order.get("coupon_reserved", True)
    await release_coupon_for_order(order)
    if restore_reserved_stock:
        try:
            await _restore_manual_stock_once(order)
        except Exception:
            logger.exception("Could not restore reserved stock for refunded order %s", order_id)
            await orders_col().update_one(
                {"_id": order_id}, {"$set": {"stock_restore_error": "automatic restore failed"}},
            )
    if expected_status == "completed":
        try:
            await _reverse_completed_order_side_effects(order)
        except Exception:
            logger.exception("Refunded order %s but side-effect reversal is pending recovery", order_id)
    else:
        await orders_col().update_one(
            {"_id": order_id}, {"$set": {"refund_side_effects_complete": True}},
        )
    return True


async def reject_unverified_upi_order(order_id: str, reason_note: str, *,
                                      admin_id: int | None = None,
                                      restore_reserved_stock: bool = False) -> bool:
    """Reject an unverified UPI screenshot without creating wallet money.

    A product UPI order becomes pending as soon as its screenshot is submitted,
    before an admin has verified that any payment was received. This transition
    is deliberately separate from refund_order_to_wallet: an unverified
    screenshot has no paid amount to refund.
    """
    now = datetime.now(timezone.utc)
    order = await orders_col().find_one_and_update(
        {
            "_id": order_id,
            "status": "pending",
            "payment_method": "upi",
            "paid_at": None,
            "wallet_charge_state": {"$ne": "activated"},
        },
        {"$set": {
            "status": "rejected",
            "rejected_at": now,
            "refund_amount": 0.0,
            "refund_reason": reason_note,
            "admin_note": reason_note,
            "rejected_by_admin": True,
            "rejected_by_admin_id": admin_id,
            "payment_error": "UPI payment proof rejected before verification",
            "refund_restore_reserved_stock": restore_reserved_stock,
        }},
        return_document=ReturnDocument.BEFORE,
    )
    if order is None:
        return False

    await release_coupon_for_order(order)
    if restore_reserved_stock:
        try:
            await _restore_manual_stock_once(order)
        except Exception:
            logger.exception("Could not restore reserved stock for rejected order %s", order_id)
            await orders_col().update_one(
                {"_id": order_id},
                {"$set": {"stock_restore_error": "automatic restore failed"}},
            )
    return True


async def cancel_order_without_refund(
    order_id: str,
    reason_note: str,
    *,
    expected_status: str,
    admin_id: int,
    restore_reserved_stock: bool = True,
) -> bool:
    """Cancel an unfinished order without creating wallet credit.

    The explicit status compare is the concurrency lock. Any active Jio job is
    cancelled in the same workflow and secrets are removed immediately. Stock
    restoration is idempotent and its normal recovery job handles an
    interruption after the order status changes.
    """
    if expected_status not in {"pending", "processing", "payment_pending"}:
        return False
    now = datetime.now(timezone.utc)
    from utils.supplier_fulfillment import SAFE_PURCHASE_STATES

    # Legacy/local orders have no supplier state and match None. Keeping this
    # nullable fence on the single mutation avoids a read-before-cancel race.
    claim_filter = {"_id": order_id, "status": expected_status,
                    "supplier_purchase_state": {"$in": list(SAFE_PURCHASE_STATES)}}
    order = await orders_col().find_one_and_update(
        claim_filter,
        {"$set": {
            "status": "cancelled",
            "cancelled_at": now,
            "cancellation_type": "without_refund",
            "cancellation_reason": reason_note,
            "cancelled_by_admin_id": admin_id,
            "refund_amount": 0.0,
            "refund_restore_reserved_stock": restore_reserved_stock,
        }},
        return_document=ReturnDocument.BEFORE,
    )
    if order is None:
        return False
    # Stop a claimed local job before slower coupon/stock bookkeeping. The
    # worker checks its job state at external-action checkpoints, so delaying
    # this fence would let it continue while cancellation is being finalized.
    await jio_automation_jobs_col().update_many(
        {"order_id": order_id, "state": {"$in": [
            "preparing", "ready_request_otp", "awaiting_customer_otp",
            "awaiting_customer_resend", "ready_verify_otp", "ready_stb",
            "otp_retry_hold",
        ]}},
        {"$set": {
            "state": "cancelled",
            "otp_idle_cleanup_pending": True,
            "updated_at": now,
            "failure_code": "admin_cancelled",
            "purge_at": now + timedelta(days=90),
        }, "$unset": {
            "mobile_ciphertext": "", "otp_ciphertext": "", "lease_owner": "",
            "lease_until": "", "next_attempt_at": "",
        }, "$push": {"audit": {
            "state": "cancelled",
            "note": "Order cancelled by admin without refund.",
            "at": now,
        }}},
    )
    await release_coupon_for_order(order)
    if restore_reserved_stock:
        try:
            await _restore_manual_stock_once(order)
        except Exception:
            logger.exception("Could not restore reserved stock for cancelled order %s", order_id)
            await orders_col().update_one(
                {"_id": order_id},
                {"$set": {"stock_restore_error": "automatic restore pending"}},
            )
    return True


def _find_plan(service: dict, plan_id: str | None) -> dict | None:
    if not plan_id:
        return None
    for p in service.get("plans", []):
        if p["plan_id"] == plan_id:
            return p
    return None


async def sync_telegram_account_stock(service_id: str, plan_id: str) -> int:
    """Make catalog stock match the number of unassigned Telegram accounts."""
    available = await telegram_accounts_col().count_documents({
        "service_id": service_id,
        "plan_id": plan_id,
        "status": "available",
    })
    await services_col().update_one(
        {"_id": service_id, "plans.plan_id": plan_id},
        {"$set": {"plans.$.stock": available}},
    )
    return available


async def sync_all_telegram_account_stock() -> int:
    services = await services_col().find({"plans.delivery_mode": "telegram"}).to_list(length=1000)
    synced = 0
    for service in services:
        for plan in service.get("plans", []):
            if plan.get("delivery_mode") != "telegram":
                continue
            await sync_telegram_account_stock(service["_id"], plan["plan_id"])
            synced += 1
    return synced


class FulfillmentReservationBusy(RuntimeError):
    """Inventory changed repeatedly; leave the paid order for a safe retry."""


def _find_fulfillment_reservation(plan: dict | None, order_id: str) -> dict | None:
    for reservation in (plan or {}).get("fulfillment_reservations", []):
        if reservation.get("order_id") == order_id:
            return reservation
    return None


def _remaining_shared_slots(plan: dict | None) -> int:
    return sum(
        max(0, int(credential.get("max_slots", 0)) - int(credential.get("slots_used", 0)))
        for credential in (plan or {}).get("shared_credentials", [])
        if credential.get("is_active", True)
    )


async def _finalize_fulfillment_reservation(service_id: str, plan_id: str,
                                              order_id: str) -> None:
    """Drop a service-side claim after the order contains its durable copy."""
    await services_col().update_one(
        {"_id": service_id, "plans.plan_id": plan_id},
        {"$pull": {
            "plans.$.fulfillment_reservations": {"order_id": order_id},
        }},
    )


async def _claim_auto_stock_batch(service_id: str, plan_id: str, order_id: str,
                                  quantity: int) -> tuple[list[str] | None, int, bool]:
    """Atomically move a credential batch into an order-keyed reservation."""
    for _ in range(20):
        fresh = await services_col().find_one({"_id": service_id})
        fresh_plan = _find_plan(fresh, plan_id) if fresh else None
        existing = _find_fulfillment_reservation(fresh_plan, order_id)
        if existing is not None:
            credentials = list(existing.get("credentials") or [])
            return credentials or None, len((fresh_plan or {}).get("stock_pool") or []), False

        old_pool = list((fresh_plan or {}).get("stock_pool") or [])
        if len(old_pool) < quantity:
            return None, len(old_pool), False
        credentials = old_pool[:quantity]
        new_pool = old_pool[quantity:]
        reservation = {
            "order_id": order_id,
            "mode": "auto",
            "quantity": quantity,
            "credentials": credentials,
            "reserved_at": datetime.now(timezone.utc),
        }
        updated = await services_col().find_one_and_update(
            {
                "_id": service_id,
                "plans.plan_id": plan_id,
                "plans": {"$elemMatch": {
                    "plan_id": plan_id,
                    "stock_pool": old_pool,
                    "fulfillment_reservations.order_id": {"$ne": order_id},
                }},
            },
            {
                "$set": {"plans.$.stock_pool": new_pool},
                "$push": {"plans.$.fulfillment_reservations": reservation},
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is not None:
            return credentials, len(new_pool), True

    # Never turn heavy contention into a false stock-out/refund.  A later
    # attempt can resume the processing order without consuming twice.
    raise FulfillmentReservationBusy(
        f"auto inventory remained busy for order {order_id}"
    )


async def _claim_shared_stock(service_id: str, plan_id: str,
                              order_id: str) -> tuple[dict | None, int, bool]:
    """Reserve one shared slot and its credential in the same service write."""
    for _ in range(20):
        fresh = await services_col().find_one({"_id": service_id})
        fresh_plan = _find_plan(fresh, plan_id) if fresh else None
        existing = _find_fulfillment_reservation(fresh_plan, order_id)
        if existing is not None:
            return existing, _remaining_shared_slots(fresh_plan), False

        available = next((
            credential
            for credential in (fresh_plan or {}).get("shared_credentials", [])
            if credential.get("is_active", True)
            and int(credential.get("slots_used", 0)) < int(credential.get("max_slots", 0))
        ), None)
        if available is None:
            return None, _remaining_shared_slots(fresh_plan), False

        slots_used = int(available.get("slots_used", 0))
        max_slots = int(available.get("max_slots", 0))
        cred_id = available["cred_id"]
        reservation = {
            "order_id": order_id,
            "mode": "shared",
            "quantity": 1,
            "shared_credential_id": cred_id,
            "credential": available["credential"],
            "reserved_at": datetime.now(timezone.utc),
        }
        updated = await services_col().find_one_and_update(
            {
                "_id": service_id,
                "plans.plan_id": plan_id,
                "plans": {"$elemMatch": {
                    "plan_id": plan_id,
                    "fulfillment_reservations.order_id": {"$ne": order_id},
                    "shared_credentials": {"$elemMatch": {
                        "cred_id": cred_id,
                        "slots_used": slots_used,
                        "max_slots": max_slots,
                        "is_active": {"$ne": False},
                    }},
                }},
            },
            {
                "$inc": {"plans.$[p].shared_credentials.$[c].slots_used": 1},
                "$push": {"plans.$[p].fulfillment_reservations": reservation},
            },
            array_filters=[{"p.plan_id": plan_id}, {"c.cred_id": cred_id}],
            return_document=ReturnDocument.AFTER,
        )
        if updated is not None:
            updated_plan = _find_plan(updated, plan_id)
            return reservation, _remaining_shared_slots(updated_plan), True

    raise FulfillmentReservationBusy(
        f"shared inventory remained busy for order {order_id}"
    )


async def _claim_finite_manual_stock(service_id: str, plan_id: str,
                                     order_id: str, quantity: int) -> tuple[dict | None, int, bool]:
    """Decrement finite manual stock and record that fact atomically."""
    for _ in range(20):
        fresh = await services_col().find_one({"_id": service_id})
        fresh_plan = _find_plan(fresh, plan_id) if fresh else None
        existing = _find_fulfillment_reservation(fresh_plan, order_id)
        if existing is not None:
            return existing, int((fresh_plan or {}).get("stock", 0) or 0), False

        stock = (fresh_plan or {}).get("stock")
        if stock is None:
            return None, 0, False
        stock = int(stock)
        if stock < quantity:
            return None, stock, False

        reservation = {
            "order_id": order_id,
            "mode": "manual",
            "quantity": quantity,
            "reserved_at": datetime.now(timezone.utc),
        }
        updated = await services_col().find_one_and_update(
            {
                "_id": service_id,
                "plans.plan_id": plan_id,
                "plans": {"$elemMatch": {
                    "plan_id": plan_id,
                    "stock": stock,
                    "fulfillment_reservations.order_id": {"$ne": order_id},
                }},
            },
            {
                "$inc": {"plans.$.stock": -quantity},
                "$push": {"plans.$.fulfillment_reservations": reservation},
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is not None:
            return reservation, stock - quantity, True

    raise FulfillmentReservationBusy(
        f"manual inventory remained busy for order {order_id}"
    )


async def _release_finite_manual_reservation(
    service_id: str, plan_id: str, order_id: str,
) -> tuple[bool, int]:
    """Return a service-side manual claim if the order stopped being pending.

    This closes the narrow race where an admin rejects/refunds an order after
    the atomic service decrement but before ``stock_reserved`` is mirrored on
    the order.  The increment and reservation removal are one Mongo write, so
    recovery can safely retry it.
    """
    for _ in range(20):
        fresh = await services_col().find_one({"_id": service_id})
        fresh_plan = _find_plan(fresh, plan_id) if fresh else None
        reservation = _find_fulfillment_reservation(fresh_plan, order_id)
        if reservation is None or reservation.get("mode") != "manual":
            return False, int((fresh_plan or {}).get("stock", 0) or 0)
        quantity = max(1, int(reservation.get("quantity", 1) or 1))
        stock = int((fresh_plan or {}).get("stock", 0) or 0)
        updated = await services_col().find_one_and_update(
            {
                "_id": service_id,
                "plans": {"$elemMatch": {
                    "plan_id": plan_id,
                    "stock": stock,
                    "fulfillment_reservations": {"$elemMatch": {
                        "order_id": order_id,
                        "mode": "manual",
                    }},
                }},
            },
            {
                "$inc": {"plans.$.stock": quantity},
                "$pull": {"plans.$.fulfillment_reservations": {"order_id": order_id}},
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is not None:
            updated_plan = _find_plan(updated, plan_id)
            return True, int((updated_plan or {}).get("stock", stock + quantity) or 0)
    raise FulfillmentReservationBusy(
        f"manual reservation release remained busy for order {order_id}"
    )


async def _release_auto_or_shared_reservation(
    service_id: str, plan_id: str, reservation: dict,
) -> bool:
    """Restore a terminal order's unconsumed auto/shared reservation once."""
    order_id = reservation.get("order_id")
    mode = reservation.get("mode")
    if not order_id or mode not in {"auto", "shared"}:
        return False
    if mode == "auto":
        credentials = list(reservation.get("credentials") or [])
        if not credentials:
            return False
        result = await services_col().update_one(
            {
                "_id": service_id,
                "plans": {"$elemMatch": {
                    "plan_id": plan_id,
                    "fulfillment_reservations": {"$elemMatch": {
                        "order_id": order_id,
                        "mode": "auto",
                    }},
                }},
            },
            {
                "$push": {"plans.$.stock_pool": {
                    "$each": credentials,
                    "$position": 0,
                }},
                "$pull": {"plans.$.fulfillment_reservations": {"order_id": order_id}},
            },
        )
        return bool(getattr(result, "modified_count", 0))

    cred_id = reservation.get("shared_credential_id")
    if not cred_id:
        return False
    result = await services_col().update_one(
        {
            "_id": service_id,
            "plans": {"$elemMatch": {
                "plan_id": plan_id,
                "fulfillment_reservations": {"$elemMatch": {
                    "order_id": order_id,
                    "mode": "shared",
                }},
                "shared_credentials": {"$elemMatch": {
                    "cred_id": cred_id,
                    "slots_used": {"$gt": 0},
                }},
            }},
        },
        {
            "$inc": {"plans.$[p].shared_credentials.$[c].slots_used": -1},
            "$pull": {"plans.$[p].fulfillment_reservations": {"order_id": order_id}},
        },
        array_filters=[{"p.plan_id": plan_id}, {"c.cred_id": cred_id}],
    )
    return bool(getattr(result, "modified_count", 0))


def _telegram_buyer_details(account: dict) -> str:
    encrypted_password = account.get("encrypted_2fa")
    try:
        password = decrypt_2fa(encrypted_password) if encrypted_password else ""
    except TelegramAccountError:
        password = "Unavailable"
    created_year = account.get("created_year")
    age = account.get("account_age_years")
    if created_year:
        age = max(0, datetime.now(timezone.utc).year - int(created_year))
    spam_status = {
        "limited": "Limited",
        "spam_free": "Free as a Bird (Spam Free)",
    }.get(account.get("spam_status"), "Unknown")
    return "\n".join([
        f"Telegram phone: {account['phone']}",
        f"2FA: {password or 'Not set'}",
        f"Country: {account.get('country') or 'Unknown'}",
        f"Created year (estimated): {created_year or 'Unknown'}",
        f"Account age: {f'{age} year(s)' if age is not None else 'Unknown'}",
        f"Account status: {spam_status}",
    ])


async def _fulfill_telegram_account(order: dict, service: dict, plan: dict,
                                    context: ContextTypes.DEFAULT_TYPE) -> str:
    """Reserve the full quantity before exposing the first account to a buyer."""
    order_id = order["_id"]
    now = datetime.now(timezone.utc)
    lease = uuid.uuid4().hex
    lock_until = now + timedelta(minutes=3)
    claimed = await orders_col().find_one_and_update(
        {"_id": order_id, "$or": [
            {"status": "pending"},
            {"status": "processing", "telegram_fulfillment_lock_until": {"$lte": now}},
            {"status": "processing", "telegram_fulfillment_lock_until": {"$exists": False}},
        ]},
        {"$set": {"status": "processing", "fulfillment_started_at": now,
                  "telegram_fulfillment_lock": lease,
                  "telegram_fulfillment_lock_until": lock_until}},
        return_document=ReturnDocument.AFTER,
    )
    if not claimed:
        return "already_claimed"
    quantity = _order_quantity(claimed)
    accounts = telegram_accounts_col()
    try:
        reserved = await accounts.find({"order_id": order_id,
                                        "status": {"$in": ["reserved", "assigned"]}}).sort(
            "telegram_position", 1,
        ).to_list(length=quantity + 1)
        if len(reserved) > quantity:
            raise RuntimeError(f"Too many Telegram accounts reserved for order {order_id}")
        while len(reserved) < quantity:
            account = await accounts.find_one_and_update(
                {"service_id": service["_id"], "plan_id": plan["plan_id"],
                 "status": "available"},
                {"$set": {"status": "reserved", "order_id": order_id,
                          "assigned_user_id": claimed["user_id"],
                          "telegram_position": len(reserved), "reserved_at": now,
                          "buyer_logout_enabled": False, "last_otp_at": None}},
                return_document=ReturnDocument.AFTER,
            )
            if not account:
                await accounts.update_many(
                    {"order_id": order_id, "status": {"$in": ["reserved", "assigned"]}},
                    {"$set": {"status": "available", "order_id": None,
                              "assigned_user_id": None, "telegram_position": None,
                              "reserved_at": None, "assigned_at": None}},
                )
                await sync_telegram_account_stock(service["_id"], plan["plan_id"])
                refunded = await refund_order_to_wallet(
                    order_id, "Telegram account quantity was unavailable",
                    expected_status="processing",
                )
                if refunded:
                    await _notify_order_refund(context, claimed, "Telegram account stock was unavailable")
                    await _notify_admins(context, f"⚠️ Order {order_id}: full Telegram account quantity was unavailable; buyer refunded.")
                return "refunded" if refunded else "already_claimed"
            reserved.append(account)
        await accounts.update_many(
            {"order_id": order_id, "status": "reserved"},
            {"$set": {"status": "assigned", "assigned_at": now}},
        )
        # Legacy processing orders may have a single assigned account without
        # a position; the list is still ordered deterministically here.
        for index, account in enumerate(reserved):
            if account.get("telegram_position") is None:
                await accounts.update_one(
                    {"_id": account["_id"], "order_id": order_id},
                    {"$set": {"telegram_position": index}},
                )
        remaining = await sync_telegram_account_stock(service["_id"], plan["plan_id"])
        await record_stock_event(
            event_type="stock_sold", quantity_delta=-quantity,
            balance_before=remaining + quantity, balance_after=remaining,
            service_id=service["_id"], plan_id=plan["plan_id"], order_id=order_id,
            reason="Telegram inventory accounts assigned to paid order.",
            idempotency_key=f"telegram-sale:{order_id}",
        )
        _queue_background(
            _maybe_alert_low_stock(context, service, plan, remaining, "Telegram account stock"),
            f"low-stock-telegram-account-{order_id}",
        )
        first = reserved[0]
        completed = await _complete_order(
            order_id, claimed, _telegram_buyer_details(first),
            plan.get("duration") or "30 Days", context,
            expected_status="processing",
            completion_extra={
                "telegram_account_id": first["_id"],
                "telegram_account_ids": [account["_id"] for account in reserved],
                "telegram_otp_step": 0,
                "telegram_revealed_index": 0,
                "telegram_account_permanent": True,
                "telegram_logout_enabled": False,
            },
        )
        return "completed" if completed else "already_claimed"
    finally:
        await orders_col().update_one(
            {"_id": order_id, "telegram_fulfillment_lock": lease},
            {"$unset": {"telegram_fulfillment_lock": "",
                        "telegram_fulfillment_lock_until": ""}},
        )


async def recover_telegram_account_orders(context: ContextTypes.DEFAULT_TYPE, limit: int = 500) -> int:
    """Finish Telegram-account orders interrupted after inventory assignment."""
    processing = await orders_col().find({"status": "processing"}).to_list(length=limit)
    recovered = 0
    for order in processing:
        service = await services_col().find_one({"_id": order.get("service_id")})
        plan = _find_plan(service or {}, order.get("plan_id"))
        if not plan or plan.get("delivery_mode") != "telegram":
            continue
        result = await attempt_fulfillment(order["_id"], order.get("plan_id"), context)
        if result == "completed":
            recovered += 1
    return recovered


async def recover_paid_unstarted_wallet_orders(
    context: ContextTypes.DEFAULT_TYPE, limit: int = 100,
) -> int:
    """Resume wallet orders paid immediately before a process restart.

    This is a bounded startup-only check, not another repeating scanner.  A
    normal fulfillment attempt records ``fulfillment_started_at`` (or moves
    the order to processing), so existing manual orders are not retried on
    every deployment.  The durable wallet charge state proves payment before
    any inventory is touched.
    """
    pending = await orders_col().find({
        "status": "pending",
        "payment_method": "wallet",
        "wallet_charge_state": "activated",
        "stock_reserved": {"$ne": True},
        "$or": [
            {"fulfillment_started_at": {"$exists": False}},
            {"fulfillment_started_at": None},
        ],
    }).sort("paid_at", 1).to_list(length=limit)
    recovered = 0
    for order in pending:
        try:
            result = await attempt_fulfillment(
                order["_id"], order.get("plan_id"), context,
            )
            if result in {"completed", "manual", "jio_automation", "refunded"}:
                recovered += 1
        except Exception:
            logger.exception("Could not resume paid wallet order %s", order.get("_id"))
    return recovered


async def recover_processing_fulfillment_orders(
    context: ContextTypes.DEFAULT_TYPE, limit: int = 100,
) -> int:
    """Resume stale auto/shared work and reconcile service reservations.

    Work is deliberately bounded and sequential to keep Mongo/Telegram load
    low.  Every underlying reservation and completion transition is
    idempotent, so startup and the periodic job may safely overlap.
    """
    recovered = 0
    processing = await orders_col().find({
        "status": "processing",
        "$or": [
            {"fulfillment_mode": {"$in": ["auto", "shared", "youtube_family", "supplier"]}},
            {"fulfillment_mode": None},
        ],
    }).sort("fulfillment_started_at", 1).to_list(length=limit)
    for order in processing:
        try:
            result = await attempt_fulfillment(order["_id"], order.get("plan_id"), context)
            if result in {"completed", "refunded"}:
                recovered += 1
        except Exception:
            logger.exception("Could not recover processing fulfillment %s", order.get("_id"))

    remaining = max(0, limit - recovered)
    if not remaining:
        return recovered
    services = await services_col().find({
        "plans.fulfillment_reservations.0": {"$exists": True},
    }).to_list(length=remaining)
    inspected = 0
    for service in services:
        for plan in service.get("plans", []):
            for reservation in list(plan.get("fulfillment_reservations") or []):
                if inspected >= remaining:
                    return recovered
                inspected += 1
                order_id = reservation.get("order_id")
                if not order_id:
                    continue
                order = await orders_col().find_one({"_id": order_id})
                if order and order.get("status") in {"pending", "processing"}:
                    try:
                        result = await attempt_fulfillment(order_id, order.get("plan_id"), context)
                        if result in {"completed", "manual", "refunded"}:
                            recovered += 1
                    except Exception:
                        logger.exception("Could not resume reserved fulfillment %s", order_id)
                    continue
                if order and order.get("status") == "completed":
                    mode = reservation.get("mode")
                    matches = (
                        mode == "manual" and order.get("stock_reserved")
                        or mode == "auto" and list(reservation.get("credentials") or [])
                        and order.get("account_details")
                        or mode == "shared"
                        and order.get("shared_credential_id") == reservation.get("shared_credential_id")
                    )
                    if matches:
                        await _finalize_fulfillment_reservation(
                            str(service["_id"]), str(plan.get("plan_id")), order_id,
                        )
                    continue
                try:
                    if reservation.get("mode") == "manual":
                        released, _ = await _release_finite_manual_reservation(
                            str(service["_id"]), str(plan.get("plan_id")), order_id,
                        )
                    else:
                        released = await _release_auto_or_shared_reservation(
                            str(service["_id"]), str(plan.get("plan_id")), reservation,
                        )
                    if released:
                        recovered += 1
                except Exception:
                    logger.exception("Could not release orphan fulfillment reservation %s", order_id)
    # Reuse this existing bounded recovery job for a paid Fiber checkout that
    # exited between saving its mobile/prompt and beginning device fulfillment.
    # Never charge again, create another order, or start before payment proof.
    remaining = max(0, limit - recovered)
    if remaining:
        waiting = await orders_col().find({
            "status": "pending", "jio_collect_after_payment": True,
            "$and": [{"$or": [
                {"jio_details_resume_pending": True},
                {"jio_details_state": "awaiting_mobile", "jio_customer_deadline_at": {"$lte": datetime.now(timezone.utc)}},
                {"jio_details_state": "awaiting_mobile", "jio_customer_deadline_at": None,
                 "jio_details_prompted_at": {"$lte": datetime.now(timezone.utc) - timedelta(minutes=15)}},
            ]}],
            "$or": [{"paid_at": {"$type": "date"}},
                    {"wallet_charge_state": "activated"},
                    {"payment_verified_by_admin_id": {"$type": "number"}}],
        }).sort("created_at", 1).to_list(length=remaining)
        for order in waiting:
            try:
                result = await attempt_fulfillment(order["_id"], order.get("plan_id"), context)
                if result in {"completed", "manual", "jio_automation", "refunded", "awaiting_customer_details"}:
                    recovered += 1
            except Exception:
                logger.exception("Could not resume paid Fiber details for %s", order.get("_id"))
    return recovered


async def _queue_paid_order_notice(context, order: dict, delivery_mode: str) -> None:
    # Persist notification work before background dispatch so restart can retry.
    await orders_col().update_one(
        {"_id": order["_id"], "admin_new_order_notice_queued_at": None},
        {"$set": {"admin_new_order_notice_queued_at": datetime.now(timezone.utc)}},
    )
    _queue_background(
        notify_new_order_staff(context, order, delivery_mode),
        f"new-paid-order-notice-{order['_id']}",
    )


def _shop_api_frozen_terms(order: dict, delivery_mode: str, duration: str) -> tuple[str, str | None]:
    """Keep paid API terms across restart without changing bot-only orders."""
    from storefronts.origin import has_origin
    store_order = has_origin(order)
    if not order.get("shop_api_request_id") and not store_order:
        return duration, None
    if order.get("storefront_delivery_mode" if store_order else "shop_api_delivery_mode") != delivery_mode:
        return duration, "delivery_mode_changed"
    frozen = order.get("fulfillment_duration")
    try:
        if not isinstance(frozen, str) or not frozen.strip():
            raise ValueError
        duration_to_days(frozen)
    except (ValueError, TypeError, OverflowError):
        return duration, "invalid_paid_duration"
    return frozen, None


async def _shop_api_terms_review(order: dict, reason: str, context) -> None:
    # Atomic, once-only alert marker. No inventory, refund or provider call may
    # run when an already-paid API order's fulfillment workflow has changed.
    from storefronts.origin import has_origin
    prefix = "storefront" if has_origin(order) else "shop_api"
    changed = await orders_col().find_one_and_update(
        {"_id": order["_id"], "status": {"$in": ["pending", "processing"]},
         f"{prefix}_review_required": {"$ne": True}},
        {"$set": {f"{prefix}_review_required": True,
                  f"{prefix}_review_reason": reason,
                  f"{prefix}_review_at": datetime.now(timezone.utc)}},
        return_document=ReturnDocument.BEFORE,
    )
    if changed:
        await _notify_admins(
            context, f"⚠️ Order {order['_id']}: paid order requires review. "
            "Its delivery type or saved validity is no longer safe to fulfill. "
            "No new stock, supplier purchase or refund was triggered.",
        )


async def attempt_fulfillment(order_id: str, plan_id: str | None, context: ContextTypes.DEFAULT_TYPE):
    """Serialize the two-stage paid Fiber handoff, including finite stock.

    Its new mobile submission can overlap payment/startup recovery. Hold an
    expiring lease across reservation/finalization so a stale caller cannot
    consume another stock unit after the first reservation was finalized.
    Other delivery types retain their existing claim behavior.
    """
    order = await orders_col().find_one({"_id": order_id})
    if not order or order.get("jio_collect_after_payment") is not True:
        return await _attempt_fulfillment(order_id, plan_id, context, prefetched_order=order)
    if order.get("status") not in {"pending", "processing"}:
        return "already_claimed"

    from handlers.jio_paid_details import payment_proven
    if not payment_proven(order):
        return "awaiting_payment"
    now = datetime.now(timezone.utc)
    lease = uuid.uuid4().hex
    claimed = await orders_col().find_one_and_update(
        {"_id": order_id, "status": {"$in": ["pending", "processing"]},
         "$or": [{"jio_paid_fulfillment_lock_until": {"$exists": False}},
                 {"jio_paid_fulfillment_lock_until": {"$lte": now}}]},
        {"$set": {"jio_paid_fulfillment_lock": lease,
                  "jio_paid_fulfillment_lock_until": now + timedelta(minutes=3)}},
        return_document=ReturnDocument.AFTER,
    )
    if claimed is None:
        return "retry_pending"
    try:
        return await _attempt_fulfillment(order_id, plan_id, context)
    finally:
        await orders_col().update_one(
            {"_id": order_id, "jio_paid_fulfillment_lock": lease},
            {"$unset": {"jio_paid_fulfillment_lock": "", "jio_paid_fulfillment_lock_until": ""}},
        )


async def _attempt_fulfillment(order_id: str, plan_id: str | None, context: ContextTypes.DEFAULT_TYPE,
                               *, prefetched_order: dict | None = None):
    """Claim fulfillment once, then reserve stock/deliver/refund.

    The order status is claimed before inventory changes. Repeated calls for
    the same order therefore cannot consume a second credential or slot.
    """
    order = prefetched_order if prefetched_order is not None else await orders_col().find_one({"_id": order_id})
    if order is None:
        logger.error("attempt_fulfillment: order %s not found", order_id)
        return "missing"
    if order.get("status") not in {"pending", "processing"}:
        # A delayed payment/recovery callback must never reserve new stock for
        # an already completed, refunded, cancelled, or still-unpaid order.
        return "already_claimed"

    from storefronts.origin import has_origin, validate_order, OriginError
    store_order = has_origin(order)
    if store_order:
        try:
            await validate_order(order)
            if order.get("wallet_charge_state") != "activated":
                raise OriginError("Store payment not confirmed")
        except OriginError:
            await _shop_api_terms_review(order, "invalid_store_order_evidence", context)
            return "manual_review"

    if order.get("jio_collect_after_payment") is True:
        from handlers.jio_paid_details import payment_proven
        if not payment_proven(order):
            return "awaiting_payment"

    service = await services_col().find_one({"_id": order["service_id"]})
    plan = _find_plan(service, plan_id) if service else None
    if (plan and (plan.get("supplier_binding_pending") or
                  (plan.get("delivery_mode") == "supplier" and plan.get("supplier_binding")) or
                  (plan.get("delivery_epoch") and plan["delivery_epoch"] != order.get("delivery_epoch")))
            and order.get("supplier_snapshot") is None):
        # Legacy checkouts may have read their old mode before the binding
        # pause. The reverse switch requires its saved epoch too: a checkout
        # can insert late, so created_at alone is not an admission fence.
        # Never buy or consume local stock using an old, unfrozen paid quote.
        changed = await orders_col().find_one_and_update(
            {"_id": order_id, "status": {"$in": ["pending", "processing"]},
             "supplier_binding_review_required": {"$ne": True}},
            {"$set": {"supplier_binding_review_required": True}},
        )
        if changed:
            await _notify_admins(context, f"⚠️ Order {order_id} needs review: its plan's supplier setup changed. "
                                 "No supplier purchase, inventory change or refund was triggered.")
        return "manual_review"
    if order.get("fulfillment_mode") == "supplier" or order.get("supplier_snapshot") is not None:
        # The paid quote is authoritative even if its shop entry was removed.
        # A restart can occur after the order claim but before the job upsert;
        # rejecting a missing current plan would strand that paid order. The
        # supplier queue retains all original purchase/restore safety fences.
        from utils.supplier_fulfillment import queue_supplier_order

        await _queue_paid_order_notice(context, order, "supplier")
        return await queue_supplier_order(order, plan or {}, context)
    if service is None:
        logger.error("attempt_fulfillment: service %s not found for order %s", order["service_id"], order_id)
        refunded = await refund_order_to_wallet(order_id, "service was removed before fulfillment", expected_status="pending")
        if refunded:
            await _notify_order_refund(context, order, "Service was removed before delivery")
            await _notify_admins(context, f"⚠️ Order {order_id}: service was missing, so the buyer was refunded.")
        return "refunded" if refunded else "already_claimed"

    if plan_id and plan is None:
        refunded = await refund_order_to_wallet(order_id, "plan was removed before fulfillment", expected_status="pending")
        if refunded:
            await _notify_order_refund(context, order, "Plan was removed before delivery")
            await _notify_admins(context, f"⚠️ Order {order_id}: plan was missing, so the buyer was refunded.")
        return "refunded" if refunded else "already_claimed"
    delivery_mode = plan["delivery_mode"] if plan else "manual"
    duration = plan["duration"] if plan else service.get("duration", "1 Month")
    if order.get("jio_collect_after_payment") is True:
        from handlers.jio_automation import plan_jio_automation_configured, target_app_for_plan
        frozen = order.get("fulfillment_duration")
        valid_duration = isinstance(frozen, str) and bool(frozen.strip())
        try:
            if valid_duration:
                duration_to_days(frozen)
        except (ValueError, TypeError, OverflowError):
            valid_duration = False
        if (not plan_jio_automation_configured(plan or {}, service)
                or target_app_for_plan(plan, service) != order.get("jio_target_app")
                or not valid_duration):
            changed = await orders_col().find_one_and_update(
                {"_id": order_id, "status": "pending", "jio_paid_terms_review": {"$ne": True}},
                {"$set": {"jio_paid_terms_review": True, "jio_details_resume_pending": False}},
            )
            if changed:
                await _notify_admins(context, f"⚠️ Paid Fiber order {order_id} needs review: its activation plan changed. No new charge or activation was made.")
            return "manual_review"
        duration = frozen
        plan = {**plan, "duration": frozen}
        if order.get("jio_paid_terms_review"):
            await orders_col().update_one({"_id": order_id, "status": "pending"},
                                          {"$unset": {"jio_paid_terms_review": ""}})
    duration, api_review_reason = _shop_api_frozen_terms(order, delivery_mode, duration)
    if not api_review_reason and (order.get("shop_api_request_id") or store_order) and order.get("jio_target_app"):
        from handlers.jio_automation import target_app_for_plan

        if target_app_for_plan(plan, service) != order["jio_target_app"]:
            api_review_reason = "activation_target_changed"
    if api_review_reason:
        await _shop_api_terms_review(order, api_review_reason, context)
        return "manual_review"
    review_prefix = "storefront" if store_order else "shop_api"
    if (order.get("shop_api_request_id") or store_order) and order.get(f"{review_prefix}_review_required"):
        # Restoring the original catalog workflow permits safe retry; it never
        # rewrites the paid quote or charges the wallet again.
        await orders_col().update_one(
            {"_id": order_id, "status": {"$in": ["pending", "processing"]}},
            {"$unset": {f"{review_prefix}_review_required": "", f"{review_prefix}_review_reason": "",
                        f"{review_prefix}_review_at": ""}},
        )
    if (order.get("shop_api_request_id") or store_order) and plan:
        # The Jio queue reads the plan duration itself. Pass a private copy of
        # the paid term so it cannot replace this snapshot with an edited term.
        plan = {**plan, "duration": duration}

    await _queue_paid_order_notice(context, order, delivery_mode)

    if delivery_mode == "supplier":
        from utils.supplier_fulfillment import queue_supplier_order

        return await queue_supplier_order(order, plan or {}, context)

    if delivery_mode == "telegram":
        return await _fulfill_telegram_account(order, service, plan, context)

    if delivery_mode == "youtube_family":
        return await _fulfill_youtube_family_link(
            order, service, plan, duration, context,
        )

    if delivery_mode in ("auto", "shared"):
        claimed = await orders_col().find_one_and_update(
            {"_id": order_id, "status": "pending"},
            {"$set": {
                "status": "processing",
                "fulfillment_started_at": datetime.now(timezone.utc),
                "fulfillment_mode": delivery_mode,
                "fulfillment_duration": duration,
            }},
            return_document=ReturnDocument.BEFORE,
        )
        if claimed is None:
            # A restart or transient exception may leave a paid order in
            # processing after inventory was already moved into its durable
            # service-side reservation.  Resume that exact reservation rather
            # than consuming a second credential/slot or leaving it stuck.
            order = await orders_col().find_one({"_id": order_id})
            if not order or order.get("status") != "processing":
                return "already_claimed"
            delivery_mode = order.get("fulfillment_mode") or delivery_mode
            duration = order.get("fulfillment_duration") or duration
        else:
            order = claimed
            order["status"] = "processing"
            order["fulfillment_mode"] = delivery_mode
            order["fulfillment_duration"] = duration

    if delivery_mode == "auto":
        quantity = _order_quantity(order)
        try:
            credentials, remaining, reserved_now = await _claim_auto_stock_batch(
                service["_id"], plan_id, order_id, quantity,
            )
        except FulfillmentReservationBusy:
            logger.warning("Auto inventory reservation is busy for order %s; retry queued", order_id)
            return "retry_pending"
        if not credentials:
            refunded = await refund_order_to_wallet(order_id, "auto stock pool empty", expected_status="processing")
            if refunded:
                await _notify_order_refund(context, order, "Automatic-delivery stock was unavailable")
                await _notify_admins(context, f"⚠️ Order {order_id}: auto stock pool was empty, refunded {format_price(order['final_price'])}.")
            return "refunded"

        await record_stock_event(
            event_type="stock_sold",
            quantity_delta=-quantity,
            balance_before=remaining + quantity,
            balance_after=remaining,
            service_id=service["_id"],
            plan_id=plan_id,
            order_id=order_id,
            reason="Automatic-delivery credential reserved for paid order.",
            idempotency_key=f"auto-sale:{order_id}",
        )
        if reserved_now:
            _queue_background(
                _maybe_alert_low_stock(context, service, plan, remaining, "auto stock pool"),
                f"low-stock-auto-{order_id}",
            )
        details = credentials[0] if quantity == 1 else "\n\n".join(
            f"Account {index}\n{credential}"
            for index, credential in enumerate(credentials, start=1)
        )
        completed = await _complete_order(
            order_id, order, details, duration, context,
            expected_status="processing",
            completion_extra=assisted_access_completion_fields(plan),
        )
        latest = await orders_col().find_one({"_id": order_id})
        if (
            latest
            and latest.get("status") == "completed"
            and latest.get("account_details") == details
        ):
            await _finalize_fulfillment_reservation(service["_id"], plan_id, order_id)
        return "completed" if completed else "already_claimed"

    if delivery_mode == "shared":
        try:
            reservation, remaining_slots, reserved_now = await _claim_shared_stock(
                service["_id"], plan_id, order_id,
            )
        except FulfillmentReservationBusy:
            logger.warning("Shared inventory reservation is busy for order %s; retry queued", order_id)
            return "retry_pending"
        if reservation is None:
            refunded = await refund_order_to_wallet(order_id, "no shared credential slot free", expected_status="processing")
            if refunded:
                await _notify_order_refund(context, order, "No shared-account slot was available")
                await _notify_admins(context, f"⚠️ Order {order_id}: no free shared-credential slot, refunded {format_price(order['final_price'])}.")
            return "refunded"

        credential = reservation["credential"]
        shared_credential_id = reservation["shared_credential_id"]
        await record_stock_event(
            event_type="shared_slot_sold",
            quantity_delta=-1,
            balance_before=max(remaining_slots + 1, 0),
            balance_after=max(remaining_slots, 0),
            service_id=service["_id"],
            plan_id=plan_id,
            order_id=order_id,
            reason="Shared-account slot reserved for paid order.",
            idempotency_key=f"shared-sale:{order_id}",
        )
        if reserved_now:
            _queue_background(
                _maybe_alert_low_stock(context, service, plan, max(remaining_slots, 0), "shared credential slots"),
                f"low-stock-shared-{order_id}",
            )
        completed = await _complete_order(
            order_id, order, credential, duration, context,
            expected_status="processing",
            shared_credential_id=shared_credential_id,
            completion_extra=assisted_access_completion_fields(plan),
        )
        latest = await orders_col().find_one({"_id": order_id})
        if (
            latest
            and latest.get("status") == "completed"
            and latest.get("account_details") == credential
            and latest.get("shared_credential_id") == shared_credential_id
        ):
            await _finalize_fulfillment_reservation(service["_id"], plan_id, order_id)
        return "completed" if completed else "already_claimed"

    quantity = _order_quantity(order)
    if (plan and plan.get("stock") is not None
            and not (order.get("jio_collect_after_payment") is True and order.get("stock_reserved"))):
        try:
            reservation, remaining, reserved_now = await _claim_finite_manual_stock(
                service["_id"], plan_id, order_id, quantity,
            )
        except FulfillmentReservationBusy:
            logger.warning("Manual inventory reservation is busy for order %s; retry queued", order_id)
            return "retry_pending"
        if reservation is None:
            refunded = await refund_order_to_wallet(order_id, "manual stock was empty", expected_status="pending")
            if refunded:
                await _notify_order_refund(context, order, "Manual-delivery stock was unavailable")
                await _notify_admins(context, f"⚠️ Order {order_id}: manual stock was empty, refunded {format_price(order['final_price'])}.")
            return "refunded"
        await record_stock_event(
            event_type="stock_sold",
            quantity_delta=-quantity,
            balance_before=max(remaining + quantity, 0),
            balance_after=max(remaining, 0),
            service_id=service["_id"],
            plan_id=plan_id,
            order_id=order_id,
            reason="Finite manual stock reserved for paid order.",
            idempotency_key=f"manual-sale:{order_id}",
        )
        if reserved_now:
            _queue_background(
                _maybe_alert_low_stock(context, service, plan, max(remaining, 0), "manual stock"),
                f"low-stock-manual-{order_id}",
            )

    # Mirror the service-side reservation on the order only after the finite
    # stock decrement is durable.  Unlimited manual plans use the same order
    # flag but need no service-side claim.
    claimed = await orders_col().find_one_and_update(
        {
            "_id": order_id,
            "status": "pending",
            "$or": [{"stock_reserved": False}, {"stock_reserved": {"$exists": False}}],
        },
        {"$set": {"stock_reserved": True, "fulfillment_started_at": datetime.now(timezone.utc)}},
        return_document=ReturnDocument.BEFORE,
    )
    if claimed is None:
        latest = await orders_col().find_one({"_id": order_id})
        if latest and latest.get("stock_reserved") and plan and plan.get("stock") is not None:
            await _finalize_fulfillment_reservation(service["_id"], plan_id, order_id)
        elif (
            latest
            and latest.get("status") != "pending"
            and plan
            and plan.get("stock") is not None
        ):
            released, restored_balance = await _release_finite_manual_reservation(
                service["_id"], plan_id, order_id,
            )
            if released:
                await record_stock_event(
                    event_type="stock_returned",
                    quantity_delta=quantity,
                    balance_before=max(restored_balance - quantity, 0),
                    balance_after=max(restored_balance, 0),
                    service_id=service["_id"],
                    plan_id=plan_id,
                    order_id=order_id,
                    reason="Manual stock reservation released after order state changed.",
                    idempotency_key=f"manual-return:{order_id}",
                )
        if not (latest and latest.get("status") == "pending"
                and latest.get("stock_reserved") and latest.get("jio_collect_after_payment") is True):
            return "manual_already_reserved"
    order = claimed if claimed is not None else latest
    order["stock_reserved"] = True
    if plan and plan.get("stock") is not None:
        await _finalize_fulfillment_reservation(service["_id"], plan_id, order_id)

    from handlers.jio_paid_details import request_paid_mobile
    if await request_paid_mobile(order, context):
        return "awaiting_customer_details"

    # A configured Jio plan remains a normal manual plan for stock/accounting
    # purposes. Only after that durable reservation succeeds do we hand the
    # paid order to the encrypted local-device queue. Any unsafe condition
    # returns False and falls through to the existing manual support flow.
    if plan:
        from handlers.jio_automation import queue_jio_automation

        if await queue_jio_automation(order, service, plan, context):
            return "jio_automation"

    await notify_manual_order_staff(context, order)
    return "manual"


async def _fulfill_youtube_family_link(order: dict, service: dict, plan: dict,
                                       duration: str,
                                       context: ContextTypes.DEFAULT_TYPE) -> str:
    """Deliver one manually generated Google Family link exactly once."""
    from utils.youtube_family import (
        YouTubeFamilyError,
        customer_delivery_text,
        customer_link_keyboard,
        duration_months,
        mark_customer_notified,
        normalize_gmail,
        reserve_link,
    )

    order_id = str(order["_id"])
    claimed = await orders_col().find_one_and_update(
        {"_id": order_id, "status": "pending"},
        {"$set": {
            "status": "processing",
            "fulfillment_mode": "youtube_family",
            "fulfillment_duration": duration,
            "fulfillment_started_at": datetime.now(timezone.utc),
        }},
        return_document=ReturnDocument.AFTER,
    )
    if claimed is None:
        claimed = await orders_col().find_one({"_id": order_id})
        if not claimed or claimed.get("status") not in {"processing", "completed"}:
            return "already_claimed"
        if claimed.get("status") == "completed":
            return "completed"
    order = claimed

    try:
        gmail = normalize_gmail(order.get("buyer_info") or "")
    except YouTubeFamilyError:
        await orders_col().update_one(
            {"_id": order_id, "status": "processing"},
            {"$set": {
                "status": "pending",
                "admin_note": "YouTube Family delivery needs a valid customer Gmail.",
            }, "$unset": {"fulfillment_started_at": ""}},
        )
        await _notify_admins(
            context,
            f"⚠️ YouTube Family order {order_id} has no valid Gmail. Open the order and correct it before delivery.",
        )
        return "manual"

    total_months = duration_months(duration)
    subscription_doc = new_youtube_family_subscription(
        order_id=order_id,
        user_id=order["user_id"],
        service_id=str(service["_id"]),
        plan_id=str(plan["plan_id"]),
        gmail=gmail,
        total_months=total_months,
    )
    await youtube_family_subscriptions_col().update_one(
        {"_id": subscription_doc["_id"]},
        {"$setOnInsert": subscription_doc},
        upsert=True,
    )
    assignment_key = f"{subscription_doc['_id']}:cycle:1"
    link = await reserve_link(
        assignment_key=assignment_key,
        order_id=order_id,
        user_id=order["user_id"],
        gmail=gmail,
        subscription_id=subscription_doc["_id"],
        cycle_number=1,
        total_months=total_months,
    )
    if link is None:
        refunded = await refund_order_to_wallet(
            order_id,
            "YouTube Family invitation stock was unavailable",
            expected_status="processing",
        )
        if refunded:
            await youtube_family_subscriptions_col().update_one(
                {"_id": subscription_doc["_id"]},
                {"$set": {
                    "state": "refunded",
                    "updated_at": datetime.now(timezone.utc),
                }},
            )
            await _notify_order_refund(
                context, order, "No valid YouTube Family invitation link was available",
            )
            await _notify_admins(
                context,
                f"⚠️ YouTube Family order {order_id} had no valid link stock and was refunded to wallet.",
            )
        return "refunded" if refunded else "already_claimed"

    delivery_text = customer_delivery_text(link, service_name=order["service_name"])
    completed = await _complete_order(
        order_id,
        order,
        str(link["url"]),
        duration,
        context,
        expected_status="processing",
        completion_extra={
            "youtube_family_subscription_id": subscription_doc["_id"],
            "youtube_family_link_id": link["_id"],
            "youtube_family_gmail": gmail,
            "youtube_family_state": "awaiting_acceptance",
        },
        delivery_body=delivery_text,
        delivery_parse_mode=None,
    )
    latest = await orders_col().find_one({"_id": order_id})
    if not completed and (latest or {}).get("status") != "completed":
        return "retry_pending"

    now = datetime.now(timezone.utc)
    await youtube_family_subscriptions_col().update_one(
        {"_id": subscription_doc["_id"]},
        {"$set": {
            "active_link_id": link["_id"],
            "active_manager_id": link["manager_id"],
            "last_assignment_key": assignment_key,
            "updated_at": now,
        }},
    )
    prompt_sent = await notify_user_message(
        context,
        order["user_id"],
        "After accepting, tap I Joined. If Google blocks your join, tap Can't Join / Change Email "
        "before the deadline. An admin will check the official Family member list.",
        parse_mode=None,
        reply_markup=customer_link_keyboard(link["_id"]),
        **order_route(order),
    )
    if prompt_sent:
        await mark_customer_notified(link["_id"])
    return "completed"


async def _credit_referral_reward(referrer_id: int, order_amount: float, referred_user_id: int,
                                   order_id: str, service_name: str,
                                   context: ContextTypes.DEFAULT_TYPE):
    """Credits the referrer's wallet when their referred friend's FIRST order
    completes. Only ever called once per referred user (guarded by is_first_order in
    _complete_order), so a referrer can't be paid twice for the same friend.

    The reward is always the fixed cash amount shown in Referral Settings.
    Historical gift-campaign effects remain on old orders so a later refund
    can still reverse those old credits correctly.
    """
    settings = await get_settings()
    if not settings.get("referral_first_order_bonus_enabled", True):
        return None
    reward_amount = settings.get("referral_reward_amount", 0.0)
    try:
        reward_amount = round(parse_finite_float(reward_amount, minimum=0), 2)
    except (TypeError, ValueError, OverflowError):
        logger.error("Invalid first-order referral reward in settings; skipping credit.")
        return None
    if reward_amount <= 0:
        return None
    reward_label = format_price(reward_amount)

    credit_key = f"referral_reward:{referred_user_id}:{order_id}"
    try:
        wallet, applied_now = await credit_wallet_once(
            referrer_id,
            reward_amount,
            credit_key,
            "referral_reward",
            order_id,
        )
    except WalletCreditError as exc:
        logger.exception("Could not safely credit first-order referral reward for %s", order_id)
        if exc.code == "ledger_pending":
            raise
        return None
    if applied_now:
        await notify_user_message(
            context,
            referrer_id,
            "🎁 First Referral Purchase!\n\n"
            f"Purchased: {service_name}\n"
            f"Order total: {format_price(order_amount)}\n"
            f"First-purchase reward: {reward_label}\n"
            f"Added to your wallet: {format_price(reward_amount)}\n"
            f"Wallet balance: {format_price(wallet.get('wallet_balance', 0.0))}",
            parse_mode=None,
        )
    return {
        "kind": "reward", "referrer_id": referrer_id,
        "amount": reward_amount, "credit_key": credit_key,
        "campaign_id": None,
    }


async def _credit_referral_commission(referrer_id: int, order_amount: float, referred_user_id: int,
                                       order_id: str, service_name: str,
                                       context: ContextTypes.DEFAULT_TYPE):
    """Lifetime % commission — unlike _credit_referral_reward (one-off, first
    order only), this fires on EVERY completed order a referred user ever
    makes, for as long as they keep buying. settings['referral_commission_pct']
    controls the rate (0 = disabled)."""
    settings = await get_settings()
    try:
        pct = parse_finite_float(settings.get("referral_commission_pct", 0.0), minimum=0, maximum=100)
    except (TypeError, ValueError, OverflowError):
        logger.error("Invalid referral commission percentage in settings; skipping credit.")
        return
    if pct <= 0:
        return None

    commission = round(order_amount * pct / 100, 2)
    if commission <= 0:
        return None

    # A Railway restart can replay an order that was credited by the legacy
    # shopping-wallet implementation immediately before this feature was
    # deployed. If the balance changed but its transaction insert was the
    # interrupted step, finish that old ledger instead of paying a second time.
    legacy_key = f"referral_commission:{order_id}"
    referrer = await users_col().find_one({"user_id": referrer_id}) or {}
    if legacy_key in referrer.get("wallet_credit_keys", []):
        await credit_wallet_once(
            referrer_id, commission, legacy_key, "referral_commission", order_id,
        )
        return {
            "kind": "commission", "referrer_id": referrer_id,
            "amount": commission, "credit_key": legacy_key,
            "legacy_wallet_credit": True,
        }

    # A complete old ledger is the other normal migration case. Never credit
    # that same order again into referral_balance.
    legacy = await transactions_col().find_one({
        "idempotency_key": legacy_key,
        "type": "credit",
    })
    if legacy:
        return {
            "kind": "commission", "referrer_id": referrer_id,
            "amount": round(float(legacy.get("amount", commission)), 2),
            "credit_key": legacy_key,
            "legacy_wallet_credit": True,
        }

    try:
        referral_account, applied_now = await credit_referral_commission_once(
            referrer_id,
            commission,
            order_id,
            referred_user_id,
            order_amount,
            pct,
            service_name,
        )
    except ReferralBalanceError as exc:
        logger.exception("Could not safely credit referral commission for %s", order_id)
        if exc.code == "ledger_pending":
            raise
        return None
    if applied_now:
        await notify_user_message(
            context,
            referrer_id,
            "💰 Lifetime Referral Commission!\n\n"
            f"Your referral purchased: {service_name}\n"
            f"Order total: {format_price(order_amount)}\n"
            f"Commission rate: {pct:g}%\n"
            f"Added to referral earnings: {format_price(commission)}\n"
            f"Available to withdraw: {format_price(referral_account.get('referral_balance', 0.0))}",
            parse_mode=None,
        )
    return {
        "kind": "commission", "referrer_id": referrer_id,
        "amount": commission, "credit_key": f"referral_commission:{order_id}",
    }


async def _apply_order_referrals(buyer: dict | None, is_first_order: bool,
                                 order: dict, order_id: str,
                                 context: ContextTypes.DEFAULT_TYPE) -> list[dict]:
    """Apply independent referral credits concurrently and keep audit data."""
    if not buyer or not buyer.get("referred_by"):
        return []
    referrer_id = buyer["referred_by"]
    tasks = []
    if is_first_order:
        tasks.append(_credit_referral_reward(
            referrer_id, order["final_price"], order["user_id"], order_id,
            order["service_name"], context,
        ))
    tasks.append(_credit_referral_commission(
        referrer_id, order["final_price"], order["user_id"],
        order_id, order["service_name"], context,
    ))
    return [effect for effect in await asyncio.gather(*tasks) if effect]


async def _claim_first_completed_order(order: dict) -> bool:
    """Persist which paid order was this buyer's first, before counters move."""
    user_id = order["user_id"]
    order_id = order["_id"]
    claimed = await users_col().update_one(
        {
            "user_id": user_id,
            "order_count": 0,
            "$or": [
                {"first_completed_order_id": {"$exists": False}},
                {"first_completed_order_id": None},
            ],
        },
        {"$set": {"first_completed_order_id": order_id}},
    )
    if getattr(claimed, "matched_count", 0):
        return True
    buyer = await users_col().find_one({"user_id": user_id})
    return bool(buyer and buyer.get("first_completed_order_id") == order_id)


async def _apply_completed_order_side_effects(
    order: dict, context: ContextTypes.DEFAULT_TYPE,
) -> dict | None:
    """Apply counters and referral credits once, including after a restart."""
    order_id = order["_id"]
    amount = round(parse_finite_float(order.get("final_price", 0.0), minimum=0), 2)

    is_first_order = order.get("completion_is_first_order")
    if is_first_order is None:
        is_first_order = await _claim_first_completed_order(order)
        await orders_col().update_one(
            {"_id": order_id, "status": "completed"},
            {"$set": {"completion_is_first_order": is_first_order}},
        )

    buyer_before = await users_col().find_one_and_update(
        {
            "user_id": order["user_id"],
            "completed_order_stat_keys": {"$ne": order_id},
        },
        {
            "$inc": {"total_spent": amount, "order_count": 1},
            "$addToSet": {"completed_order_stat_keys": order_id},
            "$set": {"tag": "Buyer"},
        },
        return_document=ReturnDocument.BEFORE,
    )
    buyer = buyer_before or await users_col().find_one({"user_id": order["user_id"]})
    buyer_counted = bool(
        buyer_before is not None
        or (buyer and order_id in buyer.get("completed_order_stat_keys", []))
    )
    if buyer_counted:
        await sync_user_vip(order["user_id"], collection=users_col())

    service_result = await services_col().update_one(
        {"_id": order["service_id"], "completed_sale_keys": {"$ne": order_id}},
        {
            "$inc": {"total_sold": _order_quantity(order)},
            "$addToSet": {"completed_sale_keys": order_id},
        },
    )
    service = await services_col().find_one({"_id": order["service_id"]})
    service_counted = bool(
        getattr(service_result, "matched_count", 0)
        or (service and order_id in service.get("completed_sale_keys", []))
    )

    referral_effects = await _apply_order_referrals(
        buyer, bool(is_first_order), order, order_id, context,
    )
    merged: dict[str, dict] = {}
    for effect in [*(order.get("referral_effects") or []), *referral_effects]:
        key = effect.get("credit_key") or f"{effect.get('kind')}:{effect.get('referrer_id')}"
        merged[key] = effect

    await orders_col().update_one(
        {"_id": order_id, "status": "completed"},
        {"$set": {
            "buyer_stats_counted": buyer_counted,
            "service_sale_counted": service_counted,
            "referral_effects": list(merged.values()),
            "completion_side_effects_state": "complete",
            "completion_side_effects_completed_at": datetime.now(timezone.utc),
        }},
    )
    await users_col().update_one(
        {"user_id": order["user_id"]},
        {"$pull": {"completed_order_stat_keys": order_id}},
    )
    await services_col().update_one(
        {"_id": order["service_id"]},
        {"$pull": {"completed_sale_keys": order_id}},
    )
    await orders_col().update_one(
        {"_id": order_id, "completion_side_effects_state": "complete"},
        {"$set": {"completion_markers_cleaned_at": datetime.now(timezone.utc)}},
    )
    return buyer


async def recover_completed_order_side_effects(
    context: ContextTypes.DEFAULT_TYPE, limit: int = 1000,
) -> list[str]:
    """Finish only new-build completions explicitly left in processing state."""
    pending = await orders_col().find({
        "status": "completed", "completion_side_effects_state": "processing",
    }).to_list(length=limit)
    recovered: list[str] = []
    for order in pending:
        try:
            await _apply_completed_order_side_effects(order, context)
        except Exception:
            logger.exception("Could not recover completion side effects for %s", order.get("_id"))
            continue
        recovered.append(order["_id"])
    return recovered


async def cleanup_completed_operation_markers(limit: int = 250) -> int:
    """Drain transient crash markers after their order receipts are final."""
    cleaned = 0
    completed = await orders_col().find({
        "status": "completed",
        "completion_side_effects_state": "complete",
        "completion_markers_cleaned_at": None,
    }).to_list(length=limit)
    for order in completed:
        order_id = order["_id"]
        await users_col().update_one(
            {"user_id": order["user_id"]},
            {"$pull": {"completed_order_stat_keys": order_id}},
        )
        await services_col().update_one(
            {"_id": order.get("service_id")},
            {"$pull": {"completed_sale_keys": order_id}},
        )
        await orders_col().update_one(
            {"_id": order_id, "completion_side_effects_state": "complete"},
            {"$set": {"completion_markers_cleaned_at": datetime.now(timezone.utc)}},
        )
        cleaned += 1

    refunded = await orders_col().find({
        "status": "refunded",
        "refund_side_effects_complete": True,
        "refund_markers_cleaned_at": None,
    }).to_list(length=limit)
    for order in refunded:
        order_id = order["_id"]
        await users_col().update_one(
            {"user_id": order["user_id"]},
            {"$pull": {"order_refund_stat_keys": order_id}},
        )
        await services_col().update_one(
            {"_id": order.get("service_id")},
            {"$pull": {
                "sale_refund_keys": order_id,
                "stock_restore_keys": f"refund:{order_id}",
            }},
        )
        for effect in order.get("referral_effects", []):
            if effect.get("campaign_id"):
                await gift_campaigns_col().update_one(
                    {"_id": effect["campaign_id"]},
                    {"$pull": {"refund_keys": order_id}},
                )
        await orders_col().update_one(
            {"_id": order_id, "refund_side_effects_complete": True},
            {"$set": {"refund_markers_cleaned_at": datetime.now(timezone.utc)}},
        )
        cleaned += 1
    return cleaned


async def complete_noncredential_order(order_id: str, context: ContextTypes.DEFAULT_TYPE,
                                       *, expected_status: str = "pending") -> bool:
    """Complete a paid service order that has no account credentials/expiry.

    QR scan work is still a real purchase, so it must update buyer totals,
    referral rewards/commission, and the private sales channel just like an
    OTT delivery.  It deliberately does not fabricate credentials or an
    expiry date.  The order status transition is the exactly-once claim.
    """
    completed_at = datetime.now(timezone.utc)
    order = await orders_col().find_one_and_update(
        {"_id": order_id, "status": expected_status},
        {"$set": {
            "status": "completed",
            "delivery_confirmed": True,
            "confirmed_at": completed_at,
            "completed_at": completed_at,
            "completion_side_effects_state": "processing",
        }},
        return_document=ReturnDocument.BEFORE,
    )
    if order is None:
        return False

    try:
        buyer = await _apply_completed_order_side_effects(order, context)
    except Exception:
        logger.exception("Completion side effects for %s are queued for startup recovery", order_id)
        buyer = await users_col().find_one({"user_id": order["user_id"]})

    order["completed_at"] = completed_at
    await _post_purchase_to_channel(context, order, buyer)
    return True


def _delivery_details_block(service: dict | None, order: dict, account_details: str,
                            delivery_body: str | None = None) -> str:
    if delivery_body is not None:
        # Manual saved/custom delivery explicitly supplies its complete body.
        # It must remain literal and must not pass through a service template.
        return delivery_body
    template = service.get("delivery_template") if service else None
    if order.get("fulfillment_mode") == "jio_stb":
        from utils.jio_delivery import compose_jio_delivery_details

        return compose_jio_delivery_details(template, account_details)
    if template:
        # Automatic/shared/Telegram fulfillment still needs the existing
        # credential injection. Removing this would consume inventory without
        # exposing the assigned credential to the buyer.
        if "{account}" in template:
            return template.replace("{account}", account_details)
        # Protect legacy/misconfigured automatic templates too: keep their
        # text intact and append the claimed credential instead of silently
        # completing an order whose buyer never receives the inventory item.
        return f"{template}\n\n📄 Details:\n{account_details}"
    return account_details


def _delivery_details_from_snapshot(order: dict) -> str:
    """Render delivery from fields frozen when the order completed."""
    snapshot_service = {"delivery_template": order.get("delivery_template")}
    return _delivery_details_block(
        snapshot_service,
        order,
        str(order.get("account_details") or ""),
        order.get("delivery_body_snapshot"),
    )


def _delivery_retry_markup(order: dict):
    buttons = []
    if order.get("telegram_account_id") and not order.get("telegram_buyer_access_closed"):
        ids = order.get("telegram_account_ids") or []
        if len(ids) > 1:
            step = int(order.get("telegram_otp_step") or 0)
            revealed = int(order.get("telegram_revealed_index") or 0)
            otp_data = f"tg_order_otp:{order['_id']}:{min(max(step, 0), max(revealed, 0), len(ids) - 1)}"
        else:
            otp_data = f"tg_order_otp:{order['_id']}"
        buttons.append(make_button(
            "🔐 Get Telegram OTP", otp_data, style="success",
        ))
    if assisted_access_can_request(order):
        buttons.append(make_button(
            assisted_access_button_text(order),
            f"assisted_access_request:{order['_id']}",
            style="success",
        ))
    if order.get("warranty_proof_enabled"):
        buttons.append(make_button(
            "🛡 Submit Warranty Proof", f"wproof_submit:{order['_id']}", style="primary",
        ))
    buttons.append(make_button(
        "⭐ Rate This Order", f"rate_prompt:{order['_id']}", style="primary",
    ))
    return grid_kb(buttons, columns=1)


async def _mark_delivery_needs_admin(
    order: dict, context: ContextTypes.DEFAULT_TYPE,
) -> None:
    if order.get("delivery_notification_admin_alerted_at"):
        return
    delivered = await _notify_admins(
        context,
        f"⚠️ Order {order['_id']} was completed safely, but Telegram could not "
        "deliver the buyer notification after repeated retries. Open the order "
        "and contact the buyer manually.",
    )
    if delivered:
        await orders_col().update_one(
            {
                "_id": order["_id"],
                "delivery_notification_state": "needs_admin",
                "delivery_notification_admin_alerted_at": None,
            },
            {"$set": {"delivery_notification_admin_alerted_at": datetime.now(timezone.utc)}},
        )


async def _send_completed_order_delivery(
    order: dict, context: ContextTypes.DEFAULT_TYPE,
) -> bool:
    """Attempt one leased delivery and persist retry/phase state."""
    now = datetime.now(timezone.utc)
    attempts = max(0, int(order.get("delivery_notification_attempts", 0) or 0)) + 1
    phase = str(order.get("delivery_notification_phase") or "message")
    lock_until = order.get("delivery_notification_locked_until")
    try:
        delivered, next_phase = await notify_order_delivered(
            context,
            order["user_id"],
            _delivery_details_from_snapshot(order),
            format_datetime_local(order.get("expiry_date"), "%d %b %Y")
            if order.get("expiry_date") else None,
            reply_markup=_delivery_retry_markup(order),
            parse_mode=order.get("delivery_parse_mode_snapshot", "Markdown"),
            order_id=str(order["_id"]),
            product_name=order.get("service_name"),
            quantity=_order_quantity(order),
            amount_text=format_price(order.get("final_price", 0)),
            telegram_login_pending=bool(
                order.get("telegram_account_id") and not order.get("telegram_delivery_completed_at")
            ),
            resume_phase=phase,
            return_phase=True,
            **order_route(order),
            **({"activation_mobile": order_mobile(order)} if is_fiber_order(order) else {}),
        )
    except Exception:
        logger.warning("Could not DM buyer %s for order %s", order.get("user_id"), order.get("_id"), exc_info=True)
        delivered, next_phase = False, phase

    claim_filter = {"_id": order["_id"], "status": "completed"}
    if lock_until is not None:
        claim_filter["delivery_notification_locked_until"] = lock_until
    if delivered:
        await orders_col().update_one(
            claim_filter,
            {
                "$set": {
                    "delivery_notification_state": "sent",
                    "delivery_notification_phase": "sent",
                    "delivery_notification_attempts": attempts,
                    "delivery_notification_sent": True,
                    "delivery_notification_sent_at": now,
                    "delivery_notification_checked_at": now,
                },
                "$unset": {
                    "delivery_notification_locked_until": "",
                    "delivery_notification_next_attempt_at": "",
                    "delivery_notification_last_error": "",
                },
            },
        )
        return True

    if attempts >= 5:
        state = "needs_admin"
        next_attempt = None
    else:
        state = "retry"
        next_attempt = now + timedelta(seconds=min(3600, 30 * (2 ** (attempts - 1))))
    update: dict = {
        "$set": {
            "delivery_notification_state": state,
            "delivery_notification_phase": next_phase,
            "delivery_notification_attempts": attempts,
            "delivery_notification_sent": False,
            "delivery_notification_checked_at": now,
            "delivery_notification_last_error": "Telegram delivery was not accepted",
        },
        "$unset": {"delivery_notification_locked_until": ""},
    }
    if next_attempt is None:
        update["$unset"]["delivery_notification_next_attempt_at"] = ""
    else:
        update["$set"]["delivery_notification_next_attempt_at"] = next_attempt
    await orders_col().update_one(claim_filter, update)
    if state == "needs_admin":
        order = {**order, "delivery_notification_state": state}
        await _mark_delivery_needs_admin(order, context)
    return False


async def recover_order_delivery_notifications(
    context: ContextTypes.DEFAULT_TYPE, limit: int = 50,
) -> int:
    """Retry a bounded batch of completed buyer deliveries after failures/restarts."""
    now = datetime.now(timezone.utc)
    candidates = await orders_col().find({
        "status": "completed",
        "$or": [
            {
                "delivery_notification_state": {"$in": ["pending", "retry"]},
                "$or": [
                    {"delivery_notification_next_attempt_at": {"$exists": False}},
                    {"delivery_notification_next_attempt_at": {"$lte": now}},
                ],
            },
            {
                "delivery_notification_state": "sending",
                "delivery_notification_locked_until": {"$lte": now},
            },
        ],
    }).sort("completed_at", 1).to_list(length=limit)
    delivered = 0
    for candidate in candidates:
        lock_until = datetime.now(timezone.utc) + timedelta(minutes=2)
        claimed = await orders_col().find_one_and_update(
            {
                "_id": candidate["_id"],
                "status": "completed",
                "delivery_notification_state": candidate.get("delivery_notification_state"),
                "$or": [
                    {"delivery_notification_locked_until": {"$exists": False}},
                    {"delivery_notification_locked_until": None},
                    {"delivery_notification_locked_until": {"$lte": now}},
                ],
            },
            {"$set": {
                "delivery_notification_state": "sending",
                "delivery_notification_locked_until": lock_until,
            }},
            return_document=ReturnDocument.AFTER,
        )
        if claimed and await _send_completed_order_delivery(claimed, context):
            delivered += 1

    alerts = await orders_col().find({
        "status": "completed",
        "delivery_notification_state": "needs_admin",
        "delivery_notification_admin_alerted_at": None,
    }).to_list(length=limit)
    for order in alerts:
        await _mark_delivery_needs_admin(order, context)
    return delivered


async def _complete_order(order_id: str, order: dict, account_details: str, duration: str,
                           context: ContextTypes.DEFAULT_TYPE,
                           expected_status: str = "pending",
                           shared_credential_id: str | None = None,
                           completion_extra: dict | None = None,
                           actor_admin_id: int | None = None,
                           delivery_body: str | None = None,
                           delivery_parse_mode: str | None = "Markdown") -> bool:
    # Freeze the delivery template before the completion transition.  Service
    # lookup failure must never strand a paid order or leave ``service``
    # unbound; raw account details remain a safe retryable fallback.
    service = None
    try:
        service = await services_col().find_one({"_id": order["service_id"]})
    except Exception:
        logger.warning("Could not load service snapshot for order %s", order_id, exc_info=True)

    permanent_delivery = bool((completion_extra or {}).get("telegram_account_permanent"))
    if permanent_delivery:
        expiry = None
    else:
        try:
            expiry = compute_expiry(duration)
        except ValueError:
            logger.error("Invalid duration %r on order %s — falling back to 30 days", duration, order_id)
            expiry = compute_expiry("30 Days")
            try:
                await _notify_admins(
                    context,
                    f"⚠️ Order {order_id} had an unrecognized duration (\"{duration}\") on its plan.\n"
                    f"Delivery went through with a 30-day fallback expiry — please fix the plan's duration format.",
                )
            except Exception:
                logger.warning("Could not notify admins about invalid duration on order %s", order_id)
    completed_at = datetime.now(timezone.utc)
    delivery_lock_until = completed_at + timedelta(minutes=2)
    completion_fields = {
        "status": "completed",
        "account_details": account_details,
        "delivery_duration": duration,
        "delivery_confirmed": True,
        "confirmed_at": completed_at,
        "completed_at": completed_at,
        "expiry_date": expiry,
        "completion_side_effects_state": "processing",
        "delivery_template": (service or {}).get("delivery_template"),
        "delivery_body_snapshot": delivery_body,
        "delivery_parse_mode_snapshot": delivery_parse_mode,
        "delivery_notification_state": "sending",
        "delivery_notification_phase": "message",
        "delivery_notification_attempts": 0,
        "delivery_notification_next_attempt_at": completed_at,
        "delivery_notification_locked_until": delivery_lock_until,
        "delivery_notification_admin_alerted_at": None,
        "warranty_proof_enabled": bool((service or {}).get("warranty_proof_enabled", False)),
    }
    # Assignment is not proof that a person completed the order. Keep the
    # actual successful actor for staff workload and later payout reporting.
    if actor_admin_id is not None:
        completion_fields["completed_by_admin_id"] = actor_admin_id
        completion_fields["staff_work_state"] = "completed"
        if service:
            try:
                from utils.staff_workflow import snapshot_completion_rate
                rate = await snapshot_completion_rate(actor_admin_id, service)
                if rate is not None:
                    completion_fields["staff_pay_rate_snapshot_inr"] = rate
                    completion_fields["staff_earning_pending"] = True
            except Exception:
                logger.exception("Could not snapshot staff pay for order %s; owner review required", order_id)
                completion_fields["staff_pay_snapshot_error"] = True
        elif actor_admin_id not in SUPER_ADMIN_IDS:
            completion_fields["staff_pay_snapshot_error"] = True
    plan = _find_plan(service or {}, order.get("plan_id"))
    prepaid_months = _prepaid_month_count(duration)
    if prepaid_months > 1 and plan:
        # Only plans using the verified Jio device workflow need a monthly
        # reactivation. The original order remains the one paid sale; later
        # cycles are explicitly ₹0 prepaid service actions.
        from handlers.jio_automation import plan_jio_automation_configured

        if plan_jio_automation_configured(plan, service):
            completion_fields.update({
                "monthly_activation_total": prepaid_months,
                "monthly_activation_completed": 1,
                "monthly_activation_started_at": completed_at,
                "monthly_activation_next_at": completed_at + timedelta(days=30),
                "monthly_activation_state": "scheduled",
                "monthly_activation_last_error": None,
            })
    if shared_credential_id:
        completion_fields["shared_credential_id"] = shared_credential_id
    if completion_extra:
        completion_fields.update(completion_extra)
    if is_fiber_order(order):
        completion_fields["fiber_paid_notice_pending"] = True

    claimed = await orders_col().find_one_and_update(
        {"_id": order_id, "status": expected_status},
        {"$set": completion_fields},
        return_document=ReturnDocument.BEFORE,
    )
    if claimed is None:
        return False
    order = {**claimed, **completion_fields}
    if actor_admin_id is not None:
        try:
            wait_started = claimed.get("staff_wait_started_at")
            if isinstance(wait_started, datetime):
                if wait_started.tzinfo is None:
                    wait_started = wait_started.replace(tzinfo=timezone.utc)
                paused_seconds = max(0, int((completed_at - wait_started).total_seconds()))
                await orders_col().update_one(
                    {"_id": order_id, "status": "completed", "staff_wait_started_at": claimed["staff_wait_started_at"]},
                    {"$inc": {"staff_wait_seconds": paused_seconds}, "$unset": {"staff_wait_started_at": ""}},
                )
        except Exception:
            logger.exception("Could not finalize staff wait clock for order %s", order_id)
        try:
            from utils.staff_workflow import record_order_event_once, reconcile_staff_earning
            await record_order_event_once(order_id, "completed", "completed", actor_admin_id, at=completed_at)
            if order.get("staff_earning_pending"):
                await reconcile_staff_earning(order)
        except Exception:
            logger.exception("Staff completion audit/earning deferred for order %s", order_id)
    try:
        buyer = await _apply_completed_order_side_effects(order, context)
    except Exception:
        logger.exception("Completion side effects for %s are queued for startup recovery", order_id)
        buyer = await users_col().find_one({"user_id": order["user_id"]})

    await _send_completed_order_delivery(order, context)

    notifications = [
        _post_purchase_to_channel(context, order, buyer, service=service),
        notify_order_status_staff(context, order, "completed", actor_admin_id),
    ]

    _queue_background(
        asyncio.gather(*notifications),
        f"completion-notifications-{order_id}",
    )
    return True


def _build_purchase_channel_text(order: dict, buyer: dict | None,
                                 plan_name: str | None = None, *,
                                 include_identity: bool = True) -> str:
    """Build the private review-channel purchase audit message."""
    full_name = (buyer or {}).get("full_name") or "Unknown"
    username = (buyer or {}).get("username") or ""
    payment_method = order.get("payment_method") or "Not recorded"
    completed_at = order.get("completed_at") or datetime.now(timezone.utc)
    identity_lines = review_identity_html(
        order["user_id"], full_name, username, private=include_identity,
    ).splitlines()

    lines = [
        "🛒 <b>New Purchase</b>",
        "",
        *identity_lines,
        f"🧾 Order ID: <code>{html.escape(str(order['_id']))}</code>",
        f"🛍 Service: <b>{html.escape(str(order.get('service_name') or 'Unknown'))}</b>",
        f"📦 Plan: {html.escape(str(plan_name or order.get('plan_id') or 'Not recorded'))}",
        f"🔢 Quantity: {_order_quantity(order)}",
        f"💳 Payment: {html.escape(str(payment_method))}",
        f"💰 Paid: <b>{html.escape(format_price(order.get('final_price', 0)))}</b>",
    ]
    original = order.get("original_price")
    discount = order.get("discount")
    if original is not None and original != order.get("final_price"):
        lines.append(f"🏷 Original: {html.escape(format_price(original))}")
    if discount:
        lines.append(f"🎉 Discount: {html.escape(format_price(discount))}")
    if order.get("coupon_code"):
        lines.append(f"🎟 Coupon: <code>{html.escape(str(order['coupon_code']))}</code>")
    lines.append(f"🕒 Completed: {html.escape(format_datetime_local(completed_at, '%d %b %Y, %I:%M %p'))}")
    return "\n".join(lines)


async def _post_purchase_to_channel(context: ContextTypes.DEFAULT_TYPE, order: dict,
                                    buyer: dict | None, service: dict | None = None) -> None:
    """Post a purchase update without exposing a full customer chat ID.

    Account credentials and buyer-entered delivery info are never included.
    Public channels omit the buyer's name and username too.
    """
    try:
        settings = await get_settings()
        channel_id = settings.get("review_channel_id")
        if not channel_id:
            return

        if service is None:
            service = await services_col().find_one({"_id": order.get("service_id")})
        plan = next(
            (item for item in (service or {}).get("plans", []) if item.get("plan_id") == order.get("plan_id")),
            None,
        )
        include_identity = await review_channel_is_private(context.bot, channel_id)
        text = _build_purchase_channel_text(
            order,
            buyer,
            (plan or {}).get("name"),
            include_identity=include_identity,
        )
        await context.bot.send_message(
            chat_id=channel_id, text=text, parse_mode="HTML",
            reply_markup=await bot_offer_markup(context.bot, order),
        )
    except Exception:
        # A promotional channel post is never allowed to turn a successfully
        # delivered order into a handler failure.
        logger.warning("Could not post purchase update to the review channel", exc_info=True)


async def complete_manual_order(order_id: str, account_details: str, plan_duration: str,
                                 context: ContextTypes.DEFAULT_TYPE,
                                 admin_id: int | None = None,
                                 delivery_body: str | None = None):
    """Complete a manual order with an explicit saved or custom delivery body."""
    order = await orders_col().find_one({"_id": order_id})
    if order is None:
        return False
    if order.get("jio_collect_after_payment") is True:
        from handlers.jio_paid_details import payment_proven
        if not payment_proven(order) or order.get("jio_details_state") != "provided":
            # Forum/manual entry points must respect the same paid-mobile
            # fence as the admin button. A saved template is not activation.
            return False
    completed = await _complete_order(
        order_id, order, account_details, plan_duration, context,
        expected_status="pending", actor_admin_id=admin_id,
        delivery_body=delivery_body, delivery_parse_mode=None if delivery_body is not None else "Markdown",
    )
    if completed:
        try:
            from support.order_service import sync_manual_order_status

            await sync_manual_order_status(context.bot, order_id)
        except Exception:
            logger.exception("Could not sync completed order %s to its support topic", order_id)
    return completed


async def complete_automated_manual_order(
    order_id: str,
    account_details: str,
    plan_duration: str,
    context: ContextTypes.DEFAULT_TYPE,
) -> bool:
    """Complete a Jio worker order that was claimed into processing.

    This deliberately uses the same delivery/accounting path as an admin
    completion, with only the expected source status changed. Replays are safe:
    once completed, the atomic status filter refuses a second completion.
    """
    order = await orders_col().find_one({"_id": order_id})
    if order is None:
        return False
    registered = re.search(r"^Registered mobile: ([6-9][0-9]{9})$", account_details, re.MULTILINE)
    completed = await _complete_order(
        order_id,
        order,
        account_details,
        plan_duration,
        context,
        expected_status="processing",
        delivery_parse_mode=None,
        completion_extra={"jio_activated_mobile": registered.group(1)} if registered else None,
    )
    if completed:
        try:
            from support.order_service import sync_manual_order_status

            await sync_manual_order_status(context.bot, order_id)
        except Exception:
            logger.exception("Could not sync automated order %s to its support topic", order_id)
    return completed
