"""Payment-first mobile collection for configured Fiber plans, not other stock."""
from __future__ import annotations

import logging
import re
import uuid
from datetime import datetime, timedelta, timezone

from pymongo import ReturnDocument

from database.connection import orders_col, services_col
from handlers.jio_automation import normalize_indian_mobile, plan_jio_automation_configured, target_app_for_plan
from utils.helpers import find_available_plan, format_price
from utils.keyboards import grid_kb, make_button
from utils.notifications import notify_jio_order_queued, remember_order_processing_message
from utils.jio_customer_controls import CUSTOMER_INPUT_BUDGET_SECONDS

logger = logging.getLogger(__name__)


def postpayment_fields(plan: dict, service: dict, *, origin_order_id=None) -> dict:
    if not plan_jio_automation_configured(plan, service):
        return {}
    return {"jio_collect_after_payment": True, "jio_details_state": "awaiting_mobile",
            "jio_renewal_origin_order_id": origin_order_id,
            "jio_details_resume_pending": True,
            "jio_target_app": target_app_for_plan(plan, service),
            "fulfillment_duration": plan.get("duration") or service.get("duration") or "1 Month"}


def paid_mobile_pending(order: dict) -> bool:
    return bool(order.get("jio_collect_after_payment") is True
                and order.get("status") == "pending"
                and order.get("jio_details_state") == "awaiting_mobile")


def payment_proven(order: dict) -> bool:
    actor = order.get('payment_verified_by_admin_id')
    return bool(isinstance(order.get("paid_at"), datetime)
                or order.get("wallet_charge_state") == "activated"
                or (isinstance(actor, int) and not isinstance(actor, bool) and 0 < actor <= 2**63 - 1))


def mobile_prompt(order: dict) -> str:
    return (
        "✅ Payment received — Mobile number needed\n\n"
        f"🧾 Order ID: {order['_id']}\n"
        f"📦 Product: {order.get('service_name') or 'Jio Fiber activation'}\n"
        f"💰 Paid: {format_price(order.get('final_price', 0))}\n\n"
        "Send the 10-digit Indian mobile number for this paid order.\n"
        "You have 15 minutes of customer input time for the number and Jio OTP; device queue wait is excluded.\n"
        "You will not be charged again. Jio setup starts only after the number is saved."
    )


def mobile_deadline(order: dict) -> datetime | None:
    value = order.get("jio_customer_deadline_at")
    if not isinstance(value, datetime):
        started = order.get("jio_details_prompted_at")
        value = started + timedelta(seconds=CUSTOMER_INPUT_BUDGET_SECONDS) if isinstance(started, datetime) else None
    return value.replace(tzinfo=value.tzinfo or timezone.utc) if isinstance(value, datetime) else None


async def expire_mobile_wait(order: dict, context, now: datetime) -> bool:
    deadline = mobile_deadline(order)
    if not paid_mobile_pending(order) or not payment_proven(order) or not deadline or deadline > now:
        return False
    result = await orders_col().update_one(
        {"_id": order["_id"], "user_id": order["user_id"], "status": "pending",
         "jio_details_state": "awaiting_mobile", "jio_automation_job_id": None,
         "jio_customer_deadline_at": order.get("jio_customer_deadline_at"),
         "jio_details_prompted_at": order.get("jio_details_prompted_at")},
        {"$set": {"jio_details_state": "manual_review", "jio_automation_state": "manual_review",
                  "fulfillment_mode": "manual", "jio_details_resume_pending": False,
                  "fiber_paid_notice_pending": True,
                  "jio_automation_fallback_reason": "The 15-minute customer input deadline ended before a number was saved."}})
    if result.matched_count:
        from utils.delivery import notify_manual_order_staff, refresh_fiber_paid_notice, _queue_background
        latest = {**order, "jio_details_state": "manual_review", "jio_automation_state": "manual_review"}
        _queue_background(refresh_fiber_paid_notice(context, order["_id"]), f"fiber-mobile-timeout-{order['_id']}")
        await notify_manual_order_staff(context, latest)
        try:
            from storefronts.transport import customer_bot
            async with customer_bot(context, order["user_id"], order) as bot:
                await bot.send_message(chat_id=order["user_id"], text=(
                    f"⏳ Customer input time ended\n\nOrder: {order['_id']}\n"
                    "Your paid order is safe and has moved to owner review. Do not pay again. No OTP was requested."))
        except Exception:
            logger.warning("Customer deadline notice pending for order %s", order["_id"])
    return True


async def request_paid_mobile(order: dict, context, *, force=False) -> bool:
    """Return true to defer fulfillment; never touch inventory/device/payment."""
    if order.get("jio_collect_after_payment") and order.get("jio_details_state") == "manual_review":
        return True
    if not paid_mobile_pending(order):
        return False
    if not payment_proven(order):
        # A pending payment/screenshot is not enough to start paid fulfillment.
        return True
    if await expire_mobile_wait(order, context, datetime.now(timezone.utc)):
        return True
    # This function also runs from admin approval / scheduled payment jobs.
    # Never set their user_data to the customer's input state. A plain mobile
    # resumes the sole paid order, or the customer can select its order button.
    if order.get("jio_details_prompted_at") and not force:
        return True
    now = datetime.now(timezone.utc)
    lease = uuid.uuid4().hex
    selector = {"_id": order["_id"], "user_id": order["user_id"], "status": "pending",
                "jio_details_state": "awaiting_mobile",
                "$or": [{"jio_details_prompt_lock_until": {"$exists": False}},
                        {"jio_details_prompt_lock_until": {"$lte": now}}]}
    if not force:
        selector["jio_details_prompted_at"] = None
    claimed = await orders_col().find_one_and_update(
        selector, {"$set": {"jio_details_prompt_lock": lease,
                            "jio_details_prompt_lock_until": now + timedelta(seconds=30)}},
        return_document=ReturnDocument.AFTER,
    )
    if claimed is None:
        return True
    order = claimed  # Refresh the receipt anchor after the atomic prompt claim.
    controls = grid_kb([
        make_button("📱 Enter Mobile Number", f"jio_paid_mobile:{order['_id']}", style="primary"),
        make_button("📦 View Paid Order", f"my_order:{order['_id']}", style="primary"),
    ], columns=1)
    try:
        sent = await notify_jio_order_queued(context, order, mobile_prompt(order), reply_markup=controls)
        await remember_order_processing_message(
            order['_id'], order['user_id'], sent, orders_factory=orders_col,
        )
        await orders_col().update_one(
            {"_id": order["_id"], "user_id": order["user_id"], "status": "pending",
             "jio_details_state": "awaiting_mobile", "jio_details_prompt_lock": lease},
            {"$set": {"jio_details_prompted_at": datetime.now(timezone.utc),
                      "jio_customer_deadline_at": mobile_deadline(order) or datetime.now(timezone.utc) + timedelta(seconds=CUSTOMER_INPUT_BUDGET_SECONDS),
                      "jio_details_resume_pending": False}},
        )
    except Exception:
        logger.warning("Paid Jio mobile prompt pending for order %s", order.get("_id"))
    finally:
        try:
            await orders_col().update_one(
                {"_id": order["_id"], "jio_details_prompt_lock": lease},
                {"$unset": {"jio_details_prompt_lock": "", "jio_details_prompt_lock_until": ""}},
            )
        except Exception:
            logger.warning("Paid mobile prompt lease will expire for order %s", order["_id"])
    return True


async def paid_mobile_callback(update, context):
    query = update.callback_query
    order_id = query.data.split(":", 1)[1]
    order = await orders_col().find_one({"_id": order_id, "user_id": query.from_user.id})
    if not order or not paid_mobile_pending(order) or not payment_proven(order):
        await query.answer("This paid order is not waiting for a mobile number.", show_alert=True)
        return
    await query.answer()
    context.user_data["awaiting"] = f"jio_paid_mobile:{order_id}"
    await request_paid_mobile(order, context, force=True)


async def _implicit_mobile_is_ambiguous(selector: dict, candidate: dict) -> bool:
    """An unrelated active/newer paid order makes plain-number intent unknown."""
    scope = {key: value for key, value in selector.items() if key not in {'status', 'jio_details_state'}}
    latest = await orders_col().find(scope).sort([('created_at', -1), ('_id', -1)]).limit(1).to_list(length=1)
    if latest and latest[0]['_id'] != candidate['_id']:
        return True
    other = await orders_col().find({**scope, '_id': {'$ne': candidate['_id']},
        'status': {'$in': ['pending', 'processing']}}).limit(1).to_list(length=1)
    return bool(other)


async def maybe_handle_paid_mobile(update, context, *, order_id=None) -> bool:
    """Use an explicit order, or the sole eligible order after a restart."""
    raw = str(update.message.text or "").strip()
    mobile = normalize_indian_mobile(raw)
    if order_id is None and mobile is None and not re.fullmatch(r"[+0-9 ]{7,16}", raw):
        return False  # Do not steal six-digit OTPs or ordinary support text.
    selector = {"user_id": update.effective_user.id, "status": "pending",
                "jio_collect_after_payment": True, "jio_details_state": "awaiting_mobile",
                "$or": [{"paid_at": {"$type": "date"}},
                        {"wallet_charge_state": "activated"},
                        {"payment_verified_by_admin_id": {"$type": "number", "$gt": 0, "$lte": 2**63 - 1}}]}
    if order_id is not None:
        selector["_id"] = order_id
        candidate = await orders_col().find_one(selector)
        rows = [candidate] if candidate else []
    else:
        # Main-bot restart matching cannot select a child-store order merely
        # because the Telegram customer ID matches. Explicit scoped actions
        # have already authenticated that order in their own route.
        for key in ('storefront_owner_id', 'storefront_bot_id', 'storefront_quote_id', 'storefront_connection_revision'):
            selector[key] = {'$exists': False}
        selector['payment_key'] = {'$not': {'$regex': '^storefront:'}}
        rows = await orders_col().find(selector).sort("created_at", 1).limit(2).to_list(length=2)
    rows = [order for order in rows if payment_proven(order)]
    if not rows:
        if order_id is not None:
            context.user_data["awaiting"] = None
            await update.message.reply_text("This order is no longer waiting for a mobile number. Open My Orders for its status.")
            return True
        return False
    ambiguous = len(rows) > 1
    if order_id is None and len(rows) == 1:
        ambiguous = await _implicit_mobile_is_ambiguous(selector, rows[0])
    if ambiguous:
        await update.message.reply_text(
            "Number not saved. Choose which paid order should use this number, then send it again. "
            "To replace an existing order's number, open that order's Change Number button. "
            "No new order or payment was created.",
            reply_markup=grid_kb([
                make_button(f"📱 {order['_id']}", f"jio_paid_mobile:{order['_id']}", style="primary")
                for order in rows
            ], columns=1),
        )
        return True
    order = rows[0]
    if await expire_mobile_wait(order, context, datetime.now(timezone.utc)):
        context.user_data["awaiting"] = None
        await update.message.reply_text("The customer input deadline ended. Your paid order needs owner review; do not pay again.")
        return True
    if mobile is None:
        await update.message.reply_text("⚠️ Send a valid 10-digit Indian mobile number, without other text.")
        return True
    # Reject words/symbols around a plausible ten-digit substring; permit the
    # conventional +91 / space formatting already accepted by the bot.
    if re.fullmatch(r"\+?[0-9 ]+", raw) is None:
        await update.message.reply_text("⚠️ Send only the mobile number, without any text.")
        return True
    service = await services_col().find_one({"_id": order["service_id"]})
    plan = find_available_plan(service, order.get("plan_id"))
    if not plan:
        await update.message.reply_text("This paid plan needs an owner check. Contact support; do not pay again.")
        return True
    from handlers.catalog import _check_jio_renewal_mobile, _show_jio_renewal_lock
    if not await _check_jio_renewal_mobile(
        order["user_id"], service, plan, mobile,
        origin_order_id=order.get("jio_renewal_origin_order_id"),
    ):
        await _show_jio_renewal_lock(update.message)
        return True
    now = datetime.now(timezone.utc)
    deadline = mobile_deadline(order)
    if deadline and deadline <= now:
        await expire_mobile_wait(order, context, now)
        await update.message.reply_text("The customer input deadline ended. Open the order for owner review.")
        return True
    remaining = min(CUSTOMER_INPUT_BUDGET_SECONDS, max(0, int((deadline - now).total_seconds()))) if deadline else CUSTOMER_INPUT_BUDGET_SECONDS
    saved = await orders_col().find_one_and_update(
        {**selector, "_id": order["_id"], "jio_automation_job_id": None,
         "jio_customer_deadline_at": order.get("jio_customer_deadline_at"),
         **({"$and": [{"jio_customer_deadline_at": {"$gt": now}}]} if order.get("jio_customer_deadline_at") else {})},
        {"$set": {"buyer_info": mobile, "jio_details_state": "provided", "fiber_paid_notice_pending": True,
                  "jio_details_received_at": datetime.now(timezone.utc),
                  "jio_customer_input_remaining_seconds": remaining,
                  "jio_customer_wait_paused_at": now,
                  "jio_details_resume_pending": True},
         "$unset": {"fulfillment_started_at": ""}},
        return_document=ReturnDocument.AFTER,
    )
    context.user_data["awaiting"] = None
    if saved is None:
        await update.message.reply_text("This order was already updated. Open My Orders for its status; no additional payment was taken.")
        return True
    from utils.delivery import attempt_fulfillment, refresh_fiber_paid_notice, _queue_background
    _queue_background(refresh_fiber_paid_notice(context, saved["_id"]), f"fiber-mobile-notice-{saved['_id']}")
    # No wallet/provider function runs here. Recovery retries this exact paid
    # order if the process exits after the atomic save and before queue setup.
    try:
        result = await attempt_fulfillment(saved["_id"], saved.get("plan_id"), context)
    except Exception:
        logger.warning("Paid Jio order %s needs fulfillment recovery", saved["_id"])
        result = "retry_pending"
    if result in {"manual", "manual_review", "retry_pending"}:
        # Do not leave a stale Enter Mobile button after the number was saved.
        # The real queue owns its processing receipt; no second receipt here.
        latest = await orders_col().find_one({"_id": saved["_id"], "user_id": saved["user_id"]})
        if latest and latest.get("status") == "pending" and latest.get("jio_details_state") == "provided":
            if result in {"manual", "manual_review"}:
                await orders_col().update_one(
                    {"_id": saved["_id"], "status": "pending", "jio_details_state": "provided"},
                    {"$set": {"jio_details_resume_pending": False,
                              "jio_automation_state": "manual_review", "fiber_paid_notice_pending": True}},
                )
                _queue_background(refresh_fiber_paid_notice(context, saved["_id"]),
                                  f"fiber-manual-notice-{saved['_id']}")
            text = (
                f"✅ Payment received — Mobile saved\n\n🧾 Order ID: {saved['_id']}\n"
                f"📱 Mobile: {mobile}\n"
                + ("Status: Awaiting owner review." if result in {"manual", "manual_review"}
                   else "Status: Setup is pending and will resume automatically.")
                + "\nNo additional payment is needed."
            )
            try:
                await notify_jio_order_queued(context, latest, text, reply_markup=grid_kb([
                    make_button("📦 View Paid Order", f"my_order:{saved['_id']}", style="primary"),
                ], columns=1))
            except Exception:
                logger.warning("Could not update paid mobile receipt for order %s", saved["_id"])
    return True
