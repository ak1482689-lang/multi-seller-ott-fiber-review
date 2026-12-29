"""
utils/jobs.py — periodic JobQueue callbacks:
  - expire_flash_sales: turns off is_flash_sale once flash_sale_ends has passed
  - renewal_reminders: DMs buyers 3 days before their order's expiry_date
"""
import asyncio
import logging
from datetime import datetime, timezone, timedelta, time as dtime

import httpx
from zoneinfo import ZoneInfo
from telegram.ext import ContextTypes
from pymongo import ReturnDocument
from pymongo.errors import AutoReconnect

from config import (
    JIO_AUTOMATION_POLL_SECONDS,
    SUPER_ADMIN_IDS,
    UPTIME_HEARTBEAT_INTERVAL_SECONDS,
    UPTIME_HEARTBEAT_URL,
)
from database.connection import (
    services_col, orders_col, users_col, error_logs_col, fraud_events_col,
    qr_scan_requests_col, ping_database, database_ready,
    database_retry_seconds, record_database_failure,
    youtube_family_links_col, youtube_family_managers_col,
    youtube_family_subscriptions_col,
)
from utils.backup import send_backup_to_admins
from utils.health_check import run_health_check
from utils.error_log import log_error
from utils.helpers import ensure_utc, format_price, format_datetime_local, get_settings
from utils.keyboards import grid_kb, make_button, url_button
from utils.notifications import notify_renewal_reminder
from utils.admin_notify import notify_admin_backup_success, notify_admin_bot_error, notify_admin_health_alert
from utils.business_metrics import compute_business_metrics
from utils.user_identity import admin_identity_markdown, direct_user_url

logger = logging.getLogger(__name__)

JIO_RECONCILE_DB_RETRY_DELAYS = (0.5, 2.0)
_database_job_defer_logged_at: dict[str, float] = {}

# Fallback only — Phase 12 makes this admin-editable via
# settings["renewal_reminder_days_before"] (⚙️ Settings -> Renewal Reminder
# Timing). Kept as a constant default for get_settings()'s backfill/DEFAULT_SETTINGS.
REMINDER_WINDOW_DAYS = 3


async def run_database_guarded_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Run one scheduled callback without letting a Mongo outage fan out.

    The callback and label are stored in ``Job.data`` by ``schedule_jobs``.
    A single cached health probe is shared by all scheduled jobs.  While the
    circuit is open, durable work simply waits for its next normal run instead
    of spawning another server-selection timeout and nested error-log write.
    """
    job = getattr(context, "job", None)
    payload = getattr(job, "data", None) or {}
    callback = payload.get("callback")
    label = str(payload.get("label") or getattr(job, "name", "database_job"))
    if callback is None:
        raise RuntimeError(f"Scheduled database job {label!r} has no callback")

    if not await database_ready():
        now = asyncio.get_running_loop().time()
        last_logged = _database_job_defer_logged_at.get(label, 0.0)
        if now - last_logged >= 30.0:
            logger.warning(
                "Deferred %s while MongoDB reconnects (next probe in %.1fs).",
                label,
                database_retry_seconds(),
            )
            _database_job_defer_logged_at[label] = now
        return

    try:
        await callback(context)
    except Exception as exc:
        if record_database_failure(exc):
            logger.warning(
                "Deferred %s after a transient MongoDB interruption (%s).",
                label,
                type(exc).__name__,
            )
            return
        raise


def _run_database_repeating(job_queue, callback, *, interval, first, name):
    job_queue.run_repeating(
        run_database_guarded_job,
        interval=interval,
        first=first,
        name=name,
        data={"callback": callback, "label": name},
    )


def _run_database_daily(job_queue, callback, *, time, name, days=None):
    kwargs = {
        "time": time,
        "name": name,
        "data": {"callback": callback, "label": name},
    }
    if days is not None:
        kwargs["days"] = days
    job_queue.run_daily(run_database_guarded_job, **kwargs)


async def reconcile_jio_automation(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Bridge local-worker progress back into Telegram order state.

    Motor exposes brief Mongo transport interruptions as ``AutoReconnect``
    (including PyMongo's internal ``_OperationCancelled``).  The reconcile
    operations are state/lease guarded, so retrying the pass is safe.  Keep
    the retry bounded: a recovered blip must not become a false admin alarm,
    while a persistent database outage must still reach the global handler.
    """
    from handlers.jio_automation import reconcile_jio_automation_jobs

    attempts = len(JIO_RECONCILE_DB_RETRY_DELAYS) + 1
    for attempt in range(attempts):
        try:
            await reconcile_jio_automation_jobs(context)
            return
        except AutoReconnect as exc:
            if attempt >= len(JIO_RECONCILE_DB_RETRY_DELAYS):
                raise
            delay = JIO_RECONCILE_DB_RETRY_DELAYS[attempt]
            logger.warning(
                "Transient MongoDB interruption during Jio reconcile "
                "(%s); retrying in %.1fs (%d/%d).",
                type(exc).__name__,
                delay,
                attempt + 1,
                len(JIO_RECONCILE_DB_RETRY_DELAYS),
            )
            await asyncio.sleep(delay)


async def _claim_order_reminder(order: dict, prefix: str, now: datetime) -> dict | None:
    """Lease one customer reminder so overlapping workers cannot double-send."""
    flag = f"{prefix}_reminded"
    locked_until_field = f"{prefix}_reminder_locked_until"
    next_attempt_field = f"{prefix}_reminder_next_attempt_at"
    attempts_field = f"{prefix}_reminder_attempts"
    lock_until = now + timedelta(minutes=5)
    return await orders_col().find_one_and_update(
        {
            "_id": order["_id"],
            "status": "completed",
            flag: {"$ne": True},
            "$and": [
                {"$or": [
                    {locked_until_field: {"$exists": False}},
                    {locked_until_field: None},
                    {locked_until_field: {"$lte": now}},
                ]},
                {"$or": [
                    {next_attempt_field: {"$exists": False}},
                    {next_attempt_field: None},
                    {next_attempt_field: {"$lte": now}},
                ]},
            ],
        },
        {
            "$set": {locked_until_field: lock_until},
            "$inc": {attempts_field: 1},
        },
        return_document=ReturnDocument.AFTER,
    )


async def _finish_order_reminder(
    order: dict, prefix: str, delivered: bool, now: datetime,
) -> None:
    flag = f"{prefix}_reminded"
    locked_until_field = f"{prefix}_reminder_locked_until"
    next_attempt_field = f"{prefix}_reminder_next_attempt_at"
    attempts_field = f"{prefix}_reminder_attempts"
    sent_at_field = f"{prefix}_reminded_at"
    claim_filter = {
        "_id": order["_id"],
        "status": "completed",
        locked_until_field: order.get(locked_until_field),
    }
    if delivered:
        await orders_col().update_one(
            claim_filter,
            {
                "$set": {flag: True, sent_at_field: now},
                "$unset": {
                    locked_until_field: "",
                    next_attempt_field: "",
                    f"{prefix}_reminder_last_error": "",
                },
            },
        )
        return
    attempts = max(1, int(order.get(attempts_field, 1) or 1))
    retry_at = now + timedelta(seconds=min(3600, 60 * (2 ** (attempts - 1))))
    await orders_col().update_one(
        claim_filter,
        {
            "$set": {
                next_attempt_field: retry_at,
                f"{prefix}_reminder_last_error": "Telegram delivery was not accepted",
            },
            "$unset": {locked_until_field: ""},
        },
    )


async def expire_flash_sales(context: ContextTypes.DEFAULT_TYPE):
    now = datetime.now(timezone.utc)

    # Plan-level flash sales (the ones that actually affect price) — reset
    # price back to original_price once flash_sale_ends has passed.
    services = await services_col().find({"plans.is_flash_sale": True}).to_list(length=1000)
    for svc in services:
        for plan in svc.get("plans", []):
            if not plan.get("is_flash_sale"):
                continue
            ends = ensure_utc(plan.get("flash_sale_ends"))
            if ends and now >= ends:
                await services_col().update_one(
                    {"_id": svc["_id"], "plans.plan_id": plan["plan_id"]},
                    {"$set": {
                        "plans.$.price": plan.get("original_price", plan["price"]),
                        "plans.$.is_flash_sale": False,
                        "plans.$.flash_sale_ends": None,
                    }},
                )
                logger.info("Flash sale ended for plan %s of service %s", plan["plan_id"], svc["_id"])

    # Cosmetic service-level flag (used only for the 🔥 badge on the service list).
    flagged = await services_col().find({"is_flash_sale": True, "flash_sale_ends": {"$ne": None}}).to_list(length=1000)
    for svc in flagged:
        ends = ensure_utc(svc.get("flash_sale_ends"))
        if ends and now >= ends:
            await services_col().update_one({"_id": svc["_id"]}, {"$set": {"is_flash_sale": False, "flash_sale_ends": None}})


async def renewal_reminders(context: ContextTypes.DEFAULT_TYPE):
    """DM the buyer once on D-3, D-2 and D-1 before subscription expiry.

    Each day's delivery has its own durable lease/receipt fields, so an app
    restart or overlapping scheduler run cannot skip or duplicate a reminder.
    The admin follow-up remains a once-per-order D-3 notice.

    Also separately notifies every
    admin with the buyer's contact details (username, chat ID, order ID,
    bought-on / expires-on dates) so the admin can follow up with a personal
    promotional message on top of the automatic reminder.

    Phase 12: the "days before" window is admin-editable
    (settings["renewal_reminder_days_before"]) instead of the old fixed
    REMINDER_WINDOW_DAYS=3 — changing it in ⚙️ Settings takes effect on the
    next hourly run, no redeploy needed."""
    # Store-owner transactional reminders share this existing hourly job.
    # A secondary notice outage must not suppress normal customer renewals.
    try:
        from storefronts.reminders import remind_subscriptions
        await remind_subscriptions(context)
    except Exception:
        logger.warning("Store subscription reminders deferred; private error details omitted.")
    settings = await get_settings()
    window_days = settings.get("renewal_reminder_days_before", REMINDER_WINDOW_DAYS)
    now = datetime.now(timezone.utc)
    # Customer cadence is deliberately fixed at D-3/D-2/D-1. The existing
    # setting still controls the wording/admin follow-up window, but cannot
    # accidentally suppress one of those three customer reminders.
    window_end = now + timedelta(days=max(3, int(window_days)))

    orders = await orders_col().find({
        "status": "completed",
        "expiry_date": {"$ne": None, "$lte": window_end, "$gte": now},
    }).to_list(length=1000)

    for order in orders:
        expiry = ensure_utc(order.get("expiry_date"))
        if expiry is None:
            continue
        days_left = (expiry.date() - now.date()).days
        if days_left not in {1, 2, 3}:
            continue
        prefix = f"renewal_d{days_left}"
        claimed = await _claim_order_reminder(order, prefix, now)
        if not claimed:
            continue
        urgency = "tomorrow" if days_left == 1 else f"in {days_left} days"
        text = (
            "⏳ Subscription reminder\n\n"
            f"Your {claimed['service_name']} access expires {urgency}, on "
            f"{format_datetime_local(claimed['expiry_date'], '%d %b %Y')}.\n\n"
            "Tap below to review the current plan and price. Nothing is "
            "charged automatically."
        )
        if claimed.get("fulfillment_mode") == "jio_stb":
            text += "\n\nJio renewal must use your original mobile number. For a change, contact the owner."
        renew_target = (
            f"renew_jio:{claimed['_id']}"
            if claimed.get("fulfillment_mode") == "jio_stb" and claimed.get("plan_id")
            else (f"plan:{claimed['service_id']}:{claimed['plan_id']}"
                  if claimed.get("plan_id") else f"svc:{claimed['service_id']}")
        )
        kb = grid_kb([make_button("🔁 Renew Now", renew_target, style="success")], columns=1)
        delivered = await notify_renewal_reminder(
            context, claimed["user_id"], text, reply_markup=kb,
        )
        await _finish_order_reminder(claimed, prefix, delivered, now)
        if delivered and days_left == 3:
            await orders_col().update_one(
                {"_id": claimed["_id"], "renewal_reminded": {"$ne": True}},
                {"$set": {
                    "renewal_reminded": True,
                    "renewal_reminded_at": now,
                }},
            )
            admin_delivered = await _notify_admins_of_expiry(claimed, context, window_days)
            if admin_delivered:
                await orders_col().update_one(
                    {"_id": claimed["_id"], "renewal_admin_notified_at": None},
                    {"$set": {"renewal_admin_notified_at": datetime.now(timezone.utc)}},
                )

    # Customer delivery and admin follow-up are separate durable outcomes. If
    # customer delivery succeeded but every admin DM failed, retry only the
    # admin notice instead of bothering the buyer again.
    admin_pending = await orders_col().find({
        "status": "completed",
        "renewal_d3_reminded": True,
        "renewal_admin_notified_at": None,
        "expiry_date": {"$ne": None, "$lte": window_end, "$gte": now},
    }).to_list(length=100)
    for order in admin_pending:
        if await _notify_admins_of_expiry(order, context, window_days):
            await orders_col().update_one(
                {"_id": order["_id"], "renewal_admin_notified_at": None},
                {"$set": {"renewal_admin_notified_at": datetime.now(timezone.utc)}},
            )


async def expiry_day_reminders(context: ContextTypes.DEFAULT_TYPE):
    """Phase 8: the 'Expiry Day' half of the roadmap's Renewal Reminder —
    previously only the 3-days-before nudge (renewal_reminders, above)
    existed. Fires once, the day an order's subscription actually expires
    (or shortly after, since this only runs hourly), with the same Renew
    Now button. Guarded by its own `expiry_day_reminded` flag so it never
    fires twice and never collides with the 3-day reminder's flag."""
    now = datetime.now(timezone.utc)
    lookback = now - timedelta(hours=24)

    orders = await orders_col().find({
        "status": "completed",
        "expiry_day_reminded": {"$ne": True},
        "expiry_date": {"$ne": None, "$lte": now, "$gte": lookback},
    }).to_list(length=1000)

    for order in orders:
        claimed = await _claim_order_reminder(order, "expiry_day", now)
        if not claimed:
            continue
        text = (
            f"🔔 Your {claimed['service_name']} subscription has expired today.\n\n"
            f"Renew now to avoid losing access!"
        )
        if claimed.get("fulfillment_mode") == "jio_stb":
            text += "\nJio renewal must use your original mobile number. For a change, contact the owner."
        renew_target = (
            f"renew_jio:{claimed['_id']}"
            if claimed.get("fulfillment_mode") == "jio_stb" and claimed.get("plan_id")
            else (f"plan:{claimed['service_id']}:{claimed['plan_id']}"
                  if claimed.get("plan_id") else f"svc:{claimed['service_id']}")
        )
        kb = grid_kb([make_button("🔁 Renew Now", renew_target, style="success")], columns=1)
        delivered = await notify_renewal_reminder(
            context, claimed["user_id"], text, reply_markup=kb,
        )
        await _finish_order_reminder(claimed, "expiry_day", delivered, now)


async def monthly_activation_reminders(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Remind prepaid multi-month buyers without charging them again."""
    now = datetime.now(timezone.utc)
    # Bounded legacy backfill: orders delivered before this feature keep their
    # original paid record and gain the same schedule on the next hourly run.
    from utils.delivery import _prepaid_month_count

    legacy = await orders_col().find({
        "status": "completed",
        "fulfillment_mode": "jio_stb",
        "monthly_activation_total": None,
        "completed_at": {"$ne": None},
        "expiry_date": {"$gt": now},
    }).sort("completed_at", 1).limit(100).to_list(length=100)
    for order in legacy:
        duration = str(
            order.get("fulfillment_duration")
            or order.get("delivery_duration")
            or ""
        )
        total = _prepaid_month_count(duration)
        if total <= 1:
            await orders_col().update_one(
                {"_id": order["_id"], "monthly_activation_total": None},
                {"$set": {"monthly_activation_total": 1, "monthly_activation_state": "complete"}},
            )
            continue
        started_at = ensure_utc(order.get("completed_at")) or now
        await orders_col().update_one(
            {"_id": order["_id"], "monthly_activation_total": None},
            {"$set": {
                "monthly_activation_total": total,
                "monthly_activation_completed": 1,
                "monthly_activation_started_at": started_at,
                "monthly_activation_next_at": started_at + timedelta(days=30),
                "monthly_activation_state": "scheduled",
                "monthly_activation_last_error": None,
            }},
        )
    window_end = now + timedelta(days=3)
    orders = await orders_col().find({
        "status": "completed",
        "monthly_activation_state": "scheduled",
        "monthly_activation_next_at": {"$ne": None, "$lte": window_end},
    }).to_list(length=500)
    for order in orders:
        due_at = ensure_utc(order.get("monthly_activation_next_at"))
        if due_at is None:
            continue
        days_left = (due_at.date() - now.date()).days
        if days_left > 3:
            continue
        cycle = max(2, int(order.get("monthly_activation_completed") or 1) + 1)
        total = max(cycle, int(order.get("monthly_activation_total") or cycle))
        marker = f"monthly_cycle_{cycle}_{'due' if days_left <= 0 else f'd{days_left}'}"
        claimed = await _claim_order_reminder(order, marker, now)
        if not claimed:
            continue
        when = (
            "is due now"
            if days_left <= 0
            else ("is due tomorrow" if days_left == 1 else f"is due in {days_left} days")
        )
        delivered = await notify_renewal_reminder(
            context,
            claimed["user_id"],
            (
                "🔁 Prepaid monthly activation\n\n"
                f"{claimed['service_name']} activation {cycle}/{total} {when}.\n\n"
                "You already paid for this cycle. Tap below to add the ₹0 activation "
                "to the device queue; no wallet amount will be deducted."
            ),
            reply_markup=grid_kb([
                make_button(
                    "✅ Activate Next Month — ₹0",
                    f"jio_cycle:{claimed['_id']}",
                    style="success",
                ),
            ], columns=1),
        )
        await _finish_order_reminder(claimed, marker, delivered, now)
        if delivered and days_left <= 0:
            await orders_col().update_one(
                {"_id": claimed["_id"], "monthly_activation_state": "scheduled"},
                {"$set": {"monthly_activation_state": "overdue"}},
            )


async def _notify_admins_of_expiry(order: dict, context: ContextTypes.DEFAULT_TYPE, window_days: int = REMINDER_WINDOW_DAYS) -> int:
    buyer = await users_col().find_one({"user_id": order["user_id"]})
    username = buyer.get("username") if buyer else None
    full_name = buyer.get("full_name") if buyer else None

    bought_on = format_datetime_local(order.get("completed_at") or order.get("created_at"), "%d %b %Y")
    expires_on = format_datetime_local(order["expiry_date"], "%d %b %Y")

    admin_text = (
        f"🔔 *Plan expiring in ≤{window_days} days* — good time for a personal renewal offer:\n\n"
        f"{admin_identity_markdown(order['user_id'], full_name, username)}\n"
        f"🛒 Service: {order['service_name']}\n"
        f"🧾 Order ID: `{order['_id']}`\n"
        f"📅 Bought on: {bought_on}\n"
        f"⏳ Expires on: {expires_on}\n"
        f"💰 Paid: {format_price(order.get('final_price', 0))}"
    )
    async def notify_one(admin_id: int) -> bool:
        try:
            await context.bot.send_message(
                chat_id=admin_id, text=admin_text, parse_mode="Markdown",
                reply_markup=grid_kb([
                    url_button(
                        "👤 Open User Profile", direct_user_url(order["user_id"]), pad=False,
                    ),
                ], columns=1),
            )
            return True
        except Exception:
            logger.warning("Could not notify admin %s of upcoming expiry for order %s", admin_id, order["_id"])
            return False
    results = await asyncio.gather(*(notify_one(admin_id) for admin_id in SUPER_ADMIN_IDS))
    return sum(bool(result) for result in results)


async def youtube_family_maintenance(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Run lightweight browser-free link reminders and expiry lifecycle."""
    from utils.youtube_family import (
        REMINDER_HOURS,
        customer_delivery_text,
        customer_link_keyboard,
        mark_customer_notified,
        reserve_link,
        sync_plan_stock,
    )

    now = datetime.now(timezone.utc)
    links = youtube_family_links_col()
    managers = youtube_family_managers_col()
    subscriptions = youtube_family_subscriptions_col()

    # A never-delivered stock link follows Google's documented two-week life.
    await links.update_many(
        {"status": "available", "google_expires_at": {"$lte": now}},
        {"$set": {"status": "expired", "updated_at": now}},
    )

    # A Telegram/network failure after durable link reservation must not lose
    # the customer delivery. Claims use a short lease so overlapping scheduler
    # passes cannot send the same retry concurrently.
    undelivered = await links.find({
        "status": "pending",
        "customer_notified_at": None,
        "$or": [
            {"customer_notification_next_at": None},
            {"customer_notification_next_at": {"$lte": now}},
            {"customer_notification_next_at": {"$exists": False}},
        ],
    }).to_list(length=100)
    for link in undelivered:
        claimed = await links.find_one_and_update(
            {
                "_id": link["_id"],
                "status": "pending",
                "customer_notified_at": None,
                "$or": [
                    {"customer_notification_locked_until": None},
                    {"customer_notification_locked_until": {"$lte": now}},
                    {"customer_notification_locked_until": {"$exists": False}},
                ],
            },
            {
                "$set": {
                    "customer_notification_locked_until": now + timedelta(minutes=2),
                    "updated_at": now,
                },
                "$inc": {"customer_notification_attempts": 1},
            },
            return_document=ReturnDocument.AFTER,
        )
        if not claimed:
            continue
        target_deadline = now + timedelta(hours=24)
        message_link = {**claimed, "acceptance_deadline": target_deadline}
        order = await orders_col().find_one({"_id": claimed.get("order_id")}) or {}
        sent = await notify_renewal_reminder(
            context,
            int(claimed["user_id"]),
            customer_delivery_text(
                message_link,
                service_name=str(order.get("service_name") or "YouTube Premium"),
            ),
            reply_markup=customer_link_keyboard(claimed["_id"]),
        )
        if sent:
            await mark_customer_notified(claimed["_id"], notified_at=now)
        else:
            await links.update_one(
                {"_id": claimed["_id"], "customer_notified_at": None},
                {"$set": {
                    "customer_notification_locked_until": None,
                    "customer_notification_next_at": now + timedelta(minutes=15),
                    "updated_at": now,
                }},
            )

    # Customer reminders are independent receipts.  A failed Telegram send
    # removes its marker so the next maintenance pass can retry it.
    pending = await links.find({
        "status": "pending",
        "customer_notified_at": {"$ne": None},
        "delivered_at": {"$ne": None},
        "acceptance_deadline": {"$gt": now},
    }).to_list(length=500)
    for link in pending:
        delivered_at = ensure_utc(link.get("delivered_at"))
        if delivered_at is None:
            continue
        elapsed_hours = (now - delivered_at).total_seconds() / 3600
        eligible = [hour for hour in REMINDER_HOURS if elapsed_hours >= hour]
        if not eligible:
            continue
        hour = max(eligible)
        marker = f"h{hour}"
        if marker in set(link.get("reminders_sent") or []):
            continue
        claimed = await links.find_one_and_update(
            {"_id": link["_id"], "status": "pending", "reminders_sent": {"$ne": marker}},
            {"$addToSet": {"reminders_sent": marker}, "$set": {"updated_at": now}},
            return_document=ReturnDocument.AFTER,
        )
        if not claimed:
            continue
        remaining = max(0, int((claimed["acceptance_deadline"] - now).total_seconds() // 3600))
        sent = await notify_renewal_reminder(
            context,
            int(claimed["user_id"]),
            "⏳ YouTube Family invitation reminder\n\n"
            f"Order: {claimed.get('order_id')}\n"
            f"Month: {claimed.get('cycle_number')}/{claimed.get('total_months')}\n"
            f"Time remaining: about {remaining} hour(s)\n\n"
            "Accept the delivered invitation and tap I Joined. If the disclosed 24-hour "
            "window is missed, no replacement or refund is provided.",
            reply_markup=customer_link_keyboard(claimed["_id"]),
        )
        if not sent:
            await links.update_one(
                {"_id": claimed["_id"], "status": "pending"},
                {"$pull": {"reminders_sent": marker}},
            )

    # At 24 hours the bot does not pretend the Google link technically
    # expired.  It freezes the bot acceptance window and requests a live admin
    # check before deciding Accepted vs Not Joined.
    due = await links.find({
        "status": "pending",
        "customer_notified_at": {"$ne": None},
        "acceptance_deadline": {"$lte": now},
        "deadline_admin_notified_at": None,
    }).to_list(length=200)
    for link in due:
        claimed = await links.find_one_and_update(
            {
                "_id": link["_id"],
                "status": "pending",
                "customer_notified_at": {"$ne": None},
                "deadline_admin_notified_at": None,
            },
            {"$set": {
                "status": "awaiting_admin",
                "deadline_admin_notified_at": now,
                "updated_at": now,
            }},
            return_document=ReturnDocument.AFTER,
        )
        if not claimed:
            continue
        await notify_renewal_reminder(
            context,
            int(claimed["user_id"]),
            "⏰ The 24-hour YouTube Family acceptance window has ended. An admin will "
            "check the official member list. A verified missed window is not eligible "
            "for a replacement or refund.",
        )

    # Customer claims and 24-hour deadlines both need a durable admin review
    # alert. At least one successful super-admin delivery completes the receipt.
    awaiting_verification = await links.find({
        "status": "awaiting_admin",
        "admin_verified_at": None,
        "admin_verification_notified_at": None,
        "$or": [
            {"admin_verification_next_at": None},
            {"admin_verification_next_at": {"$lte": now}},
            {"admin_verification_next_at": {"$exists": False}},
        ],
    }).to_list(length=100)
    for link in awaiting_verification:
        claimed = await links.find_one_and_update(
            {
                "_id": link["_id"],
                "status": "awaiting_admin",
                "admin_verified_at": None,
                "admin_verification_notified_at": None,
                "$or": [
                    {"admin_verification_locked_until": None},
                    {"admin_verification_locked_until": {"$lte": now}},
                    {"admin_verification_locked_until": {"$exists": False}},
                ],
            },
            {
                "$set": {
                    "admin_verification_locked_until": now + timedelta(minutes=2),
                    "updated_at": now,
                },
                "$inc": {"admin_verification_attempts": 1},
            },
            return_document=ReturnDocument.AFTER,
        )
        if not claimed:
            continue
        issue = claimed.get("join_issue") or {}
        issue_open = issue.get("review_state") == "open"
        if issue_open:
            source = "Customer reported a join issue — missed decision on hold"
        elif claimed.get("customer_joined_at"):
            source = "Customer tapped I Joined"
        else:
            source = "24-hour window ended"
        buttons = [make_button(
            "✅ Verified in Google", f"admin_yf_accept:{claimed['_id']}", style="success",
        )]
        if issue_open:
            buttons.append(make_button(
                "✉️ Record Joined Email", f"admin_yf_record_email:{claimed['_id']}", style="primary",
            ))
            buttons.append(make_button(
                "⚠️ View Join Issue", f"admin_yf_issue:{claimed['_id']}", style="primary",
            ))
        else:
            buttons.append(make_button(
                "❌ Not Joined", f"admin_yf_not_joined:{claimed['_id']}", style="danger",
            ))
        buttons.append(url_button(
            "👤 Customer Profile", direct_user_url(int(claimed["user_id"])), pad=False,
        ))
        kb = grid_kb(buttons, columns=1)

        issue_details = (
            f"Issue: {issue.get('reason')}\n"
            f"Customer suggested: {issue.get('alternate_email') or 'Not provided'}\n"
        ) if issue_open else ""

        async def notify_admin(admin_id: int) -> bool:
            try:
                await context.bot.send_message(
                    chat_id=admin_id,
                    text=(
                        "🔎 YouTube Family acceptance verification required\n\n"
                        f"Source: {source}\n"
                        f"Order: {claimed.get('order_id')}\n"
                        f"Original Gmail: {claimed.get('customer_gmail')}\n"
                        f"{issue_details}"
                        f"Month: {claimed.get('cycle_number')}/{claimed.get('total_months')}\n\n"
                        "Check the official Google Family member list before choosing."
                    ),
                    reply_markup=kb,
                )
                return True
            except Exception:
                logger.warning(
                    "Could not notify admin %s about Family acceptance verification",
                    admin_id,
                )
                return False

        delivered = await asyncio.gather(*(notify_admin(admin_id) for admin_id in SUPER_ADMIN_IDS))
        if any(delivered):
            await links.update_one(
                {"_id": claimed["_id"], "admin_verification_notified_at": None},
                {"$set": {
                    "admin_verification_notified_at": now,
                    "admin_verification_next_at": None,
                    "admin_verification_locked_until": None,
                    "updated_at": now,
                }},
            )
        else:
            await links.update_one(
                {"_id": claimed["_id"], "admin_verification_notified_at": None},
                {"$set": {
                    "admin_verification_locked_until": None,
                    "admin_verification_next_at": now + timedelta(minutes=15),
                    "updated_at": now,
                }},
            )

    # Managers expiring today trigger a reminder. They become unavailable only
    # at their actual expiry time; subscriptions move after owner confirmation.
    expiring = await managers.find({
        "status": "active",
        "premium_expires_at": {"$lte": now + timedelta(hours=24)},
        "expiry_reminded_at": None,
    }).to_list(length=100)
    for manager in expiring:
        expiry = ensure_utc(manager.get("premium_expires_at"))
        if expiry is None:
            continue
        local_today = now.astimezone(ZoneInfo("Asia/Kolkata")).date()
        if expiry.astimezone(ZoneInfo("Asia/Kolkata")).date() > local_today:
            continue
        claimed_manager = await managers.find_one_and_update(
            {"_id": manager["_id"], "status": "active", "expiry_reminded_at": None},
            {"$set": {
                "expiry_reminded_at": now, "updated_at": now,
            }},
            return_document=ReturnDocument.AFTER,
        )
        if not claimed_manager:
            continue
        linked = await subscriptions.find({
            "active_manager_id": manager["_id"],
            "state": {"$in": ["awaiting_acceptance", "active", "stock_wait"]},
        }).sort("created_at", 1).to_list(length=100)
        rows = []
        for sub in linked[:25]:
            completed = int(sub.get("completed_months") or 0)
            total = max(1, int(sub.get("total_months") or 1))
            rows.append(
                f"• {sub.get('gmail')} · {completed}/{total} complete · {max(0, total-completed)} month(s) left"
            )
        detail = "\n".join(rows) if rows else "No linked active subscriptions."
        kb = grid_kb([
            make_button("🔐 View Password", f"admin_yf_reveal:{manager['_id']}", style="primary"),
            make_button("🗑 Confirm Manager Deleted", f"admin_yf_delete_prompt:{manager['_id']}", style="danger"),
        ], columns=1)
        async def notify_expiry(admin_id: int) -> bool:
            try:
                await context.bot.send_message(
                    chat_id=admin_id,
                    text=(
                        "⚠️ YouTube Family manager expires today\n\n"
                        f"Manager: {manager.get('label')}\n"
                        f"Email: {manager.get('email')}\n"
                        f"Premium expiry: {format_datetime_local(manager.get('premium_expires_at'), '%d %b %Y')}\n\n"
                        f"Linked customers:\n{detail}\n\n"
                        "Delete the Google account manually. Only after confirmation will remaining "
                        "customers receive links from available stock."
                    ),
                    reply_markup=kb,
                )
                return True
            except Exception:
                logger.warning("Could not notify admin %s about expiring Family manager", admin_id)
                return False

        expiry_delivered = await asyncio.gather(*(
            notify_expiry(admin_id) for admin_id in SUPER_ADMIN_IDS
        ))
        if not any(expiry_delivered):
            await managers.update_one(
                {"_id": manager["_id"], "status": "active"},
                {"$set": {"expiry_reminded_at": None, "updated_at": now}},
            )

    expired_managers = await managers.find({
        "status": "active", "premium_expires_at": {"$lte": now},
    }, {"_id": 1}).to_list(length=100)
    for manager in expired_managers:
        result = await managers.update_one(
            {"_id": manager["_id"], "status": "active", "premium_expires_at": {"$lte": now}},
            {"$set": {"status": "expired", "enabled": False, "updated_at": now}},
        )
        if result.modified_count:
            await links.update_many(
                {"manager_id": manager["_id"], "status": "available"},
                {"$set": {"status": "expired", "updated_at": now}},
            )

    # A manager-deletion flow that could not find replacement stock leaves the
    # subscription here. New stock is then picked up automatically. Active
    # subscriptions never advance on a blind timer: the owner must first
    # confirm that the expired manager account was deleted.
    cycle_due = await subscriptions.find({
        "state": "stock_wait",
        "$expr": {"$lt": ["$completed_months", "$total_months"]},
    }).to_list(length=100)
    for sub in cycle_due:
        cycle = int(sub.get("completed_months") or 0) + 1
        assignment_key = f"{sub['_id']}:cycle:{cycle}"
        link = await reserve_link(
            assignment_key=assignment_key,
            order_id=sub["order_id"],
            user_id=sub["user_id"],
            gmail=sub["gmail"],
            subscription_id=sub["_id"],
            cycle_number=cycle,
            total_months=sub["total_months"],
            exclude_managers={str(sub.get("active_manager_id") or "")},
        )
        if link is None:
            first_alert = not sub.get("stock_alerted_at")
            await subscriptions.update_one(
                {"_id": sub["_id"], "state": {"$in": ["active", "stock_wait"]}},
                {"$set": {"state": "stock_wait", "updated_at": now}},
            )
            if first_alert:
                async def notify_stock_wait(admin_id: int) -> bool:
                    try:
                        await context.bot.send_message(
                            chat_id=admin_id,
                            text=(
                                "⚠️ YouTube Family renewal needs link stock\n\n"
                                f"Order: {sub.get('order_id')}\nGmail: {sub.get('gmail')}\n"
                                f"Next month: {cycle}/{sub.get('total_months')}"
                            ),
                        )
                        return True
                    except Exception:
                        logger.warning(
                            "Could not notify admin %s about Family link stock wait",
                            admin_id,
                        )
                        return False

                stock_alert_delivered = await asyncio.gather(*(
                    notify_stock_wait(admin_id) for admin_id in SUPER_ADMIN_IDS
                ))
                if any(stock_alert_delivered):
                    await subscriptions.update_one(
                        {"_id": sub["_id"], "stock_alerted_at": None},
                        {"$set": {"stock_alerted_at": now}},
                    )
            continue
        await subscriptions.update_one(
            {"_id": sub["_id"], "state": {"$in": ["active", "stock_wait"]}},
            {"$set": {
                "state": "awaiting_acceptance",
                "current_cycle": cycle,
                "active_link_id": link["_id"],
                "active_manager_id": link["manager_id"],
                "last_assignment_key": assignment_key,
                "next_cycle_at": None,
                "stock_alerted_at": None,
                "updated_at": now,
            }},
        )
        order = await orders_col().find_one({"_id": sub["order_id"]}) or {}
        sent = await notify_renewal_reminder(
            context,
            int(sub["user_id"]),
            customer_delivery_text(
                link, service_name=str(order.get("service_name") or "YouTube Premium"),
            ),
            reply_markup=customer_link_keyboard(link["_id"]),
        )
        if sent:
            await mark_customer_notified(link["_id"])
        else:
            await links.update_one(
                {"_id": link["_id"], "customer_notified_at": None},
                {"$set": {
                    "customer_notification_next_at": now + timedelta(minutes=15),
                    "updated_at": now,
                }},
            )

    await sync_plan_stock()


async def cleanup_security_logs(context: ContextTypes.DEFAULT_TYPE):
    """Phase 4: trims error_logs (and the fraud_events audit trail, using the
    same retention window) so these collections don't grow unbounded — the
    admin Security panel only ever needs recent history, older events have
    already done their job of contributing to fraud_score."""
    settings = await get_settings()
    days = settings.get("error_log_retention_days", 14)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    result = await error_logs_col().delete_many({"created_at": {"$lt": cutoff}})
    if result.deleted_count:
        logger.info("Cleaned up %d old error log(s).", result.deleted_count)

    result = await fraud_events_col().delete_many({"created_at": {"$lt": cutoff}})
    if result.deleted_count:
        logger.info("Cleaned up %d old fraud event(s).", result.deleted_count)


async def cleanup_qr_scan_photos(context: ContextTypes.DEFAULT_TYPE):
    """Purge sensitive QR/payment photos after the configured retention time.

    The financial order and status audit stay intact; only reusable Telegram
    file references are removed from both the request and its linked order.
    Open/in-progress work is never touched.
    """
    settings = await get_settings()
    try:
        days = int(settings.get("qr_scan_photo_retention_days", 30))
    except (TypeError, ValueError, OverflowError):
        days = 30
    days = max(1, min(days, 3650))
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=days)
    requests = await qr_scan_requests_col().find({
        "status": {"$in": ["completed", "cancelled", "rejected", "refunded"]},
        "$or": [
            {"resolved_at": {"$lt": cutoff}},
            {"completed_at": {"$lt": cutoff}},
        ],
        "photos_purged_at": None,
    }).to_list(length=1000)
    purged = 0
    for request in requests:
        result = await qr_scan_requests_col().update_one(
            {"_id": request["_id"], "status": request["status"], "photos_purged_at": None},
            {"$set": {
                "qr_file_id": None,
                "qr_file_ids": [],
                "payment_screenshot_file_id": None,
                "photos_purged_at": now,
                "updated_at": now,
            }},
        )
        if not result.modified_count:
            continue
        purged += 1
        if request.get("order_id"):
            await orders_col().update_one(
                {"_id": request["order_id"], "workflow_type": "qr_scan"},
                {"$set": {
                    "qr_file_ids": [],
                    "screenshot_file_id": None,
                    "photos_purged_at": now,
                }},
            )
    if purged:
        logger.info("Purged sensitive photos from %d old QR request(s).", purged)


async def daily_backup(context: ContextTypes.DEFAULT_TYPE):
    """Phase 7: Database Backup — sends a full backup ZIP to every
    super-admin once a day. Railway's disk is ephemeral, so the DM itself
    (not any file on disk) is the backup.

    Phase 12: skipped entirely when settings["auto_backup_enabled"] is
    False — 💾 Backup Now in admin/backup.py still works either way, this
    only gates the automatic daily/weekly jobs."""
    settings = await get_settings()
    if not settings.get("auto_backup_enabled", True):
        logger.info("Daily backup skipped (auto_backup_enabled is OFF).")
        return
    try:
        destination = settings.get("backup_delivery_chat_id")
        recipients = [destination] if destination else SUPER_ADMIN_IDS[:1]
        filename, counts = await send_backup_to_admins(
            context.bot, label="Daily", recipient_ids=recipients,
        )
        logger.info("Daily backup sent: %s (%d collections)", filename, len(counts))
        if settings.get("backup_notification_mode", "failures_only") == "all":
            await notify_admin_backup_success(context.bot, "Daily", filename, len(counts))
    except Exception as e:
        logger.error("Daily backup failed: %s", e)
        await log_error("backup", "Daily backup failed", detail=str(e))
        try:
            await notify_admin_bot_error(context.bot, "BackupFailure", f"Daily backup failed: {e}")
        except Exception:
            logger.warning("Could not send daily backup failure alert", exc_info=True)


async def weekly_backup(context: ContextTypes.DEFAULT_TYPE):
    """Same as daily_backup but labeled separately — a once-a-week copy is
    handy to keep around longer than the daily ones get kept in chat.
    Phase 12: also skipped when settings["auto_backup_enabled"] is False."""
    settings = await get_settings()
    if not settings.get("auto_backup_enabled", True):
        logger.info("Weekly backup skipped (auto_backup_enabled is OFF).")
        return
    try:
        destination = settings.get("backup_delivery_chat_id")
        recipients = [destination] if destination else SUPER_ADMIN_IDS[:1]
        filename, counts = await send_backup_to_admins(
            context.bot, label="Weekly", recipient_ids=recipients,
        )
        logger.info("Weekly backup sent: %s (%d collections)", filename, len(counts))
        if settings.get("backup_notification_mode", "failures_only") == "all":
            await notify_admin_backup_success(context.bot, "Weekly", filename, len(counts))
    except Exception as e:
        logger.error("Weekly backup failed: %s", e)
        await log_error("backup", "Weekly backup failed", detail=str(e))
        try:
            await notify_admin_bot_error(context.bot, "BackupFailure", f"Weekly backup failed: {e}")
        except Exception:
            logger.warning("Could not send weekly backup failure alert", exc_info=True)


async def daily_business_summary(context: ContextTypes.DEFAULT_TYPE):
    """Optional local-data summary; no external AI service or API spend."""
    settings = await get_settings()
    if not settings.get("daily_business_summary_enabled", False):
        return
    metrics = await compute_business_metrics("today")
    profit_note = "" if metrics["profit_complete"] else f"\n⚠️ Unknown cost: {metrics['unknown_cost_orders']} order(s)"
    message = (
        "📊 Daily Business Summary\n\n"
        f"Revenue: ₹{metrics['revenue']:,.2f}\n"
        f"Completed orders: {metrics['orders']}\n"
        f"Buyers: {metrics['buyers']}\n"
        f"Recorded expenses: ₹{metrics['expenses']:,.2f}\n"
        f"Estimated profit: ₹{metrics['estimated_profit']:,.2f}\n"
        f"Low-stock plans: {len(metrics['low_stock'])}{profit_note}\n\n"
        "Open Admin → Business Dashboard for detailed insights."
    )
    for admin_id in SUPER_ADMIN_IDS:
        try:
            await context.bot.send_message(chat_id=admin_id, text=message)
        except Exception:
            logger.warning("Could not send daily business summary to admin %s", admin_id)


async def daily_health_check(context: ContextTypes.DEFAULT_TYPE):
    """Phase 7: Daily Health Check — Bot, MongoDB, Binance API, Scanner,
    Backup. Only pings admins when something's actually failing, so the
    alert stays meaningful instead of becoming daily noise."""
    try:
        results = await run_health_check(context.bot, context.job_queue)
    except Exception as e:
        logger.error("Health check itself crashed: %s", e)
        await log_error("health_check", "Health check crashed", detail=str(e))
        return

    failed = {name: detail for name, (ok, detail) in results.items() if not ok}
    if not failed:
        logger.info("Daily health check: all systems OK.")
        return

    await notify_admin_health_alert(context.bot, failed)
    await log_error("health_check", "Health check found issues", detail=str(failed))


async def recover_fulfillment_reservations(context: ContextTypes.DEFAULT_TYPE):
    """Resume a small stock-reservation batch without blocking customer updates."""
    try:
        from utils.delivery import recover_processing_fulfillment_orders

        recovered = await recover_processing_fulfillment_orders(context.application, limit=50)
        if recovered:
            logger.info("Recovered %d interrupted fulfillment reservation(s).", recovered)
    except Exception as exc:
        logger.exception("Periodic fulfillment recovery failed")
        await log_error(
            "fulfillment_recovery",
            "Periodic fulfillment recovery failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def recover_supplier_fulfillment(context: ContextTypes.DEFAULT_TYPE):
    """Only indexed pending supplier work; no periodic whole-catalog polling."""
    from utils.supplier_fulfillment import recover_supplier_orders
    await recover_supplier_orders(context, limit=10)
    from utils.suppliers import refresh_due_supplier_catalogs
    await refresh_due_supplier_catalogs(limit=5)


async def refresh_supplier_catalogs(context: ContextTypes.DEFAULT_TYPE):
    from utils.suppliers import refresh_active_supplier_catalogs
    await refresh_active_supplier_catalogs()


async def recover_buyer_delivery_notifications(context: ContextTypes.DEFAULT_TYPE):
    """Retry a bounded batch of buyer messages rejected by Telegram."""
    try:
        from utils.delivery import recover_order_delivery_notifications

        delivered = await recover_order_delivery_notifications(context.application, limit=50)
        if delivered:
            logger.info("Retried %d completed-order buyer delivery message(s).", delivered)
    except Exception as exc:
        logger.exception("Periodic buyer delivery retry failed")
        await log_error(
            "delivery_notification_recovery",
            "Periodic buyer delivery retry failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def recover_paid_order_notifications(context: ContextTypes.DEFAULT_TYPE):
    """Retry unsent owner/staff order alerts without scanning legacy orders."""
    try:
        from utils.delivery import recover_paid_order_admin_notifications

        delivered = await recover_paid_order_admin_notifications(context.application, limit=50)
        if delivered:
            logger.info("Recovered %d paid-order admin notice(s).", delivered)
    except Exception as exc:
        logger.exception("Periodic paid-order admin notice retry failed")
        await log_error(
            "paid_order_notification_recovery",
            "Periodic paid-order admin notice retry failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def recover_assisted_access_notifications(context: ContextTypes.DEFAULT_TYPE):
    """Retry a bounded batch when the customer topic or owner DM was unavailable."""
    try:
        from handlers.assisted_access import recover_assisted_access_requests

        result = await recover_assisted_access_requests(context.application, notification_limit=25)
        if result.get("renotified"):
            logger.info("Recovered %d assisted-code owner alert(s).", result["renotified"])
    except Exception as exc:
        logger.exception("Periodic assisted-code request retry failed")
        await log_error(
            "assisted_access_notification_recovery",
            "Periodic assisted-code request retry failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def recover_broadcast_notifications(context: ContextTypes.DEFAULT_TYPE):
    """Resume durable broadcasts whose worker stopped or lost its lease."""
    try:
        from admin.broadcast import recover_interrupted_broadcasts

        resumed = await recover_interrupted_broadcasts(context.application, limit=1)
        if resumed:
            logger.info("Resumed %d interrupted broadcast(s).", resumed)
    except Exception as exc:
        logger.exception("Periodic broadcast recovery failed")
        await log_error(
            "broadcast_recovery",
            "Periodic broadcast recovery failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def recover_combo_manifests(_context: ContextTypes.DEFAULT_TYPE):
    """Finish combo manifests left between durable creation phases."""
    try:
        from handlers.catalog import recover_combo_order_batches

        recovered = await recover_combo_order_batches(limit=25)
        if recovered:
            logger.info("Recovered %d interrupted combo order batch(es).", recovered)
    except Exception as exc:
        logger.exception("Periodic combo batch recovery failed")
        await log_error(
            "combo_batch_recovery",
            "Periodic combo batch recovery failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def cleanup_referral_markers(_context: ContextTypes.DEFAULT_TYPE):
    try:
        from utils.referrals import cleanup_finalized_referral_markers

        cleaned = await cleanup_finalized_referral_markers(limit=250)
        if cleaned:
            logger.info("Cleaned transient markers for %d referral withdrawal(s).", cleaned)
    except Exception as exc:
        logger.exception("Referral marker cleanup failed")
        await log_error(
            "referral_marker_cleanup",
            "Referral marker cleanup failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def cleanup_order_markers(_context: ContextTypes.DEFAULT_TYPE):
    try:
        from utils.delivery import cleanup_completed_operation_markers

        cleaned = await cleanup_completed_operation_markers(limit=250)
        if cleaned:
            logger.info("Cleaned transient markers for %d completed order operation(s).", cleaned)
    except Exception as exc:
        logger.exception("Order marker cleanup failed")
        await log_error(
            "order_marker_cleanup",
            "Order marker cleanup failed",
            detail=f"{type(exc).__name__}: {str(exc)[:500]}",
        )


async def uptime_heartbeat(_context: ContextTypes.DEFAULT_TYPE):
    """Send an optional external dead-man ping only after Mongo answers."""
    if not UPTIME_HEARTBEAT_URL:
        return
    try:
        await ping_database()
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=False) as client:
            response = await client.get(UPTIME_HEARTBEAT_URL)
            response.raise_for_status()
    except Exception as exc:
        # Never include the secret heartbeat URL in logs or admin messages.
        logger.warning("External uptime heartbeat failed: %s", type(exc).__name__)
        await log_error(
            "uptime_heartbeat",
            "External uptime heartbeat failed",
            detail=f"{type(exc).__name__}: configured heartbeat or Mongo check failed",
        )


HEALTH_CHECK_JOB_NAME = "daily_health_check"


def reschedule_health_check(job_queue, hour_utc: int):
    """Phase 12: called by admin/settings.py right after
    settings["health_check_hour_utc"] is changed, so the new time takes
    effect immediately instead of only on the next Railway restart."""
    for job in job_queue.get_jobs_by_name(HEALTH_CHECK_JOB_NAME):
        job.schedule_removal()
    job_queue.run_daily(daily_health_check, time=dtime(hour=hour_utc, minute=0, tzinfo=timezone.utc), name=HEALTH_CHECK_JOB_NAME)
    logger.info("Health check rescheduled to %02d:00 UTC.", hour_utc)


def schedule_jobs(application):
    """Register recurring jobs on the Application's JobQueue."""
    jq = application.job_queue
    from utils.auto_promo import run_auto_promos
    from admin.telegram_accounts import expire_single_add_sessions
    _run_database_repeating(
        jq, expire_single_add_sessions, interval=60, first=30,
        name="expire_telegram_single_add_sessions",
    )
    _run_database_repeating(
        jq, run_auto_promos, interval=300, first=90,
        name="daily_service_promos",
    )
    _run_database_repeating(
        jq,
        reconcile_jio_automation,
        interval=JIO_AUTOMATION_POLL_SECONDS,
        first=5,
        name="jio_automation_reconcile",
    )
    from admin.jio_login import reconcile_owner_login
    _run_database_repeating(jq, reconcile_owner_login, interval=5, first=8,
                           name="jio_owner_login_reconcile")
    from handlers.razorpay import poll_razorpay_payments
    jq.run_repeating(
        poll_razorpay_payments, interval=15, first=10,
        name="razorpay_payment_verification",
    )
    from utils.upi import poll_upi_payment_intents
    _run_database_repeating(
        jq,
        poll_upi_payment_intents, interval=30, first=15,
        name="manual_upi_expiry_reminders",
    )
    _run_database_repeating(jq, expire_flash_sales, interval=300, first=10, name="expire_flash_sales")
    _run_database_repeating(jq, renewal_reminders, interval=3600, first=30, name="renewal_reminders")
    _run_database_repeating(jq, expiry_day_reminders, interval=3600, first=45, name="expiry_day_reminders")
    _run_database_repeating(
        jq,
        monthly_activation_reminders,
        interval=3600,
        first=55,
        name="monthly_activation_reminders",
    )
    _run_database_repeating(
        jq,
        youtube_family_maintenance,
        interval=900,
        first=65,
        name="youtube_family_link_maintenance",
    )
    _run_database_repeating(
        jq,
        recover_buyer_delivery_notifications,
        interval=45,
        first=20,
        name="recover_buyer_delivery_notifications",
    )
    _run_database_repeating(
        jq,
        recover_paid_order_notifications,
        interval=60,
        first=35,
        name="recover_paid_order_notifications",
    )
    _run_database_repeating(
        jq,
        recover_assisted_access_notifications,
        interval=60,
        first=55,
        name="recover_assisted_access_notifications",
    )
    _run_database_repeating(
        jq,
        recover_fulfillment_reservations,
        interval=120,
        first=40,
        name="recover_fulfillment_reservations",
    )
    _run_database_repeating(
        jq, recover_supplier_fulfillment, interval=15, first=45,
        name="recover_supplier_fulfillment",
    )
    _run_database_repeating(
        jq, refresh_supplier_catalogs, interval=600, first=80,
        name="refresh_supplier_catalogs",
    )
    from utils.staff_workflow import reconcile_pending_earnings
    async def _recover_staff_earnings(context):
        await reconcile_pending_earnings()
    _run_database_repeating(
        jq, _recover_staff_earnings, interval=120, first=75,
        name="reconcile_staff_earnings",
    )
    from utils.staff_monitoring import monitor_staff_deadlines, monitor_staff_operational_alerts, daily_staff_summary
    _run_database_repeating(jq, monitor_staff_deadlines, interval=300, first=100, name="staff_deadline_alerts")
    _run_database_repeating(jq, monitor_staff_operational_alerts, interval=120, first=115, name="staff_operational_alerts")
    _run_database_repeating(
        jq,
        recover_broadcast_notifications,
        interval=60,
        first=50,
        name="recover_broadcast_notifications",
    )
    _run_database_repeating(
        jq,
        recover_combo_manifests,
        interval=120,
        first=70,
        name="recover_combo_manifests",
    )
    _run_database_repeating(
        jq,
        cleanup_referral_markers,
        interval=3600,
        first=180,
        name="cleanup_referral_markers",
    )
    _run_database_repeating(
        jq,
        cleanup_order_markers,
        interval=3600,
        first=240,
        name="cleanup_order_markers",
    )
    if UPTIME_HEARTBEAT_URL:
        jq.run_repeating(
            uptime_heartbeat,
            interval=UPTIME_HEARTBEAT_INTERVAL_SECONDS,
            first=15,
            name="uptime_heartbeat",
        )
    _run_database_repeating(jq, cleanup_security_logs, interval=86400, first=60, name="cleanup_security_logs")
    _run_database_repeating(jq, cleanup_qr_scan_photos, interval=86400, first=90, name="cleanup_qr_scan_photos")

    # Phase 7: Database Backup — daily at 02:00 UTC (~7:30 AM IST), and an
    # extra weekly one on Sundays at 02:30 UTC to keep a longer-lived copy.
    # (Phase 12: whether these actually send anything is gated at run-time
    # by settings["auto_backup_enabled"] inside daily_backup/weekly_backup.)
    _run_database_daily(jq, daily_backup, time=dtime(hour=2, minute=0, tzinfo=timezone.utc), name="daily_backup")
    _run_database_daily(
        jq, weekly_backup, time=dtime(hour=2, minute=30, tzinfo=timezone.utc),
        days=(6,), name="weekly_backup",
    )
    _run_database_daily(
        jq, daily_business_summary, time=dtime(hour=4, minute=0, tzinfo=timezone.utc),
        name="daily_business_summary",
    )
    _run_database_daily(
        jq, daily_staff_summary, time=dtime(hour=4, minute=5, tzinfo=timezone.utc),
        name="daily_staff_summary",
    )

    # Phase 7: Daily Health Check — defaults to 03:00 UTC (after the
    # backup, so a broken backup shows up as a failed check too). Phase 12
    # makes the hour admin-editable (settings["health_check_hour_utc"]) via
    # reschedule_health_check above; this initial registration just uses the
    # DEFAULT_SETTINGS value as a startup default since job_queue callbacks
    # can't await get_settings() synchronously here.
    from database.models import DEFAULT_SETTINGS
    default_hour = DEFAULT_SETTINGS.get("health_check_hour_utc", 3)
    jq.run_daily(daily_health_check, time=dtime(hour=default_hour, minute=0, tzinfo=timezone.utc), name=HEALTH_CHECK_JOB_NAME)
