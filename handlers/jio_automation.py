"""Secure Telegram side of optional MyJio + Jio STB fulfillment.

The hosted bot never controls a phone directly. It writes encrypted, leased
jobs to MongoDB; a local Windows worker performs the device steps. Any missing
configuration, invalid number, timeout, or worker failure falls back to the
existing manual-delivery queue instead of losing or refunding the order.
"""
from __future__ import annotations

import asyncio
import hashlib
import html
import logging
import re
import uuid
from datetime import datetime, timedelta, timezone

from cryptography.fernet import Fernet, InvalidToken
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import ContextTypes

from config import (
    JIO_AUTOMATION_ENABLED,
    JIO_AUTOMATION_ENCRYPTION_KEY,
    JIO_JOB_TIMEOUT_SECONDS,
    JIO_OTP_TIMEOUT_SECONDS,
    SUPER_ADMIN_IDS,
)
from database.connection import jio_automation_jobs_col, orders_col, services_col, users_col
from utils.helpers import ensure_utc, format_price, parse_finite_float
from utils.notifications import build_jio_order_processing_message, notify_jio_order_queued
from utils.user_identity import admin_identity_html, direct_user_url
from utils.jio_order_display import full_mobile, mobile_line, order_mobile
from utils.jio_customer_controls import (
    BLOCKED_OTP_REQUEST_FAILURES,
    IRREVERSIBLE_FIELDS,
    OTP_PROVIDER_RECOVERY_FIELDS,
    confirmed_otp_request,
    mobile_change_count,
    otp_accepted,
    pre_otp_action_filter,
    pre_otp_controls_allowed,
    customer_window_elapsed,
    legacy_customer_window_patch,
)

logger = logging.getLogger(__name__)


async def _upgrade_customer_window(job: dict, now: datetime) -> dict:
    migration = legacy_customer_window_patch(job, now)
    if migration:
        changed = await jio_automation_jobs_col().update_one(*migration)
        if changed.matched_count:
            return {**job, **migration[1]["$set"]}
        return await jio_automation_jobs_col().find_one({"_id": job["_id"]}) or job
    return job

PROFILE_NAME = "jio_hotstar_registered_number_v1"
JIO_TARGET_APPS = {
    "jiohotstar": "JioHotstar",
    "zee5": "ZEE5",
    "hoichoi": "Hoichoi",
    "sonyliv": "SonyLIV",
}
ACTIVE_STATES = {
    "preparing",
    "ready_request_otp",
    "awaiting_customer_otp",
    "awaiting_customer_resend",
    "ready_verify_otp",
    "ready_stb",
    "otp_retry_hold",
}
RESOLUTION_STATES = {"completed", "manual_review", "failed"}
OTP_RE = re.compile(r"^[0-9]{6}$")
OTP_CANDIDATE_RE = re.compile(r"^\d[\d\s]*$")
QUEUE_FAST_MINUTES_PER_ORDER = 4
QUEUE_SLOW_MINUTES_PER_ORDER = 6
MOBILE_CHANGE_CONFIRMATION_SECONDS = 300


def queue_eta_minutes(orders_ahead: int) -> tuple[int, int]:
    """Return a conservative OTP-request ETA for one phone/STB worker."""
    ahead = max(int(orders_ahead), 0)
    return (
        ahead * QUEUE_FAST_MINUTES_PER_ORDER + 1,
        ahead * QUEUE_SLOW_MINUTES_PER_ORDER + 2,
    )


def queue_occupancy_filter(now: datetime) -> dict:
    """Count both OTT and reseller jobs that still occupy the one device queue."""
    return {
        "created_at": {"$lt": now},
        "$or": [
            {"state": {"$in": [
                "preparing", "ready_request_otp", "ready_verify_otp", "ready_stb",
            ]}},
            {"state": "awaiting_customer_otp", "$or": [
                {"otp_expires_at": {"$exists": False}},
                {"otp_expires_at": None},
                {"otp_expires_at": {"$gt": now}},
            ]},
        ],
    }


def normalize_indian_mobile(value: object) -> str | None:
    """Return one ten-digit Indian mobile number without retaining formatting."""
    digits = re.sub(r"\D", "", str(value or ""))
    if len(digits) == 12 and digits.startswith("91"):
        digits = digits[2:]
    elif len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) != 10 or digits[0] not in "6789":
        return None
    return digits


def display_mobile(value: str) -> str:
    return full_mobile(value) or "Not available — owner review required"


def private_job_header(job: dict) -> str:
    return "Order: " + str(job["order_id"]) + "\n" + mobile_line({}, job)


def _refresh_private_paid_alert(context, order_id: str, state: str | None = None) -> None:
    from utils.delivery import _queue_background, refresh_fiber_paid_notice
    _queue_background(refresh_fiber_paid_notice(context, order_id, state=state, orders_factory=orders_col),
                      f"fiber-alert-{order_id}")


def detect_jio_target_app(service: dict | None, plan: dict | None = None) -> str | None:
    """Recognize the supported Jio OTT app from service/plan names."""
    names = [
        (plan or {}).get("name"),
        (service or {}).get("name"),
        (service or {}).get("parent_service_name"),
    ]
    for name in names:
        compact = re.sub(r"[^a-z0-9]", "", str(name or "").casefold())
        if "hotstar" in compact:
            return "jiohotstar"
        if "zee5" in compact:
            return "zee5"
        if "hoichoi" in compact:
            return "hoichoi"
        if "sonyliv" in compact or compact == "sony":
            return "sonyliv"
    return None


def target_app_for_plan(plan: dict | None, service: dict | None = None) -> str | None:
    # A copied/renamed dedicated SonyLIV plan may still carry another app's
    # old internal target. A conflict must stop, not silently repair the
    # selected app: changing a paid target also has to retain its review fence.
    detected = detect_jio_target_app(service, plan)
    target = str(((plan or {}).get("jio_automation") or {}).get("target_app") or "")
    if target in JIO_TARGET_APPS:
        if detected in JIO_TARGET_APPS and detected != target:
            return None
        return target
    return detected


def plan_jio_automation_configured(
    plan: dict | None,
    service: dict | None = None,
) -> bool:
    """Return whether this plan is configured for the Jio device workflow."""
    config = (plan or {}).get("jio_automation") or {}
    return bool(
        (plan or {}).get("delivery_mode") == "manual"
        and config.get("enabled")
        and config.get("profile", PROFILE_NAME) == PROFILE_NAME
        and target_app_for_plan(plan, service) in JIO_TARGET_APPS
    )


def apply_automatic_jio_plan_defaults(plan: dict, service: dict | None) -> bool:
    """Auto-configure new matching Manual plans without enabling the server."""
    target_app = detect_jio_target_app(service, plan)
    if plan.get("delivery_mode", "manual") != "manual" or target_app not in JIO_TARGET_APPS:
        return False
    config = dict(plan.get("jio_automation") or {})
    config.update({
        "enabled": True,
        "profile": PROFILE_NAME,
        "target_app": target_app,
        "clear_app_data": True,
        "open_app": True,
        "previous_required_info_mode": plan.get("required_info_mode", "inherit"),
        "previous_required_info": plan.get("required_info", ""),
    })
    plan["jio_automation"] = config
    plan["required_info_mode"] = "custom"
    plan["required_info"] = (
        f"Send the 10-digit mobile number that should receive "
        f"{JIO_TARGET_APPS[target_app]} access."
    )
    return True


def plan_jio_automation_enabled(plan: dict | None, service: dict | None = None) -> bool:
    return bool(
        JIO_AUTOMATION_ENABLED
        and plan_jio_automation_configured(plan, service)
    )


def _fernet() -> Fernet:
    if not JIO_AUTOMATION_ENCRYPTION_KEY:
        raise RuntimeError("Jio automation encryption is not configured")
    return Fernet(JIO_AUTOMATION_ENCRYPTION_KEY.encode("ascii"))


def encrypt_secret(value: str) -> str:
    return _fernet().encrypt(value.encode("utf-8")).decode("ascii")


def decrypt_secret(value: str) -> str:
    try:
        return _fernet().decrypt(value.encode("ascii")).decode("utf-8")
    except (InvalidToken, ValueError, UnicodeError) as exc:
        raise RuntimeError("Encrypted Jio job secret is invalid") from exc


def _job_id(order_id: str) -> str:
    return f"JIO-{order_id}"


def _audit(state: str, note: str, now: datetime | None = None) -> dict:
    return {
        "state": state,
        "note": note,
        "at": now or datetime.now(timezone.utc),
    }


def _customer_action_rows(job_id: str, job: dict | None = None) -> list:
    if job is not None and not pre_otp_controls_allowed(job):
        return []
    rows = []
    if job is None or mobile_change_count(job) < 1:
        rows.append([InlineKeyboardButton("📱 Change Number", callback_data=f"jio_change:{job_id}")])
    if job is None or job.get("job_kind") != "monthly_activation":
        rows.append([InlineKeyboardButton("🛑 Cancel & Refund", callback_data=f"jio_cancel:{job_id}")])
    return rows


def _resend_otp_markup(job_id: str, job: dict | None = None) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔁 Request a Fresh Jio OTP", callback_data=f"jio_resend:{job_id}")],
        *_customer_action_rows(job_id, job),
    ])


def _change_mobile_markup(job_id: str, job: dict | None = None) -> InlineKeyboardMarkup:
    rows = _customer_action_rows(job_id, job)
    if (job and job.get("state") == "awaiting_customer_otp" and confirmed_otp_request(job)
            and int(job.get("otp_expiry_requeues") or 0) < 1
            and not customer_window_elapsed(job, datetime.now(timezone.utc))):
        rows = [[InlineKeyboardButton("🔁 Request a Fresh Jio OTP", callback_data=f"jio_resend:{job_id}")], *rows]
    return InlineKeyboardMarkup(rows)


def _mobile_change_snapshot(job: dict, user_id: int, now: datetime) -> dict:
    return {"job_id": job["_id"], "user_id": user_id,
            "otp_generation": job.get("otp_generation"), "mobile_change_count": mobile_change_count(job),
            "mobile_fingerprint": hashlib.sha256(str(job.get("mobile_ciphertext") or "").encode()).hexdigest(),
            "expires_at": now + timedelta(seconds=MOBILE_CHANGE_CONFIRMATION_SECONDS)}


def _mobile_change_snapshot_matches(snapshot: object, job: dict, user_id: int, now: datetime) -> bool:
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("expires_at"), datetime):
        return False
    expiry = ensure_utc(snapshot["expires_at"])
    if not expiry or not now < expiry <= now + timedelta(seconds=MOBILE_CHANGE_CONFIRMATION_SECONDS):
        return False
    expected = _mobile_change_snapshot(job, user_id, now)
    return all(snapshot.get(key) == expected[key] for key in (
        "job_id", "user_id", "otp_generation", "mobile_change_count", "mobile_fingerprint",
    ))


async def jio_change_mobile_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    job_id = query.data.split(":", 1)[1]
    job = await jio_automation_jobs_col().find_one({
        "_id": job_id, "user_id": query.from_user.id,
        "job_source": {"$ne": "reseller_gateway"},
    })
    if not job or not pre_otp_controls_allowed(job):
        await query.answer("Number change is available only before you submit the OTP.", show_alert=True)
        return
    if mobile_change_count(job) >= 1:
        await query.answer(
            "Number change limit reached. An order allows the original number and one replacement before OTP.",
            show_alert=True,
        )
        return
    await query.answer()
    now = datetime.now(timezone.utc)
    nonce = uuid.uuid4().hex[:16]
    context.user_data["jio_mobile_change_confirmation"] = {
        **_mobile_change_snapshot(job, query.from_user.id, now), "nonce": nonce,
    }
    context.user_data.pop("jio_mobile_change_approved", None)
    await query.message.reply_text(
        f"📱 Change the mobile number for order {job['order_id']}?\n\n"
        f"{mobile_line({}, job)}\n\n"
        "You can replace the original number only once before submitting OTP. "
        "Nothing changes until you confirm and send a different number.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("✅ Yes, Change Number", callback_data=f"jio_change_yes:{nonce}")],
            [InlineKeyboardButton("⬅️ Keep Current Number", callback_data=f"jio_change_keep:{nonce}")],
        ]),
    )


async def jio_change_mobile_confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    nonce = query.data.split(":", 1)[1]
    pending = context.user_data.get("jio_mobile_change_confirmation")
    if not isinstance(pending, dict) or pending.get("nonce") != nonce or pending.get("user_id") != query.from_user.id:
        await query.answer("This confirmation expired or was already used. Open Change Number again.", show_alert=True)
        return
    # Consume before the first await: two taps cannot both authorize an input.
    context.user_data.pop("jio_mobile_change_confirmation", None)
    job = await jio_automation_jobs_col().find_one({
        "_id": pending["job_id"], "user_id": query.from_user.id,
        "job_source": {"$ne": "reseller_gateway"},
    })
    now = datetime.now(timezone.utc)
    if (not job or not pre_otp_controls_allowed(job) or mobile_change_count(job) >= 1
            or not _mobile_change_snapshot_matches(pending, job, query.from_user.id, now)):
        await query.answer("This order changed. Open the newest order message before changing its number.", show_alert=True)
        return
    context.user_data["jio_mobile_change_approved"] = _mobile_change_snapshot(job, query.from_user.id, now)
    context.user_data["awaiting"] = f"jio_change_mobile:{job['_id']}"
    await query.answer()
    await query.edit_message_text(
        f"📱 Send the new 10-digit mobile for order {job['order_id']}. "
        f"\n{mobile_line({}, job)}\n\n"
        "The old OTP will be invalidated only after the new number is saved. "
        "Wait for the bot to request the new OTP."
    )


async def jio_change_mobile_keep_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    nonce = query.data.split(":", 1)[1]
    pending = context.user_data.get("jio_mobile_change_confirmation")
    if not isinstance(pending, dict) or pending.get("nonce") != nonce or pending.get("user_id") != query.from_user.id:
        await query.answer("This confirmation expired or was already used.", show_alert=True)
        return
    context.user_data.pop("jio_mobile_change_confirmation", None)
    expiry = pending.get("expires_at")
    if not isinstance(expiry, datetime) or ensure_utc(expiry) <= datetime.now(timezone.utc):
        await query.answer("This confirmation expired. Open Change Number again if needed.", show_alert=True)
        return
    if context.user_data.get("awaiting") == f"jio_change_mobile:{pending['job_id']}":
        context.user_data["awaiting"] = None
    context.user_data.pop("jio_mobile_change_approved", None)
    await query.answer()
    await query.edit_message_text("✅ Current number kept. No number change or new OTP was requested.")


async def handle_jio_change_mobile_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    job_id = str(context.user_data.get("awaiting") or "").split(":", 1)[-1]
    mobile = normalize_indian_mobile(update.message.text or "")
    if mobile is None:
        await update.message.reply_text("⚠️ Send only a valid 10-digit Indian mobile number.")
        return
    current = await jio_automation_jobs_col().find_one({
        "_id": job_id, "user_id": update.effective_user.id,
        "job_source": {"$ne": "reseller_gateway"},
        "state": {"$in": [
            "preparing", "ready_request_otp", "awaiting_customer_otp", "awaiting_customer_resend",
        ]},
        "otp_received_at": None,
    })
    if current is not None and not _mobile_change_snapshot_matches(
        context.user_data.get("jio_mobile_change_approved"), current, update.effective_user.id,
        datetime.now(timezone.utc),
    ):
        context.user_data["awaiting"] = None
        context.user_data.pop("jio_mobile_change_approved", None)
        await update.message.reply_text("⚠️ Number-change confirmation expired or the order changed. Tap Change Number again.")
        return
    if current is not None:
        try:
            if decrypt_secret(current.get("mobile_ciphertext") or "") == mobile:
                context.user_data["awaiting"] = None
                context.user_data.pop("jio_mobile_change_approved", None)
                await update.message.reply_text(
                    "This is already the saved mobile number. No new OTP was requested."
                )
                return
        except Exception:
            logger.warning("Could not compare current mobile for Jio job %s", job_id)
            await update.message.reply_text("⚠️ Secure number storage is unavailable. Please try later.")
            return
    if current is None or not pre_otp_controls_allowed(current):
        context.user_data["awaiting"] = None
        await update.message.reply_text("Number change is available only before you submit the OTP.")
        return
    if mobile_change_count(current) >= 1:
        context.user_data["awaiting"] = None
        await update.message.reply_text(
            "⚠️ Number change limit reached. This order allows the original number and one replacement before OTP."
        )
        return
    from handlers.catalog import _check_jio_renewal_mobile, _show_jio_renewal_lock
    try:
        service = await services_col().find_one({"_id": current.get("service_id")})
        plan = next((item for item in (service or {}).get("plans", [])
                     if str(item.get("plan_id")) == str(current.get("plan_id"))), None)
        renewal_allowed = bool(service and plan and await _check_jio_renewal_mobile(
            update.effective_user.id, service, plan, mobile,
        ))
    except Exception:
        logger.warning("Could not validate Jio number-change permissions for %s", job_id)
        await update.message.reply_text("⚠️ Number-change permissions could not be verified. Please try again later.")
        return
    if not service or not plan:
        await update.message.reply_text("⚠️ This plan is unavailable. Contact the owner; no number was changed.")
        return
    if not renewal_allowed:
        context.user_data["awaiting"] = None
        await _show_jio_renewal_lock(update.message)
        return
    now = datetime.now(timezone.utc)
    try:
        ciphertext = encrypt_secret(mobile)
    except Exception:
        logger.exception("Could not encrypt Jio replacement mobile")
        await update.message.reply_text("⚠️ Secure number storage is unavailable. Please try later.")
        return
    job = await jio_automation_jobs_col().find_one_and_update(
        {
            **pre_otp_action_filter(current, now),
            "user_id": update.effective_user.id,
            "job_source": {"$ne": "reseller_gateway"},
            "mobile_change_count": current.get("mobile_change_count"),
        },
        {
            "$set": {
                "state": "ready_request_otp",
                "mobile_ciphertext": ciphertext,
                "mobile_last4": mobile[-4:],
                "mobile_change_count": mobile_change_count(current) + 1,
                "otp_request_confirmed": None,
                "prompt_generation": -1,
                "mobile_order_sync_pending": True,
                "updated_at": now,
                "job_expires_at": now + timedelta(seconds=JIO_JOB_TIMEOUT_SECONDS),
            },
            "$inc": {"otp_generation": 1},
            "$unset": {
                **dict.fromkeys(OTP_PROVIDER_RECOVERY_FIELDS, ""),
                "otp_idle_cleanup_pending": "", "otp_idle_cleanup_done_at": "",
                "otp_ciphertext": "", "otp_expires_at": "", "otp_received_at": "",
                "otp_prompt_sent_at": "", "prompt_lock_until": "",
                "otp_submit_started_at": "", "next_attempt_at": "",
                "otp_postcheck_pending": "", "otp_postcheck_error_retries": "",
                "failure_code": "", "failure_message": "",
                "otp_request_warning": "", "otp_retry_reason": "",
                "resend_available_at": "", "resend_notice_sent_at": "",
                "lease_owner": "", "lease_until": "",
            },
            "$push": {"audit": _audit(
                "ready_request_otp", "Customer changed mobile before submitting OTP.", now,
            )},
        },
        return_document=ReturnDocument.AFTER,
    )
    if job is None:
        await update.message.reply_text(
            "⌛ This order is already processing or its OTP was submitted. Refresh the order and try again if still waiting."
        )
        return
    synced = await orders_col().update_one(
        {"_id": job["order_id"], "user_id": update.effective_user.id},
        {"$set": {"buyer_info": mobile, "fiber_paid_notice_pending": True, "updated_at": now}},
    )
    if synced.matched_count:
        await jio_automation_jobs_col().update_one(
            {"_id": job_id, "mobile_ciphertext": ciphertext},
            {"$unset": {"mobile_order_sync_pending": ""}},
        )
    context.user_data["awaiting"] = None
    context.user_data.pop("jio_mobile_change_approved", None)
    await update.message.reply_text(
        f"✅ Number changed to {display_mobile(mobile)} for {job['order_id']}. "
        "Wait for the bot to confirm the new OTP request; do not send the old OTP."
    )
    _refresh_private_paid_alert(context, job["order_id"], "ready_request_otp")


async def _customer_cancel_order(job: dict, user_id: int) -> dict | None:
    if job.get("job_source") == "reseller_gateway" or job.get("job_kind") == "monthly_activation":
        return None
    return await orders_col().find_one({
        "_id": job["order_id"], "user_id": user_id,
        "fulfillment_mode": "jio_stb", "jio_automation_job_id": job["_id"],
        "status": {"$in": ["pending", "processing"]},
    })


async def _refund_cancelled_customer_job(job: dict) -> bool:
    """Retry the existing idempotent wallet refund only after a safe job fence."""
    if (job.get("job_source") == "reseller_gateway" or job.get("job_kind") == "monthly_activation"
            or job.get("state") != "cancelled" or job.get("pre_otp_cancel_confirmed") is not True
            or not isinstance(job.get("customer_cancelled_at"), datetime)
            or any(job.get(field) is not None for field in IRREVERSIBLE_FIELDS) or otp_accepted(job)):
        return False
    order = await orders_col().find_one({
        "_id": job["order_id"], "user_id": job["user_id"],
        "fulfillment_mode": "jio_stb", "jio_automation_job_id": job["_id"],
    })
    if not order:
        return False
    if order.get("status") == "refunded":
        return True
    if order.get("status") not in {"pending", "processing"}:
        # refund_processing is already owned by the normal refund recovery.
        # Never manufacture a second credit or refund a historical completion.
        return False
    from utils.delivery import refund_order_to_wallet
    return await refund_order_to_wallet(
        order["_id"], "Customer cancelled Jio order before OTP verification.",
        expected_status=order["status"], restore_reserved_stock=True,
    )


async def _notify_customer_refund_owners(context, job: dict, order: dict, selector: dict) -> bool:
    """Called under the existing cancel/refund lease, after confirmed credit.

    Persist each accepted recipient separately so retrying a failed owner DM
    does not intentionally resend to the others. Like other Telegram outboxes,
    a lost send acknowledgment cannot provide an exactly-once guarantee.
    """
    if job.get("customer_cancel_owner_notice_pending") is False:
        return True
    recipients = sorted({owner for owner in SUPER_ADMIN_IDS if type(owner) is int and owner > 0})
    sent_to = set(job.get("customer_cancel_owner_notice_sent_to") or [])
    pending = [owner for owner in recipients if owner not in sent_to]
    if pending:
        # Never report a planned/processing refund or guess its paid amount.
        if order.get("status") != "refunded":
            return False
        try:
            amount = parse_finite_float(order.get("refund_amount"), minimum=0)
        except (TypeError, ValueError, OverflowError):
            logger.warning("Confirmed Jio refund amount needs review for order %s", order.get("_id"))
            return False
        try:
            buyer = await users_col().find_one({"user_id": order["user_id"]}) or {}
        except Exception:
            # The numeric ID/profile link still identifies the buyer if the
            # optional name lookup is temporarily unavailable.
            buyer = {}
        text = (
            "↩️ <b>Jio Fiber refund completed</b>\n\n"
            f"🧾 Order: {html.escape(str(order['_id']))}\n"
            f"📱 {html.escape(mobile_line(order, job))}\n"
            f"📦 Service: {html.escape(str(order.get('service_name') or 'Jio Fiber')[:180])}\n"
            f"{admin_identity_html(order['user_id'], str(buyer.get('full_name') or 'Unknown')[:80], buyer.get('username'))}\n"
            f"💰 Refunded to customer wallet: {format_price(amount)}\n"
            "⚙️ Activation: Cancelled before OTP verification; not completed.\n"
            f"📝 Reason: {html.escape(str(order.get('refund_reason') or 'Customer cancelled before OTP verification.')[:300])}"
        )
        markup = InlineKeyboardMarkup([
            [InlineKeyboardButton("📦 Open Order", callback_data=f"order_view:{order['_id']}")],
            [InlineKeyboardButton("👤 Open Customer", url=direct_user_url(order["user_id"]))],
        ])
        for owner in pending:
            try:
                await context.bot.send_message(chat_id=owner, text=text, parse_mode="HTML", reply_markup=markup)
            except Exception:
                logger.warning("Could not send Jio refund alert for order %s to owner %s", order["_id"], owner)
                continue
            recorded = await jio_automation_jobs_col().update_one(selector, {
                "$addToSet": {"customer_cancel_owner_notice_sent_to": owner},
            })
            if not recorded.matched_count:
                return False
            sent_to.add(owner)
    complete = all(owner in sent_to for owner in recipients)
    mutation = {"customer_cancel_owner_notice_pending": not complete}
    if complete:
        mutation["customer_cancel_owner_notice_sent_at"] = datetime.now(timezone.utc)
    await jio_automation_jobs_col().update_one(selector, {"$set": mutation})
    return complete


async def _settle_customer_cancel_refund(context: ContextTypes.DEFAULT_TYPE, job: dict) -> None:
    now = datetime.now(timezone.utc)
    token = uuid.uuid4().hex
    claimed = await jio_automation_jobs_col().find_one_and_update({
        "_id": job["_id"], "job_source": {"$ne": "reseller_gateway"},
        "job_kind": {"$ne": "monthly_activation"}, "state": "cancelled",
        "pre_otp_cancel_confirmed": True,
        "$and": [
            {"$or": [
                {"customer_cancel_refund_pending": True},
                {"customer_cancel_notice_sent_at": None},
                {"customer_cancel_owner_notice_pending": True},
            ]},
            {"$or": [
                {"customer_cancel_refund_lock_until": None},
                {"customer_cancel_refund_lock_until": {"$lte": now}},
            ]},
            {"$or": [
                {"customer_cancel_refund_retry_at": None},
                {"customer_cancel_refund_retry_at": {"$lte": now}},
            ]},
        ],
    }, {"$set": {
        "customer_cancel_refund_lock_until": now + timedelta(minutes=2),
        "customer_cancel_refund_token": token,
    }}, return_document=ReturnDocument.AFTER)
    if not claimed:
        return
    selector = {"_id": claimed["_id"], "customer_cancel_refund_token": token}
    try:
        if not await _refund_cancelled_customer_job(claimed):
            await jio_automation_jobs_col().update_one(selector, {"$set": {
                "customer_cancel_refund_retry_at": now + timedelta(seconds=10),
            }})
            return
        recorded = await jio_automation_jobs_col().update_one(selector, {"$set": {
            "customer_cancel_refund_pending": False,
            "customer_cancel_refunded_at": now,
        }})
        if not recorded.matched_count:
            return
        order = await orders_col().find_one({"_id": claimed["order_id"], "user_id": claimed["user_id"]})
        if not order or order.get("status") != "refunded":
            return
        await orders_col().update_one({"_id": order["_id"], "status": "refunded"},
                                      {"$set": {"fiber_paid_notice_pending": True}})
        _refresh_private_paid_alert(context, order["_id"])
        owner_notified = await _notify_customer_refund_owners(context, claimed, order, selector)
        if not claimed.get("customer_cancel_notice_sent_at"):
            await _send_job_customer(context, claimed,
                text=("✅ Order cancelled and refunded\n\n"
                      f"Order: {claimed['order_id']}\n{mobile_line(order, claimed)}\n"
                      f"Refund: {format_price(order.get('refund_amount', 0))} credited to your wallet.\n"
                      "No owner approval was required. This order is no longer in the activation queue."),
            )
            await jio_automation_jobs_col().update_one(selector, {"$set": {
                "customer_cancel_notice_sent_at": datetime.now(timezone.utc),
            }})
        if owner_notified:
            await jio_automation_jobs_col().update_one(selector, {"$unset": {"customer_cancel_refund_retry_at": ""}})
        else:
            await jio_automation_jobs_col().update_one(selector, {"$set": {
                "customer_cancel_refund_retry_at": now + timedelta(seconds=30),
            }})
    except Exception:
        logger.exception("Customer Jio cancel/refund recovery is pending for %s", claimed.get("order_id"))
        await jio_automation_jobs_col().update_one(selector, {"$set": {
            "customer_cancel_refund_retry_at": now + timedelta(seconds=30),
        }})
    finally:
        await jio_automation_jobs_col().update_one(selector, {"$unset": {
            "customer_cancel_refund_lock_until": "", "customer_cancel_refund_token": "",
        }})


async def jio_cancel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    job_id = query.data.split(":", 1)[1]
    job = await jio_automation_jobs_col().find_one({
        "_id": job_id, "user_id": query.from_user.id, "job_source": {"$ne": "reseller_gateway"},
    })
    if not job or not pre_otp_controls_allowed(job):
        await query.answer("Cancellation is available only before OTP submission or verified activation.", show_alert=True)
        return
    order = await _customer_cancel_order(job, query.from_user.id)
    if not order:
        await query.answer("This activation cannot be automatically refunded. Contact the owner.", show_alert=True)
        return
    from utils.delivery import _has_refundable_payment
    if not _has_refundable_payment(order, order["status"]):
        await query.answer("A verified paid order is required for an automatic refund.", show_alert=True)
        return
    await query.answer()
    await query.edit_message_text(
        f"🛑 Cancel order {job['order_id']}?\n\n"
        f"{mobile_line(order, job)}\n\n"
        f"{format_price(order.get('final_price', 0))} will be returned to your wallet automatically.\n"
        "This is allowed only before you submit OTP and before any verified activation. "
        "If your number is already registered and activation starts, cancellation is no longer available.",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("✅ Confirm Cancel & Refund", callback_data=f"jio_cancel_confirm:{job_id}")],
            [InlineKeyboardButton("↩️ Keep Order", callback_data=f"jio_cancel_keep:{job_id}")],
        ]),
    )


async def jio_cancel_keep_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    job_id = query.data.split(":", 1)[1]
    job = await jio_automation_jobs_col().find_one({
        "_id": job_id, "user_id": query.from_user.id, "job_source": {"$ne": "reseller_gateway"},
    })
    await query.answer()
    if job and pre_otp_controls_allowed(job):
        await query.edit_message_text(
            "Order kept. If the bot has asked for OTP, send only the 6-digit Jio OTP. "
            "Otherwise wait for the bot's OTP prompt.", reply_markup=_change_mobile_markup(job_id, job),
        )
    else:
        await query.edit_message_text("This order is already processing or finished. Open My Orders for its status.")


async def jio_cancel_confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    job_id = query.data.split(":", 1)[1]
    user_id = query.from_user.id
    job = await jio_automation_jobs_col().find_one({
        "_id": job_id, "user_id": user_id, "job_source": {"$ne": "reseller_gateway"},
    })
    if (job and job.get("state") == "cancelled" and job.get("pre_otp_cancel_confirmed") is True
            and job.get("job_kind") != "monthly_activation"):
        await query.answer("Cancellation already confirmed. Checking the wallet refund.")
        await _settle_customer_cancel_refund(context, job)
        return
    if not job or not pre_otp_controls_allowed(job):
        await query.answer("OTP was submitted or activation has started. Automatic cancellation is unavailable.", show_alert=True)
        return
    order = await _customer_cancel_order(job, user_id)
    from utils.delivery import _has_refundable_payment
    if not order or not _has_refundable_payment(order, order["status"]):
        await query.answer("This activation cannot be automatically refunded. Contact the owner.", show_alert=True)
        return
    now = datetime.now(timezone.utc)
    cancelled = await jio_automation_jobs_col().find_one_and_update({
        **pre_otp_action_filter(job, now), "user_id": user_id,
        "job_source": {"$ne": "reseller_gateway"}, "job_kind": {"$ne": "monthly_activation"},
    }, {"$set": {
        "state": "cancelled", "pre_otp_cancel_confirmed": True,
        "otp_idle_cleanup_pending": True,
        "customer_cancelled_at": now, "customer_cancel_refund_pending": True,
        "customer_cancel_owner_notice_pending": True,
        "updated_at": now, "failure_code": "customer_cancelled_before_otp",
        "purge_at": now + timedelta(days=90),
    }, "$unset": {
        "mobile_ciphertext": "", "otp_ciphertext": "", "otp_expires_at": "",
        "lease_owner": "", "lease_until": "", "next_attempt_at": "",
        "mobile_order_sync_pending": "",
    }, "$push": {"audit": _audit("cancelled", "Customer cancelled before OTP verification; wallet refund pending.", now)}},
        return_document=ReturnDocument.AFTER)
    if not cancelled:
        await query.answer("This order is busy or its OTP/activation state changed. Refresh before trying again.", show_alert=True)
        return
    if str(context.user_data.get("awaiting") or "").endswith(f":{job_id}"):
        context.user_data["awaiting"] = None
    await query.answer()
    await query.edit_message_text(
        f"🛑 Order {job['order_id']} cancelled.\n{mobile_line(order, job)}\n\n"
        "Your automatic wallet refund is being processed."
    )
    await _settle_customer_cancel_refund(context, cancelled)


def _customer_otp_snapshot_query(job: dict) -> dict:
    """Fence the exact customer window, including expiry-only replacements."""
    return {
        "_id": job["_id"],
        "state": "awaiting_customer_otp",
        "otp_generation": job.get("otp_generation", 0),
        "mobile_ciphertext": job.get("mobile_ciphertext"),
        "otp_expires_at": job.get("otp_expires_at"),
        "otp_request_confirmed": job.get("otp_request_confirmed"),
        "failure_code": job.get("failure_code"),
        "otp_expiry_requeues": job.get("otp_expiry_requeues"),
    }


async def _park_for_customer_resend(job: dict, now: datetime, note: str) -> bool:
    result = await jio_automation_jobs_col().update_one(
        _customer_otp_snapshot_query(job),
        {
            "$set": {
                "state": "awaiting_customer_resend",
                "resend_available_at": now,
                "failure_code": "customer_otp_expired",
                "otp_idle_cleanup_pending": True,
                "failure_message": note,
                "updated_at": now,
            },
            "$unset": {
                "otp_ciphertext": "",
                "otp_expires_at": "",
                "prompt_lock_until": "",
                **dict.fromkeys(OTP_CORRECTION_FIELDS, ""),
            },
            "$push": {"audit": _audit("awaiting_customer_resend", note, now)},
        },
    )
    return bool(result.matched_count)


async def _notify_admins(context: ContextTypes.DEFAULT_TYPE, text: str) -> None:
    async def send(admin_id: int) -> None:
        try:
            await context.bot.send_message(chat_id=admin_id, text=text)
        except Exception:
            logger.warning("Could not send Jio automation notice to admin %s", admin_id)

    await asyncio.gather(*(send(admin_id) for admin_id in SUPER_ADMIN_IDS))


async def _record_fallback(order_id: str, reason: str) -> None:
    await orders_col().update_one(
        {"_id": order_id, "status": "pending"},
        {"$set": {"jio_automation_fallback_reason": reason}},
    )


async def _store_job_fields(order):
    from storefronts.origin import has_origin, validate_order
    if not has_origin(order):
        return {}
    await validate_order(order)
    return {key: order[key] for key in ("storefront_quote_id", "storefront_owner_id",
        "storefront_bot_id", "storefront_connection_revision")}


async def _send_job_customer(context, job, **kwargs):
    """Explicit customer destination; owner/forum context always remains main."""
    if not any(str(key).startswith("storefront_") for key in job):
        return await context.bot.send_message(chat_id=job["user_id"], **kwargs)
    from storefronts.transport import customer_bot, customer_markup, TransportError
    order = await orders_col().find_one({"_id": job["order_id"], "user_id": job["user_id"]})
    if not order or order.get("storefront_quote_id") != job.get("storefront_quote_id"):
        raise TransportError("store_job_order_unavailable")
    if "reply_markup" in kwargs:
        kwargs["reply_markup"] = customer_markup(kwargs["reply_markup"])
    async with customer_bot(context, job["user_id"], order) as bot:
        return await bot.send_message(chat_id=job["user_id"], **kwargs)


async def queue_jio_automation(
    order: dict,
    service: dict,
    plan: dict,
    context: ContextTypes.DEFAULT_TYPE,
) -> bool:
    """Queue a paid manual order for the local worker.

    Returns False without changing the order status whenever automation is not
    safe. The caller then continues through the normal manual-delivery path.
    """
    if not plan_jio_automation_enabled(plan, service):
        return False

    target_app = target_app_for_plan(plan, service)
    if target_app not in JIO_TARGET_APPS:
        return False

    order_id = str(order.get("_id") or "")
    user_id = order.get("user_id")
    if not order_id or not isinstance(user_id, int):
        return False
    if int(order.get("quantity") or 1) != 1:
        await _record_fallback(order_id, "Automatic Jio setup supports quantity 1 only.")
        return False

    mobile = normalize_indian_mobile(order.get("buyer_info"))
    if mobile is None:
        await _record_fallback(order_id, "A valid 10-digit mobile number was not provided.")
        return False

    try:
        mobile_ciphertext = encrypt_secret(mobile)
    except Exception:
        logger.exception("Jio automation encryption is unavailable for order %s", order_id)
        await _record_fallback(order_id, "The automation encryption key is unavailable.")
        return False

    now = datetime.now(timezone.utc)
    job_id = _job_id(order_id)
    job = {
        "_id": job_id,
        **(await _store_job_fields(order)),
        "order_id": order_id,
        "user_id": user_id,
        "service_id": str(service.get("_id") or ""),
        "plan_id": str(plan.get("plan_id") or ""),
        "profile": PROFILE_NAME,
        "target_app": target_app,
        "target_app_label": JIO_TARGET_APPS[target_app],
        "state": "preparing",
        "mobile_ciphertext": mobile_ciphertext,
        "mobile_last4": mobile[-4:],
        "mobile_change_count": 0,
        "customer_input_remaining_seconds": order.get("jio_customer_input_remaining_seconds", 900),
        "otp_ciphertext": None,
        "otp_generation": 0,
        "prompt_generation": -1,
        "otp_request_confirmed": None,
        "attempts": {"request_otp": 0, "verify_otp": 0, "stb": 0},
        "recovery_attempts": {},
        "recovery_state": None,
        "recovery_started_at": None,
        "recovery_deadline": None,
        "clear_app_data": bool((plan.get("jio_automation") or {}).get("clear_app_data", True)),
        "open_app": bool((plan.get("jio_automation") or {}).get("open_app", True)),
        "created_at": now,
        "updated_at": now,
        "job_expires_at": now + timedelta(seconds=JIO_JOB_TIMEOUT_SECONDS),
        "audit": [_audit("preparing", "Encrypted automation job created.", now)],
    }
    try:
        await jio_automation_jobs_col().insert_one(job)
    except DuplicateKeyError:
        existing = await jio_automation_jobs_col().find_one({"_id": job_id})
        if not existing or existing.get("state") not in ACTIVE_STATES:
            return False

    claimed = await orders_col().update_one(
        {"_id": order_id, "status": "pending", "stock_reserved": True},
        {"$set": {
            "status": "processing",
            "fulfillment_mode": "jio_stb",
            "fulfillment_duration": plan.get("duration") or service.get("duration") or "1 Month",
            "jio_automation_job_id": job_id,
            "jio_automation_state": "ready_request_otp",
            "jio_automation_fallback_reason": None,
        }},
    )
    if not claimed.matched_count:
        latest = await orders_col().find_one({"_id": order_id})
        if not (
            latest
            and latest.get("status") == "processing"
            and latest.get("jio_automation_job_id") == job_id
        ):
            await jio_automation_jobs_col().update_one(
                {"_id": job_id, "state": "preparing"},
                {"$set": {
                    "state": "cancelled",
                    "updated_at": now,
                    "failure_code": "order_not_claimable",
                    "purge_at": now + timedelta(days=90),
                }, "$unset": {
                    "mobile_ciphertext": "",
                    "otp_ciphertext": "",
                }, "$push": {"audit": _audit("cancelled", "Order was no longer claimable.", now)}},
            )
            return False

    await jio_automation_jobs_col().update_one(
        {"_id": job_id, "state": "preparing"},
        {"$set": {"state": "ready_request_otp", "updated_at": now},
         "$push": {"audit": _audit("ready_request_otp", "Waiting for local worker.", now)}},
    )
    try:
        orders_ahead = await jio_automation_jobs_col().count_documents(
            queue_occupancy_filter(now)
        )
    except Exception:
        logger.warning("Could not calculate Jio queue position for order %s", order_id)
        orders_ahead = None
    text = build_jio_order_processing_message(
        order_id, str(plan.get("name") or order.get("service_name") or JIO_TARGET_APPS[target_app]),
        display_mobile(mobile), app_label=JIO_TARGET_APPS[target_app],
        duration=plan.get("duration") or service.get("duration") or "1 Month",
        amount_text=format_price(order["final_price"]) if order.get("final_price") is not None else None,
        quantity=int(order.get("quantity") or 1), orders_ahead=orders_ahead,
        otp_eta=queue_eta_minutes(int(orders_ahead or 0)),
    )
    try:
        await notify_jio_order_queued(
            context, order, text,
            reply_markup=_change_mobile_markup(job_id, job),
        )
    except Exception:
        logger.warning("Could not send Jio queue notice for order %s", order_id)
    _refresh_private_paid_alert(context, order_id)
    return True


async def queue_jio_monthly_activation(
    order: dict,
    service: dict,
    plan: dict,
    context: ContextTypes.DEFAULT_TYPE,
) -> str:
    """Queue one already-paid monthly Jio activation without a new checkout.

    The original completed order remains immutable financial history. The
    terminal Jio job document is safely reused for each serial monthly cycle,
    which also preserves the one-device/one-order-at-a-time invariant.
    """
    if not plan_jio_automation_enabled(plan, service):
        return "unavailable"
    order_id = str(order.get("_id") or "")
    user_id = order.get("user_id")
    if not order_id or not isinstance(user_id, int) or order.get("status") != "completed":
        return "unavailable"
    total = max(1, int(order.get("monthly_activation_total") or 1))
    completed = max(1, int(order.get("monthly_activation_completed") or 1))
    if completed >= total:
        return "finished"
    mobile = normalize_indian_mobile(order.get("buyer_info"))
    if mobile is None:
        return "invalid_mobile"
    target_app = target_app_for_plan(plan, service)
    if target_app not in JIO_TARGET_APPS:
        return "unavailable"

    now = datetime.now(timezone.utc)
    due_at = ensure_utc(order.get("monthly_activation_next_at"))
    if due_at and due_at > now + timedelta(days=3):
        return "too_early"
    cycle_number = completed + 1
    claimed = await orders_col().find_one_and_update(
        {
            "_id": order_id,
            "user_id": user_id,
            "status": "completed",
            "monthly_activation_completed": completed,
            "monthly_activation_total": total,
            "monthly_activation_state": {"$in": ["scheduled", "overdue", "manual_review"]},
        },
        {"$set": {
            "monthly_activation_state": "queued",
            "monthly_activation_queued_cycle": cycle_number,
            "monthly_activation_queued_at": now,
            "monthly_activation_last_error": None,
        }},
        return_document=ReturnDocument.AFTER,
    )
    if claimed is None:
        latest = await orders_col().find_one({"_id": order_id, "user_id": user_id})
        if latest and latest.get("monthly_activation_state") in {"queued", "processing"}:
            return "already_queued"
        return "changed"

    try:
        mobile_ciphertext = encrypt_secret(mobile)
    except Exception:
        await orders_col().update_one(
            {"_id": order_id, "monthly_activation_state": "queued"},
            {"$set": {
                "monthly_activation_state": "manual_review",
                "monthly_activation_last_error": "Secure automation storage is unavailable.",
            }},
        )
        return "unavailable"

    job_id = _job_id(order_id)
    job_fields = {
        **(await _store_job_fields(order)),
        "order_id": order_id,
        "user_id": user_id,
        "service_id": str(service.get("_id") or ""),
        "plan_id": str(plan.get("plan_id") or ""),
        "job_kind": "monthly_activation",
        "cycle_number": cycle_number,
        "cycle_total": total,
        "profile": PROFILE_NAME,
        "target_app": target_app,
        "target_app_label": JIO_TARGET_APPS[target_app],
        "state": "ready_request_otp",
        "mobile_ciphertext": mobile_ciphertext,
        "mobile_last4": mobile[-4:],
        "otp_ciphertext": None,
        "otp_generation": 0,
        "prompt_generation": -1,
        "otp_request_confirmed": None,
        "otp_expiry_requeues": 0,
        "attempts": {"request_otp": 0, "verify_otp": 0, "stb": 0},
        "recovery_attempts": {},
        "recovery_state": None,
        "recovery_started_at": None,
        "recovery_deadline": None,
        "clear_app_data": bool((plan.get("jio_automation") or {}).get("clear_app_data", True)),
        "open_app": bool((plan.get("jio_automation") or {}).get("open_app", True)),
        "created_at": now,
        "updated_at": now,
        "job_expires_at": now + timedelta(seconds=JIO_JOB_TIMEOUT_SECONDS),
        "audit": [_audit(
            "ready_request_otp",
            f"Customer queued prepaid monthly activation {cycle_number}/{total}.",
            now,
        )],
    }
    existing = await jio_automation_jobs_col().find_one({"_id": job_id})
    bot_lock = (existing or {}).get("bot_lock_until")
    if existing and (
        existing.get("state") in ACTIVE_STATES
        or (isinstance(bot_lock, datetime) and ensure_utc(bot_lock) > now)
    ):
        await orders_col().update_one(
            {"_id": order_id, "monthly_activation_state": "queued"},
            {"$set": {"monthly_activation_state": "processing"}},
        )
        return "already_queued"
    if existing:
        job_fields["mobile_change_count"] = mobile_change_count(existing)
        result = await jio_automation_jobs_col().update_one(
            {"_id": job_id, "state": {"$nin": list(ACTIVE_STATES)}, "$or": [
                {"bot_lock_until": {"$exists": False}},
                {"bot_lock_until": None},
                {"bot_lock_until": {"$lte": now}},
            ]},
            {
                "$set": job_fields,
                "$unset": {
                    **dict.fromkeys(OTP_PROVIDER_RECOVERY_FIELDS, ""),
                    "bot_handled_at": "", "bot_lock_until": "", "purge_at": "",
                    "failure_code": "", "failure_message": "", "lease_owner": "",
                    "lease_until": "", "next_attempt_at": "", "otp_expires_at": "",
                    "otp_received_at": "", "otp_submit_started_at": "",
                    "otp_accepted_at": "", "customer_actions_closed_at": "",
                    "customer_actions_closed_reason": "",
                    "otp_verify_submit_started_at": "", "otp_verify_input_completed_at": "",
                    "myjio_verified_at": "",
                    "resend_notice_sent_at": "", "resend_available_at": "",
                    "tv_activation_step_at": "", "completed_at": "",
                    "activation_delivery_done_at": "", "activation_delivery_cycle": "",
                    "tv_cleanup_state": "", "tv_cleanup_failure_code": "",
                    "tv_cleanup_failure_message": "", "tv_cleanup_notice_sent_at": "",
                    "same_mobile_reused_at": "", "same_mobile_notice_sent_at": "",
                    "same_mobile_notice_lock_until": "",
                    "otp_postcheck_pending": "", "otp_postcheck_error_retries": "",
                    "otp_request_warning": "", "otp_retry_reason": "", "cooldown_notice_sent_at": "",
                    "invalid_otp_entries_total": "", "otp_hold_started_at": "", "otp_hold_until": "",
                    "otp_hold_count": "", "otp_hold_notice_sent_at": "", "otp_hold_notice_lock_until": "",
                    "otp_hold_released_at": "", "otp_idle_cleanup_pending": "", "otp_idle_cleanup_done_at": "",
                },
            },
        )
        created = bool(result.matched_count)
    else:
        try:
            await jio_automation_jobs_col().insert_one({"_id": job_id, **job_fields})
            created = True
        except DuplicateKeyError:
            created = False
    if not created:
        await orders_col().update_one(
            {"_id": order_id, "monthly_activation_state": "queued"},
            {"$set": {"monthly_activation_state": "scheduled"}},
        )
        return "changed"

    await orders_col().update_one(
        {"_id": order_id, "monthly_activation_state": "queued"},
        {"$set": {
            "monthly_activation_state": "processing",
            "jio_automation_job_id": job_id,
            "jio_automation_state": "ready_request_otp",
        }},
    )
    try:
        await _send_job_customer(context, {**job_fields, "_id": job_id},
            text=(
                "✅ Prepaid monthly activation queued\n\n"
                f"Order: {order_id}\n"
                f"Activation: {cycle_number}/{total}\n"
                f"Mobile: {display_mobile(mobile)}\n\n"
                "No payment was charged. The bot will ask for the Jio OTP after earlier device jobs finish."
            ),
        )
    except Exception:
        logger.warning("Could not send monthly Jio queue notice for order %s", order_id)
    return "queued"


async def jio_monthly_activation_callback(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    query = update.callback_query
    order_id = query.data.split(":", 1)[1]
    order = await orders_col().find_one({"_id": order_id, "user_id": query.from_user.id})
    if not order:
        await query.answer("This subscription was not found.", show_alert=True)
        return
    service = await services_col().find_one({"_id": order.get("service_id")})
    plan = next((
        item for item in (service or {}).get("plans", [])
        if item.get("plan_id") == order.get("plan_id")
    ), None)
    result = await queue_jio_monthly_activation(order, service or {}, plan or {}, context)
    messages = {
        "queued": "Monthly activation added to the device queue.",
        "already_queued": "This monthly activation is already in progress.",
        "finished": "All prepaid monthly activations are already complete.",
        "invalid_mobile": "The saved mobile number is invalid. Please contact support.",
        "unavailable": "Automatic activation is unavailable for this plan. Please contact support.",
        "changed": "The subscription changed. Please open the newest reminder and try again.",
        "too_early": "This prepaid activation can be queued during its final 3 days.",
    }
    await query.answer(messages.get(result, "Could not queue activation."), show_alert=result != "queued")


async def maybe_handle_jio_otp(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    awaiting: str | None = None,
    *, scoped_job_id: str | None = None,
) -> bool:
    """Consume a six-digit OTP for the user's active Jio job, if one exists."""
    user = update.effective_user
    message = update.message
    if user is None or message is None:
        return False
    if scoped_job_id is not None and (not isinstance(scoped_job_id, str) or not 1 <= len(scoped_job_id) <= 100):
        return False
    scope = ({"_id": scoped_job_id} if scoped_job_id is not None else {
        "storefront_bot_id": {"$exists": False}, "storefront_quote_id": {"$exists": False}})

    otp = (message.text or "").strip()
    # Numeric replies, including invalid digit counts, justify a durable
    # lookup. Ordinary chat text must stay on the
    # fast path and must not wait for Mongo just to discover it is not an OTP.
    if (
        not (awaiting and awaiting.startswith("jio_otp:"))
        and not OTP_CANDIDATE_RE.fullmatch(otp)
    ):
        return False

    # A parked/newer order or stale in-memory prompt must not consume the
    # reply for this phone's current confirmed, unexpired OTP window.
    routing_now = datetime.now(timezone.utc)
    job = await jio_automation_jobs_col().find_one({
        **scope,
        "user_id": user.id,
        "job_source": {"$ne": "reseller_gateway"},
        "state": "awaiting_customer_otp",
        "otp_request_confirmed": True,
        "failure_code": {"$nin": sorted(BLOCKED_OTP_REQUEST_FAILURES)},
        "otp_expires_at": {"$gt": routing_now},
    }, sort=[("created_at", -1)])
    if job is None:
        rejected = await jio_automation_jobs_col().find_one({
            **scope,
            "user_id": user.id, "job_source": {"$ne": "reseller_gateway"},
            "state": {"$in": ["ready_verify_otp", "ready_stb"]},
        }, sort=[("created_at", -1)])
        if rejected:
            if not OTP_RE.fullmatch(otp):
                await message.reply_text(
                    "⚠️ Send only the 6-digit Jio verification OTP. "
                    "Do not send a bank, card, UPI, or payment OTP."
                )
                return True
            if (not _otp_rejection_metadata(rejected, routing_now)
                    or rejected.get("otp_correction_ciphertext")):
                context.user_data["awaiting"] = None
                await message.reply_text(_otp_processing_guidance(rejected))
                return True
            job = rejected
    if job is None and awaiting and awaiting.startswith("jio_otp:"):
        job = await jio_automation_jobs_col().find_one({
            "_id": awaiting.split(":", 1)[1],
            **scope,
            "user_id": user.id,
            "job_source": {"$ne": "reseller_gateway"},
            "state": {"$in": ["awaiting_customer_otp", "awaiting_customer_resend"]},
        })
    if job is None:
        job = await jio_automation_jobs_col().find_one(
            {
                **scope,
                "user_id": user.id,
                "job_source": {"$ne": "reseller_gateway"},
                "state": {"$in": ["awaiting_customer_otp", "awaiting_customer_resend"]},
            },
            sort=[("created_at", -1)],
        )
    if job is None:
        held = await jio_automation_jobs_col().find_one(
            {**scope, "user_id": user.id, "job_source": {"$ne": "reseller_gateway"}, "state": "otp_retry_hold"},
            sort=[("otp_hold_started_at", -1)],
        )
        if held is not None:
            context.user_data["awaiting"] = None
            await message.reply_text(_otp_hold_text(held, datetime.now(timezone.utc)))
            return True
        return False

    job = await _upgrade_customer_window(job, datetime.now(timezone.utc))
    if job.get("state") == "awaiting_customer_resend":
        context.user_data["awaiting"] = None
        await message.reply_text(
            ("⌛ Jio explicitly reported that this OTP expired. "
             if job.get("failure_code") == "provider_otp_expired" else "🔐 A fresh Jio OTP can be requested. ")
            + "Request it when ready; the bot did not resend automatically.",
            reply_markup=_resend_otp_markup(str(job["_id"]), job),
        )
        return True

    if not confirmed_otp_request(job):
        context.user_data["awaiting"] = None
        await message.reply_text(
            "⏳ MyJio has not confirmed an OTP request yet. Do not send an OTP now. "
            "Please wait; the bot will ask for the code only when the OTP screen is confirmed."
        )
        return True

    if not OTP_RE.fullmatch(otp):
        context.user_data["awaiting"] = f"jio_otp:{job['_id']}"
        await message.reply_text(
            "⚠️ Send only the 6-digit Jio verification OTP. "
            "Do not send a bank, card, UPI, or payment OTP."
        )
        return True

    now = datetime.now(timezone.utc)

    async def reply_request_changed() -> None:
        context.user_data["awaiting"] = None
        await message.reply_text("⌛ This OTP request changed. Please wait for the newest bot prompt.")

    expires_at = ensure_utc(job.get("otp_expires_at"))
    if expires_at and expires_at <= now:
        if customer_window_elapsed(job, now):
            result = await jio_automation_jobs_col().update_one(_customer_otp_snapshot_query(job), {"$set": {
                "state": "manual_review", "failure_code": "customer_action_timeout",
                "failure_message": "The 15-minute customer input deadline ended; owner review is required.",
                "otp_idle_cleanup_pending": True, "updated_at": now},
                "$unset": {"otp_ciphertext": "", "prompt_lock_until": ""}})
            if not result.matched_count:
                await reply_request_changed()
                return True
            context.user_data["awaiting"] = None
            await message.reply_text("The customer input deadline ended. Your paid order has moved to owner review; no new OTP was sent.")
            return True
        expiry_requeues = int(job.get("otp_expiry_requeues") or 0)
        if expiry_requeues >= 1:
            result = await jio_automation_jobs_col().update_one(
                _customer_otp_snapshot_query(job),
                {"$set": {
                    "state": "manual_review",
                    "failure_code": "customer_otp_timeout",
                    "otp_idle_cleanup_pending": True,
                    "failure_message": "The customer did not send a valid Jio OTP in time.",
                    "updated_at": now,
                }, "$unset": {
                    "otp_ciphertext": "", "otp_expires_at": "", "prompt_lock_until": "",
                }, "$push": {
                    "audit": _audit("manual_review", "Second customer OTP window expired.", now),
                }},
            )
            if not result.matched_count:
                await reply_request_changed()
                return True
            context.user_data["awaiting"] = None
            await message.reply_text(
                "⌛ The second Jio OTP window also expired. This order has moved to manual support."
            )
            return True
        parked = await _park_for_customer_resend(
            job,
            now,
            "Customer OTP expired; waiting for customer-confirmed resend.",
        )
        if not parked:
            await reply_request_changed()
            return True
        context.user_data["awaiting"] = None
        await message.reply_text(
            "⌛ That OTP expired. Request one fresh OTP when you are ready; the bot will not resend automatically.",
            reply_markup=_resend_otp_markup(str(job["_id"]), job),
        )
        return True

    try:
        otp_ciphertext = encrypt_secret(otp)
    except Exception:
        logger.exception("Could not encrypt customer OTP for Jio job %s", job.get("_id"))
        result = await jio_automation_jobs_col().update_one(
            _customer_otp_snapshot_query(job),
            {"$set": {"state": "manual_review", "failure_code": "otp_encryption_unavailable",
                      "otp_idle_cleanup_pending": True, "updated_at": now}},
        )
        if not result.matched_count:
            await reply_request_changed()
            return True
        context.user_data["awaiting"] = None
        await message.reply_text("⚠️ Secure OTP storage is unavailable. An admin will complete this order manually.")
        return True

    if job.get("state") == "ready_verify_otp":
        queued = await _queue_otp_correction(job, otp_ciphertext, now)
        if queued is not None:
            context.user_data["awaiting"] = None
            await message.reply_text(
                "✅ Corrected OTP received securely. It will be entered as soon as the previous entry is cleared."
            )
            try:
                await message.delete()
            except Exception:
                pass
            return True
        # Clearing can finish between lookup and the correction CAS. Retry
        # against the now-waiting revision, never against a new generation.
        current = await jio_automation_jobs_col().find_one({
            "_id": job["_id"], "user_id": user.id,
            "job_source": {"$ne": "reseller_gateway"},
            "state": "awaiting_customer_otp", "otp_request_confirmed": True,
            "otp_generation": job.get("otp_generation"),
            "mobile_ciphertext": job.get("mobile_ciphertext"),
            "otp_expires_at": {"$gt": datetime.now(timezone.utc)},
            "otp_rejection_event_key": job.get("otp_rejection_event_key"),
        })
        if current is None:
            await message.reply_text("⏳ An OTP is already being processed or this request changed. Please follow the latest bot message.")
            return True
        job = current
        job["otp_correction_requires_clear"] = True

    submit_query = _customer_otp_snapshot_query(job)
    if isinstance(job.get("otp_expires_at"), datetime):
        submit_query["$and"] = [{"otp_expires_at": {"$gt": datetime.now(timezone.utc)}}]
    result = await jio_automation_jobs_col().update_one(
        submit_query,
        {"$set": {
            "state": "ready_verify_otp",
            "otp_ciphertext": otp_ciphertext,
            "otp_correction_requires_clear": bool(job.get("otp_correction_requires_clear")
                                                  or job.get("otp_retry_reason") == "incorrect_otp"),
            "otp_received_at": now,
            "otp_accepted_at": job.get("otp_accepted_at") or now,
            "customer_actions_closed_at": job.get("customer_actions_closed_at") or now,
            "customer_actions_closed_reason": "otp_accepted",
            "updated_at": now,
            "lease_until": None,
        }, "$unset": {
            **dict.fromkeys(OTP_CORRECTION_FIELDS, ""),
            "otp_rejection_event_key": "", "otp_rejection_generation": "",
            "otp_rejection_detected_at": "",
            "otp_input_clear_pending": "",
            "otp_verify_submit_started_at": "",
            "otp_verify_input_completed_at": "",
            "next_attempt_at": "",
            "failure_code": "",
            "failure_message": "",
        }, "$push": {"audit": _audit("ready_verify_otp", "Encrypted customer OTP received.", now)}},
    )
    if not result.matched_count:
        await reply_request_changed()
        return True

    context.user_data["awaiting"] = None
    try:
        await _send_job_customer(context, job,
            text="✅ OTP received securely. Activation is being prepared now.",
        )
    finally:
        try:
            await message.delete()
        except Exception:
            pass
    return True


async def jio_resend_otp_callback(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    """Customer-controlled resend: requeue exactly one fresh OTP request."""
    query = update.callback_query
    job_id = query.data.split(":", 1)[1]
    now = datetime.now(timezone.utc)
    job = await jio_automation_jobs_col().find_one({
        "_id": job_id,
        "user_id": query.from_user.id,
        "job_source": {"$ne": "reseller_gateway"},
    })
    if not job:
        await query.answer("This Jio request was not found.", show_alert=True)
        return
    if job.get("state") not in {"awaiting_customer_otp", "awaiting_customer_resend"} or (
            job.get("state") == "awaiting_customer_otp" and not confirmed_otp_request(job)):
        await query.answer(
            "This request has already moved to its next step.",
            show_alert=True,
        )
        return
    if customer_window_elapsed(job, now):
        await query.answer("The customer input deadline ended. This order needs owner review.", show_alert=True)
        return
    resend_count = job.get("otp_expiry_requeues", 0)
    if type(resend_count) is not int or resend_count < 0 or resend_count >= 1:
        await query.answer()
        await query.edit_message_text(
            "⌛ The fresh OTP window was already used. This order now needs manual support."
        )
        return

    tv_resend_plan = None
    if job.get("number_backend") == "tv":
        from workers.jio_tv_resend_handoff import plan_resend_authorization
        try:
            tv_resend_plan = plan_resend_authorization(job, user_id=query.from_user.id, now=now)
        except Exception:
            await query.answer("This TV request is held for owner review.", show_alert=True)
            return

    result = await jio_automation_jobs_col().update_one(
        {
            "_id": job_id,
            "user_id": query.from_user.id,
            "job_source": {"$ne": "reseller_gateway"},
            "state": job["state"],
            "otp_generation": job.get("otp_generation"),
            "mobile_ciphertext": job.get("mobile_ciphertext"),
            "$and": [
                {"$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
                *([{"customer_action_deadline_at": {"$gt": now}}] if job.get("customer_action_deadline_at") else []),
                *([tv_resend_plan.query] if tv_resend_plan is not None else []),
            ],
            "$or": [
                {"otp_expiry_requeues": {"$exists": False}},
                {"otp_expiry_requeues": {"$lt": 1}},
            ],
        },
        {
            "$set": {
                "state": "ready_request_otp",
                "updated_at": now,
                "job_expires_at": now + timedelta(seconds=JIO_JOB_TIMEOUT_SECONDS),
                **(tv_resend_plan.update["$set"] if tv_resend_plan is not None else {}),
            },
            "$inc": {"otp_expiry_requeues": 1},
            "$unset": {
                "otp_ciphertext": "", "otp_expires_at": "", "otp_retry_reason": "",
                # TV history admission must see evidence of an unproven prior
                # Submit. Preserve metadata until its journal is evaluated;
                # erasing it here could make unknown look never-submitted.
                **({"otp_verify_submit_started_at": "", "otp_verify_input_completed_at": "",
                    "otp_submit_started_at": ""} if tv_resend_plan is None else {}),
                **dict.fromkeys(OTP_CORRECTION_FIELDS, ""),
                "otp_rejection_event_key": "", "otp_rejection_generation": "",
                "otp_rejection_detected_at": "", "otp_input_clear_pending": "",
                **dict.fromkeys(OTP_PROVIDER_RECOVERY_FIELDS, ""),
                "otp_idle_cleanup_pending": "", "otp_idle_cleanup_done_at": "",
                "otp_postcheck_pending": "", "otp_postcheck_error_retries": "",
                "otp_request_confirmed": "",
                "otp_request_warning": "",
                "resend_available_at": "",
                "resend_notice_sent_at": "",
                "cooldown_notice_sent_at": "",
                "failure_code": "",
                "failure_message": "",
                "recovery_state": "",
                "recovery_started_at": "",
                "recovery_deadline": "",
                "next_attempt_at": "",
            },
            "$push": {"audit": _audit(
                "ready_request_otp",
                "Customer requested the single allowed fresh OTP.",
                now,
            )},
        },
    )
    if not result.matched_count:
        await query.answer("The request changed; please open the newest bot message.", show_alert=True)
        return
    context.user_data["awaiting"] = None
    await query.answer("Fresh OTP queued.")
    await query.edit_message_text(
        f"✅ Fresh Jio OTP request queued\n\n{private_job_header(job)}\n\n"
        "The bot will confirm when MyJio opens the OTP screen."
    )


def _otp_rejection_metadata(job: dict, now: datetime) -> dict:
    """Expose only a current, leased rejection event; never an OTP or phone."""
    generation = job.get("otp_generation")
    event_generation = job.get("otp_rejection_generation")
    event_key = job.get("otp_rejection_event_key")
    expires = job.get("otp_expires_at")
    lease_until = job.get("lease_until")
    invalid_total = job.get("invalid_otp_entries_total", job.get("invalid_otp_entries", 0))
    invalid_total = 0 if invalid_total is None else invalid_total
    hold_count = job.get("otp_hold_count", 0)
    hold_count = 0 if hold_count is None else hold_count
    if (job.get("state") != "ready_verify_otp"
            or job.get("otp_input_clear_pending") is not True
            or type(generation) is not int or generation < 0
            or type(event_generation) is not int or event_generation != generation
            or not isinstance(event_key, str)
            or re.fullmatch(rf"{generation}:[1-9][0-9]{{0,3}}", event_key) is None
            or type(invalid_total) is not int or invalid_total < 0
            or event_key != f"{generation}:{invalid_total + 1}"
            or invalid_total + 1 >= 6
            or type(hold_count) is not int or hold_count < 0
            or (invalid_total + 1 >= 4 and not hold_count)
            or not confirmed_otp_request(job)
            or not isinstance(expires, datetime) or ensure_utc(expires) <= now
            or not isinstance(lease_until, datetime) or ensure_utc(lease_until) <= now
            or not isinstance(job.get("lease_owner"), str) or not job["lease_owner"]
            or "customer_cancelled_at" in job
            or job.get("customer_cancel_refund_pending") is True):
        return {}
    return {"otp_rejection_event_key": event_key,
            "otp_rejection_generation": generation, "otp_input_clear_pending": True}


OTP_CORRECTION_FIELDS = (
    "otp_correction_ciphertext", "otp_correction_event_key",
    "otp_correction_generation", "otp_correction_mobile_ciphertext",
    "otp_correction_received_at",
)


def _otp_processing_guidance(job: dict) -> str:
    """Consume numeric replies even when no new code can safely be accepted."""
    if job.get("otp_correction_ciphertext"):
        return (
            "⏳ A corrected OTP is already saved securely. Please wait while the previous "
            "entry is cleared and that code is verified; do not send another OTP yet."
        )
    total = job.get("invalid_otp_entries_total", job.get("invalid_otp_entries", 0))
    if job.get("otp_input_clear_pending") is True and type(total) is int:
        if total >= 5:
            return "⏳ The incorrect-OTP limit was reached. This order needs manual support; please wait for its status update."
        if total >= 3 and not job.get("otp_hold_count"):
            return (
                "⏸ Repeated incorrect OTPs were detected. This order is moving to a temporary "
                "pause of at most 30 minutes. Do not send another OTP until the bot asks."
            )
    return "⏳ Your OTP or activation is already being processed. Please wait for the order update; do not send another OTP yet."


def _otp_retry_event_key(job: dict) -> str | None:
    """A completed rejection event is useful for notice dedupe, not OTP input."""
    generation = job.get("otp_generation")
    event = job.get("otp_rejection_event_key")
    if (job.get("state") == "awaiting_customer_otp"
            and job.get("otp_retry_reason") == "incorrect_otp"
            and type(generation) is int and generation >= 0
            and job.get("otp_rejection_generation") == generation
            and isinstance(event, str)
            and re.fullmatch(rf"{generation}:[1-9][0-9]{{0,3}}", event)):
        return event
    return None


async def _queue_otp_correction(
    job: dict, ciphertext: str, now: datetime, *, external_key: str | None = None,
) -> dict | None:
    """Buffer one encrypted reply without mutating the worker's owned attempt."""
    metadata = _otp_rejection_metadata(job, now)
    if not metadata or not job.get("mobile_ciphertext") or not job.get("otp_ciphertext"):
        return None
    query = {
        "_id": job["_id"], "state": "ready_verify_otp", **metadata,
        "job_source": job.get("job_source"), "user_id": job.get("user_id"),
        "otp_request_confirmed": True,
        "failure_code": {"$nin": sorted(BLOCKED_OTP_REQUEST_FAILURES)},
        "otp_generation": job["otp_generation"],
        "mobile_ciphertext": job["mobile_ciphertext"],
        "otp_ciphertext": job["otp_ciphertext"],
        "lease_owner": job["lease_owner"],
        "lease_until": {"$type": "date", "$gt": now},
        "otp_expires_at": job["otp_expires_at"],
        "customer_cancelled_at": {"$exists": False},
        "customer_cancel_refund_pending": {"$ne": True},
        "otp_correction_ciphertext": {"$exists": False},
        "$and": [{"lease_until": {"$gt": now}}, {"otp_expires_at": {"$gt": now}}],
    }
    for field in ("device_fencing_token", "cycle_number", "job_kind",
                  "invalid_otp_entries_total", "invalid_otp_entries", "otp_hold_count"):
        if field in job:
            query[field] = job[field]
    fields = {
        "otp_correction_ciphertext": ciphertext,
        "otp_correction_event_key": metadata["otp_rejection_event_key"],
        "otp_correction_generation": job["otp_generation"],
        "otp_correction_mobile_ciphertext": job["mobile_ciphertext"],
        "otp_correction_received_at": now, "updated_at": now,
    }
    if external_key is not None:
        fields["last_external_otp_key"] = external_key
    return await jio_automation_jobs_col().find_one_and_update(
        query, {"$set": fields, "$push": {"audit": _audit(
            "ready_verify_otp", "Encrypted corrected OTP buffered while clearing the rejected entry.", now,
        )}}, return_document=ReturnDocument.AFTER,
    )


async def _notify_otp_rejection(context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime) -> None:
    """Ask once, before clearing; replies are buffered separately from the attempt."""
    metadata = _otp_rejection_metadata(job, now)
    if (not metadata or job.get("job_source") == "reseller_gateway"
            or job.get("otp_correction_ciphertext")):
        return
    event_key = metadata["otp_rejection_event_key"]
    lock_until = now + timedelta(minutes=1)
    snapshot = {
        "_id": job["_id"], "job_source": {"$ne": "reseller_gateway"},
        "state": "ready_verify_otp", "otp_generation": metadata["otp_rejection_generation"],
        **metadata, "otp_expires_at": job["otp_expires_at"],
        "lease_owner": job["lease_owner"], "lease_until": {"$type": "date", "$gt": now},
        "otp_correction_ciphertext": {"$exists": False},
        "customer_cancelled_at": {"$exists": False},
        "customer_cancel_refund_pending": {"$ne": True},
    }
    if job.get("device_fencing_token") is not None:
        snapshot["device_fencing_token"] = job["device_fencing_token"]
    for field in ("otp_rejection_detected_at", "cycle_number", "job_kind",
                  "mobile_ciphertext", "otp_ciphertext"):
        if field in job:
            snapshot[field] = job[field]
    claimed = await jio_automation_jobs_col().find_one_and_update({
        **snapshot, "otp_rejection_notice_event_key": {"$ne": event_key},
        "$or": [{"otp_rejection_notice_lock_event_key": {"$ne": event_key}},
                {"otp_rejection_notice_lock_until": None},
                {"otp_rejection_notice_lock_until": {"$lte": now}}],
    }, {"$set": {"otp_rejection_notice_lock_until": lock_until,
                 "otp_rejection_notice_lock_event_key": event_key}},
        return_document=ReturnDocument.AFTER)
    if claimed is None:
        return
    lock_query = {"_id": job["_id"], "otp_rejection_notice_lock_event_key": event_key,
                  "otp_rejection_notice_lock_until": lock_until}
    try:
        # Clearing may have completed while this job waited for the notice
        # claim. Re-read its exact revision immediately before Telegram I/O.
        current = await jio_automation_jobs_col().find_one({
            **snapshot, "otp_rejection_notice_lock_until": lock_until,
            "otp_rejection_notice_lock_event_key": event_key,
        })
        if current is None or not _otp_rejection_metadata(current, datetime.now(timezone.utc)):
            return
        await _send_job_customer(context, current,
            text=("❌ Incorrect Jio OTP.\n\n"
                  f"{private_job_header(current)}\n"
                  "Re-enter the correct 6-digit Jio OTP now. The previous entry is being cleared "
                  "in the background; the bot will not generate another OTP.\n\n"
                  "Never send a bank, card, UPI, or payment OTP here."),
        )
        await jio_automation_jobs_col().update_one(lock_query, {
            "$set": {"otp_rejection_notice_event_key": event_key,
                      "otp_rejection_notice_sent_at": datetime.now(timezone.utc)},
        })
    except Exception as exc:  # noqa: BLE001 - always release this advisory claim on delivery failure.
        # Exception text can contain request data; log only its type.
        logger.warning("Could not send Jio rejection notice (%s)", type(exc).__name__)
    finally:
        await jio_automation_jobs_col().update_one(
            lock_query, {"$unset": {"otp_rejection_notice_lock_until": "",
                                    "otp_rejection_notice_lock_event_key": ""}},
        )


async def _prompt_for_otp(context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime) -> None:
    if not confirmed_otp_request(job):
        return
    generation = int(job.get("otp_generation") or 0)
    retry_event = _otp_retry_event_key(job)
    if retry_event:
        # The early sender retains an event lock across the worker's state
        # transition. Do not race its Telegram send/ack with a late prompt.
        if job.get("otp_rejection_notice_event_key") == retry_event:
            await jio_automation_jobs_col().update_one({
                "_id": job["_id"], "state": "awaiting_customer_otp",
                "otp_generation": generation, "otp_rejection_event_key": retry_event,
                "otp_rejection_notice_event_key": retry_event,
            }, {"$set": {"prompt_generation": generation},
                "$unset": {"otp_retry_reason": "", "prompt_lock_until": ""}})
            return
        rejection_lock = ensure_utc(job.get("otp_rejection_notice_lock_until"))
        if (job.get("otp_rejection_notice_lock_event_key") == retry_event
                and rejection_lock and rejection_lock > now):
            return
    lock_until = now + timedelta(minutes=1)
    claimed = await jio_automation_jobs_col().find_one_and_update(
        {
            "_id": job["_id"],
            "state": "awaiting_customer_otp",
            "otp_request_confirmed": True,
            "failure_code": {"$nin": sorted(BLOCKED_OTP_REQUEST_FAILURES)},
            "otp_generation": generation,
            "prompt_generation": {"$ne": generation},
            **({"otp_rejection_notice_event_key": {"$ne": retry_event}, "$and": [{"$or": [
                {"otp_rejection_notice_lock_event_key": {"$ne": retry_event}},
                {"otp_rejection_notice_lock_until": None},
                {"otp_rejection_notice_lock_until": {"$lte": now}},
            ]}]} if retry_event else {}),
            "$or": [
                {"prompt_lock_until": {"$exists": False}},
                {"prompt_lock_until": None},
                {"prompt_lock_until": {"$lte": now}},
            ],
        },
        {"$set": {"prompt_lock_until": lock_until, "updated_at": now}},
        return_document=ReturnDocument.AFTER,
    )
    if claimed is None or not confirmed_otp_request(claimed):
        return
    retrying_incorrect_otp = claimed.get("otp_retry_reason") == "incorrect_otp"
    try:
        await _send_job_customer(context, claimed,
            text=(
                (
                    "❌ That Jio OTP was not accepted.\n\n"
                    f"{private_job_header(claimed)}\n"
                    "Re-enter the correct 6-digit Jio OTP for the same request. "
                    "The bot will not generate another OTP for this correction.\n\n"
                )
                if retrying_incorrect_otp
                else (
                    "🔐 Jio verification OTP required\n\n"
                    f"{private_job_header(claimed)}\n"
                    "Jio OTP has been sent to the number above.\n\n"
                    + ("MyJio rejected the previous request; use only the latest OTP.\n\n"
                       if claimed.get("otp_postcheck_error_retries") else "")
                    + "Reply with the 6-digit Jio OTP before your customer input deadline. "
                    "The order has 15 minutes of customer input time; device queue wait is excluded. "
                    "After you reply, activation usually takes about 2–4 minutes. "
                )
            ) + "Never send a bank, card, UPI, or payment OTP here.",
            reply_markup=_change_mobile_markup(str(claimed["_id"]), claimed),
        )
    except Exception:
        await jio_automation_jobs_col().update_one(
            {"_id": claimed["_id"], "prompt_lock_until": lock_until},
            {"$unset": {"prompt_lock_until": ""}},
        )
        return

    await jio_automation_jobs_col().update_one(
        {"_id": claimed["_id"], "state": "awaiting_customer_otp", "otp_request_confirmed": True,
         "otp_generation": generation},
        {"$set": {"prompt_generation": generation, "otp_prompt_sent_at": now},
         "$unset": {"prompt_lock_until": "", "otp_retry_reason": ""}},
    )
    # Do not depend on Application.user_data here: it is intentionally
    # in-memory and may be read-only from a JobQueue callback. The catalog text
    # router resolves the outstanding job from Mongo, so OTP replies remain
    # restart-safe without mutating PTB internals.
    _refresh_private_paid_alert(context, claimed["order_id"], "awaiting_customer_otp")


def _otp_hold_text(job: dict, now: datetime) -> str:
    until = job.get("otp_hold_until")
    remaining = ""
    hold_ended = False
    if isinstance(until, datetime):
        hold_ended = ensure_utc(until) <= now
        minutes = max(0, min(30, int((ensure_utc(until) - now).total_seconds() + 59) // 60))
        remaining = f"Remaining hold: about {minutes} minute(s).\n\n"
    if hold_ended:
        return (
            "⏳ Pause ended; waiting for the next free device slot\n\n"
            f"{private_job_header(job)}\n\n"
            "The temporary pause after four incorrect OTP entries has ended. "
            "The bot will resume at the next free slot without interrupting an active customer.\n\n"
            "Do not send another OTP until the bot asks. Only two further incorrect entries are allowed "
            "before manual support is required. If the old OTP expired, use the fresh-OTP button when offered."
        )
    return (
        "⏸ Order temporarily paused\n\n"
        f"{private_job_header(job)}\n\n"
        "Four incorrect OTP entries temporarily locked this order. Other pending orders can finish first. "
        "The hold lasts at most 30 minutes and may end earlier when the queue is empty. "
        "An active customer's order will not be interrupted.\n\n"
        f"{remaining}Do not send another OTP until the bot asks. "
        "Only two further incorrect entries are allowed before manual support is required."
    )


async def _notify_otp_hold(context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime) -> None:
    lock_until = now + timedelta(minutes=1)
    claimed = await jio_automation_jobs_col().find_one_and_update({
        "_id": job["_id"], "job_source": {"$ne": "reseller_gateway"}, "state": "otp_retry_hold",
        "otp_generation": job.get("otp_generation"), "otp_hold_started_at": job.get("otp_hold_started_at"),
        "otp_hold_notice_sent_at": {"$exists": False},
        "$or": [{"otp_hold_notice_lock_until": None}, {"otp_hold_notice_lock_until": {"$lte": now}}],
    }, {"$set": {"otp_hold_notice_lock_until": lock_until}}, return_document=ReturnDocument.AFTER)
    if claimed is None:
        return
    try:
        await _send_job_customer(context, claimed, text=_otp_hold_text(claimed, now))
    except Exception as exc:
        logger.warning("Could not send Jio hold notice (%s)", type(exc).__name__)
        await jio_automation_jobs_col().update_one(
            {"_id": claimed["_id"], "otp_hold_notice_lock_until": lock_until},
            {"$unset": {"otp_hold_notice_lock_until": ""}},
        )
        return
    await jio_automation_jobs_col().update_one(
        {"_id": claimed["_id"], "state": "otp_retry_hold", "otp_generation": job.get("otp_generation"),
         "otp_hold_started_at": job.get("otp_hold_started_at"), "otp_hold_notice_lock_until": lock_until},
        {"$set": {"otp_hold_notice_sent_at": now}, "$unset": {"otp_hold_notice_lock_until": ""}},
    )


async def _notify_same_mobile_reuse(
    context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime
) -> None:
    """Tell the customer once when MyJio safely skips an unnecessary OTP."""
    lock_until = now + timedelta(minutes=1)
    claimed = await jio_automation_jobs_col().find_one_and_update(
        {
            "_id": job["_id"],
            "state": {"$in": ["ready_stb", "completed", "delivered"]},
            "same_mobile_reused_at": {"$exists": True},
            "same_mobile_notice_sent_at": {"$exists": False},
            "$or": [
                {"same_mobile_notice_lock_until": {"$exists": False}},
                {"same_mobile_notice_lock_until": None},
                {"same_mobile_notice_lock_until": {"$lte": now}},
            ],
        },
        {"$set": {
            "same_mobile_notice_lock_until": lock_until,
            "updated_at": now,
        }},
        return_document=ReturnDocument.AFTER,
    )
    if claimed is None:
        return
    try:
        await _send_job_customer(context, claimed,
            text=(
                "✅ Activation started without OTP\n\n"
                f"{private_job_header(claimed)}\n\n"
                "The requested mobile number is already registered with this "
                "JioFiber account, so no OTP is required. Your activation is "
                "continuing automatically."
            ),
        )
    except Exception:
        await jio_automation_jobs_col().update_one(
            {
                "_id": claimed["_id"],
                "same_mobile_notice_lock_until": lock_until,
                "same_mobile_notice_sent_at": {"$exists": False},
            },
            {"$unset": {"same_mobile_notice_lock_until": ""}},
        )
        return
    await jio_automation_jobs_col().update_one(
        {
            "_id": claimed["_id"],
            "same_mobile_notice_lock_until": lock_until,
            "same_mobile_notice_sent_at": {"$exists": False},
        },
        {
            "$set": {
                "same_mobile_notice_sent_at": now,
                "updated_at": now,
            },
            "$unset": {"same_mobile_notice_lock_until": ""},
        },
    )


async def _notify_tv_activation_step(
    context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime
) -> None:
    """Compatibility no-op: never send an intermediate checkpoint notice.

    The reconciler uses the persisted activation checkpoint to send the one
    standard receipt through the durable order-completion path instead.
    """
    return


def _completed_jio_account_details(job: dict, order: dict) -> str:
    """Build final Jio copy after the worker's durable activation checkpoint."""
    app_name = JIO_TARGET_APPS.get(str(job.get("target_app") or ""), "Jio OTT")
    mobile = None
    if job.get("mobile_ciphertext"):
        try:
            mobile = normalize_indian_mobile(decrypt_secret(job["mobile_ciphertext"]))
        except Exception:
            # Never log the ciphertext or customer-entered value.
            logger.warning("Could not read completed Jio mobile for job %s", job.get("_id"))
    if mobile is None:
        mobile = normalize_indian_mobile(order.get("buyer_info"))
    lines = [f"{app_name} access refresh is complete."]
    if mobile:
        lines.append(f"Registered mobile: {mobile}")
        lines.append(
            f"Open {app_name} and sign in using this registered mobile number to check your access."
        )
    else:
        lines.append(
            f"Open {app_name} and sign in using your registered mobile number to check your access."
        )
    return "\n".join(lines)


def _has_tv_activation_checkpoint(job: dict, now: datetime) -> bool:
    """Only a persisted worker datetime is proof, never an Open/state flag."""
    checkpoint = job.get("tv_activation_step_at")
    return isinstance(checkpoint, datetime) and ensure_utc(checkpoint) <= ensure_utc(now)


def _delivery_job_filter(job: dict) -> dict:
    """Fence bot writes to its claim and the logical cycle of a reused job."""
    query = {
        "_id": job["_id"], "bot_lock_until": job.get("bot_lock_until"),
        "job_kind": job.get("job_kind"),
        "state": {"$in": ["ready_stb", *RESOLUTION_STATES]},
    }
    if job.get("job_kind") == "monthly_activation":
        query.update({"job_kind": "monthly_activation", "cycle_number": job.get("cycle_number")})
    return query


async def _release_delivery_lock(job: dict) -> None:
    await jio_automation_jobs_col().update_one(
        _delivery_job_filter(job), {"$unset": {"bot_lock_until": ""}},
    )


async def _mark_activation_delivered(job: dict, now: datetime, *, activation_early: bool) -> None:
    fields = {"activation_delivery_done_at": job.get("activation_delivery_done_at") or now}
    if job.get("job_kind") == "monthly_activation":
        fields["activation_delivery_cycle"] = max(2, int(job.get("cycle_number") or 2))
    unset = {"bot_lock_until": ""}
    if not activation_early:
        fields.update({
            "bot_handled_at": now, "state": "delivered", "updated_at": now,
            "purge_at": now + timedelta(days=90),
        })
        unset.update({"mobile_ciphertext": "", "otp_ciphertext": "",
                      **dict.fromkeys(OTP_CORRECTION_FIELDS, "")})
    # The early path must not change state, lease/fence, secrets or purge_at:
    # the same worker still owns ready_stb while closing and cleaning the TV.
    await jio_automation_jobs_col().update_one(
        _delivery_job_filter(job),
        {"$set": fields, "$unset": unset, "$push": {
            "audit": _audit(
                "activation_delivered" if activation_early else "delivered",
                "Activation fulfilled; worker cleanup continues." if activation_early
                else "Order activation delivery finalized after worker cleanup.", now,
            ),
        }},
    )


async def _notify_tv_cleanup_attention(
    context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime, *, reason: str | None = None,
) -> None:
    if reason is None and job.get("tv_cleanup_state") != "needs_attention":
        return
    claimed = await jio_automation_jobs_col().update_one(
        {**_delivery_job_filter(job), "tv_cleanup_notice_sent_at": {"$exists": False}},
        {"$set": {"tv_cleanup_notice_sent_at": now}},
    )
    if not claimed.matched_count:
        return
    reason = reason or str(
        job.get("tv_cleanup_failure_message") or job.get("tv_cleanup_failure_code")
        or "TV cleanup needs attention"
    )
    await _notify_admins(
        context,
        "⚠️ Jio TV cleanup needs attention\n\n"
        f"{private_job_header(job)}\n"
        "The activation checkpoint was reached. Do not redeliver or charge the customer.\n"
        f"Reason: {reason[:300]}",
    )


async def _skip_unclaimable_delivery(job: dict, now: datetime, *, activation_early: bool) -> None:
    if activation_early:
        await _release_delivery_lock(job)
        return
    await jio_automation_jobs_col().update_one(
        _delivery_job_filter(job),
        {"$set": {"bot_handled_at": now, "failure_code": "order_not_claimable",
                  "purge_at": now + timedelta(days=90)},
         "$unset": {"mobile_ciphertext": "", "otp_ciphertext": "", "bot_lock_until": "",
                    **dict.fromkeys(OTP_CORRECTION_FIELDS, "")}},
    )


async def _send_monthly_activation_completion(
    context: ContextTypes.DEFAULT_TYPE, job: dict, order: dict, now: datetime,
    *, cycle: int, total: int, next_at: datetime | None,
) -> bool:
    """Claim one logical cycle's notice, with durable retries after send failure."""
    path = f"monthly_activation_notifications.{cycle}"
    lock_until = now + timedelta(minutes=2)
    claimed = await orders_col().update_one(
        {
            "_id": order["_id"], "status": "completed",
            "monthly_activation_completed": {"$gte": cycle},
            f"{path}.sent_at": {"$exists": False},
            "$or": [
                {f"{path}.lock_until": {"$exists": False}},
                {f"{path}.lock_until": None},
                {f"{path}.lock_until": {"$lte": now}},
            ],
        },
        {"$set": {f"{path}.state": "sending", f"{path}.lock_until": lock_until}},
    )
    if not claimed.matched_count:
        latest = await orders_col().find_one({"_id": order["_id"]})
        notice = ((latest or {}).get("monthly_activation_notifications") or {}).get(str(cycle)) or {}
        return isinstance(notice.get("sent_at"), datetime)
    try:
        await _send_job_customer(context, job,
            text=(
                "✅ Monthly activation completed\n\n"
                f"{private_job_header(job)}\n"
                f"Activation: {cycle}/{total}\n\n"
                + (
                    "Your next prepaid activation will appear before its due date."
                    if next_at else "All prepaid activations for this order are complete."
                )
            ),
        )
    except Exception as exc:
        logger.warning("Could not notify monthly activation completion for %s", order["_id"])
        await orders_col().update_one(
            {"_id": order["_id"], f"{path}.lock_until": lock_until},
            {"$set": {f"{path}.state": "retry", f"{path}.last_error": type(exc).__name__},
             "$unset": {f"{path}.lock_until": ""}},
        )
        return False
    saved = await orders_col().update_one(
        {"_id": order["_id"], f"{path}.lock_until": lock_until},
        {"$set": {f"{path}.state": "sent", f"{path}.sent_at": now},
         "$unset": {f"{path}.lock_until": "", f"{path}.last_error": ""}},
    )
    if saved.matched_count:
        return True
    latest = await orders_col().find_one({"_id": order["_id"]})
    notice = ((latest or {}).get("monthly_activation_notifications") or {}).get(str(cycle)) or {}
    return isinstance(notice.get("sent_at"), datetime)


async def _resolve_completed(
    context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime, *, activation_early: bool = False,
) -> bool:
    if activation_early:
        if job.get("state") not in {"ready_stb", *RESOLUTION_STATES} or not (
            _has_tv_activation_checkpoint(job, now)
            or isinstance(job.get("activation_delivery_done_at"), datetime)
        ):
            return False
    elif job.get("state") != "completed":
        return False
    from utils.delivery import complete_automated_manual_order

    order = await orders_col().find_one({"_id": job["order_id"]})
    if order is None:
        await _skip_unclaimable_delivery(job, now, activation_early=activation_early)
        return False
    already_delivered = isinstance(job.get("activation_delivery_done_at"), datetime)
    # A completed activation never overrides a later owner cancellation/refund.
    # Its terminal job can still finish without replaying customer accounting.
    if already_delivered:
        if not activation_early:
            await _notify_tv_cleanup_attention(context, job, now)
            await _mark_activation_delivered(job, now, activation_early=False)
        else:
            await _release_delivery_lock(job)
        return True
    current_job = order.get("jio_automation_job_id")
    if (
        current_job not in {None, job["_id"]}
        or (activation_early and current_job != job["_id"])
        or (activation_early and order.get("user_id") != job.get("user_id"))
        or order.get("status") not in {"processing", "completed"}
        or (activation_early and order.get("fulfillment_mode") != "jio_stb")
    ):
        await _skip_unclaimable_delivery(job, now, activation_early=activation_early)
        return False
    if job.get("job_kind") == "monthly_activation":
        cycle = max(2, int(job.get("cycle_number") or 2))
        total = max(cycle, int(job.get("cycle_total") or cycle))
        started_at = ensure_utc(
            order.get("monthly_activation_started_at") or order.get("completed_at")
        ) or now
        next_at = started_at + timedelta(days=30 * cycle) if cycle < total else None
        advanced = await orders_col().update_one(
            {
                "_id": order["_id"],
                "status": "completed",
                "monthly_activation_completed": cycle - 1,
                "monthly_activation_queued_cycle": cycle,
            },
            {"$set": {
                "monthly_activation_completed": cycle,
                "monthly_activation_state": "scheduled" if next_at else "complete",
                "monthly_activation_next_at": next_at,
                "monthly_activation_last_completed_at": now,
                "monthly_activation_last_error": None,
                "jio_automation_state": "completed",
                "jio_automation_completed_at": job.get("tv_activation_step_at") or job.get("completed_at") or now,
            }, "$unset": {"monthly_activation_queued_cycle": ""}},
        )
        if not advanced.matched_count:
            latest = await orders_col().find_one({"_id": order["_id"]})
            if not latest or latest.get("status") != "completed":
                await _skip_unclaimable_delivery(job, now, activation_early=activation_early)
                return False
            if int(latest.get("monthly_activation_completed") or 0) < cycle:
                await _release_delivery_lock(job)
                return False
        if not await _send_monthly_activation_completion(
            context, job, order, now, cycle=cycle, total=total, next_at=next_at,
        ):
            await _release_delivery_lock(job)
            return False
        if not activation_early:
            await _notify_tv_cleanup_attention(context, job, now)
        await _mark_activation_delivered(job, now, activation_early=activation_early)
        return True
    if order.get("status") == "completed":
        completed = True
    else:
        completed = await complete_automated_manual_order(
            order["_id"],
            _completed_jio_account_details(job, order),
            order.get("fulfillment_duration") or "1 Month",
            context,
        )
    if not completed:
        await _release_delivery_lock(job)
        return False
    await orders_col().update_one(
        {"_id": order["_id"], "status": "completed"},
        {"$set": {
            "jio_automation_state": "completed",
            "jio_automation_completed_at": job.get("tv_activation_step_at") or job.get("completed_at") or now,
        }},
    )
    if not activation_early:
        await _notify_tv_cleanup_attention(context, job, now)
    await _mark_activation_delivered(job, now, activation_early=activation_early)
    return True


async def _resolve_manual_review(context: ContextTypes.DEFAULT_TYPE, job: dict, now: datetime) -> None:
    # Compatibility with older workers that reported a cleanup error as a
    # failed activation. A durable activation must never requeue delivery or
    # send a contradictory customer failure notice.
    if _has_tv_activation_checkpoint(job, now) or isinstance(job.get("activation_delivery_done_at"), datetime):
        reason = str(job.get("failure_message") or job.get("failure_code") or "TV cleanup needs review")
        await _resolve_completed(context, {
            **job, "state": "completed", "tv_cleanup_state": "needs_attention",
            "tv_cleanup_failure_message": reason,
        }, now)
        return
    from utils.delivery import notify_manual_order_staff

    reason = str(job.get("failure_message") or job.get("failure_code") or "Local automation needs review")
    provider_limit_notice = (
        "MyJio has reached its OTP request limit. Please wait; the bot will not "
        "send more OTP requests. The admin will help with this order."
        if job.get("failure_code") in {
            "provider_otp_limit", "provider_otp_cooldown_exhausted",
        } else None
    )
    if job.get("job_kind") == "monthly_activation":
        cycle = max(2, int(job.get("cycle_number") or 2))
        total = max(cycle, int(job.get("cycle_total") or cycle))
        await orders_col().update_one(
            {
                "_id": job["order_id"],
                "status": "completed",
                "monthly_activation_queued_cycle": cycle,
            },
            {"$set": {
                "monthly_activation_state": "manual_review",
                "monthly_activation_last_error": reason[:300],
            }, "$unset": {"monthly_activation_queued_cycle": ""}},
        )
        try:
            await _send_job_customer(context, job,
                text=(
                    "⚠️ Automatic monthly activation paused\n\n"
                    f"{private_job_header(job)}\n"
                    f"Activation: {cycle}/{total}\n\n"
                    + (provider_limit_notice or "Your original paid order is safe. The admin will complete this monthly activation manually.")
                ),
            )
        except Exception:
            logger.warning("Could not notify customer about monthly Jio fallback")
        await _notify_admins(
            context,
            "⚠️ Monthly Jio activation needs manual help\n\n"
            f"{private_job_header(job)}\n"
            f"Activation: {cycle}/{total}\n"
            f"Reason: {reason[:300]}",
        )
        await jio_automation_jobs_col().update_one(
            {"_id": job["_id"]},
            {"$set": {
                "bot_handled_at": now,
                "updated_at": now,
                "purge_at": now + timedelta(days=90),
            }, "$unset": {
                "mobile_ciphertext": "", "otp_ciphertext": "", "bot_lock_until": "",
            }, "$push": {
                "audit": _audit(job.get("state", "manual_review"), "Monthly activation moved to manual help.", now),
            }},
        )
        return
    await orders_col().update_one(
        {"_id": job["order_id"], "status": "processing", "fulfillment_mode": "jio_stb"},
        {"$set": {
            "status": "pending",
            "fulfillment_mode": "manual",
            "jio_automation_state": "manual_review",
            "jio_automation_fallback_reason": reason[:300],
            "fiber_paid_notice_pending": True,
        }},
    )
    order = await orders_col().find_one({"_id": job["order_id"]})
    if order and order.get("status") == "pending":
        _refresh_private_paid_alert(context, order["_id"])
        await notify_manual_order_staff(context, order)
        try:
            await _send_job_customer(context, job,
                text=(
                    "⚠️ Automatic activation paused.\n\n"
                    f"{private_job_header(job)}\n"
                    + (provider_limit_notice or "Your paid order is safe and has moved to manual delivery. "
                     "The admin will complete it from the order chat.")
                ),
            )
        except Exception:
            logger.warning("Could not notify customer about Jio manual fallback")
        await _notify_admins(
            context,
            "⚠️ Jio automation needs manual delivery\n\n"
            f"{private_job_header(job)}\n"
            f"Reason: {reason[:300]}",
        )
    await jio_automation_jobs_col().update_one(
        {"_id": job["_id"]},
        {"$set": {
            "bot_handled_at": now,
            "updated_at": now,
            "purge_at": now + timedelta(days=90),
        },
         "$unset": {"mobile_ciphertext": "", "otp_ciphertext": "", "bot_lock_until": ""},
         "$push": {"audit": _audit(job.get("state", "manual_review"), "Moved to manual delivery.", now)}},
    )


async def reconcile_jio_automation_jobs(context: ContextTypes.DEFAULT_TYPE) -> None:
    """Prompt for OTPs and reconcile local-worker results without blocking updates."""
    # Money already owed remains retryable even if device automation is OFF.
    now = datetime.now(timezone.utc)
    refund_pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"}, "job_kind": {"$ne": "monthly_activation"},
        "state": "cancelled", "pre_otp_cancel_confirmed": True,
        "$and": [
            {"$or": [{"customer_cancel_refund_pending": True}, {"customer_cancel_notice_sent_at": None},
                     {"customer_cancel_owner_notice_pending": True}]},
            {"$or": [{"customer_cancel_refund_retry_at": None}, {"customer_cancel_refund_retry_at": {"$lte": now}}]},
        ],
    }).sort("updated_at", 1).limit(10).to_list(length=10)
    for job in refund_pending:
        try:
            await _settle_customer_cancel_refund(context, job)
        except Exception:
            logger.exception("Could not resume customer Jio refund for %s", job.get("order_id"))
    if not JIO_AUTOMATION_ENABLED:
        return
    legacy = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": {"$in": ["awaiting_customer_otp", "awaiting_customer_resend", "otp_retry_hold", "ready_verify_otp"]},
        "customer_action_deadline_at": None, "otp_request_confirmed": True,
    }).limit(20).to_list(length=20)
    for candidate in legacy:
        await _upgrade_customer_window(candidate, now)
    await jio_automation_jobs_col().update_many({
        "state": {"$in": ["awaiting_customer_otp", "awaiting_customer_resend", "otp_retry_hold"]},
        "customer_action_deadline_at": {"$type": "date", "$lte": now},
    }, {"$set": {"state": "manual_review", "failure_code": "customer_action_timeout",
                  "failure_message": "The 15-minute customer input deadline ended; owner review is required.",
                  "otp_idle_cleanup_pending": True, "updated_at": now},
        "$unset": {"otp_ciphertext": "", "prompt_lock_until": "", "otp_expires_at": ""}})
    pending_mobile_sync = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "mobile_order_sync_pending": True,
        "mobile_ciphertext": {"$exists": True},
    }).limit(20).to_list(length=20)
    for pending in pending_mobile_sync:
        try:
            mobile = decrypt_secret(pending["mobile_ciphertext"])
            synced = await orders_col().update_one(
                {"_id": pending["order_id"], "user_id": pending["user_id"]},
                {"$set": {"buyer_info": mobile, "fiber_paid_notice_pending": True, "updated_at": now}},
            )
            if synced.matched_count:
                _refresh_private_paid_alert(context, pending["order_id"])
                await jio_automation_jobs_col().update_one(
                    {"_id": pending["_id"], "mobile_ciphertext": pending["mobile_ciphertext"]},
                    {"$unset": {"mobile_order_sync_pending": ""}},
                )
        except Exception:
            logger.exception("Could not reconcile Jio mobile for order %s", pending.get("order_id"))
    await jio_automation_jobs_col().update_many(
        {"state": {"$in": list(ACTIVE_STATES)}, "job_expires_at": {"$lte": now},
         "$nor": [{"state": "ready_stb", "tv_activation_step_at": {"$type": "date"}}]},
        {"$set": {
            "state": "manual_review",
            "failure_code": "job_timeout",
            "failure_message": "The local worker did not finish before the job timeout.",
            "updated_at": now,
        }, "$unset": {
            "lease_owner": "",
            "lease_until": "",
            "mobile_ciphertext": "",
            "otp_ciphertext": "",
            **dict.fromkeys(OTP_CORRECTION_FIELDS, ""),
            "otp_verify_submit_started_at": "",
            "otp_verify_input_completed_at": "",
        }, "$push": {"audit": _audit("manual_review", "Job timed out.", now)}},
    )

    # A single device session must not be held forever by a customer who does
    # not answer. The first expiry is parked and releases the device queue; a
    # fresh OTP is generated only after the customer explicitly requests it.
    # A submitted request without an observed OTP screen is not a customer
    # timeout. Keep it distinct and never offer a resend on an unknown submit.
    await jio_automation_jobs_col().update_many(
        {
            "state": "awaiting_customer_otp",
            "$or": [
                {"otp_request_confirmed": {"$ne": True}},
                {"failure_code": {"$in": sorted(BLOCKED_OTP_REQUEST_FAILURES)}},
            ],
            "otp_expires_at": {"$lte": now},
        },
        {"$set": {
            "state": "manual_review",
            "failure_code": "otp_request_unconfirmed",
            "otp_idle_cleanup_pending": True,
            "failure_message": "MyJio did not confirm an OTP-entry screen before the request-check window ended.",
            "updated_at": now,
        }, "$unset": {
            "otp_ciphertext": "", "otp_expires_at": "", "prompt_lock_until": "",
            "otp_postcheck_pending": "", "lease_owner": "", "lease_until": "",
        }, "$push": {
            "audit": _audit("manual_review", "OTP request confirmation window expired; no automatic resend.", now),
        }},
    )
    await jio_automation_jobs_col().update_many(
        {
            "state": "awaiting_customer_otp",
            "otp_request_confirmed": True,
            "failure_code": {"$nin": sorted(BLOCKED_OTP_REQUEST_FAILURES)},
            "otp_expires_at": {"$lte": now},
            "otp_expiry_requeues": {"$gte": 1},
            "customer_action_deadline_at": None,
        },
        {"$set": {
            "state": "manual_review",
            "failure_code": "customer_otp_timeout",
            "otp_idle_cleanup_pending": True,
            "failure_message": "The customer did not send a valid Jio OTP in time.",
            "updated_at": now,
        }, "$unset": {
            "otp_ciphertext": "", "otp_expires_at": "", "prompt_lock_until": "",
        }, "$push": {
            "audit": _audit("manual_review", "Second customer OTP window expired.", now),
        }},
    )
    await jio_automation_jobs_col().update_many(
        {
            "state": "awaiting_customer_otp",
            "otp_request_confirmed": True,
            "failure_code": {"$nin": sorted(BLOCKED_OTP_REQUEST_FAILURES)},
            "otp_expires_at": {"$lte": now},
            "customer_action_deadline_at": None,
            "$or": [
                {"otp_expiry_requeues": {"$exists": False}},
                {"otp_expiry_requeues": {"$lt": 1}},
            ],
        },
        {"$set": {
            "state": "awaiting_customer_resend",
            "resend_available_at": now,
            "failure_code": "customer_otp_expired",
            "otp_idle_cleanup_pending": True,
            "failure_message": "The customer OTP window expired.",
            "updated_at": now,
         },
         "$unset": {"otp_ciphertext": "", "otp_expires_at": "", "prompt_lock_until": ""},
         "$push": {
             "audit": _audit(
                 "awaiting_customer_resend",
                 "Customer OTP expired; waiting for customer-confirmed resend.",
                 now,
             ),
         }},
    )

    resend_pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": "awaiting_customer_resend",
        "resend_notice_sent_at": {"$exists": False},
    }).sort("updated_at", 1).limit(20).to_list(length=20)
    for candidate in resend_pending:
        claimed = await jio_automation_jobs_col().find_one_and_update(
            {
                "_id": candidate["_id"],
                "state": "awaiting_customer_resend",
                "resend_notice_sent_at": {"$exists": False},
            },
            {"$set": {"resend_notice_sent_at": now}},
            return_document=ReturnDocument.AFTER,
        )
        if claimed is None:
            continue
        try:
            await _send_job_customer(context, claimed,
                text=(
                    ("⌛ Jio reported that this OTP expired\n\n" if claimed.get("failure_code") == "provider_otp_expired"
                     else "🔐 A fresh Jio OTP can be requested\n\n") +
                    f"{private_job_header(claimed)}\n\n"
                    "The bot did not generate another OTP automatically. Tap below when you are ready to receive one fresh OTP."
                ),
                reply_markup=_resend_otp_markup(str(claimed["_id"]), claimed),
            )
        except Exception:
            await jio_automation_jobs_col().update_one(
                {"_id": claimed["_id"], "resend_notice_sent_at": now},
                {"$unset": {"resend_notice_sent_at": ""}},
            )

    cooldown_pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": "ready_request_otp",
        "failure_code": "provider_otp_cooldown",
        "cooldown_notice_sent_at": {"$exists": False},
    }).sort("updated_at", 1).limit(20).to_list(length=20)
    for candidate in cooldown_pending:
        claimed = await jio_automation_jobs_col().find_one_and_update(
            {
                "_id": candidate["_id"],
                "state": "ready_request_otp",
                "failure_code": "provider_otp_cooldown",
                "cooldown_notice_sent_at": {"$exists": False},
            },
            {"$set": {"cooldown_notice_sent_at": now}},
            return_document=ReturnDocument.AFTER,
        )
        if claimed is None:
            continue
        try:
            await _send_job_customer(context, claimed,
                text=(
                    "⌛ MyJio OTP cooldown\n\n"
                    f"{private_job_header(claimed)}\n"
                    "MyJio has not enabled another OTP request yet. The bot will "
                    "wait and check again for up to 5 minutes; it has not sent "
                    "an extra OTP. If MyJio still blocks it, the admin will help."
                ),
            )
        except Exception:
            await jio_automation_jobs_col().update_one(
                {"_id": claimed["_id"], "cooldown_notice_sent_at": now},
                {"$unset": {"cooldown_notice_sent_at": ""}},
            )

    provider_pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": "ready_request_otp",
        "failure_code": {"$in": ["provider_request_unavailable", "provider_request_failed"]},
        "otp_request_confirmed": {"$ne": True},
        "$expr": {"$or": [
            {"$ne": ["$provider_request_notice_generation", "$otp_generation"]},
            {"$ne": ["$provider_request_notice_code", "$failure_code"]},
        ]},
    }).sort("updated_at", 1).limit(20).to_list(length=20)
    for candidate in provider_pending:
        generation = int(candidate.get("otp_generation") or 0)
        code = candidate.get("failure_code")
        claimed = await jio_automation_jobs_col().find_one_and_update(
            {
                "_id": candidate["_id"], "state": "ready_request_otp",
                "otp_generation": generation, "failure_code": code,
                "otp_request_confirmed": {"$ne": True},
                "$or": [
                    {"provider_request_notice_generation": {"$ne": generation}},
                    {"provider_request_notice_code": {"$ne": code}},
                ],
            },
            {"$set": {"provider_request_notice_generation": generation,
                      "provider_request_notice_code": code, "provider_request_notice_sent_at": now}},
            return_document=ReturnDocument.AFTER,
        )
        if claimed is None:
            continue
        explanation = (
            "MyJio could not process the OTP request. The bot waits 1 minute before retrying. "
            if code == "provider_request_unavailable" else
            "MyJio rejected the OTP request. The bot will retry it once. "
        )
        try:
            await _send_job_customer(context, claimed,
                text=("⏳ Jio OTP request delayed\n\n"
                      f"{private_job_header(claimed)}\n\n"
                      f"{explanation}Do not send an OTP yet. "
                      "The bot will ask for the code only after MyJio confirms the OTP screen."),
            )
        except Exception:
            await jio_automation_jobs_col().update_one(
                {"_id": claimed["_id"], "provider_request_notice_generation": generation,
                 "provider_request_notice_code": code, "provider_request_notice_sent_at": now},
                {"$unset": {"provider_request_notice_generation": "",
                            "provider_request_notice_code": "", "provider_request_notice_sent_at": ""}},
            )

    rejection_pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"}, "state": "ready_verify_otp",
        "otp_input_clear_pending": True, "otp_expires_at": {"$gt": now},
        "lease_until": {"$gt": now}, "customer_cancelled_at": {"$exists": False},
        "customer_cancel_refund_pending": {"$ne": True},
        "$expr": {"$and": [
            {"$eq": ["$otp_rejection_generation", "$otp_generation"]},
            {"$ne": [{"$ifNull": ["$otp_rejection_notice_event_key", ""]},
                     "$otp_rejection_event_key"]},
        ]},
    }).sort("otp_rejection_detected_at", 1).limit(20).to_list(length=20)
    for rejected in rejection_pending:
        await _notify_otp_rejection(context, rejected, now)

    held_jobs = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"}, "state": "otp_retry_hold",
        "otp_hold_notice_sent_at": {"$exists": False},
        "$or": [{"otp_hold_notice_lock_until": None}, {"otp_hold_notice_lock_until": {"$lte": now}}],
    }).sort("otp_hold_started_at", 1).limit(20).to_list(length=20)
    for held in held_jobs:
        await _notify_otp_hold(context, held, now)

    prompts = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": "awaiting_customer_otp",
        "otp_request_confirmed": True,
        "failure_code": {"$nin": sorted(BLOCKED_OTP_REQUEST_FAILURES)},
        "$expr": {"$ne": ["$prompt_generation", "$otp_generation"]},
    }).sort("created_at", 1).limit(20).to_list(length=20)
    for job in prompts:
        await _prompt_for_otp(context, job, now)

    same_mobile_pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": {"$in": ["ready_stb", "completed", "delivered"]},
        "same_mobile_reused_at": {"$exists": True},
        "same_mobile_notice_sent_at": {"$exists": False},
        "$or": [
            {"same_mobile_notice_lock_until": {"$exists": False}},
            {"same_mobile_notice_lock_until": None},
            {"same_mobile_notice_lock_until": {"$lte": now}},
        ],
    }).sort("updated_at", 1).limit(20).to_list(length=20)
    for job in same_mobile_pending:
        await _notify_same_mobile_reuse(context, job, now)

    # A verified durable TV checkpoint is the customer's completed activation.
    # Fulfill it now while leaving the worker's job/lease untouched for cleanup.
    early_pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": "ready_stb",
        "tv_activation_step_at": {"$type": "date", "$lte": now},
        "activation_delivery_done_at": {"$exists": False},
        "bot_handled_at": {"$exists": False},
        "$or": [
            {"bot_lock_until": {"$exists": False}},
            {"bot_lock_until": None},
            {"bot_lock_until": {"$lte": now}},
        ],
    }).sort("tv_activation_step_at", 1).limit(20).to_list(length=20)
    for candidate in early_pending:
        if not _has_tv_activation_checkpoint(candidate, now):
            continue
        claim = {
            "_id": candidate["_id"], "job_source": {"$ne": "reseller_gateway"},
            "state": "ready_stb", "tv_activation_step_at": candidate["tv_activation_step_at"],
            "activation_delivery_done_at": {"$exists": False},
            "bot_handled_at": {"$exists": False},
            "$or": [
                {"bot_lock_until": {"$exists": False}},
                {"bot_lock_until": None},
                {"bot_lock_until": {"$lte": now}},
            ],
        }
        if candidate.get("job_kind") == "monthly_activation":
            claim.update({"job_kind": "monthly_activation", "cycle_number": candidate.get("cycle_number")})
        job = await jio_automation_jobs_col().find_one_and_update(
            claim, {"$set": {"bot_lock_until": now + timedelta(minutes=2)}},
            return_document=ReturnDocument.AFTER,
        )
        if job is not None:
            await _resolve_completed(context, job, now, activation_early=True)

    pending = await jio_automation_jobs_col().find({
        "job_source": {"$ne": "reseller_gateway"},
        "state": {"$in": list(RESOLUTION_STATES)},
        "bot_handled_at": {"$exists": False},
        "$or": [
            {"bot_lock_until": {"$exists": False}},
            {"bot_lock_until": None},
            {"bot_lock_until": {"$lte": now}},
        ],
    }).sort("updated_at", 1).limit(20).to_list(length=20)
    for candidate in pending:
        lock_until = now + timedelta(minutes=2)
        claim = {
            "_id": candidate["_id"], "state": candidate["state"],
            "job_source": {"$ne": "reseller_gateway"},
            "job_kind": candidate.get("job_kind"),
            "bot_handled_at": {"$exists": False},
            "$or": [
                {"bot_lock_until": {"$exists": False}},
                {"bot_lock_until": None},
                {"bot_lock_until": {"$lte": now}},
            ],
        }
        if candidate.get("job_kind") == "monthly_activation":
            claim["cycle_number"] = candidate.get("cycle_number")
        job = await jio_automation_jobs_col().find_one_and_update(
            claim,
            {"$set": {"bot_lock_until": lock_until}},
            return_document=ReturnDocument.AFTER,
        )
        if job is None:
            continue
        if job["state"] == "completed":
            await _resolve_completed(context, job, now)
        else:
            await _resolve_manual_review(context, job, now)
