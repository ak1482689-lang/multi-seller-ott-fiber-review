"""Persistent UPI intent helpers.

Telegram ``context.user_data`` is process memory and disappears on a restart.
These helpers keep the authoritative screenshot-waiting state in MongoDB and
atomically claim an intent so a repeated photo cannot create duplicate orders.
"""
import logging
import math
import html
from datetime import datetime, timezone, timedelta

from pymongo import ReturnDocument

from database.connection import qr_scan_requests_col, upi_payment_intents_col, users_col
from database.models import new_upi_payment_intent
from utils.helpers import ensure_utc, format_datetime_local
from utils.user_identity import admin_identity_html, direct_user_url

logger = logging.getLogger(__name__)
STALE_PROCESSING_AFTER = timedelta(minutes=5)
LEGACY_INTENT_EXPIRY = timedelta(minutes=15)


async def create_upi_intent(user_id: int, kind: str, payload: dict,
                            expiry_minutes: int = 15) -> dict:
    intent = new_upi_payment_intent(user_id, kind, payload, expiry_minutes)
    await upi_payment_intents_col().insert_one(intent)
    return intent


def upi_intent_expiry_text(intent: dict, *, now: datetime | None = None) -> str:
    """Exact local expiry plus a rounded-up remaining-minute countdown."""
    expires_at = ensure_utc(intent.get("expires_at"))
    if not expires_at:
        return ""
    current = ensure_utc(now) or datetime.now(timezone.utc)
    remaining = max(0, math.ceil((expires_at - current).total_seconds() / 60))
    unit = "minute" if remaining == 1 else "minutes"
    return (
        f"⏳ Expires at: {format_datetime_local(expires_at)}\n"
        f"⌛ Time remaining: about {remaining} {unit}"
    )


async def get_active_upi_intent(user_id: int, kinds: list[str], intent_id: str | None = None) -> dict | None:
    if intent_id:
        intent = await upi_payment_intents_col().find_one({
            "_id": intent_id,
            "user_id": user_id,
            "status": {"$in": ["awaiting_screenshot", "processing"]},
        })
        if intent and intent.get("kind") in kinds:
            active = await _active_or_expire(intent)
            if active:
                return active

    docs = await upi_payment_intents_col().find({
        "user_id": user_id,
        "kind": {"$in": kinds},
        "status": {"$in": ["awaiting_screenshot", "processing"]},
    }).sort("created_at", -1).limit(20).to_list(length=20)
    for intent in docs:
        active = await _active_or_expire(intent)
        if active:
            return active
    return None


def _effective_expiry(intent: dict) -> datetime | None:
    """Return an expiry even for legacy intents created before the field existed."""
    explicit = ensure_utc(intent.get("expires_at"))
    if explicit:
        return explicit
    created_at = ensure_utc(intent.get("created_at"))
    return created_at + LEGACY_INTENT_EXPIRY if created_at else None


async def _active_or_expire(intent: dict) -> dict | None:
    intent = await _recover_stale_processing(intent)
    expires_at = _effective_expiry(intent)
    if (intent.get("status") == "awaiting_screenshot"
            and (expires_at is None or expires_at <= datetime.now(timezone.utc))):
        await upi_payment_intents_col().update_one(
            {"_id": intent["_id"], "status": "awaiting_screenshot"},
            {"$set": {
                "status": "expired",
                "expired_at": datetime.now(timezone.utc),
                "error": "Legacy or elapsed manual UPI request expired",
            }},
        )
        return None
    return intent


async def cancel_awaiting_manual_upi_intents(*, user_id: int | None = None,
                                             kinds: list[str] | None = None,
                                             reason: str = "Automatic UPI mode is active") -> int:
    """Cancel unpaid screenshot/UTR requests that must no longer accept media."""
    query: dict = {"status": "awaiting_screenshot"}
    if user_id is not None:
        query["user_id"] = user_id
    if kinds:
        query["kind"] = {"$in": kinds}
    result = await upi_payment_intents_col().update_many(
        query,
        {"$set": {
            "status": "cancelled",
            "cancelled_at": datetime.now(timezone.utc),
            "error": reason[:500],
        }},
    )
    return int(getattr(result, "modified_count", 0) or 0)


async def restore_manual_qr_requests_for_automatic_mode(*, user_id: int | None = None) -> int:
    """Move unpaid QR-service drafts back to payment choice after a mode switch."""
    query: dict = {"status": "awaiting_upi_screenshot"}
    if user_id is not None:
        query["user_id"] = user_id
    result = await qr_scan_requests_col().update_many(
        query,
        {"$set": {
            "status": "awaiting_payment",
            "payment_method": None,
            "updated_at": datetime.now(timezone.utc),
            "admin_note": "Manual UPI request cancelled because automatic mode is active.",
        }, "$unset": {
            "payment_screenshot_file_id": "",
        }},
    )
    return int(getattr(result, "modified_count", 0) or 0)


async def _recover_stale_processing(intent: dict) -> dict:
    """Allow retry after a worker died mid-screenshot, without racing a live worker."""
    if intent.get("status") != "processing":
        return intent
    claimed_at = intent.get("claimed_at")
    if claimed_at is None:
        stale = True
    else:
        if claimed_at.tzinfo is None:
            claimed_at = claimed_at.replace(tzinfo=timezone.utc)
        stale = datetime.now(timezone.utc) - claimed_at >= STALE_PROCESSING_AFTER
    if not stale:
        return intent

    recovered = await upi_payment_intents_col().find_one_and_update(
        {"_id": intent["_id"], "status": "processing", "claimed_at": intent.get("claimed_at")},
        {"$set": {"status": "awaiting_screenshot", "claimed_at": None}},
        return_document=ReturnDocument.AFTER,
    )
    return recovered or intent


async def claim_upi_intent(intent_id: str, user_id: int, screenshot_file_id: str) -> dict | None:
    now = datetime.now(timezone.utc)
    return await upi_payment_intents_col().find_one_and_update(
        {
            "_id": intent_id, "user_id": user_id, "status": "awaiting_screenshot",
            "$or": [{"expires_at": {"$gt": now}}, {"expires_at": {"$exists": False}}],
        },
        {"$set": {
            "status": "processing",
            "screenshot_file_id": screenshot_file_id,
            "claimed_at": datetime.now(timezone.utc),
        }},
        return_document=ReturnDocument.BEFORE,
    )


async def claim_upi_utr_intent(intent_id: str, user_id: int, utr: str) -> dict | None:
    """Atomically claim an intent using a bank UTR instead of an image."""
    now = datetime.now(timezone.utc)
    return await upi_payment_intents_col().find_one_and_update(
        {
            "_id": intent_id, "user_id": user_id, "status": "awaiting_screenshot",
            "$or": [{"expires_at": {"$gt": now}}, {"expires_at": {"$exists": False}}],
        },
        {"$set": {
            "status": "processing",
            "utr": utr,
            "claimed_at": datetime.now(timezone.utc),
        }},
        return_document=ReturnDocument.BEFORE,
    )


async def finish_upi_intent(intent_id: str, *, order_ids: list[str] | None = None,
                            wallet_request_id: str | None = None) -> None:
    fields = {
        "status": "submitted",
        "submitted_at": datetime.now(timezone.utc),
        "error": None,
    }
    if order_ids is not None:
        fields["order_ids"] = order_ids
    if wallet_request_id is not None:
        fields["wallet_request_id"] = wallet_request_id
    await upi_payment_intents_col().update_one(
        {"_id": intent_id, "status": "processing"},
        {"$set": fields},
    )


async def flag_upi_intent_for_review(intent_id: str, error: str) -> None:
    """Preserve a paid screenshot instead of dropping it after a code/data error."""
    await upi_payment_intents_col().update_one(
        {"_id": intent_id, "status": "processing"},
        {"$set": {"status": "needs_review", "error": error}},
    )


async def notify_upi_review(context, intent_id: str, user_id: int,
                            screenshot_file_id: str, reason: str) -> None:
    """Surface a safely-preserved but unconverted screenshot to super-admins."""
    from config import SUPER_ADMIN_IDS
    from utils.keyboards import grid_kb, url_button

    try:
        user = await users_col().find_one({"user_id": user_id}) or {}
    except Exception:
        user = {}
    kb = grid_kb([
        url_button("👤 Open User Profile", direct_user_url(user_id), pad=False),
    ], columns=1)

    for admin_id in SUPER_ADMIN_IDS:
        try:
            await context.bot.send_photo(
                chat_id=admin_id,
                photo=screenshot_file_id,
                caption=(
                    f"⚠️ UPI payment needs manual review\n"
                    f"Reference: <code>{html.escape(str(intent_id))}</code>\n"
                    f"{admin_identity_html(user_id, user.get('full_name'), user.get('username'))}\n"
                    f"Reason: {html.escape(str(reason))}"
                ),
                parse_mode="HTML",
                reply_markup=kb,
            )
        except Exception:
            logger.warning("Could not notify admin %s about UPI intent %s", admin_id, intent_id)


async def poll_upi_payment_intents(context) -> None:
    """Send one final warning and expire unsubmitted manual UPI requests."""
    from utils.helpers import get_settings
    from utils.notifications import notify_payment_expired, notify_payment_pending

    settings = await get_settings()
    if (settings.get("test_data_reset") or {}).get("status") == "running":
        return
    from utils.razorpay import automatic_upi_enabled
    if automatic_upi_enabled(settings):
        cancelled = await cancel_awaiting_manual_upi_intents(
            reason="Cancelled because automatic Razorpay UPI mode is active",
        )
        restored = await restore_manual_qr_requests_for_automatic_mode()
        if cancelled:
            logger.info("Cancelled %s obsolete manual UPI intent(s) in automatic mode", cancelled)
        if restored:
            logger.info("Restored %s QR request(s) to automatic payment choice", restored)
        return
    now = datetime.now(timezone.utc)
    try:
        warning_minutes = max(
            1, int(settings.get("payment_final_warning_minutes_before_expiry", 5) or 5),
        )
    except (TypeError, ValueError, OverflowError):
        warning_minutes = 5
    intents = await upi_payment_intents_col().find({
        "status": "awaiting_screenshot",
    }).sort("expires_at", 1).limit(100).to_list(length=100)

    for intent in intents:
        expires_at = _effective_expiry(intent)
        if not expires_at:
            await upi_payment_intents_col().update_one(
                {"_id": intent["_id"], "status": "awaiting_screenshot"},
                {"$set": {
                    "status": "expired", "expired_at": now,
                    "error": "Manual UPI request had no usable creation or expiry time",
                }},
            )
            continue
        if expires_at <= now:
            await upi_payment_intents_col().find_one_and_update(
                {"_id": intent["_id"], "status": "awaiting_screenshot"},
                {"$set": {"status": "expired", "expired_at": now}},
                return_document=ReturnDocument.BEFORE,
            )
            continue

        remaining_minutes = math.ceil((expires_at - now).total_seconds() / 60)
        if remaining_minutes > warning_minutes or "final_warning" in intent.get("reminders_sent", []):
            continue
        claimed = await upi_payment_intents_col().find_one_and_update(
            {
                "_id": intent["_id"],
                "status": "awaiting_screenshot",
                "reminders_sent": {"$ne": "final_warning"},
            },
            {"$addToSet": {"reminders_sent": "final_warning"}},
            return_document=ReturnDocument.BEFORE,
        )
        if claimed:
            delivered = await notify_payment_pending(
                context,
                intent["user_id"],
                "⏰ *UPI Payment Expiring Soon*\n\n"
                f"Reference: `{intent['_id']}`\n"
                f"Only about {remaining_minutes} minute(s) remain. Send the requested screenshot/UTR before "
                f"{format_datetime_local(expires_at)}.",
            )
            if not delivered:
                await upi_payment_intents_col().update_one(
                    {"_id": intent["_id"], "reminders_sent": "final_warning"},
                    {"$pull": {"reminders_sent": "final_warning"}},
                )

    # This separate pass also catches an intent that was marked expired when
    # the customer tried to submit after its deadline, and retries Telegram
    # delivery if a temporary network failure prevented the first notice.
    expired_intents = await upi_payment_intents_col().find({
        "status": "expired",
        "expiry_notified_at": {"$exists": False},
    }).sort("expires_at", 1).limit(100).to_list(length=100)
    for intent in expired_intents:
        claimed_at = datetime.now(timezone.utc)
        claimed = await upi_payment_intents_col().find_one_and_update(
            {
                "_id": intent["_id"],
                "status": "expired",
                "expiry_notified_at": {"$exists": False},
            },
            {"$set": {"expiry_notified_at": claimed_at}},
            return_document=ReturnDocument.BEFORE,
        )
        if not claimed:
            continue
        delivered = await notify_payment_expired(
            context,
            intent["user_id"],
            "❌ *UPI Payment Request Expired*\n\n"
            f"Reference: `{intent['_id']}`\n"
            "No screenshot/UTR was received before the deadline. Start a new payment request. "
            "If you already paid, do not pay again—contact support with your proof.",
        )
        if not delivered:
            await upi_payment_intents_col().update_one(
                {"_id": intent["_id"], "status": "expired", "expiry_notified_at": claimed_at},
                {"$unset": {"expiry_notified_at": ""}},
            )
