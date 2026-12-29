"""
utils/admin_notify.py — Phase 8 (Admin side): one centralized place for
every admin-facing notification type on the roadmap:

    New Payment · Failed Payment · API Error · Low Stock ·
    Backup Success · Scanner Error · Health Alert

Before this module, each of these was a hand-rolled loop over
SUPER_ADMIN_IDS with its own `try/except: logger.warning`, scattered across
utils/delivery.py, utils/payment_scanner.py, utils/jobs.py and main.py —
and none of them left a trace anywhere except the admin's DM history (easy
to miss if the DM gets buried or muted).

Centralizing them here means:
  - one shared delivery helper (`_send_to_admins`) instead of a duplicated
    loop at every call site
  - every admin alert is ALSO persisted to `admin_notifications` (Mongo),
    which is what admin/notifications.py's Internal Notification Center
    lists — so a missed DM is never a lost alert
  - one consistent emoji/format per notification type

Each `notify_admin_*` helper takes a `bot` (a `telegram.Bot`, i.e.
`context.bot` from any call site) rather than the whole `context`, since
some call sites (utils/jobs.py's own callers) only have the bot handy.
"""
import asyncio
import logging

from telegram.error import BadRequest

from config import SUPER_ADMIN_IDS
from database.connection import (
    admin_notifications_col,
    users_col,
    record_database_failure,
)
from database.models import new_admin_notification
from utils.keyboards import grid_kb, url_button
from utils.user_identity import admin_identity_markdown, direct_user_url

logger = logging.getLogger(__name__)

# Emoji shown in both the DM and the Internal Notification Center list.
TYPE_EMOJI = {
    "new_payment": "🆕",
    "failed_payment": "❌",
    "api_error": "🔌",
    "low_stock": "📦",
    "backup_success": "💾",
    "scanner_error": "🛰️",
    "health_alert": "🩺",
    "bot_error": "⚠️",
    "dead_account": "☠️",
}

# Human-readable label for each type, used in the Notification Center's
# filter buttons and list rows.
TYPE_LABELS = {
    "new_payment": "New Payment",
    "failed_payment": "Failed Payment",
    "api_error": "API Error",
    "low_stock": "Low Stock",
    "backup_success": "Backup Success",
    "scanner_error": "Scanner Error",
    "health_alert": "Health Alert",
    "bot_error": "Bot Error",
    "dead_account": "Dead Account Reported",
}


async def _send_to_admins(bot, text: str, reply_markup=None):
    """Fire-and-forget DM to every super-admin (mirrors utils/notifications
    .py's `_send` fallback behaviour: retries once as plain text if Markdown
    parsing chokes on a stray `*`/`_`, never raises)."""
    async def send_one(admin_id: int) -> None:
        try:
            await bot.send_message(chat_id=admin_id, text=text, parse_mode="Markdown", reply_markup=reply_markup)
        except BadRequest:
            try:
                plain = text.replace("*", "").replace("_", "")
                await bot.send_message(chat_id=admin_id, text=plain, reply_markup=reply_markup)
            except Exception:
                logger.warning("Could not notify admin %s (markdown fallback also failed)", admin_id)
        except Exception:
            logger.warning("Could not notify admin %s", admin_id)
    await asyncio.gather(*(send_one(admin_id) for admin_id in SUPER_ADMIN_IDS))


async def _notify_admin(bot, type_: str, title: str, message: str,
                         reply_markup=None, meta: dict | None = None):
    """Core primitive every notify_admin_* helper below funnels through:
    persist to `admin_notifications` (best-effort, never blocks the DM),
    then DM every super-admin.

    Phase 12: settings["admin_notifications_enabled"] gates ONLY the DM ping
    — the alert is always persisted so the Internal Notification Center
    (admin/notifications.py) never silently loses one, even with DMs off."""
    database_unavailable = False
    try:
        await admin_notifications_col().insert_one(new_admin_notification(type_, title, message, meta))
    except Exception as exc:
        database_unavailable = record_database_failure(exc)
        if database_unavailable:
            logger.warning(
                "Skipped persisted admin notification while MongoDB reconnects (type=%s, %s)",
                type_,
                type(exc).__name__,
            )
        else:
            logger.warning("Failed to persist admin notification (type=%s)", type_, exc_info=True)

    from utils.helpers import get_settings
    try:
        # Do not immediately repeat the same unavailable Mongo operation just
        # to read the notification preference.  Direct admin DMs fail open
        # during an outage, while the preference is read normally otherwise.
        settings = (
            {"admin_notifications_enabled": True}
            if database_unavailable
            else await get_settings()
        )
    except Exception as exc:
        # During a database outage the persisted notification center is
        # unavailable, but direct super-admin DMs are still valuable.
        if record_database_failure(exc):
            logger.warning(
                "Could not read notification settings while MongoDB reconnects; "
                "sending admin DM fail-open"
            )
        else:
            logger.warning(
                "Could not read notification settings; sending admin DM fail-open",
                exc_info=True,
            )
        settings = {"admin_notifications_enabled": True}
    if not settings.get("admin_notifications_enabled", True):
        return

    emoji = TYPE_EMOJI.get(type_, "🔔")
    text = f"{emoji} *{title}*\n\n{message}"
    await _send_to_admins(bot, text, reply_markup=reply_markup)


async def _resolved_identity(user_id: int, username: str | None = None,
                             full_name: str | None = None) -> tuple[str | None, str | None]:
    """Fill missing identity fields from the durable user profile."""
    try:
        user = await users_col().find_one({"user_id": int(user_id)})
    except Exception:
        logger.warning("Could not load identity for admin alert user %s", user_id)
        user = None
    if user:
        full_name = full_name or user.get("full_name")
        username = username or user.get("username")
    return full_name, username


def _profile_keyboard(user_id: int):
    return grid_kb([
        url_button("👤 Open User Profile", direct_user_url(user_id), pad=False),
    ], columns=1)


async def notify_admin_new_payment(bot, user_id: int, username: str | None,
                                    amount_text: str, method: str = "Auto-detected crypto deposit",
                                    ref_id: str | None = None,
                                    full_name: str | None = None):
    """A deposit was successfully matched and credited to a user's wallet."""
    full_name, username = await _resolved_identity(user_id, username, full_name)
    ref_line = f"\n🧾 Ref: `{ref_id}`" if ref_id else ""
    identity = admin_identity_markdown(user_id, full_name, username)
    message = f"{identity}\n💰 Amount: {amount_text}\n📥 Method: {method}{ref_line}"
    await _notify_admin(
        bot, "new_payment", "New Payment", message,
        reply_markup=_profile_keyboard(user_id),
        meta={"user_id": user_id, "full_name": full_name, "username": username, "ref_id": ref_id},
    )


async def notify_admin_failed_payment(bot, user_id: int, username: str | None,
                                       amount_text: str, reason: str, ref_id: str | None = None,
                                       full_name: str | None = None):
    """A pending payment request expired/failed without a matching deposit."""
    full_name, username = await _resolved_identity(user_id, username, full_name)
    ref_line = f"\n🧾 Ref: `{ref_id}`" if ref_id else ""
    identity = admin_identity_markdown(user_id, full_name, username)
    message = f"{identity}\n💰 Amount: {amount_text}\n📌 Reason: {reason}{ref_line}"
    await _notify_admin(
        bot, "failed_payment", "Failed Payment", message,
        reply_markup=_profile_keyboard(user_id),
        meta={"user_id": user_id, "full_name": full_name, "username": username, "ref_id": ref_id},
    )


async def notify_admin_api_error(bot, source: str, message: str, detail: str | None = None):
    """An external API call (Binance, Etherscan, TronScan, the Bot API
    itself, etc.) failed."""
    # API codes commonly contain underscores (for example
    # BAD_REQUEST_ERROR). Legacy Telegram Markdown interprets those as italic
    # markers and mangles the diagnostic. A sanitized code span preserves the
    # exact provider text without allowing a stray backtick to break parsing.
    safe_detail = str(detail or "")[:300].replace("`", "'")
    detail_line = f"\n\n`{safe_detail}`" if safe_detail else ""
    full_message = f"📡 Source: `{source}`\n📝 {message}{detail_line}"
    await _notify_admin(bot, "api_error", "API Error", full_message,
                         meta={"source": source, "detail": detail})


async def notify_admin_low_stock(bot, service_name: str, plan_name: str,
                                  remaining: int, kind: str):
    """Stock for a plan crossed into (or hit zero in) the low-stock band."""
    if remaining <= 0:
        message = f"🚨 *Out of stock*: {service_name} — {plan_name} ({kind}) has 0 left."
    else:
        message = f"⚠️ {service_name} — {plan_name} ({kind}) has *{remaining}* left."
    await _notify_admin(bot, "low_stock", "Low Stock", message,
                         meta={"service_name": service_name, "plan_name": plan_name, "remaining": remaining})


async def notify_admin_backup_success(bot, label: str, filename: str, collection_count: int):
    """The daily/weekly database backup completed and was DM'd to admins."""
    message = f"📁 {label} backup sent: `{filename}`\n🗄️ Collections: {collection_count}"
    await _notify_admin(bot, "backup_success", "Backup Success", message,
                         meta={"label": label, "filename": filename})


async def notify_admin_scanner_error(bot, message: str, detail: str | None = None):
    """The payment scanner job itself hit an unexpected error (distinct
    from a Binance API failure it already handles gracefully)."""
    detail_line = f"\n\n_{detail[:300]}_" if detail else ""
    full_message = f"📝 {message}{detail_line}"
    await _notify_admin(bot, "scanner_error", "Scanner Error", full_message, meta={"detail": detail})


async def notify_admin_bot_error(bot, error_type: str, message: str):
    """A completely unhandled exception surfaced from any Telegram handler
    (main.py's global_error_handler). Kept distinct from api_error since
    this is a bug in our own handling, not an upstream API failure."""
    await _notify_admin(bot, "bot_error", "Bot Error", f"`{error_type}`: {message}")


async def notify_admin_dead_account_reported(bot, order_id: str, service_name: str,
                                              user_id: int, username: str | None,
                                              full_name: str | None = None):
    """Auto Account Checker (manual/reported version — see admin/orders.py and
    handlers/user.py): a buyer flagged their delivered credential as not
    working. We don't auto-login to third-party platforms to verify this;
    an admin reviews and either confirms 'Dead' (removes it from the
    roadmap's tracker as bad stock) or dismisses the report."""
    full_name, username = await _resolved_identity(user_id, username, full_name)
    identity = admin_identity_markdown(user_id, full_name, username)
    message = f"{identity}\n🛍 Service: {service_name}\n🧾 Order: `{order_id}`\n\nBuyer says this account isn't working."
    await _notify_admin(
        bot, "dead_account", "Account Reported Not Working", message,
        reply_markup=_profile_keyboard(user_id),
        meta={"order_id": order_id, "user_id": user_id, "full_name": full_name, "username": username},
    )


async def notify_admin_health_alert(bot, failed_checks: dict):
    """Daily Health Check found one or more failing systems (Bot, MongoDB,
    Binance API, Scanner, Backup)."""
    lines = "\n".join(f"❌ *{name}*: {detail}" for name, detail in failed_checks.items())
    await _notify_admin(bot, "health_alert", "Daily Health Check — issues found", lines,
                         meta={"failed": list(failed_checks.keys())})
