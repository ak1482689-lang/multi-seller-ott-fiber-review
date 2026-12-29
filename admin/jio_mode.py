"""Owner-only backend controls; never expose web cookies to the hosted bot."""
from datetime import datetime, timedelta, timezone

from telegram.ext import CallbackQueryHandler, CommandHandler, filters

from config import HandlerGroups, SUPER_ADMIN_IDS
from database.connection import get_db, jio_worker_status_col
from utils.helpers import ensure_utc
from utils.jio_number_mode import MODE_ALIASES, MODE_DOCUMENT_ID, MODE_LABELS
from utils.keyboards import make_button, grid_kb, add_row


def mode_collection():
    return get_db()["jio_backend_config"]


async def _owner_only(update) -> bool:
    user = update.effective_user
    chat = update.effective_chat
    allowed = bool(user and user.id in SUPER_ADMIN_IDS and chat and chat.type == "private")
    if not allowed:
        if update.callback_query:
            await update.callback_query.answer("Owner-only control. Open this in the owner's private chat.", show_alert=True)
        elif update.message:
            await update.message.reply_text("Owner-only control. Open this in the owner's private chat.")
    return allowed


async def _render(update, *, notice=""):
    record = await mode_collection().find_one({"_id": MODE_DOCUMENT_ID}) or {}
    worker = await jio_worker_status_col().find_one({}, sort=[("last_seen_at", -1)]) or {}
    active = worker.get("number_backend") or record.get("applied_backend") or "adb"
    desired = record.get("desired_backend") or active
    last_seen = ensure_utc(worker.get("last_seen_at"))
    recent = bool(last_seen and last_seen > datetime.now(timezone.utc) - timedelta(minutes=3))
    worker_error = worker.get("last_error_code") if recent else None
    needs_attention = bool(worker_error or (recent and worker.get("state") == "degraded"))
    status = ("Online — needs attention" if needs_attention else "Online") if recent else "Offline / awaiting updated worker"
    reason = worker.get("mode_switch_blocked") or record.get("switch_blocked") or worker_error
    reason_labels = {
        "active_order": "Waiting for the current OTP/order to finish.",
        "device_busy": "Waiting for the worker's device lock.",
        "lease_lost": "The device lock changed during validation. The mode was not switched.",
        "otp_cleanup_pending": "An earlier phone or TV OTP screen still needs safe cleanup before switching.",
        "owner_recovery_active": "Waiting for the owner's Jio login/reconnect to finish.",
        "tv_history_held": "A previous TV action needs verification before switching.",
        "web_previous_update_pending": "A previous API number update is not yet confirmed. Manual verification is required.",
        "web_otp_request_uncertain": "A previous OTP request has an uncertain result. Review it before switching.",
        "web_challenge_active": "Waiting for the current API OTP window to finish.",
        "web_session_missing": "Import the authenticated Jio session on the local worker first.",
        "web_session_expired": "Recover the owner Jio login on the local worker using login-start/login-verify; a fresh Jio OTP is required.",
        "web_login_required": "Complete the pending owner Jio login before API orders can run.",
        "web_login_manual": "Complete normal owner login on the Jio website; additional verification is required before API OTP requests can run.",
        "web_session_busy": "Another session action is running. Wait, then refresh status.",
        "web_mode_unverified": "API is not active. A confirmed number-change test must be reviewed and released on the local worker first.",
        "phone_not_ready": "Connect and authorize the phone in ADB first.",
        "phone_locked": "Unlock the worker phone first.",
    }
    text = (
        "🔀 Jio Number Mode\n\n"
        f"Worker: {status}\n"
        f"Last reported mode: {MODE_LABELS.get(active, 'Unknown')}\n"
        f"Requested mode: {MODE_LABELS.get(desired, 'Unknown')}\n"
    )
    if active != desired:
        text += ("Switch: Pending worker validation — not active yet.\n"
                 "New orders wait for this switch; they do not silently use the old mode.\n")
    if reason:
        text += "Status: " + reason_labels.get(reason, "Local worker validation needs attention. Check worker logs.") + "\n"
    text += (
        "\nOnly number entry and Jio OTP verification switch. TV/STB activation still uses the existing remote. "
        "The same order queue, number-change confirmation, OTP correction, resend limits and cancellation rules remain. "
        "An active OTP/order is never moved to another backend. No worker restart is required."
    )
    if notice:
        text += "\n\n" + notice
    keyboard = grid_kb([
        make_button("🔐 Login / Reconnect", "admin_jio_login", style="primary"),
        make_button("📱 Use Phone", "admin_jio_mode_set:adb", style="primary"),
        make_button("🌐 Use API", "admin_jio_mode_set:web", style="primary"),
        make_button("🔄 Refresh Status", "admin_jio_mode", style="primary"),
    ], columns=1)
    keyboard = add_row(keyboard, [make_button("⬅️ System & Alerts", "admin_settings_section:system", style="primary")])
    if update.callback_query:
        await update.callback_query.edit_message_text(text, reply_markup=keyboard)
    else:
        await update.message.reply_text(text, reply_markup=keyboard)


async def _request_mode(update, backend):
    now = datetime.now(timezone.utc)
    await mode_collection().update_one({"_id": MODE_DOCUMENT_ID}, {
        "$set": {"desired_backend": backend, "requested_by": update.effective_user.id,
                 "requested_at": now},
        "$inc": {"revision": 1},
        "$unset": {"switch_blocked": ""},
    }, upsert=True)
    await _render(update, notice=("Request saved, not applied yet. The local worker will validate it at a safe idle boundary. "
                                 "Existing OTP/orders keep their backend; new orders wait until the requested mode is ready."))


async def mode_callback(update, context):
    if not await _owner_only(update):
        return
    await update.callback_query.answer()
    if update.callback_query.data.startswith("admin_jio_mode_set:"):
        backend = update.callback_query.data.split(":", 1)[1]
        if backend not in MODE_LABELS:
            await _render(update, notice="Invalid mode. Select Phone or API.")
            return
        await _request_mode(update, backend)
    else:
        await _render(update)


async def mode_command(update, context):
    if not await _owner_only(update):
        return
    arguments = context.args or []
    if not arguments:
        await _render(update)
        return
    backend = MODE_ALIASES.get(arguments[0].lower()) if len(arguments) == 1 else None
    if backend is None:
        await _render(update, notice="Use /jiomode phone or /jiomode api.")
        return
    await _request_mode(update, backend)


def register(application):
    application.add_handler(CommandHandler("jiomode", mode_command, filters=filters.ChatType.PRIVATE), group=HandlerGroups.ADMIN_SETTINGS)
    application.add_handler(CallbackQueryHandler(mode_callback, pattern=r"^admin_jio_mode(?:_set:[^:]+)?$"), group=HandlerGroups.ADMIN_SETTINGS)
