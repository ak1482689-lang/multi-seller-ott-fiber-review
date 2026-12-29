"""Owner-private controls; the local worker alone holds the Jio session."""
from datetime import datetime, timedelta, timezone
import re
import uuid

from cryptography.fernet import Fernet, InvalidToken
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from telegram.error import BadRequest, TelegramError
from telegram.ext import CallbackQueryHandler

from config import HandlerGroups, JIO_AUTOMATION_ENCRYPTION_KEY, SUPER_ADMIN_IDS
from database.connection import jio_owner_login_col, jio_worker_status_col
from utils.jio_owner_login import ACTIVE_STATES, INPUT_STATES, SOURCE, STATUS_TEXT, input_guard, seal_command, utc
from utils.keyboards import grid_kb, make_button


def _allowed(update):
    return bool(update.effective_user and update.effective_user.id in SUPER_ADMIN_IDS
                and update.effective_chat and update.effective_chat.type == "private")


def _active(row, now):
    return bool(row and (row.get("command_state") in {"queued", "running"}
                        or (row.get("state") in ACTIVE_STATES and (utc(row.get("expires_at")) or now) > now)))


def _selector(row):
    return {"_id": "default", "session_id": row["session_id"], "owner_id": row["owner_id"],
            "ui_token": row["ui_token"], "command_state": row.get("command_state")}


def _keyboard(row):
    token = row["ui_token"]
    buttons = []
    state = row["state"]
    if (utc(row.get("expires_at")) or datetime.now(timezone.utc)) <= datetime.now(timezone.utc) and state in ACTIVE_STATES:
        state = "expired"
    pending = row.get("command_state") in {"queued", "running"}
    if not pending and state == "confirm":
        buttons += [make_button("📩 Send Login OTP", f"admin_jio_login_send:{token}"),
                    make_button("📱 Change Login Number", f"admin_jio_login_number:{token}")]
    if not pending and state == "fiber_link_required":
        buttons.append(make_button("🔗 Link / Select Fiber", f"admin_jio_login_link:{token}"))
    if not pending:
        buttons.append(make_button("🔎 Check Connection", f"admin_jio_login_check:{token}"))
    if state not in ACTIVE_STATES and not pending:
        buttons.append(make_button("🔐 Login / Reconnect", f"admin_jio_login_new:{token}"))
    else:
        buttons.append(make_button("✖️ Cancel Recovery", f"admin_jio_login_cancel:{token}"))
    buttons += [make_button("🔄 Refresh Status", "admin_jio_login"),
                make_button("⬅️ Jio Number Mode", "admin_jio_mode")]
    return grid_kb(buttons, columns=1)


def _text(row):
    state = row["state"]
    if (utc(row.get("expires_at")) or datetime.now(timezone.utc)) <= datetime.now(timezone.utc) and state in ACTIVE_STATES:
        state = "expired"
    pending = row.get("command_state") in {"queued", "running"}
    if pending:
        body = ("⏳ Waiting for the local worker. Any active customer order must finish first. "
                "Do not send an OTP until the bot asks.")
    elif state == "awaiting_mobile":
        body = "📱 Send your permanent Jio login number (10 digits). This is your owner login, not a customer activation number."
    elif state == "confirm":
        body = "Tap Send Login OTP when ready. No SMS has been requested by this screen."
    else:
        body = STATUS_TEXT.get(state, STATUS_TEXT["failed"])
    if row.get("error_code") == "customer_otp_rejected":
        body = "❌ Incorrect Jio OTP. Send the correct 6-digit OTP for this same request. A new OTP was not generated."
    suffix = row.get("mobile_last4")
    mask = f"\nMobile: ******{suffix}" if isinstance(suffix, str) and re.fullmatch(r"[0-9]{4}", suffix) else ""
    return ("🔐 Jio Owner Login\n\n" + body + mask
            + "\n\nLogin runs on your local worker; its session stays encrypted there. "
              "Only send a Jio login/linking OTP here, never a bank or payment OTP.")


async def _show(update, text, keyboard=None):
    if update.callback_query:
        try:
            await update.callback_query.edit_message_text(text, reply_markup=keyboard)
        except BadRequest as exc:
            if "message is not modified" not in str(exc).casefold():
                raise
    else:
        await update.effective_message.reply_text(text, reply_markup=keyboard)


def _saved_mobile(ciphertext):
    if not isinstance(ciphertext, str) or not ciphertext:
        return None
    try:
        mobile = Fernet(JIO_AUTOMATION_ENCRYPTION_KEY.encode("ascii")).decrypt(ciphertext.encode("ascii")).decode("ascii")
    except (InvalidToken, ValueError, UnicodeError):
        return None
    return mobile if re.fullmatch(r"[6-9][0-9]{9}", mobile) else None


async def _new_session(owner_id, previous):
    now = datetime.now(timezone.utc)
    worker = await jio_worker_status_col().find_one({}, sort=[("last_seen_at", -1)]) or {}
    if (worker.get("owner_login_capability") != 1 or not worker.get("device_id") or worker.get("dry_run")
            or (utc(worker.get("last_seen_at")) or now - timedelta(days=1)) < now - timedelta(minutes=3)):
        return None
    profile = await jio_owner_login_col().find_one({"_id": "profile"}) or {}
    saved = profile.get("mobile_ciphertext")
    mobile = _saved_mobile(saved)
    row = {"_id": "default", "source": SOURCE, "owner_id": owner_id, "session_id": uuid.uuid4().hex,
           "ui_token": uuid.uuid4().hex, "device_id": worker["device_id"], "flow": "MOBILE",
           "state": "confirm" if mobile else "awaiting_mobile", "created_at": now,
           "expires_at": now + timedelta(minutes=10), "command_state": "done",
           "reserves_device": bool((previous or {}).get("reserves_device"))}
    if mobile:
        row.update(mobile_ciphertext=saved, mobile_last4=mobile[-4:])
    collection = jio_owner_login_col()
    if previous:
        result = await collection.update_one(_selector(previous), {
            "$set": {k: v for k, v in row.items() if k != "_id"},
            "$unset": {k: "" for k in previous if k not in row and k != "_id"}})
        if result.matched_count != 1:
            return None
    else:
        try:
            await collection.insert_one(row)
        except DuplicateKeyError:
            return None
    return row


async def _queue(row, action, values=None):
    if row.get("command_state") == "running" or (row.get("command_state") == "queued" and action != "cancel"):
        return None
    fields = seal_command(JIO_AUTOMATION_ENCRYPTION_KEY, row, action, values)
    fields.update(ui_token=uuid.uuid4().hex, error_code=None, state="queued")
    if action in {"verify", "link_verify"}:
        fields["input_kind"] = row["state"]
    else:
        fields["input_kind"] = None
    queued = await jio_owner_login_col().find_one_and_update(_selector(row), {
        "$set": fields, "$unset": {"notice_locked_until": "", "notice_retry_at": ""}}, return_document=ReturnDocument.AFTER)
    if queued and action in {"verify", "link_verify"}:
        guard = input_guard(row)
        await jio_owner_login_col().update_one({"_id": guard["_id"]}, {"$set": {
            k: v for k, v in guard.items() if k != "_id"}}, upsert=True)
    return queued


async def login_callback(update, context):
    if not _allowed(update):
        await update.callback_query.answer("Owner-only control. Open it in your private chat.", show_alert=True)
        return
    await update.callback_query.answer()
    if not JIO_AUTOMATION_ENCRYPTION_KEY:
        await _show(update, "Jio automation encryption is not configured. Ask the worker owner to configure it first.")
        return
    owner_id = update.effective_user.id
    collection = jio_owner_login_col()
    row = await collection.find_one({"_id": "default"})
    data = update.callback_query.data
    now = datetime.now(timezone.utc)
    if data == "admin_jio_login":
        if _active(row, now) and row["owner_id"] != owner_id:
            await _show(update, "Another owner is recovering Jio login. Wait until that recovery finishes.")
            return
        if not row or row["owner_id"] != owner_id:
            row = await _new_session(owner_id, row)
    else:
        action, _, token = data.removeprefix("admin_jio_login_").partition(":")
        if not row or row.get("owner_id") != owner_id or row.get("ui_token") != token:
            await _show(update, "This login screen expired. Reopen Jio Login / Reconnect from Jio Number Mode.")
            return
        if action not in {"new", "check", "cancel"} and (utc(row.get("expires_at")) or now) <= now:
            await _show(update, _text(row), _keyboard(row))
            return
        if action == "new":
            if _active(row, now):
                await _show(update, "Finish or cancel the current login recovery first.", _keyboard(row))
                return
            row = await _new_session(owner_id, row)
        elif action == "number" and row["state"] == "confirm" and row.get("command_state") == "done":
            row = await collection.find_one_and_update(_selector(row), {"$set": {
                "state": "awaiting_mobile", "ui_token": uuid.uuid4().hex}}, return_document=ReturnDocument.AFTER)
        elif action == "send" and row["state"] == "confirm":
            mobile = _saved_mobile(row.get("mobile_ciphertext"))
            if not mobile:
                # Do not trap the owner in a confirm/reconnect loop with the
                # same unreadable profile; explicitly collect a fresh number.
                row = await collection.find_one_and_update(_selector(row), {"$set": {
                    "state": "awaiting_mobile", "input_kind": None, "ui_token": uuid.uuid4().hex,
                    "expires_at": now + timedelta(minutes=10)},
                    "$unset": {"mobile_ciphertext": "", "mobile_last4": ""}}, return_document=ReturnDocument.AFTER)
                if row:
                    await _show(update, _text(row), _keyboard(row))
                else:
                    await _show(update, "This login step changed. Refresh Status before continuing.")
                return
            # A command validation failure is not a decryption/number error.
            row = await _queue(row, "start", {"mobile": mobile, "flow": row["flow"]})
        elif action == "link" and row["state"] == "fiber_link_required":
            row = await _queue(row, "link")
        elif action in {"check", "cancel"}:
            row = await _queue(row, action)
        else:
            await _show(update, "This action is not available at the current login step. Refresh Status.")
            return
    if row is None:
        await _show(update, "The local worker is offline, busy, or needs the owner-login update. Update/restart it safely, then reopen this screen.")
        return
    context.user_data.pop("awaiting", None)
    await _show(update, _text(row), _keyboard(row))


async def maybe_handle_owner_login_input(update, context):
    if not _allowed(update):
        return False
    collection = jio_owner_login_col()
    row = await collection.find_one({"_id": "default", "owner_id": update.effective_user.id})
    kind = (row["state"] if row["state"] in INPUT_STATES | {"awaiting_mobile"} else row.get("input_kind")) if row else None
    message = update.effective_message
    now = datetime.now(timezone.utc)
    text = str(message.text or "")
    expired = not row or (utc(row.get("expires_at")) or now) <= now
    if kind in INPUT_STATES:
        guard = input_guard(row, now=now)
        await collection.update_one({"_id": guard["_id"]}, {"$set": {
            k: v for k, v in guard.items() if k != "_id"}}, upsert=True)
    if expired or kind not in INPUT_STATES | {"awaiting_mobile"}:
        # Do not send a late/repeated owner code to support after a restart,
        # expiry, or another owner's recovery. Ordinary text remains usable.
        guard = await collection.find_one({"_id": f"input-guard:{update.effective_user.id}"})
        code_like = re.fullmatch(r"(?i)(?:(?:jio\s*)?(?:otp|code)\s*[:=-]?\s*)?[\d\s-]{4,16}", text.strip())
        if not guard or (utc(guard.get("expires_at")) or now) <= now or not code_like:
            return False
        await message.reply_text(STATUS_TEXT["expired"])
        return True
    if row.get("command_state") in {"queued", "running"}:
        await message.reply_text("⏳ Your login input is being processed. Wait for the next bot update before sending it again.")
        return True
    if kind == "awaiting_mobile":
        if not re.fullmatch(r"[6-9][0-9]{9}", text):
            await message.reply_text("Send only your 10-digit Jio login number, without text, spaces or symbols.")
            return True
        encrypted = Fernet(JIO_AUTOMATION_ENCRYPTION_KEY.encode()).encrypt(text.encode()).decode()
        row = await jio_owner_login_col().find_one_and_update(_selector(row), {"$set": {
            "state": "confirm", "mobile_ciphertext": encrypted, "mobile_last4": text[-4:],
            "ui_token": uuid.uuid4().hex}}, return_document=ReturnDocument.AFTER)
        if row:
            await jio_owner_login_col().update_one({"_id": "profile"}, {"$set": {
                "mobile_ciphertext": encrypted, "mobile_last4": text[-4:]}}, upsert=True)
            context.user_data.pop("awaiting", None)
            await message.reply_text(_text(row), reply_markup=_keyboard(row))
        return True
    if not re.fullmatch(r"[0-9]{6}", text):
        await message.reply_text("Send only the 6-digit Jio OTP, without text, spaces or symbols.")
        return True
    row = await _queue(row, "link_verify" if kind == "fiber_otp_required" else "verify", {"otp": text})
    try:
        await message.delete()
    except TelegramError:
        pass
    context.user_data.pop("awaiting", None)
    await message.reply_text("⏳ Jio OTP received for owner login. Verifying on the local worker."
                             if row else "This login step changed. Refresh Status before sending another OTP.")
    return True


async def reconcile_owner_login(context):
    collection = jio_owner_login_col()
    now = datetime.now(timezone.utc)
    await _notify_expiry(context, now)
    await collection.update_one({"_id": "default", "command_state": "queued", "command_expires_at": {"$lte": now}},
        {"$set": {"state": "expired", "command_state": "done", "result_version": uuid.uuid4().hex,
                  "input_kind": None, "ui_token": uuid.uuid4().hex}, "$unset": {"command_ciphertext": ""}})
    row = await collection.find_one({"_id": "default", "command_state": "done"})
    if not row or row.get("owner_id") not in SUPER_ADMIN_IDS or not row.get("result_version"):
        return
    version = row["result_version"]
    selector = {"_id": "default", "session_id": row["session_id"], "result_version": version,
        "notified_version": {"$ne": version}, "$and": [
            {"$or": [{"notice_locked_until": {"$exists": False}}, {"notice_locked_until": {"$lte": now}}]},
            {"$or": [{"notice_retry_at": {"$exists": False}}, {"notice_retry_at": {"$lte": now}}]}]}
    claimed = await collection.find_one_and_update(selector, {"$set": {
        "notice_locked_until": now + timedelta(minutes=1)}}, return_document=ReturnDocument.AFTER)
    if not claimed:
        return
    receipt = {"_id": "default", "session_id": row["session_id"], "result_version": version}
    try:
        await context.bot.send_message(chat_id=row["owner_id"], text=_text(claimed), reply_markup=_keyboard(claimed))
    except TelegramError:
        await collection.update_one(receipt, {"$set": {"notice_retry_at": now + timedelta(seconds=30)},
                                               "$unset": {"notice_locked_until": ""}})
        return
    await collection.update_one(receipt, {"$set": {"notified_version": version},
                                           "$unset": {"notice_locked_until": "", "notice_retry_at": ""}})


async def _notify_expiry(context, now):
    """Use existing heartbeat evidence, not extra Jio polling/keepalive."""
    worker = await jio_worker_status_col().find_one({}, sort=[("last_seen_at", -1)]) or {}
    if ((utc(worker.get("last_seen_at")) or now - timedelta(days=1)) < now - timedelta(minutes=3)
            or worker.get("state") == "owner_login"):
        return
    expired = (worker.get("mode_switch_blocked") == "web_session_expired"
               or (worker.get("number_backend") == "web" and worker.get("last_error_code") == "web_session_expired"))
    collection = jio_owner_login_col()
    health = await collection.find_one({"_id": "health"})
    if not expired:
        if health and health.get("active"):
            await collection.update_one({"_id": "health", "episode": health["episode"]}, {"$set": {"active": False}})
        return
    if not health:
        try:
            await collection.insert_one({"_id": "health", "episode": uuid.uuid4().hex, "active": True, "notified_ids": []})
        except DuplicateKeyError:
            pass
    elif not health.get("active"):
        await collection.update_one({"_id": "health", "episode": health["episode"], "active": False}, {"$set": {
            "active": True, "episode": uuid.uuid4().hex, "notified_ids": [], "notice_until": {}}})
    health = await collection.find_one({"_id": "health"})
    for owner_id in SUPER_ADMIN_IDS:
        lock = f"notice_until.{owner_id}"
        selector = {"_id": "health", "episode": health["episode"], "active": True,
            "notified_ids": {"$ne": owner_id}, "$or": [{lock: {"$exists": False}}, {lock: {"$lte": now}}]}
        claimed = await collection.find_one_and_update(selector, {"$set": {lock: now + timedelta(minutes=1)}},
                                                       return_document=ReturnDocument.AFTER)
        if not claimed:
            continue
        try:
            await context.bot.send_message(chat_id=owner_id,
                text="⚠️ Jio API login expired. API orders need owner reconnect. Phone/API mode was not changed automatically.",
                reply_markup=grid_kb([make_button("🔐 Login / Reconnect", "admin_jio_login")], columns=1))
        except TelegramError:
            continue  # keep the short retry lease; no repeated send loop
        await collection.update_one({"_id": "health", "episode": health["episode"]},
            {"$addToSet": {"notified_ids": owner_id}, "$unset": {lock: ""}})


def register(application):
    application.add_handler(CallbackQueryHandler(login_callback,
        pattern=r"^admin_jio_login(?:_[a-z]+:[a-f0-9]{32})?$"), group=HandlerGroups.ADMIN_SETTINGS)
