"""Purpose-bound encrypted owner commands; no cookies cross this boundary."""
from datetime import datetime, timedelta, timezone
import json
import re
import uuid

from cryptography.fernet import Fernet, InvalidToken

COLLECTION = "jio_owner_login"
SOURCE = "ott_owner_bot"
INPUT_STATES = {"owner_otp_required", "fiber_otp_required"}
ACTIVE_STATES = INPUT_STATES | {"fiber_link_required", "confirm", "awaiting_mobile", "queued"}
ACTIONS = {"start", "verify", "link", "link_verify", "check", "cancel"}


def utc(value):
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def input_guard(row, *, now=None):
    """Secret-free, bounded ownership for late codes, independent of the wizard."""
    now = utc(now) or datetime.now(timezone.utc)
    expiry = min((utc(row.get("expires_at")) or now) + timedelta(minutes=10), now + timedelta(minutes=15))
    return {"_id": f"input-guard:{row['owner_id']}", "owner_id": row["owner_id"],
            "session_id": row["session_id"], "expires_at": expiry}


def reserves_device(row, *, now=None):
    """Called under the device lease; a queued correction retains its fence."""
    now = utc(now) or datetime.now(timezone.utc)
    return bool(row and row.get("source") == SOURCE and (
        row.get("reserves_device") or row.get("command_state") == "running"
        or (row.get("state") in INPUT_STATES | {"fiber_link_required"}
            and (utc(row.get("expires_at")) or now) > now)))


def _binding(row):
    owner_id = row.get("owner_id")
    # Mongo decodes Telegram IDs above signed32 as bson.int64.Int64, an int
    # subclass. Accept that lossless representation, never bool/string/float.
    if (row.get("source") != SOURCE or not isinstance(owner_id, int) or isinstance(owner_id, bool) or owner_id <= 0
            or not re.fullmatch(r"[a-f0-9]{32}", str(row.get("session_id", "")))
            or not isinstance(row.get("device_id"), str) or not 1 <= len(row["device_id"]) <= 160):
        raise ValueError("Invalid owner command")
    return {**{k: row[k] for k in ("source", "session_id", "device_id")}, "owner_id": int(owner_id)}


def seal_command(key, row, action, values=None, *, now=None):
    now = utc(now) or datetime.now(timezone.utc)
    values = values or {}
    if action not in ACTIONS or not isinstance(values, dict):
        raise ValueError("Invalid owner command")
    allowed = {"start": {"mobile", "flow"}, "verify": {"otp"}, "link_verify": {"otp"}}.get(action, set())
    if set(values) != allowed:
        raise ValueError("Invalid owner command")
    if action == "start" and (not re.fullmatch(r"[6-9][0-9]{9}", str(values["mobile"]))
                              or values["flow"] not in {"MOBILE", "JIOFIBER"}):
        raise ValueError("Invalid owner login number")
    if action in {"verify", "link_verify"} and not re.fullmatch(r"[0-9]{6}", str(values["otp"])):
        raise ValueError("Enter only the six-digit Jio OTP")
    command_id = uuid.uuid4().hex
    expires = now + timedelta(seconds=120)
    payload = {**_binding(row), "command_id": command_id, "action": action,
               "expires": int(expires.timestamp()), "values": values}
    return {"command_id": command_id, "action": action, "command_state": "queued",
            "command_expires_at": expires, "queued_at": now,
            "command_ciphertext": Fernet(key.encode("ascii")).encrypt(json.dumps(payload).encode()).decode()}


def open_command(key, row, *, now=None):
    now = utc(now) or datetime.now(timezone.utc)
    expiry = utc(row.get("command_expires_at"))
    if not expiry or expiry <= now:
        raise ValueError("Expired owner command")
    try:
        payload = json.loads(Fernet(key.encode("ascii")).decrypt(row["command_ciphertext"].encode()))
        expected = {**_binding(row), "command_id": row["command_id"], "action": row["action"],
                    "expires": int(expiry.timestamp())}
        if row["action"] not in ACTIONS or any(payload.get(k) != v for k, v in expected.items()):
            raise ValueError("Invalid owner command")
        values = payload["values"]
        # Validate the decrypted values independently of the originating bot.
        seal_command(key, row, row["action"], values, now=now)
        return values
    except (InvalidToken, KeyError, TypeError, UnicodeError, json.JSONDecodeError):
        raise ValueError("Invalid owner command") from None


STATUS_TEXT = {
    "connected": "✅ Connected. The exact Fiber account was verified. Your selected Phone/API mode was not changed.",
    "owner_otp_required": "📩 Login OTP sent. Send only the 6-digit Jio login OTP here.",
    "fiber_link_required": "🔗 Login accepted. The configured Fiber still needs linking or selection. Tap Link Fiber to continue.",
    "fiber_otp_required": "📩 Fiber-linking OTP sent to the Fiber's current registered mobile. Send that 6-digit Jio OTP here, not the permanent login OTP.",
    "expired": "⏳ Login or OTP window expired. Tap Login / Reconnect for a fresh owner-confirmed attempt.",
    "cancelled": "Login recovery cancelled. The previous worker session and selected mode were not replaced.",
    "manual_review": "⚠️ Jio login needs review. Check Status first; an uncertain OTP request will not be repeated automatically.",
    "website_required": "🌐 Jio requires an additional website/account-selection step. Ask the worker owner to complete normal Jio verification. A separate browser login is not imported automatically. No verification bypass was attempted.",
    "rate_limited": "⏳ Jio's OTP limit is active. Wait before starting another attempt; no automatic resend will run.",
    "wrong_account": "⚠️ This login did not verify the configured Fiber. The worker's existing session was not replaced.",
    "failed": "⚠️ Login recovery could not complete. Check Status or reconnect; your existing session was not replaced.",
}
