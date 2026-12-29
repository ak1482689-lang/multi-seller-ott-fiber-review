"""Safe MTProto helpers for Telegram-account inventory.

The bot never stores raw StringSession values or 2FA passwords. Each account
gets an independent encrypted session and, when required for buyer login, an
independently encrypted 2FA value.
"""
from __future__ import annotations

import asyncio
import logging
import re
from datetime import datetime, timedelta, timezone

import phonenumbers
from phonenumbers import geocoder
from cryptography.fernet import Fernet, InvalidToken
from telethon import TelegramClient, functions, types
from telethon.errors import (
    AuthKeyUnregisteredError,
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
    SessionExpiredError,
    SessionRevokedError,
)
from telethon.sessions import StringSession

from utils.error_log import log_error

from config import (
    TELEGRAM_API_HASH,
    TELEGRAM_API_ID,
    TELEGRAM_SESSION_ENCRYPTION_KEY,
)


logger = logging.getLogger(__name__)


class TelegramAccountError(RuntimeError):
    """An operator-safe error that never contains a session or password."""


class TelegramAccountSessionLostError(TelegramAccountError):
    """The stored collector session can no longer read the account's codes."""


async def _record_account_error(operation: str, exc: Exception) -> None:
    """Keep root-cause type visible without persisting phone/session/2FA data."""
    logger.warning("Telegram account operation failed: %s (%s)", operation, type(exc).__name__)
    await log_error(
        "telegram_accounts",
        f"{operation} failed",
        detail=type(exc).__name__,
    )


def normalize_phone(raw: str) -> str:
    """Return a conservative E.164-style phone number."""
    value = (raw or "").strip().replace(" ", "").replace("-", "")
    if value.startswith("00"):
        value = "+" + value[2:]
    if not value.startswith("+") or not value[1:].isdigit():
        raise TelegramAccountError("Use international format, for example +919000100022.")
    if not 8 <= len(value[1:]) <= 15:
        raise TelegramAccountError("Phone number length is invalid.")
    return value


def configuration_ready() -> bool:
    if not (TELEGRAM_API_ID and TELEGRAM_API_HASH and TELEGRAM_SESSION_ENCRYPTION_KEY):
        return False
    try:
        Fernet(TELEGRAM_SESSION_ENCRYPTION_KEY.encode("ascii"))
    except (ValueError, TypeError):
        return False
    return True


def _require_configuration() -> None:
    if not configuration_ready():
        raise TelegramAccountError(
            "Telegram account delivery is not configured. API_ID, API_HASH and "
            "TELEGRAM_SESSION_ENCRYPTION_KEY are required."
        )


def encrypt_session(session_string: str) -> str:
    _require_configuration()
    return Fernet(TELEGRAM_SESSION_ENCRYPTION_KEY.encode("ascii")).encrypt(
        session_string.encode("utf-8")
    ).decode("ascii")


def decrypt_session(encrypted_session: str) -> str:
    _require_configuration()
    try:
        return Fernet(TELEGRAM_SESSION_ENCRYPTION_KEY.encode("ascii")).decrypt(
            encrypted_session.encode("ascii")
        ).decode("utf-8")
    except (InvalidToken, ValueError, TypeError) as exc:
        raise TelegramAccountError("Stored Telegram session could not be decrypted.") from exc


def encrypt_2fa(password: str) -> str:
    """Encrypt a verified 2FA value before it reaches MongoDB."""
    if not password:
        raise TelegramAccountError("The verified 2FA password is empty.")
    return encrypt_session(password)


def decrypt_2fa(encrypted_password: str) -> str:
    """Decrypt 2FA only for the buyer assigned to the account."""
    if not encrypted_password:
        return ""
    return decrypt_session(encrypted_password)


def account_country(phone: str) -> str:
    """Return a readable country derived from the E.164 phone number."""
    try:
        number = phonenumbers.parse(normalize_phone(phone), None)
        country = geocoder.country_name_for_number(number, "en")
        if country:
            return str(country)
        region = phonenumbers.region_code_for_number(number)
        return str(region or "Unknown")
    except Exception:
        return "Unknown"


def parse_creation_year(text: str, *, current_year: int | None = None) -> int | None:
    """Extract TG DNA's estimated creation year from a bot response."""
    current_year = current_year or datetime.now(timezone.utc).year
    contextual = [
        int(value)
        for value in re.findall(
            r"(?:created|creation|registered|registration|date|year)[^\d]{0,60}((?:19|20)\d{2})",
            text or "",
            flags=re.IGNORECASE,
        )
    ]
    years = contextual or [
        int(value)
        for value in re.findall(r"(?<!\d)((?:19|20)\d{2})(?!\d)", text or "")
    ]
    return next((year for year in years if 2013 <= year <= current_year), None)


def parse_spam_status(text: str) -> str:
    """Normalize the official SpamBot reply for buyer-facing display."""
    lowered = " ".join((text or "").lower().split())
    free_markers = (
        "free as a bird",
        "no limits are currently applied",
        "no limits are applied",
        "not limited",
        "no restrictions",
        "your account is free",
        "good news, no limits",
    )
    if any(marker in lowered for marker in free_markers):
        return "spam_free"
    if re.search(r"\b(limited|limitations|restricted|restrictions)\b", lowered):
        return "limited"
    return "unknown"


async def _query_status_bot(client: TelegramClient, username: str) -> str:
    """Ask one status bot once; never fail a valid account if it is offline."""
    try:
        async with client.conversation(username, timeout=8, exclusive=False) as conversation:
            await conversation.send_message("/start")
            response = await conversation.get_response()
            # Some bots send a short greeting followed immediately by the
            # useful status. Collect a couple of already-arrived follow-ups.
            texts = [str(getattr(response, "message", "") or "")]
            await asyncio.sleep(0.5)
            latest = await client.get_messages(username, limit=3, min_id=int(response.id))
            texts.extend(str(getattr(item, "message", "") or "") for item in latest)
            return "\n".join(item for item in texts if item)
    except Exception:
        return ""


async def inspect_account_metadata(client: TelegramClient, phone: str) -> dict:
    """Best-effort country, estimated creation year and SpamBot status."""
    country = account_country(phone)
    dna_text, spam_text = await asyncio.gather(
        _query_status_bot(client, "TGDNABOT"),
        _query_status_bot(client, "SpamBot"),
    )
    created_year = parse_creation_year(dna_text)
    spam_status = parse_spam_status(spam_text)
    current_year = datetime.now(timezone.utc).year
    return {
        "country": country,
        "created_year": created_year,
        "account_age_years": max(0, current_year - created_year) if created_year else None,
        "spam_status": spam_status,
        "metadata_checked_at": datetime.now(timezone.utc),
    }


def _client(session_string: str | None = None) -> TelegramClient:
    _require_configuration()
    return TelegramClient(
        StringSession(session_string or ""),
        TELEGRAM_API_ID,
        TELEGRAM_API_HASH,
        device_model="Multi Seller OTT Delivery",
        system_version="Railway",
        app_version="1.0",
    )


async def _authorization_hashes(client: TelegramClient) -> list[int]:
    result = await client(functions.account.GetAuthorizationsRequest())
    return sorted({int(item.hash) for item in result.authorizations})


def _safe_flood_error(exc: FloodWaitError) -> TelegramAccountError:
    seconds = max(1, int(getattr(exc, "seconds", 0) or 0))
    return TelegramAccountError(f"Telegram rate limit active. Try again after {seconds} seconds.")


async def request_login_code(phone: str) -> dict:
    """Start one admin-authorized login without persisting any password."""
    phone = normalize_phone(phone)
    client = _client()
    try:
        await client.connect()
        sent = await client.send_code_request(phone)
        return {
            "phone": phone,
            "phone_code_hash": sent.phone_code_hash,
            "encrypted_pending_session": encrypt_session(client.session.save()),
            "code_length": max(4, min(8, int(getattr(getattr(sent, "type", None), "length", 5) or 5))),
        }
    except FloodWaitError as exc:
        raise _safe_flood_error(exc) from exc
    except TelegramAccountError:
        raise
    except Exception as exc:
        await _record_account_error("Login code request", exc)
        raise TelegramAccountError("Telegram could not send a login code for this number.") from exc
    finally:
        await client.disconnect()


async def complete_login(pending: dict, code: str,
                         passwords: str | list[str] | None) -> dict:
    """Finish one login, trying a bounded 2FA candidate list only when asked."""
    phone = normalize_phone(pending.get("phone", ""))
    if not re.fullmatch(r"\d{4,8}", code or ""):
        raise TelegramAccountError("Login code must contain 4 to 8 digits.")
    session_string = decrypt_session(pending.get("encrypted_pending_session", ""))
    client = _client(session_string)
    try:
        await client.connect()
        two_factor_required = False
        verified_2fa = None
        try:
            await client.sign_in(
                phone=phone,
                code=code,
                phone_code_hash=pending.get("phone_code_hash"),
            )
        except SessionPasswordNeededError:
            two_factor_required = True
            candidates = ([passwords] if isinstance(passwords, str) else list(passwords or []))
            candidates = list(dict.fromkeys(value for value in candidates if value))[:5]
            if not candidates:
                raise TelegramAccountError("2FA Failed: add the account's existing password and retry.")
            for candidate in candidates:
                try:
                    await client.sign_in(password=candidate)
                except PasswordHashInvalidError:
                    continue
                verified_2fa = candidate
                break
            if verified_2fa is None:
                raise TelegramAccountError("2FA Failed: none of the provided passwords worked.")

        if not await client.is_user_authorized():
            raise TelegramAccountError("Telegram login did not complete.")
        last_otp_message_id = 0
        try:
            service_messages = await client.get_messages(777000, limit=1)
            if service_messages:
                last_otp_message_id = int(service_messages[0].id)
        except Exception:
            # Login is already complete. Failing to read the baseline should
            # not discard a valid account; the ten-minute freshness rule still
            # protects the buyer path.
            last_otp_message_id = 0
        metadata = await inspect_account_metadata(client, phone)
        return {
            "phone": phone,
            "encrypted_session": encrypt_session(client.session.save()),
            "authorization_hashes": await _authorization_hashes(client),
            "last_otp_message_id": last_otp_message_id,
            "two_factor_required": two_factor_required,
            "verified_2fa": verified_2fa,
            **metadata,
        }
    except PhoneCodeInvalidError as exc:
        raise TelegramAccountError("The OTP is invalid. Re-enter it or request a fresh code.") from exc
    except PhoneCodeExpiredError as exc:
        raise TelegramAccountError("The OTP expired. Request a fresh code.") from exc
    except PasswordHashInvalidError as exc:
        raise TelegramAccountError("The mapped 2FA password is incorrect for this account.") from exc
    except FloodWaitError as exc:
        raise _safe_flood_error(exc) from exc
    except TelegramAccountError:
        raise
    except Exception as exc:
        await _record_account_error("Account login verification", exc)
        raise TelegramAccountError("Telegram account verification failed.") from exc
    finally:
        await client.disconnect()


async def fetch_latest_login_code(account: dict) -> dict | None:
    """Fetch one fresh login code from Telegram's official 777000 chat.

    Old messages are never returned: the message must be newer than the last
    code handed to the buyer and no older than ten minutes.
    """
    session_string = decrypt_session(account.get("encrypted_session", ""))
    client = _client(session_string)
    try:
        await client.connect()
        if not await client.is_user_authorized():
            raise TelegramAccountSessionLostError(
                "The stored Telegram account session is no longer authorized."
            )
        minimum_id = int(account.get("last_otp_message_id") or 0)
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=10)
        messages = await client.get_messages(777000, limit=12, min_id=minimum_id)
        for message in messages:
            text = str(getattr(message, "message", "") or "")
            message_date = getattr(message, "date", None)
            if message_date and message_date.tzinfo is None:
                message_date = message_date.replace(tzinfo=timezone.utc)
            if message_date and message_date < cutoff:
                continue
            lowered = text.lower()
            if "login" not in lowered and "code" not in lowered:
                continue
            match = re.search(r"(?<!\d)(\d{5,6})(?!\d)", text)
            if match:
                return {
                    "code": match.group(1),
                    "message_id": int(message.id),
                    "message_date": message_date or datetime.now(timezone.utc),
                }
        return None
    except FloodWaitError as exc:
        raise _safe_flood_error(exc) from exc
    except TelegramAccountError:
        raise
    except Exception as exc:
        await _record_account_error("Buyer OTP read", exc)
        raise TelegramAccountError("Could not read the latest Telegram login code.") from exc
    finally:
        await client.disconnect()


async def logout_collector_session(account: dict) -> None:
    """Log out only this bot's saved authorization, never a buyer's device.

    Explicitly revoked/expired sessions are already disconnected. Network or
    provider failures are NOT success: the caller must retain a retry path.
    """
    session_string = decrypt_session(account.get("encrypted_session", ""))
    client = _client(session_string)
    try:
        await asyncio.wait_for(client.connect(), 20)
        # Do not use account.resetAuthorization / resetAuthorizations: those
        # target other devices and can be restricted for fresh authorizations.
        # Raw RPC preserves errors that Telethon.log_out() converts to False.
        result = await asyncio.wait_for(client(functions.auth.LogOutRequest()), 20)
        if not isinstance(result, types.auth.LoggedOut):
            raise TelegramAccountError("Bot logout was not confirmed by Telegram. Please retry.")
    except (AuthKeyUnregisteredError, SessionExpiredError, SessionRevokedError):
        return  # Safe retry after logout succeeded but database finalization failed.
    except FloodWaitError as exc:
        raise _safe_flood_error(exc) from exc
    except TelegramAccountError:
        raise
    except Exception as exc:
        await _record_account_error("Bot authorization logout", exc)
        raise TelegramAccountError(
            "Bot logout is not confirmed. Please retry. Your phone sessions were not targeted."
        ) from exc
    finally:
        try:
            await asyncio.wait_for(client.disconnect(), 10)
        except Exception as exc:
            logger.warning("Bot logout connection cleanup failed (%s)", type(exc).__name__)
