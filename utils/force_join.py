"""Force-join channel parsing, migration and membership helpers.

Telegram's Bot API can check membership only with a numeric chat ID or a
public ``@username``. A private ``t.me/+...`` invite link is useful as the
customer join button, but it cannot replace the private channel's ``-100...``
ID for ``getChatMember``.
"""
from __future__ import annotations

import asyncio
import logging
import re
from urllib.parse import urlparse

from telegram import InlineKeyboardMarkup

from utils.keyboards import make_button, url_button


logger = logging.getLogger(__name__)


class ForceJoinConfigError(ValueError):
    """Raised when an admin-supplied force-join target is not verifiable."""


class ForceJoinVerificationError(RuntimeError):
    """Temporary Bot API/permission failure, distinct from a user not joining."""


_USERNAME_RE = re.compile(r"[A-Za-z][A-Za-z0-9_]{4,31}")
_PRIVATE_ID_RE = re.compile(r"-100\d{5,16}")


def _telegram_url(value: str) -> str:
    value = str(value or "").strip()
    if value.startswith("tg://"):
        if not value.startswith("tg://join?invite="):
            raise ForceJoinConfigError("Telegram join link must use tg://join?invite=... format.")
        return value
    if value.startswith("t.me/") or value.startswith("telegram.me/"):
        value = f"https://{value}"
    parsed = urlparse(value)
    if parsed.scheme not in {"http", "https"} or parsed.netloc.lower() not in {
        "t.me", "www.t.me", "telegram.me", "www.telegram.me",
    }:
        raise ForceJoinConfigError("Join link must be a valid t.me link.")
    return value


def _public_username_from_url(value: str) -> str | None:
    url = _telegram_url(value)
    if url.startswith("tg://"):
        return None
    path = urlparse(url).path.strip("/")
    if not path or path.startswith("+") or path.lower().startswith("joinchat/"):
        return None
    username = path.split("/", 1)[0]
    return username if _USERNAME_RE.fullmatch(username) else None


def parse_force_join_text(value: str) -> list[dict]:
    """Parse one target per line.

    Accepted formats:
      ``@publicchannel``
      ``https://t.me/publicchannel``
      ``-1001234567890 | https://t.me/+privateInvite``
      ``-1001234567890`` (the admin flow may generate a bot-owned link)
    """
    lines = [line.strip() for line in str(value or "").splitlines() if line.strip()]
    if not lines:
        raise ForceJoinConfigError("Send at least one channel, or send 'none' to disable force join.")
    if len(lines) > 20:
        raise ForceJoinConfigError("A maximum of 20 force-join channels can be configured.")

    channels = []
    seen = set()
    for index, line in enumerate(lines, start=1):
        target, separator, supplied_url = line.partition("|")
        target = target.strip()
        supplied_url = supplied_url.strip() if separator else ""

        if target.startswith("@"):
            username = target[1:]
            if not _USERNAME_RE.fullmatch(username):
                raise ForceJoinConfigError(f"Line {index}: invalid public channel username.")
            chat_id: int | str = f"@{username}"
            join_url = _telegram_url(supplied_url) if supplied_url else f"https://t.me/{username}"
            title = f"@{username}"
        elif _PRIVATE_ID_RE.fullmatch(target):
            chat_id = int(target)
            join_url = _telegram_url(supplied_url) if supplied_url else ""
            title = "Private Channel"
        elif target.startswith(("https://", "http://", "t.me/", "telegram.me/", "tg://")):
            join_url = _telegram_url(target)
            username = _public_username_from_url(join_url)
            if not username:
                raise ForceJoinConfigError(
                    f"Line {index}: private invite link detected. Send its numeric channel ID too, "
                    f"like `-1001234567890 | {join_url}`."
                )
            chat_id = f"@{username}"
            title = f"@{username}"
        elif _USERNAME_RE.fullmatch(target):
            chat_id = f"@{target}"
            join_url = _telegram_url(supplied_url) if supplied_url else f"https://t.me/{target}"
            title = f"@{target}"
        else:
            raise ForceJoinConfigError(
                f"Line {index}: use @username, a public t.me link, or `-100ID | private invite link`."
            )

        identity = str(chat_id).casefold()
        if identity in seen:
            continue
        seen.add(identity)
        channels.append({"chat_id": chat_id, "join_url": join_url, "title": title})
    return channels


def force_join_channels(settings: dict) -> list[dict]:
    """Return normalized channels, including migration from the legacy field."""
    configured = settings.get("force_join_channels")
    normalized = []
    if isinstance(configured, list):
        for row in configured:
            if not isinstance(row, dict):
                continue
            chat_id = row.get("chat_id")
            if isinstance(chat_id, str):
                chat_id = chat_id.strip()
                if _PRIVATE_ID_RE.fullmatch(chat_id):
                    chat_id = int(chat_id)
                elif not chat_id.startswith("@"):
                    continue
            if not isinstance(chat_id, (int, str)):
                continue
            join_url = str(row.get("join_url") or row.get("url") or "").strip()
            if not join_url and isinstance(chat_id, str) and chat_id.startswith("@"):
                join_url = f"https://t.me/{chat_id[1:]}"
            if not join_url:
                continue
            try:
                join_url = _telegram_url(join_url)
            except ForceJoinConfigError:
                continue
            title = str(row.get("title") or chat_id).strip()[:64]
            normalized.append({"chat_id": chat_id, "join_url": join_url, "title": title})
    if normalized:
        return normalized

    legacy = str(settings.get("force_join_channel") or "").strip()
    if not legacy:
        return []
    try:
        return parse_force_join_text(legacy)
    except ForceJoinConfigError:
        # A legacy private invite link alone was never verifiable. Do not lock
        # every customer out forever; the admin screen now explains how to
        # save it with its numeric chat ID.
        return []


def force_join_fingerprint(channels: list[dict]) -> str:
    return "|".join(
        f"{row['chat_id']}:{row['join_url']}" for row in channels
    )


def chat_member_is_joined(member) -> bool:
    status = str(getattr(member, "status", "") or "")
    if status in {"member", "administrator", "creator"}:
        return True
    return status == "restricted" and bool(getattr(member, "is_member", False))


async def missing_force_join_channels(bot, user_id: int, channels: list[dict]) -> list[dict]:
    semaphore = asyncio.Semaphore(5)

    async def check_one(channel: dict):
        async with semaphore:
            member = await bot.get_chat_member(
                chat_id=channel["chat_id"], user_id=user_id,
            )
            return channel, chat_member_is_joined(member)

    results = await asyncio.gather(
        *(check_one(channel) for channel in channels),
        return_exceptions=True,
    )
    missing = []
    failed = []
    for channel, result in zip(channels, results):
        if isinstance(result, BaseException):
            failed.append((channel, result))
        elif not result[1]:
            missing.append(channel)
    if failed:
        channel, exc = failed[0]
        logger.warning(
            "Force-join membership verification failed for %s: %s",
            channel.get("chat_id"), exc,
        )
        raise ForceJoinVerificationError(
            "Channel membership verification is temporarily unavailable. Please try again shortly."
        ) from exc
    return missing


def force_join_keyboard(
    channels: list[dict],
    *,
    check_callback_data: str = "check_force_join",
) -> InlineKeyboardMarkup:
    rows = []
    multiple = len(channels) > 1
    for index, channel in enumerate(channels, start=1):
        title = str(channel.get("title") or f"Channel {index}").strip()
        label = f"📢 Join {index}: {title}" if multiple else f"📢 Join {title}"
        rows.append([url_button(label[:64], url=channel["join_url"])])
    rows.append([
        make_button(
            "✅ I've Joined All",
            callback_data=check_callback_data,
            style="success",
        )
    ])
    return InlineKeyboardMarkup(rows)
