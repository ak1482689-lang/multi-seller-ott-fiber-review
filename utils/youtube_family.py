"""Browser-free YouTube Family manager and invitation-link inventory.

Google exposes no public Family-management API.  This module deliberately
does not log in to Google, reuse cookies, scrape pages, or claim that a member
accepted automatically.  It owns only encrypted manager metadata, unique link
stock, durable assignment, reminders, and admin-confirmed outcomes.
"""
from __future__ import annotations

import math
import re
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from cryptography.fernet import Fernet, InvalidToken
from pymongo import ReturnDocument

from config import YOUTUBE_FAMILY_ENCRYPTION_KEY
from database.connection import (
    services_col,
    youtube_family_activity_col,
    youtube_family_links_col,
    youtube_family_managers_col,
    youtube_family_subscriptions_col,
)
from utils.keyboards import grid_kb, make_button

ACCEPTANCE_WINDOW_HOURS = 24
GOOGLE_LINK_VALID_DAYS = 14
REMINDER_HOURS = (6, 18, 23)
DEFAULT_POOL_ID = "YOUTUBE-FAMILY-LINKS"

_EMAIL_RE = re.compile(
    r"^[A-Z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Z0-9.-]+\.[A-Z]{2,63}$",
    re.IGNORECASE,
)


class YouTubeFamilyError(RuntimeError):
    pass


def normalize_gmail(value: str) -> str:
    email = str(value or "").strip().casefold()
    if len(email) > 254 or not _EMAIL_RE.fullmatch(email):
        raise YouTubeFamilyError("Send a valid Gmail/Google Account email address.")
    return email


def validate_invitation_url(value: str) -> str:
    url = str(value or "").strip()
    if len(url) > 2000 or not url.startswith("https://"):
        raise YouTubeFamilyError("Each invitation link must start with https://")
    hostname = (urlparse(url).hostname or "").casefold()
    trusted = (
        hostname == "g.co"
        or hostname == "families.google.com"
        or hostname == "accounts.google.com"
        or hostname.endswith(".families.google.com")
    )
    if not trusted:
        raise YouTubeFamilyError("This does not look like a Google Family invitation link.")
    return url


def _fernet() -> Fernet:
    if not YOUTUBE_FAMILY_ENCRYPTION_KEY:
        raise YouTubeFamilyError(
            "YOUTUBE_FAMILY_ENCRYPTION_KEY is not configured on Railway."
        )
    try:
        return Fernet(YOUTUBE_FAMILY_ENCRYPTION_KEY.encode("ascii"))
    except Exception as exc:
        raise YouTubeFamilyError("YouTube Family encryption key is invalid.") from exc


def encrypt_manager_password(password: str) -> str:
    clean = str(password or "")
    if not clean:
        raise YouTubeFamilyError("Manager password cannot be empty.")
    return _fernet().encrypt(clean.encode("utf-8")).decode("ascii")


def decrypt_manager_password(ciphertext: str) -> str:
    try:
        return _fernet().decrypt(str(ciphertext or "").encode("ascii")).decode("utf-8")
    except (InvalidToken, ValueError, TypeError) as exc:
        raise YouTubeFamilyError("Stored manager password could not be decrypted.") from exc


def duration_months(duration: str) -> int:
    """Convert a paid plan duration to its customer-facing month count."""
    text = " ".join(str(duration or "").strip().casefold().split())
    match = re.fullmatch(r"(\d+)\s*(day|days|week|weeks|month|months|year|years)", text)
    if not match:
        return 1
    amount = max(1, int(match.group(1)))
    unit = match.group(2)
    if unit.startswith("year"):
        return amount * 12
    if unit.startswith("month"):
        return amount
    days = amount * (7 if unit.startswith("week") else 1)
    return max(1, math.ceil(days / 30))


async def record_activity(event: str, detail: str, **metadata) -> None:
    await youtube_family_activity_col().insert_one({
        "_id": f"YFA-{uuid.uuid4().hex[:16].upper()}",
        "event": str(event)[:80],
        "detail": str(detail)[:500],
        "metadata": metadata,
        "created_at": datetime.now(timezone.utc),
    })


async def eligible_manager_ids(*, exclude: set[str] | None = None) -> list[str]:
    now = datetime.now(timezone.utc)
    query = {
        "enabled": True,
        "status": "active",
        "premium_expires_at": {"$gt": now},
    }
    if exclude:
        query["_id"] = {"$nin": sorted(exclude)}
    rows = await youtube_family_managers_col().find(
        query, {"_id": 1},
    ).sort([("premium_expires_at", 1), ("created_at", 1)]).to_list(length=None)
    return [str(row["_id"]) for row in rows]


async def available_link_count() -> int:
    manager_ids = await eligible_manager_ids()
    if not manager_ids:
        return 0
    now = datetime.now(timezone.utc)
    return await youtube_family_links_col().count_documents({
        "manager_id": {"$in": manager_ids},
        "status": "available",
        "google_expires_at": {"$gt": now},
    })


async def sync_plan_stock() -> int:
    count = await available_link_count()
    result = await services_col().update_many(
        {"plans.delivery_mode": "youtube_family"},
        {"$set": {"plans.$[plan].stock": count}},
        array_filters=[{"plan.delivery_mode": "youtube_family"}],
    )
    return int(result.modified_count)


async def reserve_link(*, assignment_key: str, order_id: str, user_id: int,
                       gmail: str, subscription_id: str, cycle_number: int,
                       total_months: int,
                       exclude_managers: set[str] | None = None) -> dict | None:
    """Atomically reserve exactly one still-valid link for one lifecycle key."""
    links = youtube_family_links_col()
    existing = await links.find_one({"assignment_key": assignment_key})
    if existing:
        return existing
    manager_ids = await eligible_manager_ids(exclude=exclude_managers)
    if not manager_ids:
        return None
    now = datetime.now(timezone.utc)
    link = await links.find_one_and_update(
        {
            "manager_id": {"$in": manager_ids},
            "status": "available",
            "assignment_key": None,
            "google_expires_at": {"$gt": now},
        },
        {"$set": {
            "status": "pending",
            "assignment_key": assignment_key,
            "subscription_id": subscription_id,
            "order_id": order_id,
            "user_id": int(user_id),
            "customer_gmail": gmail,
            "cycle_number": max(1, int(cycle_number)),
            "total_months": max(1, int(total_months)),
            "delivered_at": now,
            "acceptance_deadline": now + timedelta(hours=ACCEPTANCE_WINDOW_HOURS),
            "updated_at": now,
        }},
        sort=[("created_at", 1)],
        return_document=ReturnDocument.AFTER,
    )
    if link:
        await record_activity(
            "link_reserved", f"Invitation link reserved for order {order_id}",
            link_id=link["_id"], manager_id=link["manager_id"],
            subscription_id=subscription_id, order_id=order_id,
        )
        await sync_plan_stock()
    return link


async def mark_customer_notified(link_id: str, *, notified_at: datetime | None = None) -> bool:
    """Start the disclosed 24-hour window only after Telegram accepted delivery."""
    when = notified_at or datetime.now(timezone.utc)
    result = await youtube_family_links_col().update_one(
        {
            "_id": link_id,
            "status": "pending",
            "customer_notified_at": None,
        },
        {"$set": {
            "customer_notified_at": when,
            "delivered_at": when,
            "acceptance_deadline": when + timedelta(hours=ACCEPTANCE_WINDOW_HOURS),
            "customer_notification_next_at": None,
            "customer_notification_locked_until": None,
            "updated_at": when,
        }},
    )
    return bool(result.modified_count)


def customer_delivery_text(link: dict, *, service_name: str) -> str:
    deadline = link["acceptance_deadline"]
    deadline_local = deadline.astimezone(ZoneInfo("Asia/Kolkata"))
    cycle = int(link.get("cycle_number") or 1)
    total = int(link.get("total_months") or 1)
    return (
        "🎟 YouTube Family Invitation\n\n"
        f"Service: {service_name}\n"
        f"Month: {cycle}/{total}\n"
        f"Google account: {link.get('customer_gmail')}\n\n"
        f"Join link:\n{link.get('url')}\n\n"
        "Accept the invitation with the Google account shown above, then tap "
        "I Joined. Your acceptance is confirmed only after an admin checks the "
        "official Google Family member list.\n\n"
        f"Bot acceptance deadline: {deadline_local.strftime('%d %b %Y, %I:%M %p IST')}\n"
        "If you do not join or report a join issue within 24 hours, this invitation is treated as missed "
        "and it is not eligible for a replacement or refund. If you cannot join, "
        "report the issue with the button below before the deadline. An admin "
        "will review it; another email is not guaranteed to be eligible."
    )


def customer_link_keyboard(link_id: str):
    """The same actions accompany initial delivery and every durable retry."""
    return grid_kb([
        make_button("✅ I Joined", f"yf_joined:{link_id}", style="success"),
        make_button("⚠️ Can't Join / Change Email", f"yf_issue:{link_id}", style="primary"),
    ], columns=1)


async def subscription_for_order(order_id: str) -> dict | None:
    return await youtube_family_subscriptions_col().find_one({"order_id": order_id})
