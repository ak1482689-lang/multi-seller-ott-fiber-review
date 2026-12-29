"""Daily, rotating service announcements for this bot's own catalog/users.

The timetable is deterministic across restarts.  A date/slot ID is unique in
MongoDB, so overlapping schedulers cannot create two campaigns for one slot.
"""

from __future__ import annotations

import hashlib
import logging
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from pymongo.errors import DuplicateKeyError

from database.connection import broadcasts_col, services_col, users_col
from database.models import new_broadcast_log
from utils.helpers import (
    available_service_plans,
    effective_plan_stock,
    find_available_plan,
    find_service_by_id,
    format_price_for_currency,
    get_settings,
    get_user_currency,
    service_display_name,
    service_is_available,
)

logger = logging.getLogger(__name__)
IST = ZoneInfo("Asia/Kolkata")
BOT_OFFSET_MINUTES = 0
SLOT_GRACE = timedelta(minutes=20)


def _gap_minutes(day: date, slot: int) -> int:
    digest = hashlib.sha256(f"promo-gap:{day.isoformat()}:{slot}".encode()).digest()
    return 420 + digest[0] % 61  # seven to eight hours, varied every day


def slot_times(day: date, *, offset_minutes: int = BOT_OFFSET_MINUTES) -> tuple[datetime, ...]:
    """Three changing local-time slots, always >=7h apart, including midnight.

    The triangular phase visits early morning through evening without an
    abrupt wrap that would bunch the last slot of one day with the next day.
    The overnight gap can exceed eight hours, as agreed for exactly 3/day.
    """
    phase = day.toordinal() % 14
    phase = min(phase, 14 - phase)
    start = datetime.combine(day, time.min, IST) + timedelta(
        minutes=phase * 60 + offset_minutes,
    )
    second = start + timedelta(minutes=_gap_minutes(day, 1))
    third = second + timedelta(minutes=_gap_minutes(day, 2))
    return start, second, third


def due_slot(now: datetime, *, offset_minutes: int = BOT_OFFSET_MINUTES) -> int | None:
    local_now = now.astimezone(IST)
    for index, scheduled in enumerate(slot_times(local_now.date(), offset_minutes=offset_minutes)):
        if scheduled <= local_now < scheduled + SLOT_GRACE:
            return index
    return None


def render_message(log: dict, user: dict, settings: dict) -> str:
    currency = get_user_currency(user, settings)
    price = format_price_for_currency(log["price_inr"], currency, settings)
    return (
        "✨ Today's Service Pick\n\n"
        f"📦 {log['service_name']} — {log['plan_name']}\n"
        f"💰 Current price: {price}\n"
        "\nTap Buy Now to view the current checkout details. "
        "Price and availability may change."
    )


async def _eligible_offers() -> list[dict]:
    offers = []
    parent_cache = {}
    cursor = services_col().find({"is_active": {"$ne": False}, "archived_at": None})
    async for original in cursor:
        service = original
        if service.get("parent_service_id"):
            parent_id = str(service["parent_service_id"])
            if parent_id not in parent_cache:
                parent_cache[parent_id] = await find_service_by_id(services_col(), service["parent_service_id"])
            parent = parent_cache[parent_id]
            if not service_is_available(parent) or parent.get("parent_service_id"):
                continue
            service = {**service, "parent_is_active": True, "parent_service_name": parent.get("name")}
        plans = []
        for plan in available_service_plans(service):
            try:
                price = float(plan.get("price"))
            except (TypeError, ValueError, OverflowError):
                continue
            if not 0 < price < float("inf"):
                continue
            stock = effective_plan_stock(plan)
            if stock is not None and stock <= 0:
                continue
            if not plan.get("plan_id"):
                continue
            plans.append((price, plan))
        if not plans:
            continue
        price, plan = min(plans, key=lambda item: item[0])
        offers.append({
            "service_id": str(service["_id"]),
            "service_name": service_display_name(service),
            "plan_id": str(plan["plan_id"]),
            "plan_name": str(plan.get("name") or "Plan"),
            "price_inr": price,
        })
    return offers


async def refresh_offer(log: dict) -> dict | None:
    """Revalidate an already queued offer immediately before it is sent."""
    service = await find_service_by_id(services_col(), log.get("service_id"))
    if not service_is_available(service):
        return None
    if service.get("parent_service_id"):
        parent = await find_service_by_id(services_col(), service["parent_service_id"])
        if not service_is_available(parent) or parent.get("parent_service_id"):
            return None
        service = {**service, "parent_is_active": True, "parent_service_name": parent.get("name")}
    plan = find_available_plan(service, log.get("plan_id"))
    if not plan:
        return None
    stock = effective_plan_stock(plan)
    if stock is not None and stock <= 0:
        return None
    try:
        price = float(plan.get("price"))
    except (TypeError, ValueError, OverflowError):
        return None
    if not 0 < price < float("inf"):
        return None
    return {
        "service_name": service_display_name(service),
        "plan_name": str(plan.get("name") or "Plan"),
        "price_inr": price,
    }


async def _choose_offer(day: date) -> dict | None:
    offers = await _eligible_offers()
    if not offers:
        return None
    history = await broadcasts_col().find(
        {"kind": "auto_service", "status": {"$ne": "skipped"},
         "service_id": {"$ne": None}},
        {"service_id": 1, "created_at": 1},
    ).sort("created_at", -1).limit(1000).to_list(length=1000)
    last_used = {}
    used_today = set()
    for index, item in enumerate(history):
        service_id = str(item["service_id"])
        last_used.setdefault(service_id, index)
        created = item.get("created_at")
        if isinstance(created, datetime) and created.replace(tzinfo=created.tzinfo or timezone.utc).astimezone(IST).date() == day:
            used_today.add(service_id)
    # Never repeat a service within the same day. With <3 eligible services,
    # the remaining slot is skipped instead of recycling an announcement.
    available = [offer for offer in offers if offer["service_id"] not in used_today]
    if not available:
        return None
    return max(available, key=lambda item: (
        last_used.get(item["service_id"], 1001),
        -item["price_inr"],
        item["service_id"],
    ))


async def create_due_campaign(now: datetime) -> dict | None:
    slot = due_slot(now)
    if slot is None:
        return None
    day = now.astimezone(IST).date()
    campaign_id = f"AUTO-OTT-{day:%Y%m%d}-{slot + 1}"
    if await broadcasts_col().find_one({"_id": campaign_id}, {"_id": 1}):
        return None
    offer = await _choose_offer(day)
    if not offer:
        return None
    from admin.broadcast import _highest_recipient_id

    audience = {
        # Legacy customers predate the has_started_bot marker; explicit False
        # means an admin-created record that has never opened the bot.
        "$or": [{"has_started_bot": True}, {"has_started_bot": {"$exists": False}}],
        "is_blocked": {"$ne": True},
    }
    recipient_count = await users_col().count_documents(audience)
    log = new_broadcast_log(
        "all", "", recipient_count, sent_count=0, failed_count=0,
        kind="auto_service", status="queued", query_filter=audience,
        upper_user_id=await _highest_recipient_id(audience),
        service_id=offer["service_id"], plan_id=offer["plan_id"],
    )
    log.update(offer)
    log["_id"] = campaign_id
    log["message"] = render_message(log, {"preferred_currency": "INR"}, await get_settings())
    log["scheduled_for"] = slot_times(day)[slot].astimezone(timezone.utc)
    try:
        await broadcasts_col().insert_one(log)
    except DuplicateKeyError:
        return None
    return log


async def run_auto_promos(context) -> None:
    settings = await get_settings()
    if not settings.get("auto_promo_enabled", True):
        return
    now = datetime.now(timezone.utc)
    log = await create_due_campaign(now)
    if not log:
        return
    from admin.broadcast import _run_broadcast

    logger.info("Starting automatic OTT service campaign %s", log["_id"])
    await _run_broadcast(log["_id"], context)
