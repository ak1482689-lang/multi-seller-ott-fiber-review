"""
utils/helpers.py — get_settings (cached), price formatting, coupon validation,
duration parser, spin wheel RNG, and other shared pure/impure helpers.
"""
import asyncio
import random
import time
from datetime import datetime, timezone, timedelta

import pytz
from pymongo import ReturnDocument

from database.connection import settings_col, record_database_failure
from database.models import DEFAULT_SETTINGS
from config import TIMEZONE

_LOCAL_TZ = pytz.timezone(TIMEZONE)

# --- Settings cache (avoid a DB round-trip on every single tap) ---
_settings_cache: dict | None = None
_settings_cache_at: float = 0.0
_settings_refresh_task: asyncio.Task | None = None
_settings_cache_generation = 0
_SETTINGS_TTL_SECONDS = 30


def sort_services_for_catalog(services: list[dict]) -> list[dict]:
    """Give the shop and admin the same oldest-added-first service order.

    New services have created_at; legacy records without it retain their
    relative database order instead of being rearranged by a random callback ID.
    """
    def key(item: tuple[int, dict]):
        index, service = item
        created = service.get("created_at")
        if isinstance(created, datetime):
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            return (0, created.timestamp(), str(service.get("_id") or ""))
        return (1, index, "")

    return [service for _, service in sorted(enumerate(services), key=key)]


async def _refresh_settings(cache_generation: int) -> dict:
    """Load/backfill settings once for every concurrent cache refresh."""
    global _settings_cache, _settings_cache_at
    doc = await settings_col().find_one({"_id": "bot_settings"})
    if doc is None:
        doc = DEFAULT_SETTINGS.copy()
        await settings_col().insert_one(doc)
    else:
        # This deployment used to ship with a 15-minute payment window. Move
        # that old default to 60 minutes exactly once. A different value that
        # an admin deliberately configured is preserved, and the version flag
        # prevents a later change back to 15 from being overwritten.
        try:
            expiry_policy_version = int(doc.get("payment_expiry_policy_version") or 0)
        except (TypeError, ValueError, OverflowError):
            expiry_policy_version = 0
        if expiry_policy_version < 2:
            expiry_updates = {"payment_expiry_policy_version": 2}
            if doc.get("payment_expiry_minutes") in {15, "15"}:
                expiry_updates["payment_expiry_minutes"] = 60
            await settings_col().update_one(
                {"_id": "bot_settings"}, {"$set": expiry_updates},
            )
            doc.update(expiry_updates)

        missing = {k: v for k, v in DEFAULT_SETTINGS.items() if k not in doc}
        if missing:
            await settings_col().update_one({"_id": "bot_settings"}, {"$set": missing})
            doc.update(missing)

        missing_networks = {
            net: cfg for net, cfg in DEFAULT_SETTINGS["usdt_networks"].items()
            if net not in doc.get("usdt_networks", {})
        }
        if missing_networks:
            network_updates = {f"usdt_networks.{net}": cfg for net, cfg in missing_networks.items()}
            await settings_col().update_one({"_id": "bot_settings"}, {"$set": network_updates})
            doc.setdefault("usdt_networks", {}).update(missing_networks)

        # One-time migration for the old shipped contact username. Custom
        # usernames chosen by an owner are deliberately never overwritten.
        if doc.get("admin_username") == "MULTISELLERMAIN":
            await settings_col().update_one(
                {"_id": "bot_settings", "admin_username": "MULTISELLERMAIN"},
                {"$set": {"admin_username": "MULTIxSELLER"}},
            )
            doc["admin_username"] = "MULTIxSELLER"

    if cache_generation == _settings_cache_generation:
        _settings_cache = doc
        _settings_cache_at = time.monotonic()
    return doc


async def get_settings(force_refresh: bool = False) -> dict:
    """Return settings with a 30-second, single-flight cache.

    The first request after the TTL refreshes from MongoDB. Simultaneous taps
    share that refresh instead of producing a burst of identical reads and
    migration writes. Admin changes still invalidate the cache immediately.
    """
    global _settings_refresh_task
    now = time.monotonic()
    if (
        not force_refresh
        and _settings_cache is not None
        and (now - _settings_cache_at) < _SETTINGS_TTL_SECONDS
    ):
        return _settings_cache

    loop = asyncio.get_running_loop()
    task = _settings_refresh_task
    if task is None or task.done() or task.get_loop() is not loop:
        task = loop.create_task(
            _refresh_settings(_settings_cache_generation),
            name="settings-cache-refresh",
        )
        _settings_refresh_task = task
    try:
        # Cancellation of one customer update must not cancel the shared load
        # for every other update waiting on the same settings refresh.
        return await asyncio.shield(task)
    except Exception as exc:
        # Settings are read overwhelmingly more often than they are changed.
        # During a brief Atlas transport interruption, the last confirmed
        # settings are safer and much faster than making every button wait for
        # another server-selection timeout.  Admin writes still invalidate the
        # cache, and a cold process with no confirmed copy still fails closed.
        if record_database_failure(exc) and _settings_cache is not None:
            return _settings_cache
        raise
    finally:
        if _settings_refresh_task is task and task.done():
            _settings_refresh_task = None


def invalidate_settings_cache():
    """Call this immediately after any admin settings write so changes go live at once."""
    global _settings_cache, _settings_refresh_task, _settings_cache_generation
    _settings_cache = None
    _settings_cache_generation += 1
    _settings_refresh_task = None


async def generate_order_id(now: datetime | None = None) -> str:
    """Return an atomic, readable order ID such as ``ORD-010101-0001``.

    The date-scoped Mongo counter makes IDs sequential and collision-safe
    across concurrent bot workers. Gaps are acceptable when a checkout is
    abandoned after reserving an ID.
    """
    from database import connection as db_connection

    current = now or datetime.now(timezone.utc)
    date_key = current.strftime("%y%m%d")
    counter = await db_connection.counters_col().find_one_and_update(
        {"_id": f"order:{date_key}"},
        {"$inc": {"seq": 1}, "$setOnInsert": {"created_at": current}},
        upsert=True,
        return_document=ReturnDocument.AFTER,
    )
    return f"ORD-{date_key}-{int(counter['seq']):04d}"


# --- Price formatting ---
def format_price(amount: float, currency_symbol: str = "₹") -> str:
    try:
        value = parse_finite_float(amount)
    except (TypeError, ValueError, OverflowError):
        # Keep admin/customer screens usable so a corrupt legacy balance or
        # price can be identified and repaired instead of crashing the bot.
        return f"{currency_symbol}Invalid"
    return f"{currency_symbol}{value:,.0f}" if value == int(value) else f"{currency_symbol}{value:,.2f}"


def parse_finite_float(value, *, minimum: float | None = None,
                       maximum: float | None = None) -> float:
    """Parse an admin/user supplied number and reject NaN/Infinity.

    Plain ``float()`` accepts values such as ``nan`` and ``inf``.  Those
    values bypass ordinary ``<= 0`` checks and can permanently poison wallet
    balances, prices, and conversion rates in MongoDB.  All money/config text
    inputs should pass through this helper before they reach the database.
    """
    import math

    number = float(str(value).strip().replace(",", ""))
    if not math.isfinite(number):
        raise ValueError("number must be finite")
    if minimum is not None and number < minimum:
        raise ValueError(f"number must be at least {minimum}")
    if maximum is not None and number > maximum:
        raise ValueError(f"number must be at most {maximum}")
    return number


def format_usdt(amount: float) -> str:
    """Format a real USDT amount and preserve four-decimal match suffixes."""
    value = parse_finite_float(amount, minimum=0)
    rendered = f"{value:,.4f}".rstrip("0").rstrip(".")
    return f"{rendered} USDT"


async def review_channel_is_private(bot, channel_id) -> bool:
    """Return whether buyer identity is safe to include in a review channel.

    Telegram chats with a public username can be opened by anyone. If the
    chat cannot be inspected, fail closed and keep the identity redacted.
    """
    try:
        chat = await bot.get_chat(channel_id)
    except Exception:
        return False
    return not bool(getattr(chat, "username", None))


def parse_whole_number(value, *, minimum: int | None = None,
                       maximum: int | None = None) -> int:
    """Parse a finite integer without silently truncating decimal input."""
    number = parse_finite_float(value)
    if not number.is_integer():
        raise ValueError("number must be whole")
    result = int(number)
    if minimum is not None and result < minimum:
        raise ValueError(f"number must be at least {minimum}")
    if maximum is not None and result > maximum:
        raise ValueError(f"number must be at most {maximum}")
    return result


def active_button_emoji_ids(settings: dict) -> dict | None:
    """Only surface settings['button_emoji_ids'] (fixed-menu custom emoji IDs)
    when the admin has confirmed settings['premium_emoji_enabled'] is True —
    otherwise Telegram silently drops icon_custom_emoji_id anyway (no active
    Premium on the bot owner's account), so there's no point passing it and
    every make_button() call falls back cleanly to its plain-unicode emoji."""
    if settings.get("premium_emoji_enabled") and settings.get("button_emoji_ids"):
        return settings["button_emoji_ids"]
    return None


def get_user_currency(user: dict | None, settings: dict) -> str:
    """The currency code to display prices in for this user.

    Falls back to settings['currency'] (bot default) if the user hasn't
    picked one yet — callers that need to force a pick should check
    user.get('preferred_currency') is None themselves (see handlers/start.py
    and handlers/currency.py) rather than relying on this fallback.
    """
    if user and user.get("preferred_currency"):
        return user["preferred_currency"]
    return settings.get("currency", "INR")


def get_currency_rate(currency_code: str, settings: dict) -> float:
    """INR needed to buy 1 unit of currency_code. Returns 0 if unset/unknown
    (callers treat 0 as 'not configured yet').

    Each entry in available_currencies can carry its own 'rate' now, so USD,
    EUR, AED etc. are no longer all forced to share the crypto-deposit
    USDT/INR rate — that single global rate previously meant every non-INR
    currency converted identically regardless of its real-world value.
    USDT specifically still falls back to settings['usdt_inr_rate'] (the
    rate used for actual crypto payment math) when it has no explicit 'rate'
    of its own, for backward compatibility with bots set up before this change.
    """
    if currency_code == "INR":
        return 1.0
    for c in settings.get("available_currencies", []):
        if c["code"] == currency_code:
            rate = c.get("rate")
            if rate and rate > 0:
                return rate
            break
    if currency_code == "USDT":
        return settings.get("usdt_inr_rate", 0.0)
    return 0.0


def currency_symbol_for(currency_code: str, settings: dict) -> str:
    for c in settings.get("available_currencies", []):
        if c["code"] == currency_code:
            return c["symbol"]
    return settings.get("currency_symbol", "₹")


def convert_from_inr(amount_inr: float, currency_code: str, settings: dict) -> float | None:
    """Convert a base INR price into the target currency. Returns None if the
    target currency needs a conversion rate that isn't configured yet,
    so callers can fall back to showing INR instead of a bogus $0.00."""
    if currency_code == "INR":
        return amount_inr
    rate = get_currency_rate(currency_code, settings)
    if not rate or rate <= 0:
        return None
    return amount_inr / rate


def format_price_for_currency(amount_inr: float, currency_code: str, settings: dict) -> str:
    """Single-currency price display — ONLY the user's selected currency is
    shown (no more dual ₹+$ display). If the target currency can't be
    converted yet (missing rate), silently falls back to INR so a price is
    always shown."""
    converted = convert_from_inr(amount_inr, currency_code, settings)
    if converted is None:
        return format_price(amount_inr, settings.get("currency_symbol", "₹"))
    symbol = currency_symbol_for(currency_code, settings)
    if currency_code == "USDT":
        # Crypto payment matching intentionally uses a four-decimal suffix.
        # Preserve it in every USDT wallet/price display so an exact 5.0066
        # deposit never appears to have been reduced to a rounded $5.01.
        value = parse_finite_float(converted)
        rendered = f"{value:,.4f}".rstrip("0").rstrip(".")
        if "." in rendered and len(rendered.rsplit(".", 1)[1]) == 1:
            rendered += "0"
        return f"{symbol}{rendered}"
    return format_price(converted, symbol)


def format_button_label(name: str, price_inr: float, stock: int | None, currency_code: str,
                         settings: dict, flash_sale: bool = False, original_price_inr: float | None = None) -> str:
    """<Name> | <price in user's chosen currency> | 📦 <stock> — consistent
    format everywhere a service/plan/buy/combo button is rendered.

    - Unlimited stock (stock is None) -> no 📦 segment.
    - Sold out (stock == 0) -> "❌ Sold Out" replaces the whole price+stock segment.
    - Flash sale with a higher original_price_inr -> shows the struck-through
      original price inline (not just a 🔥 emoji) so the discount is visible
      right on the plan-list button, not only after opening plan detail.
    """
    if stock == 0:
        return f"{name} | ❌ Sold Out"

    price_str = format_price_for_currency(price_inr, currency_code, settings)
    if flash_sale and original_price_inr and original_price_inr > price_inr:
        old_str = format_price_for_currency(original_price_inr, currency_code, settings)
        price_str = f"{old_str}➜{price_str} 🔥"
    elif flash_sale:
        price_str = f"{price_str} 🔥"
    if stock is None:
        return f"{name} | {price_str}"
    return f"{name} | {price_str} | 📦 {stock}"


def effective_plan_stock(plan: dict) -> int | None:
    """The stock number that should actually be DISPLAYED/used for sold-out
    checks, based on the plan's delivery_mode — NOT the raw plan['stock']
    field, which is only meaningful for manual mode.

    Bug this fixes: plan['stock'] is set once at plan-creation time and nothing
    kept it in sync with the real inventory afterwards. So an admin adding
    credentials via '📦 Add Stock (Auto)' (which only pushes into
    plans.stock_pool) or switching a plan to Auto/Shared mode kept showing
    the stale original plan['stock'] value (usually None/"unlimited") forever,
    regardless of how much real stock existed. Computing it fresh from the
    mode-appropriate source every time means it's always correct:
      - auto:   number of credentials left in stock_pool
      - shared: total free slots across all shared credentials (0 if none added yet)
      - manual: the admin-set plan['stock'] as-is (None = unlimited, by design)
    """
    mode = plan.get("delivery_mode", "manual")
    if mode == "supplier":
        snapshot = plan.get("supplier_api") or {}
        checked_at = snapshot.get("checked_at")
        checked = ensure_utc(checked_at) if isinstance(checked_at, datetime) else None
        if (snapshot.get("enabled") is not True or not checked
                or checked > datetime.now(timezone.utc) + timedelta(seconds=60)
                or checked < datetime.now(timezone.utc) - timedelta(seconds=900)):
            return 0
        stock = (snapshot.get("route_available_stock") if plan.get("supplier_route")
                 else snapshot.get("stock"))
        return stock if type(stock) is int and stock >= 0 else 0
    if mode == "auto":
        return len(plan.get("stock_pool", []))
    if mode == "shared":
        creds = [
            credential for credential in plan.get("shared_credentials", [])
            if credential.get("is_active", True)
        ]
        if not creds:
            return 0
        return sum(max(c.get("max_slots", 0) - c.get("slots_used", 0), 0) for c in creds)
    if mode == "youtube_family":
        # Browser-free invitation stock is kept in its own durable collection.
        # Every add/reserve/cancel/expiry operation synchronizes this cached
        # count so the synchronous catalog helper remains cheap.
        try:
            return max(0, int(plan.get("stock", 0) or 0))
        except (TypeError, ValueError, OverflowError):
            return 0
    return plan.get("stock")


def plan_required_info(service: dict | None, plan: dict | None) -> str:
    """Resolve the checkout question for one plan.

    Missing/legacy mode inherits the service default.  ``disabled`` is an
    explicit per-plan opt-out, while ``custom`` uses the plan's own prompt.
    """
    service = service or {}
    plan = plan or {}
    if plan.get("delivery_mode") == "youtube_family":
        return "Send the Gmail/Google Account that will accept the family invitation."
    mode = str(plan.get("required_info_mode") or "inherit").strip().lower()
    if mode == "disabled":
        return ""
    if mode == "custom":
        return str(plan.get("required_info") or "").strip()
    return str(service.get("required_info") or "").strip()


def service_is_available(service: dict | None) -> bool:
    """Return whether a service may be opened or purchased by a customer."""
    return bool(
        service
        and service.get("is_active", True)
        and not service.get("archived_at")
        and (
            not service.get("parent_service_id")
            or service.get("parent_is_active", True)
        )
    )


def service_display_name(service: dict | None) -> str:
    """Show a sub-service as ``Main › Sub`` while keeping roots unchanged."""
    if not service:
        return "Unknown Service"
    name = str(service.get("name") or "Service")
    parent_name = str(service.get("parent_service_name") or "").strip()
    if service.get("parent_service_id") and parent_name:
        return f"{parent_name} › {name}"
    return name


def plan_is_available(plan: dict | None) -> bool:
    """Keep legacy plans active while honoring new archive metadata."""
    return bool(
        plan
        and plan.get("is_active", True)
        and not plan.get("archived_at")
    )


def available_service_plans(service: dict | None) -> list[dict]:
    if not service_is_available(service):
        return []
    return [plan for plan in service.get("plans", []) if plan_is_available(plan)]


def find_available_plan(service: dict | None, plan_id: str) -> dict | None:
    return next(
        (plan for plan in available_service_plans(service) if plan.get("plan_id") == plan_id),
        None,
    )


# --- Duration parsing (single source of truth) ---
PERMANENT_DURATION_ALIASES = frozenset({
    "lifetime", "life time", "permanent", "no expiry", "no expiration",
})


def is_permanent_duration(duration: str | None) -> bool:
    """Return whether a plan duration intentionally has no expiry date."""
    return (
        isinstance(duration, str)
        and " ".join(duration.strip().casefold().split()) in PERMANENT_DURATION_ALIASES
    )


def normalize_plan_duration(duration: str | None) -> str:
    """Store every accepted permanent spelling with one buyer-facing label."""
    value = " ".join(str(duration or "").strip().split())
    return "Lifetime" if is_permanent_duration(value) else value


def duration_to_days(duration: str) -> int | None:
    """Turn '1 Month' / '3 Month' / '1 Year' / '2 Year' / '7 Days' style strings
    into a day count. Used identically at order-completion (expiry) time and
    reminder-scheduling time so they never disagree. Permanent plans return
    ``None`` and therefore never receive an invented expiry date.
    """
    if not isinstance(duration, str) or not duration.strip():
        raise ValueError(f"Unrecognized duration format: {duration!r}")
    duration = duration.strip().lower()
    if is_permanent_duration(duration):
        return None
    parts = duration.split()
    if len(parts) != 2:
        raise ValueError(f"Unrecognized duration format: {duration!r}")

    try:
        n = int(parts[0])
    except ValueError:
        raise ValueError(f"Unrecognized duration format: {duration!r}")

    if n <= 0:
        raise ValueError(f"Duration must be positive: {duration!r}")

    unit = parts[1].rstrip("s")  # day(s), week(s), month(s), year(s)

    if unit == "day":
        return n
    elif unit == "week":
        return n * 7
    elif unit == "month":
        return n * 30
    elif unit == "year":
        return n * 365
    else:
        raise ValueError(f"Unrecognized duration unit: {unit!r} in {duration!r}")


def compute_expiry(duration: str, from_dt: datetime | None = None) -> datetime | None:
    from_dt = from_dt or datetime.now(timezone.utc)
    days = duration_to_days(duration)
    if days is None:
        return None
    return from_dt + timedelta(days=days)


def ensure_utc(dt: datetime | None) -> datetime | None:
    """Motor returns naive datetimes when read back from MongoDB. Re-attach
    tzinfo=utc before any comparison to avoid
    'TypeError: can't compare offset-naive and offset-aware datetimes'.
    """
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def format_datetime_local(dt: datetime | None, fmt: str = "%d %b %Y, %I:%M %p") -> str:
    """Format a datetime for display in the configured local timezone
    (config.TIMEZONE, default Asia/Kolkata) instead of raw UTC — every
    user-facing date (order expiry, transaction history, flash sale end
    time, renewal reminders) should go through this, not a bare .strftime()
    on a UTC value, or times will look wrong to users who don't think in UTC.
    """
    dt = ensure_utc(dt)
    if dt is None:
        return "N/A"
    return dt.astimezone(_LOCAL_TZ).strftime(fmt)


# --- Coupon validation ---
async def validate_coupon(code: str, user_id: int, service_id: str, order_amount: float,
                           coupons_collection) -> tuple[bool, str, float]:
    """Returns (is_valid, message, discount_amount)."""
    coupon = await coupons_collection.find_one({"code": code.upper()})
    if not coupon:
        return False, "❌ Invalid coupon code.", 0.0

    if not coupon.get("is_active", False):
        return False, "❌ This coupon is no longer active.", 0.0

    try:
        order_amount = parse_finite_float(order_amount, minimum=0)
        min_order = parse_finite_float(coupon.get("min_order", 0.0), minimum=0)
        max_uses = parse_whole_number(coupon.get("max_uses", 0), minimum=0)
        used_count = parse_whole_number(coupon.get("used_count", 0), minimum=0)
        discount_type = coupon.get("discount_type")
        if discount_type == "percent":
            discount_value = parse_finite_float(
                coupon.get("discount_value"), minimum=0, maximum=100,
            )
        elif discount_type == "flat":
            discount_value = parse_finite_float(coupon.get("discount_value"), minimum=0)
        else:
            raise ValueError("unknown discount type")
    except (TypeError, ValueError, OverflowError):
        return False, "❌ This coupon has an invalid configuration. Please contact support.", 0.0

    expiry = ensure_utc(coupon.get("expiry"))
    if expiry and datetime.now(timezone.utc) > expiry:
        return False, "❌ This coupon has expired.", 0.0

    if order_amount < min_order:
        return False, f"❌ Minimum order of {format_price(min_order)} required for this coupon.", 0.0

    if max_uses and used_count >= max_uses:
        return False, "❌ This coupon has reached its usage limit.", 0.0

    if user_id in coupon.get("used_by", []):
        return False, "❌ You have already used this coupon.", 0.0

    restricted_service = coupon.get("service_id")
    if restricted_service and restricted_service != service_id:
        return False, "❌ This coupon is not valid for this service.", 0.0

    if discount_type == "percent":
        discount = order_amount * (discount_value / 100)
    else:
        discount = discount_value

    discount = round(min(discount, order_amount), 2)
    return True, "✅ Coupon applied!", discount


# --- Spin wheel RNG (weighted random) ---
def spin_wheel(spin_rewards: list[dict]) -> dict:
    """Weighted-random pick from settings.spin_rewards (each has a `probability`)."""
    weights = [r["probability"] for r in spin_rewards]
    return random.choices(spin_rewards, weights=weights, k=1)[0]


TICKET_STATUS_LABELS = {
    "open": "🟡 Open",
    "in_progress": "🔵 Replied",
    "resolved": "🔵 Replied",  # legacy value, kept for tickets created before this field existed
    "closed": "⚪ Closed",
}

ACTIVE_TICKET_STATUSES = {"open", "in_progress"}


def ticket_status_label(status: str | None) -> str:
    return TICKET_STATUS_LABELS.get(status, f"⚪ {status or 'Archived'}")


def ticket_is_archived(ticket_or_status: dict | str | None) -> bool:
    """Treat every legacy non-active state as chat history.

    Older deployments used ``resolved`` and some very old documents can have
    no status at all.  Keeping this rule in one place prevents those chats
    from disappearing between the Open Chats and History screens.
    """
    status = ticket_or_status.get("status") if isinstance(ticket_or_status, dict) else ticket_or_status
    return status not in ACTIVE_TICKET_STATUSES


async def find_service_by_id(services_collection, service_id) -> dict | None:
    """Find a service referenced by Telegram callback data.

    Current services use string IDs, but older Mongo documents may have an
    ObjectId generated by Mongo. Telegram callback data always turns that ID
    into text, so retain compatibility with both schemas.
    """
    service = await services_collection.find_one({"_id": service_id})
    if service:
        return service

    if not isinstance(service_id, str):
        return None

    from bson import ObjectId
    try:
        return await services_collection.find_one({"_id": ObjectId(service_id)})
    except Exception:
        return None


def can_check_in(last_checkin: datetime | None, cooldown_hours: int = 24) -> bool:
    if last_checkin is None:
        return True
    last_checkin = ensure_utc(last_checkin)
    return datetime.now(timezone.utc) - last_checkin >= timedelta(hours=cooldown_hours)


# --- Safe Markdown sending for admin-editable free text ---
async def reply_markdown_safe(message, text: str, **kwargs):
    """Like message.reply_text(text, parse_mode='Markdown', **kwargs) but falls
    back to plain text if the content contains unescaped Markdown special
    characters. Needed anywhere we render admin-editable free text (welcome
    message, service/plan descriptions, FAQ) — a single stray `_` or `*` in
    that text would otherwise make Telegram reject the whole message with
    BadRequest: Can't parse entities, breaking that flow for every user until
    an admin notices and fixes it.
    """
    from telegram.error import BadRequest
    try:
        await message.reply_text(text, parse_mode="Markdown", **kwargs)
    except BadRequest:
        await message.reply_text(text, **kwargs)


async def edit_markdown_safe(query, text: str, *, parse_mode="Markdown", **kwargs):
    """Edit formatted text and handle the case where the message
    being edited is a photo (e.g. a service with an image on Screen 3) —
    Telegram's edit_message_text raises BadRequest('There is no text in the
    message to edit') for photo messages, since you can only edit a photo's
    caption, not swap it for a text message. In that case we delete the old
    message and send a fresh text message instead, so navigating away from a
    photo screen never crashes the flow.
    """
    from telegram.error import BadRequest
    if _message_needs_text_replacement(getattr(query, "message", None)):
        await _replace_message_with_text(query, text, parse_mode=parse_mode, **kwargs)
        return
    try:
        await query.edit_message_text(text, parse_mode=parse_mode, **kwargs)
        return
    except BadRequest as e:
        if "no text in the message to edit" not in str(e).lower() and "message to edit not found" not in str(e).lower():
            # Likely a Markdown-parsing failure — retry as plain text on the same message.
            try:
                await query.edit_message_text(text, **kwargs)
                return
            except BadRequest:
                pass  # fall through to delete+resend below

    # Editing failed outright (e.g. original message is inaccessible) —
    # delete + resend.
    await _replace_message_with_text(query, text, parse_mode=parse_mode, **kwargs)


async def edit_or_send_safe(query, text: str, **kwargs):
    """Plain-text equivalent of edit_markdown_safe, for callers that don't use
    parse_mode='Markdown' but might still be editing a photo-based message."""
    from telegram.error import BadRequest
    if _message_needs_text_replacement(getattr(query, "message", None)):
        await _replace_message_with_text(query, text, **kwargs)
        return
    try:
        await query.edit_message_text(text, **kwargs)
    except BadRequest:
        await _replace_message_with_text(query, text, **kwargs)


def _message_needs_text_replacement(message) -> bool:
    """Return True when Telegram cannot turn the current media into text."""
    if message is None or getattr(message, "text", None) is not None:
        return False
    return bool(
        getattr(message, "caption", None) is not None
        or getattr(message, "photo", None)
        or getattr(message, "video", None)
        or getattr(message, "animation", None)
        or getattr(message, "document", None)
        or getattr(message, "audio", None)
        or getattr(message, "voice", None)
    )


async def _replace_message_with_text(query, text: str, *, parse_mode=None, **kwargs):
    """Delete a media message and send text without a known-failing edit call."""
    from telegram.error import BadRequest

    try:
        await query.message.delete()
    except Exception:
        pass
    if parse_mode is None:
        await query.message.chat.send_message(text, **kwargs)
        return
    try:
        await query.message.chat.send_message(text, parse_mode=parse_mode, **kwargs)
    except BadRequest:
        await query.message.chat.send_message(text, **kwargs)


def extract_number(text: str) -> float | None:
    """Pulls the first number out of a messy string — '₹149', 'Rs. 1,499',
    '149rs', '5' all work, not just a bare digit string. Returns None if no
    number is found at all. Used by admin text-input parsers so admins don't
    have to type a perfectly bare number every time."""
    import math
    import re
    match = re.search(r"[-+]?\s*[\d,]+(?:\.\d+)?", text)
    if not match:
        return None
    try:
        number = float(match.group(0).replace(",", "").replace(" ", ""))
        return number if math.isfinite(number) else None
    except ValueError:
        return None
