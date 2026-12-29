"""
utils/decorators.py — shared access, rate-limit, and maintenance decorators

All decorators wrap a python-telegram-bot handler(update, context) coroutine.
"""
import functools
import time
from datetime import datetime, timezone, timedelta

from telegram import Update
from telegram.ext import ContextTypes

from config import SUPER_ADMIN_IDS
from database.connection import users_col, rate_limits_col, services_col
from utils.helpers import get_settings
from utils.fraud import record_fraud_signal
from utils.force_join import (
    ForceJoinVerificationError, force_join_channels, force_join_fingerprint, force_join_keyboard,
    missing_force_join_channels,
)

# --- in-memory force-join cache: {user_id: (config fingerprint, joined, time)} ---
_force_join_cache: dict[int, tuple[str, bool, float]] = {}
_FORCE_JOIN_TTL_SECONDS = 300  # 5 minutes

# Normal promoted database admins are intentionally operational, not owners.
# Sensitive money/settings/security features stay configured-owner-only unless
# that owner explicitly enables the separate Full Owner Access master flag.
ROLE_PERMISSIONS = {
    # Privacy-first worker role. Service access is additionally restricted by
    # each user's admin_service_ids list.
    "provider": {"orders"},
    "support": {"support", "orders", "users_read", "notifications"},
    "catalog": {"catalog", "coupons", "analytics", "notifications"},
    "finance": {"finance", "orders", "analytics", "users_read", "notifications"},
    "manager": {
        "support", "orders", "catalog", "coupons",
        "analytics", "users_read", "notifications",
    },
    # Backward-compatible name used by /makeadmin and the existing promote UI.
    "sub_admin": {
        "support", "orders", "catalog", "coupons",
        "analytics", "users_read", "notifications",
    },
}

# A database staff member can be promoted to an owner-equivalent operator by
# the configured owner.  Keeping this list in one place makes every existing
# permission-gated admin screen available without weakening the normal staff
# presets.  The separate boolean flag is deliberately required; merely
# editing ``admin_permissions`` cannot create an owner-equivalent account.
FULL_OWNER_PERMISSIONS = {
    "support", "orders", "catalog", "coupons", "analytics",
    "users_read", "notifications", "finance", "broadcast", "settings",
    "security", "backup", "stock",
    "staff",
}


def permissions_for_admin(user: dict | None) -> set[str]:
    """Resolve a staff member's editable permissions or legacy role preset."""
    if not user or not user.get("is_admin"):
        return set()
    if user.get("admin_full_owner_access", False):
        return set(FULL_OWNER_PERMISSIONS)
    custom = user.get("admin_permissions")
    if isinstance(custom, list):
        return {str(item) for item in custom}
    role = user.get("admin_role") or "sub_admin"
    return set(ROLE_PERMISSIONS.get(role, set()))


async def admin_is_owner_equivalent(user_id: int | None) -> bool:
    """Configured owners plus explicitly promoted full-access staff."""
    if user_id in SUPER_ADMIN_IDS:
        return True
    if user_id is None:
        return False
    user = await users_col().find_one({"user_id": user_id})
    return bool(
        user
        and user.get("is_admin")
        and user.get("admin_full_owner_access", False)
    )


def _get_user_id(update: Update) -> int | None:
    if update.effective_user:
        return update.effective_user.id
    return None


_UPDATE_USER_CACHE_KEY = "_current_update_user"


def _update_cache_marker(update: Update) -> tuple[int | None, int]:
    """A marker that is stable only while one Telegram update is handled."""
    return getattr(update, "update_id", None), id(update)


def cache_user_for_update(update: Update, context: ContextTypes.DEFAULT_TYPE,
                          user: dict | None) -> None:
    """Share one user document across global gates, decorators and handler.

    The marker changes for every Telegram update, so balance/permission/block
    changes are never cached across separate button taps or messages.
    """
    storage = getattr(context, "user_data", None)
    if isinstance(storage, dict):
        storage[_UPDATE_USER_CACHE_KEY] = {
            "marker": _update_cache_marker(update),
            "user_id": _get_user_id(update),
            "user": user,
        }


async def get_user_for_update(update: Update, context: ContextTypes.DEFAULT_TYPE,
                              *, force_refresh: bool = False,
                              collection=None) -> dict | None:
    user_id = _get_user_id(update)
    if user_id is None:
        return None
    storage = getattr(context, "user_data", None)
    cached = storage.get(_UPDATE_USER_CACHE_KEY) if isinstance(storage, dict) else None
    if (
        not force_refresh
        and isinstance(cached, dict)
        and cached.get("marker") == _update_cache_marker(update)
        and cached.get("user_id") == user_id
    ):
        return cached.get("user")
    # PyMongo/Motor Collection objects deliberately reject truth-value tests,
    # so ``collection or users_col()`` raises NotImplementedError whenever a
    # caller supplies the real collection (catalog handlers do this).
    user_collection = collection if collection is not None else users_col()
    user = await user_collection.find_one({"user_id": user_id})
    cache_user_for_update(update, context, user)
    return user


def _user_has_admin_permission(user: dict | None, permission: str | None = None) -> bool:
    if not user or not user.get("is_admin"):
        return False
    if permission is None:
        return True
    if permission == "users_read" and not (
        user.get("admin_full_owner_access", False)
        or user.get("admin_can_view_customer_details", False)
    ):
        return False
    return permission in permissions_for_admin(user)


def block_check(func):
    @functools.wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        user_id = _get_user_id(update)
        if user_id is None:
            return await func(update, context, *args, **kwargs)

        user = await get_user_for_update(update, context)
        if user and user.get("is_blocked"):
            text = "🚫 You have been blocked from using this bot."
            if update.callback_query:
                await update.callback_query.answer(text, show_alert=True)
            elif update.message:
                await update.message.reply_text(text)
            return
        return await func(update, context, *args, **kwargs)
    return wrapper


def maintenance_check(func):
    @functools.wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        settings = await get_settings()
        if settings.get("maintenance_mode"):
            user_id = _get_user_id(update)
            is_admin = user_id in SUPER_ADMIN_IDS
            if not is_admin:
                user = await get_user_for_update(update, context) if user_id else None
                is_admin = bool(user and user.get("is_admin"))
            if not is_admin:
                text = settings.get("maintenance_message", "🔧 Bot is under maintenance.")
                if update.callback_query:
                    await update.callback_query.answer(text, show_alert=True)
                elif update.message:
                    await update.message.reply_text(text)
                return
        return await func(update, context, *args, **kwargs)
    return wrapper


def force_join(func):
    @functools.wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
        settings = await get_settings()
        channels = force_join_channels(settings)
        if not channels:
            return await func(update, context, *args, **kwargs)

        user_id = _get_user_id(update)
        if user_id is None:
            return await func(update, context, *args, **kwargs)

        cached = _force_join_cache.get(user_id)
        now = time.monotonic()
        fingerprint = force_join_fingerprint(channels)
        if (
            cached and cached[0] == fingerprint and cached[1]
            and (now - cached[2]) < _FORCE_JOIN_TTL_SECONDS
        ):
            return await func(update, context, *args, **kwargs)

        try:
            missing = await missing_force_join_channels(context.bot, user_id, channels)
        except ForceJoinVerificationError as exc:
            text = f"⚠️ {exc}"
            if update.callback_query:
                await update.callback_query.answer(text, show_alert=True)
            elif update.message:
                await update.message.reply_text(text)
            return
        is_member = not missing

        _force_join_cache[user_id] = (fingerprint, is_member, now)

        if not is_member:
            kb = force_join_keyboard(missing)
            text = (
                "⚠️ Please join all required channels first to use this bot."
                if len(missing) > 1 else
                "⚠️ Please join the required channel first to use this bot."
            )
            if update.callback_query:
                await update.callback_query.answer()
                await update.callback_query.message.reply_text(text, reply_markup=kb)
            elif update.message:
                await update.message.reply_text(text, reply_markup=kb)
            return

        return await func(update, context, *args, **kwargs)
    return wrapper


def rate_limit(max_messages: int = 5, window_seconds: int = 60):
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
            user_id = _get_user_id(update)
            if user_id is None:
                return await func(update, context, *args, **kwargs)

            # Admins are exempt — this decorator sits on shared routers (like
            # catalog.text_router) that also carry admin catalog-setup and
            # settings input, and a busy admin doing bulk work (adding several
            # services/plans/stock in a row) would otherwise get throttled by
            # a limit that's meant for casual end-user interactions.
            if user_id in SUPER_ADMIN_IDS:
                return await func(update, context, *args, **kwargs)
            user = await get_user_for_update(update, context)
            if user and user.get("is_admin"):
                return await func(update, context, *args, **kwargs)

            cutoff = datetime.now(timezone.utc) - timedelta(seconds=window_seconds)
            col = rate_limits_col()
            count = await col.count_documents({"user_id": user_id, "created_at": {"$gte": cutoff}})
            if count >= max_messages:
                # Phase 4: spammy/bot-like behavior is itself a mild fraud
                # signal (roadmap: "Spam" -> "Score Increase") — low weight
                # since a burst of legitimate messages can also trip this.
                await record_fraud_signal(user_id, "rate_limit_hit", bot=context.bot)
                text = "⏳ Too many requests. Please slow down."
                if update.callback_query:
                    await update.callback_query.answer(text, show_alert=True)
                elif update.message:
                    await update.message.reply_text(text)
                return

            await col.insert_one({"user_id": user_id, "created_at": datetime.now(timezone.utc)})
            return await func(update, context, *args, **kwargs)
        return wrapper
    return decorator


async def admin_has_permission(user_id: int | None, permission: str | None = None) -> bool:
    if user_id in SUPER_ADMIN_IDS:
        return True
    if user_id is None:
        return False
    user = await users_col().find_one({"user_id": user_id})
    return _user_has_admin_permission(user, permission)


async def admin_can_access_service(user_id: int | None, service_id: str,
                                   permission: str = "orders") -> bool:
    """Check permission plus direct or inherited Main Service assignment."""
    if user_id in SUPER_ADMIN_IDS:
        return True
    if user_id is None:
        return False
    user = await users_col().find_one({"user_id": user_id})
    if user and user.get("is_admin") and user.get("admin_full_owner_access", False):
        return True
    if permission not in permissions_for_admin(user):
        return False
    assigned = user.get("admin_service_ids") if user else None
    if not isinstance(assigned, list):
        return False
    assigned_ids = {str(item) for item in assigned}
    if service_id in assigned_ids:
        return True
    try:
        service = await services_col().find_one({"_id": service_id})
    except Exception:
        return False
    parent_id = str((service or {}).get("parent_service_id") or "")
    return bool(parent_id and parent_id in assigned_ids)


async def admin_can_view_customer_details(user_id: int | None) -> bool:
    if user_id in SUPER_ADMIN_IDS:
        return True
    if user_id is None:
        return False
    user = await users_col().find_one({"user_id": user_id})
    return bool(
        user
        and user.get("is_admin")
        and (
            user.get("admin_full_owner_access", False)
            or user.get("admin_can_view_customer_details", False)
        )
    )


async def admin_can_manage_service_stock(user_id: int | None, service_id: str) -> bool:
    """Inventory permission is independent of customer identity permission.

    Existing catalog operators retain private-stock access only when they had
    the explicit customer-details grant. New stock-only operators need neither
    catalog editing nor customer identity access.
    """
    if not service_id:
        return False
    if await admin_can_access_service(user_id, service_id, "stock"):
        return True
    return bool(
        await admin_can_access_service(user_id, service_id, "catalog")
        and await admin_can_view_customer_details(user_id)
    )


async def notification_admin_ids(permission: str) -> list[int]:
    """Return owners plus staff allowed to receive a generic work alert.

    Unlike service-scoped order notifications, support alerts do not belong to
    one catalog service.  They still respect both the staff permission and the
    owner's notification toggle.
    """
    recipients = list(dict.fromkeys(SUPER_ADMIN_IDS))
    staff = await users_col().find({"is_admin": True}).to_list(length=None)
    for user in staff:
        user_id = user.get("user_id")
        if not isinstance(user_id, int) or user_id in recipients:
            continue
        if not user.get("admin_receive_service_notifications", True):
            continue
        if permission in permissions_for_admin(user):
            recipients.append(user_id)
    return recipients


async def assigned_admin_ids(service_id: str, permission: str = "orders", *,
                             on_duty_only: bool = False) -> list[int]:
    """Return staff assigned to this service or its parent Main Service."""
    recipients = list(dict.fromkeys(SUPER_ADMIN_IDS))
    assignment_ids = {str(service_id)}
    if service_id != "qr_scan":
        try:
            service = await services_col().find_one({"_id": service_id})
            if (service or {}).get("parent_service_id"):
                assignment_ids.add(str(service["parent_service_id"]))
        except Exception:
            pass
    staff = await users_col().find({"is_admin": True}).to_list(length=None)
    for user in staff:
        user_id = user.get("user_id")
        if not isinstance(user_id, int) or user_id in recipients:
            continue
        if not user.get("admin_receive_service_notifications", True):
            continue
        if on_duty_only and not user.get("staff_on_duty", True):
            continue
        if permission not in permissions_for_admin(user):
            continue
        if user.get("admin_full_owner_access", False):
            recipients.append(user_id)
            continue
        assigned = user.get("admin_service_ids")
        if isinstance(assigned, list) and assignment_ids.intersection(str(item) for item in assigned):
            recipients.append(user_id)
    return recipients


async def admin_allowed_service_ids(user_id: int | None) -> list[str] | None:
    """None means unrestricted super-admin access; a list is a staff scope."""
    if user_id in SUPER_ADMIN_IDS:
        return None
    if user_id is None:
        return []
    user = await users_col().find_one({"user_id": user_id})
    if user and user.get("is_admin") and user.get("admin_full_owner_access", False):
        return None
    assigned = user.get("admin_service_ids") if user else None
    assigned_ids = [str(item) for item in assigned] if isinstance(assigned, list) else []
    if not assigned_ids:
        return []
    try:
        children = await services_col().find(
            {"parent_service_id": {"$in": assigned_ids}}, {"_id": 1},
        ).to_list(length=None)
    except Exception:
        return assigned_ids
    return list(dict.fromkeys([*assigned_ids, *(str(item["_id"]) for item in children)]))


def admin_only(permission: str | None = None):
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
            user_id = _get_user_id(update)
            allowed = user_id in SUPER_ADMIN_IDS
            if not allowed and user_id is not None:
                allowed = _user_has_admin_permission(
                    await get_user_for_update(update, context), permission,
                )
            if not allowed:
                text = "🚫 Admin access required." if permission is None else "🚫 Your admin role does not allow this action."
                if update.callback_query:
                    await update.callback_query.answer(text, show_alert=True)
                elif update.message:
                    await update.message.reply_text(text)
                return
            return await func(update, context, *args, **kwargs)
        return wrapper
    return decorator


def admin_service_only(permission: str, service_id: str):
    """Restrict a handler to staff assigned to a fixed service."""
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
            user_id = _get_user_id(update)
            if not await admin_can_access_service(user_id, service_id, permission):
                text = "🚫 This service is not assigned to you."
                if update.callback_query:
                    await update.callback_query.answer(text, show_alert=True)
                elif update.message:
                    await update.message.reply_text(text)
                return
            return await func(update, context, *args, **kwargs)
        return wrapper
    return decorator


def super_admin_only():
    """Restrict a handler to configured owners or full-owner staff.

    Database administrators can be promoted from inside the bot, so destructive
    operations such as a full database restore must not rely on ``admin_only``.
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE, *args, **kwargs):
            user_id = _get_user_id(update)
            if not await admin_is_owner_equivalent(user_id):
                text = "🚫 Super-admin access required."
                if update.callback_query:
                    await update.callback_query.answer(text, show_alert=True)
                elif update.message:
                    await update.message.reply_text(text)
                return
            return await func(update, context, *args, **kwargs)
        return wrapper
    return decorator


async def global_block_gate(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Centralized block check, registered as a very-early TypeHandler(Update, ...)
    in main.py (before every other handler group).

    Individual @block_check decorators only guard the *first* screen of a
    flow (e.g. services_menu) — but Telegram lets a user tap ANY button still
    visible in their chat history at any time, including ones rendered
    before they were blocked. That means every one of the ~30 deeper
    entry points (plan detail, buy, and critically every payment callback)
    would need its own @block_check to be safe, and it's easy for a future
    handler to be added without remembering it. This single gate closes that
    gap for every current and future handler at once: if the user is
    blocked, it replies and raises ApplicationHandlerStop so no other
    handler in any group processes this update — most importantly, a
    blocked user can never complete a payment just by tapping an old button.
    """
    from telegram.ext import ApplicationHandlerStop

    user_id = _get_user_id(update)
    if user_id is None or user_id in SUPER_ADMIN_IDS:
        return

    user = await get_user_for_update(update, context)
    if user and user.get("is_blocked"):
        text = "🚫 You have been blocked from using this bot."
        try:
            if update.callback_query:
                await update.callback_query.answer(text, show_alert=True)
            elif update.message:
                await update.message.reply_text(text)
        except Exception:
            pass
        raise ApplicationHandlerStop


async def global_maintenance_gate(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Centralized maintenance-mode check, registered as a very-early
    TypeHandler(Update, ...) in main.py alongside global_block_gate (same
    group, same reasoning: individual @maintenance_check decorators only
    guard the first screen of each flow, leaving every deeper screen —
    including all payment callbacks — still reachable during maintenance
    mode via an old button tap). Admins are exempt so they can keep working
    (e.g. fixing whatever triggered maintenance mode) while it's active.
    """
    from telegram.ext import ApplicationHandlerStop

    settings = await get_settings()
    if not settings.get("maintenance_mode"):
        return

    user_id = _get_user_id(update)
    is_admin = user_id in SUPER_ADMIN_IDS
    if not is_admin and user_id is not None:
        user = await get_user_for_update(update, context)
        is_admin = bool(user and user.get("is_admin"))

    if not is_admin:
        # Only an authenticated read of an already paid store order can pass.
        # Payload syntax alone never bypasses maintenance or the block gate.
        message = update.message
        chat = update.effective_chat
        text = getattr(message, "text", None)
        if (message and chat and chat.type == "private" and chat.id == user_id
                and isinstance(text, str) and text.startswith("/start")):
            import re
            from storefronts.order_access import RECOVERY_START, recovery_order
            if re.fullmatch(RECOVERY_START, text) and await recovery_order(user_id, text.split(" ", 1)[1]):
                return
        text = settings.get("maintenance_message", "🔧 Bot is under maintenance.")
        try:
            if update.callback_query:
                await update.callback_query.answer(text, show_alert=True)
            elif update.message:
                await update.message.reply_text(text)
        except Exception:
            pass
        raise ApplicationHandlerStop
