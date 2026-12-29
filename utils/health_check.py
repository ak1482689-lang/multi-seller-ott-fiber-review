"""Operational health checks used by the admin panel and daily alert job."""

import asyncio
import logging
from datetime import datetime, timezone, timedelta

from config import BINANCE_API_KEY, BINANCE_API_SECRET
from database.connection import (
    crypto_deposits_col,
    orders_col,
    pending_payments_col,
    razorpay_payments_col,
    settings_col,
    telegram_accounts_col,
)
from utils.binance_api import BinanceAPIError, get_deposit_history, get_pay_transactions
from utils.force_join import force_join_channels
from utils.razorpay import (
    RazorpayError,
    automatic_upi_enabled,
    check_razorpay_credentials,
    razorpay_configured,
)
from utils.telegram_accounts import (
    TelegramAccountError,
    configuration_ready as telegram_inventory_configuration_ready,
    decrypt_session,
)

logger = logging.getLogger(__name__)

# Daily backup runs at 02:00 UTC — give it a generous window before flagging.
BACKUP_STALE_AFTER = timedelta(hours=26)


async def check_bot(bot) -> tuple[bool, str]:
    try:
        me = await bot.get_me()
        return True, f"@{me.username} reachable"
    except Exception as exc:
        return False, f"Bot API error: {exc}"


async def check_mongo() -> tuple[bool, str]:
    try:
        await settings_col().find_one({"_id": "bot_settings"})
        return True, "MongoDB reachable"
    except Exception as exc:
        return False, f"MongoDB error: {exc}"


async def check_binance(settings: dict) -> tuple[bool, str]:
    enabled = bool(settings.get("binance_auto_verify_enabled") or settings.get("binance_pay_enabled"))
    if not BINANCE_API_KEY or not BINANCE_API_SECRET:
        if enabled:
            return False, "Binance verification is enabled but credentials are missing"
        return True, "Binance not configured (skipped)"
    # A working deposit endpoint does not prove that Pay is available.
    checks = [("deposit history", get_deposit_history(limit=1))]
    if settings.get("binance_pay_enabled"):
        checks.append(("Pay history", get_pay_transactions(limit=1)))
    results = await asyncio.gather(*(call for _, call in checks), return_exceptions=True)
    failures = []
    for (label, _), result in zip(checks, results):
        if isinstance(result, asyncio.CancelledError):
            raise result
        if isinstance(result, BinanceAPIError):
            failures.append(f"{label}: {result}")
        elif isinstance(result, Exception):
            failures.append(f"{label}: {type(result).__name__}")
    if failures:
        return False, "Authenticated Binance check failed: " + "; ".join(failures)
    return True, "Authenticated " + " and ".join(label for label, _ in checks) + " access works"


async def check_razorpay(settings: dict) -> tuple[bool, str]:
    automatic = automatic_upi_enabled(settings)
    if not razorpay_configured():
        if automatic:
            return False, "Automatic UPI is ON but Razorpay credentials are missing"
        return True, "Razorpay automatic mode is not configured (skipped)"
    try:
        capability = await check_razorpay_credentials()
        if capability == "direct_qr":
            return True, "Razorpay authenticated; direct UPI QR API is available"
        return True, "Razorpay authenticated; secure automatic checkout QR fallback is available"
    except RazorpayError as exc:
        return False, f"Razorpay authentication failed: {exc}"
    except Exception as exc:
        return False, f"Razorpay check error: {type(exc).__name__}: {exc}"


async def check_scanner(job_queue, settings: dict | None = None) -> tuple[bool, str]:
    try:
        from utils.payment_scanner import (
            SCANNER_JOB_NAME,
            ensure_scanner_running,
            scanner_work_filter,
        )
        active = await pending_payments_col().count_documents(
            scanner_work_filter(settings)
        )
        running = bool(job_queue.get_jobs_by_name(SCANNER_JOB_NAME))
        if active and not running:
            await ensure_scanner_running(job_queue)
            running = bool(job_queue.get_jobs_by_name(SCANNER_JOB_NAME))
            if running:
                return True, f"Recovered automatically ({active} active payment(s), scanner restarted)"
            return False, f"{active} active payment(s) but scanner could not be restarted"
        return True, f"OK ({active} active, scanner {'running' if running else 'idle'})"
    except Exception as exc:
        return False, f"Scanner health query failed: {type(exc).__name__}: {exc}"


async def check_backup(settings: dict) -> tuple[bool, str]:
    if not settings.get("auto_backup_enabled", True):
        return True, "Automatic backups are disabled by the owner (skipped)"
    try:
        doc = await settings_col().find_one({"_id": "bot_settings"})
        last = (doc or {}).get("last_backup_at")
        if not last:
            return False, "No backup has ever been sent"
        if last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        age = datetime.now(timezone.utc) - last
        if age > BACKUP_STALE_AFTER:
            hours = int(age.total_seconds() // 3600)
            return False, f"Last backup was {hours}h ago (expected within 26h)"
        return True, f"Last backup {int(age.total_seconds() // 60)} min ago"
    except Exception as exc:
        return False, f"Backup health query failed: {type(exc).__name__}: {exc}"


async def check_telegram_inventory() -> tuple[bool, str]:
    try:
        count = await telegram_accounts_col().count_documents({})
        ready = telegram_inventory_configuration_ready()
        if not count and not ready:
            return True, "Telegram account inventory is unused (skipped)"
        if not ready:
            return False, f"{count} Telegram inventory account(s) exist but API/session encryption configuration is invalid"
        sample = await telegram_accounts_col().find_one(
            {"encrypted_session": {"$type": "string"}}, {"encrypted_session": 1},
        )
        if sample:
            decrypt_session(sample["encrypted_session"])
        return True, f"Configuration and encryption key valid ({count} account(s))"
    except TelegramAccountError as exc:
        return False, f"Telegram inventory check failed: {exc}"
    except Exception as exc:
        return False, f"Telegram inventory query failed: {type(exc).__name__}: {exc}"


async def check_force_join(bot, settings: dict) -> tuple[bool, str]:
    channels = force_join_channels(settings)
    if not channels:
        return True, "Force join is disabled (skipped)"
    try:
        for row in channels:
            chat = await bot.get_chat(row["chat_id"])
            if str(getattr(chat, "type", "")) not in {"channel", "supergroup"}:
                return False, f"{row.get('title') or row['chat_id']} is no longer a channel/supergroup"
            member = await bot.get_chat_member(row["chat_id"], bot.id)
            if str(getattr(member, "status", "")) not in {"administrator", "creator"}:
                return False, f"Bot is no longer an admin in {row.get('title') or row['chat_id']}"
        return True, f"Bot can verify all {len(channels)} configured channel(s)"
    except Exception as exc:
        return False, f"Force-join permission check failed: {type(exc).__name__}: {exc}"


async def check_recovery_backlog() -> tuple[bool, str]:
    try:
        now = datetime.now(timezone.utc)
        completion_stuck = await orders_col().count_documents({
            "status": "completed",
            "completion_side_effects_state": "processing",
            # A completion legitimately spends a short time in this state.
            # Only report work old enough to need startup recovery.
            "$or": [
                {"completed_at": {"$lt": now - timedelta(minutes=2)}},
                {"completed_at": {"$exists": False}},
            ],
        })
        gateway_review = await razorpay_payments_col().count_documents({
            "$or": [
                {"status": "needs_review"},
                {
                    "status": "processing",
                    "gateway_verified_at": {"$exists": True},
                    "completion_locked_until": {"$lt": now},
                },
            ],
        })
        crypto_crediting = await crypto_deposits_col().count_documents({"status": "crediting"})
        scanner_crediting = await pending_payments_col().count_documents({"status": "crediting"})
        total = completion_stuck + gateway_review + crypto_crediting + scanner_crediting
        detail = (
            f"orders={completion_stuck}, Razorpay review={gateway_review}, "
            f"crypto crediting={crypto_crediting}, scanner crediting={scanner_crediting}"
        )
        return (False, detail) if total else (True, "No stuck recovery work")
    except Exception as exc:
        return False, f"Recovery backlog query failed: {type(exc).__name__}: {exc}"


async def run_health_check(bot, job_queue) -> dict:
    """Return independent checks; one subsystem failure never aborts the rest."""
    try:
        settings = await settings_col().find_one({"_id": "bot_settings"}) or {}
    except Exception:
        settings = {}
    checks = {
        "Bot": check_bot(bot),
        "MongoDB": check_mongo(),
        "Razorpay": check_razorpay(settings),
        "Binance API": check_binance(settings),
        "Payment Scanner": check_scanner(job_queue, settings),
        "Telegram Inventory": check_telegram_inventory(),
        "Force Join": check_force_join(bot, settings),
        "Recovery Queue": check_recovery_backlog(),
        "Backup": check_backup(settings),
    }
    # Parallel checks keep the admin button responsive even when one external
    # API takes its full timeout. return_exceptions enforces the contract above
    # even if a future check forgets its own try/except wrapper.
    values = await asyncio.gather(*checks.values(), return_exceptions=True)
    results = {}
    for name, value in zip(checks, values):
        if isinstance(value, asyncio.CancelledError):
            raise value
        if isinstance(value, Exception):
            logger.warning(
                "Unhandled %s health-check error", name,
                exc_info=(type(value), value, value.__traceback__),
            )
            results[name] = (False, f"Check failed unexpectedly: {type(value).__name__}: {value}")
        else:
            results[name] = value
    return results
