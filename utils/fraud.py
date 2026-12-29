"""
utils/fraud.py — Phase 4: Fraud Score.

Every risky/suspicious event a user triggers (a fake or malformed TXID, an
amount mismatch, reusing a TXID that's already been credited, a payment
request that keeps expiring, hammering the bot with requests) calls
record_fraud_signal(...), which:

  1. Saves the raw event to `fraud_events` (visible in the admin Security
     panel's Fraud Events Log — full audit trail, never overwritten).
  2. Atomically bumps the user's running `fraud_score` in `users`.
  3. The FIRST time that running total crosses settings["fraud_score_threshold"]
     since the last admin clear, DMs every super-admin with a "🚩 High Fraud
     Score" alert (Freeze Wallet / View User / Clear Flag buttons) — and, if
     settings["fraud_auto_freeze_enabled"] is on, freezes the wallet
     immediately instead of waiting on the admin to tap Freeze.

`fraud_alerted` on the user doc is the de-dupe flag so a user sitting above
the threshold doesn't re-page the admin on every subsequent signal — it's
reset (along with the score) by clear_fraud_flag(), which an admin triggers
from the panel once they've reviewed and are satisfied.
"""
import logging

from telegram import Bot

from config import SUPER_ADMIN_IDS
from database.connection import users_col, fraud_events_col
from database.models import new_fraud_event, new_admin_action
from utils.helpers import get_settings
from utils.user_identity import admin_identity_markdown, direct_user_url

logger = logging.getLogger(__name__)

# Point weights per signal — roughly: how confident this single event is of
# actual fraud vs. an honest mistake (a slow payer expiring once is very
# different from a duplicate TXID replay attempt).
FRAUD_WEIGHTS: dict[str, float] = {
    "invalid_crypto_payment": 10.0,   # fake TXID, wrong contract, wrong recipient, amount mismatch, etc.
    "duplicate_txid": 25.0,           # tried to reuse a TXID that's already been credited/verified
    "expired_payment": 3.0,           # a pending payment expired without arriving (low weight — often just slow)
    "rate_limit_hit": 2.0,            # hammering the bot faster than the general chat rate limit allows
    "crypto_submit_rate_limit": 8.0,  # hammering TXID submission specifically (a much more targeted signal)
}


async def get_fraud_score(user_id: int) -> float:
    user = await users_col().find_one({"user_id": user_id}, {"fraud_score": 1})
    return float(user.get("fraud_score", 0.0)) if user else 0.0


async def record_fraud_signal(user_id: int, signal: str, detail: str | None = None,
                               ref_id: str | None = None, bot: Bot | None = None) -> float:
    """Records one fraud signal and returns the user's new cumulative score.
    Safe to call even if `bot` is None (alert DMs are simply skipped, e.g.
    from a context where no Bot instance is handy)."""
    weight = FRAUD_WEIGHTS.get(signal, 5.0)

    await fraud_events_col().insert_one(new_fraud_event(user_id, signal, weight, detail, ref_id))

    updated = await users_col().find_one_and_update(
        {"user_id": user_id},
        {"$inc": {"fraud_score": weight}},
        return_document=True,
    )
    if not updated:
        return weight
    new_score = float(updated.get("fraud_score", 0.0))

    settings = await get_settings()
    threshold = settings.get("fraud_score_threshold", 50.0)

    if new_score >= threshold and not updated.get("fraud_alerted"):
        await users_col().update_one({"user_id": user_id}, {"$set": {"fraud_alerted": True}})
        await _alert_admins(user_id, new_score, threshold, settings, bot)

    return new_score


async def _alert_admins(user_id: int, score: float, threshold: float, settings: dict, bot: Bot | None) -> None:
    auto_freeze = settings.get("fraud_auto_freeze_enabled", False)

    if auto_freeze:
        await users_col().update_one({"user_id": user_id}, {"$set": {"wallet_frozen": True}})
        await fraud_events_col().insert_one(
            new_fraud_event(user_id, "auto_frozen", 0.0, detail=f"Score {score:.0f} >= threshold {threshold:.0f}")
        )

    if bot is None:
        logger.warning("Fraud threshold crossed for user %s (score=%.1f) but no bot instance to alert admins.", user_id, score)
        return

    from utils.keyboards import grid_kb, make_button, url_button
    try:
        user = await users_col().find_one({"user_id": user_id}) or {}
    except Exception:
        logger.warning("Could not load user identity for fraud alert %s", user_id)
        user = {}
    kb = grid_kb([
        make_button("👤 View User", f"admin_user_view:{user_id}", style="primary"),
        make_button("🧊 Freeze Wallet", f"admin_user_toggle_freeze:{user_id}", style="danger"),
        make_button("✅ Clear Flag", f"security_clear_flag:{user_id}", style="success"),
        url_button("👤 Open Telegram Profile", direct_user_url(user_id), pad=False),
    ], columns=1)

    text = (
        f"🚩 *High Fraud Score*\n\n"
        f"{admin_identity_markdown(user_id, user.get('full_name'), user.get('username'))}\n"
        f"📊 Score: *{score:.0f}* (threshold {threshold:.0f})\n"
        + ("🧊 Wallet auto-frozen.\n" if auto_freeze else "")
        + "\nReview recent activity from the Security panel's Fraud Events Log."
    )
    for admin_id in SUPER_ADMIN_IDS:
        try:
            await bot.send_message(chat_id=admin_id, text=text, parse_mode="Markdown", reply_markup=kb)
        except Exception:
            logger.warning("Could not notify admin %s of fraud alert for user %s", admin_id, user_id)


async def clear_fraud_flag(user_id: int, admin_id: int) -> None:
    """Admin has reviewed a flagged user and is satisfied — resets the score
    and re-arms the alert so a fresh run of bad behavior pages again."""
    await users_col().update_one(
        {"user_id": user_id},
        {"$set": {"fraud_score": 0.0, "fraud_alerted": False}},
    )
    from database.connection import admin_actions_col
    await admin_actions_col().insert_one(new_admin_action(admin_id, "fraud_clear", target_user_id=user_id))


async def check_rate_limit(user_id: int, kind: str, max_attempts: int, window_minutes: int) -> bool:
    """Generic sliding-window attempt counter, independent of
    utils.decorators.rate_limit (which is message-count based and shares one
    short window across every conversational text input). Records this
    attempt and returns True if the caller should PROCEED, False if the
    caller is over the limit and should be blocked.

    Uses payment_attempts_col so windows longer than the ~60s chat rate
    limit's TTL don't get pruned early."""
    from datetime import datetime, timezone, timedelta
    from database.connection import payment_attempts_col

    cutoff = datetime.now(timezone.utc) - timedelta(minutes=window_minutes)
    col = payment_attempts_col()
    count = await col.count_documents({"user_id": user_id, "kind": kind, "created_at": {"$gte": cutoff}})
    await col.insert_one({"user_id": user_id, "kind": kind, "created_at": datetime.now(timezone.utc)})
    return count < max_attempts
