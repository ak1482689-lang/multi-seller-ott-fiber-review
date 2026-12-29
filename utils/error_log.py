"""
utils/error_log.py — Phase 4: persist errors to MongoDB so admins can review
them from the 🔒 Security panel without needing Railway log access.

This is DELIBERATELY separate from Python's `logging` module (still used
everywhere via logger.error/.exception) — that keeps stdout/Railway logs
working exactly as before; this just ALSO saves a copy so the admin panel
has something to show. Never let a logging failure break the caller: every
public function here swallows its own exceptions.
"""
import logging

from database.connection import error_logs_col, record_database_failure
from database.models import new_error_log

logger = logging.getLogger(__name__)


async def log_error(source: str, message: str, detail: str | None = None) -> None:
    """Best-effort persisted error log. source examples: telegram_handler,
    crypto_verify, binance_api, payment_scanner."""
    try:
        await error_logs_col().insert_one(new_error_log(source, message, detail))
    except Exception as exc:
        # Logging must never be the thing that crashes the caller.
        if record_database_failure(exc):
            logger.warning(
                "Skipped persisted error log while MongoDB reconnects (source=%s, %s)",
                source,
                type(exc).__name__,
            )
            return
        logger.warning("Failed to persist error log (source=%s)", source, exc_info=True)
