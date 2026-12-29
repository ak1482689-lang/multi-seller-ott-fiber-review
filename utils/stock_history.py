"""Append-only stock movement ledger.

Credential contents are intentionally never stored here. The ledger records
counts and references only, so analytics and backups do not duplicate secrets.
"""

import logging

from pymongo.errors import DuplicateKeyError

from database.connection import stock_events_col
from database.models import new_stock_event
from utils.error_log import log_error


logger = logging.getLogger(__name__)


async def record_stock_event(*, event_type: str, quantity_delta: int,
                             balance_before: int | None,
                             balance_after: int | None,
                             service_id: str | None = None,
                             plan_id: str | None = None,
                             vault_category_id: str | None = None,
                             actor_id: int | None = None,
                             order_id: str | None = None,
                             reason: str = "",
                             idempotency_key: str | None = None,
                             metadata: dict | None = None) -> bool:
    document = new_stock_event(
        event_type=event_type,
        quantity_delta=quantity_delta,
        balance_before=balance_before,
        balance_after=balance_after,
        service_id=service_id,
        plan_id=plan_id,
        vault_category_id=vault_category_id,
        actor_id=actor_id,
        order_id=order_id,
        reason=reason,
        idempotency_key=idempotency_key,
        metadata=metadata,
    )
    try:
        await stock_events_col().insert_one(document)
    except DuplicateKeyError:
        return False
    except Exception:
        # The ledger is an audit aid, never a reason to block a paid delivery
        # after its stock mutation has already succeeded.
        logger.exception("Could not append stock history event %s", event_type)
        await log_error(
            "stock_history",
            f"Could not append stock history event {event_type}",
            detail=f"service={service_id}, plan={plan_id}, order={order_id}",
        )
        return False
    return True
