"""Durable, privacy-safe staff work, deadlines and human-work earnings.

Order/payment transitions remain owned by their existing modules. This module
records only proven staff actions and never copies credentials, OTPs, customer
profiles, or payment evidence into its audit collections.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from config import SUPER_ADMIN_IDS
from database.connection import (
    orders_col,
    staff_earnings_col,
    staff_order_events_col,
    users_col,
)

WORK_STATES = ("new", "claimed", "waiting_customer", "working", "issue", "completed")
ISSUE_CODES = {
    "stock_missing": "Stock missing",
    "login_problem": "Login problem",
    "delivery_blocked": "Delivery blocked",
    "customer_unavailable": "Customer unavailable",
    "other": "Other issue",
}
DEFAULT_DEADLINES = {"pickup_minutes": 30, "completion_minutes": 240, "issue_minutes": 60}
REVIEW_DAYS = 7
logger = logging.getLogger(__name__)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _aware(value: datetime | None) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def validate_deadlines(values: dict) -> dict[str, int]:
    result = {}
    for key in DEFAULT_DEADLINES:
        value = values.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or not 5 <= value <= 10080:
            raise ValueError(f"{key} must be 5–10080 minutes")
        result[key] = value
    return result


def effective_service_policy(service: dict, parent: dict | None = None) -> dict:
    """Sub-service values override only fields that the owner explicitly set."""
    inherited = (parent or {}).get("staff_policy") or {}
    own = service.get("staff_policy") or {}
    deadlines = dict(DEFAULT_DEADLINES)
    deadlines.update(inherited.get("deadlines") or {})
    deadlines.update(own.get("deadlines") or {})
    checklist = own.get("checklist")
    if checklist is None:
        checklist = inherited.get("checklist") or []
    return {"deadlines": deadlines, "checklist": list(checklist) if isinstance(checklist, list) else []}


def active_staff_seconds(order: dict, *, now: datetime | None = None) -> int:
    """Elapsed staff clock, excluding every customer-wait interval."""
    now = _aware(now) or utc_now()
    started = _aware(order.get("staff_claimed_at") or order.get("created_at"))
    if not started:
        return 0
    end = _aware(order.get("completed_at")) or now
    elapsed = max(0, int((end - started).total_seconds()))
    paused = max(0, int(order.get("staff_wait_seconds") or 0))
    waiting_since = _aware(order.get("staff_wait_started_at"))
    if waiting_since:
        paused += max(0, int((min(end, now) - waiting_since).total_seconds()))
    return max(0, elapsed - paused)


def deadline_snapshot(order: dict, policy: dict, *, now: datetime | None = None) -> dict:
    now = _aware(now) or utc_now()
    deadlines = policy["deadlines"]
    created = _aware(order.get("created_at")) or now
    pickup_due = created + timedelta(minutes=deadlines["pickup_minutes"])
    claimed = _aware(order.get("staff_claimed_at"))
    work_seconds = active_staff_seconds(order, now=now) if claimed else 0
    completion_left = deadlines["completion_minutes"] * 60 - work_seconds
    issue_started = _aware(order.get("staff_issue_started_at"))
    issue_due = issue_started + timedelta(minutes=deadlines["issue_minutes"]) if issue_started else None
    return {
        "pickup_due": pickup_due,
        "pickup_overdue": claimed is None and now >= pickup_due,
        "completion_seconds_left": completion_left,
        "completion_overdue": claimed is not None and order.get("status") not in {"completed", "refunded", "cancelled"} and completion_left <= 0,
        "paused_for_customer": bool(order.get("staff_wait_started_at")),
        "issue_due": issue_due,
        "issue_overdue": bool(issue_due and order.get("staff_work_state") == "issue" and now >= issue_due),
    }


def _money(value: object) -> float:
    try:
        amount = Decimal(str(value)).quantize(Decimal("0.01"))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("Staff rate must be a valid INR amount") from exc
    if not Decimal(0) <= amount <= Decimal(100000):
        raise ValueError("Staff rate must be between ₹0 and ₹100000")
    return float(amount)


def staff_rate_snapshot(staff: dict, service: dict) -> float:
    rates = staff.get("staff_pay_rates") or {}
    own = str(service.get("_id") or "")
    parent = str(service.get("parent_service_id") or "")
    if own in rates:
        return _money(rates[own])
    if parent in rates:
        return _money(rates[parent])
    return 0.0


async def record_order_event_once(order_id: str, event_key: str, kind: str,
                                  actor_id: int | None = None,
                                  *, detail_code: str | None = None,
                                  at: datetime | None = None) -> bool:
    """Append one allowlisted event; no free-form content is copied."""
    if kind not in {"claimed", "working", "waiting_customer", "issue", "completed", "refunded", "reopened"}:
        raise ValueError("Unsupported staff event")
    if detail_code is not None and detail_code not in ISSUE_CODES:
        raise ValueError("Unsupported issue code")
    try:
        await staff_order_events_col().insert_one({
            "_id": f"{order_id}:{event_key}",
            "order_id": order_id,
            "actor_id": actor_id,
            "kind": kind,
            "detail_code": detail_code,
            "created_at": at or utc_now(),
        })
    except DuplicateKeyError:
        return False
    return True


async def claim_order_for_staff(order_id: str, staff_id: int) -> dict | None:
    """One atomic claim: another staff member can never take the same order."""
    now = utc_now()
    order = await orders_col().find_one_and_update(
        {
            "_id": order_id,
            "status": "pending",
            "$or": [{"assigned_admin_id": None}, {"assigned_admin_id": {"$exists": False}}],
        },
        {"$set": {
            "assigned_admin_id": staff_id,
            "staff_work_state": "claimed",
            "staff_claimed_at": now,
            "staff_state_changed_at": now,
        }},
        return_document=ReturnDocument.AFTER,
    )
    if order:
        try:
            await record_order_event_once(order_id, "claim", "claimed", staff_id, at=now)
        except Exception:
            logger.exception("Staff claim audit deferred for %s", order_id)
    return order


async def change_staff_work_state(order_id: str, staff_id: int, state: str,
                                  *, issue_code: str | None = None) -> dict | None:
    if state not in {"working", "waiting_customer", "issue"}:
        raise ValueError("Unsupported staff work state")
    if state == "issue" and issue_code not in ISSUE_CODES:
        raise ValueError("Choose an issue category")
    now = utc_now()
    before = await orders_col().find_one({"_id": order_id, "assigned_admin_id": staff_id})
    if not before or before.get("status") not in {"pending", "processing"}:
        return None
    old_state = before.get("staff_work_state") or "claimed"
    if old_state == state and (state != "issue" or before.get("staff_issue_code") == issue_code):
        return before
    updates = {"staff_work_state": state, "staff_state_changed_at": now}
    increment = {}
    unset = {}
    if state == "waiting_customer":
        if not before.get("staff_wait_started_at"):
            updates["staff_wait_started_at"] = now
    elif before.get("staff_wait_started_at"):
        started = _aware(before["staff_wait_started_at"])
        increment["staff_wait_seconds"] = max(0, int((now - started).total_seconds()))
        unset["staff_wait_started_at"] = ""
    if state == "issue":
        updates.update({"staff_issue_code": issue_code, "staff_issue_started_at": now})
    elif old_state == "issue":
        unset.update({"staff_issue_code": "", "staff_issue_started_at": ""})
    operation = {"$set": updates}
    if increment:
        operation["$inc"] = increment
    if unset:
        operation["$unset"] = unset
    changed = await orders_col().find_one_and_update(
        {"_id": order_id, "assigned_admin_id": staff_id,
         "status": before["status"], "staff_state_changed_at": before.get("staff_state_changed_at")},
        operation,
        return_document=ReturnDocument.AFTER,
    )
    if changed:
        try:
            await record_order_event_once(
                order_id, f"state:{now.timestamp()}:{state}", state, staff_id,
                detail_code=issue_code, at=now,
            )
        except Exception:
            logger.exception("Staff state audit deferred for %s", order_id)
    return changed


async def snapshot_completion_rate(actor_id: int | None, service: dict) -> float | None:
    if actor_id is None or actor_id in SUPER_ADMIN_IDS:
        return None
    staff = await users_col().find_one({"user_id": actor_id, "is_admin": True})
    if not staff or staff.get("admin_full_owner_access"):
        return None
    return staff_rate_snapshot(staff, service)


async def reconcile_staff_earning(order: dict) -> bool:
    """Idempotently turn a proven human completion into one pending earning."""
    actor = order.get("completed_by_admin_id")
    amount = order.get("staff_pay_rate_snapshot_inr")
    if actor is None or amount is None or order.get("status") not in {"completed", "refunded"}:
        return False
    completed = _aware(order.get("completed_at")) or utc_now()
    review_reason = (
        "refunded_order" if order.get("status") == "refunded" else
        "customer_reported_defect" if order.get("account_status") in {"reported_dead", "dead"} else None
    )
    document = {
        "_id": str(order["_id"]),
        "order_id": str(order["_id"]),
        "staff_id": actor,
        "service_id": str(order.get("service_id") or ""),
        "plan_id": str(order.get("plan_id") or ""),
        "amount_inr": _money(amount),
        "status": "pending_review",
        "review_required": bool(review_reason),
        "review_reason": review_reason,
        "review_until": completed + timedelta(days=REVIEW_DAYS),
        "created_at": completed,
    }
    await staff_earnings_col().update_one(
        {"_id": document["_id"]}, {"$setOnInsert": document}, upsert=True,
    )
    await orders_col().update_one(
        {"_id": order["_id"], "status": {"$in": ["completed", "refunded"]}, "staff_earning_pending": True},
        {"$set": {"staff_earning_pending": False}},
    )
    return True


async def reconcile_pending_earnings(limit: int = 100) -> int:
    rows = await orders_col().find({
        "status": {"$in": ["completed", "refunded"]}, "staff_earning_pending": True,
    }).sort("completed_at", 1).limit(limit).to_list(length=limit)
    done = 0
    for order in rows:
        try:
            if await reconcile_staff_earning(order):
                done += 1
        except Exception:
            logger.exception("Could not reconcile staff earning for order %s", order.get("_id"))
    await staff_earnings_col().update_many(
        {"status": "pending_review", "review_required": {"$ne": True}, "review_until": {"$lte": utc_now()}},
        {"$set": {"status": "ready"}},
    )
    return done
