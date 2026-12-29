"""Bounded, restart-safe owner/staff work alerts and daily summary."""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from config import SUPER_ADMIN_IDS
from database.connection import (
    orders_col,
    services_col,
    staff_earnings_col,
    staff_operational_alerts_col,
    stock_events_col,
    users_col,
)
from utils.staff_workflow import deadline_snapshot, effective_service_policy

logger = logging.getLogger(__name__)


def _deadline_codes(order: dict, policy: dict, now: datetime) -> list[str]:
    state = deadline_snapshot(order, policy, now=now)
    d = policy["deadlines"]
    if order.get("status") not in {"pending", "processing"}:
        return []
    codes = []
    if not order.get("staff_claimed_at"):
        seconds = (state["pickup_due"] - now).total_seconds()
        if seconds <= 0:
            codes.append("pickup_overdue")
        elif seconds <= min(900, d["pickup_minutes"] * 12):
            codes.append("pickup_near")
    elif not state["paused_for_customer"]:
        if state["completion_overdue"]:
            codes.append("completion_overdue")
        elif state["completion_seconds_left"] <= min(900, d["completion_minutes"] * 12):
            codes.append("completion_near")
    if state["issue_due"] and order.get("staff_work_state") == "issue":
        seconds = (state["issue_due"] - now).total_seconds()
        if seconds <= 0:
            codes.append("issue_overdue")
        elif seconds <= min(900, d["issue_minutes"] * 12):
            codes.append("issue_near")
    return codes


async def monitor_staff_deadlines(context) -> None:
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(minutes=5)
    selector = {"status": {"$in": ["pending", "processing"]}, "$or": [
        {"staff_deadline_reviewed_at": {"$exists": False}},
        {"staff_deadline_reviewed_at": {"$lte": cutoff}},
    ]}
    rows = await orders_col().find(selector, {
        "_id": 1, "service_id": 1, "service_name": 1, "status": 1,
        "created_at": 1, "assigned_admin_id": 1, "staff_claimed_at": 1,
        "staff_work_state": 1, "staff_wait_seconds": 1, "staff_wait_started_at": 1,
        "staff_issue_started_at": 1,
    }).sort([("staff_deadline_reviewed_at", 1), ("created_at", 1)]).limit(100).to_list(length=100)
    service_cache = {}
    messages = defaultdict(list)
    for order in rows:
        await orders_col().update_one({"_id": order["_id"], "status": order["status"]},
                                      {"$set": {"staff_deadline_reviewed_at": now}})
        service_id = str(order.get("service_id") or "")
        if service_id not in service_cache:
            service = await services_col().find_one({"_id": service_id}) or {}
            parent_id = service.get("parent_service_id")
            parent = await services_col().find_one({"_id": parent_id}) if parent_id else None
            service_cache[service_id] = effective_service_policy(service, parent)
        for code in _deadline_codes(order, service_cache[service_id], now):
            changed = await orders_col().update_one(
                {"_id": order["_id"], "status": order["status"], "staff_deadline_alerts": {"$ne": code}},
                {"$addToSet": {"staff_deadline_alerts": code}},
            )
            if not changed.modified_count:
                continue
            text = f"{order['_id']} · {str(order.get('service_name') or 'Service')[:40]} · {code.replace('_', ' ')}"
            recipients = set(SUPER_ADMIN_IDS)
            if isinstance(order.get("assigned_admin_id"), int):
                recipients.add(order["assigned_admin_id"])
            for recipient in recipients:
                messages[recipient].append((text, order["_id"], code))
    for recipient, entries in messages.items():
        for offset in range(0, len(entries), 25):
            batch = entries[offset:offset + 25]
            try:
                await context.bot.send_message(
                    chat_id=recipient,
                    text="⏱ Staff deadline alerts\n" + "\n".join(item[0] for item in batch) + "\nOpen My Work for details.",
                )
            except Exception:
                logger.warning("Could not send staff deadline batch to %s", recipient, exc_info=True)
                # Another recipient may have received this batch already;
                # retrying can duplicate that alert, but never lose it.
                for _, order_id, code in batch:
                    await orders_col().update_one({"_id": order_id}, {"$pull": {"staff_deadline_alerts": code}})


async def _queue_operational_alert(kind: str, reference: str, text: str, now: datetime) -> None:
    try:
        await staff_operational_alerts_col().insert_one({
            "_id": f"{kind}:{reference}", "kind": kind, "reference": reference,
            "text": text, "status": "pending", "created_at": now,
            "next_attempt_at": now,
        })
    except DuplicateKeyError:
        pass


async def _has_assigned_staff() -> bool:
    """Owners alone, blocked staff and unassigned staff do not enable reports.

    Duty status deliberately is not checked: an assigned worker's off day
    must not hide their outstanding work from the owner. Full Owner Access
    is an explicit all-services assignment for a non-owner staff account.
    """
    return await users_col().find_one({
        "is_admin": True,
        "is_blocked": {"$ne": True},
        "user_id": {"$nin": list(SUPER_ADMIN_IDS)},
        "$or": [
            {"admin_service_ids.0": {"$exists": True}},
            {"admin_full_owner_access": True},
        ],
    }, {"_id": 1}) is not None


async def monitor_staff_operational_alerts(context) -> None:
    now = datetime.now(timezone.utc)
    since = now - timedelta(minutes=20)
    stock_rows = await stock_events_col().find({
        "created_at": {"$gte": since},
        "event_type": {"$in": ["stock_corrected", "manual_stock_updated", "vault_stock_cleared", "telegram_stock_disabled"]},
        "quantity_delta": {"$lte": -10},
    }, {"event_type": 1, "quantity_delta": 1, "actor_id": 1, "service_id": 1}).limit(40).to_list(length=40)
    for event in stock_rows:
        await _queue_operational_alert(
            "stock", str(event["_id"]),
            f"⚠️ Large stock reduction · {event.get('event_type')} · Δ{event.get('quantity_delta')} · actor {event.get('actor_id') or 'system'} · service {event.get('service_id') or 'vault'}",
            now,
        )
    cancelled = await orders_col().find({
        "status": "cancelled", "cancelled_at": {"$gte": since},
    }, {"cancelled_by_admin_id": 1, "service_name": 1}).limit(40).to_list(length=40)
    for order in cancelled:
        await _queue_operational_alert(
            "cancel", str(order["_id"]),
            f"⚠️ Order cancelled · {order['_id']} · {str(order.get('service_name') or 'Service')[:40]} · actor {order.get('cancelled_by_admin_id') or 'system'}",
            now,
        )
    pending = await staff_operational_alerts_col().find({
        "status": "pending", "next_attempt_at": {"$lte": now},
    }).sort("created_at", 1).limit(30).to_list(length=30)
    for alert in pending:
        # The owner may remove the last assignment after a report was queued.
        # Suppress that stale daily report, not unrelated cancellation/stock
        # warnings, and retain the record instead of deleting report history.
        if alert.get("kind") == "daily_summary" and not await _has_assigned_staff():
            await staff_operational_alerts_col().update_one(
                {"_id": alert["_id"], "status": "pending"},
                {"$set": {"status": "suppressed", "suppressed_at": now,
                          "suppression_reason": "no_assigned_staff"}},
            )
            continue
        claim = await staff_operational_alerts_col().find_one_and_update(
            {"_id": alert["_id"], "status": "pending", "next_attempt_at": {"$lte": now}},
            {"$set": {"status": "sending", "locked_until": now + timedelta(minutes=2)}},
            return_document=ReturnDocument.AFTER,
        )
        if not claim:
            continue
        success = True
        for owner_id in SUPER_ADMIN_IDS:
            try:
                await context.bot.send_message(chat_id=owner_id, text=claim["text"])
            except Exception:
                success = False
                logger.warning("Could not send operational alert %s", alert["_id"], exc_info=True)
        await staff_operational_alerts_col().update_one(
            {"_id": alert["_id"], "status": "sending"},
            {"$set": {"status": "sent" if success else "pending",
                      "next_attempt_at": now + timedelta(minutes=15)}},
        )
    await staff_operational_alerts_col().update_many(
        {"status": "sending", "locked_until": {"$lt": now}},
        {"$set": {"status": "pending", "next_attempt_at": now}},
    )


async def daily_staff_summary(context) -> None:
    if not await _has_assigned_staff():
        return
    now = datetime.now(timezone.utc)
    day = now.date().isoformat()
    since = now - timedelta(days=1)
    counts = {
        "new": await orders_col().count_documents({"status": "pending", "assigned_admin_id": None}),
        "working": await orders_col().count_documents({"status": {"$in": ["pending", "processing"]}, "assigned_admin_id": {"$ne": None}}),
        "issues": await orders_col().count_documents({"staff_work_state": "issue", "status": {"$in": ["pending", "processing"]}}),
        "deadline_breaches": await orders_col().count_documents({
            "status": {"$in": ["pending", "processing"]},
            "staff_deadline_alerts": {"$in": ["pickup_overdue", "completion_overdue", "issue_overdue"]},
        }),
        "completed_24h": await orders_col().count_documents({"status": "completed", "completed_at": {"$gte": since}, "completed_by_admin_id": {"$ne": None}}),
        "replacements_24h": await orders_col().count_documents({"shared_issue_resolution": "replacement", "shared_replacement_at": {"$gte": since}}),
        "cancelled_24h": await orders_col().count_documents({"status": "cancelled", "cancelled_at": {"$gte": since}}),
        "stock_changes_24h": await stock_events_col().count_documents({"created_at": {"$gte": since}, "actor_id": {"$ne": None}}),
        "earning_review": await staff_earnings_col().count_documents({"review_required": True, "status": {"$in": ["pending_review", "ready", "paid"]}}),
    }
    text = "📊 Daily staff summary\n" + "\n".join(f"{key.replace('_', ' ').title()}: {value}" for key, value in counts.items())
    await _queue_operational_alert("daily_summary", day, text, now)
