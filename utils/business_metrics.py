"""Deterministic business metrics for dashboards and smart insights."""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from config import TIMEZONE
from database.connection import expenses_col, orders_col, services_col, users_col
from utils.helpers import effective_plan_stock, ensure_utc, get_settings


def period_start(period: str, now: datetime | None = None) -> datetime | None:
    # Admin-facing periods follow the configured shop timezone, while Mongo
    # timestamps remain UTC.  Using UTC midnight made India's first 5.5 hours
    # appear in the previous dashboard day.
    shop_zone = ZoneInfo(TIMEZONE)
    local_now = ensure_utc(now or datetime.now(timezone.utc)).astimezone(shop_zone)
    today = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "today":
        start = today
    elif period == "week":
        start = today - timedelta(days=today.weekday())
    elif period == "month":
        start = today.replace(day=1)
    else:
        return None
    return start.astimezone(timezone.utc)


async def _stream(cursor):
    """Stream real Motor cursors; keep compatibility with lightweight tests."""
    if hasattr(cursor, "__aiter__"):
        async for item in cursor:
            yield item
        return
    for item in await cursor.to_list(length=None):
        yield item


async def compute_business_metrics(period: str = "month") -> dict:
    start = period_start(period)
    order_filter = {"status": "completed"}
    expense_filter = {"voided_at": {"$exists": False}}
    if start:
        order_filter["completed_at"] = {"$gte": start}
        expense_filter["incurred_at"] = {"$gte": start}

    completed_cursor = orders_col().find(order_filter, {
        "final_price": 1, "unit_cost_snapshot": 1,
        "gateway_fee_snapshot": 1, "user_id": 1,
    })
    revenue = cogs = gateway_fees = 0.0
    completed_count = known_cost_count = 0
    buyers = set()
    async for order in _stream(completed_cursor):
        completed_count += 1
        revenue += float(order.get("final_price", 0) or 0)
        unit_cost = float(order.get("unit_cost_snapshot", 0) or 0)
        if unit_cost > 0:
            known_cost_count += 1
            cogs += unit_cost
        gateway_fees += float(order.get("gateway_fee_snapshot", 0) or 0)
        if order.get("user_id") is not None:
            buyers.add(order["user_id"])
    revenue = round(revenue, 2)
    cogs = round(cogs, 2)
    gateway_fees = round(gateway_fees, 2)
    unknown_cost_orders = completed_count - known_cost_count

    expense_total = 0.0
    async for expense in _stream(expenses_col().find(expense_filter, {"amount": 1})):
        expense_total += float(expense.get("amount", 0) or 0)
    expense_total = round(expense_total, 2)

    refunded_filter = {"status": "refunded"}
    if start:
        refunded_filter["refunded_at"] = {"$gte": start}
    refunded_cursor = orders_col().find(refunded_filter, {
        "refund_amount": 1, "final_price": 1,
    })
    refund_count = 0
    refund_total = 0.0
    async for order in _stream(refunded_cursor):
        refund_count += 1
        value = order.get("refund_amount")
        refund_total += float(value if value is not None else order.get("final_price", 0))
    refund_total = round(refund_total, 2)

    settings = await get_settings()
    try:
        low_stock_threshold = max(int(settings.get("low_stock_alert_threshold", 3)), 0)
    except (TypeError, ValueError, OverflowError):
        low_stock_threshold = 3
    finite_stock = 0
    unlimited_plans = 0
    low_stock = []
    async for service in _stream(services_col().find({}, {"name": 1, "plans": 1})):
        for plan in service.get("plans", []):
            if not plan.get("is_active", True) or plan.get("archived_at"):
                continue
            stock = effective_plan_stock(plan)
            if stock is None:
                unlimited_plans += 1
                continue
            stock = max(int(stock), 0)
            finite_stock += stock
            if stock <= low_stock_threshold:
                low_stock.append({
                    "service_id": service.get("_id"),
                    "service_name": service.get("name", "Service"),
                    "plan_id": plan.get("plan_id"),
                    "plan_name": plan.get("name", "Plan"),
                    "stock": stock,
                })

    return {
        "period": period,
        "period_start": start,
        "revenue": revenue,
        "orders": completed_count,
        "buyers": len(buyers),
        "total_users": await users_col().count_documents({}),
        "cogs": cogs,
        "known_cost_orders": known_cost_count,
        "unknown_cost_orders": unknown_cost_orders,
        "gateway_fees": gateway_fees,
        "expenses": expense_total,
        "estimated_profit": round(revenue - cogs - gateway_fees - expense_total, 2),
        "profit_complete": unknown_cost_orders == 0,
        "refund_count": refund_count,
        "refund_total": refund_total,
        "finite_stock": finite_stock,
        "unlimited_plans": unlimited_plans,
        "low_stock": low_stock,
        "low_stock_threshold": low_stock_threshold,
    }


def smart_recommendations(metrics: dict) -> list[str]:
    recommendations = []
    if metrics["unknown_cost_orders"]:
        recommendations.append(
            f"Set unit cost for plans linked to {metrics['unknown_cost_orders']} completed order(s); profit is incomplete."
        )
    if metrics["low_stock"]:
        recommendations.append(f"Restock {len(metrics['low_stock'])} active low-stock plan(s).")
    if metrics["refund_count"]:
        rate = metrics["refund_count"] / max(metrics["orders"] + metrics["refund_count"], 1) * 100
        if rate >= 10:
            recommendations.append(f"Refund rate is {rate:.0f}%; review delivery quality and affected services.")
    if metrics["orders"] == 0:
        recommendations.append("No completed orders in this period; review visibility, stock and active plans.")
    elif metrics["buyers"] and metrics["orders"] / metrics["buyers"] < 1.2:
        recommendations.append("Repeat purchase rate is low; target completed buyers with renewal reminders.")
    if not recommendations:
        recommendations.append("Core indicators are healthy; continue monitoring margin, stock and renewals.")
    return recommendations
