"""Deterministic, zero-API customer VIP classification."""

from database.connection import users_col


VIP_TIERS = (
    {"key": "regular", "label": "Regular", "min_spend": 0.0, "min_orders": 0},
    {"key": "silver", "label": "Silver", "min_spend": 2000.0, "min_orders": 5},
    {"key": "gold", "label": "Gold", "min_spend": 5000.0, "min_orders": 10},
    {"key": "platinum", "label": "Platinum", "min_spend": 10000.0, "min_orders": 20},
)

VIP_LABELS = {tier["key"]: tier["label"] for tier in VIP_TIERS}
CUSTOMER_TAGS = {
    "priority": "Priority",
    "renewal": "Renewal Follow-up",
    "wholesale": "Wholesale",
    "risk_review": "Risk Review",
}


def automatic_vip_tier(total_spent: float = 0.0, order_count: int = 0) -> str:
    """Return the highest lifetime tier reached by spend OR order count."""
    spend = max(float(total_spent or 0), 0.0)
    orders = max(int(order_count or 0), 0)
    selected = "regular"
    for tier in VIP_TIERS[1:]:
        if spend >= tier["min_spend"] or orders >= tier["min_orders"]:
            selected = tier["key"]
    return selected


def effective_vip_tier(user: dict | None) -> str:
    user = user or {}
    manual = user.get("vip_manual_tier")
    if manual in VIP_LABELS:
        return manual
    return automatic_vip_tier(user.get("total_spent", 0), user.get("order_count", 0))


async def sync_user_vip(user_id: int, *, collection=None) -> str:
    # Motor/PyMongo collection objects deliberately reject truth-value tests
    # (``bool(collection)`` raises NotImplementedError).  This helper is called
    # from paid-order completion with an explicit collection, so using ``or``
    # here used to interrupt every completion-side-effect pass after buyer
    # totals were counted but before service totals/referrals were applied.
    collection = collection if collection is not None else users_col()
    user = await collection.find_one({"user_id": user_id})
    if not user:
        return "regular"
    tier = automatic_vip_tier(user.get("total_spent", 0), user.get("order_count", 0))
    await collection.update_one({"user_id": user_id}, {"$set": {"vip_tier": tier}})
    return user.get("vip_manual_tier") if user.get("vip_manual_tier") in VIP_LABELS else tier
