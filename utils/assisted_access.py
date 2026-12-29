"""Generic assisted-code settings for automatic/shared account delivery.

The delivered login can be an email, phone number, account ID, device code,
or any other saved credential.  Only the human-readable code label is stored
on the plan/order; one-time codes supplied later by an admin are never saved.
"""
from __future__ import annotations

from datetime import datetime, timezone

DEFAULT_CODE_LABEL = "Login OTP"
MAX_CODE_LABEL_LENGTH = 40
SUPPORTED_DELIVERY_MODES = {"auto", "shared"}


def normalize_code_label(value: object) -> str:
    label = " ".join(str(value or "").split())[:MAX_CODE_LABEL_LENGTH]
    return label or DEFAULT_CODE_LABEL


def assisted_access_config(plan: dict | None) -> dict:
    raw = (plan or {}).get("assisted_access")
    raw = raw if isinstance(raw, dict) else {}
    return {
        "enabled": bool(raw.get("enabled", False)),
        "code_label": normalize_code_label(raw.get("code_label")),
    }


def assisted_access_enabled(plan: dict | None) -> bool:
    if not isinstance(plan, dict):
        return False
    return (
        str(plan.get("delivery_mode") or "manual") in SUPPORTED_DELIVERY_MODES
        and assisted_access_config(plan)["enabled"]
    )


def assisted_access_completion_fields(plan: dict | None) -> dict:
    if not assisted_access_enabled(plan):
        return {}
    config = assisted_access_config(plan)
    return {
        "assisted_access_enabled": True,
        "assisted_access_label": config["code_label"],
        "assisted_access_status": "available",
        "assisted_access_generation": 0,
        "assisted_access_requested_at": None,
        "assisted_access_delivered_at": None,
    }


def assisted_access_is_valid(order: dict | None, *, now: datetime | None = None) -> bool:
    if not order or order.get("status") != "completed" or not order.get("assisted_access_enabled"):
        return False
    expiry = order.get("expiry_date")
    if not isinstance(expiry, datetime):
        return True
    if expiry.tzinfo is None:
        expiry = expiry.replace(tzinfo=timezone.utc)
    return expiry > (now or datetime.now(timezone.utc))


def assisted_access_can_request(order: dict | None, *, now: datetime | None = None) -> bool:
    """A delivered code is a one-time benefit, even if its message is reopened."""
    return (
        assisted_access_is_valid(order, now=now)
        and not order.get("assisted_access_delivered_at")
        and str(order.get("assisted_access_status") or "available") in {"available", "unavailable"}
    )


def assisted_access_button_text(order: dict | None) -> str:
    label = normalize_code_label((order or {}).get("assisted_access_label"))
    return f"🔐 Request {label}"


def assisted_access_status_text(order: dict | None) -> str:
    """Return a short customer/admin-safe status without exposing a code."""
    status = str((order or {}).get("assisted_access_status") or "available")
    return {
        "available": "Available to request",
        "pending": "Requested — waiting for admin",
        "sending": "Admin is sending it",
        "delivered": "Delivered once — contact support if you need help",
        "unavailable": "Unavailable right now — retry allowed",
        "expired": "Order validity expired",
    }.get(status, status.replace("_", " ").title())
