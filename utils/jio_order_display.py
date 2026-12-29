"""Validated activation-number copy for authorised private order surfaces only."""
from __future__ import annotations

import re


def is_fiber_order(order: dict) -> bool:
    if not isinstance(order, dict):
        return False
    return bool(order.get("jio_collect_after_payment") or order.get("jio_target_app")
                or order.get("jio_automation_job_id") or order.get("jio_automation_state")
                or order.get("fulfillment_mode") == "jio_stb")


def full_mobile(value: object) -> str | None:
    raw = str(value or "").strip()
    if not re.fullmatch(r"\+?[0-9 ]+", raw):
        return None
    digits = raw.replace(" ", "").lstrip("+")
    if len(digits) == 12 and digits.startswith("91"):
        digits = digits[2:]
    elif len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    return digits if re.fullmatch(r"[6-9][0-9]{9}", digits) else None


def order_mobile(order: dict, job: dict | None = None) -> str | None:
    if order.get("status") == "completed":
        activated = full_mobile(order.get("jio_activated_mobile"))
        if activated:
            return activated
    mobile = full_mobile(order.get("buyer_info"))
    if mobile:
        return mobile
    # Callers must have checked order ownership/service access before supplying
    # a job. Never mistake a four-digit suffix or ciphertext for a phone.
    if job and job.get("mobile_ciphertext"):
        try:
            from handlers.jio_automation import decrypt_secret
            return full_mobile(decrypt_secret(job["mobile_ciphertext"]))
        except Exception:
            return None
    return None


def mobile_line(order: dict, job: dict | None = None) -> str:
    mobile = order_mobile(order, job)
    if mobile:
        return f"Mobile: {mobile}"
    if order.get("jio_details_state") == "awaiting_mobile" and order.get("status") in {"pending", "processing"}:
        return "Mobile: Awaiting customer number"
    return "Mobile: Not available — open order for owner review"


async def private_display_order(order: dict, *, include_job_state: bool = False) -> dict:
    """Hydrate a private card, without writing worker state back to the order."""
    if (not is_fiber_order(order) or not order.get("jio_automation_job_id")
            or (order_mobile(order) and not include_job_state)):
        return order
    try:
        from database.connection import jio_automation_jobs_col
        job = await jio_automation_jobs_col().find_one({
            "_id": order["jio_automation_job_id"], "order_id": order["_id"], "user_id": order["user_id"],
        })
        if not isinstance(job, dict) or (job.get("order_id"), job.get("user_id")) != (order["_id"], order["user_id"]):
            return order
        display = dict(order)
        if include_job_state and job.get("state"):
            display["jio_automation_state"] = job["state"]
        mobile = order_mobile(order, job)
        if mobile:
            display["buyer_info"] = mobile
        return display
    except Exception:
        pass  # Never surface encrypted values/provider exceptions in a card.
    return order


def fiber_status(order: dict) -> str:
    status = order.get("status")
    if status in {"completed", "refunded", "cancelled", "rejected"}:
        return str(status).title()
    if order.get("jio_automation_fallback_reason") or order.get("jio_automation_state") in {"manual_review", "failed"}:
        return "Manual review required"
    if order.get("jio_details_state") == "awaiting_mobile" and not order_mobile(order):
        return "Awaiting customer number"
    return {"ready_request_otp": "Queued", "preparing": "Queued",
            "awaiting_customer_otp": "Waiting for Jio OTP", "ready_verify_otp": "Verifying Jio OTP",
            "ready_stb": "Activating", "otp_retry_hold": "Temporarily held",
            "awaiting_customer_resend": "Waiting for fresh Jio OTP"}.get(
                order.get("jio_automation_state"), "Processing")
