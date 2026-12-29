"""Razorpay direct-UPI-QR client and restart-safe payment records.

New checkouts use Razorpay's fixed-amount, single-use QR Code API. Existing
Payment Link records remain verifiable during the rollout so an already-open
customer checkout is never abandoned. Payment is accepted only after a
server-authenticated Razorpay response reports an exact captured payment;
button taps alone never credit money.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from io import BytesIO
import logging
import uuid

import httpx
from pymongo import ReturnDocument

from config import (
    RAZORPAY_API_BASE, RAZORPAY_KEY_ID, RAZORPAY_KEY_SECRET,
)
from database.connection import razorpay_payments_col
from utils.helpers import ensure_utc, parse_finite_float

logger = logging.getLogger(__name__)

_razorpay_client: httpx.AsyncClient | None = None

# Razorpay validates ``close_by`` only after the request reaches its servers.
# Keep a safety margin above the documented minimum and never send more than
# the current two-hour QR limit. Payment Links have a wider expiry range and
# are used as an automatic (still gateway-verified) fallback when an account's
# direct QR product is unavailable.
MIN_RAZORPAY_EXPIRY_MINUTES = 20
MAX_RAZORPAY_QR_EXPIRY_MINUTES = 120
MAX_PAYMENT_LINK_EXPIRY_MINUTES = 43_200


class RazorpayError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None,
                 gateway_code: str = "", gateway_description: str = "",
                 gateway_field: str = ""):
        super().__init__(message)
        self.status_code = status_code
        self.gateway_code = gateway_code
        self.gateway_description = gateway_description
        self.gateway_field = gateway_field

    @property
    def allows_payment_link_fallback(self) -> bool:
        """True only for a QR capability/validation rejection.

        Authentication, rate limits and gateway outages would affect the
        fallback endpoint too, so retrying those as a Payment Link would add
        latency and duplicate noise without restoring checkout.
        """
        return self.status_code in {400, 404, 405, 409, 422, 501}


def _safe_gateway_text(value, *, limit: int) -> str:
    text = " ".join(str(value or "").split())
    # Error descriptions occasionally echo a submitted field. Never pass
    # anything that looks credential-related into a customer/admin message.
    lowered = text.lower()
    if any(word in lowered for word in ("secret", "authorization", "password", "api key")):
        return ""
    return text[:limit]


def _gateway_error(response) -> tuple[str, str, str]:
    """Extract only Razorpay's non-sensitive validation fields."""
    try:
        payload = response.json()
    except ValueError:
        return "", "", ""
    error = payload.get("error") if isinstance(payload, dict) else None
    if not isinstance(error, dict):
        return "", "", ""
    return (
        _safe_gateway_text(error.get("code"), limit=80),
        _safe_gateway_text(error.get("description"), limit=240),
        _safe_gateway_text(error.get("field"), limit=80),
    )


def razorpay_configured() -> bool:
    return bool(RAZORPAY_KEY_ID and RAZORPAY_KEY_SECRET)


def automatic_upi_enabled(settings: dict) -> bool:
    return settings.get("upi_verification_mode", "manual") == "automatic"


def razorpay_checkout_available(settings: dict) -> bool:
    return automatic_upi_enabled(settings) and razorpay_configured()


def upi_checkout_available(settings: dict) -> bool:
    """True only when the one active manual/automatic INR path is usable."""
    if automatic_upi_enabled(settings):
        return razorpay_configured()
    return bool(settings.get("upi_id") or settings.get("qr_file_id"))


async def check_razorpay_credentials() -> str:
    """Authenticate automatic checkout with harmless read-only requests.

    Return the best gateway path available to this account. A QR product
    validation/capability rejection is not treated as bad credentials when
    Razorpay Payment Links authenticate successfully, because checkout can
    safely use the automatic exact-amount fallback.
    """
    try:
        await _request("GET", "/payments/qr_codes", params={"count": 1})
        return "direct_qr"
    except RazorpayError as exc:
        if not exc.allows_payment_link_fallback:
            raise
        await _request("GET", "/payment_links", params={"count": 1})
        return "payment_link_fallback"


def _amount_paise(amount_inr: float) -> int:
    try:
        amount = round(parse_finite_float(amount_inr, minimum=0), 2)
    except (TypeError, ValueError, OverflowError) as exc:
        raise RazorpayError("Payment amount is invalid.") from exc
    paise = int(round(amount * 100))
    if paise <= 0:
        raise RazorpayError("Payment amount must be positive.")
    return paise


def _get_razorpay_client() -> httpx.AsyncClient:
    """Reuse TLS connections instead of reconnecting for every QR/poll call."""
    global _razorpay_client
    if _razorpay_client is None or _razorpay_client.is_closed:
        _razorpay_client = httpx.AsyncClient(
            base_url=RAZORPAY_API_BASE,
            auth=(RAZORPAY_KEY_ID, RAZORPAY_KEY_SECRET),
            timeout=httpx.Timeout(connect=5.0, read=20.0, write=10.0, pool=3.0),
            limits=httpx.Limits(
                max_connections=24,
                max_keepalive_connections=12,
                keepalive_expiry=20.0,
            ),
        )
    return _razorpay_client


async def close_razorpay_client() -> None:
    """Close the shared connection pool during a graceful bot shutdown."""
    global _razorpay_client
    client, _razorpay_client = _razorpay_client, None
    if client is not None and not client.is_closed:
        await client.aclose()


async def _request(method: str, path: str, **kwargs) -> dict:
    if not razorpay_configured():
        raise RazorpayError("Automatic payment is not configured on the server.")
    try:
        response = await _get_razorpay_client().request(method, path, **kwargs)
    except httpx.HTTPError as exc:
        raise RazorpayError("Payment gateway could not be reached. Please try again.") from exc
    if response.status_code >= 400:
        # Deliberately never log response bodies: providers may include payer
        # details. Only the provider's bounded code/description/field are kept.
        code, description, field = _gateway_error(response)
        logger.warning(
            "Razorpay API returned HTTP %s for %s %s (code=%s field=%s)",
            response.status_code, method, path, code or "unknown", field or "none",
        )
        if response.status_code in (401, 403):
            raise RazorpayError(
                "Automatic payment credentials are invalid or not permitted.",
                status_code=response.status_code, gateway_code=code,
                gateway_description=description, gateway_field=field,
            )
        detail = f" Razorpay says: {description}" if description else ""
        raise RazorpayError(
            f"Payment gateway rejected the request.{detail}",
            status_code=response.status_code, gateway_code=code,
            gateway_description=description, gateway_field=field,
        )
    try:
        payload = response.json()
    except ValueError as exc:
        raise RazorpayError("Payment gateway returned an invalid response.") from exc
    if not isinstance(payload, dict):
        raise RazorpayError("Payment gateway returned an invalid response.")
    return payload


async def create_payment_qr(*, user_id: int, kind: str, amount_inr: float,
                            payload: dict, checkout_key: str,
                            expiry_minutes: int = MIN_RAZORPAY_EXPIRY_MINUTES,
                            on_ready=None, defer_companion: bool = False) -> dict:
    """Create or reuse one exact-amount, single-use Razorpay UPI QR.

    A standard hosted Payment Link is created as a second payment option.  It
    never replaces or changes the direct QR payload/image; both provider
    entities are locked to the same amount and verified server-side.
    A ready callback can show the persisted QR before its optional link is made.
    """
    amount_paise = _amount_paise(amount_inr)
    now = datetime.now(timezone.utc)
    existing = await razorpay_payments_col().find_one({
        "user_id": user_id,
        "checkout_key": checkout_key,
        "status": "pending",
        "expires_at": {"$gt": now},
    })
    if existing:
        if existing.get("amount_paise") != amount_paise or existing.get("kind") != kind:
            raise RazorpayError("This checkout reference is already used for a different payment.")
        if on_ready is not None:
            return await _show_ready_qr(existing, on_ready, defer_companion=defer_companion)
        if (existing.get("gateway_type") == "qr_code" and not existing.get("payment_link_url")
                and not existing.get("payment_link_setup")):
            return await _add_companion_payment_link(existing)
        return existing

    requested_expiry_minutes = max(
        MIN_RAZORPAY_EXPIRY_MINUTES,
        min(int(expiry_minutes or MIN_RAZORPAY_EXPIRY_MINUTES), MAX_PAYMENT_LINK_EXPIRY_MINUTES),
    )
    qr_expiry_minutes = min(requested_expiry_minutes, MAX_RAZORPAY_QR_EXPIRY_MINUTES)
    expires_at = now + timedelta(minutes=qr_expiry_minutes)
    reference = f"RZP-{uuid.uuid4().hex[:20].upper()}"
    description = {
        "product": "Shop order payment",
        "combo": "Combo order payment",
        "wallet_topup": "Wallet top-up",
    }.get(kind, "Shop payment")
    notes = {
        "shop_reference": reference,
        "purpose": kind,
        "telegram_user_id": str(user_id),
    }
    direct_qr_error: RazorpayError | None = None
    companion_link_error: RazorpayError | None = None
    companion_link_id = ""
    companion_link_url = ""
    try:
        remote = await _request("POST", "/payments/qr_codes", json={
            "type": "upi_qr",
            "name": reference,
            "usage": "single_use",
            "fixed_amount": True,
            "payment_amount": amount_paise,
            "description": description,
            "close_by": int(expires_at.timestamp()),
            "notes": notes,
        })
        gateway_type = "qr_code"
        qr_id = str(remote.get("id") or "").strip()
        image_url = str(remote.get("image_url") or "").strip()
        image_content = str(remote.get("image_content") or "").strip()
        short_url = ""
        if not qr_id or not (
            image_content.startswith("upi://") or image_url.startswith("https://")
        ):
            raise RazorpayError("Payment gateway did not return a usable direct UPI QR.")
        remote_close_by = _safe_int(remote.get("close_by"))
        if remote_close_by > int(now.timestamp()):
            expires_at = datetime.fromtimestamp(remote_close_by, tz=timezone.utc)
        if on_ready is None:
            try:
                companion = await _create_standard_payment_link(
                    reference=reference,
                    amount_paise=amount_paise,
                    description=description,
                    expires_at=expires_at,
                    notes=notes,
                )
                companion_link_id = str(companion.get("id") or "").strip()
                companion_link_url = str(companion.get("short_url") or "").strip()
                if not companion_link_id or not companion_link_url.startswith("https://"):
                    raise RazorpayError("Payment gateway did not return a usable secure payment link.")
            except RazorpayError as exc:
                # Optional route failure must not invalidate a usable direct QR.
                companion_link_error = exc
                logger.warning("Razorpay companion Payment Link unavailable for %s: %s", reference, exc)
    except RazorpayError as exc:
        if not exc.allows_payment_link_fallback:
            raise
        # Some Razorpay accounts authenticate successfully but do not have the
        # on-demand QR product enabled. Keep Automatic mode useful by creating
        # an exact-amount, non-partial Standard Payment Link. Verification
        # remains server-side and automatic.
        direct_qr_error = exc
        expires_at = now + timedelta(minutes=requested_expiry_minutes)
        remote = await _create_standard_payment_link(
            reference=reference,
            amount_paise=amount_paise,
            description=description,
            expires_at=expires_at,
            notes=notes,
            companion=False,
        )
        gateway_type = "payment_link_fallback"
        qr_id = str(remote.get("id") or "").strip()
        short_url = str(remote.get("short_url") or "").strip()
        image_url = ""
        image_content = ""
        if not qr_id or not short_url.startswith("https://"):
            raise RazorpayError("Payment gateway did not return a usable automatic checkout.")

    document = {
        "_id": reference,
        "user_id": user_id,
        "kind": kind,
        "payload": payload,
        "checkout_key": checkout_key,
        "amount_inr": round(amount_paise / 100, 2),
        "amount_paise": amount_paise,
        "currency": "INR",
        # Keep link_id as the indexed provider-entity field for compatibility
        # with already deployed exactly-once fulfillment keys.
        "link_id": qr_id,
        "gateway_type": gateway_type,
        "qr_image_url": image_url,
        "qr_image_content": image_content,
        "short_url": short_url,
        "payment_link_id": companion_link_id or None,
        "payment_link_url": companion_link_url or None,
        "payment_link_error_code": companion_link_error.gateway_code if companion_link_error else None,
        "payment_link_error_description": (
            companion_link_error.gateway_description if companion_link_error else None
        ),
        "direct_qr_fallback": direct_qr_error is not None,
        "direct_qr_error_code": direct_qr_error.gateway_code if direct_qr_error else None,
        "direct_qr_error_description": direct_qr_error.gateway_description if direct_qr_error else None,
        "fallback_upi_link": bool(remote.get("upi_link", False)) if direct_qr_error else False,
        "status": "pending",
        "remote_status": str(remote.get("status") or "active"),
        "order_ids": [],
        "created_at": now,
        "expires_at": expires_at,
        "next_check_at": now,
        "checked_at": None,
        "completed_at": None,
        "error": None,
    }
    try:
        await razorpay_payments_col().insert_one(document)
    except Exception:
        # A network retry can race with itself. Prefer the already persisted
        # record if it has the same stable checkout key.
        existing = await razorpay_payments_col().find_one({
            "user_id": user_id, "checkout_key": checkout_key, "status": "pending",
        })
        if existing:
            return await _show_ready_qr(existing, on_ready, defer_companion=defer_companion) if on_ready is not None else existing
        raise
    return await _show_ready_qr(document, on_ready, defer_companion=defer_companion) if on_ready is not None else document


async def _show_ready_qr(payment, on_ready, *, defer_companion=False):
    """The callback runs only after the payment is durable, never before it."""
    await on_ready(payment)
    if not defer_companion and payment.get("gateway_type") == "qr_code" and not payment.get("payment_link_url"):
        return await prepare_optional_payment_link(payment)
    return payment


async def prepare_optional_payment_link(payment: dict) -> dict:
    """Enrich a persisted QR at most once; it never credits money."""
    return await _add_companion_payment_link(payment, guarded=True)


async def _create_standard_payment_link(*, reference: str, amount_paise: int,
                                        description: str, expires_at: datetime,
                                        notes: dict, companion: bool = True) -> dict:
    """Create a hosted Razorpay checkout URL, never a UPI-link QR page."""
    link_reference = f"{reference}-LINK" if companion else reference
    return await _request("POST", "/payment_links", json={
        # Razorpay documents false/omitted as a Standard Payment Link. Keep it
        # explicit so this can never silently become the UPI-link product that
        # caused the old click/download behaviour.
        "upi_link": False,
        "amount": amount_paise,
        "currency": "INR",
        "accept_partial": False,
        "reference_id": link_reference,
        "description": description,
        "expire_by": int(expires_at.timestamp()),
        "notify": {"sms": False, "email": False},
        "reminder_enable": False,
        "notes": {**notes, "checkout_route": "companion_link" if companion else "fallback_link"},
    })


async def _add_companion_payment_link(payment: dict, *, guarded=False) -> dict:
    """Backfill the real hosted link when an unexpired QR is reused."""
    expires_at = ensure_utc(payment.get("expires_at"))
    now = datetime.now(timezone.utc)
    # Razorpay requires a Payment Link expiry at least 15 minutes ahead. An
    # older QR near expiry remains unchanged instead of failing its checkout.
    if not expires_at or expires_at <= now + timedelta(minutes=16):
        return payment
    if guarded:
        claimed = await razorpay_payments_col().find_one_and_update({
            "_id": payment["_id"], "user_id": payment["user_id"], "status": "pending",
            "gateway_type": "qr_code", "link_id": payment["link_id"],
            "amount_paise": payment["amount_paise"], "gateway_verified_at": None,
            "expires_at": {"$gt": now + timedelta(minutes=16)},
            "payment_link_id": None, "payment_link_setup": {"$exists": False},
        }, {"$set": {"payment_link_setup": "creating", "payment_link_setup_at": now}},
            return_document=ReturnDocument.AFTER)
        if not claimed:
            return await razorpay_payments_col().find_one({"_id": payment["_id"], "user_id": payment["user_id"]}) or payment
        payment = claimed
    reference = str(payment["_id"])
    notes = {
        "shop_reference": reference,
        "purpose": str(payment.get("kind") or "shop"),
        "telegram_user_id": str(payment.get("user_id") or ""),
    }
    description = {
        "product": "Shop order payment",
        "combo": "Combo order payment",
        "wallet_topup": "Wallet top-up",
    }.get(payment.get("kind"), "Shop payment")
    try:
        remote = await _create_standard_payment_link(
            reference=reference,
            amount_paise=int(payment["amount_paise"]),
            description=description,
            expires_at=expires_at,
            notes=notes,
        )
        link_id = str(remote.get("id") or "").strip()
        link_url = str(remote.get("short_url") or "").strip()
        if not link_id or not link_url.startswith("https://"):
            raise RazorpayError("Payment gateway did not return a usable secure payment link.")
        updates = {
            "payment_link_id": link_id,
            "payment_link_url": link_url,
            "payment_link_remote_status": str(remote.get("status") or "created"),
            "payment_link_error_code": None,
            "payment_link_error_description": None,
        }
    except RazorpayError as exc:
        logger.warning("Could not backfill companion Payment Link for %s: %s", reference, exc)
        updates = {
            "payment_link_error_code": exc.gateway_code or type(exc).__name__,
            "payment_link_error_description": exc.gateway_description or str(exc)[:240],
        }
        if guarded:
            updates["payment_link_setup"] = "uncertain" if exc.status_code is None else "failed"
    if guarded:
        selector = {"_id": reference, "payment_link_setup": "creating"}
        if updates.get("payment_link_id"):
            # Keep an unpublished receipt even if the QR finished during this POST.
            await razorpay_payments_col().update_one(selector, {"$set": {
                "payment_link_candidate_id": updates["payment_link_id"]}})
            selector.update(status="pending", gateway_verified_at=None,
                            expires_at={"$gt": datetime.now(timezone.utc)})
            updates["payment_link_setup"] = "ready"
        changed = await razorpay_payments_col().update_one(selector, {"$set": updates})
        fresh = await razorpay_payments_col().find_one({"_id": reference}) or payment
        if updates.get("payment_link_id") and (not changed.matched_count or fresh.get("status") != "pending"
                or fresh.get("gateway_verified_at") or _is_locally_expired(fresh, datetime.now(timezone.utc))):
            await _cancel_unpublished_link(reference, updates["payment_link_id"])
            fresh = await razorpay_payments_col().find_one({"_id": reference}) or fresh
        return fresh
    await razorpay_payments_col().update_one(
        {"_id": reference, "status": "pending"}, {"$set": updates},
    )
    return {**payment, **updates}


async def _cancel_unpublished_link(reference: str, link_id: str) -> None:
    """Never expose a late optional route after this QR has finished."""
    state = "cancel_pending"
    try:
        await _request("POST", f"/payment_links/{link_id}/cancel")
        state = "cancelled"
    except RazorpayError:
        logger.warning("Could not close unpublished Razorpay link for %s", reference)
    await razorpay_payments_col().update_one({"_id": reference, "payment_link_candidate_id": link_id},
        {"$set": {"payment_link_setup": state}, "$unset": {"payment_link_url": ""}})


def _safe_int(value) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0


def _is_locally_expired(payment: dict, now: datetime) -> bool:
    """Compare Mongo datetimes safely; Motor normally returns them naive."""
    expires_at = payment.get("expires_at")
    if not isinstance(expires_at, datetime):
        # The trusted Razorpay entity remains authoritative when a legacy
        # record has no usable local expiry. Do not crash or falsely expire it.
        return False
    expires_at = ensure_utc(expires_at)
    return bool(expires_at and expires_at <= now)


async def _refresh_qr(payment: dict, now: datetime) -> tuple[dict, bool, bool]:
    """Verify the unchanged direct QR and its optional hosted-link sibling."""
    qr_id = payment["link_id"]
    remote = await _request("GET", f"/payments/qr_codes/{qr_id}")
    expected = int(payment["amount_paise"])
    received = _safe_int(remote.get("payments_amount_received"))
    remote_status = str(remote.get("status") or "unknown")
    close_reason = str(remote.get("close_reason") or "")
    captured = None

    # Razorpay counts only captured payments in payments_amount_received. Fetch
    # the payment entity as well so the durable record contains the real pay_*
    # id and independently proves the exact amount/currency/method.
    if received >= expected:
        collection = await _request(
            "GET", f"/payments/qr_codes/{qr_id}/payments", params={"count": 10},
        )
        items = collection.get("items")
        if not isinstance(items, list):
            raise RazorpayError("Payment gateway returned an invalid QR payment response.")
        captured = next((item for item in items if (
            isinstance(item, dict)
            and _safe_int(item.get("amount")) == expected
            and str(item.get("currency") or "").upper() == "INR"
            and str(item.get("method") or "").lower() == "upi"
            and (item.get("captured") is True or str(item.get("status") or "") == "captured")
            and str(item.get("id") or "").startswith("pay_")
        )), None)

    is_paid = captured is not None
    paid_close = close_reason == "paid"
    qr_expired = not is_paid and (
        (remote_status == "closed" and not paid_close)
        or (_is_locally_expired(payment, now) and not paid_close)
    )
    updates = {
        "remote_status": remote_status,
        "qr_close_reason": close_reason or None,
        "amount_paid_paise": received,
        "checked_at": now,
    }
    if captured:
        updates.update({
            "gateway_verified_at": now,
            "gateway_payment_id": captured["id"],
            "gateway_payment_status": str(captured.get("status") or "captured"),
            "gateway_fee_paise": _safe_int(captured.get("fee")),
            "gateway_tax_paise": _safe_int(captured.get("tax")),
            "paid_via": "direct_qr",
        })
        await _deactivate_alternate_checkout(payment, paid_via="direct_qr", now=now, updates=updates)
        return updates, True, False

    companion_id = str(payment.get("payment_link_id") or "").strip()
    if not companion_id:
        # The first QR check may overlap optional-link preparation. A missing
        # link in that old snapshot is not evidence that no live route exists.
        fresh = await razorpay_payments_col().find_one({"_id": payment["_id"]})
        if fresh and fresh.get("link_id") == qr_id and fresh.get("amount_paise") == expected:
            if fresh.get("gateway_verified_at"):
                # refresh_payment's CAS below preserves the concurrent proof.
                return updates, False, False
            companion_id = str(fresh.get("payment_link_id") or "").strip()
            if companion_id:
                payment["payment_link_id"] = companion_id
        if not companion_id:
            return updates, False, qr_expired

    link = await _request("GET", f"/payment_links/{companion_id}")
    link_status = str(link.get("status") or "unknown")
    link_amount_paid = _safe_int(link.get("amount_paid"))
    link_paid = link_status == "paid" and link_amount_paid == expected
    link_expired = link_status in {"cancelled", "expired"} or _is_locally_expired(payment, now)
    updates.update({
        "payment_link_remote_status": link_status,
        "payment_link_amount_paid_paise": link_amount_paid,
    })
    if link_paid:
        payment_id = _payment_link_payment_id(link, expected)
        updates.update({
            "gateway_verified_at": now,
            "gateway_payment_id": payment_id or companion_id,
            "gateway_payment_status": "captured",
            "paid_via": "payment_link",
        })
        await _deactivate_alternate_checkout(payment, paid_via="payment_link", now=now, updates=updates)
    return updates, link_paid, bool(not link_paid and qr_expired and link_expired)


def _payment_link_payment_id(remote: dict, expected: int) -> str | None:
    """Extract a captured pay_* ID when Razorpay includes link payment data."""
    payments = remote.get("payments")
    if not isinstance(payments, list):
        return None
    for item in payments:
        if not isinstance(item, dict):
            continue
        payment_id = str(item.get("payment_id") or item.get("id") or "")
        status = str(item.get("status") or "").lower()
        amount = _safe_int(item.get("amount"))
        if payment_id.startswith("pay_") and status in {"captured", "paid"} and amount == expected:
            return payment_id
    return None


async def _deactivate_alternate_checkout(payment: dict, *, paid_via: str,
                                         now: datetime, updates: dict) -> None:
    """Best-effort close the unused route after one route is verified paid."""
    try:
        if paid_via == "direct_qr" and payment.get("payment_link_id"):
            await _request("POST", f"/payment_links/{payment['payment_link_id']}/cancel")
        elif paid_via == "payment_link" and payment.get("link_id"):
            await _request("POST", f"/payments/qr_codes/{payment['link_id']}/close")
        else:
            return
        updates["alternate_checkout_closed_at"] = now
    except RazorpayError:
        # The payment itself is already proven. An already-paid/closed sibling
        # may reject cancellation, which must never undo successful delivery.
        logger.warning(
            "Could not close alternate Razorpay route for %s",
            payment.get("_id"), exc_info=True,
        )


async def _refresh_legacy_link(payment: dict, now: datetime) -> tuple[dict, bool, bool]:
    """Keep pre-direct-QR Payment Links safely verifiable until they expire."""
    remote = await _request("GET", f"/payment_links/{payment['link_id']}")
    remote_status = str(remote.get("status") or "unknown")
    amount_paid = _safe_int(remote.get("amount_paid"))
    is_paid = remote_status == "paid" and amount_paid == int(payment["amount_paise"])
    updates = {
        "remote_status": remote_status,
        "amount_paid_paise": amount_paid,
        "checked_at": now,
    }
    if is_paid:
        updates.update({
            "gateway_verified_at": now,
            "gateway_payment_id": _payment_link_payment_id(remote, int(payment["amount_paise"])) or payment["link_id"],
            "gateway_payment_status": "captured",
            "paid_via": "payment_link",
        })
    is_expired = not is_paid and (
        remote_status in {"cancelled", "expired"} or _is_locally_expired(payment, now)
    )
    return updates, is_paid, is_expired


async def refresh_payment(payment: dict) -> tuple[dict, bool]:
    """Fetch trusted gateway state and return (fresh local record, is_paid)."""
    col = razorpay_payments_col()
    # Work from persisted state, not a button/watcher snapshot from before the
    # optional route or another verifier completed. Never refresh terminal or
    # already-verified receipts back into an unpaid observation.
    payment = await col.find_one({"_id": payment["_id"]}) or dict(payment)
    if payment.get("gateway_verified_at") or payment.get("status") != "pending":
        return payment, bool(payment.get("gateway_verified_at"))
    now = datetime.now(timezone.utc)
    if payment.get("gateway_type") == "qr_code":
        updates, is_paid, is_expired = await _refresh_qr(payment, now)
    else:
        updates, is_paid, is_expired = await _refresh_legacy_link(payment, now)

    if is_expired:
        updates["status"] = "expired"
    else:
        # Keep a verified-but-not-yet-fulfilled payment pollable. If the worker
        # restarts between verification and completion, the next pass retries
        # the exactly-once fulfillment instead of stranding the payment.
        updates["next_check_at"] = now + timedelta(seconds=15)
    unset_fields = {
        "last_poll_error": "",
        "last_poll_error_at": "",
        "last_poll_error_type": "",
        "poll_failure_count": "",
    }
    if is_expired:
        unset_fields["next_check_at"] = ""
    selector = {"_id": payment["_id"], "gateway_verified_at": None,
                "link_id": payment["link_id"], "amount_paise": payment["amount_paise"]}
    if not is_paid:
        # A link can attach even after the fresh read in _refresh_qr. Only
        # expire/update the exact set of routes that was actually checked.
        selector["status"] = "pending"
        selector["payment_link_id"] = payment.get("payment_link_id")
    # Exact captured evidence must survive a concurrent expiry/review transition.
    # These paid updates never change status: a terminal receipt is not reopened
    # or automatically credited, and an existing verified proof is never erased.
    await col.update_one(
        selector,
        {
            "$set": updates,
            "$unset": unset_fields,
        },
    )
    fresh = await col.find_one({"_id": payment["_id"]})
    fallback = {**payment, **updates}
    if is_expired:
        fallback.pop("next_check_at", None)
    return (fresh, bool(fresh.get("gateway_verified_at"))) if fresh else (fallback, is_paid)


def _qr_png(content: str, filename: str) -> BytesIO:
    import qrcode

    qr = qrcode.QRCode(version=None, box_size=8, border=4)
    qr.add_data(content)
    qr.make(fit=True)
    image = qr.make_image(fill_color="black", back_color="white")
    output = BytesIO()
    output.name = filename
    image.save(output, format="PNG")
    output.seek(0)
    return output


def payment_qr_media(payment: dict) -> BytesIO | str:
    """Return the direct payable QR image, with legacy-link compatibility."""
    if payment.get("gateway_type") == "qr_code":
        content = str(payment.get("qr_image_content") or "").strip()
        if content.startswith("upi://"):
            return _qr_png(content, "razorpay-upi-qr.png")
        image_url = str(payment.get("qr_image_url") or "").strip()
        if image_url.startswith("https://"):
            return image_url
        raise RazorpayError("Direct UPI QR image is unavailable.")

    short_url = str(payment.get("short_url") or "").strip()
    if not short_url.startswith("https://"):
        raise RazorpayError("Legacy payment link is unavailable.")
    return _qr_png(short_url, "razorpay-payment-link.png")
