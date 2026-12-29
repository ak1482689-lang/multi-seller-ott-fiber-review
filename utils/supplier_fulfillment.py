"""Durable supplier purchases, with no replay after an ambiguous POST.

Mongo makes our claims idempotent; it cannot make a third-party purchase
idempotent. Once ``submitting`` is durable, a timeout/restart therefore needs
an exact supplier order lookup or owner review, never another purchase.
"""
from __future__ import annotations

import copy
import hashlib
import json
import logging
import re
import uuid
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from database.connection import orders_col, supplier_jobs_col, supplier_locks_col

logger = logging.getLogger(__name__)

LEASE_SECONDS = 300
SNAPSHOT_MAX_AGE_SECONDS = 900
SAFE_PURCHASE_STATES = (None, "not_started", "preflight", "failed_before_purchase", "failed_known")
RECOVERABLE_STATES = ("queued", "retry_preflight", "preflight", "safe_failed", "submitting", "purchased", "delivering", "failed", "refunding", "uncertain")
MAX_ROUTE_CANDIDATES = 50
MAX_ATTEMPTS_PER_RUN = 3
MAX_QUANTITY = 2**31 - 1
KNOWN_NO_CHARGE_CODES = frozenset({
    "invalid_api_key", "revoked_api_key", "insufficient_balance",
    "insufficient_stock", "product_unavailable", "invalid_product",
    "invalid_quantity", "invalid_service", "service_unavailable",
    "supplier_profile_currency_mismatch",
})
TRANSIENT_GET_CODES = frozenset({
    "network_error", "transport_error", "timeout", "rate_limited",
    "provider_unavailable", "unavailable", "http_error", "request_failed",
    "supplier_network_error", "rate_limit", "rate_limit_exceeded",
})
RESTORE_REVIEW_CODE = "backup_restore_requires_supplier_review"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _utc(value) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _money(value, *, positive: bool = True) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("invalid_money") from exc
    if not result.is_finite() or result < 0 or (positive and result <= 0):
        raise ValueError("invalid_money")
    return result


def _inr(value: Decimal) -> float:
    return float(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _field(value, name: str, default=None):
    return value.get(name, default) if isinstance(value, dict) else getattr(value, name, default)


def _quantity(order: dict) -> int:
    value = order.get("quantity", 1)
    if isinstance(value, bool):
        raise TypeError("invalid_quantity")
    quantity = int(value)
    if str(value) != str(quantity) or not 1 <= quantity <= MAX_QUANTITY:
        raise ValueError("invalid_quantity")
    return quantity


def _purchase_reference(job: dict) -> str:
    identity = str(job.get("attempt_id") or (str(job["_id"]) + ":0"))
    return hashlib.sha256(("ott-supplier:" + identity).encode()).hexdigest()


def _cost_rate(source: dict) -> Decimal:
    """Use the rate matching the source denomination; never reuse USD for VND."""
    currency = str(source.get("currency") or "").upper()
    if currency == "INR":
        return Decimal(1)
    if currency in {"USD", "USDT"}:
        return _money(source.get("usd_inr_rate"))
    if currency == "VND":
        return _money(source.get("vnd_inr_rate"))
    raise ValueError("invalid_currency")


def validate_snapshot(snapshot: dict, now: datetime | None = None) -> dict:
    """Validate only the frozen safe metadata; secrets stay in the profile."""
    now = now or _now()
    if not isinstance(snapshot, dict) or not snapshot.get("supplier_id") or not snapshot.get("product_id"):
        raise ValueError("missing_supplier_snapshot")
    if snapshot.get("enabled") is not True:
        raise ValueError("product_disabled")
    if "stock" in snapshot and (type(snapshot["stock"]) is not int or not 0 <= snapshot["stock"] <= MAX_QUANTITY):
        raise ValueError("invalid_quantity")
    if "profile_revision" in snapshot and (type(snapshot["profile_revision"]) is not int or snapshot["profile_revision"] < 0):
        raise ValueError("supplier_configuration_changed")
    if "credential_revision" in snapshot:
        identity = snapshot["credential_revision"]
        if isinstance(identity, bool) or not isinstance(identity, int) or identity < 0:
            raise ValueError("supplier_configuration_changed")
    currency = str(snapshot.get("currency") or "").upper()
    if currency not in {"INR", "USD", "USDT", "VND"}:
        raise ValueError("invalid_currency")
    rate = _cost_rate(snapshot)
    source = _money(snapshot.get("source_price"))
    unit_cost = _money(snapshot.get("unit_cost_inr"))
    if abs(source * rate - unit_cost) > Decimal("0.011"):
        raise ValueError("inconsistent_cost_snapshot")
    checked_at = _utc(snapshot.get("checked_at"))
    if checked_at is None or checked_at > now + timedelta(seconds=60) or now - checked_at > timedelta(seconds=SNAPSHOT_MAX_AGE_SECONDS):
        raise ValueError("supplier_quote_expired")
    return {**snapshot, "currency": currency}


def supplier_payment_safe(order: dict) -> bool:
    """Preserve the existing verified-payment rule for reviewed UPI orders."""
    return order.get("payment_method") != "upi" or bool(order.get("paid_at") or order.get("payment_verified_by_admin_id"))


def _restore_review_required(order: dict | None, job: dict | None = None) -> bool:
    return bool((order or {}).get("supplier_restore_review_required")
                or (job or {}).get("restore_review_required"))


def _matching_terminal_history(order: dict | None, job: dict | None) -> bool:
    """Restore flags are historical evidence, not permission to reopen history."""
    if not order or not job or order.get("status") != job.get("state"):
        return False
    if order["status"] == "completed":
        return order.get("supplier_job_id") == job.get("_id")
    return order["status"] in {"refunded", "cancelled", "rejected"}


async def _hold_restored_order(order: dict | None, job: dict | None = None, *, leased: bool = False) -> None:
    """Durably quarantine restore inconsistencies without consuming paid evidence."""
    now = _now()
    if order and order.get("status") in {"pending", "processing", "refund_processing"}:
        fields = {"supplier_restore_review_required": True,
                  "supplier_restore_review_at": order.get("supplier_restore_review_at") or now,
                  "supplier_restore_previous_status": order.get("supplier_restore_previous_status", order["status"]),
                  "supplier_restore_previous_purchase_state": order.get("supplier_restore_previous_purchase_state", order.get("supplier_purchase_state")),
                  "supplier_purchase_state": "manual_review", "supplier_error_code": RESTORE_REVIEW_CODE}
        if order["status"] == "pending":
            fields.update(status="processing", fulfillment_mode="supplier")
        await orders_col().update_one({"_id": order["_id"], "status": order["status"]}, {"$set": fields})
        order.update(fields)
    if not job:
        return
    fields = {"state": "manual_review", "error_code": RESTORE_REVIEW_CODE,
              "manual_action_required": True, "restore_review_required": True,
              "restore_review_at": job.get("restore_review_at") or now,
              "restore_previous_state": job.get("restore_previous_state", job.get("state")),
              "restore_previous_error_code": job.get("restore_previous_error_code", job.get("error_code"))}
    if leased:
        if not await _owned_update(job, fields, unset=("next_attempt_at",)):
            return
        # A restored cache is ancillary local bookkeeping, not permission to
        # look up, purchase, deliver or refund. Attempt at most once until an
        # explicit owner verification; a bad cache must not sweep forever.
        if (job.get("cache_sync_pending") and not job.get("restore_cache_sync_attempted_at")
                and await _owned_update(job, {"restore_cache_sync_attempted_at": now})):
            await _sync_purchase_cache(job)
            await _owned_update(job, {}, unset=("next_attempt_at",))
    else:
        await supplier_jobs_col().update_one(
            {"_id": job["_id"], "$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
            {"$set": {**fields, "updated_at": now}, "$unset": {"next_attempt_at": ""}},
        )


def _frozen_route(snapshot: dict, order: dict) -> dict:
    """Freeze only owner-approved candidates already attached before payment."""
    candidates = snapshot.get("route_candidates")
    if candidates is None:
        return {}
    if not isinstance(candidates, list) or not 1 <= len(candidates) <= MAX_ROUTE_CANDIDATES:
        raise ValueError("invalid_supplier_route")
    if (snapshot.get("route_service_id") != order.get("service_id")
            or snapshot.get("route_plan_id") != order.get("plan_id")
            or not isinstance(snapshot.get("route_revision"), int)
            or isinstance(snapshot.get("route_revision"), bool)
            or snapshot["route_revision"] < 1):
        raise ValueError("invalid_supplier_route")
    _money(snapshot.get("route_max_unit_cost_inr"))
    _money(snapshot.get("route_min_margin_inr"), positive=False)
    identities = set()
    for candidate in candidates:
        validate_snapshot(candidate)
        if candidate.get("route_candidates") is not None:
            raise ValueError("invalid_supplier_route")
        identity = (str(candidate["supplier_id"]), str(candidate["product_id"]))
        if identity in identities:
            raise ValueError("invalid_supplier_route")
        identities.add(identity)
    if any(candidates[0].get(field) != snapshot.get(field)
           for field in ("supplier_id", "product_id", "profile_revision", "credential_revision", "currency")):
        raise ValueError("invalid_supplier_route")
    return {"route_context": copy.deepcopy(snapshot), "route_candidates": copy.deepcopy(candidates),
            "route_index": 0, "attempt_id": str(order["_id"]) + ":0", "attempt_history": []}


async def queue_supplier_order(order: dict, plan: dict, context) -> str:
    """Claim one paid OTT order and durably queue its immutable supplier choice."""
    order_id = str(order["_id"])
    current = await orders_col().find_one({"_id": order_id})
    if not current or current.get("status") not in {"pending", "processing"}:
        return "already_claimed"
    existing_job = await supplier_jobs_col().find_one({"_id": order_id})
    if _restore_review_required(current, existing_job):
        await _hold_restored_order(current, existing_job)
        return "manual_review"
    if not supplier_payment_safe(current):
        return "payment_unverified"
    now = _now()
    snapshot = current.get("supplier_snapshot")
    # Never rebuild the snapshot from a plan which may have been remapped
    # after this buyer paid. Missing snapshots require owner investigation.
    if not isinstance(snapshot, dict):
        await orders_col().update_one(
            {"_id": order_id, "status": current["status"]},
            {"$set": {"supplier_purchase_state": "manual_review", "supplier_error_code": "missing_supplier_snapshot"}},
        )
        return "manual_review"
    try:
        route = _frozen_route(snapshot, current)
    except (ValueError, TypeError, KeyError):
        await orders_col().update_one({"_id": order_id, "status": current["status"]},
            {"$set": {"supplier_purchase_state": "manual_review", "supplier_error_code": "invalid_supplier_route"}})
        return "manual_review"
    if current.get("status") == "pending":
        claim_filter = {"_id": order_id, "status": "pending", "supplier_snapshot": snapshot,
                        "supplier_restore_review_required": {"$ne": True}}
        if current.get("payment_method") == "upi":
            claim_filter["$or"] = [{"paid_at": {"$type": "date"}}, {"payment_verified_by_admin_id": {"$type": "number"}}]
        current = await orders_col().find_one_and_update(
            claim_filter,
            {"$set": {"status": "processing", "fulfillment_mode": "supplier",
                      "fulfillment_duration": current.get("fulfillment_duration") or plan.get("duration") or "Permanent",
                      "fulfillment_started_at": now, "supplier_purchase_state": "not_started",
                      "supplier_job_id": order_id}},
            return_document=ReturnDocument.AFTER,
        )
        if current is None:
            current = await orders_col().find_one({"_id": order_id})
            if _restore_review_required(current):
                await _hold_restored_order(current)
                return "manual_review"
            if not current or current.get("status") != "processing" or current.get("fulfillment_mode") != "supplier":
                return "already_claimed"
    elif current.get("fulfillment_mode") != "supplier":
        return "already_claimed"
    try:
        await supplier_jobs_col().update_one(
            {"_id": order_id},
            {"$setOnInsert": {"_id": order_id, "order_id": order_id,
                              "supplier_id": str(snapshot.get("supplier_id") or ""),
                              "product_id": str(snapshot.get("product_id") or ""),
                              "snapshot": copy.deepcopy(route["route_candidates"][0]) if route else snapshot,
                              "quantity": current.get("quantity", 1), "attempt_id": order_id + ":0", **route,
                              "paid_amount_inr": current.get("final_price", 0),
                              "duration": current.get("fulfillment_duration") or plan.get("duration") or "Permanent",
                              "state": "queued", "preflight_attempts": 0,
                              "created_at": now, "updated_at": now}},
            upsert=True,
        )
    except DuplicateKeyError:
        pass
    return await _process_supplier_job(order_id, context)


def _claim_filter(order_id: str, now: datetime) -> dict:
    return {"_id": order_id, "$and": [_recoverable_state_filter(),
        {"$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
        {"$or": [{"next_attempt_at": None}, {"next_attempt_at": {"$lte": now}}]},
    ]}


def _recoverable_state_filter() -> dict:
    # A cache update is secondary to delivery. It can finish after the order
    # completed, but must never reopen the upstream purchase route.
    return {"$and": [
        {"$or": [{"state": {"$in": list(RECOVERABLE_STATES)}},
                 {"state": {"$in": ["completed", "manual_review"]}, "cache_sync_pending": True}]},
        {"$or": [{"restore_review_required": {"$ne": True}},
                 {"state": "completed", "cache_sync_pending": True},
                 {"cache_sync_pending": True, "restore_cache_sync_attempted_at": None}]},
    ]}


def _credential_identity_matches(profile: dict, snapshot: dict) -> bool:
    if "credential_revision" in snapshot:
        revision = snapshot["credential_revision"]
        current = profile.get("credential_revision", 0)
        return (isinstance(revision, int) and not isinstance(revision, bool) and revision >= 0
                and isinstance(current, int) and not isinstance(current, bool)
                and current == revision)
    # Older orders have only this conservative identity fence. A settings
    # edit can block recovery, but can never authorize a different wallet.
    return profile.get("profile_revision", profile.get("revision", 0)) == snapshot.get("profile_revision", 0)


async def _owned_update(job: dict, fields: dict, *, state: str | None = None, unset: tuple[str, ...] = ()) -> bool:
    selector = {"_id": job["_id"], "lease_token": job["lease_token"], "lease_until": {"$gt": _now()}}
    if state:
        selector["state"] = state
    patch = {"$set": {**fields, "updated_at": _now()}}
    if unset:
        patch["$unset"] = {key: "" for key in unset}
    result = await supplier_jobs_col().update_one(selector, patch)
    if result.matched_count:
        job.update(fields)
        for key in unset:
            job.pop(key, None)
    return bool(result.matched_count)


async def _purchase_lock(supplier_id: str, token: str) -> bool:
    now = _now()
    try:
        lock = await supplier_locks_col().find_one_and_update(
            {"_id": "purchase:" + supplier_id, "$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
            {"$set": {"lease_token": token, "lease_until": now + timedelta(seconds=LEASE_SECONDS)}},
            upsert=True, return_document=ReturnDocument.AFTER,
        )
    except DuplicateKeyError:
        return False
    return bool(lock and lock.get("lease_token") == token)


async def _release_purchase_lock(supplier_id: str, token: str) -> None:
    await supplier_locks_col().update_one(
        {"_id": "purchase:" + supplier_id, "lease_token": token},
        {"$unset": {"lease_token": "", "lease_until": ""}},
    )


def _purchase_lock_identity(profile: dict | None, supplier_id: str) -> str:
    """Profiles sharing one API wallet share the same opaque purchase fence."""
    if profile and (profile.get("key_configured") or profile.get("api_key_ciphertext")):
        from utils.suppliers import decrypt_supplier_secret

        ciphertext = profile.get("api_key_ciphertext")
        if not ciphertext:
            raise ValueError("supplier_configuration_changed")
        try:
            key = decrypt_supplier_secret(ciphertext)
        except Exception:  # noqa: BLE001 - credential decoding failures must fail closed without secrets.
            raise ValueError("supplier_configuration_changed") from None
        if not isinstance(key, str) or not key.strip():
            raise ValueError("supplier_configuration_changed")
        identity = str(profile.get("provider_kind") or "") + "\x00" + key
        return "wallet:" + hashlib.sha256(identity.encode()).hexdigest()
    # Legacy internal records/test providers without connected credentials.
    # A real enabled profile cannot connect without key_configured.
    return supplier_id


async def _candidate_allowed(job: dict, snapshot: dict) -> bool:
    if not job.get("route_context"):
        return True
    from utils.supplier_routing import candidate_allowed

    return await candidate_allowed(snapshot, job["route_context"])


def _privacy_context(profile: dict) -> str:
    """Keep the original privacy checks available after profile edits/removal."""
    from utils.suppliers import encrypt_supplier_secret

    # The context itself is encrypted, and the API credential stays encrypted
    # inside it. Neither value is included in owner reports or audit payloads.
    return encrypt_supplier_secret(json.dumps({
        "version": 1, "name": profile.get("name") or "",
        "aliases": profile.get("aliases") or [],
        "key_configured": bool(profile.get("key_configured") or profile.get("api_key_ciphertext")),
        "api_key_ciphertext": profile.get("api_key_ciphertext"),
    }, ensure_ascii=False))


def _approved_unit_cost(job: dict) -> Decimal:
    context = job.get("route_context") or {}
    return _money(context.get("route_max_unit_cost_inr", job["snapshot"]["unit_cost_inr"]))


def _route_margin_safe(job: dict, order: dict, unit_cost: Decimal) -> bool:
    context = job.get("route_context") or {}
    minimum = _money(context.get("route_min_margin_inr", "0"), positive=False)
    quantity = _quantity(order)
    total_cost = (unit_cost * quantity).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return (_money(order.get("final_price"), positive=False) - total_cost) / quantity >= minimum


async def _attempt_event(job: dict, outcome: str, code: str | None = None) -> bool:
    if not job.get("route_context"):
        return True
    events = list(job.get("attempt_history") or [])
    identity = job.get("attempt_id")
    if events and events[-1].get("attempt_id") == identity and events[-1].get("outcome") == outcome and events[-1].get("code") == code:
        return True
    event = {"attempt_id": identity, "index": job.get("route_index", 0), "supplier_id": job["supplier_id"],
             "product_id": job["product_id"], "outcome": outcome, "at": _now()}
    if code:
        event["code"] = code
    if job.get("supplier_order_id"):
        event["supplier_order_id"] = job["supplier_order_id"]
    return await _owned_update(job, {"attempt_history": [*events, event]})


def _has_purchase_evidence(job: dict, order: dict) -> bool:
    """A returned order/delivery conflicts with an automatic no-charge claim."""
    return bool(job.get("supplier_order_id") or order.get("supplier_order_id")
                or job.get("keys_ciphertext") or job.get("purchased_at"))


async def _resume_route_after_failure(job: dict, order: dict, context) -> str:
    """Only durable pre-POST/no-charge proof can advance the serial attempt."""
    candidates = job.get("route_candidates") or []
    index = int(job.get("route_index", 0))
    expected = str(job.get("attempt_id") or "")
    known_post_failure = job.get("failure_purchase_state") == "failed_known"
    if (_has_purchase_evidence(job, order)
            or job.get("failure_purchase_state") not in {"failed_known", "failed_before_purchase"}
            or (known_post_failure and job.get("error_code") not in KNOWN_NO_CHARGE_CODES)):
        await _mark_uncertain(job, "purchase_result_unknown")
        return "manual_review"
    if not await _attempt_event(job, "no_charge" if known_post_failure else "preflight_rejected", job.get("error_code")):
        return "already_claimed"
    permitted = ["submitting", "failed_known"] if known_post_failure else list(SAFE_PURCHASE_STATES)
    if index + 1 >= len(candidates):
        changed = await orders_col().update_one({"_id": order["_id"], "status": "processing",
            "supplier_purchase_state": {"$in": permitted}, "$or": [
                {"supplier_attempt_id": expected}, {"supplier_attempt_id": None} if not known_post_failure else {"supplier_attempt_id": expected}]},
            {"$set": {"supplier_purchase_state": job["failure_purchase_state"], "supplier_error_code": job.get("error_code")}})
        if not changed.matched_count:
            return "already_claimed"
        await _owned_update(job, {"state": "failed"})
        return await _refund_known_failure(job, order, context)
    next_snapshot = copy.deepcopy(candidates[index + 1])
    next_id = str(job["order_id"]) + ":" + str(index + 1)
    changed = await orders_col().update_one({"_id": order["_id"], "status": "processing",
        "supplier_purchase_state": {"$in": permitted}, "$or": [
            {"supplier_attempt_id": expected}, {"supplier_attempt_id": None} if not known_post_failure else {"supplier_attempt_id": expected}]},
        {"$set": {"supplier_purchase_state": "not_started", "supplier_attempt_id": next_id,
                  "supplier_selected_snapshot": next_snapshot},
         "$unset": {"supplier_order_id": "", "supplier_submitted_at": ""}})
    if not changed.matched_count:
        # Restart after order CAS but before job CAS is the one permitted
        # already-advanced shape; never erase an ambiguous/new submitted state.
        advanced = await orders_col().find_one({"_id": order["_id"], "status": "processing",
            "supplier_purchase_state": "not_started", "supplier_attempt_id": next_id,
            "supplier_selected_snapshot": next_snapshot})
        if not advanced:
            return "already_claimed"
    if not await _owned_update(job, {"state": "queued", "supplier_id": str(next_snapshot["supplier_id"]),
        "product_id": str(next_snapshot["product_id"]), "snapshot": next_snapshot,
        "route_index": index + 1, "attempt_id": next_id, "preflight_attempts": 0}, state="safe_failed",
        unset=("supplier_order_id", "submission_started_at", "error_code", "failure_purchase_state", "next_attempt_at", "privacy_context_ciphertext")):
        return "already_claimed"
    await _audit(job, "route_advanced", {"state": "queued"})
    return "route_advanced"


async def _process_supplier_job(order_id: str, context) -> str:
    now = _now()
    token = uuid.uuid4().hex
    job = await supplier_jobs_col().find_one_and_update(
        _claim_filter(order_id, now),
        {"$set": {"lease_token": token, "lease_until": now + timedelta(seconds=LEASE_SECONDS), "updated_at": now}},
        return_document=ReturnDocument.AFTER,
    )
    if not job:
        return "already_claimed"
    gate_identity = None
    try:
        order = await orders_col().find_one({"_id": order_id})
        if _restore_review_required(order, job) and not _matching_terminal_history(order, job):
            await _hold_restored_order(order, job, leased=True)
            return "manual_review"
        if not order:
            await _owned_update(job, {"state": "manual_review", "error_code": "order_missing"})
            return "manual_review"
        if order.get("status") == "completed" and order.get("supplier_job_id") == order_id:
            await _sync_purchase_cache(job)
            await _owned_update(job, {"state": "completed", "completed_at": job.get("completed_at") or order.get("completed_at") or _now()}, unset=("keys_ciphertext", "privacy_context_ciphertext"))
            return "completed"
        if job["state"] == "manual_review" and job.get("cache_sync_pending"):
            await _sync_purchase_cache(job)
            return "manual_review"
        if order.get("status") == "refunded":
            if job.get("state") in {"failed", "refunding"}:
                return await _refund_known_failure(job, order, context)
            await _owned_update(job, {"state": "refunded"}, unset=("keys_ciphertext", "privacy_context_ciphertext"))
            return "refunded"
        if order.get("status") == "refund_processing":
            return "retry_pending"
        if order.get("status") != "processing":
            await _owned_update(job, {"state": "cancelled" if job["state"] in {"queued", "retry_preflight", "preflight", "safe_failed", "failed", "refunding"} else "manual_review", "error_code": "order_not_processing"})
            return "already_claimed"
        if job["state"] in {"purchased", "delivering"}:
            return await _deliver(job, order, context)
        if job["state"] in {"failed", "refunding"}:
            return await _refund_known_failure(job, order, context)
        # The order-level fence covers a restart in the tiny interval between
        # our two Mongo writes. Either marker is enough to forbid POST replay.
        if job["state"] != "safe_failed" and (job["state"] in {"submitting", "uncertain"} or order.get("supplier_purchase_state") in {"submitting", "uncertain", "manual_review"}):
            await _mark_uncertain(job, "purchase_result_unknown")
            return await _reconcile_exact_order(job, order, context)
        for _ in range(MAX_ATTEMPTS_PER_RUN):
            order = await orders_col().find_one({"_id": order_id})
            if _restore_review_required(order, job):
                await _hold_restored_order(order, job, leased=True)
                return "manual_review"
            if not order or order.get("status") != "processing":
                return "already_claimed"
            if job["state"] == "safe_failed":
                advanced = await _resume_route_after_failure(job, order, context)
                if advanced != "route_advanced":
                    return advanced
                order = await orders_col().find_one({"_id": order_id})
            from utils.suppliers import get_supplier

            profile = await get_supplier(job["supplier_id"])
            try:
                identity = _purchase_lock_identity(profile, job["supplier_id"])
            except ValueError:
                result = await _fail_before_delivery(job, order, context, "supplier_configuration_changed")
            else:
                if not await _purchase_lock(identity, token):
                    await _owned_update(job, {"state": "queued", "next_attempt_at": _now() + timedelta(seconds=5)})
                    return "retry_pending"
                gate_identity = identity
                job["purchase_lock_identity"] = identity
                try:
                    result = await _purchase(job, order, context)
                finally:
                    await _release_purchase_lock(identity, token)
                    gate_identity = None
            if result != "route_advanced":
                return result
        # Bound work per scheduler run; the durable next candidate is kept.
        await _owned_update(job, {"state": "queued", "next_attempt_at": _now()})
        return "retry_pending"
    finally:
        if job.get("state") in {"uncertain", "manual_review"}:
            await _notify_attention(job, context)
        if gate_identity:
            await _release_purchase_lock(gate_identity, token)
        await supplier_jobs_col().update_one(
            {"_id": order_id, "lease_token": token},
            {"$unset": {"lease_token": "", "lease_until": ""}},
        )


async def _purchase(job: dict, order: dict, context) -> str:
    from utils.suppliers import get_supplier, supplier_client

    submitted = False
    if not await _owned_update(job, {"state": "preflight", "preflight_attempts": int(job.get("preflight_attempts", 0)) + 1}):
        return "already_claimed"
    try:
        snapshot = validate_snapshot(job.get("snapshot"))
        quantity = _quantity(order)
        profile = await get_supplier(job["supplier_id"])
        if not profile or profile.get("enabled") is not True:
            raise ValueError("supplier_disabled")
        if profile.get("trust_status", "approved") != "approved" or not await _candidate_allowed(job, snapshot):
            raise ValueError("supplier_configuration_changed")
        if _purchase_lock_identity(profile, job["supplier_id"]) != job.get("purchase_lock_identity", job["supplier_id"]):
            raise ValueError("supplier_configuration_changed")
        revision = profile.get("profile_revision", profile.get("revision", 0))
        if snapshot.get("profile_revision", 0) != revision:
            raise ValueError("supplier_configuration_changed")
        if not _credential_identity_matches(profile, snapshot):
            raise ValueError("supplier_configuration_changed")
        if str(profile.get("currency") or "").upper() != snapshot["currency"]:
            raise ValueError("supplier_configuration_changed")
        rate = _cost_rate(snapshot)
        if snapshot["currency"] in {"USD", "USDT"} and _money(profile.get("usd_inr_rate")) != rate:
            raise ValueError("supplier_configuration_changed")
        if snapshot["currency"] == "VND" and (
                profile.get("provider_kind") != "khommo" or profile.get("payment_mode") != "VND"
                or _money(profile.get("vnd_inr_rate")) != rate):
            raise ValueError("supplier_configuration_changed")
        async with supplier_client(profile) as client:
            products = await client.products()
            product = next((p for p in products if str(_field(p, "product_id")) == job["product_id"]), None)
            if product is None or str(_field(product, "status", "")).lower() not in {"active", "available", "enabled", "1"}:
                raise ValueError("product_unavailable")
            if snapshot.get("source_variant_digest"):
                from utils.supplier_metadata import source_variant_digest

                if source_variant_digest(_field(product, "name", ""), _field(product, "metadata", {})) != snapshot["source_variant_digest"]:
                    raise ValueError("supplier_configuration_changed")
            stock = _field(product, "stock")
            if isinstance(stock, bool) or not isinstance(stock, int) or stock < quantity:
                raise ValueError("insufficient_stock")
            source_cost = _money(_field(product, "price"))
            unit_cost = source_cost * rate
            if unit_cost.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) > _approved_unit_cost(job):
                raise ValueError("supplier_price_increased")
            if _money(order.get("final_price")) < (unit_cost * quantity).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) or not _route_margin_safe(job, order, unit_cost):
                raise ValueError("selling_price_below_cost")
            balance = _money(await client.balance(), positive=False)
            if balance < source_cost * quantity:
                raise ValueError("insufficient_balance")
            latest_profile = await get_supplier(job["supplier_id"])
            if (not latest_profile or latest_profile.get("enabled") is not True
                    or latest_profile.get("trust_status", "approved") != "approved"
                    or latest_profile.get("profile_revision", latest_profile.get("revision", 0)) != revision
                    or not _credential_identity_matches(latest_profile, snapshot)
                    or _purchase_lock_identity(latest_profile, job["supplier_id"]) != job.get("purchase_lock_identity", job["supplier_id"])
                    or not await _candidate_allowed(job, snapshot)):
                raise ValueError("supplier_configuration_changed")
            attempt_fence = {}
            if job.get("route_context"):
                attempt_fence = {"$or": [{"supplier_attempt_id": job["attempt_id"]}, {"supplier_attempt_id": None}]}
            order_claim = await orders_col().update_one(
                {"_id": order["_id"], "status": "processing", "supplier_restore_review_required": {"$ne": True},
                 "supplier_purchase_state": {"$in": list(SAFE_PURCHASE_STATES)}, **attempt_fence},
                {"$set": {"supplier_purchase_state": "preflight", "supplier_preflight_at": _now(),
                           **({"supplier_attempt_id": job["attempt_id"]} if job.get("route_context") else {})}},
            )
            if not order_claim.matched_count:
                await _owned_update(job, {"state": "cancelled", "error_code": "order_changed_before_purchase"})
                return "already_claimed"
            from utils.supplier_registry import REFERENCE_PROVIDERS
            reference_fields = ({"purchase_reference": _purchase_reference(job)}
                                if getattr(client, "provider_kind", None) in REFERENCE_PROVIDERS else {})
            if not await _owned_update(job, {"state": "submitting", "submission_started_at": _now(),
                                              **reference_fields,
                                              "purchase_unit_cost_source": str(source_cost),
                                              "purchase_unit_cost_inr": str(unit_cost),
                                              "privacy_context_ciphertext": _privacy_context(latest_profile)}, state="preflight", unset=("next_attempt_at",)):
                return "already_claimed"
            claimed = await orders_col().update_one(
                {"_id": order["_id"], "status": "processing", "supplier_purchase_state": {"$in": list(SAFE_PURCHASE_STATES)},
                 "supplier_restore_review_required": {"$ne": True},
                 **({"supplier_attempt_id": job["attempt_id"]} if job.get("route_context") else {})},
                {"$set": {"supplier_purchase_state": "submitting", "supplier_submitted_at": _now()}},
            )
            if not claimed.matched_count:
                await _owned_update(job, {"state": "cancelled", "error_code": "order_changed_before_purchase"})
                return "already_claimed"
            # Both exact fences must still belong to this worker before the
            # sole purchase request; expired locks never authorize new money.
            if not await supplier_jobs_col().find_one({"_id": job["_id"], "state": "submitting", "restore_review_required": {"$ne": True}, "lease_token": job["lease_token"], "lease_until": {"$gt": _now()}}):
                return "manual_review"
            if not await orders_col().find_one({"_id": order["_id"], "status": "processing", "supplier_purchase_state": "submitting",
                                                "supplier_restore_review_required": {"$ne": True}}):
                return "manual_review"
            if not await supplier_locks_col().find_one({"_id": "purchase:" + job.get("purchase_lock_identity", job["supplier_id"]), "lease_token": job["lease_token"], "lease_until": {"$gt": _now()}}):
                await _mark_uncertain(job, "purchase_lock_expired")
                return "manual_review"
            try:
                if not await _attempt_event(job, "submitted"):
                    return "manual_review"
                submitted = True
                if getattr(client, "provider_kind", None) in REFERENCE_PROVIDERS:
                    # Non-routed jobs from older releases have only their durable
                    # job ID. Both identities remain stable across restart/retry.
                    result = await client.purchase(job["product_id"], quantity,
                                                   idempotency_key=reference_fields["purchase_reference"])
                else:
                    result = await client.purchase(job["product_id"], quantity)
            except Exception as exc:  # noqa: BLE001 - every opaque POST error is financially ambiguous.
                code = str(getattr(exc, "code", "purchase_result_unknown"))
                returned_id = getattr(exc, "order_id", None)
                if isinstance(returned_id, str) and returned_id and len(returned_id) <= 160:
                    await _owned_update(job, {"supplier_order_id": returned_id})
                    await orders_col().update_one({"_id": order["_id"], "status": "processing"}, {"$set": {"supplier_order_id": returned_id}})
                if returned_id is None and getattr(exc, "definitive", False) and code in KNOWN_NO_CHARGE_CODES:
                    return await _fail_before_delivery(job, order, context, code, known_post_failure=True)
                await _mark_uncertain(job, "purchase_result_unknown")
                return "manual_review"
            return await _persist_purchase(job, order, result, context)
    except Exception as exc:  # noqa: BLE001 - no remote exception text may reach money decisions or logs.
        # No external request is replayed if a post-submission parse/write
        # failure bubbled out; its exception text can contain delivery data.
        if submitted:
            state = job.get("state")
            if state in {"completed", "refunded"}:
                return state
            if state in {"purchased", "delivering"}:
                return "retry_pending"
            # A durable, allowlisted no-charge proof can be resumed after a
            # secondary persistence failure. It is not an uncertain charge.
            if (state in {"safe_failed", "failed", "refunding", "queued"}
                    and (job.get("failure_purchase_state") == "failed_known"
                         and job.get("error_code") in KNOWN_NO_CHARGE_CODES
                         or state == "queued" and job.get("route_index", 0) > 0)):
                return "retry_pending"
            if state != "manual_review":
                await _mark_uncertain(job, "purchase_result_unknown")
            return "manual_review"
        if job.get("state") in {"submitting", "uncertain"}:
            await _mark_uncertain(job, "purchase_result_unknown")
            return "manual_review"
        code = str(getattr(exc, "code", ""))
        if not job.get("route_context") and (code in TRANSIENT_GET_CODES or getattr(exc, "retryable", False)) and int(job.get("preflight_attempts", 0)) < 3:
            delay = 15 * int(job["preflight_attempts"])
            supplied_delay = getattr(exc, "retry_after_seconds", None)
            if type(supplied_delay) is int and 1 <= supplied_delay <= 86400:
                delay = max(delay, supplied_delay)
            await _owned_update(job, {"state": "retry_preflight", "error_code": "supplier_temporarily_unavailable", "next_attempt_at": _now() + timedelta(seconds=delay)})
            return "retry_pending"
        # ValueError messages here are our own enumerated validation labels,
        # never a remote response body or authentication data.
        if isinstance(exc, ValueError) and str(exc) in {
            "invalid_money", "invalid_quantity", "missing_supplier_snapshot", "product_disabled",
            "invalid_currency", "inconsistent_cost_snapshot", "supplier_quote_expired",
            "supplier_disabled", "supplier_configuration_changed", "product_unavailable",
            "insufficient_stock", "supplier_price_increased", "selling_price_below_cost", "insufficient_balance",
        }:
            code = str(exc)
        return await _fail_before_delivery(job, order, context, code if code in KNOWN_NO_CHARGE_CODES or code in {"supplier_price_increased", "supplier_disabled", "supplier_configuration_changed", "selling_price_below_cost", "supplier_quote_expired", "inconsistent_cost_snapshot", "invalid_currency", "product_disabled", "missing_supplier_snapshot", "invalid_money"} else "supplier_preflight_failed")


async def _mark_uncertain(job: dict, code: str) -> None:
    if not await _owned_update(job, {"state": "uncertain", "error_code": code, "manual_action_required": True, "next_attempt_at": _now() + timedelta(minutes=5)}):
        return
    states = ["submitting", "uncertain", "manual_review"]
    if _has_purchase_evidence(job, {}):
        states += [*SAFE_PURCHASE_STATES, "purchased"]
    await orders_col().update_one(
        {"_id": job["order_id"], "status": "processing", "$or": [
            {"supplier_purchase_state": {"$in": states}},
            {"supplier_order_id": {"$type": "string"}},
        ]},
        {"$set": {"supplier_purchase_state": "uncertain", "supplier_error_code": code}},
    )
    await _audit(job, "purchase_needs_review", {"code": code})
    await _attempt_event(job, "uncertain", code)


async def _audit(job: dict, action: str, details: dict | None = None, *, actor_id: int | None = None) -> None:
    """Audit failures must never alter an already charged purchase result."""
    try:
        from utils.suppliers import audit_supplier

        await audit_supplier(job["supplier_id"], action, actor_id=actor_id, details={"order_id": job["order_id"], **(details or {})})
    except Exception:  # noqa: BLE001 - audit is secondary to a durable purchase.
        logger.warning("Supplier audit deferred for job %s", job["_id"])


async def _notify_attention(job: dict, context) -> None:
    """One owner alert per unresolved purchase, with no remote body/secret."""
    if job.get("attention_notice_sent_at"):
        return
    try:
        from utils.delivery import _notify_admins

        if not await supplier_jobs_col().find_one({"_id": job["_id"], "lease_token": job["lease_token"], "lease_until": {"$gt": _now()}, "attention_notice_sent_at": None}):
            return
        sent = await _notify_admins(
            context,
            "⚠️ Supplier order needs owner review\n\n"
            f"Order: {job['order_id']}\nSupplier: {job['supplier_id']}\n"
            f"Reason: {job.get('error_code', 'purchase_result_unknown')}\n\n"
            "A supplier purchase may have charged the supplier wallet. Automatic purchase retry and refund are stopped until its result is verified.",
        )
        if sent:
            await _owned_update(job, {"attention_notice_sent_at": _now()})
    except Exception:  # noqa: BLE001 - notification failure must never replay a purchase.
        logger.warning("Supplier attention notice deferred for job %s", job["_id"])


async def _fail_before_delivery(job: dict, order: dict, context, code: str, *, known_post_failure: bool = False) -> str:
    if _has_purchase_evidence(job, order):
        await _mark_uncertain(job, "purchase_result_unknown")
        return "manual_review"
    purchase_state = "failed_known" if known_post_failure else "failed_before_purchase"
    if not await _owned_update(job, {"state": "safe_failed" if job.get("route_context") else "failed", "error_code": code, "failure_purchase_state": purchase_state}):
        return "already_claimed"
    if job.get("route_context"):
        await _attempt_event(job, "no_charge" if known_post_failure else "preflight_rejected", code)
        return await _resume_route_after_failure(job, order, context)
    permitted = ["submitting"] if known_post_failure else list(SAFE_PURCHASE_STATES)
    await orders_col().update_one(
        {"_id": order["_id"], "status": "processing", "supplier_purchase_state": {"$in": permitted}},
        {"$set": {"supplier_purchase_state": purchase_state, "supplier_error_code": code}},
    )
    return await _refund_known_failure(job, order, context)


async def _refund_known_failure(job: dict, order: dict, context) -> str:
    from utils.delivery import _notify_order_refund, refund_order_to_wallet

    if _restore_review_required(order, job):
        await _hold_restored_order(order, job, leased=True)
        return "manual_review"
    if _has_purchase_evidence(job, order):
        await _mark_uncertain(job, "purchase_result_unknown")
        return "manual_review"
    if not await _owned_update(job, {"state": "refunding"}):
        return "already_claimed"
    refunded = await refund_order_to_wallet(
        order["_id"], "Automatic delivery could not be completed.",
        expected_status="processing",
    )
    latest = await orders_col().find_one({"_id": order["_id"]})
    if refunded or (latest or {}).get("status") == "refunded":
        await _owned_update(job, {"state": "refunded", "refunded_at": _now()}, unset=("privacy_context_ciphertext",))
        await _audit(job, "order_refunded", {"code": str(job.get("error_code") or "supplier_failed")})
        if not job.get("refund_notice_sent_at"):
            sent = await _notify_order_refund(context, latest or order, "Delivery could not be completed; refunded to your bot wallet.")
            if sent:
                await _owned_update(job, {"refund_notice_sent_at": _now()})
        return "refunded"
    return "retry_pending"


async def _persist_purchase(job: dict, order: dict, result, context, *, owner_verification: bool = False) -> str:
    from utils.suppliers import encrypt_supplier_secret

    supplier_order_id = str(_field(result, "order_id") or "").strip()
    if supplier_order_id:
        if not await _owned_update(job, {"supplier_order_id": supplier_order_id}):
            return "manual_review"
        await orders_col().update_one({"_id": order["_id"], "status": "processing"}, {"$set": {"supplier_order_id": supplier_order_id}})
    keys = _field(result, "keys")
    quantity = _quantity(order)
    if isinstance(keys, (list, tuple)) and keys and all(isinstance(key, str) and key.strip() for key in keys):
        # Keep partial purchased credentials encrypted for exact-order/owner
        # reconciliation instead of losing what the supplier already issued.
        await _owned_update(job, {"keys_ciphertext": encrypt_supplier_secret(json.dumps(list(keys), ensure_ascii=False))})
    returned_product_id = _field(result, "product_id")
    if returned_product_id is not None and (not isinstance(returned_product_id, str) or returned_product_id != job["product_id"]):
        # Exact upstream order identity does not make a different entitlement
        # equivalent. Keep paid keys for review; never switch or refund it.
        await _mark_uncertain(job, "supplier_product_mismatch")
        return "manual_review"
    if not supplier_order_id or not isinstance(keys, (list, tuple)) or len(keys) != quantity or any(not isinstance(key, str) or not key.strip() for key in keys):
        await _mark_uncertain(job, "supplier_delivery_incomplete")
        return "manual_review"
    status = str(_field(result, "status", "")).lower()
    if status not in {"completed", "success", "delivered", "fulfilled", "successful"}:
        await _mark_uncertain(job, "supplier_order_not_completed")
        return "manual_review"
    total_source = _field(result, "total_cost")
    if total_source is None:
        total_source = _money(job["purchase_unit_cost_source"]) * quantity
    else:
        total_source = _money(total_source)
    snapshot = job["snapshot"]
    rate = _cost_rate(snapshot)
    cost_inr = _inr(total_source * rate)
    fields = {"state": "purchased", "keys_ciphertext": encrypt_supplier_secret(json.dumps(list(keys), ensure_ascii=False)),
              "supplier_order_id": supplier_order_id, "purchased_at": _now(), "actual_cost_source": str(total_source), "actual_cost_inr": cost_inr,
              "balance_after_source": str(_money(_field(result, "balance_after"), positive=False)) if _field(result, "balance_after") is not None else None,
              "cache_sync_pending": True,
              "cost_is_estimated": _field(result, "total_cost") is None,
              "cost_exceeded_quote": ((total_source * rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) > _approved_unit_cost(job) * quantity
                                      or not _route_margin_safe(job, order, total_source * rate / quantity))}
    if fields["cost_exceeded_quote"]:
        fields.update({"state": "manual_review", "error_code": "supplier_cost_exceeded_approved_quote", "manual_action_required": True})
    if not await _owned_update(job, fields):
        return "manual_review"
    await orders_col().update_one(
        {"_id": order["_id"], "status": "processing", "supplier_purchase_state": {"$in": ["submitting", "uncertain", "purchased"]}},
        {"$set": {"supplier_purchase_state": "manual_review" if fields["cost_exceeded_quote"] else "purchased", "supplier_order_id": supplier_order_id,
                  "unit_cost_snapshot": cost_inr, "supplier_actual_cost_source": str(total_source),
                  "estimated_profit": round(float(order.get("final_price", 0)) - cost_inr - float(order.get("gateway_fee_snapshot", 0) or 0), 2)}},
    )
    await _audit(job, "purchase_saved", {"count": quantity, "state": fields["state"]})
    await _attempt_event(job, "purchased", "supplier_cost_exceeded_approved_quote" if fields["cost_exceeded_quote"] else None)
    await _sync_purchase_cache(job)
    if fields["cost_exceeded_quote"]:
        return "manual_review"
    return await _deliver(job, order, context, owner_verification=True) if owner_verification else await _deliver(job, order, context)


async def _sync_purchase_cache(job: dict) -> bool:
    """Ancillary idempotent stock/balance recording; never authorizes a POST."""
    if not job.get("cache_sync_pending"):
        return True
    retry_at = _utc(job.get("next_attempt_at"))
    if retry_at is not None and retry_at > _now():
        return False
    try:
        from utils.suppliers import record_supplier_purchase_result

        snapshot = job.get("snapshot") or {}
        await record_supplier_purchase_result(
            supplier_id=job["supplier_id"], product_id=job["product_id"],
            quantity=job["quantity"], balance_after=job.get("balance_after_source"),
            profile_revision=snapshot.get("profile_revision", 0),
            purchased_at=job["purchased_at"], order_id=job["order_id"],
            credential_revision=snapshot.get("credential_revision"),
        )
        return await _owned_update(job, {"cache_sync_pending": False, "cache_synced_at": _now()}, unset=("next_attempt_at",))
    except Exception:  # noqa: BLE001 - cached inventory must not hold customer delivery hostage.
        logger.warning("Supplier cache recording deferred for job %s", job["_id"])
        await _owned_update(job, {"cache_sync_pending": True, "next_attempt_at": _now() + timedelta(minutes=1)})
        return False


async def _delivery_is_private(keys: list[str], job: dict) -> bool:
    """Fail closed on known upstream branding/secrets; never alter bought keys."""
    from utils.suppliers import decrypt_supplier_secret, get_supplier

    text = "\n".join(keys)
    # These are upstream control-plane domains, not customer activation URLs.
    markers = (
        r"\b(?:AK_|tgb_|brk_|sk_live_|vbr_live_|ch_live_|psk_|qamify_|zetocnik_|sk_|conn_)[A-Za-z0-9_.-]{8,}",
        r"(?:https?://)?(?:bot\.)?prmast\.website(?:[/\s]|$)",
        r"(?:https?://)?arrsnetworkzone\.in(?:[/\s]|$)",
        r"(?:https?://)?canboso\.com(?:[/\s]|$)",
        r"(?:https?://)?(?:ggsoma\.store|(?:api\.)?khommo\.vn|prodseller\.com|(?:bot\.)?aitoolifystudio\.io|(?:api\.)?qamify\.site|15\.235\.133\.206|ventetelegrambotrailway-production\.up\.railway\.app|ins2112131-fwf1\.onrender\.com)(?:[:/\s]|$)",
        r"(?:https?://)?cupponhub\.shop(?:[:/\s]|$)",
        r"@(?:prmastbot|ExcaliburTechBot|Cupponbot)\b",
        r"\bCuppon(?:['’]s)?\s?Hub\b",
        r"\b(?:PRMaster|PRMast|Excalibur(?:Tech)?|ARRSNetworkZone|Canboso|VenteBot|storebat|ProdSeller|Aitoolify(?:Studio)?|GG\s?Soma|KhoMMO|stock\s?lara|Qamify|Somadeth|Zetocnik)\b",
        r"(?:\bapi[_ -]?key\b|\bauthorization\s*:\s*bearer\b|\bx-api-key\b|\bbalance_after\b)",
        r"\b(?:supplier|provider|vendor|upstream)[_ -]*(?:product[_ -]*|order[_ -]*|service[_ -]*)?(?:name|id|wallet|balance|cost)?[\"']?\s*[:=]",
        r"\b(?:source|upstream)[_ -]*(?:product[_ -]*|order[_ -]*|service[_ -]*)?(?:id|name|wallet|balance|cost)[\"']?\s*[:=]",
    )
    if any(re.search(marker, text, flags=re.IGNORECASE) for marker in markers):
        return False
    stored_context = job.get("privacy_context_ciphertext")
    if stored_context is not None:
        profile = json.loads(decrypt_supplier_secret(stored_context))
        if (not isinstance(profile, dict) or type(profile.get("version")) is not int
                or profile["version"] != 1 or not isinstance(profile.get("name"), str)
                or type(profile.get("key_configured")) is not bool):
            return False
    else:
        # Legacy jobs have no original context. A missing/replaced credential
        # cannot prove that delivery text is free of that account's API key.
        profile = await get_supplier(job["supplier_id"])
        if not profile or not _credential_identity_matches(profile, job.get("snapshot") or {}):
            return False
    aliases = profile.get("aliases") or []
    if not isinstance(aliases, list) or any(not isinstance(alias, str) for alias in aliases):
        return False
    for name in [str(profile.get("name") or ""), *aliases]:
        name = name.strip()
        if len(name) >= 4 and re.search(re.escape(name), text, flags=re.IGNORECASE):
            return False
    ciphertext = profile.get("api_key_ciphertext")
    if profile.get("key_configured") and (not isinstance(ciphertext, str) or not ciphertext):
        return False
    if ciphertext:
        secret = decrypt_supplier_secret(ciphertext)
        if not isinstance(secret, str) or not secret.strip() or secret in text:
            return False
    return True


async def _deliver(job: dict, order: dict, context, *, owner_verification: bool = False) -> str:
    from utils.delivery import _complete_order
    from utils.suppliers import decrypt_supplier_secret

    if not owner_verification and _restore_review_required(order, job):
        await _hold_restored_order(order, job, leased=True)
        return "manual_review"
    await _sync_purchase_cache(job)

    try:
        keys = json.loads(decrypt_supplier_secret(job.get("keys_ciphertext") or ""))
        quantity = _quantity(order)
        if not isinstance(keys, list) or len(keys) != quantity or any(not isinstance(key, str) or not key.strip() for key in keys):
            raise ValueError("invalid_delivery")
    except Exception:  # noqa: BLE001 - unreadable secrets require review, never a refund/re-purchase.
        await _owned_update(job, {"state": "manual_review", "error_code": "stored_delivery_unreadable"})
        return "manual_review"
    try:
        private = await _delivery_is_private(keys, job)
    except Exception:  # noqa: BLE001 - privacy validation failure must not expose paid credentials.
        private = False
    if not private:
        await _owned_update(job, {"state": "manual_review", "error_code": "delivery_privacy_review_required", "manual_action_required": True})
        await orders_col().update_one({"_id": order["_id"], "status": "processing"},
            {"$set": {"supplier_purchase_state": "manual_review", "supplier_error_code": "delivery_privacy_review_required"}})
        await _attempt_event(job, "delivery_needs_review", "delivery_privacy_review_required")
        return "manual_review"
    if not await _owned_update(job, {"state": "delivering"}):
        return "already_claimed"
    details = keys[0] if len(keys) == 1 else "\n\n".join(f"Item {index}\n{key}" for index, key in enumerate(keys, 1))
    completed = await _complete_order(
        order["_id"], order, details, job.get("duration") or "Permanent", context,
        expected_status="processing", delivery_parse_mode=None,
        completion_extra={"fulfillment_mode": "supplier", "supplier_job_id": job["_id"],
                          "supplier_order_id": job["supplier_order_id"], "supplier_purchase_state": "completed"},
    )
    latest = await orders_col().find_one({"_id": order["_id"]})
    if completed or ((latest or {}).get("status") == "completed" and (latest or {}).get("supplier_job_id") == job["_id"]):
        await _owned_update(job, {"state": "completed", "completed_at": _now()},
                            unset=("keys_ciphertext", "privacy_context_ciphertext") if job.get("cache_sync_pending") else ("keys_ciphertext", "privacy_context_ciphertext", "next_attempt_at"))
        await _audit(job, "order_completed", {"count": quantity})
        await _attempt_event(job, "completed")
        return "completed"
    return "retry_pending"


async def _reconcile_exact_order(job: dict, order: dict, context, *, owner_verification: bool = False) -> str:
    """Only a returned supplier order ID permits automatic status reconciliation."""
    from utils.suppliers import get_supplier, supplier_client

    if not owner_verification and _restore_review_required(order, job):
        await _hold_restored_order(order, job, leased=True)
        return "manual_review"
    if not job.get("supplier_order_id"):
        return "manual_review"
    try:
        profile = await get_supplier(job["supplier_id"])
        if not profile or (profile.get("enabled") is not True
                           and not (owner_verification and profile.get("archived_at"))):
            return "manual_review"
        snapshot = job.get("snapshot") or {}
        # A replacement key may belong to another supplier wallet where an
        # order ID can coincide. Never reconcile an old charge against that
        # new account. Credential revisions bind identity independently of
        # harmless price/markup edits; legacy snapshots stay conservative.
        if not _credential_identity_matches(profile, snapshot) or str(profile.get("currency") or "").upper() != snapshot.get("currency"):
            await _owned_update(job, {"error_code": "supplier_configuration_changed"})
            return "manual_review"
        async with supplier_client(profile) as client:
            if not getattr(client, "supports_order_lookup", getattr(client, "provider_kind", None) == "excalibur"):
                return "manual_review"
            from utils.supplier_registry import REFERENCE_LOOKUP_PROVIDERS
            if getattr(client, "provider_kind", None) in REFERENCE_LOOKUP_PROVIDERS:
                result = await client.get_order(job["supplier_order_id"],
                                               idempotency_key=job.get("purchase_reference") or _purchase_reference(job))
            else:
                result = await client.get_order(job["supplier_order_id"])
        if str(_field(result, "order_id") or "") != str(job["supplier_order_id"]):
            return "manual_review"
        return await _persist_purchase(job, order, result, context, owner_verification=True) if owner_verification else await _persist_purchase(job, order, result, context)
    except Exception:  # noqa: BLE001 - read-only reconciliation remains deferred on any failure.
        logger.warning("Supplier exact-order recovery deferred for job %s", job["_id"])
        return "manual_review"


async def recover_supplier_orders(context, limit: int = 20) -> int:
    """Bounded persistent recovery; provider A never serializes provider B."""
    limit = min(max(int(limit), 1), 100)
    now = _now()
    candidates = await supplier_jobs_col().find({"$and": [_recoverable_state_filter(),
        {"$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
        {"$or": [{"next_attempt_at": None}, {"next_attempt_at": {"$lte": now}}]},
    ]}).sort("created_at", 1).to_list(length=limit)
    recovered = 0
    for candidate in candidates:
        try:
            result = await _process_supplier_job(str(candidate["_id"]), context)
            if result in {"completed", "refunded"}:
                recovered += 1
        except Exception:  # noqa: BLE001 - preserve durable fences after any recovery failure.
            # A raised persistence failure is not evidence of a failed
            # purchase. Durable submitting markers survive for review.
            logger.warning("Supplier job %s deferred after a persistence failure", candidate["_id"])
    return recovered


async def retry_supplier_job(order_id: str, actor_id: int) -> bool:
    """Owner-requested GET retry only; this can never reopen a prior POST."""
    now = _now()
    order = await orders_col().find_one({"_id": order_id, "status": "processing", "fulfillment_mode": "supplier",
                                         "supplier_restore_review_required": {"$ne": True},
                                         "supplier_purchase_state": {"$in": ["not_started", "preflight"]}})
    if not order:
        return False
    job = await supplier_jobs_col().find_one_and_update(
        {"_id": order_id, "order_id": order_id, "state": {"$in": ["queued", "retry_preflight"]},
         "restore_review_required": {"$ne": True},
         "submission_started_at": None,
         "$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
        {"$set": {"state": "queued", "preflight_attempts": 0, "next_attempt_at": now, "updated_at": now},
         "$unset": {"error_code": ""}},
        return_document=ReturnDocument.AFTER,
    )
    if not job:
        return False
    await _audit(job, "safe_preflight_retry_requested", actor_id=actor_id)
    # The eventual purchase claim rechecks status atomically. This reread is
    # for truthful UI feedback if another admin cancelled meanwhile.
    return bool(await orders_col().find_one({"_id": order_id, "status": "processing",
                                            "supplier_restore_review_required": {"$ne": True},
                                            "supplier_purchase_state": {"$in": ["not_started", "preflight"]}}))


async def verify_supplier_job(order_id: str, context, actor_id: int) -> str:
    """Owner-requested exact-order reconciliation, with no purchase branch."""
    now = _now()
    token = uuid.uuid4().hex
    preview = await supplier_jobs_col().find_one({"_id": order_id, "state": {"$in": ["submitting", "uncertain", "manual_review"]}})
    if not preview or not isinstance(preview.get("supplier_order_id"), str) or not preview["supplier_order_id"]:
        return "manual_review"
    order = await orders_col().find_one({"_id": order_id, "status": "processing", "fulfillment_mode": "supplier"})
    if not order:
        return "already_claimed"
    job = await supplier_jobs_col().find_one_and_update(
        {"_id": order_id, "state": preview["state"], "supplier_order_id": preview["supplier_order_id"],
         "$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
        {"$set": {"lease_token": token, "lease_until": now + timedelta(seconds=LEASE_SECONDS), "updated_at": now}},
        return_document=ReturnDocument.AFTER,
    )
    if not job:
        return "already_claimed"
    try:
        restore_review = _restore_review_required(order, job)
        await _audit(job, "exact_order_verification_requested", actor_id=actor_id)
        await _mark_uncertain(job, "verification_requested")
        result = await _reconcile_exact_order(job, order, context, owner_verification=True)
        if restore_review:
            if result == "completed":
                resolved_at = _now()
                await _owned_update(job, {"restore_review_resolved_at": resolved_at, "restore_review_resolved_by": actor_id})
                await orders_col().update_one(
                    {"_id": order_id, "status": "completed", "supplier_job_id": job["_id"]},
                    {"$set": {"supplier_restore_review_resolved_at": resolved_at,
                              "supplier_restore_review_resolved_by": actor_id}},
                )
            else:
                await _owned_update(job, {"restore_last_verification_error_code": job.get("error_code"),
                                          "restore_last_verification_at": _now()})
                await _hold_restored_order(order, job, leased=True)
        return result
    finally:
        if job.get("state") in {"uncertain", "manual_review"}:
            await _notify_attention(job, context)
        await supplier_jobs_col().update_one({"_id": order_id, "lease_token": token}, {"$unset": {"lease_token": "", "lease_until": ""}})


async def get_supplier_job(supplier_id: str, order_id: str) -> dict | None:
    """Safe owner UI projection: no credentials, ciphertext or leases."""
    allowed = {"_id", "order_id", "supplier_id", "product_id", "quantity", "state", "created_at", "updated_at",
               "preflight_attempts", "next_attempt_at", "supplier_order_id", "error_code", "purchased_at",
               "completed_at", "refunded_at", "actual_cost_source", "actual_cost_inr", "cost_is_estimated",
               "cost_exceeded_quote", "manual_action_required", "submission_started_at", "paid_amount_inr",
               "attempt_history", "route_index", "attempt_id"}
    return await supplier_jobs_col().find_one({"_id": order_id, "supplier_id": supplier_id}, {key: 1 for key in allowed})
