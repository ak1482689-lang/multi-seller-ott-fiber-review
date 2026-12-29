"""Atomic guards for coupon reservations and wallet-backed checkouts."""
import logging
import math
from datetime import datetime, timezone

from pymongo import ReturnDocument

from database.connection import (
    coupons_col, crypto_deposits_col, orders_col, pending_payments_col,
    transactions_col, users_col, wallet_requests_col,
)
from database.models import new_transaction
from utils.helpers import format_usdt, get_settings, parse_finite_float

logger = logging.getLogger(__name__)


class CouponUnavailableError(RuntimeError):
    pass


class WalletChargeError(RuntimeError):
    def __init__(self, message: str, code: str = "charge_failed"):
        super().__init__(message)
        self.code = code


class WalletCreditError(RuntimeError):
    def __init__(self, message: str, code: str = "credit_failed"):
        super().__init__(message)
        self.code = code


async def debit_wallet_once(
    user_id: int,
    amount: float,
    idempotency_key: str,
    reason: str,
    ref_id: str,
    *,
    admin_id: int | None = None,
    note: str | None = None,
    allow_negative: bool = False,
    retain_marker: bool = False,
    require_unfrozen: bool = False,
) -> tuple[dict, bool]:
    """Debit a wallet once and persist the matching ledger row.

    ``allow_negative`` is reserved for accounting clawbacks such as reversing
    a referral commission that the recipient may already have spent.
    ``retain_marker`` is opt-in for low-volume subscription purchases. A durable
    same-wallet receipt fences callers whose initial ledger read was delayed
    across another caller's success. Do not garbage-collect these markers
    while the matching operation can be replayed.

    ``require_unfrozen`` fences new customer-initiated spends atomically;
    an already-applied debit may still finish its ledger/grant recovery.
    """
    if not idempotency_key or not isinstance(idempotency_key, str):
        raise WalletChargeError("A stable wallet debit key is required.", "invalid_key")
    try:
        amount = round(parse_finite_float(amount, minimum=0), 2)
    except (TypeError, ValueError, OverflowError) as exc:
        raise WalletChargeError("Wallet debit amount is invalid.", "invalid_amount") from exc
    if amount <= 0:
        raise WalletChargeError("Wallet debit amount must be positive.", "invalid_amount")

    existing_ledger = await transactions_col().find_one({"idempotency_key": idempotency_key})
    if existing_ledger:
        if existing_ledger.get("user_id") != user_id:
            raise WalletChargeError("Wallet debit key belongs to another user.", "key_conflict")
        try:
            ledger_amount = round(parse_finite_float(existing_ledger.get("amount"), minimum=0), 2)
        except (TypeError, ValueError, OverflowError) as exc:
            raise WalletChargeError("Existing wallet debit ledger is invalid.", "invalid_ledger") from exc
        if ledger_amount != amount:
            raise WalletChargeError("Wallet debit key has a different amount.", "key_conflict")
        # The unique transaction row is now the permanent receipt. Remove any
        # short-lived same-document crash marker so the user record cannot grow
        # by one array entry per wallet operation forever.
        await users_col().update_one(
            {"user_id": user_id},
            {"$addToSet" if retain_marker else "$pull": {"wallet_debit_keys": idempotency_key}},
        )
        current = await users_col().find_one({"user_id": user_id})
        if not current:
            raise WalletChargeError(f"Cannot debit missing user {user_id}.", "missing_user")
        return current, False

    filt: dict = {"user_id": user_id, "wallet_debit_keys": {"$ne": idempotency_key}}
    if not allow_negative:
        filt["wallet_balance"] = {"$gte": amount}
    if require_unfrozen:
        filt["wallet_frozen"] = {"$ne": True}
    before = await users_col().find_one_and_update(
        filt,
        {
            "$inc": {"wallet_balance": -amount},
            "$addToSet": {"wallet_debit_keys": idempotency_key},
        },
        return_document=ReturnDocument.BEFORE,
    )
    applied_now = before is not None
    current = await users_col().find_one({"user_id": user_id})
    if not current:
        raise WalletChargeError(f"Cannot debit missing user {user_id}.", "missing_user")
    if not applied_now and idempotency_key not in current.get("wallet_debit_keys", []):
        if require_unfrozen and current.get("wallet_frozen") is True:
            raise WalletChargeError("Your wallet is frozen. Contact the shop owner.", "frozen")
        raise WalletChargeError("Wallet balance is insufficient for this debit.", "insufficient")

    try:
        balance_after = round(parse_finite_float(current.get("wallet_balance", 0.0)), 2)
        previous_balance = (
            round(parse_finite_float(before.get("wallet_balance", 0.0)), 2)
            if before is not None else round(balance_after + amount, 2)
        )
    except (TypeError, ValueError, OverflowError) as exc:
        if applied_now:
            # Preserve any concurrent wallet movement while undoing only this
            # debit. The operation key makes this compensation restart-safe.
            await users_col().update_one(
                {"user_id": user_id, "wallet_debit_keys": idempotency_key},
                {
                    "$inc": {"wallet_balance": amount},
                    "$pull": {"wallet_debit_keys": idempotency_key},
                },
            )
        raise WalletChargeError("Existing wallet balance is invalid.", "invalid_balance") from exc
    if not await transactions_col().find_one({"idempotency_key": idempotency_key}):
        try:
            await transactions_col().insert_one(new_transaction(
                user_id, "debit", amount, reason, ref_id, balance_after,
                admin_id=admin_id, previous_balance=previous_balance,
                note=note, idempotency_key=idempotency_key,
            ))
        except Exception as exc:
            if not await transactions_col().find_one({"idempotency_key": idempotency_key}):
                raise WalletChargeError(
                    "Wallet was debited but its ledger is pending recovery.", "ledger_pending",
                ) from exc
    if not retain_marker:
        await users_col().update_one(
            {"user_id": user_id}, {"$pull": {"wallet_debit_keys": idempotency_key}},
        )
    current = await users_col().find_one({"user_id": user_id})
    return current, applied_now


async def credit_wallet_once(
    user_id: int,
    amount: float,
    idempotency_key: str,
    reason: str,
    ref_id: str,
    *,
    admin_id: int | None = None,
    note: str | None = None,
    retain_marker: bool = False,
) -> tuple[dict, bool]:
    """Credit a wallet exactly once, including across a process restart.

    The operation key is stored on the user in the same atomic Mongo update as
    the balance increment. If the process stops before the ledger insert, a
    retry sees the key, skips the increment, and finishes the missing ledger.
    """
    if not idempotency_key or not isinstance(idempotency_key, str):
        raise WalletCreditError("A stable wallet credit key is required.", "invalid_key")
    try:
        amount = round(parse_finite_float(amount, minimum=0), 2)
    except (TypeError, ValueError, OverflowError) as exc:
        raise WalletCreditError("Wallet credit amount is invalid.", "invalid_amount") from exc
    if amount <= 0:
        raise WalletCreditError("Wallet credit amount must be positive.", "invalid_amount")

    # The ledger is the durable, global idempotency record. Check it before
    # touching the user document so deleting/recreating an account cannot
    # replay an already-completed credit after ``wallet_credit_keys`` was lost.
    existing_ledger = await transactions_col().find_one({"idempotency_key": idempotency_key})
    if existing_ledger:
        if existing_ledger.get("user_id") != user_id:
            raise WalletCreditError("Wallet credit key belongs to another user.", "key_conflict")
        try:
            ledger_amount = round(parse_finite_float(existing_ledger.get("amount"), minimum=0), 2)
        except (TypeError, ValueError, OverflowError) as exc:
            raise WalletCreditError("Existing wallet ledger is invalid.", "invalid_ledger") from exc
        if ledger_amount != amount:
            raise WalletCreditError("Wallet credit key has a different amount.", "key_conflict")

        await users_col().update_one({"user_id": user_id},
            {"$addToSet" if retain_marker or existing_ledger.get("wallet_marker_retained") is True else "$pull":
             {"wallet_credit_keys": idempotency_key}})
        current = await users_col().find_one({"user_id": user_id})
        if not current:
            raise WalletCreditError(f"Cannot credit missing user {user_id}.", "missing_user")
        return current, False

    before = await users_col().find_one_and_update(
        {"user_id": user_id, "wallet_credit_keys": {"$ne": idempotency_key}},
        {
            "$inc": {"wallet_balance": amount},
            "$addToSet": {"wallet_credit_keys": idempotency_key},
        },
        return_document=ReturnDocument.BEFORE,
    )

    applied_now = before is not None
    if applied_now:
        try:
            previous_balance = parse_finite_float(before.get("wallet_balance", 0.0))
            balance_after = round(previous_balance + amount, 2)
        except (TypeError, ValueError, OverflowError) as exc:
            await users_col().update_one(
                {"user_id": user_id, "wallet_credit_keys": idempotency_key},
                {
                    "$inc": {"wallet_balance": -amount},
                    "$pull": {"wallet_credit_keys": idempotency_key},
                },
            )
            raise WalletCreditError("Existing wallet balance is invalid.", "invalid_balance") from exc
    else:
        current = await users_col().find_one({"user_id": user_id})
        if not current:
            raise WalletCreditError(f"Cannot credit missing user {user_id}.", "missing_user")
        if idempotency_key not in current.get("wallet_credit_keys", []):
            raise WalletCreditError("Wallet could not be credited.", "credit_rejected")
        try:
            balance_after = parse_finite_float(current.get("wallet_balance", 0.0))
        except (TypeError, ValueError, OverflowError) as exc:
            raise WalletCreditError("Existing wallet balance is invalid.", "invalid_balance") from exc
        # Approximate only when a restart recovery happens after later wallet
        # movements; the stable operation key remains the source of truth.
        previous_balance = round(balance_after - amount, 2)

    existing_ledger = await transactions_col().find_one({"idempotency_key": idempotency_key})
    if not existing_ledger:
        try:
            transaction = new_transaction(
                user_id, "credit", amount, reason, ref_id, balance_after,
                admin_id=admin_id, previous_balance=previous_balance, note=note,
                idempotency_key=idempotency_key,
            )
            if retain_marker:
                transaction["wallet_marker_retained"] = True
            await transactions_col().insert_one(transaction)
        except Exception as exc:
            # A network error after insert is ambiguous. The unique row is an
            # authoritative success signal if it became visible.
            if not await transactions_col().find_one({"idempotency_key": idempotency_key}):
                raise WalletCreditError(
                    "Wallet was credited but its ledger is pending recovery.",
                    "ledger_pending",
                ) from exc

    current = await users_col().find_one({"user_id": user_id})
    if not current:
        raise WalletCreditError(f"Credited user {user_id} disappeared.", "missing_user")
    receipt = await transactions_col().find_one({"idempotency_key": idempotency_key})
    if not retain_marker and not (receipt or {}).get("wallet_marker_retained"):
        await users_col().update_one(
            {"user_id": user_id}, {"$pull": {"wallet_credit_keys": idempotency_key}},
        )
    current = await users_col().find_one({"user_id": user_id})
    return current, applied_now


async def recover_crypto_deposit_credits(limit: int = 1000) -> int:
    """Finish verified crypto credits interrupted by a Railway restart."""
    deposits = await crypto_deposits_col().find({"status": "crediting"}).to_list(length=limit)
    recovered = 0
    for deposit in deposits:
        key = deposit.get("credit_key") or f"crypto_deposit:{deposit['_id']}"
        try:
            await credit_wallet_once(
                deposit["user_id"], deposit["amount_inr"], key,
                "wallet_topup", deposit["_id"],
                note="Recovered verified crypto deposit after an interrupted credit.",
            )
        except WalletCreditError:
            logger.exception("Could not recover crypto wallet credit %s", deposit.get("_id"))
            continue

        completed_at = datetime.now(timezone.utc)
        await crypto_deposits_col().update_one(
            {"_id": deposit["_id"], "status": "crediting"},
            {"$set": {"status": "completed", "credited_at": completed_at}},
        )
        linked_payment_id = deposit.get("pending_payment_id")
        if linked_payment_id:
            await pending_payments_col().update_one(
                {"_id": linked_payment_id, "status": "manual_processing"},
                {"$set": {
                    "status": "completed",
                    "matched_amount_usdt": deposit.get("amount_usdt"),
                    "credited_amount": deposit.get("amount_inr"),
                    "completed_at": completed_at,
                }},
            )
        recovered += 1
    return recovered


async def resolve_late_payment_credit(payment: dict) -> tuple[float, float]:
    """Return the locked USDT match and INR wallet credit for a late payment."""
    try:
        amount_usdt = parse_finite_float(
            payment.get("matched_amount_usdt", payment.get("expected_amount", 0.0)), minimum=0,
        )
        amount_inr = payment.get("amount_inr")
        if amount_inr is None:
            if payment.get("matched_amount_usdt") is not None:
                amount_inr = payment["credited_amount"]
            else:
                # Compatibility with records made before INR quotes were
                # locked onto the pending-payment document.
                settings = await get_settings()
                rate = parse_finite_float(settings.get("usdt_inr_rate", 0.0) or 0.0, minimum=0)
                amount_inr = round(amount_usdt * rate, 2)
        amount_inr = round(parse_finite_float(amount_inr, minimum=0), 2)
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise WalletCreditError("Late-payment amount is invalid.", "invalid_amount") from exc
    if amount_usdt <= 0 or amount_inr <= 0:
        raise WalletCreditError("Late-payment amount must be positive.", "invalid_amount")
    return amount_usdt, amount_inr


async def recover_manual_wallet_credits(limit: int = 1000) -> list[dict]:
    """Finish admin-approved credits interrupted by a Railway restart.

    Only records carrying a new-build ``credit_key`` are eligible.  Older
    ``processing`` records are intentionally left for manual review because
    they may already have incremented a balance without an operation marker.
    """
    recovered: list[dict] = []

    requests = await wallet_requests_col().find({
        "status": "processing", "credit_key": {"$exists": True},
    }).to_list(length=limit)
    for request in requests:
        try:
            amount = round(parse_finite_float(request.get("amount"), minimum=0), 2)
            if amount <= 0:
                raise WalletCreditError("Wallet request amount must be positive.", "invalid_amount")
            await credit_wallet_once(
                request["user_id"], amount, request["credit_key"],
                "wallet_topup", request["_id"],
                admin_id=request.get("processing_admin_id"),
                note="Recovered approved UPI top-up after an interrupted credit.",
            )
        except (WalletCreditError, TypeError, ValueError, OverflowError):
            logger.exception("Could not recover wallet request credit %s", request.get("_id"))
            continue
        result = await wallet_requests_col().update_one(
            {"_id": request["_id"], "status": "processing"},
            {"$set": {"status": "approved", "recovered_at": datetime.now(timezone.utc)}},
        )
        if result.modified_count:
            recovered.append({"user_id": request["user_id"], "amount": amount, "reason": "top-up approved after restart"})

    payments = await pending_payments_col().find({
        "status": "processing", "credit_key": {"$exists": True},
    }).to_list(length=limit)
    for payment in payments:
        try:
            amount_usdt, amount = await resolve_late_payment_credit(payment)
            await credit_wallet_once(
                payment["user_id"], amount, payment["credit_key"],
                "wallet_topup_late", payment["_id"],
                admin_id=payment.get("processing_admin_id"),
                note=f"Recovered late payment after restart ({format_usdt(amount_usdt)}).",
            )
        except WalletCreditError:
            logger.exception("Could not recover late-payment credit %s", payment.get("_id"))
            continue
        result = await pending_payments_col().update_one(
            {"_id": payment["_id"], "status": "processing"},
            {"$set": {"status": "completed", "completed_at": datetime.now(timezone.utc)}},
        )
        if result.modified_count:
            recovered.append({"user_id": payment["user_id"], "amount": amount, "reason": "late payment credited after restart"})

    return recovered


async def reserve_coupon_for_order(order: dict) -> None:
    code = order.get("coupon_code")
    if not code:
        return

    now = datetime.now(timezone.utc)
    frozen_terms = order.get("coupon_snapshot")
    exact_terms = {}
    if frozen_terms is not None:
        from storefronts.coupons import TERM_FIELDS
        if not isinstance(frozen_terms, dict) or set(frozen_terms) != set(TERM_FIELDS):
            raise CouponUnavailableError("The saved coupon terms are invalid.")
        exact_terms = frozen_terms
    claimed = await coupons_col().find_one_and_update(
        {
            "code": code,
            "is_active": True,
            **exact_terms,
            "used_by": {"$ne": order["user_id"]},
            "$and": [
                {"$or": [
                    {"max_uses": 0},
                    {"max_uses": {"$exists": False}},
                    {"$expr": {"$lt": [{"$ifNull": ["$used_count", 0]}, "$max_uses"]}},
                ]},
                {"$or": [
                    {"expiry": None},
                    {"expiry": {"$exists": False}},
                    {"expiry": {"$gt": now}},
                ]},
                {"$or": [
                    {"service_id": None},
                    {"service_id": {"$exists": False}},
                    {"service_id": order["service_id"]},
                ]},
                {"$or": [
                    {"min_order": {"$exists": False}},
                    {"min_order": {"$lte": order["original_price"]}},
                ]},
            ],
        },
        {
            "$inc": {"used_count": 1},
            "$addToSet": {"used_by": order["user_id"]},
            "$push": {"redemptions": {
                "order_id": order["_id"],
                "user_id": order["user_id"],
                "reserved_at": now,
            }},
        },
        return_document=ReturnDocument.BEFORE,
    )
    if claimed is None:
        raise CouponUnavailableError("Coupon is no longer available or was already used.")
    order["coupon_reserved"] = True


async def release_coupon_for_order(order: dict) -> bool:
    code = order.get("coupon_code")
    if not code or not order.get("coupon_reserved", True):
        return False

    result = await coupons_col().update_one(
        {"code": code, "redemptions.order_id": order["_id"]},
        {
            "$inc": {"used_count": -1},
            "$pull": {
                "used_by": order["user_id"],
                "redemptions": {"order_id": order["_id"]},
            },
        },
    )
    if result.matched_count:
        await orders_col().update_one({"_id": order["_id"]}, {"$set": {"coupon_reserved": False}})
        return True

    # Backward compatibility for orders created before exact redemption rows
    # existed. New orders never use this broad legacy path.
    if "coupon_reserved" not in order:
        legacy = await coupons_col().update_one(
            {"code": code, "used_by": order["user_id"], "used_count": {"$gt": 0}},
            {"$inc": {"used_count": -1}, "$pull": {"used_by": order["user_id"]}},
        )
        return bool(legacy.matched_count)
    return False


async def _mark_unpaid_orders_failed(order_refs: list[dict], error: str) -> None:
    for ref in order_refs:
        await orders_col().update_one(
            {"_id": ref["order_id"], "status": {"$in": ["payment_pending", "pending"]}},
            {"$set": {"status": "payment_failed", "payment_error": error}},
        )
        order = await orders_col().find_one({"_id": ref["order_id"]})
        if order:
            await release_coupon_for_order(order)


async def _ensure_payment_rollback_ledger(
    user_id: int, order_refs: list[dict], payment_key: str,
) -> float:
    """Ledger only the order-debit rows that were actually persisted.

    The wallet debit and compensation can both complete even when Mongo stops
    midway through a combo's per-order ledger rows. Recording the full wallet
    compensation against only a partial debit ledger would make the audit log
    appear to create money. Unlogged debit + unlogged compensation cancel each
    other, so the rollback row must equal the sum of visible debit rows.
    """
    rollback_key = f"payment_rollback:{payment_key}"
    existing = await transactions_col().find_one({"idempotency_key": rollback_key})
    if existing:
        return round(parse_finite_float(existing.get("amount", 0.0), minimum=0), 2)

    ledgered_total = 0.0
    for ref in order_refs:
        debit = await transactions_col().find_one({
            "idempotency_key": f"order_payment:{ref['order_id']}",
            "user_id": user_id,
            "type": "debit",
        })
        if debit:
            ledgered_total += parse_finite_float(debit.get("amount"), minimum=0)
    ledgered_total = round(ledgered_total, 2)
    if ledgered_total <= 0:
        return 0.0

    user = await users_col().find_one({"user_id": user_id})
    if not user:
        raise WalletChargeError("Rollback ledger user is missing.", "missing_user")
    balance_after = round(parse_finite_float(user.get("wallet_balance", 0.0)), 2)
    ledger = new_transaction(
        user_id, "credit", ledgered_total, "payment_rollback", payment_key,
        balance_after, previous_balance=round(balance_after - ledgered_total, 2),
        note="Compensated a failed wallet checkout.", idempotency_key=rollback_key,
    )
    try:
        await transactions_col().insert_one(ledger)
    except Exception:
        if not await transactions_col().find_one({"idempotency_key": rollback_key}):
            raise
    return ledgered_total


async def recover_payment_rollback_ledgers(limit: int = 1000) -> int:
    """Repair failed-checkout audit rows without moving wallet money again."""
    failed = await orders_col().find({
        "status": "payment_failed",
        "wallet_charge_state": "rolled_back",
        "wallet_charge_key": {"$exists": True},
    }).to_list(length=limit)
    groups: dict[str, list[dict]] = {}
    for order in failed:
        groups.setdefault(order["wallet_charge_key"], []).append(order)

    recovered = 0
    for payment_key in groups:
        # The initial limit may split a large combo group. Always load the
        # complete group before calculating its visible debit total.
        group = await orders_col().find({
            "status": "payment_failed",
            "wallet_charge_state": "rolled_back",
            "wallet_charge_key": payment_key,
        }).to_list(length=None)
        user_ids = {order.get("user_id") for order in group}
        if len(user_ids) != 1:
            continue
        refs = [{"order_id": order["_id"]} for order in group]
        try:
            before = await transactions_col().find_one({
                "idempotency_key": f"payment_rollback:{payment_key}",
            })
            amount = await _ensure_payment_rollback_ledger(
                next(iter(user_ids)), refs, payment_key,
            )
            after = await transactions_col().find_one({
                "idempotency_key": f"payment_rollback:{payment_key}",
            })
        except Exception:
            logger.exception("Could not recover payment rollback ledger %s", payment_key)
            continue
        if amount > 0 and before is None and after is not None:
            recovered += 1
    return recovered


async def charge_wallet_for_orders(user_id: int, order_refs: list[dict], payment_key: str,
                                    *, retain_marker: bool = False) -> float:
    """Debit once, ledger every sub-order, then expose orders to fulfillment.

    Orders must already exist in ``payment_pending``. If anything fails before
    activation, the wallet is compensated and those orders become
    ``payment_failed`` instead of appearing in the admin delivery queue.
    """
    if not order_refs:
        raise WalletChargeError("No orders were supplied for wallet payment.", "invalid_amount")

    amounts = []
    try:
        for ref in order_refs:
            amount = round(float(ref["amount"]), 2)
            if not math.isfinite(amount) or amount < 0:
                raise ValueError
            amounts.append(amount)
    except (KeyError, TypeError, ValueError, OverflowError):
        await _mark_unpaid_orders_failed(order_refs, "invalid non-finite or negative payment amount")
        raise WalletChargeError("The order amount is invalid. Payment was stopped safely.", "invalid_amount")

    total = round(sum(amounts), 2)
    if not math.isfinite(total):
        await _mark_unpaid_orders_failed(order_refs, "invalid non-finite payment total")
        raise WalletChargeError("The order total is invalid. Payment was stopped safely.", "invalid_amount")

    # Active orders plus their unique debit rows are the permanent receipt for
    # a completed group charge. This permits removal of the temporary key from
    # the user document without allowing a later retry to debit again.
    fully_completed = True
    for ref, amount in zip(order_refs, amounts):
        order = await orders_col().find_one({"_id": ref["order_id"]})
        retain_marker = retain_marker or (order or {}).get("wallet_charge_retain_marker") is True
        ledger = await transactions_col().find_one({
            "idempotency_key": f"order_payment:{ref['order_id']}",
            "user_id": user_id,
            "type": "debit",
        })
        if (
            not order
            or order.get("status") not in ({"pending", "processing", "completed", "refunded", "cancelled",
                                            "rejected", "refund_processing"} if retain_marker
                                           else {"pending", "processing", "completed"})
            or not ledger
            or round(parse_finite_float(ledger.get("amount"), minimum=0), 2) != amount
        ):
            fully_completed = False
            break
    if fully_completed:
        if retain_marker:
            await users_col().update_one({"user_id": user_id},
                {"$addToSet": {"wallet_debit_keys": payment_key}})
        else:
            await users_col().update_one(
                {"user_id": user_id},
                {"$pull": {"wallet_debit_keys": payment_key, "wallet_rollback_keys": payment_key}},
            )
        current = await users_col().find_one({"user_id": user_id})
        if not current:
            raise WalletChargeError("Wallet user is missing.", "missing_user")
        return round(parse_finite_float(current.get("wallet_balance", 0.0)), 2)
    # Persist the complete charge recipe before touching the wallet.  Startup
    # recovery can now distinguish "prepared but never debited" from "debited
    # but not activated" without guessing from the user's current balance.
    for ref, amount in zip(order_refs, amounts):
        prepared = await orders_col().update_one(
            {"_id": ref["order_id"], "status": "payment_pending"},
            {"$set": {
                "wallet_charge_key": payment_key,
                "wallet_charge_amount": amount,
                "wallet_charge_state": "prepared",
                **({"wallet_charge_retain_marker": True} if retain_marker else {}),
            }},
        )
        if not prepared.matched_count:
            current = await orders_col().find_one({"_id": ref["order_id"]})
            if not current or current.get("status") not in {"pending", "processing", "completed"}:
                await _mark_unpaid_orders_failed(order_refs, "order disappeared before wallet debit")
                raise WalletChargeError("The order could not be prepared for payment.", "invalid_order")

    before = await users_col().find_one_and_update(
        {
            "user_id": user_id,
            "wallet_balance": {"$gte": total},
            "wallet_frozen": {"$ne": True},
            "wallet_debit_keys": {"$ne": payment_key},
            "wallet_rollback_keys": {"$ne": payment_key},
        },
        {
            "$inc": {"wallet_balance": -total},
            "$addToSet": {"wallet_debit_keys": payment_key},
        },
        return_document=ReturnDocument.BEFORE,
    )
    if before is None:
        current = await users_col().find_one({"user_id": user_id})
        already_debited = bool(
            current
            and payment_key in current.get("wallet_debit_keys", [])
            and payment_key not in current.get("wallet_rollback_keys", [])
        )
        if not already_debited:
            await _mark_unpaid_orders_failed(order_refs, "wallet unavailable, frozen, or insufficient")
            raise WalletChargeError("Wallet is unavailable, frozen, or has insufficient balance.", "insufficient")
        if retain_marker:
            # A stale lease owner may have passed the initial receipt check
            # before another caller completed the charge. A retained wallet
            # marker fences the debit; an activated receipt also stops stale
            # bookkeeping from compensating a completed/refunded payment.
            receipted = True
            for ref, amount in zip(order_refs, amounts):
                paid_order = await orders_col().find_one({"_id": ref["order_id"]})
                paid_row = await transactions_col().find_one({
                    "idempotency_key": f"order_payment:{ref['order_id']}", "user_id": user_id,
                    "type": "debit", "ref_id": ref["order_id"],
                })
                if (not paid_order or paid_order.get("wallet_charge_state") != "activated"
                        or not paid_row or round(parse_finite_float(paid_row.get("amount"), minimum=0), 2) != amount):
                    receipted = False
                    break
            if receipted:
                return round(parse_finite_float(current.get("wallet_balance", 0.0)), 2)
        # Recovery/retry after the atomic debit. Later wallet activity can make
        # the historical balance approximate, but the stable key proves charge.
        try:
            balance_before = round(
                parse_finite_float(current.get("wallet_balance", 0.0)) + total, 2,
            )
        except (TypeError, ValueError, OverflowError):
            balance_before = None
    else:
        try:
            balance_before = parse_finite_float(before.get("wallet_balance", 0.0))
        except (TypeError, ValueError, OverflowError):
            balance_before = None

    if balance_before is None:
        await users_col().find_one_and_update(
            {
                "user_id": user_id,
                "wallet_debit_keys": payment_key,
                "wallet_rollback_keys": {"$ne": payment_key},
            },
            {
                "$inc": {"wallet_balance": total},
                "$addToSet": {"wallet_rollback_keys": payment_key},
            },
            return_document=ReturnDocument.BEFORE,
        )
        await _mark_unpaid_orders_failed(order_refs, "wallet balance was invalid")
        for ref in order_refs:
            await orders_col().update_one(
                {"_id": ref["order_id"], "status": "payment_failed"},
                {"$set": {"wallet_charge_state": "rolled_back"}},
            )
        if not retain_marker:
            await users_col().update_one(
                {"user_id": user_id},
                {"$pull": {"wallet_debit_keys": payment_key, "wallet_rollback_keys": payment_key}},
            )
        raise WalletChargeError(
            "The wallet balance is invalid; payment was stopped and restored safely.",
            "invalid_balance",
        )

    running_balance = balance_before
    try:
        for ref, amount in zip(order_refs, amounts):
            running_balance = round(running_balance - amount, 2)
            key = f"order_payment:{ref['order_id']}"
            try:
                await transactions_col().insert_one(new_transaction(
                    user_id, "debit", amount, "order_payment", ref["order_id"], running_balance,
                    previous_balance=round(running_balance + amount, 2),
                    idempotency_key=key,
                ))
            except Exception:
                # A network error can be ambiguous. If Mongo did persist the
                # idempotent row, continue; otherwise compensate below.
                if not await transactions_col().find_one({"idempotency_key": key}):
                    raise

        paid_at = datetime.now(timezone.utc)
        for ref in order_refs:
            updated = await orders_col().update_one(
                {"_id": ref["order_id"], "status": "payment_pending"},
                {"$set": {
                    "status": "pending", "paid_at": paid_at,
                    "payment_error": None, "wallet_charge_state": "activated",
                }},
            )
            if not updated.matched_count:
                current_order = await orders_col().find_one({"_id": ref["order_id"]})
                if not current_order or current_order.get("status") not in {"pending", "processing", "completed"}:
                    raise RuntimeError(f"Order {ref['order_id']} could not be activated after wallet debit")
        if not retain_marker:
            await users_col().update_one(
                {"user_id": user_id}, {"$pull": {"wallet_debit_keys": payment_key}},
            )
        return round(balance_before - total, 2)
    except Exception as exc:
        rolled_back = await users_col().find_one_and_update(
            {
                "user_id": user_id,
                "wallet_debit_keys": payment_key,
                "wallet_rollback_keys": {"$ne": payment_key},
            },
            {
                "$inc": {"wallet_balance": total},
                "$addToSet": {"wallet_rollback_keys": payment_key},
            },
            return_document=ReturnDocument.BEFORE,
        )
        try:
            if rolled_back:
                await _ensure_payment_rollback_ledger(user_id, order_refs, payment_key)
        except Exception:
            logger.exception("Could not persist wallet compensation ledger for %s", payment_key)
        await _mark_unpaid_orders_failed(order_refs, str(exc))
        for ref in order_refs:
            await orders_col().update_one(
                {"_id": ref["order_id"], "status": "payment_failed"},
                {"$set": {"wallet_charge_state": "rolled_back"}},
            )
        if not retain_marker:
            await users_col().update_one(
                {"user_id": user_id},
                {"$pull": {"wallet_debit_keys": payment_key, "wallet_rollback_keys": payment_key}},
            )
        raise WalletChargeError("Wallet debit was safely rolled back because order creation failed.", "rolled_back") from exc


async def recover_wallet_order_charges(limit: int = 1000) -> list[dict]:
    """Recover catalog/combo charges interrupted before order activation.

    New-build charges always carry both an order-side recipe and an atomic
    user-side debit marker. Prepared requests with no marker were never charged
    and are failed safely; marked requests are re-ledgered and activated once.
    """
    pending = await orders_col().find({
        "status": "payment_pending", "wallet_charge_key": {"$exists": True},
    }).to_list(length=limit)
    groups: dict[str, list[dict]] = {}
    for order in pending:
        key = order.get("wallet_charge_key")
        if key:
            groups.setdefault(key, []).append(order)

    activated: list[dict] = []
    for payment_key, group in groups.items():
        user_ids = {order.get("user_id") for order in group}
        if len(user_ids) != 1:
            await _mark_unpaid_orders_failed(
                [{"order_id": o["_id"]} for o in group], "invalid mixed-user recovery group",
            )
            continue
        user_id = next(iter(user_ids))
        user = await users_col().find_one({"user_id": user_id})
        refs = [
            {"order_id": order["_id"], "amount": order.get("wallet_charge_amount", order.get("final_price", 0.0))}
            for order in group
        ]
        if not user or payment_key in user.get("wallet_rollback_keys", []):
            if user and payment_key in user.get("wallet_rollback_keys", []):
                try:
                    await _ensure_payment_rollback_ledger(user_id, refs, payment_key)
                except Exception:
                    logger.exception("Could not repair interrupted rollback ledger %s", payment_key)
            await _mark_unpaid_orders_failed(refs, "wallet charge had already been rolled back")
            for ref in refs:
                await orders_col().update_one(
                    {"_id": ref["order_id"], "status": "payment_failed"},
                    {"$set": {"wallet_charge_state": "rolled_back"}},
                )
            continue
        if payment_key not in user.get("wallet_debit_keys", []):
            # Atomic debit marker is absent, so this prepared charge never
            # reduced the wallet. It is safe to fail and release its coupon.
            await _mark_unpaid_orders_failed(refs, "prepared charge was interrupted before wallet debit")
            continue
        try:
            await charge_wallet_for_orders(user_id, refs, payment_key)
        except WalletChargeError:
            logger.exception("Could not recover wallet order charge %s", payment_key)
            continue
        activated.extend({"order_id": o["_id"], "plan_id": o.get("plan_id")} for o in group)
    return activated
