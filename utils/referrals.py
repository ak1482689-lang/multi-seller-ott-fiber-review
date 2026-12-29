"""Exactly-once referral commission and cash-withdrawal balance operations."""

from datetime import datetime, timezone

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from database.connection import referral_earnings_col, referral_withdrawals_col, users_col
from database.models import new_referral_earning
from utils.helpers import parse_finite_float


class ReferralBalanceError(RuntimeError):
    def __init__(self, message: str, code: str = "referral_balance_error"):
        super().__init__(message)
        self.code = code


def _money(value, *, allow_zero: bool = False) -> float:
    try:
        amount = round(parse_finite_float(value, minimum=0), 2)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ReferralBalanceError("Referral amount is invalid.", "invalid_amount") from exc
    if amount < 0 or (amount == 0 and not allow_zero):
        raise ReferralBalanceError("Referral amount must be positive.", "invalid_amount")
    return amount


async def credit_referral_commission_once(
    user_id: int,
    amount: float,
    order_id: str,
    referred_user_id: int,
    order_amount_inr: float,
    commission_pct: float,
    service_name: str,
) -> tuple[dict, bool]:
    """Credit the separate withdrawable balance exactly once per order."""
    amount = _money(amount)
    key = f"referral_commission:{order_id}"
    existing = await referral_earnings_col().find_one({"_id": key})
    if existing:
        if int(existing.get("user_id")) != int(user_id):
            raise ReferralBalanceError("Commission key belongs to another user.", "key_conflict")
        if _money(existing.get("amount_inr")) != amount:
            raise ReferralBalanceError("Commission key has a different amount.", "key_conflict")
        await users_col().update_one(
            {"user_id": user_id},
            {"$pull": {"referral_commission_credit_keys": key}},
        )
        current = await users_col().find_one({"user_id": user_id})
        if not current:
            raise ReferralBalanceError("Referrer account is missing.", "missing_user")
        return current, False

    before = await users_col().find_one_and_update(
        {
            "user_id": user_id,
            "referral_commission_credit_keys": {"$ne": key},
        },
        {
            "$inc": {
                "referral_balance": amount,
                "referral_lifetime_earned": amount,
            },
            "$addToSet": {"referral_commission_credit_keys": key},
        },
        return_document=ReturnDocument.BEFORE,
    )
    applied_now = before is not None
    current = await users_col().find_one({"user_id": user_id})
    if not current:
        raise ReferralBalanceError("Referrer account is missing.", "missing_user")
    if not applied_now and key not in current.get("referral_commission_credit_keys", []):
        raise ReferralBalanceError("Commission could not be credited.", "credit_rejected")

    if not await referral_earnings_col().find_one({"_id": key}):
        record = new_referral_earning(
            user_id,
            referred_user_id,
            order_id,
            order_amount_inr,
            commission_pct,
            amount,
            service_name,
        )
        try:
            await referral_earnings_col().insert_one(record)
        except DuplicateKeyError:
            pass
        except Exception as exc:
            if not await referral_earnings_col().find_one({"_id": key}):
                raise ReferralBalanceError(
                    "Commission balance was updated but its report is pending recovery.",
                    "ledger_pending",
                ) from exc
    await users_col().update_one(
        {"user_id": user_id},
        {"$pull": {"referral_commission_credit_keys": key}},
    )
    current = await users_col().find_one({"user_id": user_id})
    return current, applied_now


async def reverse_referral_commission_once(order_id: str) -> bool:
    """Reverse a new-system commission after its source order is refunded."""
    key = f"referral_commission:{order_id}"
    earning = await referral_earnings_col().find_one({"_id": key})
    if not earning:
        return False
    if earning.get("status") == "reversed":
        await users_col().update_one(
            {"user_id": int(earning["user_id"])},
            {"$pull": {"referral_commission_reversal_keys": key}},
        )
        return True
    amount = _money(earning.get("amount_inr"))
    user_id = int(earning["user_id"])
    result = await users_col().update_one(
        {
            "user_id": user_id,
            "referral_commission_reversal_keys": {"$ne": key},
        },
        {
            "$inc": {
                "referral_balance": -amount,
                "referral_lifetime_reversed": amount,
            },
            "$addToSet": {"referral_commission_reversal_keys": key},
        },
    )
    user = await users_col().find_one({"user_id": user_id})
    if not user:
        raise ReferralBalanceError("Referrer account is missing.", "missing_user")
    if not getattr(result, "matched_count", 0) and key not in user.get(
        "referral_commission_reversal_keys", []
    ):
        raise ReferralBalanceError("Commission reversal could not be recorded.", "reversal_failed")
    await referral_earnings_col().update_one(
        {"_id": key},
        {"$set": {
            "status": "reversed",
            "reversed_at": datetime.now(timezone.utc),
            "reversal_order_id": order_id,
        }},
    )
    await users_col().update_one(
        {"user_id": user_id},
        {"$pull": {"referral_commission_reversal_keys": key}},
    )
    return True


async def cleanup_finalized_referral_markers(limit: int = 500) -> int:
    """Retire short markers, retaining a same-wallet final receipt fence.

    Permanent receipt IDs must survive cleanup: a delayed reserve may already
    have passed its request-document read before finalization.
    """
    finalized = await referral_withdrawals_col().find({
        "status": {"$in": ["paid", "rejected", "cancelled"]},
        "operation_markers_cleaned_at": None,
    }).to_list(length=limit)
    cleaned = 0
    now = datetime.now(timezone.utc)
    for request in finalized:
        request_id = request["_id"]
        await users_col().update_one(
            {"user_id": request["user_id"]},
            {"$addToSet": {("referral_withdrawal_paid_receipts" if request["status"] == "paid"
                            else "referral_withdrawal_release_receipts"): request_id}, "$pull": {
                "referral_withdrawal_lock_keys": request_id,
                "referral_withdrawal_release_keys": request_id,
                "referral_withdrawal_paid_keys": request_id,
            }},
        )
        result = await referral_withdrawals_col().update_one(
            {"_id": request_id, "status": request["status"]},
            {"$set": {"operation_markers_cleaned_at": now}},
        )
        cleaned += int(bool(getattr(result, "matched_count", 0)))
    return cleaned


async def lock_referral_withdrawal_once(user_id: int, request_id: str, amount: float,
                                      *, require_available: bool = False) -> dict:
    amount = _money(amount)
    if type(require_available) is not bool:
        raise ReferralBalanceError("Withdrawal availability policy is invalid.", "invalid_policy")
    available = {"is_blocked": {"$ne": True}, "is_deleted": {"$ne": True}, "deleted_at": None} if require_available else {}
    before = await users_col().find_one_and_update(
        {
            "user_id": user_id,
            "referral_balance": {"$gte": amount},
            "referral_withdrawal_lock_keys": {"$ne": request_id},
            "referral_withdrawal_release_keys": {"$ne": request_id},
            "referral_withdrawal_paid_keys": {"$ne": request_id},
            "referral_withdrawal_release_receipts": {"$ne": request_id},
            "referral_withdrawal_paid_receipts": {"$ne": request_id},
            **available,
        },
        {
            "$inc": {
                "referral_balance": -amount,
                "referral_locked_balance": amount,
            },
            "$addToSet": {"referral_withdrawal_lock_keys": request_id},
        },
        return_document=ReturnDocument.BEFORE,
    )
    current = await users_col().find_one({"user_id": user_id})
    if not current:
        raise ReferralBalanceError("Customer account is missing.", "missing_user")
    if require_available and (current.get("is_blocked") or current.get("is_deleted") or current.get("deleted_at")):
        raise ReferralBalanceError("Customer account is unavailable.", "unavailable")
    if any(request_id in current.get(field, []) for field in (
            "referral_withdrawal_release_keys", "referral_withdrawal_paid_keys",
            "referral_withdrawal_release_receipts", "referral_withdrawal_paid_receipts")):
        raise ReferralBalanceError("This withdrawal is already finalized.", "finalized")
    if before is None and request_id not in current.get("referral_withdrawal_lock_keys", []):
        raise ReferralBalanceError("Referral balance is insufficient.", "insufficient")
    return current


async def release_referral_withdrawal_once(user_id: int, request_id: str, amount: float) -> dict:
    amount = _money(amount)
    await users_col().update_one(
        {
            "user_id": user_id,
            "referral_withdrawal_lock_keys": request_id,
            "referral_withdrawal_release_keys": {"$ne": request_id},
            "referral_withdrawal_paid_keys": {"$ne": request_id},
            "referral_withdrawal_release_receipts": {"$ne": request_id},
            "referral_withdrawal_paid_receipts": {"$ne": request_id},
            "referral_locked_balance": {"$gte": amount},
        },
        {
            "$inc": {
                "referral_balance": amount,
                "referral_locked_balance": -amount,
            },
            "$addToSet": {"referral_withdrawal_release_keys": request_id,
                          "referral_withdrawal_release_receipts": request_id},
        },
    )
    current = await users_col().find_one({"user_id": user_id})
    if not current:
        raise ReferralBalanceError("Customer account is missing.", "missing_user")
    if (request_id not in current.get("referral_withdrawal_release_keys", []) and
            request_id not in current.get("referral_withdrawal_release_receipts", [])):
        raise ReferralBalanceError("Withdrawal balance could not be released.", "release_failed")
    return current


async def settle_referral_withdrawal_once(user_id: int, request_id: str, amount: float) -> dict:
    amount = _money(amount)
    await users_col().update_one(
        {
            "user_id": user_id,
            "referral_withdrawal_lock_keys": request_id,
            "referral_withdrawal_release_keys": {"$ne": request_id},
            "referral_withdrawal_paid_keys": {"$ne": request_id},
            "referral_withdrawal_release_receipts": {"$ne": request_id},
            "referral_withdrawal_paid_receipts": {"$ne": request_id},
            "referral_locked_balance": {"$gte": amount},
        },
        {
            "$inc": {
                "referral_locked_balance": -amount,
                "referral_lifetime_withdrawn": amount,
            },
            "$addToSet": {"referral_withdrawal_paid_keys": request_id,
                          "referral_withdrawal_paid_receipts": request_id},
        },
    )
    current = await users_col().find_one({"user_id": user_id})
    if not current:
        raise ReferralBalanceError("Customer account is missing.", "missing_user")
    if (request_id not in current.get("referral_withdrawal_paid_keys", []) and
            request_id not in current.get("referral_withdrawal_paid_receipts", [])):
        raise ReferralBalanceError("Withdrawal could not be finalized.", "settlement_failed")
    return current
