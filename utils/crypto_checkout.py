"""Durable post-verification checkout for Binance-backed product payments."""
import logging

from database.connection import combos_col, pending_payments_col, services_col
from utils.commerce import CouponUnavailableError, WalletChargeError, charge_wallet_for_orders
from utils.delivery import attempt_fulfillment
from utils.helpers import (
    find_available_plan,
    format_price,
    plan_required_info,
)
from utils.notifications import notify_user_message

logger = logging.getLogger(__name__)


async def _wallet_only(payment: dict, context, reason: str) -> str:
    await pending_payments_col().update_one(
        {"_id": payment["_id"]},
        {"$set": {"checkout_state": "wallet_only", "checkout_error": reason}},
    )
    await notify_user_message(
        context,
        payment["user_id"],
        "✅ Your successful crypto deposit was verified and credited to your wallet. The linked order "
        f"was not charged ({reason}). Open the product again, provide any requested delivery information, "
        "then choose Wallet; do not send crypto again.",
        parse_mode=None,
    )
    return "wallet_only"


async def complete_verified_crypto_checkout(payment: dict, context) -> str:
    """Create, charge, and fulfill the purchase linked to a Binance payment.

    The payment ID is the stable checkout key, so scanner retries and Railway
    restarts cannot create or charge a duplicate order.
    """
    latest = await pending_payments_col().find_one({"_id": payment["_id"]})
    if latest:
        payment = latest
    action = payment.get("checkout_action")
    if not action:
        return "topup"
    if payment.get("checkout_state") == "completed":
        return "completed"

    if action.get("type") == "storefront_order":
        from storefronts.order_payments import (
            finish_order_payment, PaymentError, notify_payment_review, fulfillment_retry_pending,
        )
        if payment.get("checkout_state") == "needs_review":
            return "needs_review"
        try:
            order_id = await finish_order_payment("crypto", payment["_id"], context)
        except PaymentError:
            await pending_payments_col().update_one({"_id": payment["_id"]}, {"$set": {
                "checkout_state": "needs_review", "checkout_error": "store_order_source_mismatch"}})
            await notify_payment_review("crypto", payment["_id"], context)
            return "needs_review"
        state = "processing" if await fulfillment_retry_pending(order_id) else "completed"
        await pending_payments_col().update_one({"_id": payment["_id"]}, {"$set": {
            "checkout_state": state, "checkout_order_ids": [order_id], "checkout_error": None}})
        return state

    if action.get("type") == "storefront_subscription":
        from storefronts.payments import finish_subscription
        from storefronts.billing import BillingError
        if payment.get("checkout_state") == "needs_review":
            return "needs_review"
        # The adapter re-reads the payment AND wallet-credit ledger. A typed
        # transaction ID or a pending/failed provider response is never proof.
        try:
            await finish_subscription("crypto", payment["_id"], context)
        except BillingError:
            changed = await pending_payments_col().update_one({
                "_id": payment["_id"], "checkout_state": {"$ne": "needs_review"},
            }, {"$set": {"checkout_state": "needs_review", "checkout_error": "subscription_source_mismatch"}})
            if changed.modified_count:
                from config import SUPER_ADMIN_IDS
                for recipient in dict.fromkeys([payment["user_id"], *SUPER_ADMIN_IDS]):
                    try:
                        await context.bot.send_message(recipient,
                            "⚠️ Store subscription needs an owner review.\n"
                            f"Payment: {payment['_id']}\n"
                            "The verified deposit remains accounted for in the wallet; do not pay again.",
                            parse_mode=None)
                    except Exception:
                        logger.warning("Could not send subscription review notice for %s", payment["_id"])
            return "needs_review"
        await pending_payments_col().update_one({"_id": payment["_id"]}, {"$set": {
            "checkout_state": "completed", "checkout_order_ids": [], "checkout_error": None,
        }})
        return "completed"

    await pending_payments_col().update_one(
        {"_id": payment["_id"]}, {"$set": {"checkout_state": "processing"}},
    )
    payment_key = f"binance-checkout:{payment['_id']}"

    try:
        if action.get("type") == "product":
            from handlers.catalog import _create_order, find_service_by_id

            service = await find_service_by_id(services_col(), action.get("service_id"))
            plan = find_available_plan(service, action.get("plan_id"))
            if not plan:
                return await _wallet_only(payment, context, "the selected plan is no longer available")
            flow = action.get("flow") or {}
            from handlers.jio_automation import plan_jio_automation_configured
            if (
                plan_required_info(service, plan)
                and not str(flow.get("required_info_value") or "").strip()
                and not plan_jio_automation_configured(plan, service)
            ):
                return await _wallet_only(
                    payment,
                    context,
                    "required delivery information was not provided",
                )
            amount = round(float(action["quoted_final_price"]), 2)
            order_id = await _create_order(
                payment["user_id"], service, plan, flow,
                quoted_original_price=action.get("quoted_original_price"),
                quoted_final_price=amount,
                initial_status="payment_pending", payment_method="crypto",
                payment_key=payment_key, resume_existing=True,
            )
            refs = [{"order_id": order_id, "amount": amount}]
            plan_refs = [(order_id, plan["plan_id"])]

        elif action.get("type") == "combo":
            from handlers.catalog import _combo_items_match, _create_combo_orders, _get_combo_items

            combo = await combos_col().find_one({"_id": action.get("combo_id"), "is_active": True})
            if not combo:
                return await _wallet_only(payment, context, "the combo is no longer available")
            items, unavailable_reason = await _get_combo_items(combo)
            if unavailable_reason:
                return await _wallet_only(payment, context, unavailable_reason)
            if not _combo_items_match(action.get("item_ids"), items):
                return await _wallet_only(
                    payment, context, "the combo's included plan changed after payment",
                )
            # The customer pays the quote shown when the Binance request was
            # created; a later admin price edit must not change this checkout.
            quoted_combo = dict(combo)
            quoted_combo["combo_price"] = round(float(action["amount_inr"]), 2)
            pairs = await _create_combo_orders(
                payment["user_id"], quoted_combo, items,
                initial_status="payment_pending", payment_method="crypto",
                payment_key_base=payment_key, resume_existing=True,
                buyer_info_by_item=action.get("buyer_info_by_item"),
            )
            refs = [{"order_id": oid, "amount": share} for oid, _, share in pairs]
            plan_refs = [(oid, plan_id) for oid, plan_id, _ in pairs]
        else:
            return await _wallet_only(payment, context, "the saved checkout type is invalid")

        await charge_wallet_for_orders(payment["user_id"], refs, payment_key)
        fulfillment_results = []
        for order_id, plan_id in plan_refs:
            fulfillment_results.append(await attempt_fulfillment(order_id, plan_id, context))
    except (CouponUnavailableError, WalletChargeError, KeyError, TypeError, ValueError) as exc:
        logger.warning("Verified crypto checkout %s fell back to wallet: %s", payment.get("_id"), exc)
        return await _wallet_only(payment, context, str(exc) or "checkout validation failed")
    except Exception as exc:
        # Keep checkout_state=processing. The credit is idempotent and the
        # scanner/startup recovery will safely retry this same payment.
        await pending_payments_col().update_one(
            {"_id": payment["_id"]}, {"$set": {"checkout_error": str(exc)}},
        )
        logger.exception("Verified crypto checkout %s needs recovery", payment.get("_id"))
        raise

    order_ids = [order_id for order_id, _ in plan_refs]
    await pending_payments_col().update_one(
        {"_id": payment["_id"]},
        {"$set": {
            "checkout_state": "completed", "checkout_order_ids": order_ids,
            "checkout_error": None,
        }},
    )
    if len(plan_refs) == 1 and fulfillment_results[0] in {"jio_automation", "awaiting_customer_details"}:
        # The paid Fiber receipt already confirms this deposit/order and asks
        # for the next step. Do not send a second generic payment format.
        return "completed"
    amount_label = format_price(action.get("amount_inr", payment.get("amount_inr", 0)))
    if any(result == "refunded" for result in fulfillment_results):
        message = (
            f"✅ Crypto payment verified and {amount_label} was applied automatically. "
            "One or more unavailable items were refunded to your bot wallet; available items are being processed."
        )
    else:
        message = (
            f"✅ Crypto payment verified and {amount_label} was applied to your order automatically. "
            "Your order is now being processed."
        )
    await notify_user_message(context, payment["user_id"], message, parse_mode=None)
    return "completed"


async def recover_verified_crypto_checkouts(context, limit: int = 1000) -> int:
    """Resume already-credited direct crypto purchases after a restart."""
    payments = await pending_payments_col().find({
        "status": "completed",
        "checkout_action": {"$exists": True},
        "checkout_state": {"$nin": ["completed", "wallet_only"]},
    }).to_list(length=limit)
    recovered = 0
    for payment in payments:
        try:
            result = await complete_verified_crypto_checkout(payment, context)
        except Exception:
            logger.exception("Could not recover verified crypto checkout %s", payment.get("_id"))
            continue
        if result in {"completed", "wallet_only"}:
            recovered += 1
    return recovered
