"""
utils/notifications.py — Phase 8 (User side): one centralized place for
every user-facing notification type on the roadmap:

    Payment Success · Wallet Credit · Wallet Debit · Refund ·
    Payment Pending · Payment Expired · Renewal Reminder

Before this module, each of these was a hand-rolled `context.bot.send_message`
call duplicated across delivery.py / payment_scanner.py / jobs.py / admin/*.py,
each with its own emoji, wording, and error handling. Centralizing them here
means:
  - one consistent look-and-feel per notification type (same emoji/format
    everywhere that type fires, instead of drifting per call site)
  - one shared delivery helper (`_send`) instead of a `try/except: logger.warning`
    block copy-pasted at every call site
  - a Markdown-safe fallback: several of these messages embed admin-typed
    free text (service names, refund/reject reasons, ticket replies) which can
    contain a stray `*`/`_` and break Telegram's Markdown parser — previously
    only utils/jobs.py guarded against that; now every notification does.

This intentionally covers ONLY the "User" column of the Phase 8 roadmap.
Admin-side notifications (New Payment, Failed Payment, API Error, Low Stock,
etc.) are unchanged and stay where they already live (utils/delivery.py's
_notify_admins, utils/jobs.py, utils/fraud.py, utils/payment_scanner.py).
"""
import asyncio
import io
import logging
import re
from types import SimpleNamespace

from telegram.error import BadRequest, NetworkError
from telegram.ext import ContextTypes

from utils.error_log import log_error
from utils.keyboards import grid_kb, make_button, add_row, PLAN_BUTTON_PAD_WIDTH
from utils.text_limits import split_telegram_text

logger = logging.getLogger(__name__)

_DASHBOARD_BUTTON = make_button(
    "🏠 Dashboard", "menu_main", style="primary", icon_key="back",
    pad_width=PLAN_BUTTON_PAD_WIDTH,
)


def order_route(order):
    """Opt-in at order-aware call sites; main-order call contracts stay intact."""
    from storefronts.origin import has_origin
    return {"delivery_order": order} if has_origin(order) else {}


def _with_dashboard_button(reply_markup=None):
    """Every DM-style notification (payment success, wallet credit, refund,
    etc.) fires OUTSIDE of any existing menu screen — previously the user had
    no way back to the dashboard except typing /start again, which most
    people don't know to do. Appending a '🏠 Dashboard' row means the menu is
    always one tap away, no matter which notification just landed. If the
    caller already attached its own row (e.g. renewal reminder's 'Renew Now'
    button), the dashboard button is appended below it rather than replacing it.
    """
    if reply_markup is None:
        return grid_kb([_DASHBOARD_BUTTON], columns=1)
    return add_row(reply_markup, [_DASHBOARD_BUTTON])


async def _send(context: ContextTypes.DEFAULT_TYPE, user_id: int, text: str,
                 parse_mode: str | None = "Markdown", reply_markup=None,
                 disable_notification: bool = False, *, delivery_order=None,
                 _safe_errors: bool = False) -> bool:
    """Deliver a user DM and report whether Telegram accepted it.

    If Markdown parsing fails because the message embeds admin/user-typed
    free text with a stray `*` or `_`, retries once as plain text instead of
    silently dropping the notification. If the keyboard itself is rejected,
    a final text-only attempt preserves the important notification. Transient
    network failures get one short retry. Every final failure is persisted so
    the admin Security/Error Log and Railway logs show the real reason.

    Returning a boolean lets admin handlers avoid claiming "sent" when the
    wallet/order action succeeded but Telegram delivery did not.
    """
    from storefronts.transport import customer_bot, customer_markup, is_store_order, TransportError
    if is_store_order(delivery_order):
        try:
            markup = customer_markup(reply_markup)
            async with customer_bot(context, user_id, delivery_order) as bot:
                return await _send(SimpleNamespace(bot=bot), user_id, text, parse_mode,
                    markup, disable_notification, _safe_errors=True)
        except TransportError:
            await log_error("store_notification", "Store customer notification deferred",
                            detail="store_customer_delivery_unavailable")
            return False
    plain = text.replace("*", "").replace("_", "") if parse_mode else text

    async def deliver(body: str, mode, markup):
        return await context.bot.send_message(
            chat_id=user_id, text=body, parse_mode=mode, reply_markup=markup,
            disable_notification=disable_notification,
        )

    failure: Exception | None = None
    try:
        await deliver(text, parse_mode, reply_markup)
        return True
    except BadRequest as exc:
        failure = exc
        # First remove Markdown. If the same BadRequest remains, remove the
        # optional keyboard too; users should still receive the core message.
        try:
            await deliver(plain, None, reply_markup)
            return True
        except BadRequest as exc2:
            failure = exc2
            if reply_markup is not None:
                try:
                    await deliver(plain, None, None)
                    return True
                except Exception as exc3:
                    failure = exc3
        except Exception as exc2:
            failure = exc2
    except NetworkError as exc:
        failure = exc
        await asyncio.sleep(0.5)
        try:
            await deliver(text, parse_mode, reply_markup)
            return True
        except Exception as exc2:
            failure = exc2
    except Exception as exc:
        failure = exc

    error_name = type(failure).__name__ if failure else "UnknownError"
    error_text = ("Store Telegram request failed" if _safe_errors else
                  str(failure)[:500] if failure else "Unknown Telegram delivery failure")
    logger.warning("Could not notify user %s: %s: %s", user_id, error_name, error_text)
    await log_error(
        "user_notification",
        f"Telegram notification failed for user {user_id}",
        detail=f"{error_name}: {error_text}",
    )
    return False


async def notify_user_message(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                              text: str, *, parse_mode: str | None = "Markdown",
                              reply_markup=None, add_dashboard: bool = True,
                              disable_notification: bool = False, delivery_order=None) -> bool:
    """Reliable generic DM for user notifications without a dedicated type.

    Rejections, ticket status changes, referral rewards, access changes and
    promotional alerts all need the same retry/fallback/audit behaviour as
    payment notifications.  Keeping this public wrapper avoids new call sites
    bypassing the centralized delivery guarantees.
    """
    markup = _with_dashboard_button(reply_markup) if add_dashboard else reply_markup
    return await _send(
        context, user_id, text, parse_mode=parse_mode, reply_markup=markup,
        disable_notification=disable_notification,
        **({"delivery_order": delivery_order} if delivery_order is not None else {}),
    )


def build_order_processing_message(order_reference: str | None = None,
                                   product_name: str | None = None) -> str:
    """Universal acknowledgement shown after an order payment is received."""
    lines = [
        "✅ Payment Received — Order Confirmed!",
        "",
        "Your payment has been received successfully, and your order has been placed.",
    ]
    if order_reference:
        lines.append(f"🧾 Order ID: {order_reference}")
    if product_name:
        lines.append(f"📦 Product/Service: {product_name}")
    lines.extend([
        "⏳ Status: Processing",
        "",
        "Your order is currently being processed. You will receive the delivery details here once your order is completed.",
        "",
        "The admin may contact you if any additional information is required.",
        "",
        "Thank you for your order! ❤️",
    ])
    return "\n".join(lines)


async def remember_order_processing_message(order_id: str, user_id: int, message,
                                           *, orders_factory) -> bool:
    """Anchor one private order receipt so Jio can enrich it in place.

    A combo receipt is intentionally not an individual order's message: one
    child must never overwrite the confirmation for the other paid children.
    Failure to save UI metadata cannot undo or repeat an applied payment.
    """
    message_id = getattr(message, "message_id", None)
    chat_id = getattr(getattr(message, "chat", None), "id", None)
    if (not isinstance(order_id, str) or not order_id or "," in order_id
            or type(user_id) is not int or user_id <= 0
            or type(message_id) is not int or message_id <= 0
            or type(chat_id) is not int or chat_id != user_id):
        return False
    try:
        try:
            bot_id = message.get_bot().id
        except (AttributeError, RuntimeError):
            bot_id = None
        result = await orders_factory().update_one(
            {"_id": order_id, "user_id": user_id,
             "status": {"$in": ["pending", "processing"]}},
            {"$set": {"processing_notice_chat_id": chat_id,
                      "processing_notice_message_id": message_id,
                      **({"processing_notice_bot_id": bot_id} if isinstance(bot_id, int) and not isinstance(bot_id, bool) else {})}},
        )
        return bool(result.matched_count)
    except Exception:
        logger.warning("Could not remember processing receipt for order %s", order_id)
        return False


def build_jio_order_processing_message(order_id: str, product_name: str,
                                       mobile: str, *, app_label: str,
                                       duration: str | None = None,
                                       amount_text: str | None = None,
                                       quantity: int = 1,
                                       orders_ahead: int | None,
                                       otp_eta: tuple[int, int]) -> str:
    """One concise payment confirmation and truthful Jio queue update."""
    product = product_name + (f" · {duration}" if duration else "")
    lines = [
        "✅ Payment received — Order confirmed", "",
        f"🧾 Order ID: {order_id}",
        f"📦 Product: {product}",
    ]
    quantity_text = f"Quantity: {max(1, int(quantity or 1))}"
    lines.append(f"💰 Paid: {amount_text} · {quantity_text}" if amount_text else f"🔢 {quantity_text}")
    lines.extend([
        f"📱 Mobile: {mobile}",
        f"⚙️ Status: Processing · Automatic {app_label} setup", "",
    ])
    if orders_ahead is None:
        lines.append("⏳ Queue position and OTP estimate: updating.")
    else:
        ahead = max(0, int(orders_ahead))
        lines.extend([
            f"⏳ Queue position: #{ahead + 1} · Orders ahead: {ahead}",
            f"Estimated OTP request: about {otp_eta[0]}–{otp_eta[1]} minutes.",
        ])
    lines.extend([
        "Activation after OTP: usually 2–4 minutes.", "",
        "Please wait. Send the 6-digit Jio OTP only when this bot asks for it.",
    ])
    return "\n".join(lines)


async def notify_jio_order_queued(context, order: dict, text: str, *, reply_markup=None):
    """Replace a private checkout receipt instead of sending a second format.

    Only a confirmed missing message permits a replacement send. In particular,
    an ambiguous network/edit failure must not intentionally create duplicates.
    """
    from storefronts.transport import is_store_order, customer_bot, customer_markup
    if is_store_order(order):
        async with customer_bot(context, order["user_id"], order) as bot:
            anchor = dict(order)
            if order.get("processing_notice_bot_id") != bot.id:
                anchor.pop("processing_notice_message_id", None)
            return await _jio_order_notice(bot, anchor, text, customer_markup(reply_markup))
    return await _jio_order_notice(context.bot, order, text, reply_markup)


async def _jio_order_notice(bot, order, text, reply_markup):
    user_id = order["user_id"]
    message_id = order.get("processing_notice_message_id")
    if (type(message_id) is int and message_id > 0
            and type(order.get("processing_notice_chat_id")) is int
            and order["processing_notice_chat_id"] == user_id):
        try:
            return await bot.edit_message_text(
                chat_id=user_id, message_id=message_id, text=text,
                parse_mode=None, reply_markup=reply_markup,
            )
        except BadRequest as exc:
            reason = str(exc).lower()
            if "message is not modified" in reason:
                return None
            if "message to edit not found" not in reason:
                raise
    return await bot.send_message(
        chat_id=user_id, text=text, parse_mode=None, reply_markup=reply_markup,
    )


async def notify_order_delivered(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                                 details_block: str, expiry_text: str | None,
                                 reply_markup=None, parse_mode: str | None = "Markdown",
                                 *, order_id: str | None = None,
                                 product_name: str | None = None,
                                 quantity: int = 1,
                                 amount_text: str | None = None,
                                 telegram_login_pending: bool = False,
                                 activation_mobile: str | None = None,
                                 resume_phase: str = "message",
                                 return_phase: bool = False, delivery_order=None):
    """Send a clean, self-identifying delivery receipt and its credentials.

    Normal callers still receive a boolean.  Durable order-retry callers may
    request ``(delivered, next_phase)`` so a large delivery whose summary was
    accepted but TXT upload failed can resume at the document phase without
    intentionally sending the summary twice.
    """
    def outcome(delivered: bool, next_phase: str):
        return (delivered, next_phase) if return_phase else delivered

    lines = [
        "📦 Telegram account assigned — login pending"
        if telegram_login_pending else "✅ Order Delivered Successfully!", "",
    ]
    if order_id:
        lines.append(f"🧾 Order ID: {order_id}")
    if product_name:
        lines.append(f"🛍 Product: {product_name}")
    if activation_mobile:
        from utils.jio_order_display import full_mobile
        mobile = full_mobile(activation_mobile)
        if mobile:
            lines.append(f"📱 Mobile: {mobile}")
    lines.append(f"🔢 Quantity: {max(1, int(quantity or 1))}")
    if amount_text:
        lines.append(f"💰 Amount Paid: {amount_text}")
    lines.extend([
        f"📅 Valid Until: {expiry_text}" if expiry_text else "📅 Validity: Permanent",
        "",
        "🔐 Assigned Account Details" if telegram_login_pending else "🔐 Delivery Details",
        details_block,
    ])
    if telegram_login_pending:
        lines.append("")
        if quantity > 1:
            lines.append(
                f"Account 1/{quantity} is shown above. The next account will unlock "
                "after the current account's code is retrieved."
            )
        lines.extend([
            "To get the login code, enter the assigned phone in the official Telegram app "
            "and request a code there. Then tap Get Telegram OTP below. The bot reads "
            "Telegram's code; it cannot generate one before you request login.",
            "Your purchased account(s) stay reserved for this order. If no code arrives, retry or contact support.",
        ])
    text = "\n".join(lines)
    if len(text) <= 3800 and len(details_block) <= 2800:
        delivered = await _send(
            context,
            user_id,
            text,
            parse_mode=parse_mode,
            reply_markup=_with_dashboard_button(reply_markup),
            **({"delivery_order": delivery_order} if delivery_order is not None else {}),
        )
        return outcome(delivered, "sent" if delivered else "message")

    # Large multi-quantity deliveries are safer as an attachment: Telegram's
    # message limit must never truncate a credential halfway through.
    lines[-1] = "The complete delivery list is attached as a TXT file."
    if resume_phase != "document":
        summary_sent = await _send(
            context,
            user_id,
            "\n".join(lines),
            parse_mode=parse_mode,
            reply_markup=_with_dashboard_button(reply_markup),
            **({"delivery_order": delivery_order} if delivery_order is not None else {}),
        )
        if not summary_sent:
            return outcome(False, "message")
    safe_id = re.sub(r"[^A-Za-z0-9_-]+", "_", order_id or "order")[:80]
    document = io.BytesIO(details_block.encode("utf-8"))
    document.name = f"{safe_id}_delivery.txt"
    async def send_document():
        from storefronts.transport import customer_bot
        async with customer_bot(context, user_id, delivery_order) as bot:
            return await bot.send_document(chat_id=user_id, document=document,
                caption=f"🔐 Delivery Details — {order_id or 'Your order'}")
    try:
        await send_document()
        return outcome(True, "sent")
    except NetworkError:
        await asyncio.sleep(0.5)
        try:
            document.seek(0)
            await send_document()
            return outcome(True, "sent")
        except Exception as exc:
            failure = exc
    except Exception as exc:
        failure = exc
    logger.warning("Could not send delivery file for order %s: %s", order_id, failure)
    await log_error(
        "user_notification",
        f"Telegram delivery file failed for order {order_id or 'unknown'}",
        detail=f"{type(failure).__name__}: {str(failure)[:500]}",
    )
    return outcome(False, "document")


async def notify_payment_success(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                                 details_block: str, expiry_text: str | None,
                                 reply_markup=None) -> bool:
    """Backward-compatible alias for older call sites."""
    validity_line = f"⏳ Valid Until: {expiry_text}" if expiry_text else "⏳ Validity: Permanent"
    return await _send(
        context,
        user_id,
        f"✅ Order Delivered Successfully!\n\n{details_block}\n\n{validity_line}",
        reply_markup=_with_dashboard_button(reply_markup),
    )


async def notify_wallet_credit(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                                amount_text: str, reason: str | None = None, emoji: str = "💰") -> bool:
    """Money added to the user's wallet — top-up approval, auto-detected
    crypto deposit, late-payment manual credit, or an admin credit/bonus."""
    extra = f"\nReason: {reason}" if reason else ""
    text = f"{emoji} *Wallet Credited*\n\n{amount_text} has been added to your wallet.{extra}"
    return await _send(context, user_id, text, reply_markup=_with_dashboard_button())


async def notify_wallet_debit(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                               amount_text: str, reason: str | None = None) -> bool:
    """Money removed from the user's wallet by an admin (e.g. a correction)."""
    extra = f"\nReason: {reason}" if reason else ""
    text = f"💸 *Wallet Debited*\n\n{amount_text} has been deducted from your wallet.{extra}"
    return await _send(context, user_id, text, reply_markup=_with_dashboard_button())


async def notify_refund(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                         amount_text: str, service_name: str | None = None, *,
                         order_id: str | None = None, quantity: int = 1,
                         payment_method: str | None = None,
                         paid_amount_text: str | None = None,
                         reason: str | None = None, activation_mobile: str | None = None,
                         delivery_order=None) -> bool:
    """An order was refunded back to the wallet (admin-initiated, or an
    automatic refund when auto/shared delivery couldn't fulfil the order)."""
    lines = ["↩️ *Refund Processed*", ""]
    if order_id:
        lines.append(f"🧾 Order ID: {order_id}")
    if service_name:
        lines.append(f"🛍 Product: {service_name}")
    if activation_mobile:
        from utils.jio_order_display import full_mobile
        mobile = full_mobile(activation_mobile)
        if mobile:
            lines.append(f"📱 Mobile: {mobile}")
    lines.append(f"🔢 Quantity: {max(1, int(quantity or 1))}")
    if payment_method:
        lines.append(f"💳 Paid via: {payment_method.upper()}")
    if paid_amount_text:
        lines.append(f"💰 Order amount: {paid_amount_text}")
    lines.append(f"💸 Refunded to wallet: {amount_text}")
    if reason:
        lines.append(f"📝 Reason: {reason}")
    lines.extend(["", "✅ Refund status: Completed"])
    text = "\n".join(lines)
    return await _send(context, user_id, text, reply_markup=_with_dashboard_button(),
                       **({"delivery_order": delivery_order} if delivery_order is not None else {}))


async def notify_payment_pending(context: ContextTypes.DEFAULT_TYPE, user_id: int, text: str) -> bool:
    """A checkpoint/urgency nudge while a crypto deposit is still awaited."""
    return await _send(context, user_id, text, reply_markup=_with_dashboard_button())


async def notify_payment_expired(context: ContextTypes.DEFAULT_TYPE, user_id: int, text: str) -> bool:
    """A pending crypto payment request timed out without a matching deposit."""
    return await _send(context, user_id, text, reply_markup=_with_dashboard_button())


async def notify_renewal_reminder(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                                   text: str, reply_markup=None) -> bool:
    """3-days-before and expiry-day nudges to renew a subscription (with a
    Renew Now button)."""
    return await _send(
        context, user_id, text, parse_mode=None,
        reply_markup=_with_dashboard_button(reply_markup),
    )


async def notify_order_rejected(context: ContextTypes.DEFAULT_TYPE, user_id: int,
                                service_name: str, reason: str, *, delivery_order=None) -> bool:
    """Tell a buyer that an order was rejected, with reliable fallbacks."""
    text = (
        f"❌ *Order Rejected*\n\nYour order for *{service_name}* was rejected.\n"
        f"Reason: {reason}\n\nPlease contact support if you believe this is a mistake."
    )
    return await _send(context, user_id, text, reply_markup=_with_dashboard_button(),
                       **({"delivery_order": delivery_order} if delivery_order is not None else {}))
