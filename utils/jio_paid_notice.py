"""At-most-once Fiber paid DMs with durable, bot-scoped in-place enrichment."""
from __future__ import annotations

import hashlib
import html
import json
import uuid
from datetime import datetime, timedelta, timezone

from pymongo import ReturnDocument
from telegram.error import BadRequest, Forbidden, RetryAfter

from utils.helpers import format_price
from utils.jio_order_display import fiber_status, mobile_line, private_display_order
from utils.keyboards import grid_kb, make_button
from utils.user_identity import admin_identity_html

_SOURCE_FIELDS = ("buyer_info", "status", "jio_details_state", "jio_automation_state",
                  "jio_automation_fallback_reason", "jio_activated_mobile",
                  "jio_automation_job_id", "fiber_paid_notice_request_version")


def _revision(order: dict) -> str:
    data = {key: order.get(key) for key in _SOURCE_FIELDS}
    return hashlib.sha256(json.dumps(data, sort_keys=True, default=str).encode()).hexdigest()


async def notify_fiber_paid_order(context, order: dict, *, orders_factory, recipients,
                                users_factory, can_view_customer) -> None:
    col = orders_factory()
    order_id = order["_id"]
    await col.update_one({"_id": order_id}, {"$set": {"fiber_paid_notice_pending": True},
                                               "$inc": {"fiber_paid_notice_request_version": 1}})
    now = datetime.now(timezone.utc)
    lease = uuid.uuid4().hex
    current = await col.find_one_and_update(
        {"_id": order_id, "$or": [{"fiber_paid_notice_lock_until": None},
                                   {"fiber_paid_notice_lock_until": {"$lte": now}}]},
        {"$set": {"fiber_paid_notice_lock": lease,
                  "fiber_paid_notice_lock_until": now + timedelta(minutes=2)}},
        return_document=ReturnDocument.AFTER,
    )
    if current is None:
        return
    anchors = dict(current.get("fiber_paid_notice_messages") or {})
    bot_id = getattr(context.bot, "id", None)
    if type(bot_id) is not int:
        bot_id = None
    pending = False
    delivered = set(current.get("admin_new_order_notice_recipient_ids") or [])
    legacy = bool(current.get("admin_new_order_notice_sent_at")) and not anchors
    try:
        try:
            buyer = await users_factory().find_one({"user_id": current["user_id"]}) or {}
        except Exception:
            buyer = {}  # Optional profile lookup must not suppress a paid alert.
        for recipient in recipients:
            # Reload inside the shared lease: a delayed old checkout snapshot
            # must never overwrite a saved replacement or terminal order.
            current = await col.find_one({"_id": order_id, "fiber_paid_notice_lock": lease})
            if current is None:
                return
            snapshot = {key: current.get(key) for key in _SOURCE_FIELDS}
            # Another identical refresh is a durable request, not a content
            # change. It must survive final clearing, but must not suppress
            # the one sender currently holding this lease.
            content_snapshot = {key: value for key, value in snapshot.items()
                                if key != "fiber_paid_notice_request_version"}
            identity = (admin_identity_html(current["user_id"], buyer.get("full_name"), buyer.get("username"))
                        if await can_view_customer(recipient) else "Customer: Hidden by owner")
            display_order = await private_display_order(current, include_job_state=True)
            status = fiber_status(display_order)
            delivery = "Manual review" if status == "Manual review required" else "Automatic Jio activation"
            text = ("🛒 New Paid Order\n\n"
                    f"Order: <code>{html.escape(str(order_id))}</code>\n"
                    f"Service: {html.escape(str(current.get('service_name') or 'Jio Fiber activation'))}\n"
                    f"Quantity: {max(1, int(current.get('quantity') or 1))}\n"
                    f"Amount: {format_price(current.get('final_price', 0))}\n"
                    f"Payment: {html.escape(str(current.get('payment_method') or 'Unknown').upper())}\n"
                    f"Delivery: {delivery}\nStatus: {status}\n"
                    f"{html.escape(mobile_line(display_order))}\n{identity}")
            markup = grid_kb([
                make_button("🔎 Open Order", f"order_view:{order_id}", style="primary"),
                *([make_button("💬 Open Support Topic", f"order_msg:{order_id}", style="primary")]
                  if await can_view_customer(recipient) else []),
            ], columns=1)
            digest = hashlib.sha256(text.encode()).hexdigest()
            revision = _revision(display_order)
            key = str(recipient)
            anchor = anchors.get(key)
            if anchor is None and (legacy or recipient in delivered):
                # Bot API has no arbitrary chat history lookup. Do not repost
                # an older paid alert whose message id was never retained.
                continue
            if anchor and (anchor.get("bot_id") != bot_id or anchor.get("chat_id") != recipient):
                continue
            if anchor and anchor.get("state") in {"sending", "unknown", "missing", "blocked"}:
                continue
            if anchor and anchor.get("digest") == digest:
                anchor["revision"] = revision
                continue
            if anchor is None:
                if bot_id is None:
                    pending = True
                    continue
                anchor = {"bot_id": bot_id, "chat_id": recipient, "state": "sending"}
                anchors[key] = anchor
                owned = await col.update_one({"_id": order_id, "fiber_paid_notice_lock": lease,
                    "fiber_paid_notice_lock_until": {"$gt": datetime.now(timezone.utc)}, **content_snapshot},
                    {"$set": {"fiber_paid_notice_messages": anchors,
                              "fiber_paid_notice_lock_until": datetime.now(timezone.utc) + timedelta(minutes=2)}})
                if not owned.matched_count:
                    return
                try:
                    sent = await context.bot.send_message(chat_id=recipient, text=text,
                                                          parse_mode="HTML", reply_markup=markup)
                    anchor.update(message_id=sent.message_id, state="sent", digest=digest, revision=revision)
                    delivered.add(recipient)
                except RetryAfter:
                    anchors.pop(key, None)  # An explicit throttle did not send.
                    pending = True
                except (BadRequest, Forbidden):
                    anchor["state"] = "blocked"
                except Exception:
                    # A timeout could have sent the message. Never resend it.
                    anchor["state"] = "unknown"
            else:
                owned = await col.update_one({"_id": order_id, "fiber_paid_notice_lock": lease,
                    "fiber_paid_notice_lock_until": {"$gt": datetime.now(timezone.utc)}, **content_snapshot},
                    {"$set": {"fiber_paid_notice_lock_until": datetime.now(timezone.utc) + timedelta(minutes=2)}})
                if not owned.matched_count:
                    return
                try:
                    await context.bot.edit_message_text(chat_id=recipient, message_id=anchor["message_id"],
                                                        text=text, parse_mode="HTML", reply_markup=markup)
                    anchor["digest"] = digest
                    anchor["revision"] = revision
                except BadRequest as exc:
                    reason = str(exc).lower()
                    if "message is not modified" in reason:
                        anchor["digest"] = digest
                        anchor["revision"] = revision
                    elif "message to edit not found" in reason or "message can't be edited" in reason:
                        anchor["state"] = "missing"
                    else:
                        pending = True
                except Forbidden:
                    anchor["state"] = "blocked"
                except Exception:
                    pending = True
            await col.update_one({"_id": order_id, "fiber_paid_notice_lock": lease}, {"$set": {
                "fiber_paid_notice_messages": anchors,
                "admin_new_order_notice_recipient_ids": sorted(delivered)}})
            # Only clear pending for exactly the state that was rendered.
            await col.update_one({"_id": order_id, "fiber_paid_notice_lock": lease, **snapshot},
                                 {"$set": {"fiber_paid_notice_pending": pending}})
        latest = await col.find_one({"_id": order_id, "fiber_paid_notice_lock": lease})
        if latest is None:
            return
        latest_revision = _revision(await private_display_order(latest, include_job_state=True))
        pending = pending or any(
            item.get("state") == "sent" and item.get("bot_id") == bot_id
            and item.get("chat_id") in recipients and item.get("revision") != latest_revision
            for item in anchors.values()
        )
        if not pending:
            await col.update_one({"_id": order_id, "fiber_paid_notice_lock": lease},
                                 {"$set": {"admin_new_order_notice_sent_at": now}})
        if recipients:
            latest_snapshot = {key: latest.get(key) for key in snapshot}
            await col.update_one({"_id": order_id, "fiber_paid_notice_lock": lease, **latest_snapshot},
                                 {"$set": {"fiber_paid_notice_pending": pending,
                                           "fiber_paid_notice_messages": anchors}})
    finally:
        await col.update_one({"_id": order_id, "fiber_paid_notice_lock": lease},
                             {"$unset": {"fiber_paid_notice_lock": "", "fiber_paid_notice_lock_until": ""}})
