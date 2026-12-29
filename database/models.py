"""
database/models.py — dict-factory functions for every document type + DEFAULT_SETTINGS.

These are plain-dict factories (no ORM) matching the exact schema used by `motor`.
Always use these factories when inserting new documents so every doc has a
consistent, complete shape.
"""
import math
import uuid
from datetime import datetime, timezone, timedelta


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


# --- users ---
def new_user(user_id: int, username: str | None, full_name: str, referred_by: int | None = None) -> dict:
    return {
        "user_id": user_id,
        "username": username or "",
        "username_key": (username or "").casefold(),
        "full_name": full_name,
        "tag": "Browser",
        "language": "en",
        "preferred_currency": None,  # None = not chosen yet -> user is prompted on /start
        # Admin tools may pre-create a customer row before that person opens
        # the bot.  The start handler flips this atomically so the optional
        # admin notice is emitted only for the real first /start.
        "has_started_bot": False,
        "wallet_balance": 0.0,
        # Stable operation markers make credits exactly-once even if Railway
        # restarts between the balance update and wallet-ledger insert.
        "wallet_credit_keys": [],
        # Debit and compensation markers make order charging recoverable when
        # Railway restarts between the balance update and order activation.
        "wallet_debit_keys": [],
        "wallet_rollback_keys": [],
        "order_refund_stat_keys": [],
        "completed_order_stat_keys": [],
        "wallet_frozen": False,  # Phase 2: admin can freeze a wallet to block spending/top-ups
        "admin_notes": [],  # Phase 3: private admin-only notes, list of {text, admin_id, at}
        "fraud_score": 0.0,  # Phase 4: cumulative fraud/risk score (see utils/fraud.py)
        "fraud_alerted": False,  # True once an admin has been alerted for the CURRENT threshold breach
        "referred_by": referred_by,
        "referral_count": 0,
        "referral_signup_count_keys": [],
        # Withdrawable lifetime commissions are intentionally separate from
        # the shopping wallet. Signup/first-order bonuses still use wallet_balance.
        "referral_balance": 0.0,
        "referral_locked_balance": 0.0,
        "referral_lifetime_earned": 0.0,
        "referral_lifetime_withdrawn": 0.0,
        "referral_lifetime_reversed": 0.0,
        "referral_commission_credit_keys": [],
        "referral_commission_reversal_keys": [],
        "referral_withdrawal_lock_keys": [],
        "referral_withdrawal_release_keys": [],
        "referral_withdrawal_paid_keys": [],
        "first_completed_order_id": None,
        "is_blocked": False,
        "is_admin": False,
        "admin_role": None,
        # Owner-editable staff scope. Newly promoted providers start with
        # order permission but zero services until the owner assigns them.
        "admin_permissions": [],
        "admin_service_ids": [],
        "admin_full_owner_access": False,
        "admin_can_view_customer_details": False,
        "admin_receive_service_notifications": True,
        "joined_at": now_utc(),
        "last_active": now_utc(),
        "total_spent": 0.0,
        "order_count": 0,
        # Customer CRM. vip_tier is recalculated from lifetime purchases;
        # vip_manual_tier lets an admin deliberately override that result.
        "vip_tier": "regular",
        "vip_manual_tier": None,
        "customer_tags": [],
    }


# --- services ---
def new_plan(name: str, price: float, duration: str, original_price: float | None = None,
             stock: int | None = None, warranty: str = "No warranty",
             delivery_type: str = "Account", delivery_mode: str = "manual",
             description: str = "") -> dict:
    return {
        "plan_id": uuid.uuid4().hex[:8],
        "name": name,
        "price": price,
        # Cost is deliberately separate from selling price. Zero means the
        # owner has not supplied a reliable cost yet; profit reports expose it
        # as unknown rather than inventing margin.
        "unit_cost": 0.0,
        "original_price": original_price if original_price is not None else price,
        "duration": duration,
        "is_flash_sale": False,
        "flash_sale_ends": None,
        "stock": stock,  # None = unlimited, 0 = sold out
        "warranty": warranty,
        "delivery_type": delivery_type,
        "description": description,
        "is_active": True,
        "archived_at": None,
        "delivery_mode": delivery_mode,  # manual | auto | shared
        "stock_pool": [],
        "shared_credentials": [],
        # Optional human-assisted one-time code flow. Automatic/shared stock
        # is delivered immediately; the buyer can then request a login OTP or
        # another admin-supplied code without turning the order into manual
        # delivery. The actual one-time code is never persisted.
        "assisted_access": {
            "enabled": False,
            "code_label": "Login OTP",
        },
        # Short-lived, order-keyed inventory claims.  Fulfillment moves auto
        # credentials (or records a shared/manual claim) here in the same
        # atomic service-document write that mutates inventory.  The entry is
        # removed only after the order durably records the assignment.
        "fulfillment_reservations": [],
        # Legacy plans and new plans inherit the service-level question by
        # default.  An owner can disable it for one plan or save a custom
        # question without changing every other plan in the service.
        "required_info_mode": "inherit",  # inherit | disabled | custom
        "required_info": "",
        # Optional local-device automation. Disabled for every existing/new
        # plan until the owner enables it from that plan's admin screen. The
        # hosted bot only queues encrypted work; a separately configured
        # Windows worker performs the MyJio/Jio STB steps.
        "jio_automation": {
            "enabled": False,
            "profile": "jio_hotstar_registered_number_v1",
            "target_app": "jiohotstar",
            "clear_app_data": True,
            "open_app": True,
        },
    }


def new_service(name: str, description: str = "", price: float = 0.0, duration: str = "",
                 delivery_template: str = "", required_info: str = "", category_id: str | None = None) -> dict:
    return {
        # Keep service IDs callback-safe.  Letting Mongo generate an ObjectId
        # makes the ID a string in Telegram callback_data, which will no longer
        # match the ObjectId when it is queried on the next button press.
        "_id": uuid.uuid4().hex[:10],
        "name": name,
        "description": description,
        "price": price,
        "original_price": price,
        "duration": duration,
        "category_id": category_id,  # None = uncategorized (shown in legacy flat list)
        # Root services keep this null. Sub-services are normal service
        # documents linked to one root, so their plans/inventory can reuse all
        # existing checkout and delivery logic without ever mixing arrays.
        "parent_service_id": None,
        "parent_service_name": None,
        "parent_is_active": True,
        "plans": [],
        "delivery_template": delivery_template,
        # Manual delivery bodies are literal and never perform credential
        # placeholder replacement. Existing services fall back to the legacy
        # delivery_template until an admin saves this dedicated field.
        "manual_delivery_template": delivery_template,
        "required_info": required_info,
        "is_active": True,
        "archived_at": None,
        "is_flash_sale": False,
        "flash_sale_ends": None,
        "image_file_id": None,
        "icon_emoji_id": None,
        "total_sold": 0,
        "completed_sale_keys": [],
        "created_at": now_utc(),
    }


# --- Browser-free YouTube Family invitation-link inventory ---
def new_youtube_family_manager(*, email: str, label: str, encrypted_password: str,
                               premium_expires_at: datetime, created_by: int) -> dict:
    now = now_utc()
    return {
        "_id": f"YFM-{uuid.uuid4().hex[:12].upper()}",
        "email": email,
        "email_normalized": email.casefold(),
        "label": " ".join(str(label or email).split())[:80],
        "encrypted_password": encrypted_password,
        "premium_expires_at": premium_expires_at,
        "enabled": True,
        "status": "active",  # active | expired | deleted
        "expiry_reminded_at": None,
        "deleted_at": None,
        "created_by": int(created_by),
        "created_at": now,
        "updated_at": now,
    }


def new_youtube_family_link(*, manager_id: str, url: str,
                            created_by: int) -> dict:
    now = now_utc()
    return {
        "_id": f"YFL-{uuid.uuid4().hex[:14].upper()}",
        "manager_id": manager_id,
        "url": url,
        "url_key": url.strip(),
        # available | pending | awaiting_admin | accepted |
        # cancellation_pending | cancelled | expired
        "status": "available",
        "assignment_key": None,
        "subscription_id": None,
        "order_id": None,
        "user_id": None,
        "customer_gmail": None,
        "cycle_number": None,
        "total_months": None,
        "delivered_at": None,
        "acceptance_deadline": None,
        "customer_notified_at": None,
        "customer_notification_attempts": 0,
        "customer_notification_next_at": now,
        "customer_notification_locked_until": None,
        "google_expires_at": now + timedelta(days=14),
        "reminders_sent": [],
        "customer_joined_at": None,
        "join_issue": None,
        "deadline_admin_notified_at": None,
        "admin_verification_notified_at": None,
        "admin_verification_attempts": 0,
        "admin_verification_next_at": now,
        "admin_verification_locked_until": None,
        "admin_verified_at": None,
        "admin_verified_by": None,
        "cancelled_at": None,
        "created_by": int(created_by),
        "created_at": now,
        "updated_at": now,
    }


def new_youtube_family_subscription(*, order_id: str, user_id: int,
                                    service_id: str, plan_id: str,
                                    gmail: str, total_months: int) -> dict:
    now = now_utc()
    return {
        "_id": f"YFS-{order_id}",
        "order_id": order_id,
        "user_id": int(user_id),
        "service_id": service_id,
        "plan_id": plan_id,
        "gmail": gmail,
        "gmail_normalized": gmail.casefold(),
        "total_months": max(1, int(total_months)),
        "completed_months": 0,
        "current_cycle": 1,
        # awaiting_acceptance | active | missed | stock_wait | completed | refunded
        "state": "awaiting_acceptance",
        "active_link_id": None,
        "active_manager_id": None,
        "next_cycle_at": None,
        "stock_alerted_at": None,
        "started_at": None,
        "last_assignment_key": None,
        "created_at": now,
        "updated_at": now,
        "completed_at": None,
    }


# --- categories ---
def new_category(name: str, emoji: str = "📦", icon_custom_emoji_id: str | None = None,
                  style: str = "primary", sort_order: int = 0) -> dict:
    """A product category, e.g. 'CapCut', 'ChatGPT'.

    icon_custom_emoji_id: Telegram custom-emoji sticker ID (Bot API 9.4+). Only
    renders if the bot owner has an active Telegram Premium subscription (or the
    bot purchased a Fragment username) — see utils/keyboards.py::make_button.
    `emoji` is always kept as a plain-unicode fallback so the category still
    looks right on older clients / if Premium ever lapses.
    style: 'primary' (blue) | 'success' (green) | 'danger' (red) — Bot API 9.4
    button background color, the only 3 values Telegram currently supports.
    """
    return {
        "_id": uuid.uuid4().hex[:10],
        "name": name,
        "emoji": emoji,
        "icon_custom_emoji_id": icon_custom_emoji_id,
        "style": style,
        "sort_order": sort_order,
        "is_active": True,
        "created_at": now_utc(),
    }


def new_shared_credential(credential: str, max_slots: int = 5) -> dict:
    return {
        "cred_id": uuid.uuid4().hex[:8],
        "credential": credential,
        "max_slots": max_slots,
        "slots_used": 0,
        "is_active": True,
        "disabled_at": None,
        "last_replaced_at": None,
        "added_at": now_utc(),
    }


def new_telegram_account(phone: str, encrypted_session: str, service_id: str,
                         plan_id: str, added_by: int,
                         authorization_hashes: list[int] | None = None,
                         last_otp_message_id: int = 0,
                         encrypted_2fa: str | None = None,
                         country: str = "Unknown",
                         created_year: int | None = None,
                         account_age_years: int | None = None,
                         spam_status: str = "unknown",
                         metadata_checked_at=None) -> dict:
    """Encrypted Telegram account inventory record.

    ``authorization_hashes`` is the historical baseline captured at onboarding.
    Logout from Bot revokes only the collector authorization, then closes OTP
    access and removes its encrypted session; buyer phone sessions are untouched.
    """
    return {
        "_id": f"TGAC-{uuid.uuid4().hex[:10].upper()}",
        "phone": phone,
        "encrypted_session": encrypted_session,
        "encrypted_2fa": encrypted_2fa,
        "service_id": service_id,
        "plan_id": plan_id,
        "status": "available",  # available | assigned | disabled
        "order_id": None,
        "assigned_user_id": None,
        "assigned_at": None,
        "added_by": added_by,
        "added_at": now_utc(),
        "authorization_hashes": authorization_hashes or [],
        "last_otp_message_id": int(last_otp_message_id or 0),
        "last_otp_at": None,
        "country": country or "Unknown",
        "created_year": created_year,
        "account_age_years": account_age_years,
        "spam_status": spam_status,
        "metadata_checked_at": metadata_checked_at,
        "buyer_logout_enabled": False,
        "buyer_access_closed": False,
        "buyer_logged_out_at": None,
    }


# --- orders ---
def new_order(user_id: int, service_id: str, service_name: str, original_price: float,
              final_price: float, discount: float = 0.0, coupon_code: str | None = None,
              plan_id: str | None = None, buyer_info: str | None = None,
              status: str = "pending", payment_method: str | None = None,
              payment_key: str | None = None, quantity: int = 1) -> dict:
    try:
        quantity = max(1, int(quantity))
    except (TypeError, ValueError, OverflowError):
        quantity = 1
    doc = {
        "_id": f"ORD-{uuid.uuid4().hex[:10].upper()}",
        "user_id": user_id,
        "plan_id": plan_id,
        "buyer_info": buyer_info,
        "service_id": service_id,
        "service_name": service_name,
        # Filled for Sub-service purchases. Root-service and legacy orders
        # keep these null while retaining their existing service_id fields.
        "main_service_id": None,
        "main_service_name": None,
        "subservice_id": None,
        "subservice_name": None,
        "original_price": original_price,
        "quantity": quantity,
        "unit_price_snapshot": round(float(original_price) / quantity, 2),
        "discount": discount,
        "points_used": 0,
        "final_price": final_price,
        "unit_cost_snapshot": 0.0,
        "gateway_fee_snapshot": 0.0,
        "estimated_profit": None,
        "coupon_code": coupon_code,
        # payment_pending -> pending -> processing -> completed
        #                             \-> refund_processing -> refunded
        # payment_failed/rejected are terminal without delivery.
        "status": status,
        "payment_method": payment_method,
        # Sparse-unique at DB level. A Telegram double-tap/retry with the same
        # checkout key therefore cannot create a second payable order.
        "payment_key": payment_key,
        "paid_at": None,
        "payment_verified_by_admin_id": None,
        "payment_error": None,
        "stock_reserved": False,
        "stock_restored": False,
        "assigned_admin_id": None,
        "fulfillment_started_at": None,
        "fulfillment_mode": None,
        "fulfillment_duration": None,
        "jio_automation_job_id": None,
        "jio_automation_state": None,
        "jio_automation_completed_at": None,
        "jio_automation_fallback_reason": None,
        "refund_started_at": None,
        "refunded_at": None,
        "refund_reason": None,
        "refund_amount": None,
        "rejected_at": None,
        "rejected_by_admin": False,
        "rejected_by_admin_id": None,
        "buyer_stats_counted": False,
        "service_sale_counted": False,
        "referral_effects": [],
        "completion_is_first_order": None,
        "completion_side_effects_state": None,
        "screenshot_file_id": None,
        "account_details": None,
        # Filled for shared-mode orders so one broken shared account can be
        # replaced/refunded for exactly the buyers who received it. Legacy
        # orders are still matched safely by their stored account_details.
        "shared_credential_id": None,
        "shared_last_replacement_key": None,
        # Populated when one defective shared credential is replaced for all
        # affected buyers.  These fields keep the recovery visible in both
        # customer and admin order history after the notification is gone.
        "shared_previous_account_details": None,
        "shared_issue_reason": None,
        "shared_issue_resolution": None,
        "shared_replacement_at": None,
        "shared_replacement_amount": None,
        "shared_replacement_validity_text": None,
        "shared_replacement_notice_delivered": None,
        "delivery_template": None,
        "admin_note": None,
        "delivery_confirmed": False,
        "delivery_notification_sent": None,
        "delivery_notification_checked_at": None,
        "delivery_notification_state": None,
        "delivery_notification_phase": None,
        "delivery_notification_attempts": 0,
        "delivery_notification_next_attempt_at": None,
        "delivery_notification_locked_until": None,
        "delivery_notification_sent_at": None,
        "delivery_notification_last_error": None,
        "delivery_notification_admin_alerted_at": None,
        "delivery_body_snapshot": None,
        "delivery_parse_mode_snapshot": None,
        "confirmed_at": None,
        # Claimed/sent by utils.delivery.notify_new_order_staff so every paid
        # order produces one owner/staff bot-DM even when fulfillment retries.
        "admin_new_order_notice_sent_at": None,
        "admin_new_order_notice_locked_until": None,
        "admin_new_order_notice_recipient_ids": [],
        "rating": None,
        "review_text": None,
        "created_at": now_utc(),
        "completed_at": None,
        "expiry_date": None,
        "renewal_reminded": False,
        "expiry_day_reminded": False,
        "renewal_reminder_attempts": 0,
        "renewal_reminder_locked_until": None,
        "renewal_reminder_next_attempt_at": None,
        "renewal_reminded_at": None,
        "renewal_admin_notified_at": None,
        # D-3/D-2/D-1 use independent durable receipts. The legacy aggregate
        # fields above remain for existing reports and admin follow-up.
        "renewal_d3_reminded": False,
        "renewal_d2_reminded": False,
        "renewal_d1_reminded": False,
        "expiry_day_reminder_attempts": 0,
        "expiry_day_reminder_locked_until": None,
        "expiry_day_reminder_next_attempt_at": None,
        "expiry_day_reminded_at": None,
        # Multi-month Jio plans are paid once but may need one explicit
        # activation per month. These fields track that service schedule
        # without creating fake sales or automatic wallet debits.
        "monthly_activation_total": None,
        "monthly_activation_completed": None,
        "monthly_activation_started_at": None,
        "monthly_activation_next_at": None,
        "monthly_activation_state": None,
        "monthly_activation_queued_cycle": None,
        "monthly_activation_queued_at": None,
        "monthly_activation_last_completed_at": None,
        "monthly_activation_last_error": None,
        # Manual/reported-based Auto Account Checker (roadmap "Bot Check" ->
        # automated third-party login isn't something we build, see
        # admin/orders.py + handlers/user.py for the manual flow instead).
        # active | reported_dead (buyer flagged it) | dead (admin confirmed).
        # Only meaningful once status == "completed" (a credential exists).
        "account_status": "active",
        "account_status_note": None,  # optional admin note when marking dead
        "account_status_updated_at": None,
        "cancelled_at": None,
        "cancellation_type": None,
        "cancellation_reason": None,
        "cancelled_by_admin_id": None,
    }
    # A sparse unique index ignores a missing field, but explicit null values
    # are still indexed. Omit the key entirely for non-idempotent legacy flows.
    if payment_key is None:
        doc.pop("payment_key", None)
    return doc


# --- coupons ---
def new_coupon(code: str, discount_type: str, discount_value: float, min_order: float = 0.0,
               max_uses: int = 0, service_id: str | None = None, expiry: datetime | None = None) -> dict:
    doc = {
        "code": code.upper(),
        "discount_type": discount_type,  # percent | flat
        "discount_value": discount_value,
        "min_order": min_order,
        "max_uses": max_uses,
        "used_count": 0,
        "used_by": [],
        # Exact per-order reservations make rejection/refund rollback safe.
        "redemptions": [],  # [{order_id, user_id, reserved_at}]
        "service_id": service_id,
        "expiry": expiry,
        "is_active": True,
        "created_at": now_utc(),
    }
    return doc


# --- transactions (wallet ledger) ---
def new_transaction(user_id: int, type_: str, amount: float, reason: str,
                     ref_id: str, balance_after: float, admin_id: int | None = None,
                     previous_balance: float | None = None, note: str | None = None,
                     idempotency_key: str | None = None) -> dict:
    """Every wallet movement, permanently saved (Phase 2 wallet ledger).

    admin_id: set ONLY when an admin manually moved this money (credit /
    debit / bonus / refund / topup-approval) — this is what the Wallet Audit
    Log (admin/wallet.py::wallet_audit_log_callback) filters on. Left None
    for system-generated movements (order payments, referral rewards, spin
    wins, auto-verified crypto top-ups) since no admin acted.
    previous_balance: balance immediately before this movement — kept
    alongside balance_after so every ledger line is independently auditable
    without replaying the whole history.
    note: free-text reason an admin typed in (e.g. "Diwali bonus", "wrong
    amount sent by user") — distinct from `reason`, which stays a fixed
    machine-readable code (see values below).
    """
    doc = {
        "user_id": user_id,
        "type": type_,  # credit | debit
        "amount": amount,
        # wallet_topup | order_payment | admin_credit | admin_debit | admin_bonus | refund
        "reason": reason,
        "ref_id": ref_id,
        "previous_balance": previous_balance,
        "balance_after": balance_after,
        "admin_id": admin_id,
        "note": note,
        # Sparse-unique. Money-moving code assigns this for operations that
        # must never be applied twice (order debit, refund, compensation).
        "idempotency_key": idempotency_key,
        "created_at": now_utc(),
    }
    if idempotency_key is None:
        doc.pop("idempotency_key", None)
    return doc


# --- persistent UPI payment intents ---
def new_upi_payment_intent(user_id: int, kind: str, payload: dict,
                           expiry_minutes: int = 15) -> dict:
    """Restart-safe state for a UPI product/combo/top-up/QR screenshot flow."""
    try:
        expiry_minutes = max(1, int(expiry_minutes))
    except (TypeError, ValueError, OverflowError):
        expiry_minutes = 15
    created_at = now_utc()
    return {
        "_id": f"UPI-{uuid.uuid4().hex[:10].upper()}",
        "user_id": user_id,
        "kind": kind,  # product | combo | wallet_topup | qr_scan
        "payload": payload,
        "status": "awaiting_screenshot",  # awaiting_screenshot | processing | submitted | expired | cancelled | needs_review
        "screenshot_file_id": None,
        "order_ids": [],
        "wallet_request_id": None,
        "created_at": created_at,
        "expires_at": created_at + timedelta(minutes=expiry_minutes),
        "reminders_sent": [],
        "claimed_at": None,
        "submitted_at": None,
        "expired_at": None,
        "error": None,
    }


# --- customer QR scan requests ---
def new_qr_scan_request(user_id: int, username: str | None, quantity: int,
                        unit_price_inr: float, bulk_discount_percent: float = 0.0) -> dict:
    """Create a durable draft for ``quantity`` QR photos uploaded over time."""
    quantity = int(quantity)
    unit_price_inr = round(float(unit_price_inr), 2)
    bulk_discount_percent = round(float(bulk_discount_percent), 2)
    if (quantity <= 0 or not math.isfinite(unit_price_inr) or unit_price_inr <= 0
            or not math.isfinite(bulk_discount_percent)
            or bulk_discount_percent < 0 or bulk_discount_percent > 95):
        raise ValueError("QR quantity, unit price, and bulk discount are invalid")
    subtotal = round(quantity * unit_price_inr, 2)
    discount = round(subtotal * bulk_discount_percent / 100, 2)
    total = round(subtotal - discount, 2)
    if total <= 0:
        raise ValueError("QR total must remain positive after discount")
    return {
        "_id": f"QSR-{uuid.uuid4().hex[:10].upper()}",
        "user_id": user_id,
        "username": username,
        "quantity": quantity,
        "completed_quantity": 0,
        "unit_price_inr": unit_price_inr,
        "subtotal_price_inr": subtotal,
        "bulk_discount_percent": bulk_discount_percent,
        "bulk_discount_inr": discount,
        "total_price_inr": total,
        # Photos are accepted one by one as normal Telegram photos. Legacy
        # documents may still have qr_mode; new requests do not use it.
        "qr_file_id": None,
        "qr_file_ids": [],
        "payment_screenshot_file_id": None,
        "payment_method": None,
        "order_id": None,
        "payment_attempt": 0,
        # awaiting_qr | awaiting_confirmation | awaiting_payment |
        # awaiting_upi_screenshot | payment_review | submitted | accepted |
        # in_progress | completed | cancelled | rejected | refunded
        "status": "awaiting_qr",
        "assigned_admin_id": None,
        "user_note": None,
        "admin_note": None,
        "created_at": now_utc(),
        "updated_at": now_utc(),
        "submitted_at": None,
        "accepted_at": None,
        "started_at": None,
        "completed_at": None,
        "resolved_at": None,
    }


def new_stock_vault_category(name: str) -> dict:
    """Owner-managed notepad-style stock, separate from service categories."""
    now = now_utc()
    return {
        "_id": f"STK-{uuid.uuid4().hex[:10].upper()}",
        "name": name.strip(),
        "items": [],
        "created_at": now,
        "updated_at": now,
    }


# --- wallet_requests ---
def new_wallet_request(user_id: int, amount: float, screenshot_file_id: str | None) -> dict:
    return {
        "_id": f"WR-{uuid.uuid4().hex[:8].upper()}",
        "user_id": user_id,
        "amount": amount,
        "screenshot_file_id": screenshot_file_id,
        "status": "pending",  # pending | approved | rejected
        "admin_note": None,
        "created_at": now_utc(),
        "resolved_at": None,
    }


# --- referral commission cash ledger / withdrawal requests ---
def new_referral_earning(user_id: int, referred_user_id: int, order_id: str,
                         order_amount_inr: float, commission_pct: float,
                         commission_amount_inr: float, service_name: str) -> dict:
    return {
        "_id": f"referral_commission:{order_id}",
        "user_id": user_id,
        "referred_user_id": referred_user_id,
        "order_id": order_id,
        "service_name": service_name,
        "order_amount_inr": round(float(order_amount_inr), 2),
        "commission_pct": float(commission_pct),
        "amount_inr": round(float(commission_amount_inr), 2),
        "status": "available",  # available | reversed
        "created_at": now_utc(),
        "reversed_at": None,
        "reversal_order_id": None,
    }


def new_referral_withdrawal(user_id: int, amount_inr: float, method: str,
                            payout_currency: str, payout_amount: float,
                            payout_details: dict, conversion_rate: float | None,
                            fee_amount: float = 0.0) -> dict:
    now = now_utc()
    return {
        "_id": f"RW-{uuid.uuid4().hex[:10].upper()}",
        "user_id": user_id,
        "amount_inr": round(float(amount_inr), 2),
        "method": method,
        "payout_currency": payout_currency,
        "payout_amount": round(float(payout_amount), 8),
        "payout_details": payout_details,
        "conversion_rate": (
            round(float(conversion_rate), 8) if conversion_rate is not None else None
        ),
        "fee_amount": round(float(fee_amount), 8),
        # creating is restart-safe while the user's balance is being locked.
        "status": "creating",  # creating | requested | approved | processing | paying | paid | rejecting | rejected | cancelled
        "created_at": now,
        "updated_at": now,
        "approved_at": None,
        "processing_at": None,
        "paid_at": None,
        "rejected_at": None,
        "handled_by": None,
        "rejection_reason": None,
        "payment_reference": None,
        "payment_proof_file_id": None,
    }


# --- crypto_deposits ---
def new_crypto_deposit(user_id: int, tx_hash: str, network: str,
                        amount_inr: float, amount_usdt: float,
                        *, asset: str = "USDT", amount_asset: float | None = None) -> dict:
    return {
        "_id": f"CD-{tx_hash}",
        "user_id": user_id,
        "tx_hash": tx_hash,
        "network": network,
        "asset": asset,
        "amount_asset": amount_usdt if amount_asset is None else amount_asset,
        "amount_inr": amount_inr,
        "amount_usdt": amount_usdt,
        "status": "pending",  # pending | crediting | completed | failed
        "fail_reason": None,
        "created_at": now_utc(),
        "verified_at": None,
        "credited_at": None,
        "credit_key": None,
        "pending_payment_id": None,
    }


# --- settings (single document, _id: "bot_settings") ---
DEFAULT_SETTINGS = {
    "_id": "bot_settings",
    "auto_promo_enabled": True,
    "service_search_enabled": False,
    "upi_id": "",
    "qr_file_id": None,
    # Exactly one INR verification path is active: manual proof/UTR review or
    # Razorpay's server-verified, fixed-amount direct UPI QR flow.
    "upi_verification_mode": "manual",
    "usdt_networks": {
        "TRC20": {"address": "", "enabled": False},
        "BEP20": {"address": "", "enabled": False},
        "ERC20": {"address": "", "enabled": False},
        "SOLANA": {"address": "", "enabled": False},
    },
    "usdt_inr_rate": 0.0,
    "welcome_message": (
        "🎉 Welcome to *Multi Seller OTT Bot*!\n\n"
        "Best prices on OTT, Music & Design platforms.\n\n"
        "Use /catalog to browse services."
    ),
    "support_message": "📞 Contact our support team using /support",
    "maintenance_mode": False,
    "maintenance_message": "🔧 Bot is under maintenance. Please check back later.",
    "force_join_channel": "",
    # New multi-channel format. Each row contains the verifiable chat_id plus
    # the customer-facing join_url (private invite links alone cannot be used
    # by Telegram's getChatMember API).
    "force_join_channels": [],
    # Referral has one transparent cash configuration only: signup bonus,
    # first-order bonus, and lifetime commission. The old random gift-pool
    # mode is retired so the displayed amount always matches the wallet credit.
    "referral_reward_amount": 5.0,
    # --- Referral: signup bonus + fixed first-order bonus + lifetime commission ---
    "referral_signup_bonus_enabled": True,
    "referral_signup_bonus": 2.0,  # flat INR credited the moment someone signs up via a referral link
    "referral_first_order_bonus_enabled": True,
    "referral_commission_pct": 5.0,  # % of EVERY completed order (lifetime, not just the first) credited to the referrer
    # Referral commissions have their own cash-withdrawal balance. Payouts are
    # manual/admin-reviewed; no bank or crypto withdrawal key is stored here.
    "referral_withdrawal_enabled": True,
    "referral_withdrawal_usdt_inr_rate": 0.0,  # 0 = fall back to usdt_inr_rate
    "referral_withdrawal_min_inr": 100.0,
    "referral_withdrawal_max_inr": 0.0,
    "referral_withdrawal_fee_inr": 0.0,
    "referral_withdrawal_fee_usdt": 0.0,
    "referral_withdrawal_min_usdt": 5.0,
    "referral_withdrawal_methods": {
        "upi_id": True,
        "upi_qr": True,
        "bank": True,
        "usdt_bep20": True,
        "binance_pay": True,
        "usdt_trc20": False,
    },
    # Daily check-in has a small weighted reward and a no-reward outcome.
    # Runtime validation migrates old ₹2–₹5 settings without a database write.
    "spin_rewards": [
        {"label": "₹1 Reward", "cash": 1.0, "probability": 50},
        {"label": "₹2 Reward", "cash": 2.0, "probability": 20},
        {"label": "Better luck next time", "cash": 0.0, "probability": 30},
    ],
    "admin_username": "MULTIxSELLER",
    "button_emoji_ids": {},
    "faq": [],
    "canned_replies": [],
    # --- currency (per-user selectable; prices are stored in INR internally,
    # this block only controls what's OFFERED and how it's displayed) ---
    "currency": "INR",  # default/fallback currency for new users
    "currency_symbol": "₹",
    "available_currencies": [
        {"code": "INR", "symbol": "₹", "rate": 1.0},
        {"code": "USDT", "symbol": "$", "rate": 0.0},  # 0 = falls back to usdt_inr_rate, see get_currency_rate()
    ],
    "language": "en",
    # --- Bot API 9.4 (Feb 2026) button styling ---
    # Only turn this on if the bot-owner Telegram account has an ACTIVE
    # Telegram Premium subscription (or the bot bought a Fragment username) —
    # otherwise icon_custom_emoji_id is silently dropped by Telegram and only
    # the plain-emoji fallback + color will show. See utils/keyboards.py.
    "premium_emoji_enabled": False,
    # Message/caption Premium emojis are active from code by default. Admins
    # can override semantic roles (success, warning, stock, payment, etc.)
    # without a redeploy from Settings -> Text Premium Emojis.
    "text_premium_emoji_ids": {},
    # Recovery snapshot for Premium emoji document IDs. This remains saved
    # even when Telegram temporarily stops rendering them because the bot
    # owner's account has no active Premium subscription.
    "premium_emoji_registry": {
        "version": 1,
        "button_ids": {},
        "text_overrides": {},
    },
    # --- Phase 1: automatic Binance deposit detection ---
    "binance_auto_verify_enabled": False,  # admin must explicitly turn this on once API keys + deposit address are set
    "binance_deposit_network": "BEP20",  # which usdt_networks[...]["address"] to show/watch (shared address)
    # Customer-facing Binance Pay ID or UID. It is editable from the admin
    # panel and never hard-coded, so changing the receiving account does not
    # require a redeploy.
    "binance_pay_id": "",
    # Binance Pay is an independent off-chain method, never implicitly offered
    # merely because a receiving ID was saved for the previous mixed UI.
    "binance_pay_enabled": False,
    # Binance-backed wallet top-ups. Deposit addresses are fetched from the
    # signed read-only Binance API at checkout, so no private key is stored.
    # Each option can be hidden independently from the admin panel.
    "binance_payment_assets": {
        "BTC_BTC": True,
        "ETH_ETH": True,
        "SOL_SOL": True,
        "BNB_BSC": True,
        "LTC_LTC": True,
        "USDT_SOL": True,
        "USDT_ETH": True,
        "USDT_BSC": True,
        "USDC_SOL": True,
        "USDC_ETH": True,
        "USDC_BSC": True,
    },
    "payment_expiry_minutes": 60,
    # Versioned so upgraded deployments can move the old shipped 15-minute
    # default to 60 once without overwriting a later admin customization.
    "payment_expiry_policy_version": 2,
    "scanner_interval_seconds": 15,  # must stay one of SCANNER_INTERVAL_CHOICES below, or the admin's
    # Settings -> Scanner Interval menu won't show a ⭐ current marker on any preset
    # minutes-elapsed checkpoints at which a reminder fires, keyed by label
    "payment_reminder_checkpoints": {"5min": 5, "10min": 10},
    "payment_final_warning_minutes_before_expiry": 5,
    "late_payment_grace_hours": 24,  # how long after expiry the scanner keeps watching for a late match (-> admin review)
    # --- Phase 4: security ---
    "fraud_score_threshold": 50.0,  # cumulative score at which an admin gets alerted
    "fraud_auto_freeze_enabled": False,  # if True, wallet is auto-frozen the moment the threshold is crossed
    "crypto_submit_max_attempts": 5,  # max TXID submissions per user...
    "crypto_submit_window_minutes": 10,  # ...within this many minutes (separate from the general chat rate limit)
    "error_log_retention_days": 14,
    # --- Phase 5: product system ---
    "low_stock_alert_threshold": 3,  # auto/shared plans: notify admin once remaining stock hits/crosses this
    # --- Phase 12: Settings Panel (admin-editable, no redeploy needed) ---
    # Wallet balances/limits are stored in INR. Crypto screens convert these
    # limits to explicit USDT values using the locked USDT/INR quote.
    "min_deposit_amount": 10.0,  # smallest INR wallet credit accepted (0 = no minimum)
    "max_deposit_amount": 0.0,  # largest INR wallet credit accepted (0 = no maximum)
    "renewal_reminder_days_before": 3,  # how many days before expiry the "renew soon" DM fires
    "auto_backup_enabled": True,  # daily_backup/weekly_backup jobs skip themselves when False
    "admin_notifications_enabled": True,  # when False, admin_notifications are still persisted
    # (Notification Center keeps working) but the DM ping to super-admins is skipped
    "health_check_hour_utc": 3,  # hour (0-23, UTC) the daily health check job runs at
    # Used only for transparent estimated-profit reporting. The owner can set
    # this to the effective blended payment fee; it is never treated as an
    # official tax invoice or exact gateway settlement figure.
    "payment_gateway_fee_pct": 0.0,
    "daily_business_summary_enabled": False,
    "daily_business_summary_hour_utc": 4,
    "backup_notification_mode": "failures_only",
    "backup_delivery_chat_id": None,
    # --- Reviews ---
    "review_channel_id": None,  # Telegram channel (bot must be admin) for
    # review/purchase posts; chat IDs are always masked and public channels
    # omit the buyer's name/username. Credentials are never included.
    # --- QR scan service ---
    # Disabled by default so the owner can confirm the price/range before sale.
    "qr_scan_enabled": False,
    # Visibility is separate from service availability: the owner can hide
    # the dashboard entry temporarily without changing existing requests.
    "qr_scan_button_visible": True,
    "qr_scan_unit_price_inr": 1.0,
    "qr_scan_min_quantity": 1,
    "qr_scan_max_quantity": 100,
    "qr_scan_photo_retention_days": 30,
    # Sorted threshold rules, e.g. [{"min_quantity": 10, "discount_percent": 5.0}].
    # The highest eligible threshold is locked into each request at creation.
    "qr_scan_bulk_discount_tiers": [],
    # Catalog visibility switch. Existing combo documents and order history
    # remain untouched while the customer-facing entry point is hidden.
    "combo_deals_visible": True,
}


def new_stock_event(*, event_type: str, quantity_delta: int,
                    balance_before: int | None, balance_after: int | None,
                    service_id: str | None = None, plan_id: str | None = None,
                    vault_category_id: str | None = None,
                    actor_id: int | None = None, order_id: str | None = None,
                    reason: str = "", idempotency_key: str | None = None,
                    metadata: dict | None = None) -> dict:
    event = {
        "_id": f"STK-{uuid.uuid4().hex[:14].upper()}",
        "event_type": event_type,
        "quantity_delta": int(quantity_delta),
        "balance_before": balance_before,
        "balance_after": balance_after,
        "service_id": service_id,
        "plan_id": plan_id,
        "vault_category_id": vault_category_id,
        "actor_id": actor_id,
        "order_id": order_id,
        "reason": reason[:500],
        "metadata": metadata or {},
        "created_at": now_utc(),
    }
    if idempotency_key:
        event["idempotency_key"] = idempotency_key
    return event


def new_expense(*, amount: float, category: str, description: str,
                created_by: int, incurred_at: datetime | None = None) -> dict:
    return {
        "_id": f"EXP-{uuid.uuid4().hex[:12].upper()}",
        "amount": round(float(amount), 2),
        "category": (category or "other")[:60],
        "description": (description or "")[:500],
        "created_by": created_by,
        "incurred_at": incurred_at or now_utc(),
        "created_at": now_utc(),
    }

# Preset choices surfaced in the admin Settings Panel (not enforced elsewhere —
# handle_setting_input still accepts any positive int for scanner_interval_seconds).
SCANNER_INTERVAL_CHOICES = [15, 30, 60]


def new_broadcast_log(segment: str, message: str, recipient_count: int, *,
                      sent_count: int | None = None, failed_count: int | None = None,
                      kind: str = "custom", status: str = "completed",
                      query_filter: dict | None = None,
                      upper_user_id: int | None = None,
                      service_id: str | None = None,
                      plan_id: str | None = None,
                      created_by: int | None = None) -> dict:
    now = now_utc()
    return {
        "_id": f"BRD-{uuid.uuid4().hex[:16].upper()}",
        "segment": segment,  # all | buyers | inactive
        "message": message,
        "recipient_count": recipient_count,
        "sent_count": recipient_count if sent_count is None else sent_count,
        "failed_count": 0 if failed_count is None else failed_count,
        "kind": kind,  # custom | new_item | stock_update
        "status": status,  # queued | running | retry | completed
        "query_filter": query_filter or {},
        "upper_user_id": upper_user_id,
        "last_recipient_id": None,
        "service_id": service_id,
        "plan_id": plan_id,
        "created_by": created_by,
        "attempts": 0,
        "created_at": now,
        "updated_at": now,
    }


def new_review(order_id: str, user_id: int, service_id: str, rating: int, review_text: str) -> dict:
    return {
        "order_id": order_id,
        "user_id": user_id,
        "service_id": service_id,
        "rating": rating,
        "review_text": review_text,
        "created_at": now_utc(),
    }


# --- pending payments (Phase 1: automatic Binance deposit detection) ---
def new_pending_payment(user_id: int, username: str, network: str, requested_amount: float,
                         expected_amount: float, deposit_address: str, expiry_minutes: int,
                         *, asset: str = "USDT", option_id: str | None = None,
                         binance_network: str | None = None, match_decimals: int = 4,
                         deposit_tag: str = "") -> dict:
    """A wallet top-up the smart scanner is watching for.

    Since the SAME shared Binance deposit address is reused for every user
    (final business rule — no per-user address generation), matching an
    incoming deposit to the right pending request is done by AMOUNT: the
    user is asked to send `expected_amount` exactly (requested_amount plus a
    small random decimal signature, e.g. 15.0037 instead of 15), which the
    scanner treats as effectively unique among currently-active requests.
    Once matched, the exact detected USDT amount is converted to a locked INR
    wallet credit stored separately as ``amount_inr``.
    """
    now = now_utc()
    return {
        "_id": f"PAY-{uuid.uuid4().hex[:10].upper()}",
        "user_id": user_id,
        "username": username,
        "network": network,
        "asset": asset,
        "option_id": option_id,
        "binance_network": binance_network or network,
        "match_decimals": match_decimals,
        "requested_amount": requested_amount,
        "expected_amount": expected_amount,
        "deposit_address": deposit_address,
        "deposit_tag": deposit_tag,
        "status": "pending",  # pending | completed | expired | late_review | rejected
        # Omit this field until a real transaction is claimed. A sparse
        # unique Mongo index still indexes explicit null values, so storing
        # None here made the second pending payment fail with E11000.
        "credited_amount": None,
        "reminders_sent": [],  # e.g. ["5min", "10min", "final_warning"]
        "started_at": now,
        "expires_at": now + timedelta(minutes=expiry_minutes),
        "completed_at": None,
    }


def new_combo(name: str, service_ids: list, combo_price: float, original_total: float) -> dict:
    return {
        "name": name,
        "service_ids": service_ids,
        "combo_price": combo_price,
        "original_total": original_total,
        "is_active": True,
        "created_at": now_utc(),
    }


# --- admin_actions (Phase 3: generic 'who did what, when, to whom' log —
# separate from the wallet-money ledger in `transactions`, which already
# carries its own admin_id/previous_balance/note for money-moving actions) ---
def new_admin_action(admin_id: int, action: str, target_user_id: int | None = None,
                      detail: str | None = None) -> dict:
    """action examples: block | unblock | promote_admin | demote_admin |
    freeze_wallet | unfreeze_wallet | add_note | fraud_clear"""
    return {
        "admin_id": admin_id,
        "action": action,
        "target_user_id": target_user_id,
        "detail": detail,
        "created_at": now_utc(),
    }


# --- fraud_events (Phase 4: every signal that bumped a user's fraud score) ---
def new_fraud_event(user_id: int, signal: str, weight: float, detail: str | None = None,
                     ref_id: str | None = None) -> dict:
    """signal examples: invalid_crypto_payment | duplicate_txid |
    expired_payment | rate_limit_hit | auto_frozen

    ref_id: whatever the signal relates to (a tx hash, a pending-payment ID,
    an order ID) so an admin reviewing the log can jump straight to it.
    """
    return {
        "user_id": user_id,
        "signal": signal,
        "weight": weight,
        "detail": detail,
        "ref_id": ref_id,
        "created_at": now_utc(),
    }


# --- error_logs (Phase 4: persisted copy of what utils/jobs + main.py's
# global_error_handler already log to stdout, so admins can review past
# errors from inside the bot without needing Railway log access) ---
def new_error_log(source: str, message: str, detail: str | None = None) -> dict:
    """source examples: telegram_handler | crypto_verify | binance_api |
    payment_scanner"""
    return {
        "source": source,
        "message": message,
        "detail": detail,
        "created_at": now_utc(),
    }


# --- admin_notifications (Phase 8: Internal Notification Center) ---
def new_admin_notification(type_: str, title: str, message: str, meta: dict | None = None) -> dict:
    """type_ examples: new_payment | failed_payment | api_error | low_stock |
    backup_success | scanner_error | health_alert | bot_error

    This is the persisted counterpart of every admin-facing DM utils/admin_notify.py
    sends — the DM can be missed/muted, this record is what the Internal
    Notification Center (admin/notifications.py) lists so nothing gets lost."""
    return {
        "type": type_,
        "title": title,
        "message": message,
        "meta": meta or {},
        "is_read": False,
        "created_at": now_utc(),
    }
