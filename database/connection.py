"""
database/connection.py — motor async client + collection getters + index setup.
"""
import asyncio
import logging
import time

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import AutoReconnect, ConnectionFailure, NetworkTimeout

from config import MONGO_URI, MONGO_DB_NAME
from shop_api.indexes import ensure_storefront_api_key_index

logger = logging.getLogger(__name__)

_client: AsyncIOMotorClient | None = None
_db = None

# A short Atlas/Railway routing interruption used to make every repeating job
# spend ten seconds independently selecting the same unreachable server.  The
# resulting pile-up then produced misleading "maximum instances" warnings and
# delayed customer error replies.  Keep one process-wide, single-flight health
# probe and briefly open a circuit after a transport failure.  Important work
# is durable in Mongo and is retried by its normal recovery job after the
# circuit closes; no payment/order state is guessed in memory.
_DATABASE_HEALTH_TTL_SECONDS = 5.0
_DATABASE_RETRY_DELAYS = (2.0, 5.0, 10.0, 20.0, 30.0)
_database_last_success_at = 0.0
_database_retry_after = 0.0
_database_failure_count = 0
_database_health_task: asyncio.Task | None = None


def get_client() -> AsyncIOMotorClient:
    global _client
    if _client is None:
        _client = AsyncIOMotorClient(
            MONGO_URI,
            appname="multi-seller-ott",
            serverSelectionTimeoutMS=5_000,
            connectTimeoutMS=5_000,
            socketTimeoutMS=15_000,
            waitQueueTimeoutMS=5_000,
            heartbeatFrequencyMS=5_000,
            retryReads=True,
            retryWrites=True,
            maxPoolSize=50,
            minPoolSize=1,
            maxIdleTimeMS=120_000,
        )
    return _client


def get_db():
    global _db
    if _db is None:
        _db = get_client()[MONGO_DB_NAME]
    return _db


def is_database_connectivity_error(error: BaseException | None) -> bool:
    """Return whether *error* represents a temporary Mongo transport outage."""
    current = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (AutoReconnect, ConnectionFailure, NetworkTimeout)):
            return True
        current = current.__cause__ or current.__context__
    return False


def record_database_failure(error: BaseException) -> bool:
    """Open the shared retry circuit for a bounded period.

    Returns ``False`` for programming/authentication errors so callers can
    preserve their ordinary error handling instead of hiding them.
    """
    global _database_failure_count, _database_retry_after
    if not is_database_connectivity_error(error):
        return False
    now = time.monotonic()
    # Many jobs can observe the same transport failure at once.  Count that
    # burst as one outage step instead of immediately jumping to max backoff.
    if now < _database_retry_after:
        return True
    _database_failure_count += 1
    delay = _DATABASE_RETRY_DELAYS[
        min(_database_failure_count - 1, len(_DATABASE_RETRY_DELAYS) - 1)
    ]
    _database_retry_after = now + delay
    return True


def record_database_success() -> None:
    """Close the retry circuit after a confirmed successful database ping."""
    global _database_failure_count, _database_last_success_at, _database_retry_after
    _database_failure_count = 0
    _database_retry_after = 0.0
    _database_last_success_at = time.monotonic()


def database_retry_seconds() -> float:
    """Seconds until another background health probe should be attempted."""
    return max(0.0, _database_retry_after - time.monotonic())


async def ping_database() -> None:
    """Ping Mongo and update the shared health circuit."""
    try:
        await get_db().command("ping")
    except Exception as exc:
        record_database_failure(exc)
        raise
    record_database_success()


async def database_ready() -> bool:
    """Return a cached, single-flight Mongo health result for background jobs."""
    global _database_health_task
    now = time.monotonic()
    if now < _database_retry_after:
        return False
    if _database_last_success_at and now - _database_last_success_at < _DATABASE_HEALTH_TTL_SECONDS:
        return True

    loop = asyncio.get_running_loop()
    task = _database_health_task
    if task is None or task.done() or task.get_loop() is not loop:
        task = loop.create_task(_probe_database(), name="mongo-health-probe")
        _database_health_task = task
    try:
        return await asyncio.shield(task)
    finally:
        if _database_health_task is task and task.done():
            _database_health_task = None


async def _probe_database() -> bool:
    try:
        await ping_database()
    except Exception as exc:
        # ``ping_database`` already recorded the failure and opened the
        # circuit.  Do not double-increment the backoff for one probe.
        if is_database_connectivity_error(exc):
            return False
        raise
    return True


# --- Collection getters ---
def users_col():
    return get_db()["users"]


def services_col():
    return get_db()["services"]


def orders_col():
    return get_db()["orders"]


def coupons_col():
    return get_db()["coupons"]


def transactions_col():
    return get_db()["transactions"]


def wallet_requests_col():
    return get_db()["wallet_requests"]


def referral_earnings_col():
    return get_db()["referral_earnings"]


def referral_withdrawals_col():
    return get_db()["referral_withdrawals"]


def crypto_deposits_col():
    return get_db()["crypto_deposits"]


def tickets_col():
    """Legacy support tickets retained read-only for backup/export history."""
    return get_db()["tickets"]


def support_customers_col():
    return get_db()["support_customers"]


def support_message_map_col():
    return get_db()["support_message_map"]


def support_notes_col():
    return get_db()["support_notes"]


def support_bans_col():
    return get_db()["support_bans"]


def support_events_col():
    return get_db()["support_events"]


def support_config_col():
    return get_db()["support_config"]


def jio_automation_jobs_col():
    return get_db()["jio_automation_jobs"]


def jio_worker_status_col():
    return get_db()["jio_worker_status"]


def jio_owner_login_col():
    return get_db()["jio_owner_login"]


def jio_device_leases_col():
    return get_db()["jio_device_leases"]


def internal_api_nonces_col():
    return get_db()["internal_api_nonces"]


def supplier_profiles_col():
    return get_db()["supplier_profiles"]


def supplier_products_col():
    return get_db()["supplier_products"]


def supplier_jobs_col():
    return get_db()["supplier_jobs"]


def supplier_locks_col():
    return get_db()["supplier_locks"]


def supplier_events_col():
    return get_db()["supplier_events"]


def shop_api_keys_col():
    return get_db()["shop_api_keys"]


def shop_api_events_col():
    return get_db()["shop_api_events"]


def shop_api_rate_limits_col():
    return get_db()["shop_api_rate_limits"]


def shop_api_requests_col():
    return get_db()["shop_api_requests"]


def youtube_family_managers_col():
    return get_db()["youtube_family_managers"]


def youtube_family_links_col():
    return get_db()["youtube_family_links"]


def youtube_family_subscriptions_col():
    return get_db()["youtube_family_subscriptions"]


def youtube_family_activity_col():
    return get_db()["youtube_family_activity"]


def processed_updates_col():
    return get_db()["processed_updates"]


def settings_col():
    return get_db()["settings"]


def broadcasts_col():
    return get_db()["broadcasts"]


def reviews_col():
    return get_db()["reviews"]


def warranty_proofs_col():
    return get_db()["warranty_proofs"]


def spin_col():
    return get_db()["spin_col"]


def rate_limits_col():
    return get_db()["rate_limits"]


def combos_col():
    return get_db()["combos"]


def combo_order_batches_col():
    return get_db()["combo_order_batches"]


def operation_receipts_col():
    """Permanent small receipts replacing unbounded per-user marker arrays."""
    return get_db()["operation_receipts"]


def categories_col():
    return get_db()["categories"]


def gift_campaigns_col():
    return get_db()["gift_campaigns"]


def pending_payments_col():
    return get_db()["pending_payments"]


def upi_payment_intents_col():
    return get_db()["upi_payment_intents"]


def razorpay_payments_col():
    return get_db()["razorpay_payments"]


def qr_scan_requests_col():
    return get_db()["qr_scan_requests"]


def stock_vault_col():
    return get_db()["stock_vault"]


def stock_events_col():
    return get_db()["stock_events"]


def staff_order_events_col():
    return get_db()["staff_order_events"]


def staff_earnings_col():
    return get_db()["staff_earnings"]


def staff_operational_alerts_col():
    return get_db()["staff_operational_alerts"]


def expenses_col():
    return get_db()["expenses"]


def telegram_accounts_col():
    return get_db()["telegram_accounts"]


def telegram_account_add_sessions_col():
    return get_db()["telegram_account_add_sessions"]


def counters_col():
    """Atomic counters used for human-readable sequential IDs."""
    return get_db()["counters"]


def admin_actions_col():
    return get_db()["admin_actions"]


def fraud_events_col():
    return get_db()["fraud_events"]


def error_logs_col():
    return get_db()["error_logs"]


def admin_notifications_col():
    """Phase 8: Internal Notification Center — persisted copy of every
    admin-facing alert (new payment, failed payment, API error, low stock,
    backup success, scanner error, health alert) sent via utils/admin_notify.py."""
    return get_db()["admin_notifications"]


def payment_attempts_col():
    """Phase 4: dedicated attempt-tracking for crypto TXID submissions —
    kept separate from rate_limits_col (used by utils.decorators.rate_limit
    for general chat throttling) because its window (settings
    ["crypto_submit_window_minutes"], several minutes) is much longer than
    the ~60s chat-message window, so it needs its own, longer TTL."""
    return get_db()["payment_attempts"]


def test_commerce_reset_backups_col():
    """Short-lived recovery snapshots created before an owner test-data reset."""
    return get_db()["test_commerce_reset_backups"]


async def ensure_optional_unique_string_index(collection, field: str, name: str) -> None:
    """Migrate an optional ID field to a null-safe partial unique index.

    Mongo sparse indexes still include fields explicitly stored as null. Old
    deployments therefore need both their null values unset and their index
    definition replaced; merely changing create_index options does not alter
    an index that already exists.
    """
    partial = {field: {"$type": "string"}}
    await collection.update_many({field: None}, {"$unset": {field: ""}})
    indexes = await collection.index_information()
    for index_name, spec in indexes.items():
        if spec.get("key") != [(field, 1)]:
            continue
        if (index_name == name and spec.get("unique") is True
                and spec.get("partialFilterExpression") == partial):
            return
        await collection.drop_index(index_name)
    await collection.create_index(
        field,
        name=name,
        unique=True,
        partialFilterExpression=partial,
    )


async def ensure_telegram_order_lookup_index(collection) -> None:
    """Allow several accounts on one paid order while retaining fast lookup.

    The earlier single-account design installed a unique ``order_id`` index.
    Only that exact legacy index is replaced; account/phone uniqueness and
    existing inventory records are untouched.
    """
    indexes = await collection.index_information()
    for index_name, spec in indexes.items():
        if spec.get("key") == [("order_id", 1)] and spec.get("unique"):
            await collection.drop_index(index_name)
    if any(spec.get("key") == [("order_id", 1)] and not spec.get("unique")
           for spec in indexes.values()):
        return
    await collection.create_index("order_id", name="telegram_account_order_id_lookup")


async def retire_google_family_automation() -> None:
    """Stop the discontinued worker and preserve its catalog/order history."""
    await services_col().update_many(
        {"plans.delivery_mode": "google_family"},
        {
            "$set": {
                "plans.$[plan].delivery_mode": "manual",
                "plans.$[plan].delivery_type": "Manual delivery",
            },
            "$unset": {"plans.$[plan].google_family": ""},
        },
        array_filters=[{"plan.delivery_mode": "google_family"}],
    )
    legacy_family_jobs = get_db()["google_family_jobs"]
    await legacy_family_jobs.update_many(
        {
            "state": {
                "$in": [
                    "queued",
                    "processing",
                    "retry_required",
                    "manual_intervention",
                ]
            }
        },
        {
            "$set": {
                "state": "cancelled",
                "last_error": "Automation retired; use manual delivery.",
            },
            "$unset": {"lease_owner": "", "lease_token": "", "lease_until": ""},
            "$currentDate": {"updated_at": True},
        },
    )
    legacy_family_notices = get_db()["google_family_notices"]
    await legacy_family_notices.update_many(
        {"state": {"$in": ["queued", "processing", "retry_required"]}},
        {
            "$set": {"state": "cancelled"},
            "$unset": {"lease_owner": "", "lease_until": ""},
            "$currentDate": {"updated_at": True},
        },
    )
    await orders_col().update_many(
        {"status": "processing", "fulfillment_mode": "google_family"},
        {
            "$set": {
                "status": "pending",
                "fulfillment_mode": "manual",
                "admin_note": "Family invitation automation retired; complete by manual delivery.",
            },
            "$unset": {"fulfillment_started_at": ""},
        },
    )


async def ensure_indexes():
    """Create all indexes described in the spec. Call once at startup."""
    await users_col().create_index("user_id", unique=True)
    await users_col().create_index("username_key")
    await users_col().create_index("is_admin")
    await users_col().create_index("admin_service_ids")

    await services_col().create_index("is_active")
    await services_col().create_index("is_flash_sale")
    await services_col().create_index([("parent_service_id", 1), ("is_active", 1)])
    # The discontinued browser-based family-invitation experiment used a
    # dedicated delivery mode. Convert those catalog plans back to ordinary
    # manual delivery without deleting the service, price, stock, order
    # history, or any customer-entered information. The raw legacy records
    # remain available for an owner-requested export, but no worker can claim
    # new or unfinished automation jobs after this idempotent retirement.
    await retire_google_family_automation()
    # Older Telegram inventory setup used "Permanent Account" throughout the
    # buyer/admin UI. Keep existing IDs and orders intact while simplifying
    # only that legacy display metadata.
    await services_col().update_many(
        {"plans.delivery_mode": "telegram"},
        {"$set": {
            "plans.$[plan].name": "Telegram Account",
            "plans.$[plan].duration": "Telegram Account",
            "plans.$[plan].warranty": "Not applicable",
        }},
        array_filters=[{"plan.delivery_mode": "telegram"}],
    )
    await services_col().update_many(
        {
            "plans": {"$elemMatch": {
                "delivery_mode": "telegram",
                "description": "Permanent Telegram account with self-service OTP access.",
            }},
        },
        {"$set": {"plans.$[plan].description": ""}},
        array_filters=[{
            "plan.delivery_mode": "telegram",
            "plan.description": "Permanent Telegram account with self-service OTP access.",
        }],
    )
    await services_col().update_many(
        {
            "plans.delivery_mode": "telegram",
            "description": "Permanent Telegram accounts with secure self-service OTP delivery.",
        },
        {"$set": {"description": ""}},
    )

    await orders_col().create_index("user_id")
    await supplier_products_col().create_index([("supplier_id", 1), ("product_id", 1)], unique=True)
    await supplier_products_col().create_index([("supplier_id", 1), ("selected", 1)])
    await supplier_jobs_col().create_index([("state", 1), ("next_attempt_at", 1), ("lease_until", 1)])
    await supplier_jobs_col().create_index([("supplier_id", 1), ("created_at", -1)])
    await supplier_jobs_col().create_index("created_at")
    await supplier_jobs_col().create_index([("attempt_history.supplier_id", 1), ("created_at", -1)])
    await supplier_jobs_col().create_index([("route_attempts.supplier_id", 1), ("created_at", -1)])
    await supplier_events_col().create_index([("supplier_id", 1), ("created_at", -1)])
    await supplier_profiles_col().create_index([("enabled", 1), ("key_configured", 1), ("next_catalog_refresh_at", 1)])
    await shop_api_keys_col().create_index("key_hash", unique=True)
    await shop_api_keys_col().create_index("creation_request_id", unique=True)
    await shop_api_keys_col().create_index([("user_id", 1), ("created_at", -1)])
    await shop_api_keys_col().create_index(
        [("user_id", 1), ("api_access_generation", 1)], unique=True,
        name="shop_api_self_service_active_user_unique",
        partialFilterExpression={"self_service_active": True},
    )
    await ensure_storefront_api_key_index(shop_api_keys_col())
    await shop_api_keys_col().create_index(
        "self_service_request_ids", unique=True, sparse=True,
        name="shop_api_self_service_request_unique",
    )
    await shop_api_events_col().create_index([("user_id", 1), ("created_at", -1)])
    await shop_api_rate_limits_col().create_index("expires_at", expireAfterSeconds=0)
    await shop_api_requests_col().create_index([("key_id", 1), ("idempotency_key", 1)], unique=True)
    await shop_api_requests_col().create_index([("user_id", 1), ("created_at", -1)])
    await warranty_proofs_col().create_index([("user_id", 1), ("service_id", 1)], unique=True)
    await warranty_proofs_col().create_index("status")
    await orders_col().create_index("status")
    await orders_col().create_index([("user_id", 1), ("created_at", -1)])
    await orders_col().create_index([("status", 1), ("created_at", -1)])
    await orders_col().create_index("completed_at")
    await orders_col().create_index("expiry_date")
    await orders_col().create_index(
        [("monthly_activation_state", 1), ("monthly_activation_next_at", 1)],
        name="monthly_activation_due_queue",
    )
    await orders_col().create_index("payment_key", unique=True, sparse=True)
    await orders_col().create_index(
        [("admin_new_order_notice_sent_at", 1), ("admin_new_order_notice_queued_at", 1)],
        name="paid_order_admin_notice_retry",
        partialFilterExpression={"admin_new_order_notice_queued_at": {"$exists": True}},
    )
    await orders_col().create_index("qr_scan_request_id", sparse=True)
    await jio_automation_jobs_col().create_index("order_id", unique=True)
    await jio_automation_jobs_col().create_index(
        [("user_id", 1), ("state", 1), ("created_at", -1)],
        name="jio_user_active_jobs",
    )
    await jio_automation_jobs_col().create_index(
        [("state", 1), ("lease_until", 1), ("created_at", 1)],
        name="jio_worker_queue",
    )
    await jio_automation_jobs_col().create_index(
        [("state", 1), ("next_attempt_at", 1), ("lease_until", 1), ("created_at", 1)],
        name="jio_worker_retry_queue",
    )
    await jio_automation_jobs_col().create_index("job_expires_at")
    await jio_automation_jobs_col().create_index("purge_at", expireAfterSeconds=0)
    await jio_worker_status_col().create_index("last_seen_at", expireAfterSeconds=604800)
    await jio_device_leases_col().create_index("lease_until")
    await internal_api_nonces_col().create_index("expires_at", expireAfterSeconds=0)
    await youtube_family_managers_col().create_index("email_normalized", unique=True)
    await youtube_family_managers_col().create_index(
        [("status", 1), ("enabled", 1), ("premium_expires_at", 1)],
        name="youtube_family_manager_availability",
    )
    await youtube_family_links_col().create_index("url_key", unique=True)
    await ensure_optional_unique_string_index(
        youtube_family_links_col(), "assignment_key", "youtube_family_link_assignment",
    )
    await youtube_family_links_col().create_index(
        [("status", 1), ("manager_id", 1), ("created_at", 1)],
        name="youtube_family_link_inventory",
    )
    await youtube_family_links_col().create_index(
        [("status", 1), ("acceptance_deadline", 1)],
        name="youtube_family_acceptance_reminders",
    )
    await youtube_family_links_col().create_index(
        [("status", 1), ("customer_notified_at", 1), ("customer_notification_next_at", 1)],
        name="youtube_family_customer_notification_retry",
    )
    await youtube_family_links_col().create_index(
        [("status", 1), ("admin_verification_notified_at", 1), ("admin_verification_next_at", 1)],
        name="youtube_family_admin_verification_retry",
    )
    await youtube_family_subscriptions_col().create_index("order_id", unique=True)
    await youtube_family_subscriptions_col().create_index(
        [("state", 1), ("next_cycle_at", 1)],
        name="youtube_family_cycle_schedule",
    )
    await youtube_family_subscriptions_col().create_index(
        [("active_manager_id", 1), ("state", 1)],
        name="youtube_family_manager_subscriptions",
    )
    await youtube_family_activity_col().create_index("created_at")
    await orders_col().create_index(
        [("status", 1), ("fulfillment_started_at", 1)],
        name="fulfillment_recovery_queue",
    )
    await orders_col().create_index(
        [("jio_details_resume_pending", 1), ("created_at", 1)],
        name="jio_paid_details_recovery",
        partialFilterExpression={"status": "pending", "jio_collect_after_payment": True,
                                 "jio_details_resume_pending": True},
    )
    await orders_col().create_index(
        [
            ("status", 1),
            ("delivery_notification_state", 1),
            ("delivery_notification_next_attempt_at", 1),
        ],
        name="buyer_delivery_retry_queue",
    )
    await orders_col().create_index(
        [("assisted_access_status", 1), ("assisted_access_requested_at", 1)],
        name="assisted_access_request_queue",
        sparse=True,
    )
    await services_col().create_index(
        "plans.fulfillment_reservations.order_id",
        name="fulfillment_reservation_order",
        sparse=True,
    )
    # Manual/reported-based Auto Account Checker (admin/orders.py + handlers/user.py)
    await orders_col().create_index("account_status")

    await coupons_col().create_index("code", unique=True)

    await transactions_col().create_index("user_id")
    await transactions_col().create_index("created_at")
    await transactions_col().create_index([("user_id", 1), ("created_at", -1)])
    await transactions_col().create_index("admin_id", sparse=True)
    await transactions_col().create_index("idempotency_key", unique=True, sparse=True)

    await wallet_requests_col().create_index("user_id")
    await wallet_requests_col().create_index("status")
    await wallet_requests_col().create_index([("status", 1), ("created_at", -1)])
    await ensure_optional_unique_string_index(
        wallet_requests_col(), "utr", "wallet_request_utr_unique",
    )

    await referral_earnings_col().create_index([("user_id", 1), ("created_at", -1)])
    await referral_earnings_col().create_index("order_id", unique=True)
    await referral_earnings_col().create_index([("status", 1), ("created_at", -1)])

    await referral_withdrawals_col().create_index([("user_id", 1), ("created_at", -1)])
    await referral_withdrawals_col().create_index([("status", 1), ("created_at", -1)])
    await referral_withdrawals_col().create_index("created_at")

    await crypto_deposits_col().create_index("tx_hash", unique=True)

    # TTL index — garbage-collection safety net so this collection doesn't grow
    # unbounded; the ACTUAL rate-limit window is enforced by utils.decorators
    # .rate_limit()'s own created_at query, not by this TTL. Keep this value
    # >= the largest window_seconds used by any @rate_limit(...) call in the
    # codebase (currently 60s on handlers/catalog.py's text_router).
    await rate_limits_col().create_index("created_at", expireAfterSeconds=120)

    await categories_col().create_index("is_active")
    await categories_col().create_index("sort_order")

    await combo_order_batches_col().create_index("payment_key_base", unique=True)
    await combo_order_batches_col().create_index([("state", 1), ("created_at", 1)])
    await operation_receipts_col().create_index([("kind", 1), ("completed_at", -1)])

    await gift_campaigns_col().create_index("is_active")
    await gift_campaigns_col().create_index("source")

    await pending_payments_col().create_index("status")
    await pending_payments_col().create_index("user_id")
    await pending_payments_col().create_index("expires_at")
    await ensure_optional_unique_string_index(
        pending_payments_col(), "matched_tx_id", "matched_tx_id_unique",
    )

    await upi_payment_intents_col().create_index([("user_id", 1), ("status", 1), ("created_at", -1)])
    await upi_payment_intents_col().create_index([("status", 1), ("expires_at", 1)])

    await razorpay_payments_col().create_index([("user_id", 1), ("status", 1), ("created_at", -1)])
    await razorpay_payments_col().create_index("link_id", unique=True)
    await razorpay_payments_col().create_index([("status", 1), ("next_check_at", 1)])
    await razorpay_payments_col().create_index("expires_at")

    await qr_scan_requests_col().create_index([("user_id", 1), ("created_at", -1)])
    await qr_scan_requests_col().create_index([("status", 1), ("created_at", 1)])
    await qr_scan_requests_col().create_index("order_id", sparse=True)

    await stock_vault_col().create_index("name")
    await stock_vault_col().create_index("name_key", unique=True, sparse=True)
    await stock_vault_col().create_index("updated_at")
    await stock_events_col().create_index([("service_id", 1), ("plan_id", 1), ("created_at", -1)])
    await stock_events_col().create_index([("event_type", 1), ("created_at", -1)])
    await stock_events_col().create_index("order_id", sparse=True)
    await stock_events_col().create_index("idempotency_key", unique=True, sparse=True)
    await staff_order_events_col().create_index([("order_id", 1), ("created_at", -1)])
    await staff_order_events_col().create_index([("actor_id", 1), ("created_at", -1)])
    await staff_earnings_col().create_index([("staff_id", 1), ("status", 1), ("created_at", -1)])
    await staff_earnings_col().create_index([("status", 1), ("review_until", 1)])
    await staff_operational_alerts_col().create_index([("status", 1), ("next_attempt_at", 1)])
    await orders_col().create_index([("status", 1), ("staff_deadline_reviewed_at", 1)])
    await expenses_col().create_index("incurred_at")
    await expenses_col().create_index([("category", 1), ("incurred_at", -1)])

    # Telegram account sessions are encrypted before they reach MongoDB.
    # A phone number is inventory only once, and an account can be bound to at
    # most one order at a time.
    await telegram_accounts_col().create_index("phone", unique=True)
    await telegram_accounts_col().create_index([("service_id", 1), ("plan_id", 1), ("status", 1)])
    await telegram_accounts_col().create_index("assigned_user_id")
    await ensure_telegram_order_lookup_index(telegram_accounts_col())
    await telegram_account_add_sessions_col().create_index("purge_at", expireAfterSeconds=0)
    await telegram_account_add_sessions_col().create_index("expires_at")
    # Isolated from both Titan's database and normal stock-login wizard state.
    # Concurrent settings saves must still produce one template per operator.
    await get_db()["telegram_security_templates"].create_index("user_id", unique=True)

    await admin_actions_col().create_index("created_at")
    await admin_actions_col().create_index("target_user_id")

    await users_col().create_index("fraud_score")

    await fraud_events_col().create_index("user_id")
    await fraud_events_col().create_index("created_at")

    await error_logs_col().create_index("created_at")
    await error_logs_col().create_index("source")

    # TTL safety net, same reasoning as rate_limits_col above — set generously
    # above any realistic crypto_submit_window_minutes setting (1 hour here
    # vs. a default 10-minute window) since the ACTUAL window is enforced by
    # utils.fraud's own created_at query, not by this index.
    await payment_attempts_col().create_index("created_at", expireAfterSeconds=3600)
    await payment_attempts_col().create_index("user_id")

    # Test-reset snapshots contain copies of commerce data and credentials.
    # Keep them long enough for recovery without retaining sensitive duplicate
    # data forever.
    await test_commerce_reset_backups_col().create_index(
        "backed_up_at",
        expireAfterSeconds=30 * 24 * 60 * 60,
        name="test_reset_backup_retention_30d",
    )

    # Phase 6: support tickets — user_id for "My Tickets", status for the
    # admin inbox (open/in_progress) vs closed-history split.
    # Legacy ticket history remains indexed for backups/account exports only.
    await tickets_col().create_index("user_id")
    await tickets_col().create_index("status")
    await tickets_col().create_index("created_at")
    await tickets_col().create_index("updated_at")
    await tickets_col().create_index([("user_id", 1), ("updated_at", -1)])
    await tickets_col().create_index([("status", 1), ("updated_at", -1)])
    await tickets_col().create_index("order_id")
    await tickets_col().create_index("assigned_to")

    # Telegram-native forum support. Numeric Telegram user IDs are the
    # permanent identity, and one (group, topic) pair can map to only one user.
    await support_customers_col().create_index("telegram_user_id", unique=True)
    await support_customers_col().create_index(
        [("support_group_id", 1), ("support_topic_id", 1)],
        name="support_group_topic_unique",
        unique=True,
        partialFilterExpression={
            "support_group_id": {"$type": "long"},
            "support_topic_id": {"$type": "int"},
        },
    )
    await support_customers_col().create_index("is_unread")
    await support_customers_col().create_index("support_status")

    await support_message_map_col().create_index(
        [("source_chat_id", 1), ("source_message_id", 1), ("direction", 1)],
        name="support_source_message_unique",
        unique=True,
    )
    await support_message_map_col().create_index(
        [("telegram_user_id", 1), ("created_at", -1)],
    )
    await support_message_map_col().create_index("support_group_message_id")
    await support_message_map_col().create_index("customer_message_id")

    await support_notes_col().create_index([("telegram_user_id", 1), ("created_at", -1)])
    await support_bans_col().create_index([("telegram_user_id", 1), ("banned_at", -1)])
    await support_events_col().create_index([("telegram_user_id", 1), ("created_at", -1)])
    await support_events_col().create_index("event_type")
    await processed_updates_col().create_index("update_id", unique=True)
    await processed_updates_col().create_index("processed_at", expireAfterSeconds=604800)

    await broadcasts_col().create_index(
        [("status", 1), ("next_attempt_at", 1), ("locked_until", 1)],
        name="broadcast_recovery_queue",
    )
    await broadcasts_col().create_index("created_at")

    # Phase 8: Internal Notification Center
    await admin_notifications_col().create_index("created_at")
    await admin_notifications_col().create_index("type")
    await admin_notifications_col().create_index("is_read")

    logger.info("MongoDB indexes ensured.")
