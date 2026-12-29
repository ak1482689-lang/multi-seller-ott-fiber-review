"""
utils/backup.py — Phase 7 Database Backup:
  - create_backup_zip(): dumps every collection to JSON (bson.json_util, so
    ObjectId/datetime round-trip correctly) inside a single in-memory ZIP.
  - send_backup_to_admins(): builds a backup and DMs it to every
    SUPER_ADMIN_IDS as a document. This ZIP file IS the backup — Railway's
    own filesystem is ephemeral (wiped on every redeploy/restart), so
    nothing is kept on the container itself. Manual restore re-uploads
    this same file (see admin/backup.py).
  - restore_backup_from_zip(): wipes and reloads collections from a
    previously-generated backup ZIP. Destructive — the caller (admin panel)
    must get an explicit admin confirmation before calling this.

rate_limits_col and payment_attempts_col are intentionally excluded — both
are short-lived/TTL collections, restoring stale rate-limit windows would
be actively wrong rather than just useless.
"""
import io
import json
import logging
import tempfile
import zipfile
from copy import deepcopy
from datetime import datetime, timezone

from bson import json_util
from pymongo import ReadPreference
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

from config import SUPER_ADMIN_IDS
from database.connection import (
    admin_actions_col,
    admin_notifications_col,
    broadcasts_col,
    categories_col,
    combo_order_batches_col,
    combos_col,
    counters_col,
    coupons_col,
    crypto_deposits_col,
    error_logs_col,
    expenses_col,
    fraud_events_col,
    get_client,
    gift_campaigns_col,
    operation_receipts_col,
    orders_col,
    pending_payments_col,
    qr_scan_requests_col,
    razorpay_payments_col,
    referral_earnings_col,
    referral_withdrawals_col,
    reviews_col,
    services_col,
    settings_col,
    spin_col,
    stock_events_col,
    stock_vault_col,
    supplier_events_col,
    supplier_jobs_col,
    supplier_products_col,
    supplier_profiles_col,
    support_bans_col,
    support_config_col,
    support_customers_col,
    support_events_col,
    support_message_map_col,
    support_notes_col,
    telegram_accounts_col,
    tickets_col,
    transactions_col,
    upi_payment_intents_col,
    users_col,
    wallet_requests_col,
    warranty_proofs_col,
)

logger = logging.getLogger(__name__)

BACKUP_COLLECTIONS = {
    "users": users_col, "services": services_col, "orders": orders_col,
    "coupons": coupons_col, "transactions": transactions_col,
    "wallet_requests": wallet_requests_col, "crypto_deposits": crypto_deposits_col,
    "referral_earnings": referral_earnings_col,
    "referral_withdrawals": referral_withdrawals_col,
    "tickets": tickets_col, "settings": settings_col, "broadcasts": broadcasts_col,
    "reviews": reviews_col, "warranty_proofs": warranty_proofs_col,
    "spin_col": spin_col, "combos": combos_col,
    "combo_order_batches": combo_order_batches_col,
    "operation_receipts": operation_receipts_col,
    "categories": categories_col, "gift_campaigns": gift_campaigns_col,
    "pending_payments": pending_payments_col, "admin_actions": admin_actions_col,
    "fraud_events": fraud_events_col, "error_logs": error_logs_col,
    "admin_notifications": admin_notifications_col,
    "upi_payment_intents": upi_payment_intents_col,
    "razorpay_payments": razorpay_payments_col,
    "qr_scan_requests": qr_scan_requests_col,
    "stock_vault": stock_vault_col,
    "stock_events": stock_events_col,
    "expenses": expenses_col,
    # StringSessions and 2FA values are already encrypted before storage.  The
    # environment encryption key is deliberately not part of the archive.
    "telegram_accounts": telegram_accounts_col,
    "counters": counters_col,
    "support_customers": support_customers_col,
    "support_message_map": support_message_map_col,
    "support_notes": support_notes_col,
    "support_bans": support_bans_col,
    "support_events": support_events_col,
    "support_config": support_config_col,
    "supplier_profiles": supplier_profiles_col,
    "supplier_products": supplier_products_col,
    "supplier_jobs": supplier_jobs_col,
    "supplier_events": supplier_events_col,
}

# Upstream charges cannot be rolled back with a database snapshot. Keep the
# durable evidence together; transient wallet/catalog locks are not restored.
SUPPLIER_BACKUP_GROUP = frozenset({"supplier_profiles", "supplier_products", "supplier_jobs", "supplier_events"})
SUPPLIER_COMMERCE_GROUP = frozenset({"users", "services", "orders", "transactions"})
SUPPLIER_RESTORE_REVIEW_REASON = "backup_restore_requires_supplier_review"
_TERMINAL_SUPPLIER_JOBS = {"completed", "refunded", "cancelled"}
_TERMINAL_SUPPLIER_ORDERS = {"completed", "refunded", "cancelled", "rejected", "payment_failed"}
_MATCHING_TERMINAL_SUPPLIER_ORDERS = {
    "completed": {"completed"},
    "refunded": {"refunded"},
    "cancelled": {"cancelled", "rejected", "payment_failed"},
}

MAX_BACKUP_COMPRESSED_BYTES = 20 * 1024 * 1024
MAX_BACKUP_UNCOMPRESSED_BYTES = 200 * 1024 * 1024


async def create_backup_zip() -> tuple[str, bytes]:
    """Returns (filename, zip_bytes) — one <collection>.json file per
    collection plus a _manifest.json with per-collection document counts."""
    now = datetime.now(timezone.utc)
    counts: dict[str, int] = {}
    uncompressed_bytes = 0
    # Small backups stay in memory; larger ones spill to the worker's
    # temporary filesystem instead of duplicating every Mongo collection as a
    # Python list + JSON string + ZIP buffer at the same time.
    with tempfile.SpooledTemporaryFile(max_size=8 * 1024 * 1024, mode="w+b") as buf:
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for name, getter in BACKUP_COLLECTIONS.items():
                count = 0
                with zf.open(f"{name}.json", "w") as target:
                    target.write(b"[")
                    uncompressed_bytes += 1
                    cursor = getter().find({})
                    if hasattr(cursor, "batch_size"):
                        cursor = cursor.batch_size(250)
                    first = True
                    async for document in cursor:
                        payload = json_util.dumps(
                            document, separators=(",", ":"),
                        ).encode("utf-8")
                        if not first:
                            target.write(b",")
                            uncompressed_bytes += 1
                        target.write(payload)
                        uncompressed_bytes += len(payload)
                        if uncompressed_bytes > MAX_BACKUP_UNCOMPRESSED_BYTES:
                            raise RuntimeError(
                                "Backup exceeds the safe 200 MB uncompressed restore limit."
                            )
                        first = False
                        count += 1
                    target.write(b"]")
                    uncompressed_bytes += 1
                counts[name] = count

            manifest = {
                "created_at": now.isoformat(),
                "collections": counts,
                "total_documents": sum(counts.values()),
            }
            manifest_payload = json.dumps(manifest, indent=2).encode("utf-8")
            uncompressed_bytes += len(manifest_payload)
            if uncompressed_bytes > MAX_BACKUP_UNCOMPRESSED_BYTES:
                raise RuntimeError(
                    "Backup exceeds the safe 200 MB uncompressed restore limit."
                )
            zf.writestr("_manifest.json", manifest_payload)

        size = buf.tell()
        if size > MAX_BACKUP_COMPRESSED_BYTES:
            raise RuntimeError(
                "Backup exceeds the 20 MB Telegram/restore safety limit; use a database-native backup."
            )
        buf.seek(0)
        data = buf.read()
    filename = f"backup_{now.strftime('%Y%m%d_%H%M%S')}.zip"
    return filename, data


async def send_backup_to_admins(bot, label: str = "Manual",
                                extra_admin_ids: list[int] | None = None,
                                recipient_ids: list[int | str] | None = None) -> tuple[str, dict]:
    """Builds a backup and DMs it to every super-admin.
    Returns (filename, {collection: doc_count})."""
    from telegram import (
        InputFile,  # local import: keeps this module bot-framework-light
    )

    filename, data = await create_backup_zip()
    manifest = json.loads(zipfile.ZipFile(io.BytesIO(data)).read("_manifest.json"))

    caption = (
        f"💾 *{label} Backup*\n\n"
        f"🗂 {len(manifest['collections'])} collections, {manifest['total_documents']} documents\n"
        f"🕒 {manifest['created_at']}"
    )
    recipients = list(dict.fromkeys(
        recipient_ids if recipient_ids is not None
        else [*SUPER_ADMIN_IDS, *(extra_admin_ids or [])]
    ))
    if not recipients:
        raise RuntimeError("No SUPER_ADMIN_IDS are configured; there is nowhere to deliver the backup.")

    delivered = 0
    for admin_id in recipients:
        try:
            await bot.send_document(
                chat_id=admin_id,
                document=InputFile(io.BytesIO(data), filename=filename),
                caption=caption,
                parse_mode="Markdown",
            )
            delivered += 1
        except Exception:  # noqa: BLE001 - one recipient failure must not skip other owners.
            logger.warning("Could not send backup to admin %s", admin_id)

    if delivered == 0:
        raise RuntimeError("Backup was created, but delivery failed for every super-admin.")

    from database.connection import settings_col
    await settings_col().update_one(
        {"_id": "bot_settings"},
        {"$set": {"last_backup_at": datetime.now(timezone.utc), "last_backup_label": label}},
        upsert=True,
    )
    return filename, manifest["collections"]


def _parse_backup_zip(data: bytes) -> tuple[dict, dict[str, list]] | None:
    """Validate and fully parse a backup before any destructive restore step."""
    if not data or len(data) > MAX_BACKUP_COMPRESSED_BYTES:
        return None

    allowed_files = {"_manifest.json"} | {f"{name}.json" for name in BACKUP_COLLECTIONS}
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            infos = zf.infolist()
            names = [info.filename for info in infos]
            if "_manifest.json" not in names or len(names) != len(set(names)):
                return None
            if any(info.filename not in allowed_files or info.is_dir() or (info.flag_bits & 0x1) for info in infos):
                return None
            if sum(info.file_size for info in infos) > MAX_BACKUP_UNCOMPRESSED_BYTES:
                return None

            manifest = json.loads(zf.read("_manifest.json"))
            if not isinstance(manifest, dict) or not isinstance(manifest.get("collections"), dict):
                return None
            counts = manifest["collections"]
            if not counts or any(
                name not in BACKUP_COLLECTIONS or type(count) is not int or count < 0
                for name, count in counts.items()
            ):
                return None

            parsed: dict[str, list] = {}
            for name, expected_count in counts.items():
                fname = f"{name}.json"
                if fname not in names:
                    return None
                docs = json_util.loads(zf.read(fname).decode("utf-8"))
                if not isinstance(docs, list) or len(docs) != expected_count:
                    return None
                parsed[name] = docs

            total = manifest.get("total_documents")
            if type(total) is not int or total != sum(counts.values()):
                return None
            if any(name.endswith(".json") and name != "_manifest.json" and name[:-5] not in counts for name in names):
                return None
            present = set(parsed)
            supplier_data = bool(present & SUPPLIER_BACKUP_GROUP) or any(
                _supplier_order(document) for document in parsed.get("orders", [])
            ) or any(_supplier_service(document) for document in parsed.get("services", []))
            if supplier_data and not (SUPPLIER_BACKUP_GROUP | SUPPLIER_COMMERCE_GROUP) <= present:
                return None
            if any(not isinstance(document, dict) for name in SUPPLIER_BACKUP_GROUP
                   for document in parsed.get(name, [])):
                return None
            if any(not isinstance(job.get("_id"), str) or not job["_id"]
                   or (job.get("order_id") is not None
                       and (not isinstance(job["order_id"], str) or not job["order_id"]
                            or job["order_id"] != job["_id"]))
                   for job in parsed.get("supplier_jobs", [])):
                return None
            return manifest, parsed
    except Exception:  # noqa: BLE001 - every malformed archive is rejected before any restore.
        return None


def validate_backup_zip(data: bytes) -> dict | None:
    parsed = _parse_backup_zip(data)
    return parsed[0] if parsed else None


def _supplier_order(document) -> bool:
    if not isinstance(document, dict):
        return False
    return document.get("fulfillment_mode") == "supplier" or any(
        document.get(field) is not None for field in
        ("supplier_snapshot", "supplier_job_id", "supplier_order_id", "supplier_purchase_state")
    )


def _supplier_service(document) -> bool:
    if not isinstance(document, dict) or not isinstance(document.get("plans"), list):
        return False
    return any(isinstance(plan, dict) and (plan.get("delivery_mode") == "supplier"
        or plan.get("supplier_api") is not None or plan.get("supplier_route") is not None)
        for plan in document["plans"])


def _fence_restored_supplier_work(collections: dict[str, list]) -> dict[str, list]:
    """Preserve encrypted evidence and history, but never replay a restored POST."""
    if not SUPPLIER_BACKUP_GROUP <= set(collections):
        return collections
    restored = deepcopy(collections)
    now = datetime.now(timezone.utc)
    orders_by_id = {order["_id"]: order for order in restored["orders"]
                    if isinstance(order, dict) and isinstance(order.get("_id"), str)}
    linked_order_ids = {job.get("order_id") or job.get("_id") for job in restored["supplier_jobs"]}
    for job in restored["supplier_jobs"]:
        for field in ("lease_owner", "lease_token", "lease_until"):
            job.pop(field, None)
        original_state = job.get("state")
        linked_order = orders_by_id.get(job.get("order_id") or job.get("_id"))
        # Collection dumps are streamed, not a common Mongo snapshot. The job
        # may be terminal while its order was read before completion, or the
        # order may be missing entirely. Never let that cache/recovery tail
        # reconcile, deliver or refund automatically after a restore.
        matching_terminal = (isinstance(original_state, str)
                             and original_state in _TERMINAL_SUPPLIER_JOBS
                             and linked_order is not None
                             and isinstance(linked_order.get("status"), str)
                             and linked_order.get("status")
                             in _MATCHING_TERMINAL_SUPPLIER_ORDERS[original_state])
        if matching_terminal:
            continue
        job.setdefault("restore_previous_state", job.get("state"))
        job.setdefault("restore_previous_error_code", job.get("error_code"))
        job.update({"state": "manual_review", "error_code": SUPPLIER_RESTORE_REVIEW_REASON,
                    "manual_action_required": True, "restore_review_required": True, "restore_review_at": now})
    for order in restored["orders"]:
        if not isinstance(order, dict) or not (_supplier_order(order)
                or (isinstance(order.get("_id"), str) and order["_id"] in linked_order_ids)):
            continue
        if isinstance(order.get("status"), str) and order["status"] in _TERMINAL_SUPPLIER_ORDERS:
            continue
        order.setdefault("supplier_restore_previous_status", order.get("status"))
        order.setdefault("supplier_restore_previous_purchase_state", order.get("supplier_purchase_state"))
        # A pending order resets the purchase state when normally queued. A
        # processing/manual-review fence also protects an order without a job:
        # automatic recovery is blocked; exact reconciliation needs owner review.
        order.update({"status": "processing", "fulfillment_mode": "supplier",
                      "supplier_purchase_state": "manual_review", "supplier_error_code": SUPPLIER_RESTORE_REVIEW_REASON,
                      "supplier_restore_review_required": True, "supplier_restore_review_at": now})
    return restored


async def _check_legacy_supplier_restore(collections: dict[str, list], session) -> None:
    """Reject mixed generations before the first mutation, inside the snapshot."""
    if (not (set(collections) & SUPPLIER_COMMERCE_GROUP)
            or SUPPLIER_BACKUP_GROUP <= set(collections)
            or not SUPPLIER_BACKUP_GROUP <= set(BACKUP_COLLECTIONS)):
        return
    for name in SUPPLIER_BACKUP_GROUP:
        if await BACKUP_COLLECTIONS[name]().find_one({}, session=session):
            raise ValueError("Legacy backup omits current supplier state; use a complete supplier-aware backup.")
    for name, selector in (
        ("orders", {"$or": [{"fulfillment_mode": "supplier"}, {"supplier_snapshot": {"$type": "object"}},
                             {"supplier_job_id": {"$type": "string"}}, {"supplier_order_id": {"$type": "string"}},
                             {"supplier_purchase_state": {"$type": "string"}}]}),
        ("services", {"$or": [{"plans.delivery_mode": "supplier"}, {"plans.supplier_api": {"$type": "object"}},
                               {"plans.supplier_route": {"$type": "object"}}]}),
    ):
        if name in BACKUP_COLLECTIONS and await BACKUP_COLLECTIONS[name]().find_one(selector, session=session):
            raise ValueError("Legacy backup omits current supplier references; use a complete supplier-aware backup.")


async def restore_backup_from_zip(data: bytes) -> dict:
    """Wipes and reloads every collection present in the backup ZIP.
    Returns {collection_name: restored_count}. Collections NOT present in
    the ZIP are left untouched, so restoring an older/partial backup can
    never silently wipe newer collections it doesn't know about."""
    parsed = _parse_backup_zip(data)
    if not parsed:
        raise ValueError("Invalid or unsafe backup archive.")

    _, collections = parsed
    collections = _fence_restored_supplier_work(collections)
    results: dict[str, int] = {}
    # Mongo transactions require a replica set/sharded deployment. Refuse an
    # unsafe collection-by-collection fallback: a mid-restore outage must
    # leave the live database untouched rather than half old and half new.
    try:
        session = await get_client().start_session()
    except Exception as exc:
        raise RuntimeError(
            "Restore requires MongoDB transaction support; no live data was changed."
        ) from exc

    try:
        async with session, session.start_transaction(
            read_concern=ReadConcern("snapshot"),
            write_concern=WriteConcern("majority"),
            read_preference=ReadPreference.PRIMARY,
        ):
            await _check_legacy_supplier_restore(collections, session)
            for name, docs in collections.items():
                col = BACKUP_COLLECTIONS[name]()
                await col.delete_many({}, session=session)
                if docs:
                    await col.insert_many(docs, session=session)
                results[name] = len(docs)
    except Exception as exc:
        raise RuntimeError(
            "Restore transaction was aborted; no backup data was committed. "
            "Use a replica-set MongoDB deployment or database-native restore tooling."
        ) from exc
    return results
