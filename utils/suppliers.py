"""Owner-configured supplier profiles, encrypted credentials and catalog maps."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from cryptography.fernet import Fernet, InvalidToken
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from config import SUPPLIER_API_ENCRYPTION_KEY
from database.connection import (
    orders_col,
    services_col,
    supplier_events_col,
    supplier_jobs_col,
    supplier_locks_col,
    supplier_products_col,
    supplier_profiles_col,
)
from database.models import new_plan, new_service
from utils.supplier_metadata import effective_product_metadata
from utils.supplier_registry import (
    INTEGRATION_BLOCKERS,
    PROVIDER_BASE_URLS,
    PROVIDER_COST_CURRENCIES,
    profile_defaults,
)

SUPPORTED_PROVIDERS = set(PROVIDER_BASE_URLS)
PRICING_MODES = {"fixed_inr", "percentage", "fixed_percentage", "fixed_price"}
SUPPLIER_CACHE_SECONDS = 900
CENT = Decimal("0.01")
AVAILABLE_PRODUCT_STATUSES = frozenset({"active", "available", "enabled", "1"})
TRUST_STATUSES = frozenset({"approved", "unverified", "paused", "blocked"})
logger = logging.getLogger(__name__)


class SupplierConfigError(ValueError):
    """Public-safe validation messages, never raw provider/credential data."""


def decimal_amount(value, *, positive=False) -> Decimal:
    if isinstance(value, bool):
        raise SupplierConfigError("Send only a valid number, without text or symbols.")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise SupplierConfigError("Send only a valid number, without text or symbols.") from None
    if not result.is_finite() or result < 0 or (positive and result == 0):
        raise SupplierConfigError("Enter a positive number." if positive else "Enter a number of zero or more.")
    if result > Decimal(1000000000000):
        raise SupplierConfigError("The value cannot be safely represented.")
    return result


def _cipher() -> Fernet:
    try:
        return Fernet(SUPPLIER_API_ENCRYPTION_KEY.encode())
    except (ValueError, TypeError, AttributeError):
        raise SupplierConfigError("Supplier encryption is not configured. Configure SUPPLIER_API_ENCRYPTION_KEY first.") from None


def encrypt_supplier_secret(value: str) -> str:
    return _cipher().encrypt(value.encode()).decode()


def decrypt_supplier_secret(value: str) -> str:
    try:
        return _cipher().decrypt(value.encode()).decode()
    except (InvalidToken, UnicodeError, ValueError, AttributeError):
        raise SupplierConfigError("Stored supplier data could not be decrypted. The owner must reconnect this supplier.") from None


def quote_supplier_product(profile: dict, product: dict) -> dict:
    if product.get("status") == "catalog_only":
        raise SupplierConfigError("Read-only catalog prices are references, not verified purchase quotes. Automatic sale is disabled.")
    currency = str(profile.get("currency") or "USD").upper()
    expected = PROVIDER_COST_CURRENCIES.get(profile.get("provider_kind"))
    if expected and currency != expected:
        if profile.get("provider_kind") == "stocklara":
            raise SupplierConfigError(
                "Stock Lara's owner-declared setup unit is USDT. Correct its currency and set a fresh INR funding rate; its API contract remains pending."
            )
        raise SupplierConfigError(
            f"This supplier's API uses {expected} costs. Correct its currency and enter a fresh INR rate before pricing."
        )
    if currency not in {"USD", "USDT", "INR", "VND"}:
        raise SupplierConfigError("This cost currency needs a verified conversion contract before pricing.")
    if currency == "VND":
        if profile.get("provider_kind") != "khommo" or profile.get("payment_mode") != "VND":
            raise SupplierConfigError("VND pricing requires the verified VND wallet route.")
        rate = decimal_amount(profile.get("vnd_inr_rate"), positive=True)
    else:
        rate = decimal_amount(profile.get("usd_inr_rate"), positive=True) if currency in {"USD", "USDT"} else Decimal(1)
    cost = (decimal_amount(product.get("source_price"), positive=True) * rate).quantize(CENT, rounding=ROUND_HALF_UP)
    if cost <= 0:
        raise SupplierConfigError("Supplier cost must be at least INR 0.01 after conversion.")
    mode = product.get("pricing_mode") or profile.get("pricing_mode", "fixed_inr")
    value = decimal_amount(product.get("markup_value") if product.get("pricing_mode") else profile.get("markup_value", "0"))
    if mode == "fixed_inr":
        price = cost + value
    elif mode == "percentage":
        price = cost * (Decimal(1) + value / 100)
    elif mode == "fixed_percentage":
        rule = product if product.get("pricing_mode") else profile
        fixed = decimal_amount(rule.get("fixed_profit_inr", "0"))
        price = cost * (Decimal(1) + value / 100) + fixed
    elif mode == "fixed_price":
        price = value
    else:
        raise SupplierConfigError("Choose fixed INR profit, percentage profit, both, or a fixed selling price.")
    price = price.quantize(CENT, rounding=ROUND_HALF_UP)
    decimal_amount(price, positive=True)
    if price <= 0 or price < cost:
        raise SupplierConfigError("Selling price must be positive and must not be below supplier cost.")
    quote = {"currency": currency, "usd_inr_rate": None if currency == "VND" else str(rate),
             "unit_cost_inr": str(cost), "selling_price_inr": str(price),
             "pricing_mode": mode, "markup_value": str(value)}
    if currency == "VND":
        quote["vnd_inr_rate"] = str(rate)
    if mode == "fixed_percentage":
        quote["fixed_profit_inr"] = str(fixed)
    return quote


async def audit_supplier(supplier_id, action, actor_id=None, details=None):
    # Only explicit scalar public fields are allowed into audit entries.
    allowed = {"currency", "usd_inr_rate", "vnd_inr_rate", "pricing_mode", "markup_value", "fixed_profit_inr", "enabled",
               "count", "order_id", "state", "code", "product_key", "service_id", "profile_revision",
               "trust_status", "priority", "plan_id", "route_revision", "mode", "minimum_margin_inr", "max_unit_cost_inr"}
    safe = {k: v for k, v in (details or {}).items() if k in allowed and isinstance(v, (str, int, float, bool, type(None)))}
    await supplier_events_col().insert_one({"_id": uuid.uuid4().hex,
        "supplier_id": supplier_id, "action": str(action)[:80], "actor_id": actor_id,
        "details": safe, "created_at": datetime.now(timezone.utc)})


async def list_suppliers():
    return await supplier_profiles_col().find({"archived_at": None}, {"api_key_ciphertext": 0}).sort("created_at", 1).to_list(length=None)


async def list_archived_suppliers():
    return await supplier_profiles_col().find({"archived_at": {"$ne": None}},
        {"api_key_ciphertext": 0}).sort("archived_at", -1).to_list(length=None)


async def get_supplier(supplier_id):
    return await supplier_profiles_col().find_one({"_id": supplier_id})


async def rename_supplier(supplier_id, name, actor_id, *, expected_revision=None):
    """Private label only; retain the old identity for catalog sanitization."""
    profile = await get_supplier(supplier_id)
    if not profile or profile.get("archived_at"):
        raise SupplierConfigError("Supplier was removed or not found.")
    name = " ".join(str(name or "").split())
    if not name or len(name) > 80 or any(ord(c) < 32 or ord(c) == 127 for c in name):
        raise SupplierConfigError("Enter a supplier name between 1 and 80 characters.")
    if expected_revision is not None and profile["profile_revision"] != expected_revision:
        raise SupplierConfigError("Supplier settings changed. Reopen the screen.")
    aliases = list(dict.fromkeys([*(profile.get("aliases") or []), profile["name"]]))
    if len(aliases) > 20:
        raise SupplierConfigError("Remove an unused search alias before renaming this supplier.")
    updated = await supplier_profiles_col().find_one_and_update(
        {"_id": supplier_id, "archived_at": None, "profile_revision": profile["profile_revision"]},
        {"$set": {"name": name, "aliases": aliases, "updated_at": datetime.now(timezone.utc)},
         "$inc": {"profile_revision": 1}}, return_document=ReturnDocument.AFTER)
    if not updated:
        raise SupplierConfigError("Supplier settings changed. Reopen the screen.")
    await audit_supplier(supplier_id, "profile_renamed", actor_id,
                         {"profile_revision": updated["profile_revision"]})
    await _sync_mapped_products(updated)
    return updated


async def archive_supplier(supplier_id, actor_id, *, expected_revision=None):
    """Remove from the active list, never destroy paid-order recovery/history."""
    profile = await get_supplier(supplier_id)
    if not profile:
        raise SupplierConfigError("Supplier not found.")
    if profile.get("archived_at"):
        return await _finish_archive_sync(profile, actor_id)
    if expected_revision is not None and profile["profile_revision"] != expected_revision:
        raise SupplierConfigError("Supplier settings changed. Reopen the screen.")
    now = datetime.now(timezone.utc)
    updated = await supplier_profiles_col().find_one_and_update(
        {"_id": supplier_id, "archived_at": None, "profile_revision": profile["profile_revision"]},
        {"$set": {"enabled": False, "archived_at": now, "archived_by": actor_id,
                  "archive_sync_pending": True, "updated_at": now},
         "$inc": {"profile_revision": 1}}, return_document=ReturnDocument.AFTER)
    if not updated:
        raise SupplierConfigError("Supplier settings changed. Reopen the screen.")
    return await _finish_archive_sync(updated, actor_id)


async def _finish_archive_sync(profile, actor_id):
    """A crash/DB outage cannot make the removal's cache repair unreachable."""
    supplier_id = profile["_id"]
    try:
        await _sync_mapped_products(profile, toggle=True)
        # Stable identity makes a retry after a lost audit acknowledgment safe.
        await supplier_events_col().update_one(
            {"_id": f"archive:{supplier_id}:{profile['profile_revision']}"},
            {"$setOnInsert": {"supplier_id": supplier_id, "action": "profile_archived",
                "actor_id": profile.get("archived_by", actor_id), "created_at": profile["archived_at"],
                "details": {"enabled": False, "profile_revision": profile["profile_revision"]}}}, upsert=True)
        await supplier_profiles_col().update_one({"_id": supplier_id, "archived_at": profile["archived_at"]},
            {"$set": {"archive_sync_pending": False, "archive_synced_at": datetime.now(timezone.utc)}})
    except Exception:  # Durable pending flag survives; never log a DB/provider body.
        logger.warning("Supplier removal cache sync deferred: supplier=%s", supplier_id)
    return await get_supplier(supplier_id)


async def create_supplier(provider_kind, name, actor_id):
    if provider_kind not in SUPPORTED_PROVIDERS:
        raise SupplierConfigError("Choose a supported supplier.")
    name = str(name or "").strip()
    if not name or len(name) > 80:
        raise SupplierConfigError("Enter a supplier name between 1 and 80 characters.")
    now = datetime.now(timezone.utc)
    profile = {"_id": uuid.uuid4().hex[:12], "provider_kind": provider_kind, "name": name,
        "currency": "USD", "usd_inr_rate": None, "pricing_mode": "fixed_inr", "markup_value": "0",
        "enabled": False, "key_configured": False, "profile_revision": 1, "credential_revision": 0,
        "trust_status": "unverified", "aliases": [], "priority": 1000,
        "created_at": now, "updated_at": now, "created_by": actor_id,
        **profile_defaults(provider_kind)}
    await supplier_profiles_col().insert_one(profile)
    await audit_supplier(profile["_id"], "profile_created", actor_id)
    return profile


async def set_supplier_key(supplier_id, api_key, actor_id):
    if not isinstance(api_key, str) or not api_key.strip() or len(api_key) > 4096 or any(c.isspace() for c in api_key):
        raise SupplierConfigError("Enter one valid API key without spaces.")
    profile = await get_supplier(supplier_id)
    if not profile:
        raise SupplierConfigError("Supplier not found.")
    from utils.supplier_clients import validate_supplier_key_integration
    validate_supplier_key_integration(profile.get("provider_kind"), api_key.strip())
    encrypted = encrypt_supplier_secret(api_key.strip())
    profile = await supplier_profiles_col().find_one_and_update({"_id": supplier_id,
        "provider_kind": profile.get("provider_kind"), "profile_revision": profile.get("profile_revision")}, {
        "$set": {"api_key_ciphertext": encrypted, "key_configured": True,
                 "last_error_code": "credentials_changed_refresh_required",
                 "updated_at": datetime.now(timezone.utc)},
        "$inc": {"profile_revision": 1, "credential_revision": 1},
        "$unset": {"last_error_diagnostic": ""},
    }, return_document=ReturnDocument.AFTER)
    if not profile:
        raise SupplierConfigError("Supplier settings changed. Reopen the screen before replacing the key.")
    await audit_supplier(supplier_id, "credential_replaced", actor_id)
    await _sync_mapped_products(profile)
    return profile


async def update_supplier(supplier_id, changes, actor_id, *, expected_revision=None):
    profile = await get_supplier(supplier_id)
    if not profile:
        raise SupplierConfigError("Supplier not found.")
    if profile.get("archived_at"):
        raise SupplierConfigError("This supplier was removed. Add a new profile instead.")
    if expected_revision is not None and expected_revision != profile["profile_revision"]:
        raise SupplierConfigError("Supplier settings changed. Reopen the screen before confirming.")
    if set(changes) - {"name", "currency", "usd_inr_rate", "vnd_inr_rate", "pricing_mode", "markup_value", "fixed_profit_inr", "enabled",
                       "import_duration", "import_warranty", "import_description", "trust_status", "aliases", "priority"}:
        raise SupplierConfigError("Unsupported supplier setting.")
    fields = dict(changes)
    is_khommo = profile.get("provider_kind") == "khommo"
    if is_khommo:
        if "currency" in changes and changes["currency"] != "VND":
            raise SupplierConfigError("USDT funding uses the VND wallet, not CREDIT. Keep the cost currency VND.")
        if changes.get("usd_inr_rate") is not None:
            raise SupplierConfigError("Set the VND to INR rate separately; a USD rate cannot price VND stock.")
        # Repair the earlier CREDIT-only assumption only during an explicit
        # owner edit. Existing profiles/import retries are never mutated on read.
        legacy_route = profile.get("currency") != "VND" or profile.get("payment_mode") != "VND"
        fields.update(currency="VND", payment_mode="VND", crypto_only=True, usd_inr_rate=None)
        if legacy_route:
            # The old profile may contain CREDIT-denominated cache or history.
            # Never relabel paid orders, selected stock, or routed plans as VND.
            if (await supplier_products_col().find_one({"supplier_id": supplier_id})
                    or await supplier_jobs_col().find_one({"supplier_id": supplier_id})
                    or await orders_col().find_one({"supplier_snapshot.supplier_id": supplier_id})
                    or await services_col().find_one({"$or": [
                        {"plans.supplier_api.supplier_id": supplier_id},
                        {"plans.supplier_route.offers.supplier_id": supplier_id},
                    ]})):
                raise SupplierConfigError(
                    "This old CREDIT profile has product or order history. Add a new VND profile; history was not changed."
                )
            fields.setdefault("vnd_inr_rate", None)
            fields.update(enabled=False, trust_status="unverified", last_error_code="supplier_contract_required")
    elif "vnd_inr_rate" in changes:
        raise SupplierConfigError("This integration does not use a VND wallet.")
    merged = {**profile, **fields}
    expected_currency = PROVIDER_COST_CURRENCIES.get(profile.get("provider_kind"))
    if expected_currency:
        if "currency" in changes and changes["currency"] != expected_currency:
            raise SupplierConfigError(
                f"This supplier bills in {expected_currency}. Set an explicit {expected_currency} to INR rate."
            )
        if merged.get("enabled") and merged.get("currency") != expected_currency:
            raise SupplierConfigError(
                f"Correct this supplier's Cost Currency to {expected_currency} before enabling it."
            )
    allowed_currencies = {"VND"} if is_khommo else {"USD", "USDT", "INR"}
    if merged.get("currency") not in allowed_currencies:
        raise SupplierConfigError("This supplier's API cost currency is not supported.")
    if merged.get("pricing_mode") not in PRICING_MODES:
        raise SupplierConfigError("Choose a supported pricing rule.")
    if "name" in changes and (not str(changes["name"]).strip() or len(str(changes["name"])) > 80):
        raise SupplierConfigError("Enter a valid supplier name.")
    if "currency" in fields and fields["currency"] != profile.get("currency") and "usd_inr_rate" not in fields:
        # Never carry an old currency's cost rate into a new denomination.
        fields["usd_inr_rate"] = "1" if fields["currency"] == "INR" else None
    if "priority" in fields and (type(fields["priority"]) is not int or not 0 <= fields["priority"] <= 1000000):
        raise SupplierConfigError("Send only a whole-number priority between 0 and 1000000, without text or symbols.")
    if "trust_status" in fields and fields["trust_status"] not in TRUST_STATUSES:
        raise SupplierConfigError("Choose Approved, Unverified, Paused or Blocked.")
    if "aliases" in fields:
        if (not isinstance(fields["aliases"], list) or len(fields["aliases"]) > 20
                or any(not isinstance(alias, str) or not alias.strip() or len(alias) > 120
                       for alias in fields["aliases"])):
            raise SupplierConfigError("Send up to 20 valid search aliases.")
        fields["aliases"] = list(dict.fromkeys(alias.strip() for alias in fields["aliases"]))
    if "import_duration" in fields:
        from utils.helpers import duration_to_days, normalize_plan_duration
        try:
            fields["import_duration"] = normalize_plan_duration(str(fields["import_duration"]))
            duration_to_days(fields["import_duration"])
        except ValueError:
            raise SupplierConfigError("Enter a valid duration such as 1 Month or Permanent.") from None
    for field, maximum in (("import_warranty", 200), ("import_description", 3000)):
        if field in fields and (not isinstance(fields[field], str) or len(fields[field]) > maximum):
            raise SupplierConfigError("Plan text is too long.")
    if "usd_inr_rate" in fields:
        fields["usd_inr_rate"] = (
            None if fields["usd_inr_rate"] is None and not merged.get("enabled")
            else str(decimal_amount(fields["usd_inr_rate"], positive=True))
        )
    if "vnd_inr_rate" in fields:
        fields["vnd_inr_rate"] = (
            None if fields["vnd_inr_rate"] is None and not merged.get("enabled")
            else str(decimal_amount(fields["vnd_inr_rate"], positive=True))
        )
    if "markup_value" in fields:
        fields["markup_value"] = str(decimal_amount(fields["markup_value"]))
    if "fixed_profit_inr" in fields:
        fields["fixed_profit_inr"] = str(decimal_amount(fields["fixed_profit_inr"]))
    if "enabled" in fields and type(fields["enabled"]) is not bool:
        raise SupplierConfigError("Choose ON or OFF.")
    merged.update(fields)
    if changes.get("enabled") is True and is_khommo:
        # An owner edit may safely repair a legacy route, but never turn a
        # requested ON into a silent OFF or enable an incomplete purchase API.
        raise SupplierConfigError(INTEGRATION_BLOCKERS["khommo"])
    if merged.get("enabled"):
        if not merged.get("key_configured"):
            raise SupplierConfigError("Connect an API key before enabling this supplier.")
        if merged.get("provider_kind") in INTEGRATION_BLOCKERS:
            raise SupplierConfigError(INTEGRATION_BLOCKERS[merged["provider_kind"]])
        if merged["currency"] in {"USD", "USDT"}:
            if merged.get("usd_inr_rate") is None:
                raise SupplierConfigError(
                    f"Set a positive {merged['currency']} to INR cost rate before enabling this supplier."
                )
            decimal_amount(merged.get("usd_inr_rate"), positive=True)
        if merged["currency"] == "VND":
            if merged.get("vnd_inr_rate") is None:
                raise SupplierConfigError("Set a positive VND to INR cost rate before enabling this supplier.")
            decimal_amount(merged.get("vnd_inr_rate"), positive=True)
        _cipher()
    fields["updated_at"] = datetime.now(timezone.utc)
    cache_unset = ({"balance": "", "balance_checked_at": "", "cache_checked_at": "",
                    "catalog_failure_count": "", "catalog_retry_after": "",
                    "last_error_diagnostic": "", "next_catalog_refresh_at": ""}
                   if is_khommo and legacy_route else {})
    updated = await supplier_profiles_col().find_one_and_update({"_id": supplier_id,
        "profile_revision": profile["profile_revision"]},
        {"$set": fields, "$inc": {"profile_revision": 1}, **({"$unset": cache_unset} if cache_unset else {})},
        return_document=ReturnDocument.AFTER)
    if not updated:
        raise SupplierConfigError("Supplier settings changed. Reopen the screen.")
    await audit_supplier(supplier_id, "settings_updated", actor_id,
                         {**fields, "profile_revision": updated["profile_revision"]})
    await _sync_mapped_products(updated, toggle="enabled" in fields)
    return updated


async def _request_slot(profile, key):
    from utils.supplier_clients import SupplierError
    identifier = "rate:" + profile["provider_kind"] + ":" + hashlib.sha256(key.encode()).hexdigest()
    collection = supplier_locks_col()
    try:
        await collection.update_one({"_id": identifier}, {"$setOnInsert": {"next_request_at": datetime.now(timezone.utc)}}, upsert=True)
    except DuplicateKeyError:
        pass
    deadline = asyncio.get_running_loop().time() + 20
    while True:
        now = datetime.now(timezone.utc)
        claimed = await collection.find_one_and_update({"_id": identifier, "next_request_at": {"$lte": now}},
            {"$set": {"next_request_at": now + timedelta(seconds=0.5)}}, return_document=ReturnDocument.AFTER)
        if claimed:
            return
        if asyncio.get_running_loop().time() >= deadline:
            raise SupplierError("rate_limited", retryable=True)
        await asyncio.sleep(0.1)


@asynccontextmanager
async def supplier_client(profile):
    from utils.supplier_clients import SupplierClient
    if not profile.get("key_configured") or not profile.get("api_key_ciphertext"):
        raise SupplierConfigError("Connect this supplier's API key first.")
    key = decrypt_supplier_secret(profile["api_key_ciphertext"])
    client = SupplierClient(profile, key, before_request=lambda: _request_slot(profile, key))
    try:
        yield client
    finally:
        await client.aclose()


async def list_supplier_products(supplier_id):
    # The owner export, search and bulk selection must see the entire cached
    # catalog, not silently stop at the first 1,000 products.
    return await supplier_products_col().find({"supplier_id": supplier_id}).sort("name", 1).to_list(length=None)


async def read_supplier_catalog(supplier_id, actor_id=None):
    """Owner display read; underlying sync workers keep the cache-only reader."""
    from utils.supplier_freshness import supplier_catalog
    return await supplier_catalog(supplier_id, actor_id)


async def refresh_supplier(supplier_id, actor_id):
    """Coalesce overlapping GET refreshes across workers; never purchase."""
    profile = await get_supplier(supplier_id)
    if not profile:
        raise SupplierConfigError("Supplier not found.")
    now = datetime.now(timezone.utc)
    retry_at = profile.get("catalog_retry_after")
    retry_at = (retry_at.replace(tzinfo=timezone.utc) if isinstance(retry_at, datetime)
                and retry_at.tzinfo is None else retry_at)
    if isinstance(retry_at, datetime) and retry_at > now:
        raise SupplierConfigError("Supplier is cooling down after a failed check. Try again after the displayed retry time.")
    token = uuid.uuid4().hex
    identifier = "catalog:" + supplier_id
    try:
        locked = await supplier_locks_col().find_one_and_update({"_id": identifier,
            "$or": [{"lease_until": None}, {"lease_until": {"$lte": now}}]},
            {"$set": {"lease_token": token, "lease_until": now + timedelta(seconds=180)}},
            upsert=True, return_document=ReturnDocument.AFTER)
    except DuplicateKeyError:
        locked = None
    if not locked or locked.get("lease_token") != token:
        raise SupplierConfigError("A catalog refresh is already running for this supplier. Reopen the saved result shortly.")
    try:
        return await _refresh_supplier_unlocked(supplier_id, actor_id)
    finally:
        await supplier_locks_col().update_one({"_id": identifier, "lease_token": token},
            {"$unset": {"lease_token": "", "lease_until": ""}})


async def _refresh_supplier_unlocked(supplier_id, actor_id):
    profile = await get_supplier(supplier_id)
    if not profile:
        raise SupplierConfigError("Supplier not found.")
    observed_at = datetime.now(timezone.utc)
    # BSON dates have millisecond precision. Equal-tick cache writes must not
    # overwrite a purchase invalidation observed in that same millisecond.
    observed_at = observed_at.replace(microsecond=(observed_at.microsecond // 1000) * 1000)
    try:
        async with supplier_client(profile) as client:
            products = await client.products()
            balance = await client.balance()
    except Exception as error:
        from utils.prmaster_contract import PRMASTER_DIAGNOSTIC_MESSAGES
        from utils.supplier_clients import SupplierError
        code = error.code if isinstance(error, SupplierError) else "supplier_unavailable"
        failures = min(max(int(profile.get("catalog_failure_count", 0)) + 1, 1), 5)
        cooldown = min(60 * 2 ** (failures - 1), 600)
        retry_seconds = getattr(error, "retry_after_seconds", None)
        if type(retry_seconds) is int and 1 <= retry_seconds <= 86400:
            cooldown = max(cooldown, retry_seconds)
        fields = {"last_error_code": code, "updated_at": datetime.now(timezone.utc),
                  "catalog_failure_count": failures,
                  "catalog_retry_after": datetime.now(timezone.utc) + timedelta(seconds=cooldown)}
        if code in {"invalid_api_key", "revoked_api_key"}:
            fields["enabled"] = False
        diagnostic = getattr(error, "diagnostic_code", None)
        safe_diagnostic = isinstance(diagnostic, str) and diagnostic in PRMASTER_DIAGNOSTIC_MESSAGES
        if safe_diagnostic:
            fields["last_error_diagnostic"] = diagnostic
        paused = await supplier_profiles_col().find_one_and_update({"_id": supplier_id,
            "profile_revision": profile["profile_revision"], "$or": [
                {"cache_checked_at": {"$exists": False}}, {"cache_checked_at": {"$lte": observed_at}}]},
            {"$set": fields, **({} if safe_diagnostic else {"$unset": {"last_error_diagnostic": ""}})},
            return_document=ReturnDocument.AFTER)
        await _sync_mapped_products(paused)
        raise
    now = datetime.now(timezone.utc)
    updated = await supplier_profiles_col().find_one_and_update({"_id": supplier_id,
        "profile_revision": profile["profile_revision"], "$or": [
            {"cache_checked_at": {"$exists": False}}, {"cache_checked_at": {"$lte": observed_at}}]},
        {"$set": {"cache_checked_at": observed_at, "updated_at": now},
        "$unset": {"last_error_code": "", "last_error_diagnostic": "", "catalog_failure_count": "", "catalog_retry_after": ""}},
        return_document=ReturnDocument.AFTER)
    if not updated:
        raise SupplierConfigError("Supplier settings changed during refresh. Refresh again.")
    await supplier_profiles_col().update_one({"_id": supplier_id,
        "profile_revision": profile["profile_revision"], "$or": [
            {"balance_checked_at": {"$exists": False}}, {"balance_checked_at": {"$lt": observed_at}}]},
        {"$set": {"balance": str(balance), "balance_checked_at": observed_at}})
    seen = []
    for product in products:
        key = hashlib.sha256(f"{supplier_id}:{product.product_id}".encode()).hexdigest()[:20]
        seen.append(key)
        try:
            await supplier_products_col().update_one({"_id": key, "supplier_id": supplier_id,
                "$and": [{"$or": [{"checked_at": {"$exists": False}}, {"checked_at": {"$lt": observed_at}}]},
                         {"$or": [{"credential_revision": {"$exists": False}},
                                  {"credential_revision": {"$lte": profile.get("credential_revision", 0)}}]}]}, {
                "$set": {"product_id": product.product_id, "name": product.name, "source_price": str(product.price),
                         "stock": product.stock, "status": product.status, "checked_at": observed_at,
                         "credential_revision": profile.get("credential_revision", 0),
                         "source_metadata": dict(getattr(product, "metadata", {}) or {})},
                "$setOnInsert": {"selected": False, "created_at": now},
                "$unset": {"stock_refresh_required": ""},
            }, upsert=True)
        except DuplicateKeyError:
            # A newer refresh/purchase/credential owns the existing cache row.
            continue
    await supplier_products_col().update_many({"supplier_id": supplier_id, "_id": {"$nin": seen},
        "$and": [{"$or": [{"checked_at": {"$exists": False}}, {"checked_at": {"$lt": observed_at}}]},
                 {"$or": [{"credential_revision": {"$exists": False}},
                          {"credential_revision": {"$lte": profile.get("credential_revision", 0)}}]}]},
        {"$set": {"stock": 0, "status": "unavailable", "checked_at": observed_at}})
    await _sync_mapped_products(await get_supplier(supplier_id))
    await audit_supplier(supplier_id, "catalog_refreshed", actor_id, {"count": len(seen)})
    return updated


async def set_product_selection(supplier_id, product_key, selected, actor_id):
    if type(selected) is not bool:
        raise SupplierConfigError("Choose selected or unselected.")
    product = await supplier_products_col().find_one_and_update({"_id": product_key, "supplier_id": supplier_id},
        {"$set": {"selected": selected}}, return_document=ReturnDocument.AFTER)
    if not product:
        raise SupplierConfigError("Product not found. Refresh the catalog.")
    await _sync_product(await get_supplier(supplier_id), product, toggle=True)
    await _sync_routed_products([product_key])
    await audit_supplier(supplier_id, "selection_changed", actor_id, {"product_key": product_key, "enabled": selected})
    return product


async def select_all_products(supplier_id, selected, actor_id):
    if type(selected) is not bool:
        raise SupplierConfigError("Choose selected or unselected.")
    result = await supplier_products_col().update_many({"supplier_id": supplier_id}, {"$set": {"selected": selected}})
    await _sync_mapped_products(await get_supplier(supplier_id), toggle=True)
    await audit_supplier(supplier_id, "bulk_selection_changed", actor_id, {"enabled": selected, "count": result.modified_count})
    return result.modified_count


def product_pricing_revision(product):
    value = product.get("pricing_revision", 0)
    if type(value) is not int or value < 0:
        raise SupplierConfigError("Product pricing revision needs review before changing prices.")
    return value


async def set_product_pricing(supplier_id, product_key, mode, value, actor_id, *,
                              expected_revision=None, expected_product_snapshot=None,
                              fixed_profit_inr="0"):
    if mode not in PRICING_MODES and mode is not None:
        raise SupplierConfigError("Choose a supported pricing rule.")
    changes = {"pricing_mode": mode, "markup_value": str(decimal_amount(value)) if mode else None,
               "fixed_profit_inr": str(decimal_amount(fixed_profit_inr)) if mode == "fixed_percentage" else None}
    profile = await get_supplier(supplier_id)
    original = await supplier_products_col().find_one({"_id": product_key, "supplier_id": supplier_id})
    if not profile or not original:
        raise SupplierConfigError("Product not found.")
    if expected_revision is not None and profile["profile_revision"] != expected_revision:
        raise SupplierConfigError("Supplier settings changed. Preview again before confirming.")
    selector = {"_id": product_key, "supplier_id": supplier_id}
    if expected_product_snapshot is not None:
        if set(expected_product_snapshot) - {"source_price", "pricing_mode", "markup_value", "fixed_profit_inr", "pricing_revision"}:
            raise SupplierConfigError("Unsupported product confirmation.")
        if any(original.get(field) != expected for field, expected in expected_product_snapshot.items()):
            raise SupplierConfigError("Product pricing changed. Preview again before confirming.")
        selector.update(expected_product_snapshot)
    selector["pricing_revision"] = original.get("pricing_revision", {"$exists": False})
    changes["pricing_revision"] = product_pricing_revision(original) + 1
    quote_supplier_product(profile, {**original, **changes})
    product = await supplier_products_col().find_one_and_update(selector,
        {"$set": changes}, return_document=ReturnDocument.AFTER)
    if not product:
        raise SupplierConfigError("Product pricing changed. Preview again before confirming.")
    await _sync_product(profile, product)
    await _sync_routed_products([product_key])
    await audit_supplier(supplier_id, "product_pricing_changed", actor_id, {"product_key": product_key, **changes})
    return product


async def set_product_metadata(supplier_id, product_key, changes, actor_id, *,
                               expected_revision=None, expected_product_snapshot=None):
    """Owner edits one allowlisted field, without erasing source metadata."""
    from utils.supplier_metadata import validate_metadata_changes

    changes = validate_metadata_changes(changes)
    profile = await get_supplier(supplier_id)
    original = await supplier_products_col().find_one({"_id": product_key, "supplier_id": supplier_id})
    if not profile or not original:
        raise SupplierConfigError("Product not found.")
    if expected_revision is not None and profile["profile_revision"] != expected_revision:
        raise SupplierConfigError("Supplier settings changed. Preview again before confirming.")
    selector = {"_id": product_key, "supplier_id": supplier_id}
    if expected_product_snapshot is not None:
        allowed = {"source_metadata", "customer_overrides", "metadata_revision", "name"}
        if (not isinstance(expected_product_snapshot, dict) or set(expected_product_snapshot) - allowed
                or any(original.get(k) != v for k, v in expected_product_snapshot.items())):
            raise SupplierConfigError("Product details changed. Preview again before confirming.")
        selector.update(expected_product_snapshot)
    revision = original.get("metadata_revision", 0)
    selector["metadata_revision"] = revision if "metadata_revision" in original else {"$exists": False}
    overrides = dict(original.get("customer_overrides") or {})
    for field, value in changes.items():
        if value is None:
            overrides.pop(field, None)
        else:
            overrides[field] = value
    candidate = {**original, "customer_overrides": overrides}
    effective_product_metadata(profile, candidate)
    product = await supplier_products_col().find_one_and_update(selector, {
        "$set": {"customer_overrides": overrides, "metadata_revision": revision + 1,
                 "metadata_updated_at": datetime.now(timezone.utc)},
    }, return_document=ReturnDocument.AFTER)
    if not product:
        raise SupplierConfigError("Product details changed. Preview again before confirming.")
    await _sync_product(profile, product)
    await _sync_routed_products([product_key])
    await audit_supplier(supplier_id, "product_details_changed", actor_id,
                         {"product_key": product_key, "count": len(changes)})
    return product


def supplier_snapshot(profile, product):
    from utils.supplier_metadata import source_variant_digest

    quote = quote_supplier_product(profile, product)
    return {"supplier_id": profile["_id"], "product_id": product["product_id"],
        "source_price": product["source_price"], **quote,
        "enabled": bool(profile.get("enabled") and not profile.get("last_error_code")
                        and profile.get("trust_status", "approved") == "approved"
                        and product.get("selected") and str(product.get("status", "")).lower() in AVAILABLE_PRODUCT_STATUSES
                        and product.get("credential_revision", 0) == profile.get("credential_revision", 0)),
        "stock": product.get("stock", 0), "checked_at": product.get("checked_at"),
        "profile_revision": profile["profile_revision"], "credential_revision": profile.get("credential_revision", 0),
        "pricing_revision": product_pricing_revision(product),
        "product_key": product["_id"],
        "source_variant_digest": source_variant_digest(product.get("name"), product.get("source_metadata"))}


async def mapped_plan_for_product(profile, product):
    """Return the current own mapping, never trust an orphan/foreign pointer."""
    service_id, plan_id = product.get("mapped_service_id"), product.get("mapped_plan_id")
    if not service_id and not plan_id:
        return None
    service = await services_col().find_one({"_id": service_id})
    plan = next((p for p in (service or {}).get("plans", []) if p.get("plan_id") == plan_id), None)
    source = (plan or {}).get("supplier_api") or {}
    direct = (source.get("supplier_id") == profile.get("_id")
              and source.get("product_id") == product.get("product_id")
              and source.get("product_key", product.get("_id")) == product.get("_id"))
    routed = product.get("_id") in ((plan or {}).get("supplier_route") or {}).get("offer_keys", [])
    if (not service or service.get("archived_at") or not plan or plan.get("archived_at")
            or plan.get("delivery_mode") != "supplier" or product.get("supplier_id") != profile.get("_id")
            or not (direct or routed)):
        raise SupplierConfigError("Product mapping changed. Reopen the published plan before editing.")
    return service, plan


async def direct_product_for_plan(service_id, plan):
    source = plan.get("supplier_api") or {}
    profile = await get_supplier(source.get("supplier_id"))
    product = await supplier_products_col().find_one({"supplier_id": source.get("supplier_id"),
        "product_id": source.get("product_id"), "mapped_service_id": service_id,
        "mapped_plan_id": plan.get("plan_id")})
    if not profile or not product or plan.get("supplier_route"):
        raise SupplierConfigError("Supplier mapping needs owner review before changing price.")
    await mapped_plan_for_product(profile, product)
    return profile, product


async def _sync_product(profile, product, *, toggle=False):
    service_id, plan_id = product.get("mapped_service_id"), product.get("mapped_plan_id")
    if not profile or not service_id or not plan_id:
        return
    latest = await get_supplier(profile["_id"])
    if not latest:
        return
    profile = latest
    latest_product = await supplier_products_col().find_one({"_id": product["_id"], "supplier_id": profile["_id"]})
    if not latest_product:
        return
    product = latest_product
    service_id, plan_id = product.get("mapped_service_id"), product.get("mapped_plan_id")
    if not service_id or not plan_id:
        return
    document = await services_col().find_one({"_id": service_id})
    existing = next((p for p in (document or {}).get("plans", []) if p.get("plan_id") == plan_id), None)
    if existing and existing.get("supplier_route"):
        from utils.supplier_routing import sync_routed_plan
        await sync_routed_plan(service_id, plan_id)
        return
    metadata = None
    try:
        if (existing and existing.get("supplier_details_mode") != "mine"
                and isinstance(existing.get("supplier_metadata_snapshot"), dict)):
            # Validate before any enable/stock write: a second disabling write
            # would leave an observable unsafe sale-ready window.
            metadata = effective_product_metadata(profile, product)
        snapshot = supplier_snapshot(profile, product)
        stock = snapshot["stock"] if snapshot["enabled"] else 0
        old_source = (existing or {}).get("supplier_api") or {}
        checked, previous_checked = product.get("checked_at"), old_source.get("checked_at")
        if isinstance(checked, datetime) and isinstance(previous_checked, datetime):
            checked = checked.replace(tzinfo=timezone.utc) if checked.tzinfo is None else checked
            previous_checked = previous_checked.replace(tzinfo=timezone.utc) if previous_checked.tzinfo is None else previous_checked
            previous_stock = old_source.get("stock")
            if checked <= previous_checked and type(previous_stock) is int and previous_stock >= 0:
                # BSON rounds timestamps to milliseconds. Equal-tick purchase
                # invalidation is newer evidence too; do not resurrect stock.
                stock = min(stock, previous_stock)
                snapshot["stock"] = min(snapshot["stock"], previous_stock)
        changes = {"plans.$[p].price": float(snapshot["selling_price_inr"]),
                   "plans.$[p].unit_cost": float(snapshot["unit_cost_inr"]),
                   "plans.$[p].stock": stock, "plans.$[p].supplier_api": snapshot}
    except SupplierConfigError:
        changes = {"plans.$[p].stock": 0, "plans.$[p].supplier_api.enabled": False}
    if toggle:
        changes["plans.$[p].is_active"] = bool(profile.get("enabled") and product.get("selected"))
    synced = await services_col().update_one({"_id": service_id, "plans": {"$elemMatch": {
        "plan_id": plan_id, "delivery_mode": "supplier",
        "supplier_binding_pending": {"$exists": False},
        "supplier_api.supplier_id": profile["_id"], "supplier_api.product_id": product["product_id"],
        "supplier_api.stock": ((existing or {}).get("supplier_api") or {}).get("stock", {"$exists": False}),
        "$and": [
            {"$or": [{"supplier_api.profile_revision": {"$exists": False}},
                     {"supplier_api.profile_revision": {"$lte": profile["profile_revision"]}}]},
            {"$or": [{"supplier_api.pricing_revision": {"$exists": False}},
                     {"supplier_api.pricing_revision": {"$lte": product_pricing_revision(product)}}]},
            {"$or": [{"supplier_api.credential_revision": {"$exists": False}},
                     {"supplier_api.credential_revision": {"$lte": profile.get("credential_revision", 0)}}]},
            {"$or": [{"supplier_api.checked_at": {"$exists": False}},
                     {"supplier_api.checked_at": {"$lte": product.get("checked_at")}}]},
        ],
    }}}, {"$set": changes}, array_filters=[{"p.plan_id": plan_id}])
    if not synced.matched_count:
        return  # A newer price/credential/purchase owns the plan, including its terms.
    # Refresh only inherited fields. Direct admin edits survive future imports.
    # Each field has its own CAS fence, so a concurrent owner edit is not lost.
    if metadata is not None:
        metadata.setdefault("warranty", "No warranty")
        metadata.setdefault("description", "")
        metadata.setdefault("delivery_type", "Digital product")
        metadata.setdefault("required_info", "")
        saved = existing["supplier_metadata_snapshot"]
        for field, value in metadata.items():
            if field in (existing.get("supplier_plan_overrides") or []):
                continue
            if field in saved and existing.get(field) != saved[field]:
                continue
            if field not in saved and field in existing:
                continue
            patch = {f"plans.$[p].{field}": value,
                     f"plans.$[p].supplier_metadata_snapshot.{field}": value}
            if field == "required_info":
                patch["plans.$[p].required_info_mode"] = "custom" if value else "disabled"
            await services_col().update_one({"_id": service_id, "plans": {"$elemMatch": {
                "plan_id": plan_id, "delivery_mode": "supplier",
                "supplier_binding_pending": {"$exists": False},
                "supplier_details_mode": {"$ne": "mine"},
                "supplier_api.supplier_id": profile["_id"], "supplier_api.product_id": product["product_id"],
                "supplier_plan_overrides." + field: {"$ne": True}, field: saved.get(field, {"$exists": False}),
                "supplier_metadata_snapshot." + field: saved.get(field, {"$exists": False}),
            }}}, {"$set": patch}, array_filters=[{"p.plan_id": plan_id}])


async def _sync_mapped_products(profile, *, toggle=False):
    if profile:
        products = await list_supplier_products(profile["_id"])
        for product in products:
            await _sync_product(profile, product, toggle=toggle)
        await _sync_routed_products([p["_id"] for p in products])


async def _sync_routed_products(product_keys):
    if not product_keys:
        return
    documents = await services_col().find({"plans.supplier_route.offer_keys": {"$in": product_keys}}).to_list(length=None)
    if not documents:
        return
    from utils.supplier_routing import sync_routed_plan
    for service in documents:
        for plan in service.get("plans", []):
            if set((plan.get("supplier_route") or {}).get("offer_keys", [])) & set(product_keys):
                await sync_routed_plan(service["_id"], plan["plan_id"])


async def create_destination_service(name, actor_id):
    name = str(name or "").strip()
    if not name or len(name) > 80:
        raise SupplierConfigError("Enter a service name between 1 and 80 characters.")
    service = new_service(name)
    await services_col().insert_one(service)
    await audit_supplier(None, "destination_created", actor_id, {"service_id": service["_id"]})
    return service["_id"]


async def create_destination_subservice(parent_id, name, actor_id):
    name = " ".join(str(name or "").split())
    if not name or len(name) > 64:
        raise SupplierConfigError("Enter a Sub-service name between 1 and 64 characters.")
    parent = await services_col().find_one({"_id": parent_id, "archived_at": None, "is_active": {"$ne": False}})
    if not parent or parent.get("parent_service_id") or parent.get("service_kind") == "telegram_accounts":
        raise SupplierConfigError("Choose an active Main Service that supports Sub-services.")
    children = await services_col().find({"parent_service_id": parent_id}).to_list(length=None)
    if any(str(child.get("name") or "").casefold() == name.casefold() for child in children):
        raise SupplierConfigError("A Sub-service with this name already exists in that Main Service.")
    service = new_service(name, category_id=parent.get("category_id"))
    service.update({"parent_service_id": parent_id, "parent_service_name": parent.get("name"),
                    "parent_is_active": True})
    await services_col().insert_one(service)
    await audit_supplier(None, "destination_subservice_created", actor_id,
                         {"service_id": service["_id"], "parent_service_id": parent_id})
    return service["_id"]


def destination_evidence(service):
    return {field: service.get(field) for field in
            ("parent_service_id", "name", "service_kind", "is_active", "archived_at")}


async def validate_publish_destination(service_id, expected=None):
    service = await services_col().find_one({"_id": service_id, "is_active": {"$ne": False}, "archived_at": None})
    if not service or service.get("service_kind") == "telegram_accounts":
        raise SupplierConfigError("Destination is unavailable. Open a fresh preview.")
    if expected is not None and destination_evidence(service) != expected:
        raise SupplierConfigError("Destination hierarchy/details changed. Open a fresh preview.")
    if service.get("parent_service_id"):
        parent = await services_col().find_one({"_id": service["parent_service_id"],
            "is_active": {"$ne": False}, "archived_at": None})
        if not parent or parent.get("parent_service_id") or parent.get("service_kind") == "telegram_accounts":
            raise SupplierConfigError("Destination Main Service is unavailable. Open a fresh preview.")
    return service


async def publish_selected_products(supplier_id, service_id, actor_id, *,
                                    expected_revision=None, expected_product_keys=None,
                                    expected_product_snapshots=None, product_keys=None, expected_destination=None):
    profile = await get_supplier(supplier_id)
    service = await validate_publish_destination(service_id, expected_destination)
    if not profile or not service:
        raise SupplierConfigError("Supplier or destination service not found.")
    if service.get("service_kind") == "telegram_accounts":
        raise SupplierConfigError("Choose a regular service for supplier products, not Telegram Account stock.")
    private_names = {str(value).strip().casefold() for value in
                     [profile.get("name"), *(profile.get("aliases") or [])] if value}
    if str(service.get("name") or "").strip().casefold() in private_names:
        raise SupplierConfigError("This destination uses the private supplier name. Rename it to a customer-facing service before publishing.")
    if expected_revision is not None and profile["profile_revision"] != expected_revision:
        raise SupplierConfigError("Supplier settings changed. Preview again before publishing.")
    if not profile.get("enabled") or not profile.get("key_configured"):
        raise SupplierConfigError("Enable the connected supplier before publishing.")
    if profile.get("trust_status", "approved") != "approved":
        raise SupplierConfigError("Approve this supplier before publishing products for sale.")
    selected_products = [p for p in await list_supplier_products(supplier_id) if p.get("selected")]
    if product_keys is not None:
        requested = set(product_keys)
        if not requested or len(requested) != len(product_keys):
            raise SupplierConfigError("Choose one or more selected products.")
        products = [p for p in selected_products if p["_id"] in requested]
        if len(products) != len(requested):
            raise SupplierConfigError("Product selection changed. Preview again before publishing.")
    else:
        products = selected_products
    if not products:
        raise SupplierConfigError("Select at least one product.")
    if expected_product_keys is not None and sorted(p["_id"] for p in products) != sorted(expected_product_keys):
        raise SupplierConfigError("Product selection changed. Preview again before publishing.")
    if expected_product_snapshots is not None:
        allowed = {"source_price", "stock", "pricing_mode", "markup_value", "fixed_profit_inr", "pricing_revision", "status", "credential_revision",
                   "source_metadata", "customer_overrides", "metadata_revision", "name"}
        if set(expected_product_snapshots) != {p["_id"] for p in products}:
            raise SupplierConfigError("Product selection changed. Preview again before publishing.")
        for product in products:
            saved = expected_product_snapshots[product["_id"]]
            if not isinstance(saved, dict) or set(saved) - allowed or any(product.get(k) != v for k, v in saved.items()):
                raise SupplierConfigError("Catalog changed. Preview again before publishing.")
    # Validate the entire selection before making any new product sale-ready.
    snapshots = [(product, supplier_snapshot(profile, product)) for product in products]
    metadata_by_key = {}
    for product, _snapshot in snapshots:
        metadata = effective_product_metadata(profile, product)
        if not metadata.get("duration"):
            raise SupplierConfigError("Set the imported plan duration before publishing. This supplier did not provide a duration.")
        metadata_by_key[product["_id"]] = metadata
        checked = product.get("checked_at")
        if not isinstance(checked, datetime):
            raise SupplierConfigError("Refresh the supplier catalog before publishing.")
        checked = checked.replace(tzinfo=timezone.utc) if checked.tzinfo is None else checked
        now = datetime.now(timezone.utc)
        if checked < now - timedelta(seconds=SUPPLIER_CACHE_SECONDS) or checked > now + timedelta(seconds=60):
            raise SupplierConfigError("Catalog is stale. Refresh before publishing.")
        if product.get("mapped_service_id") not in {None, service_id}:
            raise SupplierConfigError("A selected product is mapped to another service. Unselect it or use that destination.")
    for product, snapshot in snapshots:
        service = await validate_publish_destination(service_id, expected_destination)
        metadata = metadata_by_key[product["_id"]]
        plan_id = product.get("mapped_plan_id") or hashlib.sha256(f"supplier:{supplier_id}:{product['product_id']}".encode()).hexdigest()[:16]
        plan = new_plan(metadata["name"], float(snapshot["selling_price_inr"]), metadata["duration"],
            stock=product["stock"] if snapshot["enabled"] else 0,
            warranty=metadata.get("warranty") or "No warranty", delivery_mode="supplier",
            delivery_type=metadata.get("delivery_type") or "Digital product", description=metadata.get("description") or "")
        plan.update(metadata)
        metadata = {**metadata, "warranty": plan["warranty"], "description": plan["description"],
                    "delivery_type": plan["delivery_type"], "required_info": metadata.get("required_info") or ""}
        plan.update({"plan_id": plan_id, "unit_cost": float(snapshot["unit_cost_inr"]),
                     "supplier_api": snapshot, "supplier_metadata_snapshot": metadata,
                     "required_info_mode": "custom" if metadata["required_info"] else "disabled",
                     "required_info": metadata["required_info"]})
        # Claim the destination BEFORE exposing a plan. A crash between claim
        # and push resumes at this same deterministic destination; concurrent
        # imports must not overwrite an owner's different service mapping.
        claimed = await supplier_products_col().update_one({
            "_id": product["_id"], "supplier_id": supplier_id, "selected": True,
            "mapped_service_id": product.get("mapped_service_id"),
            "mapped_plan_id": product.get("mapped_plan_id"),
        }, {"$set": {"mapped_service_id": service_id, "mapped_plan_id": plan_id}})
        if not claimed.matched_count:
            latest = await supplier_products_col().find_one({"_id": product["_id"], "supplier_id": supplier_id})
            if (not latest or latest.get("selected") is not True
                    or latest.get("mapped_service_id") != service_id or latest.get("mapped_plan_id") != plan_id):
                raise SupplierConfigError("A product destination changed. Reopen the mapping before publishing.")
        # Deterministic plan IDs and conditional push prevent duplicate imports
        # after a restart/double-confirm without replacing an existing plan.
        service = await validate_publish_destination(service_id, expected_destination)
        await services_col().update_one({"_id": service_id, "is_active": {"$ne": False}, "archived_at": None,
            "parent_service_id": service.get("parent_service_id"), "name": service.get("name"),
            "plans.plan_id": {"$ne": plan_id}},
            {"$push": {"plans": plan}})
        await validate_publish_destination(service_id, expected_destination)
        await _sync_product(profile, {**product, "mapped_service_id": service_id, "mapped_plan_id": plan_id}, toggle=True)
    await audit_supplier(supplier_id, "products_published", actor_id, {"count": len(snapshots), "service_id": service_id})
    return len(snapshots)


async def list_supplier_jobs(supplier_id, limit=20, page=1):
    limit = min(max(int(limit), 1), 20)
    return await supplier_jobs_col().find({"supplier_id": supplier_id}, {
        "delivery_ciphertext": 0, "keys_ciphertext": 0, "privacy_context_ciphertext": 0,
    }).sort("created_at", -1).skip((max(int(page), 1) - 1) * limit).limit(limit).to_list(length=limit)


async def get_supplier_job(supplier_id, order_id):
    return await supplier_jobs_col().find_one({"_id": order_id, "supplier_id": supplier_id},
        {"delivery_ciphertext": 0, "keys_ciphertext": 0, "privacy_context_ciphertext": 0})


async def supplier_reports(supplier_id=None):
    """Private operational report: bounded records, no credentials/customer data.

    This is explicitly a recent 30-day/5000-job window, not a fictional lifetime
    reliability score. Exact history remains in the durable jobs and events.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(days=30)
    selector = {"created_at": {"$gte": cutoff}}
    if supplier_id is not None:
        # A configured but unused backup did no work and spent no money. Only
        # current/actually attempted sources belong in their activity report.
        selector["$or"] = [{"supplier_id": supplier_id}, {"attempt_history.supplier_id": supplier_id},
                           {"route_attempts.supplier_id": supplier_id}]
    jobs = await supplier_jobs_col().find(selector, {
        "keys_ciphertext": 0, "delivery_ciphertext": 0, "privacy_context_ciphertext": 0,
    }).sort("created_at", -1).limit(5001).to_list(length=5001)
    truncated = len(jobs) > 5000
    jobs = jobs[:5000]
    counts = {}
    spend = Decimal(0)
    margin = Decimal(0)
    margin_unknown = 0
    durations = []
    fallback_count = 0
    for job in jobs:
        state = str(job.get("state") or "unknown")
        counts[state] = counts.get(state, 0) + 1
        attempts = job.get("route_attempts") or job.get("attempt_history") or []
        identities = {str(event.get("attempt_id")) for event in attempts if event.get("attempt_id")}
        fallback_count += (max(0, len(identities) - 1) if identities
                           else max(0, int(job.get("route_index", 0))))
        try:
            quantity = decimal_amount(job.get("quantity", 1), positive=True)
            cost = None
            owns_purchase = supplier_id is None or job.get("supplier_id") == supplier_id
            if owns_purchase and job.get("actual_cost_inr") is not None:
                cost = decimal_amount(job["actual_cost_inr"], positive=True)
            elif owns_purchase and state == "completed":
                cost = decimal_amount(job.get("purchase_unit_cost_inr"), positive=True) * quantity
            if cost is not None:
                spend += cost
            if owns_purchase and state == "completed":
                paid = job.get("paid_amount_inr", job.get("final_price"))
                if paid is None or cost is None:
                    margin_unknown += 1
                else:
                    margin += decimal_amount(paid) - cost
        except SupplierConfigError:
            if state == "completed" and (supplier_id is None or job.get("supplier_id") == supplier_id):
                margin_unknown += 1
        if state != "completed":
            continue
        start, finish = job.get("created_at"), job.get("completed_at")
        if isinstance(start, datetime) and isinstance(finish, datetime):
            start = start.replace(tzinfo=timezone.utc) if start.tzinfo is None else start
            finish = finish.replace(tzinfo=timezone.utc) if finish.tzinfo is None else finish
            if finish >= start:
                durations.append((finish - start).total_seconds())
    return {"counts": counts, "total_orders": len(jobs), "completed_orders": counts.get("completed", 0),
            "uncertain_orders": counts.get("uncertain", 0) + counts.get("manual_review", 0),
            "fallback_count": fallback_count, "spend_inr": str(spend.quantize(CENT)),
            "estimated_margin_inr": str(margin.quantize(CENT)), "margin_unknown_orders": margin_unknown,
            "average_delivery_seconds": sum(durations) / len(durations) if durations else None,
            "window_days": 30, "record_limit": 5000, "truncated": truncated,
            "report_scope": "attempted_orders" if supplier_id is not None else "all_orders"}


async def refresh_active_supplier_catalogs():
    """Refresh configured active providers only; never create a purchase."""
    profiles = await supplier_profiles_col().find({"enabled": True, "key_configured": True}).to_list(length=None)
    # Work in fixed small batches, not one unbounded task per provider.
    async def check(profile):
        try:
            await refresh_supplier(profile["_id"], None)
        except Exception:  # noqa: BLE001 - only a profile ID is safe in logs.
            logger.warning("Supplier catalog refresh deferred for profile %s", profile["_id"])
    for offset in range(0, len(profiles), 3):
        await asyncio.gather(*(check(profile) for profile in profiles[offset:offset + 3]))


async def record_supplier_purchase_result(supplier_id, product_id, quantity, balance_after,
                                         profile_revision, purchased_at, order_id,
                                         credential_revision=None):
    """Idempotent cache invalidation; never a new purchase or a guessed stock count.

    A supplier can share inventory with unrelated buyers. Invalidate stale stock
    and schedule a bounded GET refresh instead of repeatedly subtracting it.
    A cache newer than this purchase, or a replaced credential, stays untouched.
    """
    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
        raise SupplierConfigError("Invalid purchase quantity.")
    if not isinstance(purchased_at, datetime):
        raise SupplierConfigError("Invalid purchase timestamp.")
    purchased_at = (purchased_at.replace(tzinfo=timezone.utc) if purchased_at.tzinfo is None
                    else purchased_at.astimezone(timezone.utc))
    profile = await get_supplier(supplier_id)
    if not profile:
        return True
    if credential_revision is None:
        if profile.get("profile_revision") != profile_revision:
            return True
    elif profile.get("credential_revision", 0) != credential_revision:
        return True
    selector = {"_id": supplier_id, "credential_revision": profile.get("credential_revision", 0)}
    if "credential_revision" not in profile:
        selector.pop("credential_revision")
        selector["profile_revision"] = profile_revision
    if balance_after is not None:
        balance = str(decimal_amount(balance_after))
        await supplier_profiles_col().update_one({**selector, "$or": [
            {"balance_checked_at": {"$exists": False}}, {"balance_checked_at": {"$lte": purchased_at}}]},
            {"$set": {"balance": balance, "balance_checked_at": purchased_at}})
    product_selector = {"supplier_id": supplier_id, "product_id": product_id,
        "$and": [{"$or": [{"checked_at": {"$exists": False}}, {"checked_at": {"$lt": purchased_at}}]}]}
    if credential_revision is not None:
        product_selector["$and"].append({"$or": ([{"credential_revision": {"$exists": False}},
            {"credential_revision": 0}] if credential_revision == 0 else [{"credential_revision": credential_revision}])})
    result = await supplier_products_col().update_one(product_selector,
        {"$set": {"stock": 0, "checked_at": purchased_at, "stock_refresh_required": True,
                  "last_purchase_order_id": str(order_id)}})
    product = await supplier_products_col().find_one({"supplier_id": supplier_id, "product_id": product_id})
    if result.matched_count or (product and product.get("stock_refresh_required")
                               and product.get("last_purchase_order_id") == str(order_id)):
        await supplier_profiles_col().update_one(selector,
            {"$set": {"next_catalog_refresh_at": datetime.now(timezone.utc)}})
        if product:
            await _sync_product(profile, product)
            await _sync_routed_products([product["_id"]])
    return True


async def refresh_due_supplier_catalogs(limit=5):
    """Only purchase-invalidated profiles, not an all-provider 15-second scan."""
    now = datetime.now(timezone.utc)
    profiles = await supplier_profiles_col().find({"enabled": True, "key_configured": True,
        "next_catalog_refresh_at": {"$lte": now}}).sort("next_catalog_refresh_at", 1).limit(limit).to_list(length=limit)
    for profile in profiles:
        # A failed refresh has its own cooldown, without flooding the provider.
        result = await supplier_profiles_col().update_one({"_id": profile["_id"],
            "next_catalog_refresh_at": profile["next_catalog_refresh_at"]},
            {"$set": {"next_catalog_refresh_at": now + timedelta(minutes=2)}})
        if not result.matched_count:
            continue
        try:
            await refresh_supplier(profile["_id"], None)
        except Exception:  # noqa: BLE001 - only a profile ID is safe to log.
            logger.warning("Supplier stock refresh deferred for profile %s", profile["_id"])
            continue
        await supplier_profiles_col().update_one({"_id": profile["_id"],
            "next_catalog_refresh_at": now + timedelta(minutes=2)}, {"$unset": {"next_catalog_refresh_at": ""}})
