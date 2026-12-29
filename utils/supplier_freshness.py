"""Shared read-time supplier freshness. Only the existing bounded GET path runs.

The 15-minute purchase cache limit is not a promise that display rates are live.
Refresh display data after a minute, coalesce requests and retain provider retry
limits. Never mutate paid quotes, invent stock or expose a supplier to customers.
"""

import asyncio
from copy import deepcopy
from datetime import datetime, timezone

from utils import suppliers
from utils.supplier_registry import PROVIDER_BASE_URLS

DISPLAY_MAX_AGE_SECONDS = 60
DISPLAY_WAIT_SECONDS = 8


def price_current(profile, product):
    checked = product.get("checked_at")
    if not isinstance(checked, datetime):
        return False
    checked = (
        checked.replace(tzinfo=timezone.utc) if checked.tzinfo is None else checked
    )
    age = (datetime.now(timezone.utc) - checked).total_seconds()
    return (
        0 <= age < DISPLAY_MAX_AGE_SECONDS
        and product.get("credential_revision", 0)
        == profile.get("credential_revision", 0)
        and not profile.get("last_error_code")
    )


async def refresh_catalogs(profiles, products, actor_id=None):
    from utils.supplier_routing import refresh_search_suppliers

    grouped = {}
    for product in products:
        grouped.setdefault(product.get("supplier_id"), []).append(product)
    ids = []
    for profile in profiles:
        if (
            profile.get("archived_at")
            or not profile.get("key_configured")
            or not profile.get("api_key_ciphertext")
            or not PROVIDER_BASE_URLS.get(profile.get("provider_kind"))
        ):
            continue
        rows = grouped.get(profile["_id"], [])
        stamp = profile.get("cache_checked_at")
        # A recent empty catalog is valid too. Legacy nonempty catalogs can
        # establish freshness through their actual product timestamps.
        empty_current = not rows and price_current(
            profile,
            {
                "checked_at": stamp,
                "credential_revision": profile.get("credential_revision", 0),
            },
        )
        if not empty_current and (
            not rows or any(not price_current(profile, row) for row in rows)
        ):
            ids.append(profile["_id"])
    results = []
    try:
        async with asyncio.timeout(DISPLAY_WAIT_SECONDS):
            for offset in range(0, len(ids), 50):
                results.extend(
                    await refresh_search_suppliers(ids[offset : offset + 50], actor_id)
                )
    except TimeoutError:
        # Existing shielded singleflight GETs finish in the background. A slow
        # provider must not hold the whole Telegram screen open indefinitely.
        completed = {result["supplier_id"] for result in results}
        results.extend(
            {"supplier_id": supplier_id, "state": "pending", "code": "refresh_pending"}
            for supplier_id in ids
            if supplier_id not in completed
        )
    return results


async def supplier_catalog(supplier_id, actor_id=None):
    profile = await suppliers.get_supplier(supplier_id)
    products = await suppliers.list_supplier_products(supplier_id)
    if profile and await refresh_catalogs([profile], products, actor_id):
        profile = await suppliers.get_supplier(supplier_id)
        products = await suppliers.list_supplier_products(supplier_id)
    return profile, products


async def current_services(services, collection):
    """Refresh via the canonical fenced writer, then read one catalog batch.

    Never rebuild a sale snapshot here: doing so could reopen a metadata safety
    disable or overwrite newer purchase invalidation evidence. Paid history and
    routed owner-set retail prices remain outside repricing.
    """
    ids = set()
    for service in services:
        for plan in service.get("plans", []):
            if plan.get("delivery_mode") != "supplier":
                continue
            source = plan.get("supplier_api") or {}
            if source.get("supplier_id"):
                ids.add(source["supplier_id"])
            for offer in (plan.get("supplier_route") or {}).get("offers", []):
                if offer.get("supplier_id"):
                    ids.add(offer["supplier_id"])
    if not ids:
        return services
    selector = {"_id": {"$in": list(ids)}}
    product_selector = {"supplier_id": {"$in": list(ids)}}
    profiles = (
        await suppliers.supplier_profiles_col().find(selector).to_list(length=None)
    )
    products = (
        await suppliers.supplier_products_col()
        .find(product_selector)
        .to_list(length=None)
    )
    if await refresh_catalogs(profiles, products):
        profiles = (
            await suppliers.supplier_profiles_col().find(selector).to_list(length=None)
        )
        products = (
            await suppliers.supplier_products_col()
            .find(product_selector)
            .to_list(length=None)
        )
    by_id = {profile["_id"]: profile for profile in profiles}
    service_ids = [service["_id"] for service in services]
    # Refresh/settings sync may already have updated every mapped plan. Compare
    # against the committed batch, never the caller's pre-network input.
    latest = await collection.find({"_id": {"$in": service_ids}}).to_list(length=None)
    plans = {
        (service["_id"], plan.get("plan_id")): plan
        for service in latest
        for plan in service.get("plans", [])
    }
    repaired = False
    for product in products:
        profile = by_id.get(product.get("supplier_id"))
        plan = plans.get(
            (product.get("mapped_service_id"), product.get("mapped_plan_id"))
        )
        if not profile or not plan or plan.get("supplier_route"):
            continue
        source = plan.get("supplier_api") or {}
        if (
            plan.get("delivery_mode") != "supplier"
            or source.get("supplier_id") != profile["_id"]
            or source.get("product_id") != product.get("product_id")
        ):
            continue
        try:
            expected = suppliers.supplier_snapshot(profile, product)
        except suppliers.SupplierConfigError:
            expected = None
        # Normal recent reads need one batch query, not a write/three reads per
        # product. Only drift uses the existing canonical metadata-aware writer.
        if expected is None or any(
            source.get(key) != value for key, value in expected.items()
        ):
            await suppliers._sync_product(profile, product)
            repaired = True
    # One batch, not thousands of sequential service round trips. Keep the
    # original ordering, but never resurrect a service deleted during GETs.
    if repaired:
        latest = await collection.find({"_id": {"$in": service_ids}}).to_list(
            length=None
        )
    latest_by_id = {service["_id"]: service for service in latest}
    result = []
    for original in services:
        document = latest_by_id.get(original["_id"])
        if not document:
            continue
        service = deepcopy(document)
        for plan in service.get("plans", []):
            if plan.get("delivery_mode") != "supplier" or plan.get("supplier_route"):
                continue
            source = plan.get("supplier_api") or {}
            profile = by_id.get(source.get("supplier_id"))
            if (
                not profile
                or not price_current(profile, source)
                or source.get("profile_revision", -1)
                < profile.get("profile_revision", 0)
                or source.get("enabled") is not True
                or plan.get("supplier_binding_pending")
            ):
                plan["is_active"] = False
        result.append(service)
    return result
