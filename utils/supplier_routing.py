"""Private cached supplier comparison and explicitly approved equivalent routes.

Search similarity never authorizes a substitution. Route offers freeze their
actual source variant and key identity; an incomplete or changed variant is
excluded rather than guessed. No purchase request is made by this module.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
import unicodedata
from copy import deepcopy
from datetime import datetime, timezone
from decimal import ROUND_FLOOR, Decimal
from difflib import SequenceMatcher

from utils import suppliers
from utils.supplier_metadata import (
    METADATA_LIMITS,
    customer_safe_text,
    effective_product_metadata,
)
from utils.supplier_search_filters import matches_filters, normalize_filters

ROUTE_MODES = {"best_rate", "priority", "fixed"}
SEARCH_MODES = {"cheapest", "recommended", "priority"}
VARIANT_FIELDS = ("duration", "edition", "region", "account_type", "device_limit", "warranty", "required_info", "delivery_type")
MAX_OFFERS = 50
MAX_SEARCH_RESULTS = 200
_DURATION_PATTERN = re.compile(r"\b(\d+)\s*(months?|mos?|m|years?|yrs?|y|weeks?|w|days?|d)\b", re.IGNORECASE)
# These exact identities only reject clearly different products. They never
# fuzzy-match a search result into a route or infer unknown source terms.
_KNOWN_PRODUCT_BRANDS = {
    "netflix": ("netflix",),
    "spotify": ("spotify",),
    "youtube": ("youtube", "you tube"),
    "amazon_prime": ("amazon prime", "prime video"),
    "hotstar": ("hotstar", "jiohotstar", "jio hotstar"),
    "sonyliv": ("sonyliv", "sony liv"),
    "zee5": ("zee5", "zee 5"),
    "hoichoi": ("hoichoi",),
    "aha": ("aha",),
    "gemini": ("gemini",),
    "google_one": ("google one",),
    "microsoft_365": ("microsoft 365", "office 365"),
    "crunchyroll": ("crunchyroll",),
}
_refresh_tasks: dict[tuple, asyncio.Task] = {}
_refresh_cooldowns: dict[tuple, float] = {}
_refresh_semaphores: dict[object, asyncio.Semaphore] = {}


def _now():
    return datetime.now(timezone.utc)


def _normal(value):
    if value is None:
        return ""
    return " ".join(re.sub(r"[^\w]+", " ", unicodedata.normalize("NFKC", str(value)).casefold()).split())


def _fresh(value, now=None):
    if not isinstance(value, datetime):
        return False
    value = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    age = ((now or _now()) - value).total_seconds()
    return 0 <= age <= suppliers.SUPPLIER_CACHE_SECONDS


def _variant(product):
    # These are the actual provider's terms, not customer-facing overrides.
    fields = {key: (product.get("source_metadata") or {}).get(key) for key in VARIANT_FIELDS}
    fields["name"] = product.get("name")
    fields["customer_overrides"] = product.get("customer_overrides") or {}
    return hashlib.sha256(json.dumps(fields, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


def _known_product_brands(value):
    normalized = f" {_normal(value)} "
    return frozenset(brand for brand, aliases in _KNOWN_PRODUCT_BRANDS.items()
                     if any(f" {alias} " in normalized for alias in aliases))


def _search_brand_intent(query):
    """Use a unique close brand spelling to narrow suggestions, never routes."""
    exact = _known_product_brands(query)
    if exact:
        return exact
    words = _normal(query).split()
    matches = {brand for brand, aliases in _KNOWN_PRODUCT_BRANDS.items()
               for alias in aliases if " " not in alias and len(alias) >= 5
               if any(len(word) >= 5 and abs(len(word) - len(alias)) <= 2
                      and SequenceMatcher(None, word, alias).ratio() >= .82
                      for word in words)}
    return frozenset(matches) if len(matches) == 1 else frozenset()


def _term(field, value):
    if field == "duration" and value:
        identity = _duration_identity(value)
        if identity is not None:
            return identity
        from utils.helpers import normalize_plan_duration
        try:
            return _normal(normalize_plan_duration(str(value)))
        except ValueError:
            return _normal(value)
    return _normal(value)


def _duration_identity(value):
    value = _normal(value)
    if value in {"permanent", "lifetime", "unlimited"}:
        return (0, "permanent")
    if value == "monthly":
        return (1, "months")
    if value in {"yearly", "annually", "annual"}:
        return (12, "months")
    match = _DURATION_PATTERN.fullmatch(value)
    if not match:
        return None
    number, unit = int(match[1]), match[2].casefold()
    if not number:
        return None
    if unit.startswith("y"):
        return number * 12, "months"
    if unit.startswith("m"):
        return number, "months"
    if unit.startswith("w"):
        return number * 7, "days"
    return number, "days"


def _matches(canonical, profile, product):
    """Return absent fields, or reject known mismatches (including overrides)."""
    effective = effective_product_metadata(profile, product)
    actual = product.get("source_metadata") or {}
    missing = []
    expected_brands = _known_product_brands(canonical.get("name"))
    raw_brands = _known_product_brands(product.get("name"))
    if expected_brands and raw_brands and expected_brands != raw_brands:
        raise suppliers.SupplierConfigError("The source offer is a different product brand.")
    if not expected_brands or not raw_brands:
        missing.append("product identity")
    for field in VARIANT_FIELDS:
        expected = canonical.get(field)
        given = effective.get(field)
        raw = actual.get(field)
        if field == "required_info" and isinstance(expected, dict):
            expected = expected.get("prompt") or expected.get("label")
        # Both customer terms and known supplier terms must agree. Overrides
        # cannot disguise a 12-month item as the canonical one-month item.
        if expected not in (None, ""):
            if given not in (None, "") and _term(field, expected) != _term(field, given):
                raise suppliers.SupplierConfigError(f"The selected offer has a different {field.replace('_', ' ')}.")
            if raw not in (None, "") and _term(field, expected) != _term(field, raw):
                raise suppliers.SupplierConfigError(f"The source offer has a different {field.replace('_', ' ')}.")
        if expected in (None, "") or raw in (None, ""):
            missing.append(field)
    return missing


def _wallet_identity(profile):
    try:
        key = suppliers.decrypt_supplier_secret(profile.get("api_key_ciphertext") or "")
    except suppliers.SupplierConfigError:
        return None
    return hashlib.sha256(f"{profile.get('provider_kind')}:{key}".encode()).hexdigest()


def _offer(profile, product, canonical, quantity, *, missing_confirmed=False, digest=None):
    if not profile or profile.get("trust_status") != "approved":
        return None, "unapproved"
    if profile.get("enabled") is not True or profile.get("key_configured") is not True or profile.get("last_error_code"):
        return None, "unavailable"
    if not _fresh(product.get("checked_at")) or not _fresh(profile.get("balance_checked_at")):
        return None, "refresh_required"
    credential_revisions = (product.get("credential_revision", 0), profile.get("credential_revision", 0))
    if (any(type(value) is not int or value < 0 for value in credential_revisions)
            or credential_revisions[0] != credential_revisions[1]):
        return None, "credentials_changed"
    if type(profile.get("profile_revision")) is not int or profile["profile_revision"] < 0:
        return None, "configuration_changed"
    if digest is not None and digest != _variant(product):
        return None, "variant_changed"
    if str(product.get("status", "")).casefold() not in suppliers.AVAILABLE_PRODUCT_STATUSES:
        return None, "unavailable"
    if (type(product.get("stock")) is not int or not quantity <= product["stock"] <= 2**31 - 1
            or product.get("stock_refresh_required")):
        return None, "insufficient_stock"
    try:
        missing = _matches(canonical, profile, product) if canonical else []
        if missing and not missing_confirmed:
            return None, "terms_need_confirmation"
        quote = suppliers.quote_supplier_product(profile, product)
        balance = suppliers.decimal_amount(profile.get("balance"))
        source_price = suppliers.decimal_amount(product.get("source_price"), positive=True)
        affordable = int((balance / source_price).to_integral_value(rounding=ROUND_FLOOR))
        if affordable < quantity:
            return None, "insufficient_balance"
        wallet = _wallet_identity(profile)
        if wallet is None:
            return None, "credentials_unavailable"
        snapshot = suppliers.supplier_snapshot(profile, {**product, "selected": True})
        snapshot.update(product_key=product["_id"], variant_digest=_variant(product),
                        stock=min(product["stock"], affordable), wallet_identity=wallet,
                        matched_missing_terms=missing)
        return {**snapshot, **quote}, None
    except suppliers.SupplierConfigError:
        return None, "invalid_terms_or_price"


async def _plan(service_id, plan_id):
    from utils.helpers import (
        find_service_by_id,
        plan_is_available,
        service_is_available,
    )

    service = await suppliers.services_col().find_one({"_id": service_id})
    if service and service.get("parent_service_id"):
        parent = await find_service_by_id(suppliers.services_col(), service["parent_service_id"])
        # Child flags are only display caches. Read the real main service every
        # time, including pre-purchase checks after a quote has been paid.
        parent_available = bool(parent and not parent.get("parent_service_id") and service_is_available(parent))
        service = {**service, "parent_is_active": parent_available}
    plan = next((p for p in (service or {}).get("plans", []) if p.get("plan_id") == plan_id), None)
    if not service_is_available(service) or not plan_is_available(plan):
        raise suppliers.SupplierConfigError("Shop plan not found.")
    return service, plan


def _availability_fence(record):
    # Preserve active legacy records with missing flags and falsey archive
    # placeholders, while fencing a later deactivate/archive change exactly.
    return {"is_active": record.get("is_active", {"$exists": False}),
            "archived_at": record.get("archived_at")}


def _revision(route):
    route = route or {}
    if not isinstance(route, dict):
        raise suppliers.SupplierConfigError("Route configuration needs owner review.")
    revision = route.get("route_revision", route.get("revision", 0))
    if type(revision) is not int or revision < 0:
        raise suppliers.SupplierConfigError("Route configuration needs owner review.")
    if "revision" in route and (type(route["revision"]) is not int or route["revision"] != revision):
        raise suppliers.SupplierConfigError("Route configuration needs owner review.")
    return revision


def _approved_identity_valid(offer):
    return (isinstance(offer, dict)
            and all(isinstance(offer.get(field), str) and offer[field]
                    for field in ("product_key", "supplier_id", "product_id", "variant_digest"))
            and type(offer.get("credential_revision")) is int
            and offer["credential_revision"] >= 0
            and type(offer.get("missing_confirmed")) is bool)


def _route_offers_valid(route):
    if (not isinstance(route, dict) or route.get("mode") not in ROUTE_MODES
            or not isinstance(route.get("offers"), list)
            or not 1 <= len(route["offers"]) <= MAX_OFFERS
            or any(not _approved_identity_valid(offer) for offer in route["offers"])):
        return False
    keys = [offer["product_key"] for offer in route["offers"]]
    return (len(set(keys)) == len(keys) and route.get("offer_keys") == keys
            and (route["mode"] != "fixed" or len(keys) == 1))


async def configure_plan_route(service_id, plan_id, offer_keys, mode, minimum_margin_inr,
                               max_unit_cost_inr, actor_id, expected_revision=None, *,
                               confirm_unknown_terms=False, expected_offer_snapshots=None,
                               expected_profile_revisions=None):
    """Save only owner-confirmed variants, with CAS protecting the preview."""
    if mode not in ROUTE_MODES or type(confirm_unknown_terms) is not bool:
        raise suppliers.SupplierConfigError("Choose a supported routing mode.")
    if (not isinstance(offer_keys, (list, tuple)) or not 1 <= len(offer_keys) <= MAX_OFFERS
            or any(not isinstance(key, str) or not key for key in offer_keys)
            or len(set(offer_keys)) != len(offer_keys) or (mode == "fixed" and len(offer_keys) != 1)):
        raise suppliers.SupplierConfigError("Select 1–50 distinct offers; fixed routing needs one offer.")
    service, plan = await _plan(service_id, plan_id)
    if plan.get("delivery_mode") != "supplier":
        raise suppliers.SupplierConfigError("Publish a supplier shop plan before configuring its route.")
    old = plan.get("supplier_route") or {}
    revision = _revision(old)
    if expected_revision is not None and (type(expected_revision) is not int or expected_revision < 0):
        raise suppliers.SupplierConfigError("Route changed. Reopen the plan before confirming.")
    if expected_revision is not None and expected_revision != revision:
        raise suppliers.SupplierConfigError("Route changed. Reopen the plan before confirming.")
    price = suppliers.decimal_amount(plan.get("price"), positive=True)
    margin = suppliers.decimal_amount(minimum_margin_inr)
    cap = suppliers.decimal_amount(max_unit_cost_inr, positive=True)
    if margin >= price or cap > price - margin:
        raise suppliers.SupplierConfigError("Maximum supplier cost must leave the configured minimum margin.")
    offers = []
    known_terms = {}
    known_brands = None
    expected_offer_snapshots = expected_offer_snapshots or {}
    expected_profile_revisions = expected_profile_revisions or {}
    if expected_offer_snapshots and set(expected_offer_snapshots) != set(offer_keys):
        raise suppliers.SupplierConfigError("Selected offers changed. Review the preview again.")
    for key in offer_keys:
        product = await suppliers.supplier_products_col().find_one({"_id": key})
        if not product:
            raise suppliers.SupplierConfigError("A selected offer was removed.")
        profile = await suppliers.get_supplier(product["supplier_id"])
        if not profile or profile.get("trust_status") != "approved":
            raise suppliers.SupplierConfigError("Approve every selected supplier before mapping its offers.")
        if product.get("mapped_plan_id") and (product.get("mapped_service_id"), product["mapped_plan_id"]) != (service_id, plan_id):
            raise suppliers.SupplierConfigError("This offer already belongs to another shop plan. Unlink it first, or choose an unpublished backup offer.")
        expected = expected_offer_snapshots.get(key)
        if expected is not None and any(product.get(field) != value for field, value in expected.items()):
            raise suppliers.SupplierConfigError("Offer changed since the preview. Review it again.")
        if (profile["_id"] in expected_profile_revisions
                and profile.get("profile_revision") != expected_profile_revisions[profile["_id"]]):
            raise suppliers.SupplierConfigError("Supplier changed since the preview. Review it again.")
        missing = _matches(plan, profile, product)
        raw_brands = _known_product_brands(product.get("name"))
        if raw_brands:
            if known_brands is not None and raw_brands != known_brands:
                raise suppliers.SupplierConfigError("Selected source offers are different product brands.")
            known_brands = raw_brands
        # Owner confirmation fills unknown data, not mutually contradictory
        # source facts. Even a blank canonical edition cannot merge private
        # and shared variants into a single route.
        for field in VARIANT_FIELDS:
            raw = (product.get("source_metadata") or {}).get(field)
            if raw in (None, ""):
                continue
            term = _term(field, raw)
            if field in known_terms and term != known_terms[field]:
                raise suppliers.SupplierConfigError(f"Selected source offers have different {field.replace('_', ' ')} terms.")
            known_terms[field] = term
        if missing and not confirm_unknown_terms:
            raise suppliers.SupplierConfigError("Some offer terms are missing. Explicitly confirm equivalence before mapping.")
        # Mapping may include temporarily out-of-stock offers, but never stale,
        # unsupported pricing or mismatching keys/variant information.
        suppliers.quote_supplier_product(profile, product)
        if not _fresh(product.get("checked_at")) or product.get("credential_revision", 0) != profile.get("credential_revision", 0):
            raise suppliers.SupplierConfigError("Refresh selected offers before confirming the route.")
        offers.append({"product_key": key, "supplier_id": profile["_id"], "product_id": product["product_id"],
                       "variant_digest": _variant(product), "credential_revision": profile.get("credential_revision", 0),
                       "missing_confirmed": bool(missing and confirm_unknown_terms)})
    route = {"revision": revision + 1, "route_revision": revision + 1, "mode": mode,
             "offer_keys": list(offer_keys), "offers": offers, "minimum_margin_inr": str(margin),
             "max_unit_cost_inr": str(cap), "canonical_price_inr": str(price),
             "updated_at": _now(), "updated_by": actor_id}
    fence = {"plan_id": plan_id, "price": plan.get("price"), "name": plan.get("name"),
             "delivery_mode": "supplier", **_availability_fence(plan)}
    for field in VARIANT_FIELDS:
        fence[field] = plan.get(field)
    if old:
        fence["supplier_route"] = old
    else:
        fence["$or"] = [{"supplier_route": {"$exists": False}}, {"supplier_route": None}, {"supplier_route": {}}]
    # Route preview work may await many cached offers. Recheck the actual parent
    # before writing; a main-service disable must not be hidden by its old child
    # cache while those reads were in flight.
    await _plan(service_id, plan_id)
    result = await suppliers.services_col().update_one(
        {"_id": service_id, **_availability_fence(service),
         "parent_service_id": service.get("parent_service_id"), "plans": {"$elemMatch": fence}},
        {"$set": {"plans.$[p].supplier_route": route, "plans.$[p].stock": 0,
                  "plans.$[p].supplier_api.enabled": False}}, array_filters=[{"p.plan_id": plan_id}])
    if not result.matched_count:
        raise suppliers.SupplierConfigError("Plan changed while confirming. Review it again.")
    await suppliers.supplier_products_col().update_many({"_id": {"$in": list(offer_keys)}}, {"$set": {"selected": True}})
    await suppliers.audit_supplier(None, "route_configured", actor_id,
        {"service_id": service_id, "plan_id": plan_id, "route_revision": revision + 1,
         "mode": mode, "count": len(offers), "minimum_margin_inr": str(margin), "max_unit_cost_inr": str(cap)})
    await sync_routed_plan(service_id, plan_id)
    return route


async def build_route_snapshot(service_id, plan_id, quantity=1, final_price=None):
    if type(quantity) is not int or not 1 <= quantity <= 2**31 - 1:
        raise suppliers.SupplierConfigError("Enter a valid whole-number quantity.")
    _, plan = await _plan(service_id, plan_id)
    route = plan.get("supplier_route") or {}
    if (plan.get("delivery_mode") != "supplier" or not _route_offers_valid(route)
            or _revision(route) < 1):
        raise suppliers.SupplierConfigError("No verified delivery route is available.")
    price = suppliers.decimal_amount(plan.get("price"), positive=True)
    # The caller's final_price is the paid TOTAL after discounts, not unit
    # catalog price. Fractional cents stay precise for conservative margins.
    paid_unit = price if final_price is None else suppliers.decimal_amount(final_price, positive=True) / quantity
    margin = suppliers.decimal_amount(route.get("minimum_margin_inr"))
    cap = suppliers.decimal_amount(route.get("max_unit_cost_inr"), positive=True)
    context = {"route_service_id": service_id, "route_plan_id": plan_id, "service_id": service_id,
               "plan_id": plan_id, "route_revision": _revision(route),
               "route_max_unit_cost_inr": str(cap), "route_min_margin_inr": str(margin),
               "selling_price_inr": str(price), "route_paid_unit_inr": str(paid_unit)}
    candidates = []
    for priority, approved in enumerate(route.get("offers", [])):
        product = await suppliers.supplier_products_col().find_one({"_id": approved["product_key"]})
        if (not product or product.get("selected") is not True
                or product.get("supplier_id") != approved["supplier_id"]
                or product.get("product_id") != approved["product_id"]):
            continue
        profile = await suppliers.get_supplier(product["supplier_id"])
        if not profile or profile.get("credential_revision", 0) != approved.get("credential_revision"):
            continue
        offer, _ = _offer(profile, product, plan, quantity,
                          missing_confirmed=approved.get("missing_confirmed", False), digest=approved.get("variant_digest"))
        if not offer:
            continue
        cost = Decimal(offer["unit_cost_inr"])
        if cost > cap or paid_unit - cost < margin:
            continue
        candidates.append({**offer, **context, "route_priority": priority})
    if route["mode"] == "best_rate":
        candidates.sort(key=lambda offer: (Decimal(offer["unit_cost_inr"]), offer["route_priority"]))
    # Duplicate profiles using one API wallet/product are not distinct fallbacks.
    identities = set()
    candidates = [offer for offer in candidates if not (
        (offer["wallet_identity"], offer["product_id"]) in identities
        or identities.add((offer["wallet_identity"], offer["product_id"])))]
    if route["mode"] == "fixed":
        candidates = candidates[:1]
    if not candidates:
        raise suppliers.SupplierConfigError("This product is temporarily unavailable. Please try again later.")
    available = max(offer["stock"] for offer in candidates)
    return {**candidates[0], "route_available_stock": available,
            "route_candidates": deepcopy(candidates), "route_mode": route["mode"]}


async def candidate_allowed(snapshot, route_context):
    """Current route fence used immediately before an upstream purchase."""
    try:
        service_id = route_context["route_service_id"]
        plan_id = route_context["route_plan_id"]
        _, plan = await _plan(service_id, plan_id)
        if plan.get("delivery_mode") != "supplier" or plan.get("is_active") is False:
            return False
        route = plan.get("supplier_route") or {}
        if not _route_offers_valid(route):
            return False
        if (type(route_context.get("route_revision")) is not int or _revision(route) < 1
                or _revision(route) != route_context["route_revision"]):
            return False
        approved = next((offer for offer in route.get("offers", []) if offer.get("product_key") == snapshot.get("product_key")), None)
        if not approved or approved.get("supplier_id") != snapshot.get("supplier_id") or approved.get("product_id") != snapshot.get("product_id"):
            return False
        if snapshot.get("variant_digest") != approved.get("variant_digest"):
            return False
        if (type(snapshot.get("credential_revision")) is not int
                or snapshot["credential_revision"] != approved["credential_revision"]):
            return False
        product = await suppliers.supplier_products_col().find_one({"_id": approved["product_key"]})
        if (not product or product.get("selected") is not True
                or product.get("supplier_id") != approved["supplier_id"]
                or product.get("product_id") != approved["product_id"]):
            return False
        profile = await suppliers.get_supplier(approved["supplier_id"])
        if not profile or profile.get("credential_revision", 0) != approved.get("credential_revision"):
            return False
        offer, _ = _offer(profile, product, plan, 1, missing_confirmed=approved.get("missing_confirmed", False), digest=approved["variant_digest"])
        if not offer:
            return False
        price = suppliers.decimal_amount(route_context.get("route_paid_unit_inr", route_context.get("selling_price_inr")), positive=True)
        cost = Decimal(offer["unit_cost_inr"])
        caps = [suppliers.decimal_amount(route_context.get("route_max_unit_cost_inr"), positive=True),
                suppliers.decimal_amount(route.get("max_unit_cost_inr"), positive=True)]
        margins = [suppliers.decimal_amount(route_context.get("route_min_margin_inr")),
                   suppliers.decimal_amount(route.get("minimum_margin_inr"))]
        return cost <= min(caps) and price - cost >= max(margins)
    except (KeyError, TypeError, ValueError, suppliers.SupplierConfigError):
        return False


async def sync_routed_plan(service_id, plan_id):
    try:
        service, plan = await _plan(service_id, plan_id)
    except suppliers.SupplierConfigError:
        return False
    route = plan.get("supplier_route") or {}
    if not route:
        return
    try:
        snapshot = await build_route_snapshot(service_id, plan_id)
        stock = snapshot["route_available_stock"]
    except suppliers.SupplierConfigError:
        snapshot = {"enabled": False, "stock": 0, "route_revision": _revision(route)}
        stock = 0
    try:
        await _plan(service_id, plan_id)
    except suppliers.SupplierConfigError:
        return False
    result = await suppliers.services_col().update_one(
        {"_id": service_id, **_availability_fence(service),
         "parent_service_id": service.get("parent_service_id"), "plans": {"$elemMatch": {
            "plan_id": plan_id, "supplier_route": route, "price": plan.get("price"),
            "delivery_mode": "supplier", **_availability_fence(plan)}}},
        {"$set": {"plans.$[p].supplier_api": snapshot, "plans.$[p].stock": stock}},
        array_filters=[{"p.plan_id": plan_id}])
    return bool(result.matched_count)


def filter_supplier_catalog(profile, products, filters=None):
    """Apply the same cached predicates to the individual supplier picker."""
    filters = normalize_filters(filters)
    if not filters:
        return products
    result = []
    for product in products:
        row = {"supplier_id": profile["_id"], "stock": product.get("stock")}
        if "eligibility" in filters:
            row["eligible"] = bool(_offer(profile, product, None, 1)[0])
        if "min_cost" in filters or "max_cost" in filters:
            try:
                row["cost_inr"] = suppliers.quote_supplier_product(profile, product)["unit_cost_inr"]
            except suppliers.SupplierConfigError:
                row["cost_inr"] = None
        if matches_filters(row, filters):
            result.append(product)
    return result


def _search_metadata(profile, product):
    try:
        return effective_product_metadata(profile, product), False
    except suppliers.SupplierConfigError:
        # Owner search must retain cached products that need a details override;
        # publication validation still rejects them. Keep the same safe fields.
        source = dict(product.get("source_metadata") or {})
        source.setdefault("name", product.get("name") or "")
        for field in ("duration", "warranty", "description"):
            if not source.get(field):
                source[field] = profile.get("import_" + field)
        source.update(product.get("customer_overrides") or {})
        metadata = {}
        for field, maximum in METADATA_LIMITS.items():
            value = source.get(field)
            if isinstance(value, str):
                metadata[field] = customer_safe_text(value, profile)[:maximum]
            elif field == "device_limit" and type(value) is int and 0 < value <= 1000000:
                metadata[field] = value
        if not metadata.get("name"):
            metadata["name"] = "Product details need review"
        return metadata, True


async def search_products(query, sort_mode="cheapest", limit=50, *, show_all=False, filters=None):
    """Private comparison with bounded GET freshness; limit=None exports all matches."""
    if (type(show_all) is not bool or not isinstance(query, str) or len(query.strip()) > 200
            or (not query.strip() and not show_all)):
        raise suppliers.SupplierConfigError("Enter a product name between 1 and 200 characters.")
    if sort_mode not in SEARCH_MODES or (limit is not None and (
        type(limit) is not int or not 1 <= limit <= MAX_SEARCH_RESULTS
    )):
        raise suppliers.SupplierConfigError("Choose a supported comparison order.")
    filters = normalize_filters(filters)
    normalized = _normal(query)
    duration_match = _DURATION_PATTERN.search(normalized)
    alias_match = re.search(r"\b(monthly|yearly|annual|annually)\b", normalized)
    duration_match = duration_match or alias_match
    query_duration = _duration_identity(duration_match[0]) if duration_match else _duration_identity(normalized)
    similarity_query = (normalized[:duration_match.start()] + normalized[duration_match.end():]).strip() if duration_match else normalized
    query_numbers = set(re.findall(r"\d+", similarity_query))
    query_brands = _search_brand_intent(similarity_query)
    profiles = {p["_id"]: p for p in await suppliers.supplier_profiles_col().find({}).to_list(length=None)}
    products = await suppliers.supplier_products_col().find({}).to_list(length=None)
    from utils.supplier_freshness import price_current, refresh_catalogs
    if await refresh_catalogs(list(profiles.values()), products):
        profiles = {p["_id"]: p for p in await suppliers.supplier_profiles_col().find({}).to_list(length=None)}
        products = await suppliers.supplier_products_col().find({}).to_list(length=None)
    results = []
    for product in products:
        profile = profiles.get(product.get("supplier_id"))
        if not profile:
            continue
        metadata, details_need_review = _search_metadata(profile, product)
        text = _normal(" ".join(str(value) for value in [product.get("name", ""), metadata.get("name", ""),
                                                        metadata.get("duration", ""), metadata.get("edition", "")]))
        aliases = product.get("aliases") or []
        normalized_aliases = [_normal(alias) for alias in aliases if isinstance(alias, str)]
        product_id_match = bool(normalized and all(
            word in _normal(product.get("product_id")) for word in normalized.split()))
        searchable_brands = _known_product_brands(" ".join([text, *normalized_aliases]))
        if not product_id_match and query_brands and not query_brands.intersection(searchable_brands):
            continue
        if not product_id_match and query_duration is not None:
            actual_duration = _duration_identity(metadata.get("duration", ""))
            if actual_duration is None:
                source_match = _DURATION_PATTERN.search(_normal(product.get("name", "")))
                actual_duration = _duration_identity(source_match[0]) if source_match else None
            if actual_duration != query_duration:
                continue
        if not product_id_match and query_numbers and not query_numbers.issubset(set(re.findall(r"\d+", text))):
            continue
        variants = [text, *normalized_aliases]
        query_words = similarity_query.split()
        exact_match = product_id_match or not query_words or any(
            similarity_query in text_value or (
                len(query_words) == 1 and len(similarity_query) >= 5
                and similarity_query.replace(" ", "") in text_value.replace(" ", ""))
            for text_value in variants)
        score = 1.0 if product_id_match or (not query_words and query_duration) else max(
            max(1.0 if similarity_query in text_value or (
                    len(query_words) == 1 and len(similarity_query) >= 5
                    and similarity_query.replace(" ", "") in text_value.replace(" ", ""))
                else SequenceMatcher(None, similarity_query, text_value).ratio(),
                sum(max((SequenceMatcher(None, word, candidate).ratio() for candidate in text_value.split()), default=0)
                    for word in query_words) / max(1, len(query_words))) for text_value in variants)
        if not (score >= .78 or all(word in text for word in query_words)):
            continue
        try:
            quote = suppliers.quote_supplier_product(profile, product)
        except suppliers.SupplierConfigError:
            # A cached product should remain findable for owner diagnosis even
            # before a safe FX quote exists. It cannot become purchase-eligible.
            quote = None
        current_price = price_current(profile, product)
        if not current_price:
            quote = None
        offer, reason = _offer(profile, product, None, 1)
        if details_need_review:
            offer, reason = None, "details_need_review"
        if not current_price:
            offer, reason = None, "refresh_required"
        cached_stock = product.get("stock")
        if type(cached_stock) is not int or cached_stock < 0:
            cached_stock = None
        results.append({"product_key": product["_id"], "supplier_id": profile["_id"],
            "supplier_name": profile.get("name") or profile["_id"], "product_id": product["product_id"],
            "name": metadata["name"], "source_name": product.get("name", ""),
            "source_price": product.get("source_price"), "currency": profile.get("currency"),
            "source_status": product.get("status"), "selected": product.get("selected") is True,
            "published": bool(product.get("mapped_plan_id")),
            "cost_inr": quote["unit_cost_inr"] if quote else None,
            "selling_price_inr": quote["selling_price_inr"] if quote else None,
            "price_status": "current" if current_price else "refresh_required",
            "stock": offer["stock"] if offer else cached_stock,
            "eligible": bool(offer), "reason": reason, "trust_status": profile.get("trust_status", "unverified"),
            "checked_at": product.get("checked_at"), "metadata": metadata, "score": round(score, 4),
            "exact_match": exact_match,
            "priority": profile.get("priority", 1000)})
    # Exact names win across every supplier. Fuzzy candidates are suggestions
    # only when no exact product was found, so a valid Capcut result never pulls
    # an unrelated near-spelling (for example, an account product) into view.
    if any(row["exact_match"] for row in results):
        results = [row for row in results if row["exact_match"]]
    for row in results:
        row.pop("exact_match")
    results = [row for row in results if matches_filters(row, filters)]
    if sort_mode == "cheapest":
        # A lower price on an unapproved/out-of-stock supplier is not a
        # purchasable bargain. Keep those diagnostic rows below live offers.
        results.sort(key=lambda row: (not row["eligible"],
                                      Decimal(row["cost_inr"]) if row["cost_inr"] is not None else Decimal("Infinity"),
                                      -row["score"], row["product_key"]))
    elif sort_mode == "recommended":
        results.sort(key=lambda row: (not row["eligible"], -row["score"],
                                      Decimal(row["cost_inr"]) if row["cost_inr"] is not None else Decimal("Infinity"),
                                      row["product_key"]))
    else:
        results.sort(key=lambda row: (row["priority"], not row["eligible"],
                                      Decimal(row["cost_inr"]) if row["cost_inr"] is not None else Decimal("Infinity"),
                                      row["product_key"]))
    return {"query": query.strip(), "results": results if limit is None else results[:limit],
            "total": len(results), "checked_at": _now()}


async def refresh_search_suppliers(ids, actor_id):
    """Bounded, coalesced read refresh; no POST or unbounded provider fanout."""
    if (not isinstance(ids, (list, tuple)) or not 1 <= len(ids) <= 50
            or any(not isinstance(value, str) or not value for value in ids)):
        raise suppliers.SupplierConfigError("Choose 1–50 suppliers to refresh.")
    loop = asyncio.get_running_loop()
    semaphore = _refresh_semaphores.setdefault(loop, asyncio.Semaphore(3))

    async def perform(supplier_id):
        async with semaphore:
            try:
                await suppliers.refresh_supplier(supplier_id, actor_id)
                return {"supplier_id": supplier_id, "state": "refreshed", "code": None}
            except Exception as error:  # noqa: BLE001 - bounded private refresh returns fixed safe status only
                from utils.supplier_clients import SupplierError
                code = error.code if isinstance(error, SupplierError) else "refresh_failed"
                return {"supplier_id": supplier_id, "state": "failed", "code": code}

    async def one(supplier_id):
        key = (loop, supplier_id)
        pending = _refresh_tasks.get(key)
        if pending is not None:
            return await asyncio.shield(pending)
        if _refresh_cooldowns.get(key, 0) > time.monotonic():
            return {"supplier_id": supplier_id, "state": "cooldown", "code": "refresh_cooldown"}
        pending = asyncio.create_task(perform(supplier_id))
        _refresh_tasks[key] = pending
        _refresh_cooldowns[key] = time.monotonic() + 60
        # A cancelled Telegram UI task must not leave a completed singleflight
        # entry forever (which would prevent every future refresh).
        def finished(task):
            if _refresh_tasks.get(key) is task:
                _refresh_tasks.pop(key, None)
        pending.add_done_callback(finished)
        try:
            return await asyncio.shield(pending)
        finally:
            if pending.done():
                _refresh_tasks.pop(key, None)

    return await asyncio.gather(*(one(value) for value in dict.fromkeys(ids)))
