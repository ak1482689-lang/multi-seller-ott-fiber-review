"""Bounded source metadata and owner overrides; never expose provider identity.

Source metadata stays private. Customer fields are an explicit allowlist, with
contact/advertising references removed before publishing. Missing API fields
remain missing: a name similarity is not evidence of entitlement or expiry.
"""
from __future__ import annotations

import hashlib
import json
import re

METADATA_LIMITS = {
    "name": 120, "duration": 80, "warranty": 200, "description": 3000,
    "delivery_type": 200, "region": 200, "account_type": 200,
    "device_limit": 200, "required_info": 500, "edition": 200,
}
_ALIASES = {
    "duration": ("duration", "validity"),
    "warranty": ("warranty", "warranty_period"),
    "description": ("description", "details"),
    "delivery_type": ("delivery_type",),
    "region": ("region", "country"),
    "account_type": ("account_type",),
    "device_limit": ("device_limit", "devices"),
    "required_info": ("required_info", "requirements"),
    "edition": ("edition", "tier"),
}


def source_metadata(item: dict) -> dict:
    """Retain only explicitly supplied, bounded and typed product fields."""
    result = {}
    for target, aliases in _ALIASES.items():
        value = next((item[key] for key in aliases if item.get(key) is not None), None)
        if value is None:
            continue
        if target == "device_limit":
            if type(value) is int and 0 < value <= 1000000:
                result[target] = value
            continue
        if isinstance(value, str) and len(value) <= METADATA_LIMITS[target]:
            result[target] = value.strip()
    if not result.get("duration"):
        # Units must be explicit API fields, never guessed from a plan name.
        for key, unit in (("duration_months", "Month"), ("duration_days", "Day")):
            value = item.get(key)
            if type(value) is int and 0 < value <= 36500:
                result["duration"] = f"{value} {unit}{'s' if value != 1 else ''}"
                break
    result.update(source_catalog_metadata(item))
    return result


def source_catalog_metadata(item: dict) -> dict:
    """Preserve explicit public category names, never infer from product titles."""
    def label(value):
        if isinstance(value, dict):
            value = value.get("name")
        return " ".join(value.split()) if isinstance(value, str) and 0 < len(value) <= 160 else None

    path = item.get("catalog_path")
    if isinstance(path, list) and 1 <= len(path) <= 2 and all(label(part) for part in path):
        return {"catalog_path": [label(part) for part in path]}
    root = next((label(item.get(key)) for key in
                 ("category_name", "service_name", "category", "service") if label(item.get(key))), None)
    child = next((label(item.get(key)) for key in
                  ("subcategory_name", "subservice_name", "subcategory", "sub_category", "subservice")
                  if label(item.get(key))), None)
    path = [part for part in (root, child) if part]
    return {"catalog_path": path} if path else {}


def source_variant_digest(name: str, metadata: dict | None) -> str:
    """Private immutable entitlement identity for already-paid quotes."""
    payload = {"name": name, "metadata": metadata or {}}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False,
                                    separators=(",", ":")).encode()).hexdigest()


def customer_safe_text(value: str, profile: dict | None = None) -> str:
    """Sanitize catalog prose only, never login credentials or delivery keys."""
    text = str(value or "")
    text = re.sub(r"\{\{TGRICH:[\s\S]*?\}\}", "", text)
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"(?:https?://|www\.|t\.me/)[^\s<>]+", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", "", text, flags=re.IGNORECASE)
    # Upstream prose may contain a phone contact without a URL or username.
    # This is catalog text, not a purchased login credential/activation value.
    text = re.sub(r"(?<!\w)\+?\d[\d ()-]{8,}\d(?!\w)", "", text)
    text = re.sub(r"(?<!\w)@[A-Za-z0-9_]{5,}\b", "", text)
    text = re.sub(r"\b(?:(?:AK_|tgb_|brk_|sk_live_|vbr_live_|ch_live_|psk_|qamify_|zetocnik_|sk_|conn_)[A-Za-z0-9_.-]{8,}|Bearer\s+\S+|X-API-Key\s*:\s*\S+)\b", "", text, flags=re.IGNORECASE)
    # Remove the full bare host before its brand, avoiding a residual .shop.
    text = re.sub(r"\bcupponhub\.shop(?:/[^\s<>]+)?", "", text, flags=re.IGNORECASE)
    profile = profile or {}
    identities = {"PRMaster", "PRMast", "Excalibur", "ExcaliburTechBot", "ARRSNetworkZone", "ARRS Network Zone", "Canboso",
                  str(profile.get("name") or "").strip()}
    identities.update(alias for alias in (profile.get("aliases") or []) if isinstance(alias, str))
    from utils.supplier_registry import PROVIDER_LABELS
    identities.update(PROVIDER_LABELS.values())
    identities.update({"VenteBot", "ProdSeller", "Aitoolify", "AitoolifyStudio", "GG Soma", "ggsoma", "KhoMMO", "Qamify", "Somadeth", "Zetocnik"})
    identities.update({"CupponHub", "Cuppon'sHub", "Cuppon's Hub", "Cuppon’sHub", "Cuppon’s Hub", "Cuppon Hub"})
    for identity in identities:
        # Short arbitrary labels are not safe to remove from product wording.
        if len(identity) >= 4:
            text = re.sub(r"(?<!\w)" + re.escape(identity) + r"(?!\w)", "", text, flags=re.IGNORECASE)
    for hostname in ("bot.prmast.website", "prmast.website", "arrsnetworkzone.in", "canboso.com",
                     "ggsoma.store", "api.khommo.vn", "khommo.vn", "prodseller.com", "bot.aitoolifystudio.io",
                     "aitoolifystudio.io", "api.qamify.site", "qamify.site", "15.235.133.206",
                     "ventetelegrambotrailway-production.up.railway.app", "ins2112131-fwf1.onrender.com"):
        text = re.sub(re.escape(hostname) + r"(?:/[^\s<>]+)?", "", text, flags=re.IGNORECASE)
    # Provider references must not escape even if their names are unfamiliar.
    text = "\n".join(line for line in text.splitlines() if not re.search(
        r"\b(?:supplier|provider|reseller\s*api|source\s*id|api\s*key|support\s*contact)\b",
        line, re.IGNORECASE))
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n\s*\n+", "\n\n", text)
    return text.strip(" \n|—-:")


def validate_metadata_changes(changes: dict) -> dict:
    from utils.helpers import duration_to_days, normalize_plan_duration
    from utils.suppliers import SupplierConfigError

    if not isinstance(changes, dict) or not changes or set(changes) - set(METADATA_LIMITS):
        raise SupplierConfigError("Choose a supported product detail.")
    fields = {}
    for key, value in changes.items():
        if value is None:
            fields[key] = None
            continue
        if key == "device_limit":
            if type(value) is not int or not 1 <= value <= 1000000:
                raise SupplierConfigError("Device limit must be a positive whole number.")
            fields[key] = value
            continue
        if not isinstance(value, str) or len(value) > METADATA_LIMITS[key]:
            raise SupplierConfigError("Product detail is invalid or too long.")
        value = value.strip()
        if key in {"name", "duration"} and not value:
            raise SupplierConfigError("Product name and duration cannot be empty.")
        if key == "duration":
            try:
                value = normalize_plan_duration(value)
                duration_to_days(value)
            except ValueError:
                raise SupplierConfigError("Enter a valid duration such as 1 Month or Permanent.") from None
        fields[key] = value
    return fields


def effective_product_metadata(profile: dict, product: dict) -> dict:
    from utils.helpers import duration_to_days, normalize_plan_duration
    from utils.suppliers import SupplierConfigError

    source = dict(product.get("source_metadata") or {})
    source.setdefault("name", product.get("name") or "")
    for field in ("duration", "warranty", "description"):
        if not source.get(field) and profile.get("import_" + field) is not None:
            source[field] = profile["import_" + field]
    source.update(product.get("customer_overrides") or {})
    result = {}
    for field, maximum in METADATA_LIMITS.items():
        value = source.get(field)
        if value is None:
            continue
        if field == "device_limit":
            if type(value) is int and 0 < value <= 1000000:
                result[field] = value
            continue
        if not isinstance(value, str) or len(value) > maximum:
            raise SupplierConfigError("Product details need owner review before publishing.")
        safe = customer_safe_text(value, profile)
        if field == "duration" and safe:
            try:
                safe = normalize_plan_duration(safe)
                duration_to_days(safe)
            except ValueError:
                raise SupplierConfigError("Supplier duration is unsupported. Set a custom duration before publishing.") from None
        result[field] = safe
    if not result.get("name"):
        raise SupplierConfigError("Set a customer-facing product name before publishing.")
    return result
