"""Validated, cached-only owner search predicates shared with PDF exports."""
from decimal import Decimal, InvalidOperation
import re

STOCK_LABELS = {"in_stock": "In Stock", "out_of_stock": "Out of Stock", "unknown": "Unknown Stock"}
ELIGIBILITY_LABELS = {"eligible": "Eligible Only", "ineligible": "Not Eligible"}
_NUMBER = re.compile(r"^(?:0|[1-9]\d*)(?:\.\d{1,8})?$")
_ID = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_FIELDS = {"stock", "eligibility", "supplier_id", "min_cost", "max_cost"}


def normalize_filters(value=None):
    if value is None:
        return {}
    if not isinstance(value, dict) or set(value) - _FIELDS:
        raise ValueError("invalid_search_filters")
    result = {}
    for key, labels in (("stock", STOCK_LABELS), ("eligibility", ELIGIBILITY_LABELS)):
        choice = value.get(key)
        if choice in (None, "all"):
            continue
        if not isinstance(choice, str) or choice not in labels:
            raise ValueError("invalid_search_filters")
        result[key] = choice
    supplier = value.get("supplier_id")
    if supplier is not None:
        if not isinstance(supplier, str) or not _ID.fullmatch(supplier):
            raise ValueError("invalid_search_filters")
        result["supplier_id"] = supplier
    for key in ("min_cost", "max_cost"):
        amount = value.get(key)
        if amount is None:
            continue
        text = str(amount)
        if len(text) > 25 or not text.isascii() or not _NUMBER.fullmatch(text):
            raise ValueError("invalid_search_filters")
        result[key] = format(Decimal(text).normalize(), "f")
    if ("min_cost" in result and "max_cost" in result
            and Decimal(result["min_cost"]) > Decimal(result["max_cost"])):
        raise ValueError("invalid_search_filters")
    return result


def matches_filters(row, filters):
    """Caller validates once; quantities are distinct from purchase eligibility."""
    stock = row.get("stock")
    known = type(stock) is int and 0 <= stock <= 2**31 - 1
    category = "out_of_stock" if known and stock == 0 else "in_stock" if known else "unknown"
    if filters.get("stock") and filters["stock"] != category:
        return False
    if filters.get("supplier_id") and filters["supplier_id"] != row.get("supplier_id"):
        return False
    if filters.get("eligibility") and bool(row.get("eligible")) != (filters["eligibility"] == "eligible"):
        return False
    if "min_cost" in filters or "max_cost" in filters:
        try:
            cost = Decimal(str(row.get("cost_inr")))
        except (InvalidOperation, ValueError):
            return False
        if not cost.is_finite() or cost < 0:
            return False
        if "min_cost" in filters and cost < Decimal(filters["min_cost"]):
            return False
        if "max_cost" in filters and cost > Decimal(filters["max_cost"]):
            return False
    return True


def describe_filters(value=None, *, supplier_name=None):
    filters = normalize_filters(value)
    parts = [labels[filters[key]] for key, labels in
             (("stock", STOCK_LABELS), ("eligibility", ELIGIBILITY_LABELS)) if key in filters]
    if "supplier_id" in filters:
        parts.append(f"Supplier: {supplier_name or filters['supplier_id']}")
    if "min_cost" in filters or "max_cost" in filters:
        parts.append(f"Cost INR {filters.get('min_cost', '0')} to {filters.get('max_cost', 'Any')}")
    return " | ".join(parts) or "All products"
