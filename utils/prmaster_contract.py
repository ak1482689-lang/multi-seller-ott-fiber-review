"""Strict parsers for PRMaster's first-party, ``ok``-wrapped contract.

Source: https://bot.prmast.website/api-docs (reviewed 2026-10-08), including
the endpoint examples in the public documentation's linked JavaScript asset.
The detailed catalog example calls its cost ``price_usd``; the official AI
prompt calls it ``price_usdt``. Only these two published alternatives are
accepted, never simultaneously. No unverified wrapper/financial alias is used.

PRMaster documents USD-priced orders charged against a USDT wallet at the same
numeric quote (154.20 - 13.0 = 141.20 in its examples). This provider contract
is not a claim that USDT and USD have the same market exchange rate. Current
profiles must use this application's USD cost basis; INR profiles fail closed.

The module never performs HTTP, retries a purchase, or exposes server messages.
Imports of adapter types are lazy so the existing client can call these helpers.
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from utils.supplier_clients import (
        SupplierError,
        SupplierOrderResult,
        SupplierProduct,
    )

PRMASTER_DOCS_URL = "https://bot.prmast.website/api-docs"
PRMASTER_MAX_QUANTITY = 100

# Safe diagnostics contain fixed paths/reasons, never response values, messages,
# API keys, customer credentials, or arbitrary JSON field names.
PRMASTER_DIAGNOSTIC_MESSAGES = {
    "prmaster_envelope_object_invalid": "PRMaster returned an invalid JSON object.",
    "prmaster_envelope_ok_invalid": "PRMaster's documented boolean ok field is missing or invalid.",
    "prmaster_envelope_success_conflict": "PRMaster returned conflicting current and legacy response markers.",
    "prmaster_envelope_error_shape_invalid": "PRMaster's documented error object is missing or invalid.",
    "prmaster_envelope_error_success_conflict": "PRMaster returned conflicting failure and order/delivery information.",
    "prmaster_envelope_error_http_conflict": "PRMaster's documented error code and HTTP status do not agree.",
    "prmaster_envelope_success_http_conflict": "PRMaster's success marker conflicts with the HTTP status.",
    "prmaster_balance_account_missing": "PRMaster's documented account object is missing or invalid.",
    "prmaster_balance_amount_invalid": "PRMaster's documented account.balance_usdt amount is missing or invalid.",
    "prmaster_profile_currency_mismatch": "PRMaster's documented USD-priced/USDT-wallet contract requires a USD cost profile; no INR cost was guessed.",
    "prmaster_wallet_currency_mismatch": "PRMaster's documented wallet currency must be USDT; no currency was guessed.",
    "prmaster_catalog_products_invalid": "PRMaster's documented products list is missing or invalid.",
    "prmaster_catalog_row_invalid": "PRMaster's products list contains a non-object entry.",
    "prmaster_catalog_id_invalid": "PRMaster's documented product_id field is missing or invalid.",
    "prmaster_catalog_id_duplicate": "PRMaster's products list contains duplicate product IDs.",
    "prmaster_catalog_name_invalid": "PRMaster's documented product name is missing or invalid.",
    "prmaster_catalog_stock_invalid": "PRMaster's documented stock field is not a supported non-negative integer.",
    "prmaster_catalog_price_missing": "PRMaster's documented price_usd or price_usdt field is missing.",
    "prmaster_catalog_price_ambiguous": "PRMaster returned both documented cost fields; the cost is ambiguous.",
    "prmaster_catalog_price_invalid": "PRMaster's documented product cost is invalid.",
    "prmaster_catalog_status_invalid": "PRMaster's documented product status is missing or invalid.",
    "prmaster_order_object_invalid": "PRMaster's documented order object is missing or invalid.",
    "prmaster_order_id_invalid": "PRMaster's documented order_id field is missing or invalid.",
    "prmaster_order_id_mismatch": "PRMaster returned a different order from the one requested.",
    "prmaster_order_quantity_invalid": "PRMaster's documented order quantity is missing or invalid.",
    "prmaster_order_quantity_mismatch": "PRMaster returned a different quantity from the one requested.",
    "prmaster_order_product_invalid": "PRMaster's documented order product_id is invalid.",
    "prmaster_order_product_missing": "PRMaster's purchase response is missing its documented product_id.",
    "prmaster_order_product_mismatch": "PRMaster returned a different product from the one requested.",
    "prmaster_order_status_invalid": "PRMaster returned an unsupported order status.",
    "prmaster_order_keys_invalid": "PRMaster's documented delivery keys are missing or invalid.",
    "prmaster_order_keys_duplicate": "PRMaster returned duplicate delivery keys.",
    "prmaster_order_balance_missing": "PRMaster's purchase response is missing its documented balance_after amount.",
    "prmaster_order_balance_invalid": "PRMaster's documented balance_after amount is invalid.",
    "prmaster_order_total_missing": "PRMaster's purchase response is missing its documented total_usd amount.",
    "prmaster_order_total_invalid": "PRMaster's documented total_usd amount is invalid.",
    "prmaster_order_unit_price_invalid": "PRMaster's documented unit_price_usd amount is invalid.",
}

_ERROR_STATUS = {
    "missing_api_key": 401, "invalid_api_key": 401, "unauthorized": 401, "revoked_api_key": 403,
    "account_suspended": 403, "rate_limited": 429,
    "invalid_json": 400, "invalid_product_id": 400, "invalid_quantity": 400,
    "invalid_since": 400, "invalid_items": 400, "too_many_items": 400,
    "invalid_price": 400, "invalid_markup": 400,
    "product_not_found": 404, "product_unavailable": 404,
    "insufficient_stock": 409, "insufficient_balance": 402,
    "balance_conflict": 409, "order_not_found": 404,
    "order_failed": 500, "catalog_failed": 500,
}
_ERROR_TEXT = {
    "missing_api_key": "The supplier API key was not accepted.",
    "invalid_api_key": "The supplier API key is invalid.",
    "unauthorized": "The supplier API key was not accepted.",
    "revoked_api_key": "The supplier API key was revoked.",
    "account_suspended": "The supplier account is suspended.",
    "rate_limited": "The supplier API request limit was reached.",
    "invalid_json": "The supplier rejected the request format.",
    "invalid_product_id": "The supplier rejected the product ID.",
    "invalid_quantity": "The supplier rejected the quantity.",
    "invalid_since": "The supplier rejected the sync date.",
    "invalid_items": "The supplier rejected the catalog items.",
    "too_many_items": "The supplier rejected the number of catalog items.",
    "invalid_price": "The supplier rejected the catalog price.",
    "invalid_markup": "The supplier rejected the catalog markup.",
    "product_not_found": "The supplier product was not found.",
    "product_unavailable": "The supplier product is unavailable.",
    "insufficient_stock": "The supplier has insufficient available stock.",
    "insufficient_balance": "The supplier wallet has insufficient balance.",
    "balance_conflict": "The supplier balance changed during the request; verification is required.",
    "order_not_found": "The requested order was not found in the supplier account.",
    "order_failed": "The supplier reported an order failure; refund status needs verification.",
    "catalog_failed": "The supplier rejected the catalog update.",
}
_NO_CHARGE_ERRORS = {
    "missing_api_key", "invalid_api_key", "unauthorized", "revoked_api_key",
    "insufficient_balance", "insufficient_stock", "product_unavailable",
}


def _invalid(code: str, *, field: str | None = None, order_id: str | None = None) -> SupplierError:
    from utils.supplier_clients import SupplierError

    error = SupplierError("invalid_supplier_response", PRMASTER_DIAGNOSTIC_MESSAGES[code], order_id=order_id)
    error.diagnostic_code = code
    error.diagnostic_field = field
    return error


def _value(parser, value: object, code: str, field: str):
    from utils.supplier_clients import SupplierError

    try:
        return parser(value)
    except SupplierError:
        raise _invalid(code, field=field) from None


def _envelope(data: object) -> dict:
    if not isinstance(data, dict):
        raise _invalid("prmaster_envelope_object_invalid")
    if type(data.get("ok")) is not bool:
        raise _invalid("prmaster_envelope_ok_invalid", field="ok")
    if "success" in data:
        raise _invalid("prmaster_envelope_success_conflict", field="ok")
    if data["ok"] is not True or "error" in data:
        raise _invalid("prmaster_envelope_error_success_conflict", field="ok")
    return data


def _response_order_id(data: object) -> str | None:
    """Retain only a valid documented nested ID for manual reconciliation."""
    from utils.supplier_clients import SupplierError, _identifier

    if isinstance(data, dict) and isinstance(data.get("order"), dict):
        try:
            return _identifier(data["order"].get("order_id"))
        except SupplierError:
            pass
    return None


def _cost_currency(expected_currency: str) -> None:
    from utils.supplier_clients import SupplierError

    if expected_currency != "USD":
        error = SupplierError(
            "supplier_currency_mismatch",
            PRMASTER_DIAGNOSTIC_MESSAGES["prmaster_profile_currency_mismatch"],
        )
        error.diagnostic_code = "prmaster_profile_currency_mismatch"
        error.diagnostic_field = "profile.currency"
        raise error


def prmaster_check_response_error(data: object, http_status: int, method: str) -> bool:
    """Validate the current envelope; False leaves an explicit legacy adapter.

    Only an exact published nested code/status pair can be no-charge evidence.
    Unknown errors and conflicting shapes remain ambiguous. The documentation's
    refund claim for order_failed is not an automatic local refund instruction.
    """
    from utils.supplier_clients import SupplierError

    if not isinstance(data, dict) or ("ok" not in data and not isinstance(data.get("error"), dict)):
        return False
    order_id = _response_order_id(data) if method == "POST" else None
    if type(data.get("ok")) is not bool:
        raise _invalid("prmaster_envelope_ok_invalid", field="ok", order_id=order_id)
    if "success" in data:
        raise _invalid("prmaster_envelope_success_conflict", field="ok", order_id=order_id)
    if data["ok"] is True:
        if "error" in data:
            raise _invalid("prmaster_envelope_error_success_conflict", field="error", order_id=order_id)
        if not 200 <= http_status < 300:
            raise _invalid("prmaster_envelope_success_http_conflict", field="ok", order_id=order_id)
        return True
    if any(name in data for name in (
        "order", "order_id", "keys", "products", "balance_after", "total_usd", "account",
        "new_balance", "total_cost", "amount", "unit_price_usd",
    )):
        raise _invalid("prmaster_envelope_error_success_conflict", field="error", order_id=order_id)
    error = data.get("error")
    if not isinstance(error, dict) or not isinstance(error.get("code"), str) or not error["code"]:
        raise _invalid("prmaster_envelope_error_shape_invalid", field="error.code", order_id=order_id)
    code = error["code"]
    if code not in _ERROR_STATUS:
        raise SupplierError("supplier_rejected", "The supplier rejected the request; charge status needs verification.")
    if http_status != _ERROR_STATUS[code]:
        raise _invalid("prmaster_envelope_error_http_conflict", field="error.code", order_id=order_id)
    normalized = ("rate_limit" if code == "rate_limited" else "invalid_api_key"
                  if code in {"missing_api_key", "unauthorized"} else code)
    result = SupplierError(
        normalized, _ERROR_TEXT[code], definitive=code in _NO_CHARGE_ERRORS,
        retryable=method == "GET" and (code == "rate_limited" or http_status >= 500),
    )
    result.diagnostic_code = "prmaster_error_" + code
    result.diagnostic_field = "error.code"
    raise result


def prmaster_parse_balance(data: object, expected_currency: str = "USD") -> Decimal:
    from utils.supplier_clients import SupplierError, _money

    _cost_currency(expected_currency)
    data = _envelope(data)
    account = data.get("account")
    if not isinstance(account, dict):
        raise _invalid("prmaster_balance_account_missing", field="account")
    if account.get("currency") != "USDT":
        error = SupplierError("supplier_currency_mismatch", PRMASTER_DIAGNOSTIC_MESSAGES["prmaster_wallet_currency_mismatch"])
        error.diagnostic_code = "prmaster_wallet_currency_mismatch"
        error.diagnostic_field = "account.currency"
        raise error
    return _value(_money, account.get("balance_usdt"), "prmaster_balance_amount_invalid", "account.balance_usdt")


def prmaster_parse_products(data: object, expected_currency: str = "USD") -> tuple[SupplierProduct, ...]:
    from utils.supplier_clients import (
        MAX_CATALOG_PRODUCTS,
        SupplierError,
        SupplierProduct,
        _identifier,
        _integer,
        _money,
    )
    from utils.supplier_metadata import source_metadata

    _cost_currency(expected_currency)
    data = _envelope(data)
    items = data.get("products")
    if not isinstance(items, list):
        raise _invalid("prmaster_catalog_products_invalid", field="products")
    if len(items) > MAX_CATALOG_PRODUCTS:
        raise SupplierError("supplier_catalog_too_large", "The supplier catalog exceeds the supported safe limit; nothing was imported.")
    results = []
    identifiers = set()
    for item in items:
        if not isinstance(item, dict):
            raise _invalid("prmaster_catalog_row_invalid", field="products[]")
        product_id = _value(_identifier, item.get("product_id"), "prmaster_catalog_id_invalid", "products[].product_id")
        if product_id in identifiers:
            raise _invalid("prmaster_catalog_id_duplicate", field="products[].product_id")
        identifiers.add(product_id)
        name = item.get("name")
        if not isinstance(name, str) or not name.strip() or len(name) > 512:
            raise _invalid("prmaster_catalog_name_invalid", field="products[].name")
        stock = _value(_integer, item.get("stock"), "prmaster_catalog_stock_invalid", "products[].stock")
        present = [name for name in ("price_usd", "price_usdt") if name in item]
        if not present:
            raise _invalid("prmaster_catalog_price_missing", field="products[].price_usd/price_usdt")
        if len(present) != 1:
            raise _invalid("prmaster_catalog_price_ambiguous", field="products[].price_usd/price_usdt")
        price = _value(_money, item[present[0]], "prmaster_catalog_price_invalid", "products[]." + present[0])
        status = item.get("status")
        if not isinstance(status, str) or not status.strip() or len(status) > 80:
            raise _invalid("prmaster_catalog_status_invalid", field="products[].status")
        status = status.strip().lower()
        # Exact status used in the first-party integration example. Never turn
        # an unknown supplier status into sellable stock.
        if status == "in_stock":
            status = "available"
        results.append(SupplierProduct(product_id, name.strip(), price, stock, status, source_metadata(item)))
    return tuple(results)


def prmaster_parse_order(
    data: object, *, quantity: int | None = None, expected_order_id: str | None = None,
    expected_product_id: str | None = None, purchase: bool = False,
) -> SupplierOrderResult:
    from utils.supplier_clients import (
        MAX_CATALOG_PRODUCTS,
        SupplierError,
        SupplierOrderResult,
        _identifier,
        _integer,
        _money,
    )

    try:
        data = _envelope(data)
    except SupplierError as error:
        error.order_id = _response_order_id(data)
        raise
    order = data.get("order")
    if not isinstance(order, dict):
        raise _invalid("prmaster_order_object_invalid", field="order")
    order_id = _value(_identifier, order.get("order_id"), "prmaster_order_id_invalid", "order.order_id")
    try:
        if expected_order_id is not None and order_id != expected_order_id:
            raise _invalid("prmaster_order_id_mismatch", field="order.order_id")
        returned_quantity = _value(lambda value: _integer(value, minimum=1), order.get("quantity"),
                                   "prmaster_order_quantity_invalid", "order.quantity")
        if returned_quantity > PRMASTER_MAX_QUANTITY:
            raise _invalid("prmaster_order_quantity_invalid", field="order.quantity")
        if quantity is not None and returned_quantity != quantity:
            raise _invalid("prmaster_order_quantity_mismatch", field="order.quantity")
        product_id = None
        if "product_id" in order:
            product_id = _value(_identifier, order["product_id"], "prmaster_order_product_invalid", "order.product_id")
        elif purchase:
            raise _invalid("prmaster_order_product_missing", field="order.product_id")
        if expected_product_id is not None and product_id is not None and product_id != expected_product_id:
            raise _invalid("prmaster_order_product_mismatch", field="order.product_id")
        statuses = {"completed": "completed", "delivered": "completed", "pending": "processing",
                    "failed": "failed", "refunded": "failed"}
        raw_status = order.get("status")
        if not isinstance(raw_status, str) or raw_status not in statuses:
            raise _invalid("prmaster_order_status_invalid", field="order.status")
        status = statuses[raw_status]
        raw_keys = order.get("keys", [] if status != "completed" else None)
        if not isinstance(raw_keys, list) or len(raw_keys) > MAX_CATALOG_PRODUCTS or any(
            not isinstance(key, str) or not key.strip() or len(key) > 65536 or "\x00" in key for key in raw_keys
        ):
            raise _invalid("prmaster_order_keys_invalid", field="order.keys")
        keys = tuple(raw_keys)
        if len(keys) != len(set(keys)):
            raise _invalid("prmaster_order_keys_duplicate", field="order.keys")
        balance = None
        if "balance_after" in order:
            balance = _value(_money, order["balance_after"], "prmaster_order_balance_invalid", "order.balance_after")
        elif purchase:
            raise _invalid("prmaster_order_balance_missing", field="order.balance_after")
        cost = None
        if "total_usd" in order:
            cost = _value(_money, order["total_usd"], "prmaster_order_total_invalid", "order.total_usd")
        elif purchase:
            raise _invalid("prmaster_order_total_missing", field="order.total_usd")
        if "unit_price_usd" in order:
            _value(_money, order["unit_price_usd"], "prmaster_order_unit_price_invalid", "order.unit_price_usd")
        if status == "completed" and len(keys) != returned_quantity:
            status = "partial"
        return SupplierOrderResult(order_id, status, keys, balance, cost, product_id)
    except SupplierError as error:
        error.order_id = order_id
        raise


def prmaster_purchase_body(product_id: str, quantity: int, reference: str) -> dict:
    """Persist a reference before calling; this helper never invents one."""
    from utils.supplier_clients import SupplierError, _identifier

    product_id = _identifier(product_id, input_value=True)
    if type(quantity) is not int or not 1 <= quantity <= PRMASTER_MAX_QUANTITY:
        raise SupplierError("invalid_quantity", "PRMaster quantity must be a whole number from 1 to 100.", definitive=True)
    if not isinstance(reference, str) or not re.fullmatch(r"[A-Za-z0-9_-]{8,128}", reference):
        raise SupplierError("invalid_idempotency_key", "A persisted valid purchase reference is required for PRMaster.", definitive=True)
    return {"product_id": product_id, "quantity": quantity, "reference": reference}
