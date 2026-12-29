"""CupponHub v1: https://cupponhub.shop/reseller/api/docs/ (2026-10-18).

X-API-Key remains in the pinned HTTPS transport. Only the documented action
query is used; purchase is one POST with a durable Idempotency-Key. Order lookup
requires a returned RA- ID: a lost POST response never authorizes another POST.
"""
from __future__ import annotations

import re


def _error(code="invalid_supplier_response", *, definitive=False, order_id=None, retryable=False):
    from utils.supplier_clients import SupplierError
    messages = {
        "invalid_supplier_response": "The supplier response did not match its documented format.",
        "supplier_currency_mismatch": "CupponHub bills in USDT. Correct the cost currency before connecting.",
        "invalid_quantity": "Send a whole-number quantity from 1 to 500.",
        "invalid_idempotency_key": "A persisted valid purchase reference is required.",
        "product_unavailable": "Refresh an available supplier product before purchasing.",
        "insufficient_stock": "The supplier has insufficient available stock.",
        "invalid_api_key": "The supplier API key is invalid or unavailable.",
        "rate_limit": "The supplier API request limit was reached.",
        "supplier_rejected": "The supplier rejected the request; charge status needs verification.",
        "supplier_http_error": "The supplier returned an unsuccessful response; charge status needs verification.",
        "supplier_catalog_too_large": "The supplier catalog exceeds the supported safe limit; nothing was imported.",
    }
    return SupplierError(code, messages[code], definitive=definitive, order_id=order_id, retryable=retryable)


def _money(value):
    from utils.supplier_clients import _money as parse
    # Public docs show six decimals; a live read-only zero balance is "0".
    if not isinstance(value, str) or not re.fullmatch(r"(?:0|[1-9][0-9]{0,12})(?:\.[0-9]{1,6})?", value):
        raise _error()
    return parse(value)


def _safe_order_id(data):
    row = data.get("order") if isinstance(data, dict) else None
    value = row.get("order_id") if isinstance(row, dict) else None
    return value if isinstance(value, str) and re.fullmatch(r"RA-[A-Za-z0-9-]{8,64}", value) else None


class CupponHubSupplierAdapter:
    supports_order_lookup = True
    supports_purchase = True

    def __init__(self, client):
        self._client = client
        self._products = {}

    def _currency(self, data=None):
        if self._client._expected_currency != "USDT":
            raise _error("supplier_currency_mismatch", definitive=True)
        if isinstance(data, dict):
            for field in ("currency", "cost_currency", "wallet_currency", "price_currency"):
                if field in data and data[field] != "USDT":
                    raise _error("supplier_currency_mismatch")

    @staticmethod
    def check_response_error(data, http_status, method):
        order_id = _safe_order_id(data)
        if not isinstance(data, dict) or type(data.get("ok")) is not bool:
            raise _error(order_id=order_id)
        if data["ok"] is True:
            if data.get("error") is not None or not 200 <= http_status < 300:
                raise _error(order_id=order_id)
            return
        # Docs enumerate HTTP outcomes, not exact machine-readable no-charge
        # codes. Never turn an opaque POST failure into a refund/failover proof.
        code = ("invalid_api_key" if http_status in {401, 403} else
                "rate_limit" if http_status == 429 else "supplier_rejected")
        if any(field in data for field in ("order", "items", "balance_usdt", "products")):
            raise _error(order_id=order_id)
        raise _error(code, definitive=method == "GET" and code == "invalid_api_key",
                     retryable=method == "GET" and (http_status == 429 or http_status >= 500))

    async def balance(self):
        self._currency()
        data = await self._client._request("GET", "/", params={"action": "balance"})
        self._currency(data)
        return _money(data.get("balance_usdt"))

    async def products(self):
        from utils.supplier_clients import MAX_CATALOG_PRODUCTS, SupplierProduct, _identifier, _integer
        from utils.supplier_metadata import source_catalog_metadata
        self._products = {}
        self._currency()
        data = await self._client._request("GET", "/", params={"action": "products"})
        self._currency(data)
        rows = data.get("products")
        if not isinstance(rows, list):
            raise _error()
        if len(rows) > MAX_CATALOG_PRODUCTS:
            raise _error("supplier_catalog_too_large")
        result, seen = [], set()
        for row in rows:
            if not isinstance(row, dict):
                raise _error()
            self._currency(row)
            product_id = _identifier(row.get("key"))
            if product_id in seen:
                raise _error()
            seen.add(product_id)
            name = row.get("name")
            if not isinstance(name, str) or not name.strip() or len(name) > 512 or "\x00" in name:
                raise _error()
            maximum = _integer(row.get("max_quantity"), minimum=1)
            if maximum > 500:
                raise _error()
            stock = min(_integer(row.get("stock")), maximum)
            metadata = source_catalog_metadata(row)
            metadata["delivery_type"] = "Automatic"
            result.append(SupplierProduct(product_id, name.strip(), _money(row.get("price_usdt_from")),
                                          stock, "available" if stock else "out_of_stock", metadata))
        self._products = {product.product_id: product for product in result}
        return tuple(result)

    def _order(self, data, *, product=None, quantity=None, expected_order_id=None):
        from utils.supplier_clients import SupplierError, SupplierOrderResult, _identifier, _integer
        order_id = _safe_order_id(data)
        row = data.get("order") if isinstance(data, dict) else None
        if not isinstance(row, dict):
            raise _error(order_id=order_id)
        values = row.get("items")
        if (not isinstance(values, list) or len(values) > 500
                or any(not isinstance(item, str) or not item.strip() or len(item) > 65536 or "\x00" in item for item in values)):
            raise _error(order_id=order_id)
        keys = tuple(values)
        balance, total, product_id = None, None, None
        try:
            self._currency(data)
            self._currency(row)
            if data.get("ok") is not True or data.get("error") is not None or order_id is None:
                raise _error()
            if "idempotent_replay" in data and type(data["idempotent_replay"]) is not bool:
                raise _error()
            if expected_order_id is not None and expected_order_id != order_id:
                raise _error()
            product_id = _identifier(row.get("product"))
            if product is not None and product_id != product.product_id:
                raise _error()
            returned_quantity = _integer(row.get("quantity"), minimum=1)
            if returned_quantity > 500 or quantity is not None and quantity != returned_quantity:
                raise _error()
            if row.get("status") != "completed":
                raise _error()
            unit, total = _money(row.get("unit_usdt")), _money(row.get("total_usdt"))
            balance = _money(row.get("balance_after"))
            partial = (unit * returned_quantity != total or len(keys) != returned_quantity
                       or len(set(keys)) != len(keys)
                       or product is not None and (unit > product.price or total > product.price * returned_quantity))
            return SupplierOrderResult(order_id, "partial" if partial else "completed", keys, balance, total, product_id)
        except SupplierError as error:
            if keys:
                return SupplierOrderResult(order_id, "partial", keys, balance, total, product_id)
            error.order_id = order_id
            raise

    async def purchase(self, product_id, quantity, *, idempotency_key=None):
        self._currency()
        if type(quantity) is not int or not 1 <= quantity <= 500:
            raise _error("invalid_quantity", definitive=True)
        if not isinstance(idempotency_key, str) or not re.fullmatch(r"[A-Za-z0-9._:-]{8,96}", idempotency_key):
            raise _error("invalid_idempotency_key", definitive=True)
        product = self._products.get(product_id)
        if product is None or product.status != "available":
            raise _error("product_unavailable", definitive=True)
        if quantity > product.stock:
            raise _error("insufficient_stock", definitive=True)
        data = await self._client._request("POST", "/", params={"action": "purchase"},
            body={"product": product_id, "quantity": quantity}, headers={"Idempotency-Key": idempotency_key})
        return self._order(data, product=product, quantity=quantity)

    async def get_order(self, order_id, *, idempotency_key=None):
        self._currency()
        if not isinstance(order_id, str) or not re.fullmatch(r"RA-[A-Za-z0-9-]{8,64}", order_id):
            raise _error("product_unavailable", definitive=True)
        data = await self._client._request("GET", "/", params={"action": "order", "order_id": order_id})
        return self._order(data, expected_order_id=order_id)
