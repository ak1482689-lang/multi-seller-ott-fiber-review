"""GG Soma's documented Partner API; no purchase retries or guessed fields.

Delivery remains opaque, including multiline ready-account credentials. A
count/cost conflict retains every valid delivery item for manual review.
"""
from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from urllib.parse import quote

MAX_DETAIL_REQUESTS = 20
MAX_PRODUCTS = 1000
MAX_PURCHASE_QUANTITY = 1000
MAX_QUANTITY = 2**31 - 1
_DELIVERY_FIELDS = {"LINK": "link", "COUPON": "code", "READY_ACCOUNT": "content"}
_ORDER_EVIDENCE = frozenset({
    "orderCode", "externalOrderId", "product", "quantity", "unitPrice", "totalCharged",
    "balanceAfter", "delivery", "lines", "status", "order", "order_id", "keys", "products",
    "success", "data",
})
_ERRORS = {
    "INVALID_API_KEY": ({401}, "invalid_api_key", "The supplier API key is invalid.", True),
    "API_KEY_EXPIRED": ({401}, "api_key_expired", "The supplier API key expired.", True),
    "USER_BLOCKED": ({403}, "user_blocked", "The supplier account is blocked.", True),
    "API_ACCESS_DISABLED": ({403}, "api_access_disabled", "Supplier API access is disabled.", True),
    "PARTNER_SUSPENDED": ({403}, "partner_suspended", "Supplier API access is suspended.", True),
    "MAINTENANCE": ({503}, "maintenance", "The supplier is under maintenance.", True),
    "RATE_LIMIT_EXCEEDED": ({429}, "rate_limit_exceeded", "The supplier API request limit was reached.", True),
    "PRODUCT_NOT_FOUND": ({404}, "product_not_found", "The supplier product was not found.", True),
    "PRODUCT_NOT_ALLOWED": ({400}, "product_not_allowed", "This supplier product is not allowed.", True),
    "PRODUCT_UNAVAILABLE": ({400}, "product_unavailable", "The supplier product is unavailable.", True),
    "UNSUPPORTED_DELIVERY_TYPE": ({400}, "unsupported_delivery_type", "This supplier delivery type is unsupported.", True),
    "OUT_OF_STOCK": ({400}, "out_of_stock", "The supplier has insufficient available stock.", True),
    "INVALID_QUANTITY": ({400}, "invalid_quantity", "The supplier quantity is invalid.", True),
    "INSUFFICIENT_BALANCE": ({400}, "insufficient_balance", "The supplier wallet has insufficient balance.", True),
    "ORDER_NOT_FOUND": ({404}, "order_not_found", "The supplier order was not found.", False),
    "VALIDATION_ERROR": ({400}, "validation_error", "The supplier rejected invalid request data.", True),
    "FAILED": ({400, 500}, "order_failed", "The supplier reported an order failure; charge status needs verification.", False),
}


def _error(code, message, **kwargs):
    # Central transport may import this module before its own classes exist.
    from utils.supplier_clients import SupplierError
    return SupplierError(code, message, **kwargs)


def _invalid(order_id=None):
    return _error("invalid_supplier_response", "The supplier response did not match its documented format.",
                  order_id=order_id)


def _identifier(value, *, input_value=False):
    from utils.supplier_clients import _identifier as validate
    return validate(value, input_value=input_value)


def _safe_order_id(data):
    from utils.supplier_clients import SupplierError
    if isinstance(data, dict) and "orderCode" in data:
        try:
            return _identifier(data["orderCode"])
        except SupplierError:
            pass
    return None


def _integer(value, minimum=0):
    if type(value) is not int or not minimum <= value <= MAX_QUANTITY:
        raise _invalid()
    return value


def _money(value):
    # The documented USD money fields are strings with two decimal places.
    if not isinstance(value, str) or not re.fullmatch(r"(?:0|[1-9][0-9]{0,12})\.[0-9]{2}", value):
        raise _invalid()
    try:
        result = Decimal(value)
    except InvalidOperation:
        raise _invalid() from None
    if not result.is_finite() or result > Decimal(1000000000000):
        raise _invalid()
    return result


def _text(value, maximum, *, allow_empty=False):
    if (not isinstance(value, str) or len(value) > maximum or "\x00" in value
            or (not allow_empty and not value.strip())):
        raise _invalid()
    return value


def _metadata(row):
    result = {"delivery_type": row["deliveryType"]}
    from utils.supplier_metadata import source_catalog_metadata
    result.update(source_catalog_metadata(row))
    duration = row.get("durationDays")
    if duration is not None:
        days = _integer(duration)
        if days > 36500:
            raise _invalid()
        if days:
            result["duration"] = f"{days} Day{'s' if days != 1 else ''}"
    warranty = row.get("warranty")
    if warranty is not None:
        if not isinstance(warranty, dict) or type(warranty.get("enabled")) is not bool:
            raise _invalid()
        if warranty["enabled"]:
            days = _integer(warranty.get("days"))
            if days > 36500:
                raise _invalid()
            result["warranty"] = f"{days} Day{'s' if days != 1 else ''}"
        else:
            result["warranty"] = "No warranty"
    if row.get("description") is not None:
        result["description"] = _text(row["description"], 3000, allow_empty=True)
    return result


class GgsomaSupplierAdapter:
    supports_order_lookup = True
    supports_purchase = True

    def __init__(self, client):
        self._client = client
        self._products = {}

    def _profile_currency(self):
        if self._client._expected_currency != "USD":
            raise _error("supplier_currency_mismatch", "This supplier requires a USD cost profile. No request was sent.",
                         definitive=True)

    @staticmethod
    def check_response_error(data, http_status, method):
        """Only a clean, documented code/status envelope proves no charge."""
        order_id = _safe_order_id(data)
        if isinstance(data, dict):
            if "ok" in data and type(data["ok"]) is not bool:
                raise _invalid(order_id)
            error = data.get("error")
            if data.get("ok") is True and error is not None:
                raise _invalid(order_id)
            if data.get("ok") is False or error is not None:
                if _ORDER_EVIDENCE.intersection(data):
                    raise _invalid(order_id)
                if data.get("ok") is False and isinstance(error, dict):
                    contract = _ERRORS.get(error.get("code")) if isinstance(error.get("code"), str) else None
                    if contract is not None:
                        statuses, code, message, no_charge = contract
                        if http_status not in statuses:
                            raise _invalid(order_id)
                        raise _error(code, message, definitive=no_charge,
                                     retryable=method == "GET" and http_status in {429, 503, 500})
                raise _error("supplier_rejected", "The supplier rejected the request; charge status needs verification.",
                             retryable=method == "GET" and http_status >= 500, order_id=order_id)
        if not 200 <= http_status < 300:
            raise _error("supplier_http_error", "The supplier returned an unsuccessful response; charge status needs verification.",
                         retryable=method == "GET" and http_status in {429, 500, 502, 503, 504}, order_id=order_id)

    async def balance(self):
        self._profile_currency()
        data = await self._client._request("GET", "/balance")
        if not isinstance(data, dict) or data.get("ok") is not True or data.get("currency") != "USD":
            raise _invalid()
        return _money(data.get("balance"))

    @staticmethod
    def _product(row):
        from utils.supplier_clients import SupplierProduct
        if not isinstance(row, dict) or row.get("currency") != "USD":
            raise _invalid()
        slug = _identifier(row.get("slug"))
        name = _text(row.get("name"), 512).strip()
        price = _money(row.get("yourPrice"))
        stock, flags = row.get("stock"), row.get("flags")
        if not isinstance(stock, dict) or type(stock.get("inStock")) is not bool or not isinstance(flags, dict):
            raise _invalid()
        count = _integer(stock.get("count"))
        maximum = _integer(stock.get("maxQuantity"))
        if stock["inStock"] and not count:
            raise _invalid()
        delivery_type = _text(row.get("deliveryType"), 80)
        metadata = _metadata(row)
        available = min(count, maximum, MAX_PURCHASE_QUANTITY) if stock["inStock"] else 0
        status = "available" if available else "out_of_stock"
        if delivery_type not in _DELIVERY_FIELDS or flags.get("instantDelivery") is not True:
            available, status = 0, "unsupported_delivery_type"
            metadata["required_info"] = "This product does not have a supported instant-delivery contract. Automatic purchase is blocked."
        return SupplierProduct(slug, name, price, available, status, metadata)

    async def products(self):
        from utils.supplier_clients import SupplierProduct
        self._products = {}
        self._profile_currency()
        data = await self._client._request("GET", "/catalog/products")
        if not isinstance(data, dict) or not isinstance(data.get("data"), list):
            raise _invalid()
        if len(data["data"]) > MAX_PRODUCTS:
            raise _error("supplier_catalog_too_large", "The supplier catalog exceeds the supported safe limit; nothing was imported.")
        results, seen, detail_count = [], set(), 0
        for row in data["data"]:
            product = self._product(row)
            if product.product_id in seen:
                raise _invalid()
            seen.add(product.product_id)
            if not product.metadata.get("description") and detail_count < MAX_DETAIL_REQUESTS:
                detail_count += 1
                detail = await self._client._request("GET", "/catalog/products/" + quote(product.product_id, safe=""))
                if not isinstance(detail, dict) or detail.get("slug") != product.product_id:
                    raise _invalid()
                metadata = dict(product.metadata)
                if detail.get("description") is not None:
                    metadata["description"] = _text(detail["description"], 3000, allow_empty=True)
                product = SupplierProduct(product.product_id, product.name, product.price,
                                          product.stock, product.status, metadata)
            results.append(product)
        self._products = {product.product_id: product for product in results}
        return tuple(results)

    @staticmethod
    def _delivery_items(item, delivery_type):
        """Never split multiline credentials, truncate extras, or omit instructions."""
        if not isinstance(item, dict):
            raise _invalid()
        instructions = item.get("instructions")
        if instructions is not None:
            instructions = _text(instructions, 8000, allow_empty=True)
        field = _DELIVERY_FIELDS[delivery_type]
        result = []
        for name in (field, *(key for key in ("link", "code", "content") if key != field)):
            if name not in item:
                continue
            raw = _text(item[name], 65536)
            rendered = raw + ("\n\nInstructions: " + instructions if instructions else "")
            if len(rendered) > 65536:
                raise _invalid()
            result.append((raw, rendered))
        return result, field not in item or len(result) != 1

    @classmethod
    def _delivery_evidence(cls, data):
        """Collect bounded delivery before other post-charge validation.

        A wrong quantity, identity, or amount must stop automatic delivery,
        but must not discard credentials already issued by the supplier.
        Only documented, well-formed delivery fields are retained.
        """
        delivery_type = data.get("deliveryType")
        if not isinstance(delivery_type, str) or delivery_type not in _DELIVERY_FIELDS:
            return [], True
        entries, partial = [], False
        if "delivery" in data:
            values, unusual = cls._delivery_items(data["delivery"], delivery_type)
            entries.extend(values)
            partial |= unusual
        if "lines" in data:
            lines = data["lines"]
            if not isinstance(lines, list) or len(lines) > MAX_PRODUCTS:
                raise _invalid()
            partial |= "delivery" in data
            line_ids = set()
            for line in lines:
                if not isinstance(line, dict):
                    raise _invalid()
                line_id = _identifier(line.get("orderCode"))
                partial |= line_id in line_ids
                line_ids.add(line_id)
                values, unusual = cls._delivery_items(line, delivery_type)
                entries.extend(values)
                partial |= unusual
        raw_keys = [raw for raw, _rendered in entries]
        partial |= len(raw_keys) != len(set(raw_keys))
        return entries, partial

    @classmethod
    def _order(cls, data, *, expected_order_id=None, product=None, quantity=None, external_id=None):
        from utils.supplier_clients import SupplierError, SupplierOrderResult
        if not isinstance(data, dict) or data.get("ok") is not True or "error" in data:
            raise _invalid(_safe_order_id(data))
        order_id = _identifier(data.get("orderCode"))
        entries, partial = [], False
        balance, cost, slug = None, None, None
        try:
            entries, partial = cls._delivery_evidence(data)
            if expected_order_id is not None and order_id != expected_order_id:
                raise _invalid()
            actual_product = data.get("product")
            if not isinstance(actual_product, dict):
                raise _invalid()
            slug = _identifier(actual_product.get("slug"))
            if product is not None and slug != product.product_id:
                raise _invalid()
            returned_quantity = _integer(data.get("quantity"), minimum=1)
            if quantity is not None and returned_quantity != quantity:
                raise _invalid()
            if data.get("status") != "COMPLETED" or data.get("currency") != "USD":
                raise _invalid()
            reference = _identifier(data.get("externalOrderId"))
            if external_id is not None and reference != external_id:
                raise _invalid()
            unit_price, cost = _money(data.get("unitPrice")), _money(data.get("totalCharged"))
            if unit_price * returned_quantity != cost:
                raise _invalid()
            balance = _money(data["balanceAfter"]) if "balanceAfter" in data else None
            delivery_type = data.get("deliveryType")
            if not isinstance(delivery_type, str) or delivery_type not in _DELIVERY_FIELDS:
                raise _invalid()
            if product is not None and delivery_type != product.metadata["delivery_type"]:
                raise _invalid()
            if "delivery" in data:
                partial |= returned_quantity != 1
            if "lines" in data:
                partial |= returned_quantity == 1 or "delivery" in data
            partial |= len(entries) != returned_quantity
            if product is not None:
                partial |= cost > product.price * returned_quantity or unit_price > product.price
            return SupplierOrderResult(order_id, "partial" if partial else "completed",
                                       tuple(rendered for _raw, rendered in entries), balance, cost, slug)
        except SupplierError as exc:
            if entries:
                # Root fulfillment encrypts these keys before checking status;
                # partial cannot authorize delivery, refund, or a second POST.
                return SupplierOrderResult(order_id, "partial",
                                           tuple(rendered for _raw, rendered in entries),
                                           balance, cost, slug)
            exc.order_id = order_id
            raise

    async def purchase(self, product_id, quantity, *, idempotency_key=None):
        self._profile_currency()
        product_id = _identifier(product_id, input_value=True)
        if type(quantity) is not int or not 1 <= quantity <= MAX_PURCHASE_QUANTITY:
            raise _error("invalid_quantity", "Send a positive whole-number quantity.", definitive=True)
        if not isinstance(idempotency_key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", idempotency_key):
            raise _error("invalid_idempotency_key", "A persisted valid purchase reference of at most 64 characters is required.",
                         definitive=True)
        product = self._products.get(product_id)
        if product is None or product.status != "available":
            raise _error("product_unavailable", "Refresh a supported instant-delivery product before purchasing.", definitive=True)
        if product.stock < quantity:
            raise _error("insufficient_stock", "The supplier has insufficient available stock.", definitive=True)
        data = await self._client._request("POST", "/orders", body={
            "productSlug": product_id, "quantity": quantity, "externalOrderId": idempotency_key,
        })
        return self._order(data, product=product, quantity=quantity, external_id=idempotency_key)

    async def get_order(self, order_id, *, idempotency_key=None):
        self._profile_currency()
        order_id = _identifier(order_id, input_value=True)
        if idempotency_key is not None and (
                not isinstance(idempotency_key, str)
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", idempotency_key)):
            raise _error("invalid_idempotency_key", "A persisted valid purchase reference of at most 64 characters is required.",
                         definitive=True)
        data = await self._client._request("GET", "/orders/" + quote(order_id, safe=""))
        return self._order(data, expected_order_id=order_id, external_id=idempotency_key)
