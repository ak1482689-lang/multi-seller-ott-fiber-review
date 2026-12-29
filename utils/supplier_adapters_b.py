"""Verified public contracts for four default-OFF partner integrations.

Official references (checked 2026-10-09):
* VenteBot: /api/reseller/openapi.json, version 1.2.0 on the Railway host.
* https://prodseller.com/api-docs/
* https://bot.aitoolifystudio.io/docs
* https://api.qamify.site/docs

The host, authentication, transport bounds and duplicate-JSON protection belong
to SupplierClient. This module never retries POSTs or guesses a delivery format.
VenteBot's USD denomination follows its explicit price_usd/amount_usd schema;
ProdSeller and Aitoolify explicitly use USDT, not interchangeable USD balances.
"""

from __future__ import annotations

import re
from decimal import Decimal
from urllib.parse import quote

_KINDS = {"storebat", "prodseller", "aitools", "qamify"}
_CURRENCIES = {"storebat": "USD", "prodseller": "USDT", "aitools": "USDT", "qamify": "USD"}
_MAX_CATALOG = 1000
_MAX_INT = 2**31 - 1
_MAX_DETAIL_GETS = 20
_MISSING = object()


def _error(code="invalid_supplier_response", *, definitive=False, order_id=None, retryable=False,
           retry_after_seconds=None):
    # Lazy imports prevent a cycle when SupplierClient constructs this adapter.
    from utils.supplier_clients import SupplierError
    messages = {
        "invalid_supplier_response": "The supplier response did not match its documented format.",
        "supplier_profile_currency_mismatch": "The saved cost currency does not match this supplier's documented billing currency.",
        "supplier_currency_mismatch": "The supplier wallet currency does not match this profile's cost currency.",
        "product_unavailable": "Refresh a supported automatic product before purchasing.",
        "insufficient_stock": "The supplier has insufficient available stock.",
        "insufficient_balance": "The supplier wallet has insufficient balance.",
        "invalid_api_key": "The supplier API key is invalid or unavailable.",
        "invalid_input": "A valid supplier product/order ID is required.",
        "invalid_quantity": "Send a supported positive whole-number quantity.",
        "invalid_idempotency_key": "A persisted valid purchase idempotency key is required.",
        "supplier_idempotency_conflict": "The supplier reference conflicts with another request; manual verification is required.",
        "rate_limit": "The supplier API request limit or product order gap was reached.",
        "supplier_http_error": "The supplier returned an unsuccessful response.",
        "supplier_rejected": "The supplier rejected the request; charge status needs verification.",
        "supplier_invalid_request": "The supplier rejected the request format.",
    }
    return SupplierError(code, messages.get(code, messages["supplier_rejected"]), definitive=definitive,
                         order_id=order_id, retryable=retryable, retry_after_seconds=retry_after_seconds)


def _int(value, minimum=0, maximum=_MAX_INT):
    if type(value) is not int or not minimum <= value <= maximum:
        raise _error()
    return value


def _money(value):
    from utils.supplier_clients import _money as parse_money
    return parse_money(value)


def _text(value, maximum=8000, *, empty=True):
    if not isinstance(value, str) or len(value) > maximum or "\x00" in value or (not empty and not value.strip()):
        raise _error()
    return value


def _identifier(value):
    from utils.supplier_clients import _identifier as parse_identifier
    return parse_identifier(value)


def _bool(value):
    if type(value) is not bool:
        raise _error()
    return value


def _credential(value):
    return _text(value, 65536, empty=False)


def _metadata(row, delivery_type):
    """Only explicit, bounded customer-term fields; never source hosts/keys."""
    result = {"delivery_type": _text(delivery_type, 200, empty=False)}
    from utils.supplier_metadata import source_catalog_metadata
    result.update(source_catalog_metadata(row))
    if row.get("description") is not None:
        result["description"] = _text(row["description"], 3000)
    if row.get("duration") is not None:
        result["duration"] = _text(row["duration"], 80)
    if row.get("product_type") is not None:
        result["account_type"] = _text(row["product_type"], 200)
    if row.get("has_warranty") is not None:
        enabled = _int(row["has_warranty"], maximum=1)
        if enabled and row.get("warranty_period"):
            result["warranty"] = _text(row["warranty_period"], 200)
        elif enabled:
            days = _int(row.get("warranty_days", 0))
            hours = _int(row.get("warranty_hours", 0))
            if days or hours:
                result["warranty"] = f"{days} Days" if days else f"{hours} Hours"
    elif row.get("warranty_days") is not None:
        result["warranty"] = f"{_int(row['warranty_days'])} Days"
    return result


class PartnerSupplierAdapter:
    def __init__(self, client):
        if client.provider_kind not in _KINDS:
            raise _error("product_unavailable", definitive=True)
        self.client = client
        self.kind = client.provider_kind
        self._products = {}
        self._rules = {}

    def _currency(self, returned=_MISSING):
        expected = _CURRENCIES[self.kind]
        if self.client._expected_currency != expected:
            raise _error("supplier_profile_currency_mismatch", definitive=True)
        if returned is not _MISSING and (not isinstance(returned, str) or returned != expected):
            raise _error("supplier_currency_mismatch")

    def _id(self, value, *, response=False):
        if self.kind == "prodseller":
            return _identifier(value)
        if response:
            return str(_int(value, minimum=1))
        if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,9}", value):
            raise _error("invalid_input", definitive=True)
        try:
            return str(_int(int(value), minimum=1))
        except Exception as exc:
            from utils.supplier_clients import SupplierError
            if isinstance(exc, SupplierError):
                raise _error("invalid_input", definitive=True) from None
            raise

    def _reference(self, data):
        """Retain only a structurally valid reference, even in rejected envelopes."""
        if not isinstance(data, dict):
            return None
        try:
            if self.kind == "storebat":
                order = data.get("order")
                return str(_int(order["id"], minimum=1)) if isinstance(order, dict) and "id" in order else None
            if self.kind == "qamify":
                order = data.get("order")
                return _identifier(order["code"]) if isinstance(order, dict) and "code" in order else None
            field = "orderId" if self.kind == "prodseller" else "order_ref"
            return _identifier(data[field]) if field in data else None
        except Exception as exc:
            from utils.supplier_clients import SupplierError
            if isinstance(exc, SupplierError):
                return None
            raise

    def check_response_error(self, data, http_status, method):
        """Sanitized exact documented errors; never expose supplier prose/secrets."""
        reference = self._reference(data)
        if not isinstance(data, dict):
            raise _error(order_id=reference)
        envelope = "ok" if self.kind == "qamify" else "success"
        if self.kind != "prodseller" and envelope in data and type(data[envelope]) is not bool:
            raise _error(order_id=reference)
        if 200 <= http_status < 300:
            if (self.kind != "prodseller" and data.get(envelope) is not True
                    or any(data.get(field) for field in ("error", "error_code", "code", "message"))):
                raise _error(order_id=reference)
            return
        # Failure with successful-order evidence is ambiguous, not refund proof.
        if data.get(envelope) is True or any(field in data for field in (
            "order", "orderId", "order_ref", "order_id", "delivered", "deliveredKey", "deliveredKeys",
            "amount", "amount_charged", "total", "total_cents", "balance_after", "balance_remaining", "keys", "products",
        )):
            raise _error(order_id=reference)
        code = None
        if self.kind == "qamify":
            error = data.get("error")
            if data.get("ok") is not False or not isinstance(error, dict):
                raise _error(order_id=reference)
            code = error.get("code")
            _text(error.get("message"), empty=False)
        elif self.kind == "aitools":
            if data.get("success") is not False:
                raise _error(order_id=reference)
            code = data.get("error_code")
            _text(data.get("error"), empty=False)
        elif self.kind == "storebat":
            if data.get("success") is not False:
                raise _error(order_id=reference)
            code = data.get("code")
            _text(data.get("message"), empty=False)
        else:
            _text(data.get("error"), empty=False)
            # ProdSeller only documents localized prose, not no-charge codes.
            mapped = "invalid_api_key" if http_status in {401, 403} else "rate_limit" if http_status == 429 else "supplier_http_error"
            raise _error(mapped, definitive=method == "GET" and http_status in {400, 401, 402, 403, 404, 409},
                         retryable=method == "GET" and (http_status == 429 or http_status >= 500))

        known = self._error_codes()
        bundle_not_found = self.kind == "qamify" and code == "product_not_found" and http_status == 409
        if not isinstance(code, str) or code not in known or (http_status != known[code][0] and not bundle_not_found):
            raise _error("supplier_rejected", order_id=reference, retryable=method == "GET" and http_status >= 500)
        _status, mapped, no_charge = known[code]
        retry_after = None
        error_body = data.get("error") if self.kind == "qamify" else data
        if isinstance(error_body, dict) and "retry_after_seconds" in error_body:
            retry_after = _int(error_body["retry_after_seconds"], minimum=1)
        raise _error(mapped, definitive=no_charge, order_id=reference,
                     retryable=method == "GET" and (http_status == 429 or http_status >= 500),
                     retry_after_seconds=retry_after)

    def _error_codes(self):
        if self.kind == "storebat":
            return {"INVALID_API_KEY": (401, "invalid_api_key", True),
                    "VALIDATION_ERROR": (422, "supplier_invalid_request", True)}
        if self.kind == "aitools":
            groups = {
                400: ("INVALID_PRODUCT_ID", "INVALID_QUANTITY", "CUSTOMER_EMAIL_REQUIRED", "INVALID_CUSTOMER_EMAIL"),
                401: ("AUTH_HEADER_REQUIRED", "INVALID_API_KEY"),
                403: ("KEY_BLOCKED", "ACCOUNT_BLOCKED"),
                404: ("PRODUCT_NOT_FOUND", "ORDER_NOT_FOUND", "UNKNOWN_ENDPOINT"),
                402: ("INSUFFICIENT_BALANCE",), 409: ("OUT_OF_STOCK",),
                429: ("RATE_LIMITED",), 503: ("API_DISABLED",), 500: ("INTERNAL_ERROR",),
            }
            mapping = {"INSUFFICIENT_BALANCE": "insufficient_balance", "OUT_OF_STOCK": "insufficient_stock",
                       "PRODUCT_NOT_FOUND": "product_unavailable", "RATE_LIMITED": "rate_limit"}
            return {code: (status, mapping.get(code, "invalid_api_key" if status in {401, 403} else
                          "supplier_invalid_request" if status == 400 else "supplier_rejected"), status < 500)
                    for status, codes in groups.items() for code in codes}
        groups = {
            400: ("bad_request", "invalid_json", "invalid_product_id", "invalid_qty", "invalid_idempotency_key", "qty_out_of_range"),
            401: ("missing_or_malformed_key", "invalid_key"), 403: ("reseller_suspended", "access_revoked"),
            404: ("not_found", "product_not_found", "order_not_found"), 405: ("method_not_allowed",),
            409: ("out_of_stock", "insufficient_balance", "idempotency_key_conflict", "pricing_error", "invalid_balance"),
            413: ("body_too_large",), 429: ("rate_limited", "locked_out", "cooldown"),
            500: ("internal_error",), 503: ("busy",),
        }
        mapping = {"out_of_stock": "insufficient_stock", "insufficient_balance": "insufficient_balance",
                   "product_not_found": "product_unavailable", "idempotency_key_conflict": "supplier_idempotency_conflict",
                   "rate_limited": "rate_limit", "locked_out": "rate_limit", "cooldown": "rate_limit"}
        result = {code: (status, mapping.get(code, "invalid_api_key" if status in {401, 403} else
                        "supplier_invalid_request" if status in {400, 405, 413} else "supplier_rejected"),
                        status < 500 and code != "idempotency_key_conflict")
                  for status, codes in groups.items() for code in codes}
        return result

    async def balance(self):
        self._currency()
        data = await self.client._request("GET", "/me" if self.kind == "storebat" else "/balance")
        if not isinstance(data, dict):
            raise _error()
        if "currency" in data:
            self._currency(data["currency"])
        if self.kind in {"aitools", "qamify"}:
            if data.get("success" if self.kind == "aitools" else "ok") is not True:
                raise _error()
            self._currency(data.get("currency"))
        if self.kind == "qamify":
            return self._cents(data, "balance")
        if self.kind == "storebat" and data.get("success") is not True:
            raise _error()
        return _money(data.get("wallet_balance" if self.kind == "storebat" else "balance"))

    @staticmethod
    def _cents(data, field):
        value = _int(data.get(field + "_cents"), maximum=100000000000000)
        result = Decimal(value) / Decimal(100)
        display = data.get(field)
        if not isinstance(display, str) or not re.fullmatch(r"[0-9]+\.[0-9]{2}", display) or _money(display) != result:
            raise _error()
        return result

    async def products(self):
        from utils.supplier_clients import SupplierProduct
        self._currency()
        self._products = {}
        self._rules = {}
        data = await self.client._request("GET", "/products")
        if not isinstance(data, dict) or (self.kind != "prodseller" and
                data.get("ok" if self.kind == "qamify" else "success") is not True):
            raise _error()
        if "currency" in data:
            self._currency(data["currency"])
        rows = data.get("products")
        if not isinstance(rows, list) or len(rows) > _MAX_CATALOG:
            raise _error()
        result, rules, detail_gets = [], {}, 0
        seen = set()
        for original in rows:
            if not isinstance(original, dict):
                raise _error()
            row = dict(original)
            if "currency" in row:
                self._currency(row["currency"])
            product_id = self._id(row.get("id"), response=True)
            if product_id in seen:
                raise _error()
            seen.add(product_id)
            name = _text(row.get("name"), 200, empty=False).strip()
            minimum, maximum = 1, 10000 if self.kind == "storebat" else 1000 if self.kind == "aitools" else _MAX_INT
            automated = False
            unknown_stock = False
            stock = 0
            if self.kind == "storebat":
                cost = _money(row.get("price_usd"))
                delivery = row.get("delivery_type")
                if delivery not in {"stock", "activation", "supplier_api", "api_test"}:
                    raise _error()
                api_test = _bool(row.get("api_test"))
                automated = delivery in {"stock", "supplier_api"} and not api_test
                if row.get("stock") is not None:
                    stock = _int(row["stock"])
                else:
                    unknown_stock = automated
            elif self.kind == "aitools":
                cost = _money(row.get("your_cost"))
                _money(row.get("price_usdt"))
                requires_email = _bool(row.get("requires_email"))
                unlimited = _bool(row.get("is_unlimited"))
                delivery = _text(row.get("type"), 200, empty=False)
                automated = delivery == "digital" and not requires_email and not unlimited
                if row.get("stock") is not None:
                    stock = _int(row["stock"])
                else:
                    unknown_stock = True
                if row.get("stock_quantity") != row.get("stock"):
                    raise _error()
                for alias, value in (("cost", cost), ("price", _money(row["price_usdt"]))):
                    if alias in row and _money(row[alias]) != value:
                        raise _error()
                if "quantity" in row and row["quantity"] != row.get("stock"):
                    raise _error()
            elif self.kind == "prodseller":
                cost = _money(row.get("price"))
                requires_email = _bool(row.get("requiresEmailActivation"))
                _bool(row.get("inStock"))
                delivery_object = row.get("delivery")
                if not isinstance(delivery_object, dict):
                    raise _error()
                delivery = _text(delivery_object.get("type"), 200, empty=False)
                automated = delivery == "instant" and not requires_email
                if automated and row["inStock"] and detail_gets < _MAX_DETAIL_GETS:
                    detail = await self.client._request("GET", "/products/" + quote(product_id, safe=""))
                    detail_gets += 1
                    if not isinstance(detail, dict) or self._id(detail.get("id"), response=True) != product_id:
                        raise _error()
                    if "currency" in detail:
                        self._currency(detail["currency"])
                    if detail.get("requiresEmailActivation") is not False or detail.get("delivery") != delivery_object:
                        raise _error()
                    _text(detail.get("name"), 200, empty=False)
                    cost = _money(detail.get("price"))
                    if detail.get("stock") is None:
                        unknown_stock = True
                    else:
                        stock = _int(detail["stock"])
                    if "inStock" in detail and not _bool(detail["inStock"]):
                        stock = 0
                elif automated and row["inStock"]:
                    unknown_stock = True
            else:
                self._currency(row.get("currency"))
                cost = self._cents(row, "unit_price")
                stock = _int(row.get("stock"))
                minimum = _int(row.get("min_qty"), minimum=1)
                maximum = _int(row.get("max_qty"))
                if maximum and maximum < minimum:
                    raise _error()
                units = _int(row.get("units_per_item"), minimum=1)
                _int(row.get("order_cooldown_sec"))
                _text(row.get("instructions"), 8000)
                delivery = "automatic"
                automated = units == 1
            if not automated:
                status = "unsupported_delivery"
            elif minimum > 1:
                # The shared shop starts quantity selection at one. Do not
                # publish a plan whose mandatory minimum it cannot represent.
                status = "unsupported_quantity"
            elif unknown_stock:
                status = "unknown_stock"
            else:
                status = "available" if stock > 0 else "out_of_stock"
            if maximum:
                stock = min(stock, maximum)
            metadata = _metadata(row, delivery)
            result.append(SupplierProduct(product_id, name, cost, stock, status, metadata))
            rules[product_id] = (minimum, maximum)
        self._products = {product.product_id: product for product in result}
        self._rules = rules
        return tuple(result)

    async def purchase(self, product_id, quantity, *, idempotency_key=None):
        self._currency()
        product_id = self._id(product_id)
        if type(quantity) is not int or not 1 <= quantity <= _MAX_INT:
            raise _error("invalid_quantity", definitive=True)
        maximum_key = 100 if self.kind == "prodseller" else 120 if self.kind == "storebat" else 128
        if (not isinstance(idempotency_key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{8," + str(maximum_key) + r"}", idempotency_key)):
            raise _error("invalid_idempotency_key", definitive=True)
        product = self._products.get(product_id)
        if product is None or product.status != "available":
            raise _error("product_unavailable", definitive=True)
        minimum, maximum = self._rules[product_id]
        if quantity < minimum or (maximum and quantity > maximum):
            raise _error("invalid_quantity", definitive=True)
        if quantity > product.stock:
            raise _error("insufficient_stock", definitive=True)
        headers = None
        if self.kind == "prodseller":
            body = {"productId": product_id, "quantity": quantity}
            headers = {"Idempotency-Key": idempotency_key}
        elif self.kind == "qamify":
            body = {"product_id": int(product_id), "qty": quantity}
            headers = {"Idempotency-Key": idempotency_key}
        else:
            body = {"product_id": int(product_id), "quantity": quantity, "idempotency_key": idempotency_key}
        data = await self.client._request("POST", "/order" if self.kind == "aitools" else "/orders",
                                          body=body, headers=headers)
        return self._order(data, expected_product_id=product_id, expected_quantity=quantity,
                           expected_cost=product.price * quantity, expected_key=idempotency_key,
                           expected_delivery=product.metadata["delivery_type"], purchase=True)

    async def get_order(self, order_id, *, idempotency_key=None):
        self._currency()
        order_id = self._id(order_id) if self.kind == "storebat" else _identifier(order_id)
        expected_key = idempotency_key if self.kind in {"storebat", "qamify"} else None
        data = await self.client._request("GET", ("/order/" if self.kind == "aitools" else "/orders/") + quote(order_id, safe=""))
        return self._order(data, expected_order_id=order_id, expected_key=expected_key)

    def _order(self, data, *, expected_order_id=None, expected_product_id=None, expected_quantity=None,
               expected_cost=None, expected_key=None, expected_delivery=None, purchase=False):
        from utils.supplier_clients import SupplierError, SupplierOrderResult
        reference = self._reference(data)
        try:
            if not isinstance(data, dict) or reference is None:
                raise _error()
            if expected_order_id is not None and reference != expected_order_id:
                raise _error()
            envelope = "ok" if self.kind == "qamify" else "success"
            if self.kind != "prodseller" and data.get(envelope) is not True:
                raise _error()
            if "currency" in data:
                self._currency(data["currency"])
            if any(data.get(field) for field in ("error", "error_code", "message")):
                raise _error()
            order = data["order"] if self.kind in {"storebat", "qamify"} else data
            if "currency" in order:
                self._currency(order["currency"])
            instructions = None
            balance = None
            incomplete = False
            if self.kind == "storebat":
                product_id = self._id(order.get("product_id"), response=True)
                quantity = _int(order.get("quantity"), minimum=1, maximum=10000)
                cost = _money(order.get("amount_usd"))
                statuses = {"COMPLETED": "completed", "PAID_PENDING_DELIVERY": "processing",
                            "AWAITING_ACTIVATION_INFO": "processing", "AWAITING_ACTIVATION": "processing", "CANCELLED": "failed"}
                status = statuses.get(order.get("status"))
                if order.get("delivery_type") not in {"stock", "supplier_api", "activation", "api_test"}:
                    raise _error()
                incomplete |= (order["delivery_type"] not in {"stock", "supplier_api"}
                               or expected_delivery is not None and order["delivery_type"] != expected_delivery)
                if expected_key is not None and order.get("idempotency_key") != expected_key:
                    raise _error()
                raw_items = order.get("items")
                if not isinstance(raw_items, list):
                    raise _error()
                item_ids = [_int(item.get("id"), minimum=1) for item in raw_items if isinstance(item, dict)]
                if len(item_ids) != len(raw_items):
                    raise _error()
                incomplete |= len(set(item_ids)) != len(item_ids)
                keys = [_credential(item.get("account_data")) for item in raw_items]
                if data.get("balance_after") is not None:
                    balance = _money(data["balance_after"])
                if purchase:
                    _bool(data.get("idempotent"))
                    if data.get("status") != "ok":
                        raise _error()
                    if not data["idempotent"] and balance is None:
                        raise _error()
                    if data.get("total") is not None and _money(data["total"]) != cost:
                        raise _error()
                    if data.get("unit_price") is not None and _money(data["unit_price"]) * quantity != cost:
                        raise _error()
            elif self.kind == "prodseller":
                product = order.get("product")
                if not isinstance(product, dict):
                    raise _error()
                product_id = self._id(product.get("id"), response=True)
                quantity = _int(order.get("quantity"), minimum=1)
                cost = _money(order.get("amount"))
                status = {"delivered": "completed", "pending": "processing", "paid": "processing", "failed": "failed"}.get(order.get("status"))
                raw_keys = order.get("deliveredKeys", _MISSING)
                single = order.get("deliveredKey", _MISSING)
                if raw_keys is not _MISSING:
                    if not isinstance(raw_keys, list):
                        raise _error()
                    keys = [_credential(key) for key in raw_keys]
                    if single is not _MISSING and (len(keys) != 1 or _credential(single) != keys[0]):
                        raise _error()
                elif single is not _MISSING:
                    keys = [_credential(single)]
                else:
                    keys = []
            elif self.kind == "aitools":
                _int(order.get("order_id"), minimum=1)
                product_id = self._id(order.get("product_id"), response=True)
                quantity = _int(order.get("quantity"), minimum=1, maximum=1000)
                cost = _money(order.get("amount_charged"))
                status = {"completed": "completed", "pending_invite": "processing"}.get(order.get("status"))
                raw_keys = order.get("delivered")
                if not isinstance(raw_keys, list):
                    raise _error()
                keys = [_credential(key) for key in raw_keys]
                if "balance_remaining" in order:
                    balance = _money(order["balance_remaining"])
                elif purchase:
                    raise _error()
                if "replayed" in order:
                    _bool(order["replayed"])
            else:
                self._currency(order.get("currency"))
                product_id = self._id(order.get("product_id"), response=True)
                quantity = _int(order.get("qty"), minimum=1)
                if _int(order.get("units_per_item"), minimum=1) != 1:
                    raise _error()
                cost = self._cents(order, "total")
                if self._cents(order, "unit_price") * quantity != cost:
                    raise _error()
                status = "completed" if order.get("status") == "completed" else None
                if expected_key is not None and order.get("idempotency_key") != expected_key:
                    raise _error()
                _bool(order.get("replayed"))
                raw_items = order.get("items")
                if not isinstance(raw_items, list):
                    raise _error()
                incomplete |= _int(order.get("delivered_item_count")) != len(raw_items)
                keys = [_credential(item.get("content")) if isinstance(item, dict) else _credential(None) for item in raw_items]
                instructions = _text(order.get("instructions"), 8000)
                if "balance_cents" in data or "balance" in data:
                    balance = self._cents(data, "balance")
                elif purchase:
                    raise _error()
            if status is None or expected_product_id is not None and product_id != expected_product_id:
                raise _error()
            if expected_quantity is not None and quantity != expected_quantity:
                raise _error()
            # A charged order can return fewer/more credentials, duplicates,
            # or a higher actual cost. Preserve every validated opaque value
            # for encrypted owner reconciliation, never truncate/deliver it,
            # and never authorize another POST or automatic refund.
            incomplete |= (len(keys) != len(set(keys))
                           or status == "completed" and len(keys) != quantity
                           or status != "completed" and bool(keys)
                           or expected_cost is not None and cost > expected_cost)
            if instructions:
                keys = [_credential(key + "\n\nInstructions: " + instructions) for key in keys]
            return SupplierOrderResult(reference, "partial" if incomplete else status,
                                       tuple(keys), balance, cost, product_id)
        except SupplierError as exc:
            exc.order_id = reference
            raise
