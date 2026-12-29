"""Bounded, secret-safe adapters for explicitly supported API integrations.

This layer never retries a purchase. A network or malformed purchase response
is ambiguous: the supplier may already have charged its wallet. Callers must
retain the local purchase fence and reconcile, not issue another POST.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Self
from urllib.parse import quote

import httpx

from utils.supplier_log_safety import install_supplier_log_filters
from utils.supplier_registry import (
    AUTH_HEADERS,
    EXCLUSIVE_KEY_PREFIXES,
    PARTNER_ADAPTER_KINDS,
    PROVIDER_BASE_URLS,
)

install_supplier_log_filters()

MAX_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_CATALOG_PRODUCTS = 1000
MAX_QUANTITY = 2**31 - 1
_MAX_MONEY = Decimal(1000000000000)
_COMPLETED = {"completed", "delivered", "success", "successful"}
_PENDING = {"pending", "queued", "processing", "created"}
_FAILED = {"failed", "cancelled", "canceled", "refunded"}
_NO_CHARGE_ERRORS = {
    "invalid_api_key", "revoked_api_key", "insufficient_balance",
    "insufficient_stock", "product_unavailable",
}
_KNOWN_ERRORS = _NO_CHARGE_ERRORS | {"order_failed", "rate_limit", "rate_limit_exceeded"}
_ERROR_MESSAGES = {
    "invalid_api_key": "The supplier API key is invalid.",
    "revoked_api_key": "The supplier API key was revoked.",
    "insufficient_balance": "The supplier wallet has insufficient balance.",
    "insufficient_stock": "The supplier has insufficient available stock.",
    "product_unavailable": "The supplier product is unavailable.",
    "order_failed": "The supplier reported an order failure; charge status needs verification.",
    "rate_limit": "The supplier API request limit was reached.",
    "rate_limit_exceeded": "The supplier API request limit was reached.",
}


class SupplierError(Exception):
    """Only fixed safe text and normalized codes are exposed to UI/log callers."""

    def __init__(
        self, code: str, safe_message: str | None = None, *,
        definitive: bool = False, retryable: bool = False, order_id: str | None = None,
        retry_after_seconds: int | None = None,
    ) -> None:
        self.code = code
        self.safe_message = safe_message or "The supplier request could not be verified."
        self.definitive = definitive
        self.retryable = retryable
        self.order_id = order_id
        self.retry_after_seconds = retry_after_seconds
        super().__init__(self.safe_message)


def validate_supplier_key_integration(provider_kind: str, api_key: str) -> None:
    """Reject exclusive documented key families before any wrong-host use."""
    for prefix, expected in EXCLUSIVE_KEY_PREFIXES.items():
        if api_key.startswith(prefix) and provider_kind != expected:
            raise SupplierError(
                "supplier_key_integration_mismatch",
                "This key belongs to another supported API integration. No request was sent.",
                definitive=True,
            )


@dataclass(frozen=True, slots=True)
class SupplierProduct:
    product_id: str
    name: str
    price: Decimal
    stock: int
    status: str
    metadata: dict = field(default_factory=dict, repr=False)


@dataclass(frozen=True, slots=True)
class SupplierOrderResult:
    order_id: str | None
    status: str
    keys: tuple[str, ...] = field(repr=False)
    balance_after: Decimal | None
    total_cost: Decimal | None
    product_id: str | None = field(default=None, repr=False)


def _invalid_response(*, order_id: str | None = None) -> SupplierError:
    return SupplierError(
        "invalid_supplier_response", "The supplier response did not match its documented format.",
        order_id=order_id,
    )


def _identifier(value: object, *, input_value: bool = False) -> str:
    if (not isinstance(value, str) or not value or value != value.strip()
            or len(value) > 160 or value in {".", ".."}
            or any(ord(char) < 32 or ord(char) == 127 for char in value)):
        if input_value:
            raise SupplierError("invalid_input", "A valid supplier product/order ID is required.", definitive=True)
        raise _invalid_response()
    return value


def _integer(value: object, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= MAX_QUANTITY:
        raise _invalid_response()
    return value


def _money(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise _invalid_response()
    if len(str(value)) > 80:
        raise _invalid_response()
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise _invalid_response() from None
    if not amount.is_finite() or amount < 0 or amount > _MAX_MONEY:
        raise _invalid_response()
    return amount


def _status(value: object) -> str:
    if not isinstance(value, str):
        raise _invalid_response()
    normalized = value.strip().lower()
    if normalized in _COMPLETED:
        return "completed"
    if normalized in _PENDING:
        return "processing"
    if normalized in _FAILED:
        return "failed"
    raise _invalid_response()


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON field")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> None:
    raise ValueError("Non-finite JSON number")


class SupplierClient:
    """Async API client; its repr never includes authentication or delivery data."""

    supports_order_lookup = True

    def __init__(
        self, profile: dict, api_key: str, *, http_client: httpx.AsyncClient | None = None,
        before_request: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        kind = profile.get("provider_kind")
        if kind not in PROVIDER_BASE_URLS:
            raise SupplierError("unsupported_provider", "This supplier integration is not supported.", definitive=True)
        self.provider_kind = kind
        self.base_url = PROVIDER_BASE_URLS[kind]
        if self.base_url is None:
            raise SupplierError("supplier_secure_endpoint_required", "This supplier needs a verified HTTPS API address. No credential was sent.", definitive=True)
        supplied_url = profile.get("base_url")
        # Secrets must not be redirected to admin-supplied arbitrary hosts.
        if supplied_url is not None and (
            not isinstance(supplied_url, str) or supplied_url.rstrip("/") != self.base_url
        ):
            raise SupplierError("invalid_provider_url", "Use the supported supplier API address.", definitive=True)
        if (not isinstance(api_key, str) or not api_key or len(api_key) > 4096
                or any(ord(char) < 33 or ord(char) > 126 for char in api_key)):
            raise SupplierError("invalid_api_key", _ERROR_MESSAGES["invalid_api_key"], definitive=True)
        validate_supplier_key_integration(kind, api_key)
        self.supports_order_lookup = kind != "canboso"
        self._expected_currency = str(profile.get("currency") or ("USDT" if kind in {"stocklara", "cupponhub"} else "USD")).upper()
        self._canboso_key = api_key if kind == "canboso" else None
        self._canboso_products: dict[str, SupplierProduct] = {}
        self._prmaster_contract = "unknown"
        self._auth = ({"Authorization": f"Bearer {api_key}"} if kind == "prmaster"
                      else {"X-API-Key": api_key} if kind == "excalibur" else {})
        self._partner_adapter = None
        if kind in PARTNER_ADAPTER_KINDS:
            from utils.supplier_adapters_b import PartnerSupplierAdapter
            self._partner_adapter = PartnerSupplierAdapter(self)
        elif kind == "ggsoma":
            from utils.supplier_adapter_ggsoma import GgsomaSupplierAdapter
            self._partner_adapter = GgsomaSupplierAdapter(self)
        elif kind == "stocklara":
            from utils.supplier_adapter_stocklara import StockLaraCatalogAdapter
            self._partner_adapter = StockLaraCatalogAdapter(self)
        elif kind == "cupponhub":
            from utils.supplier_adapter_cupponhub import CupponHubSupplierAdapter
            self._partner_adapter = CupponHubSupplierAdapter(self)
        elif kind == "khommo":
            from utils.supplier_adapters_pending import PendingSupplierAdapter
            self._partner_adapter = PendingSupplierAdapter(self)
        if self._partner_adapter is not None:
            header = AUTH_HEADERS.get(kind)
            self._auth = {header: api_key} if header else {"Authorization": f"Bearer {api_key}"}
            self.supports_order_lookup = getattr(self._partner_adapter, "supports_order_lookup", True)
        self._before_request = before_request
        self._owns_http_client = http_client is None
        self._request_deadline = 30.0 if kind == "stocklara" else 20.0
        self._timeout = httpx.Timeout(self._request_deadline, connect=5.0)
        self._http = http_client or httpx.AsyncClient(
            timeout=self._timeout, follow_redirects=False, verify=True, trust_env=False,
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=2),
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_exc) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_http_client:
            await self._http.aclose()

    async def _request(
        self, method: str, path: str, *, body: dict | None = None,
        params: dict | None = None, headers: dict | None = None,
    ):
        if self.provider_kind == "stocklara" and (method != "GET" or path not in {"/products", "/balance"}):
            raise SupplierError(
                "supplier_contract_required",
                "Stock Lara permits only read-only catalog and balance checks. No purchase or order-history request was sent.",
                definitive=True,
            )
        if self.provider_kind == "canboso":
            # The published buyer contract uses a query key for catalog/balance
            # and a JSON key for purchases. Never redirect or log either.
            if method == "GET":
                params = {**(params or {}), "key": self._canboso_key}
            else:
                body = {**(body or {}), "key": self._canboso_key}
        if self._before_request is not None:
            await self._before_request()
        try:
            async with asyncio.timeout(self._request_deadline), self._http.stream(
                method, self.base_url + path, headers={**self._auth, **(headers or {})}, json=body,
                params=params, timeout=self._timeout, follow_redirects=False,
            ) as response:
                if 300 <= response.status_code < 400:
                    raise SupplierError("supplier_redirect", "The supplier returned an unexpected redirect.")
                content_length = response.headers.get("content-length")
                if content_length and content_length.isdigit() and int(content_length) > MAX_RESPONSE_BYTES:
                    raise SupplierError("supplier_response_too_large", "The supplier response exceeded the safe size limit.")
                raw = bytearray()
                async for chunk in response.aiter_bytes(chunk_size=65536):
                    raw.extend(chunk)
                    if len(raw) > MAX_RESPONSE_BYTES:
                        raise SupplierError("supplier_response_too_large", "The supplier response exceeded the safe size limit.")
                try:
                    data = json.loads(
                        raw.decode("utf-8"), parse_float=Decimal,
                        parse_constant=_reject_json_constant, object_pairs_hook=_unique_json_object,
                    )
                except (ValueError, UnicodeDecodeError, RecursionError):
                    if response.status_code == 429:
                        raise SupplierError(
                            "rate_limit", _ERROR_MESSAGES["rate_limit"], retryable=method == "GET",
                            retry_after_seconds=self._retry_after(response.headers.get("retry-after")),
                        ) from None
                    if response.status_code in {401, 403}:
                        # An opaque POST response is not documented no-charge
                        # proof, even when its HTTP status looks like auth.
                        raise SupplierError("invalid_api_key", _ERROR_MESSAGES["invalid_api_key"],
                                            definitive=method == "GET") from None
                    raise _invalid_response() from None
                try:
                    if self._partner_adapter is not None:
                        self._partner_adapter.check_response_error(data, response.status_code, method)
                    elif self.provider_kind == "canboso":
                        self._check_canboso_error(data, response.status_code, method)
                    elif self.provider_kind == "prmaster":
                        from utils.prmaster_contract import (
                            prmaster_check_response_error,
                        )
                        if not prmaster_check_response_error(data, response.status_code, method):
                            self._check_response_error(data, response.status_code, method)
                    else:
                        self._check_response_error(data, response.status_code, method)
                except SupplierError as exc:
                    if (self.provider_kind == "prmaster" and method == "POST" and exc.order_id is None
                            and isinstance(data, dict) and "ok" in data and isinstance(data.get("order"), dict)):
                        try:
                            exc.order_id = _identifier(data["order"].get("order_id"))
                        except SupplierError:
                            pass
                    if exc.code in {"rate_limit", "rate_limit_exceeded"}:
                        delays = [delay for delay in (
                            exc.retry_after_seconds,
                            self._retry_after(response.headers.get("retry-after")),
                        ) if type(delay) is int and 1 <= delay <= 86400]
                        exc.retry_after_seconds = max(delays, default=None)
                    raise
                return data
        except (httpx.HTTPError, TimeoutError):
            raise SupplierError(
                "supplier_network_error", "The supplier request could not be confirmed due to a connection error.",
                retryable=method == "GET",
            ) from None

    @staticmethod
    def _retry_after(value: object) -> int | None:
        if isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 8:
            seconds = int(value)
            if 1 <= seconds <= 86400:
                return seconds
        return None

    @staticmethod
    def _check_canboso_error(data: object, http_status: int, method: str) -> None:
        order_id = None
        if isinstance(data, dict) and isinstance(data.get("order"), dict):
            value = data["order"].get("orderCode")
            if value is not None:
                order_id = _identifier(value)
        if isinstance(data, dict) and "success" in data and not isinstance(data["success"], bool):
            raise _invalid_response(order_id=order_id)
        if 200 <= http_status < 300 and isinstance(data, dict) and data.get("success") is True:
            if data.get("error") or data.get("code"):
                raise _invalid_response(order_id=order_id)
            return
        # Canboso uses localized messages, not documented no-charge error codes.
        # A POST error, including an auth-looking HTTP status, is never refund
        # proof or permission to send another purchase request.
        if http_status in {401, 403}:
            raise SupplierError("invalid_api_key", _ERROR_MESSAGES["invalid_api_key"],
                                definitive=method == "GET", order_id=order_id)
        if http_status == 429:
            raise SupplierError("rate_limit", _ERROR_MESSAGES["rate_limit"],
                                retryable=method == "GET", order_id=order_id)
        if not 200 <= http_status < 300:
            raise SupplierError("supplier_http_error", "The supplier returned an unsuccessful response.",
                                retryable=method == "GET" and http_status >= 500, order_id=order_id)
        if isinstance(data, dict) and data.get("success") is False:
            raise SupplierError("supplier_rejected", "The supplier rejected the request; charge status needs verification.",
                                order_id=order_id)
        raise _invalid_response(order_id=order_id)

    def _canboso_currency(self, currency: object) -> None:
        if not isinstance(currency, str) or currency not in {"USD", "VND"}:
            raise _invalid_response()
        if currency == "VND":
            raise SupplierError("unsupported_supplier_currency", "This Canboso wallet uses VND. VND to INR cost conversion is not supported; no currency was guessed.")
        if currency != self._expected_currency:
            raise SupplierError("supplier_currency_mismatch", "The supplier wallet currency does not match this profile's cost currency.")

    def _observe_prmaster_contract(self, contract: str) -> None:
        if self._prmaster_contract not in {"unknown", contract}:
            error = SupplierError("invalid_supplier_response", "The supplier returned conflicting current and legacy API contracts.")
            error.diagnostic_code = "prmaster_envelope_success_conflict"
            raise error
        self._prmaster_contract = contract

    @staticmethod
    def _check_response_error(data: object, http_status: int, method: str) -> None:
        code = None
        order_id = None
        if isinstance(data, dict):
            if method == "POST" and data.get("order_id") is not None:
                order_id = _identifier(data["order_id"])
            raw_error = data.get("error")
            if isinstance(raw_error, str):
                candidate = re.sub(r"[ -]+", "_", raw_error.strip().lower())
                if candidate in _KNOWN_ERRORS:
                    code = candidate
                elif raw_error:
                    code = "supplier_rejected"
            elif raw_error:
                code = "supplier_rejected"
            if "success" in data and not isinstance(data["success"], bool):
                raise _invalid_response(order_id=order_id)
            if data.get("success") is False and code is None:
                code = "supplier_rejected"
            if code and (
                data.get("success") is True or data.get("keys") or data.get("products")
                or (method == "POST" and any(field in data for field in (
                    "order_id", "total_cost", "amount", "balance_after", "new_balance", "order")))
            ):
                # Conflicting failure/success evidence must never become an
                # automatic no-charge/refund decision.
                raise _invalid_response(order_id=order_id)
            if (method == "POST" and not 200 <= http_status < 300 and any(
                    field in data for field in ("order_id", "total_cost", "amount", "balance_after", "new_balance", "order",
                                               "keys", "products"))):
                raise _invalid_response(order_id=order_id)
        if code is not None:
            raise SupplierError(
                code, _ERROR_MESSAGES.get(code, "The supplier rejected the request; charge status needs verification."),
                definitive=code in _NO_CHARGE_ERRORS and http_status < 500,
                retryable=method == "GET" and (
                    code in {"rate_limit", "rate_limit_exceeded"} or http_status >= 500
                ), order_id=order_id,
            )
        if http_status in {401, 403}:
            raise SupplierError("invalid_api_key", _ERROR_MESSAGES["invalid_api_key"], definitive=method == "GET")
        if http_status == 429:
            raise SupplierError("rate_limit", _ERROR_MESSAGES["rate_limit"], retryable=method == "GET")
        if not 200 <= http_status < 300:
            raise SupplierError(
                "supplier_http_error", "The supplier returned an unsuccessful response; charge status needs verification.",
                retryable=method == "GET" and http_status >= 500,
            )

    async def balance(self) -> Decimal:
        if self._partner_adapter is not None:
            return await self._partner_adapter.balance()
        data = await self._request("GET", "/balance" if self.provider_kind == "canboso" else "/me")
        if not isinstance(data, dict):
            raise _invalid_response()
        if self.provider_kind == "canboso":
            self._canboso_currency(data.get("walletCurrency"))
            return _money(data.get("balance"))
        if self.provider_kind == "prmaster" and "ok" in data:
            from utils.prmaster_contract import prmaster_parse_balance
            amount = prmaster_parse_balance(data, self._expected_currency)
            self._observe_prmaster_contract("current")
            return amount
        names = ("balance", "balance_usd") if self.provider_kind == "prmaster" else ("wallet_balance",)
        present = [name for name in names if name in data]
        if len(present) != 1:
            raise _invalid_response()
        amount = _money(data[present[0]])
        if self.provider_kind == "prmaster":
            self._observe_prmaster_contract("legacy")
        return amount

    async def products(self) -> tuple[SupplierProduct, ...]:
        if self._partner_adapter is not None:
            return await self._partner_adapter.products()
        if self.provider_kind == "canboso":
            self._canboso_products = {}
        data = await self._request("GET", "/products")
        if self.provider_kind == "canboso":
            return self._canboso_catalog(data)
        if self.provider_kind == "prmaster" and isinstance(data, dict) and "ok" in data:
            from utils.prmaster_contract import prmaster_parse_products
            products = prmaster_parse_products(data, self._expected_currency)
            self._observe_prmaster_contract("current")
            return products
        if self.provider_kind == "prmaster":
            items = data.get("products") if isinstance(data, dict) else data
        else:
            items = data.get("services") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise _invalid_response()
        if len(items) > MAX_CATALOG_PRODUCTS:
            raise SupplierError("supplier_catalog_too_large", "The supplier catalog exceeds the supported safe limit; nothing was imported.")
        results = []
        identifiers = set()
        for item in items:
            if not isinstance(item, dict):
                raise _invalid_response()
            product_id = _identifier(item.get("product_id" if self.provider_kind == "prmaster" else "service_id"))
            if product_id in identifiers:
                raise _invalid_response()
            identifiers.add(product_id)
            name = item.get("name")
            if not isinstance(name, str) or not name.strip() or len(name) > 512:
                raise _invalid_response()
            stock = _integer(item.get("stock"))
            price = _money(item.get("price_usd" if self.provider_kind == "prmaster" else "price"))
            status = item.get("status", "available" if stock else "out_of_stock")
            if not isinstance(status, str) or not status.strip() or len(status) > 80:
                raise _invalid_response()
            from utils.supplier_metadata import source_metadata
            results.append(SupplierProduct(product_id, name.strip(), price, stock, status.strip().lower(),
                                           source_metadata(item)))
        if self.provider_kind == "prmaster":
            self._observe_prmaster_contract("legacy")
        return tuple(results)

    def _canboso_catalog(self, data: object) -> tuple[SupplierProduct, ...]:
        if not isinstance(data, dict):
            raise _invalid_response()
        self._canboso_currency(data.get("walletCurrency"))
        items = data.get("products")
        if not isinstance(items, list):
            raise _invalid_response()
        if len(items) > MAX_CATALOG_PRODUCTS:
            raise SupplierError("supplier_catalog_too_large", "The supplier catalog exceeds the supported safe limit; nothing was imported.")
        results = []
        identifiers = set()
        for item in items:
            if not isinstance(item, dict):
                raise _invalid_response()
            product_id = _identifier(item.get("productId"))
            if product_id in identifiers:
                raise _invalid_response()
            identifiers.add(product_id)
            name = item.get("name")
            if not isinstance(name, str) or not name.strip() or len(name) > 512:
                raise _invalid_response()
            price = item.get("price")
            availability = item.get("availability")
            if not isinstance(price, dict) or not isinstance(availability, dict):
                raise _invalid_response()
            self._canboso_currency(price.get("currency"))
            amount = _money(price.get("amount"))
            available = availability.get("available")
            if available is None:
                stock, status = 0, "unsupported_unknown_stock"
            else:
                if isinstance(available, bool) or not isinstance(available, (int, float, Decimal)):
                    raise _invalid_response()
                number = _money(available)
                if number != number.to_integral_value() or number > MAX_QUANTITY:
                    raise _invalid_response()
                stock = int(number)
                status = "available" if stock else "out_of_stock"
            product_type = item.get("productType")
            requirements = item.get("purchaseRequirements")
            if requirements is not None and not isinstance(requirements, dict):
                raise _invalid_response()
            from utils.supplier_metadata import source_metadata
            metadata = source_metadata(item)
            if product_type != "account" or product_id == "slot_chatgpt_business" or requirements:
                stock, status = 0, "unsupported_purchase_requirements"
                metadata["required_info"] = "This product requires a supplier-specific customer-input flow that is not supported for automatic purchase."
            elif status == "unsupported_unknown_stock":
                metadata["required_info"] = "The supplier did not provide a finite available stock count. Automatic purchase is blocked."
            results.append(SupplierProduct(product_id, name.strip(), amount, stock, status, metadata))
        self._canboso_products = {product.product_id: product for product in results}
        return tuple(results)

    def _canboso_order(self, data: object, product_id: str, quantity: int) -> SupplierOrderResult:
        if not isinstance(data, dict) or data.get("success") is not True or not isinstance(data.get("order"), dict):
            raise _invalid_response()
        order = data["order"]
        order_id = _identifier(order.get("orderCode"))
        try:
            if _identifier(order.get("productId")) != product_id or order.get("productType") != "account":
                raise _invalid_response()
            if _integer(order.get("quantity"), minimum=1) != quantity:
                raise _invalid_response()
            bonus = _integer(order.get("bonusQuantity"))
            final = _integer(order.get("finalQuantity"), minimum=1)
            if final != quantity + bonus:
                raise _invalid_response()
            status = "processing" if order.get("status") == "paid" else _status(order.get("status"))
            payment = data.get("payment")
            if not isinstance(payment, dict):
                raise _invalid_response()
            self._canboso_currency(payment.get("currency"))
            cost, balance = _money(payment.get("amount")), _money(payment.get("balance"))
            delivery = data.get("delivery", {})
            if not isinstance(delivery, dict):
                raise _invalid_response()
            accounts = delivery.get("accounts", [])
            if not isinstance(accounts, list) or len(accounts) > MAX_CATALOG_PRODUCTS:
                raise _invalid_response()
            keys = []
            for account in accounts:
                if not isinstance(account, dict):
                    raise _invalid_response()
                fields = []
                for field_name, label, required in (
                    ("user", "Username", True), ("password", "Password", True),
                    ("verifyEmail", "Recovery Email", False), ("expiryText", "Expiry", False),
                    ("otherInfo", "Other Info", False),
                ):
                    value = account.get(field_name)
                    if value is None and not required:
                        continue
                    if (not isinstance(value, str) or (required and not value.strip())
                            or len(value) > 16000 or "\x00" in value):
                        raise _invalid_response()
                    if value:
                        fields.append(f"{label}: {value}")
                key = "\n".join(fields)
                if len(key) > 65536 or key in keys:
                    raise _invalid_response()
                keys.append(key)
            if status == "completed" and (len(keys) != quantity or final != quantity):
                status = "partial"
            return SupplierOrderResult(order_id, status, tuple(keys), balance, cost, product_id)
        except SupplierError as exc:
            exc.order_id = order_id
            raise

    def _parse_order(
        self, data: object, *, quantity: int | None = None,
        expected_order_id: str | None = None, expected_product_id: str | None = None,
        purchase: bool = False,
    ) -> SupplierOrderResult:
        if self.provider_kind == "prmaster" and isinstance(data, dict) and "ok" in data:
            from utils.prmaster_contract import prmaster_parse_order
            return prmaster_parse_order(data, quantity=quantity, expected_order_id=expected_order_id,
                                        expected_product_id=expected_product_id, purchase=purchase)
        if not isinstance(data, dict):
            raise _invalid_response()
        order_id = _identifier(data.get("order_id"))
        try:
            if expected_order_id is not None and order_id != expected_order_id:
                raise _invalid_response()
            if "quantity" in data:
                returned_quantity = _integer(data["quantity"], minimum=1)
                if quantity is not None and returned_quantity != quantity:
                    raise _invalid_response()
                quantity = returned_quantity
            if quantity is None:
                raise _invalid_response()
            id_field = "product_id" if self.provider_kind == "prmaster" else "service_id"
            product_id = _identifier(data[id_field]) if id_field in data else None
            if expected_product_id is not None and product_id is not None and product_id != expected_product_id:
                raise _invalid_response()
            if self.provider_kind == "excalibur" and purchase:
                if data.get("success") is not True:
                    raise _invalid_response()
                status = _status(data.get("status", "success"))
                key_field = "products"
            else:
                status = _status(data.get("status"))
                key_field = "keys" if self.provider_kind == "prmaster" else "delivered_products"
            raw_keys = data.get(key_field, [] if status != "completed" else None)
            if not isinstance(raw_keys, list):
                raise _invalid_response()
            if any(not isinstance(key, str) or not key.strip() or len(key) > 65536 or "\x00" in key for key in raw_keys):
                raise _invalid_response()
            keys = tuple(raw_keys)
            if len(keys) != len(set(keys)):
                raise _invalid_response()
            balance_field = "balance_after" if self.provider_kind == "prmaster" else "new_balance"
            balance = _money(data[balance_field]) if balance_field in data else None
            cost_field = "total_cost" if "total_cost" in data else "amount"
            cost = _money(data[cost_field]) if cost_field in data else None
            if purchase and self.provider_kind == "excalibur" and (balance is None or cost is None):
                raise _invalid_response()
            if purchase and self.provider_kind == "prmaster" and balance is None:
                raise _invalid_response()
            if status == "completed" and len(keys) != quantity:
                status = "partial"
            return SupplierOrderResult(order_id, status, keys, balance, cost, product_id)
        except SupplierError as exc:
            exc.order_id = order_id
            raise

    async def purchase(self, product_id: str, quantity: int, *, idempotency_key: str | None = None) -> SupplierOrderResult:
        product_id = _identifier(product_id, input_value=True)
        if isinstance(quantity, bool) or not isinstance(quantity, int) or not 1 <= quantity <= MAX_QUANTITY:
            raise SupplierError("invalid_quantity", "Send a positive whole-number quantity.", definitive=True)
        if self._partner_adapter is not None:
            return await self._partner_adapter.purchase(product_id, quantity, idempotency_key=idempotency_key)
        if self.provider_kind == "canboso":
            if not isinstance(idempotency_key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{8,128}", idempotency_key):
                raise SupplierError("invalid_idempotency_key", "A persisted valid purchase idempotency key is required.", definitive=True)
            product = self._canboso_products.get(product_id)
            if not product or product.status != "available":
                raise SupplierError("product_unavailable", "Refresh a supported account product before purchasing.", definitive=True)
            if product.stock < quantity:
                raise SupplierError("insufficient_stock", _ERROR_MESSAGES["insufficient_stock"], definitive=True)
            data = await self._request("POST", "/purchase", body={"product_id": product_id, "quantity": quantity},
                                       headers={"Idempotency-Key": idempotency_key})
            return self._canboso_order(data, product_id, quantity)
        if self.provider_kind == "prmaster" and (self._prmaster_contract != "legacy" or idempotency_key is not None):
            from utils.prmaster_contract import prmaster_purchase_body
            if self._expected_currency != "USD":
                error = SupplierError("supplier_currency_mismatch", "PRMaster's documented purchase contract requires a USD cost profile.",
                                      definitive=True)
                error.diagnostic_code = "prmaster_profile_currency_mismatch"
                raise error
            body = prmaster_purchase_body(product_id, quantity, idempotency_key)
            data = await self._request("POST", "/orders", body=body)
            return self._parse_order(data, quantity=quantity, expected_product_id=product_id, purchase=True)
        path = "/orders" if self.provider_kind == "prmaster" else "/order"
        product_field = "product_id" if self.provider_kind == "prmaster" else "service_id"
        data = await self._request("POST", path, body={product_field: product_id, "quantity": quantity})
        return self._parse_order(data, quantity=quantity, expected_product_id=product_id, purchase=True)

    async def get_order(self, order_id: str, *, idempotency_key: str | None = None) -> SupplierOrderResult:
        order_id = _identifier(order_id, input_value=True)
        if self._partner_adapter is not None:
            if idempotency_key is not None:
                return await self._partner_adapter.get_order(order_id, idempotency_key=idempotency_key)
            return await self._partner_adapter.get_order(order_id)
        if self.provider_kind == "canboso":
            # The documented history response has status/payment metadata only,
            # never delivered credentials; it cannot recover customer delivery.
            raise SupplierError("order_lookup_unavailable", "Canboso order history does not return delivery credentials. Manual supplier verification is required.")
        if self.provider_kind == "excalibur":
            data = await self._request("GET", "/order/" + quote(order_id, safe=""))
            if not isinstance(data, dict) or data.get("success") is not True or not isinstance(data.get("order"), dict):
                raise _invalid_response()
            return self._parse_order(data["order"], expected_order_id=order_id)
        if self._prmaster_contract == "unknown":
            # Reconciliation uses a fresh client after restart. Discover the
            # documented contract from the small read-only account response,
            # not by guessing from a failed order lookup. A failed probe leaves
            # the contract unknown and must never fall back or replay a POST.
            await self.balance()
        if self._prmaster_contract != "legacy":
            data = await self._request("GET", "/orders/" + quote(order_id, safe=""))
            return self._parse_order(data, expected_order_id=order_id)
        data = await self._request("GET", "/orders", params={"limit": 20})
        orders = data.get("orders") if isinstance(data, dict) else data
        if not isinstance(orders, list) or len(orders) > 20:
            raise _invalid_response()
        matches = [item for item in orders if isinstance(item, dict) and item.get("order_id") == order_id]
        if len(matches) == 1:
            return self._parse_order(matches[0], expected_order_id=order_id)
        if len(matches) > 1:
            raise _invalid_response()
        raise SupplierError(
            "order_lookup_unavailable", "This order was not present in the supplier's recent history; manual verification is required.",
        )
