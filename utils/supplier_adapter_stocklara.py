"""Observed Stock Lara read-only catalog contract; never purchase or replay.

Authenticated GETs expose no currency field. USDT is the owner's declared
setup unit, not an automatically verified billing/purchase contract. Every
product remains catalog-only, including products with positive stock.
"""
from __future__ import annotations

from decimal import Decimal


class StockLaraCatalogAdapter:
    supports_order_lookup = False
    supports_purchase = False

    def __init__(self, client) -> None:
        self._client = client

    @staticmethod
    def check_response_error(data, http_status, method) -> None:
        from utils.supplier_clients import SupplierError, _invalid_response

        # Only read operations have an observed contract. Even private callers
        # must not mistake this parser for purchase/no-charge evidence.
        if method != "GET":
            StockLaraCatalogAdapter._purchase_unavailable()
        if http_status in {401, 403}:
            raise SupplierError("invalid_api_key", "The supplier API key is invalid.", definitive=True)
        if http_status == 429:
            raise SupplierError("rate_limit", "The supplier API request limit was reached.", retryable=True)
        if not 200 <= http_status < 300:
            raise SupplierError("supplier_http_error", "The supplier returned an unsuccessful response.",
                                retryable=http_status >= 500)
        if not isinstance(data, dict) or type(data.get("success")) is not bool:
            raise _invalid_response()
        if data["success"] is False:
            raise SupplierError("supplier_rejected", "The supplier rejected this read-only request.")
        if data.get("error") or data.get("error_code"):
            raise _invalid_response()

    def _currency(self, data=None) -> None:
        from utils.supplier_clients import SupplierError, _invalid_response

        if self._client._expected_currency != "USDT":
            raise SupplierError(
                "supplier_currency_mismatch",
                "Stock Lara uses the owner-declared USDT setup unit. Correct its currency and set a fresh INR funding rate.",
                definitive=True,
            )
        # Do not ignore contradictory currency evidence if the API adds it.
        for field in ("currency", "cost_currency", "price_currency", "wallet_currency"):
            if isinstance(data, dict) and field in data:
                value = data[field]
                if not isinstance(value, str) or not value:
                    raise _invalid_response()
                if value != "USDT":
                    raise SupplierError("supplier_currency_mismatch",
                                        "The supplier response currency needs owner review.", definitive=True)

    async def balance(self) -> Decimal:
        self._currency()
        data = await self._client._request("GET", "/balance")
        return self.parse_balance(data)

    def parse_balance(self, data) -> Decimal:
        from utils.supplier_clients import _money

        self.check_response_error(data, 200, "GET")
        self._currency(data)
        return _money(data.get("balance"))

    async def products(self):
        self._currency()
        data = await self._client._request("GET", "/products")
        return self.parse_products(data)

    def parse_products(self, data):
        from utils.supplier_clients import (
            MAX_CATALOG_PRODUCTS, SupplierError, SupplierProduct,
            _identifier, _integer, _invalid_response, _money,
        )

        self.check_response_error(data, 200, "GET")
        self._currency(data)
        items = data.get("products")
        if not isinstance(items, list):
            raise _invalid_response()
        if len(items) > MAX_CATALOG_PRODUCTS:
            raise SupplierError("supplier_catalog_too_large", "The supplier catalog exceeds the supported safe limit; nothing was imported.")
        products, seen = [], set()
        for item in items:
            if not isinstance(item, dict):
                raise _invalid_response()
            self._currency(item)
            product_id = _identifier(item.get("id"))
            if product_id in seen:
                raise _invalid_response()
            seen.add(product_id)
            name, description = item.get("name_en"), item.get("desc_en")
            if (not isinstance(name, str) or not name.strip() or len(name) > 512
                    or not isinstance(description, str) or len(description) > 16000
                    or "\x00" in name or "\x00" in description):
                raise _invalid_response()
            price = _money(item.get("store_price"))
            if any(type(item.get(flag)) is not bool for flag in ("is_manual", "price_locked")):
                raise _invalid_response()
            raw_stock = item.get("stock")
            unknown_stock = (item["is_manual"] and isinstance(raw_stock, str)
                             and 0 < len(raw_stock) <= 80)
            # Observed manual products use a textual stock label. That is not
            # evidence of any finite quantity and must not become unlimited.
            stock = 0 if unknown_stock else _integer(raw_stock)
            custom_price = item.get("your_price")
            if custom_price is not None:
                _money(custom_price)
            tiers = item.get("discount_tiers", [])
            if not isinstance(tiers, list) or len(tiers) > 100:
                raise _invalid_response()
            quantities = set()
            for tier in tiers:
                if not isinstance(tier, dict):
                    raise _invalid_response()
                minimum = _integer(tier.get("min_qty"), minimum=1)
                if minimum in quantities:
                    raise _invalid_response()
                quantities.add(minimum)
                _money(tier.get("price"))
            notes = ["Read-only catalog. Price is a store-price reference, not a verified purchase quote. Automatic sale is disabled."]
            if item["is_manual"]:
                notes.append("Manual fulfillment needs review.")
            if unknown_stock:
                notes.append("No finite stock quantity was verified.")
            if tiers or item["price_locked"] or custom_price is not None or price == 0:
                notes.append("Special, tiered or zero-price terms need verification.")
            if len(description) > 3000:
                notes.append("Long source description preserved; shorten customer details before publishing.")
            # Keep source English prose, not premium-emoji HTML or arbitrary
            # upstream fields. Long descriptions stay private and fail the
            # existing customer-metadata publishing limit rather than being
            # silently truncated or assigned invented warranty/duration terms.
            metadata = {"description": description.strip(), "required_info": " ".join(notes)}
            products.append(SupplierProduct(product_id, name.strip(), price, stock,
                                            "catalog_only", metadata))
        return tuple(products)

    @staticmethod
    def _purchase_unavailable():
        from utils.supplier_clients import SupplierError

        raise SupplierError(
            "supplier_contract_required",
            "Stock Lara supports read-only catalog and balance checks. Purchase and recovery contracts still need verification; no purchase was sent.",
            definitive=True,
        )

    async def purchase(self, product_id, quantity, *, idempotency_key=None):
        self._purchase_unavailable()

    async def get_order(self, order_id, *, idempotency_key=None):
        self._purchase_unavailable()
