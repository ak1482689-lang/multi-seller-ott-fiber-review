"""No-network placeholders for supplier contracts requiring owner review.

Keeping an encrypted, disabled profile is independent of eligibility to send
requests. These adapters deliberately cannot authenticate, quote, or purchase.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, NoReturn

if TYPE_CHECKING:
    from decimal import Decimal

    from utils.supplier_clients import SupplierOrderResult, SupplierProduct

PENDING_ADAPTER_KINDS = frozenset({"khommo", "somadeth", "zetocnik"})
_CONTRACT_MESSAGE = "This supplier API contract is incomplete. No request was sent."


def _contract_required() -> NoReturn:
    # Lazy import permits SupplierClient to select this adapter during setup.
    from utils.supplier_clients import SupplierError

    raise SupplierError("supplier_contract_required", _CONTRACT_MESSAGE,
                        definitive=True, retryable=False)


class PendingSupplierAdapter:
    """Construction is harmless; every operation fails before any HTTP call."""

    supports_order_lookup = False
    supports_purchase = False

    def __init__(self, client) -> None:
        self._client = client

    @staticmethod
    def check_response_error(data, http_status, method) -> None:
        _contract_required()

    async def balance(self) -> Decimal:
        _contract_required()

    async def products(self) -> tuple[SupplierProduct, ...]:
        _contract_required()

    async def purchase(self, product_id: str, quantity: int, *,
                       idempotency_key: str | None = None) -> SupplierOrderResult:
        _contract_required()

    async def get_order(self, order_id: str) -> SupplierOrderResult:
        _contract_required()
