"""
utils/binance_api.py — minimal signed Binance REST client.

Only calls read-only wallet/Pay endpoints plus the public spot-price ticker. The configured
BINANCE_API_KEY/BINANCE_API_SECRET should be created with "Enable Reading"
permission ONLY — no trading, no withdrawals. Never log the secret; never
echo full request params (they contain the signature).
"""
import hashlib
import hmac
import logging
import time
import asyncio
import math
from urllib.parse import urlencode

import httpx

from config import BINANCE_API_BASE, BINANCE_API_KEY, BINANCE_API_SECRET

logger = logging.getLogger(__name__)


class BinanceAPIError(Exception):
    pass


class BinanceLocationRestricted(BinanceAPIError):
    """A real HTTP 451, or a cached rejection while that endpoint cools down."""

    def __init__(self, retry_after: float, *, cached: bool = False):
        self.retry_after = max(0, math.ceil(retry_after))
        self.cached = cached
        super().__init__(
            "Binance API error (451): endpoint access is restricted by Binance. "
            f"Verification is unavailable; retry in {self.retry_after} seconds. "
            "Check account/location eligibility with Binance support."
        )


ACCESS_RETRY_SECONDS = 15 * 60
PAY_HISTORY_PATH = "/sapi/v1/pay/transactions"
_access_clock = time.monotonic
_restricted_endpoints: dict[str, float] = {}
_endpoint_locks: dict[tuple, asyncio.Lock] = {}


def pay_access_restricted() -> bool:
    """An expired cooldown permits a probe, not an assumption of recovery."""
    return _restricted_endpoints.get(PAY_HISTORY_PATH, 0) > _access_clock()


def _sign(params: dict) -> dict:
    query = urlencode(params)
    signature = hmac.new(BINANCE_API_SECRET.encode(), query.encode(), hashlib.sha256).hexdigest()
    return {**params, "signature": signature}


def _error_message(resp) -> str:
    try:
        body = resp.json()
        return body.get("msg", resp.text) if isinstance(body, dict) else str(body)
    except Exception:
        return resp.text


async def _signed_get(path: str, params: dict | None = None):
    if not BINANCE_API_KEY or not BINANCE_API_SECRET:
        raise BinanceAPIError("BINANCE_API_KEY / BINANCE_API_SECRET not configured on the server.")

    # Health, scanner and manual verification share one failed probe. Scope the
    # lock to this loop; a Pay restriction must not disable deposit history.
    lock = _endpoint_locks.setdefault((asyncio.get_running_loop(), path), asyncio.Lock())
    async with lock:
        remaining = _restricted_endpoints.get(path, 0) - _access_clock()
        if remaining > 0:
            raise BinanceLocationRestricted(remaining, cached=True)
        try:
            data = await _signed_get_request(path, params)
        except BinanceLocationRestricted:
            _restricted_endpoints[path] = _access_clock() + ACCESS_RETRY_SECONDS
            raise
        _restricted_endpoints.pop(path, None)
        return data


async def _signed_get_request(path: str, params: dict | None = None):
    headers = {"X-MBX-APIKEY": BINANCE_API_KEY}
    base_params = dict(params or {})
    async with httpx.AsyncClient(timeout=15) as client:
        for attempt in range(3):
            request_params = {
                **base_params,
                "timestamp": int(time.time() * 1000),
                "recvWindow": 10000,
            }
            try:
                resp = await client.get(
                    f"{BINANCE_API_BASE}{path}",
                    params=_sign(request_params), headers=headers,
                )
            except httpx.RequestError as exc:
                if attempt == 2:
                    # RequestError may include the signed URL. Never surface it
                    # in operational logs or customer-visible errors.
                    raise BinanceAPIError(f"Network error reaching Binance: {type(exc).__name__}") from None
                await asyncio.sleep(0.5 * (attempt + 1))
                continue
            if (resp.status_code == 429 or resp.status_code >= 500) and attempt < 2:
                await asyncio.sleep(0.5 * (attempt + 1))
                continue
            break

    if resp.status_code == 451:
        raise BinanceLocationRestricted(ACCESS_RETRY_SECONDS)
    if resp.status_code != 200:
        raise BinanceAPIError(f"Binance API error ({resp.status_code}): {_error_message(resp)}")
    return resp.json()


async def get_deposit_history(coin: str = "USDT", status: int = 1, start_time_ms: int | None = None,
                               limit: int = 200, tx_id: str | None = None) -> list[dict]:
    """Returns Binance's raw deposit records (each has amount, coin, network,
    address, txId, insertTime, status). status=1 means 'success' (credited).

    Raises BinanceAPIError with a clear message on any failure (missing
    keys, bad signature, rate limit, etc.) instead of letting a malformed
    response propagate as a confusing crash further up the call chain.
    """
    params = {"limit": limit}
    if coin:
        params["coin"] = coin
    if status is not None:
        params["status"] = status
    if start_time_ms:
        params["startTime"] = start_time_ms
    if tx_id:
        params["txId"] = tx_id
    data = await _signed_get("/sapi/v1/capital/deposit/hisrec", params)
    if not isinstance(data, list):
        raise BinanceAPIError(f"Unexpected Binance response shape: {data}")
    return data


async def get_pay_transactions(start_time_ms: int | None = None,
                               end_time_ms: int | None = None,
                               limit: int = 100) -> list[dict]:
    """Return the connected account's Binance Pay trade history.

    Binance Pay Order/Transaction IDs are not deposit ``txId`` values and
    therefore never appear in ``capital/deposit/hisrec``.  This signed,
    read-only USER_DATA endpoint is the authoritative source for those IDs.
    """
    params = {"limit": max(1, min(int(limit), 100))}
    if start_time_ms is not None:
        params["startTime"] = int(start_time_ms)
    if end_time_ms is not None:
        params["endTime"] = int(end_time_ms)
    data = await _signed_get(PAY_HISTORY_PATH, params)
    if not isinstance(data, dict):
        raise BinanceAPIError(f"Unexpected Binance Pay response shape: {data}")
    if data.get("success") is False or (
        data.get("code") not in (None, "000000")
    ):
        message = data.get("message") or data.get("msg") or "Unknown Binance Pay error"
        raise BinanceAPIError(f"Binance Pay API error: {message}")
    records = data.get("data", [])
    if not isinstance(records, list):
        raise BinanceAPIError(f"Unexpected Binance Pay transaction list: {records}")
    return records


async def get_deposit_address(coin: str, network: str) -> dict:
    """Fetch the account's current Binance deposit address for a network."""
    data = await _signed_get(
        "/sapi/v1/capital/deposit/address",
        {"coin": coin.upper(), "network": network.upper()},
    )
    if not isinstance(data, dict) or not str(data.get("address") or "").strip():
        raise BinanceAPIError("Binance did not return a deposit address for this asset/network.")
    return {
        "address": str(data["address"]).strip(),
        "tag": str(data.get("tag") or "").strip(),
        "coin": str(data.get("coin") or coin).upper(),
    }


async def get_asset_usdt_price(asset: str) -> float:
    """Return a public Binance spot quote for one asset in USDT."""
    asset = asset.upper()
    if asset in {"USDT", "USDC"}:
        return 1.0
    symbol = f"{asset}USDT"
    async with httpx.AsyncClient(timeout=12) as client:
        for attempt in range(3):
            try:
                resp = await client.get(
                    f"{BINANCE_API_BASE}/api/v3/ticker/price",
                    params={"symbol": symbol},
                )
            except httpx.RequestError as exc:
                if attempt == 2:
                    raise BinanceAPIError(f"Could not fetch {symbol} price: {exc}") from exc
                await asyncio.sleep(0.4 * (attempt + 1))
                continue
            if (resp.status_code == 429 or resp.status_code >= 500) and attempt < 2:
                await asyncio.sleep(0.4 * (attempt + 1))
                continue
            break
    if resp.status_code != 200:
        raise BinanceAPIError(f"Binance price API error ({resp.status_code}): {_error_message(resp)}")
    try:
        price = float(resp.json()["price"])
    except (KeyError, TypeError, ValueError) as exc:
        raise BinanceAPIError(f"Invalid {symbol} price response.") from exc
    if price <= 0:
        raise BinanceAPIError(f"Invalid {symbol} price.")
    return price
