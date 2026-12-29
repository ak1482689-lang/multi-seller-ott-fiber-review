"""Read-only automatic BEP20 USDT transfer detection.

Binance may take several minutes to mark a deposit as credited even after the
transfer is already successful on BNB Smart Chain. This scanner reads the
official USDT Transfer logs for active payment requests, allowing the normal
idempotent wallet-credit pipeline to run as soon as the transfer is mined.
"""

import math
import re
from datetime import datetime, timezone
from decimal import Decimal

import httpx

from config import (
    BSC_AUTO_CONFIRMATIONS,
    BSC_LOG_RPC_URL,
    BSC_LOG_SCAN_BLOCKS,
    USDT_CONTRACTS,
    USDT_DECIMALS,
)
from utils.helpers import parse_finite_float


TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
MAX_HEAD_SKEW_RETRIES = 3


class BSCChainScannerError(RuntimeError):
    pass


def _is_rpc_head_skew(error: Exception) -> bool:
    """Return whether a load-balanced RPC served a slightly older chain head."""
    return "block range extends beyond current head" in str(error).casefold()


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


async def _rpc(client: httpx.AsyncClient, method: str, params: list):
    response = await client.post(BSC_LOG_RPC_URL, json={
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params,
    })
    response.raise_for_status()
    payload = response.json()
    if payload.get("error"):
        message = str((payload.get("error") or {}).get("message") or "BNB Chain RPC error")
        raise BSCChainScannerError(message[:300])
    return payload.get("result")


def _candidate_payments(payments: list[dict]) -> list[dict]:
    result = []
    for payment in payments:
        if payment.get("status") != "pending":
            continue
        if str(payment.get("asset") or "USDT").upper() != "USDT":
            continue
        network = str(payment.get("binance_network") or payment.get("network") or "").upper()
        if network not in {"BSC", "BEP20", "BNB"}:
            continue
        address = str(payment.get("deposit_address") or payment.get("address") or "").strip()
        if not re.fullmatch(r"0x[a-fA-F0-9]{40}", address):
            continue
        try:
            expected = parse_finite_float(payment.get("expected_amount"), minimum=0)
            decimals = max(0, min(int(payment.get("match_decimals") or 4), 12))
        except (TypeError, ValueError, OverflowError):
            continue
        if expected <= 0:
            continue
        result.append({
            "payment": payment,
            "address": address,
            "expected": expected,
            "tolerance": max(0.5 * (10 ** -decimals), 1e-12),
        })
    return result


async def get_recent_bsc_usdt_transfers(payments: list[dict], *, now: datetime | None = None) -> list[dict]:
    """Return successful recent USDT Transfer logs shaped like Binance deposits.

    Only active BSC/USDT requests are considered. Amount filtering happens
    before block timestamp lookups, keeping RPC usage small even when the
    shared Binance deposit address is busy.
    """
    candidates = _candidate_payments(payments)
    if not candidates:
        return []

    current_time = now or datetime.now(timezone.utc)
    oldest = min(
        (_aware(item["payment"].get("started_at")) for item in candidates if isinstance(item["payment"].get("started_at"), datetime)),
        default=current_time,
    )
    age_seconds = max((current_time - oldest).total_seconds(), 0.0)
    # BSC currently produces a little over two blocks per second. Use a 2.5x
    # multiplier plus a startup buffer so the scan also covers the one-minute
    # clock-skew allowance used by payment matching. The configured hard cap
    # keeps each RPC request bounded and server load predictable.
    lookback = min(
        BSC_LOG_SCAN_BLOCKS,
        max(240, int(math.ceil(age_seconds * 2.5)) + 200),
    )
    contract = USDT_CONTRACTS["BEP20"].lower()
    decimals = USDT_DECIMALS["BEP20"]

    async with httpx.AsyncClient(timeout=15) as client:
        head_hex = await _rpc(client, "eth_blockNumber", [])
        try:
            head = int(head_hex, 16)
        except (TypeError, ValueError) as exc:
            raise BSCChainScannerError("BNB Chain returned an invalid block number") from exc
        addresses = sorted({item["address"].lower() for item in candidates})

        # Public RPC endpoints are commonly load-balanced. Occasionally
        # eth_blockNumber is answered by a node at N while the following
        # eth_getLogs request reaches a backend still at N-1. Retry the whole
        # address batch at the lower head so every query uses one consistent
        # range and confirmation counts are based on the head that actually
        # served the logs.
        logs = []
        for head_lag in range(MAX_HEAD_SKEW_RETRIES + 1):
            scan_head = max(head - head_lag, 0)
            from_block = max(scan_head - lookback + 1, 0)
            attempt_logs = []
            try:
                for address in addresses:
                    recipient_topic = "0x" + ("0" * 24) + address[2:]
                    result = await _rpc(client, "eth_getLogs", [{
                        "fromBlock": hex(from_block),
                        "toBlock": hex(scan_head),
                        "address": contract,
                        "topics": [TRANSFER_TOPIC, None, recipient_topic],
                    }])
                    if not isinstance(result, list):
                        raise BSCChainScannerError("BNB Chain returned invalid transfer logs")
                    for entry in result:
                        if entry.get("removed") is True:
                            continue
                        try:
                            amount = Decimal(int(str(entry.get("data") or "0x0"), 16)) / (Decimal(10) ** decimals)
                            block_number = int(str(entry.get("blockNumber")), 16)
                        except (TypeError, ValueError, ArithmeticError):
                            continue
                        numeric_amount = float(amount)
                        if not any(
                            item["address"].lower() == address
                            and abs(numeric_amount - item["expected"]) <= item["tolerance"]
                            for item in candidates
                        ):
                            continue
                        confirmations = max(scan_head - block_number + 1, 0)
                        if confirmations < BSC_AUTO_CONFIRMATIONS:
                            continue
                        attempt_logs.append((entry, address, numeric_amount, block_number, confirmations))
            except BSCChainScannerError as exc:
                can_retry = (
                    _is_rpc_head_skew(exc)
                    and head_lag < MAX_HEAD_SKEW_RETRIES
                    and scan_head > 0
                )
                if can_retry:
                    continue
                raise
            else:
                head = scan_head
                logs = attempt_logs
                break

        block_times = {}
        for block_number in sorted({item[3] for item in logs}):
            block = await _rpc(client, "eth_getBlockByNumber", [hex(block_number), False])
            try:
                block_times[block_number] = int(str((block or {}).get("timestamp")), 16) * 1000
            except (TypeError, ValueError):
                continue

    transfers = []
    for entry, address, amount, block_number, confirmations in logs:
        insert_time = block_times.get(block_number)
        tx_hash = str(entry.get("transactionHash") or "").strip().lower()
        if insert_time is None or not re.fullmatch(r"0x[a-f0-9]{64}", tx_hash):
            continue
        transfers.append({
            "amount": str(amount),
            "coin": "USDT",
            "network": "BSC",
            "address": address,
            "txId": tx_hash,
            "insertTime": insert_time,
            "status": 1,
            "confirmations": confirmations,
            "source": "bsc_chain",
        })
    return transfers
