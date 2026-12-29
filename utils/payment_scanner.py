"""
utils/payment_scanner.py — Phase 1 smart background scanner.

Flow (per the roadmap):
  pending payment created -> scanner starts (if not already running)
  -> every settings["scanner_interval_seconds"], check Binance deposit
     history for a matching amount -> match found -> credit wallet ->
     order complete -> if no more active pending payments, scanner stops.
  No match + expiry time passed -> mark expired, notify user. A LATE
  payment (arrives after expiry, within the grace window) does NOT
  auto-credit — it's flagged for admin review (Credit / Reject buttons),
  since auto-crediting something the system already told the user was
  too late could be exploited or simply confusing.

Every match is scoped to the requested asset, Binance network, exact amount,
deposit address and (when present) memo/tag.  The amount still contains a
small unique suffix, but it is never used as the only proof of payment.
"""
import logging
import time
from datetime import datetime, timedelta, timezone

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from telegram.ext import ContextTypes

from config import SUPER_ADMIN_IDS
from database.connection import (
    database_ready,
    database_retry_seconds,
    pending_payments_col,
    record_database_failure,
    users_col,
)
from utils.admin_notify import (
    notify_admin_api_error,
    notify_admin_failed_payment,
    notify_admin_new_payment,
    notify_admin_scanner_error,
)
from utils.binance_api import (
    BinanceAPIError, BinanceLocationRestricted, get_deposit_history, get_pay_transactions,
)
from utils.bsc_chain_scanner import get_recent_bsc_usdt_transfers
from utils.commerce import WalletCreditError, credit_wallet_once
from utils.crypto_assets import canonical_binance_network, format_crypto_amount
from utils.error_log import log_error
from utils.fraud import record_fraud_signal
from utils.helpers import (
    format_price,
    format_price_for_currency,
    get_settings,
    get_user_currency,
    parse_finite_float,
)
from utils.notifications import (
    notify_payment_expired,
    notify_payment_pending,
    notify_wallet_credit,
)
from utils.user_identity import admin_identity_markdown, direct_user_url

logger = logging.getLogger(__name__)

SCANNER_JOB_NAME = "payment_scanner"

_last_binance_alert_at: datetime | None = None
_last_bsc_alert_at: datetime | None = None
_last_database_defer_log_at = 0.0
BINANCE_ALERT_COOLDOWN = timedelta(minutes=15)
DATABASE_DEFER_LOG_COOLDOWN_SECONDS = 30.0


def _scanner_grace(settings: dict | None = None) -> timedelta:
    try:
        hours = parse_finite_float(
            (settings or {}).get("late_payment_grace_hours", 24), minimum=0,
        )
    except (TypeError, ValueError, OverflowError):
        hours = 24
    return timedelta(hours=hours)


def scanner_work_filter(settings: dict | None = None,
                        now: datetime | None = None) -> dict:
    """Mongo filter for payments that require a live scanner.

    Pending rows always need one pass so an overdue request can be marked
    expired. Expired rows are watched only during the configured late-payment
    grace period; counting them forever made the daily health check report a
    stopped scanner even when there was no remaining work.
    """
    current = now or datetime.now(timezone.utc)
    grace_cutoff = current - _scanner_grace(settings)
    return {
        "$or": [
            {"status": "pending", "matched_tx_id": None},
            {
                "status": "expired",
                "matched_tx_id": None,
                "expires_at": {"$gte": grace_cutoff},
            },
            {"status": "crediting"},
        ],
    }


async def ensure_scanner_running(job_queue):
    """Starts the repeating scan job if it isn't already running, using the
    admin-configurable settings["scanner_interval_seconds"] (Phase 12: Settings
    Panel -> Scanner Interval, 15s/30s/60s). Cheap to call every time a
    pending payment is created — a no-op if already up."""
    existing = job_queue.get_jobs_by_name(SCANNER_JOB_NAME)
    if existing:
        return
    settings = await get_settings()
    interval = settings.get("scanner_interval_seconds", 20)
    job_queue.run_repeating(_scan_job, interval=interval, first=3, name=SCANNER_JOB_NAME)
    logger.info("Payment scanner started (interval=%ss).", interval)


def _stop_scanner(job_queue):
    for job in job_queue.get_jobs_by_name(SCANNER_JOB_NAME):
        job.schedule_removal()
    logger.info("Payment scanner stopped (no active pending payments).")


async def reschedule_scanner_interval(job_queue, interval_seconds: int):
    """Called by admin/settings.py right after scanner_interval_seconds is
    changed, so the new interval takes effect immediately instead of only on
    the next Railway restart. No-op if the scanner isn't currently running —
    the new interval still gets picked up next time ensure_scanner_running
    starts it fresh."""
    existing = job_queue.get_jobs_by_name(SCANNER_JOB_NAME)
    if not existing:
        return
    _stop_scanner(job_queue)
    job_queue.run_repeating(_scan_job, interval=interval_seconds, first=interval_seconds, name=SCANNER_JOB_NAME)
    logger.info("Payment scanner rescheduled (interval=%ss).", interval_seconds)


async def maybe_start_scanner_on_boot(job_queue):
    """Called once at bot startup so pending payments survive a Railway
    restart (roadmap Phase 7: Auto Order Recovery) — if any are still
    active, the scanner resumes watching them automatically."""
    settings = await get_settings()
    active = await pending_payments_col().count_documents(
        scanner_work_filter(settings)
    )
    if active:
        await ensure_scanner_running(job_queue)
        logger.info("Resumed payment scanner on boot (%d pending payment(s) found).", active)


def _log_database_defer(error: BaseException | None = None) -> None:
    """Rate-limit expected Mongo reconnect messages from the fast scanner."""
    global _last_database_defer_log_at
    now = time.monotonic()
    if now - _last_database_defer_log_at < DATABASE_DEFER_LOG_COOLDOWN_SECONDS:
        return
    _last_database_defer_log_at = now
    reason = f" after {type(error).__name__}" if error is not None else ""
    logger.warning(
        "Deferred payment scanner%s while MongoDB reconnects "
        "(next probe in %.1fs).",
        reason,
        database_retry_seconds(),
    )


async def _scan_job(context: ContextTypes.DEFAULT_TYPE):
    try:
        # The scanner is started and stopped dynamically rather than through
        # utils.jobs.schedule_jobs, so it cannot use that module's normal
        # database-guard wrapper.  Respect the same shared circuit here: a
        # brief Atlas/Railway interruption should defer durable work to the
        # next interval, not generate a misleading red scanner-crash alert.
        if not await database_ready():
            _log_database_defer()
            return
        await _scan_job_body(context)
    except Exception as e:
        if record_database_failure(e):
            _log_database_defer(e)
            return
        # Anything not already handled below (a bug in matching logic, etc.)
        # is surfaced as its own alert type, distinct from a plain Binance
        # API failure. Temporary Mongo transport errors are handled above.
        logger.exception("Payment scanner job crashed: %s", e)
        await log_error("payment_scanner", "Scanner job crashed", detail=str(e))
        await notify_admin_scanner_error(context.bot, "Scanner job crashed", detail=str(e))


async def _scan_job_body(context: ContextTypes.DEFAULT_TYPE):
    global _last_binance_alert_at, _last_bsc_alert_at
    settings = await get_settings()
    now = datetime.now(timezone.utc)
    grace = _scanner_grace(settings)

    # A Railway restart can interrupt the short gap between chain matching,
    # wallet credit, ledger insert, and final status update. The stable wallet
    # operation key makes each retry safe and prevents a second increment.
    recoveries = await pending_payments_col().find({"status": "crediting"}).to_list(length=1000)
    for payment in recoveries:
        try:
            await _auto_credit(payment, {
                "amount": payment.get("matched_amount", payment.get("matched_amount_usdt")),
                "txId": payment["matched_tx_id"],
                "source": payment.get("matched_source"),
            }, settings, context)
        except Exception:
            logger.exception("Could not recover pending payment credit %s", payment.get("_id"))

    candidates = await pending_payments_col().find(
        {"status": {"$in": ["pending", "expired"]}, "matched_tx_id": None}
    ).to_list(length=1000)
    # A long outage may leave a request in "pending" after both its normal
    # expiry and late-payment grace period. Expire it once before filtering so
    # it does not remain a permanent false-positive health-check record.
    current_candidates = []
    for payment in candidates:
        if payment.get("status") == "pending" and now >= _aware(payment["expires_at"]):
            if not await _expire_payment(payment, context, now=now):
                # The candidate snapshot lost the expiry claim to a concurrent
                # match/manual verification.  Do not send a stale pending
                # reminder or try to match it again in this scan cycle.
                continue
            # Keep the in-memory candidate aligned with the guarded database
            # transition for the remainder of this scan (and for callers that
            # retain the candidate object in focused health tests).
            payment["status"] = "expired"
            payment["expired_at"] = now
            payment["expiry_notification_pending"] = True
        elif payment.get("status") == "expired":
            # Only payments expired by the guarded flow below carry this flag.
            # This avoids replaying an expiry DM for legacy rows that were
            # already notified before delivery tracking was introduced.
            await _send_expired_payment_notification(payment, context)
        current_candidates.append(payment)
    candidates = current_candidates
    # Drop anything past its late-review grace window so it stops being scanned forever.
    candidates = [c for c in candidates if (now - _aware(c["expires_at"])) <= grace]

    remaining_recoveries = await pending_payments_col().count_documents({"status": "crediting"})
    if not candidates and not remaining_recoveries:
        _stop_scanner(context.job_queue)
        return
    if not candidates:
        return

    # Binance accepts one coin per deposit-history request.  Fetch once per
    # distinct asset instead of once per customer/payment.
    deposits_by_asset: dict[str, list[dict]] = {}
    api_errors: list[str] = []
    deposit_candidates = [c for c in candidates if c.get("payment_method") != "binance_pay"]
    pay_candidates = [c for c in candidates if c.get("payment_method") != "chain"]
    assets = sorted({str(c.get("asset") or "USDT").upper() for c in deposit_candidates})
    for asset in assets:
        asset_candidates = [c for c in deposit_candidates if str(c.get("asset") or "USDT").upper() == asset]
        earliest = min(_aware(c["started_at"]) for c in asset_candidates)
        try:
            deposits_by_asset[asset] = await get_deposit_history(
                coin=asset,
                # Binance's server-side status filter can omit successful
                # internal/off-chain transfers even though the same record is
                # returned with status=1 when history is requested unfiltered.
                # Fetch all states and enforce success locally in _find_match.
                status=None,
                start_time_ms=int(earliest.timestamp() * 1000) - 60_000,
                limit=1000,
            )
        except BinanceAPIError as e:
            detail = f"{asset}: {e}"
            api_errors.append(detail)
            deposits_by_asset[asset] = []
            if isinstance(e, BinanceLocationRestricted) and e.cached:
                logger.debug("Binance deposit-history access is cooling down for %s", asset)
            else:
                logger.error("Binance deposit-history fetch failed for %s: %s", asset, e)
                await log_error("binance_api", "Deposit-history fetch failed", detail=detail)

    # Binance's deposit history can stay pending for several minutes after a
    # BEP20 USDT transfer is already mined. Read the successful Transfer log
    # directly from BNB Smart Chain so the customer does not have to submit a
    # TXID or wait for Binance's internal crediting step. This is additive:
    # Binance history remains the safe fallback for every asset/network.
    try:
        chain_transfers = await get_recent_bsc_usdt_transfers(deposit_candidates, now=now)
    except Exception as exc:
        # Keep the Binance fallback alive if the public read-only RPC is down.
        # Admin notification is rate-limited because this job can run every 15s.
        if not _last_bsc_alert_at or now - _last_bsc_alert_at >= BINANCE_ALERT_COOLDOWN:
            logger.warning("Direct BSC payment scan failed: %s", exc)
            detail = str(exc)[:500]
            await log_error("bsc_chain_scanner", "Direct BSC scan failed", detail=detail)
            await notify_admin_api_error(
                context.bot, "bsc_chain_scanner", "Direct BSC scan failed", detail=detail,
            )
            _last_bsc_alert_at = now
        else:
            logger.debug("Direct BSC payment scan still unavailable: %s", exc)
    else:
        if chain_transfers:
            deposits_by_asset.setdefault("USDT", [])[0:0] = chain_transfers
        _last_bsc_alert_at = None

    # Binance Pay is an off-chain transfer and therefore has no blockchain
    # hash to watch. Poll the connected account's incoming Pay history and use
    # the same exact-amount/time checks as the manual Order-ID fallback.
    pay_transactions: list[dict] = []
    if pay_candidates:
        earliest = min(_aware(c["started_at"]) for c in pay_candidates)
        try:
            pay_transactions = await get_pay_transactions(
                start_time_ms=int(earliest.timestamp() * 1000) - 60_000,
                end_time_ms=int(now.timestamp() * 1000),
                limit=100,
            )
        except BinanceAPIError as exc:
            detail = f"Pay history: {exc}"
            api_errors.append(detail)
            if isinstance(exc, BinanceLocationRestricted) and exc.cached:
                logger.debug("Binance Pay history access is cooling down")
            else:
                logger.error("Binance Pay history fetch failed: %s", exc)
                await log_error("binance_api", "Pay-history fetch failed", detail=detail)

    if api_errors:
        if not _last_binance_alert_at or now - _last_binance_alert_at >= BINANCE_ALERT_COOLDOWN:
            detail = "; ".join(api_errors)
            await notify_admin_api_error(context.bot, "binance_api", "Payment-history fetch failed", detail=detail)
            _last_binance_alert_at = now
    else:
        _last_binance_alert_at = None

    for payment in candidates:
        if payment["status"] == "pending":
            await _maybe_send_reminders(payment, settings, now, context)

        asset = str(payment.get("asset") or "USDT").upper()
        match = _find_match(payment, deposits_by_asset.get(asset, []))
        if not match:
            match = _find_pay_match(payment, pay_transactions)
        if not match:
            continue

        # Atomic claim: only one scan cycle (even across an overlap) can win this txId+payment.
        matched_amount = parse_finite_float(match["amount"], minimum=0)
        matched_tx_id = _normalize_binance_txid(str(match["txId"]), payment.get("binance_network") or payment.get("network", ""))
        credit_inr = _payment_credit_inr(payment, matched_amount, settings)
        target_status = _matched_payment_status(payment)
        matched_usdt = matched_amount * parse_finite_float(payment.get("asset_usdt_price", 1.0) or 1.0, minimum=0)
        try:
            claimed = await pending_payments_col().find_one_and_update(
                {"_id": payment["_id"], "status": payment["status"], "matched_tx_id": None},
                {"$set": {
                    "status": target_status,
                    "matched_tx_id": matched_tx_id,
                    "matched_amount": matched_amount,
                    "matched_amount_usdt": matched_usdt,
                    "matched_asset": asset,
                    "matched_source": match.get("source") or "binance_deposit",
                    "credited_amount": credit_inr,
                }},
            )
        except DuplicateKeyError:
            # The unique sparse TXID index means another request already owns
            # this on-chain deposit.  Never double-credit it.
            claimed = None
        if not claimed:
            continue

        if target_status == "crediting":
            await _auto_credit(payment, match, settings, context)
        else:
            await _flag_late_review(payment, match, context)

    # Re-check: anything still worth watching?
    still_active = await pending_payments_col().count_documents(
        scanner_work_filter(settings)
    )
    if not still_active:
        _stop_scanner(context.job_queue)


def _aware(dt: datetime) -> datetime:
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _matched_payment_status(payment: dict) -> str:
    """Classify at claim time, not before potentially slow provider I/O."""
    expires_at = payment.get("expires_at")
    if payment.get("status") == "expired" or (
        isinstance(expires_at, datetime) and datetime.now(timezone.utc) >= _aware(expires_at)
    ):
        return "late_review"
    return "crediting"


def _normalize_binance_txid(tx_id: str, network: str = "") -> str:
    """Normalise hash-like IDs without corrupting case-sensitive Solana signatures."""
    value = str(tx_id or "").strip()
    return value if canonical_binance_network(network) == "SOL" else value.lower()


def _payment_amount_label(payment: dict, amount=None) -> str:
    asset = str(payment.get("asset") or "USDT").upper()
    value = payment.get("expected_amount") if amount is None else amount
    decimals = int(payment.get("match_decimals") or 4)
    return format_crypto_amount(value, asset, decimals)


def _same_address(expected: str, actual: str, network: str) -> bool:
    expected = str(expected or "").strip()
    actual = str(actual or "").strip()
    if not expected:
        return True
    if not actual:
        return False
    if canonical_binance_network(network) in {"ETH", "BSC"}:
        return expected.lower() == actual.lower()
    return expected == actual


def _deposit_status(deposit: dict) -> int:
    """Return Binance's deposit state, rejecting absent/malformed values."""
    try:
        return int(deposit["status"])
    except (KeyError, TypeError, ValueError):
        return -1


def _find_match(payment: dict, deposits: list[dict]) -> dict | None:
    if payment.get("payment_method") == "binance_pay":
        return None
    try:
        expected = parse_finite_float(payment["expected_amount"], minimum=0)
        if expected == 0:
            return None
    except (KeyError, TypeError, ValueError):
        return None
    asset = str(payment.get("asset") or "USDT").upper()
    expected_network = canonical_binance_network(payment.get("binance_network") or payment.get("network"))
    expected_address = payment.get("deposit_address") or payment.get("address") or ""
    expected_tag = str(payment.get("deposit_tag") or "").strip()
    decimals = max(0, min(int(payment.get("match_decimals") or 4), 12))
    tolerance = max(0.5 * (10 ** -decimals), 1e-12)
    for d in deposits:
        # History is deliberately fetched without Binance's unreliable
        # server-side status filter. Never let a pending, rejected, locked or
        # malformed deposit reach the atomic wallet-credit path.
        if _deposit_status(d) != 1:
            continue
        try:
            amount = parse_finite_float(d.get("amount", 0), minimum=0)
        except (TypeError, ValueError):
            continue
        if abs(amount - expected) > tolerance:
            continue
        deposit_asset = str(d.get("coin") or asset).upper()
        if deposit_asset != asset:
            continue
        actual_network = canonical_binance_network(d.get("network"))
        if expected_network and actual_network != expected_network:
            continue
        if not _same_address(expected_address, d.get("address", ""), expected_network):
            continue
        if expected_tag and str(d.get("addressTag") or "").strip() != expected_tag:
            continue
        started_at = payment.get("started_at")
        if isinstance(started_at, datetime) and d.get("insertTime") is not None:
            try:
                earliest_ms = int(_aware(started_at).timestamp() * 1000) - 60_000
                if int(d["insertTime"]) < earliest_ms:
                    continue
            except (TypeError, ValueError, OverflowError):
                continue
        return d
    return None


def _deposit_mismatch_reason(payment: dict, deposit: dict) -> str | None:
    """Explain why a real Binance TXID does not match its pending request."""
    asset = str(payment.get("asset") or "USDT").upper()
    if str(deposit.get("coin") or asset).upper() != asset:
        return "asset_mismatch"
    expected_network = canonical_binance_network(
        payment.get("binance_network") or payment.get("network")
    )
    if expected_network and canonical_binance_network(deposit.get("network")) != expected_network:
        return "network_mismatch"
    if not _same_address(
        payment.get("deposit_address") or payment.get("address") or "",
        deposit.get("address", ""), expected_network,
    ):
        return "address_mismatch"
    expected_tag = str(payment.get("deposit_tag") or "").strip()
    if expected_tag and str(deposit.get("addressTag") or "").strip() != expected_tag:
        return "memo_mismatch"
    started_at = payment.get("started_at")
    if isinstance(started_at, datetime) and deposit.get("insertTime") is not None:
        try:
            earliest_ms = int(_aware(started_at).timestamp() * 1000) - 60_000
            if int(deposit["insertTime"]) < earliest_ms:
                return "payment_too_old"
        except (TypeError, ValueError, OverflowError):
            return "payment_time_invalid"
    try:
        expected = parse_finite_float(payment["expected_amount"], minimum=0)
        actual = parse_finite_float(deposit.get("amount", 0), minimum=0)
        decimals = max(0, min(int(payment.get("match_decimals") or 4), 12))
    except (KeyError, TypeError, ValueError, OverflowError):
        return "amount_mismatch"
    tolerance = max(0.5 * (10 ** -decimals), 1e-12)
    if expected <= 0 or abs(actual - expected) > tolerance:
        return "amount_mismatch"
    return None


def _pay_mismatch_reason(payment: dict, transaction: dict) -> str | None:
    """Validate a Binance Pay history row as a new incoming customer payment."""
    if str(transaction.get("orderType") or "").upper() not in {"PAY", "C2C"}:
        return "unsupported_pay_type"
    try:
        actual = parse_finite_float(transaction.get("amount", 0))
    except (TypeError, ValueError, OverflowError):
        return "amount_mismatch"
    # Binance documents positive Pay amounts as income and negative amounts
    # as expenditure.  Never let an outgoing transaction credit a wallet.
    if actual <= 0:
        return "not_incoming"

    asset = str(payment.get("asset") or "USDT").upper()
    if str(transaction.get("currency") or "").upper() != asset:
        return "asset_mismatch"
    started_at = payment.get("started_at")
    if isinstance(started_at, datetime):
        try:
            earliest_ms = int(_aware(started_at).timestamp() * 1000) - 60_000
            if int(transaction.get("transactionTime")) < earliest_ms:
                return "payment_too_old"
        except (TypeError, ValueError, OverflowError):
            return "payment_time_invalid"
    try:
        expected = parse_finite_float(payment["expected_amount"], minimum=0)
        decimals = max(0, min(int(payment.get("match_decimals") or 4), 12))
    except (KeyError, TypeError, ValueError, OverflowError):
        return "amount_mismatch"
    tolerance = max(0.5 * (10 ** -decimals), 1e-12)
    if expected <= 0 or abs(actual - expected) > tolerance:
        return "amount_mismatch"
    return None


def _find_pay_match(payment: dict, transactions: list[dict]) -> dict | None:
    """Return a canonical automatic match for one incoming Binance Pay row."""
    if payment.get("payment_method") == "chain":
        return None
    for transaction in transactions:
        if _pay_mismatch_reason(payment, transaction) is not None:
            continue
        transaction_id = str(transaction.get("transactionId") or "").strip().casefold()
        if not transaction_id:
            continue
        return {
            "amount": transaction["amount"],
            "txId": f"binance-pay:{transaction_id}",
            "source": "binance_pay",
        }
    return None


def _payment_credit_inr(payment: dict, amount_asset: float, settings: dict) -> float:
    """Return the locked INR quote (legacy USDT requests may use admin rate)."""
    quoted = payment.get("amount_inr")
    if quoted is not None:
        quoted = parse_finite_float(quoted, minimum=0)
        if quoted > 0:
            return round(quoted, 2)
    asset = str(payment.get("asset") or "USDT").upper()
    if asset != "USDT":
        raise ValueError(f"Locked INR quote is missing for {asset} pending payment.")
    rate = parse_finite_float(settings.get("usdt_inr_rate", 0.0) or 0.0, minimum=0)
    if rate == 0:
        raise ValueError("USDT/INR rate is not configured for this pending payment.")
    amount_asset = parse_finite_float(amount_asset, minimum=0)
    credit = round(amount_asset * rate, 2)
    if credit <= 0:
        raise ValueError("Calculated wallet credit is invalid.")
    return credit


async def process_binance_payment_txid(payment: dict, tx_hash: str, settings: dict, context) -> str:
    """Verify an on-chain TXID or Binance Pay Order/Transaction ID.

    Deposit hashes are checked against deposit history with the same strict
    network/address/tag rules as the scanner. Binance Pay references are
    checked against Pay trade history and must be a positive, incoming PAY/C2C
    transaction for the exact requested asset and amount.
    """
    asset = str(payment.get("asset") or "USDT").upper()
    method = payment.get("payment_method")
    expected_network = payment.get("binance_network") or payment.get("network", "")
    submitted = _normalize_binance_txid(tx_hash, expected_network)
    if not submitted:
        return "not_found"
    # Ask without a success-only filter first.  A correct TXID may exist while
    # Binance is still confirming it (status 0/6/8); treating that as fake made
    # the manual fallback look broken.  Some Binance regions also ignore or
    # inconsistently apply the txId filter, so an empty response gets one safe
    # recent-history fallback before we say the transaction is missing.
    api_errors = []
    deposits = []
    if method != "binance_pay":
        try:
            deposits = await get_deposit_history(
                coin=asset, status=None, tx_id=str(tx_hash).strip(), limit=20,
            )
        except BinanceAPIError as exc:
            api_errors.append(f"deposit history: {exc}")
    matching_tx = [
        d for d in deposits
        if _normalize_binance_txid(d.get("txId", ""), expected_network) == submitted
    ]
    if not matching_tx and method != "binance_pay":
        started_at = payment.get("started_at")
        start_time_ms = None
        if isinstance(started_at, datetime):
            start_time_ms = int(_aware(started_at).timestamp() * 1000) - 60_000
        try:
            deposits = await get_deposit_history(
                coin=asset, status=None, start_time_ms=start_time_ms, limit=1000,
            )
        except BinanceAPIError as exc:
            api_errors.append(f"recent deposit history: {exc}")
            deposits = []
        matching_tx = [
            d for d in deposits
            if _normalize_binance_txid(d.get("txId", ""), expected_network) == submitted
        ]
    matched_id = submitted
    match = None
    if matching_tx:
        # Prefer a fully successful row when Binance returns more than one
        # record for one hash; otherwise expose its real confirmation state.
        deposit = next(
            (item for item in matching_tx if _deposit_status(item) == 1),
            matching_tx[0],
        )
        status = _deposit_status(deposit)
        if status in {0, 6, 8}:
            return "pending_confirmation"
        if status != 1:
            return "deposit_not_successful"
        mismatch = _deposit_mismatch_reason(payment, deposit)
        if mismatch:
            return mismatch
        match = deposit
    else:
        if method == "chain":
            if api_errors:
                raise BinanceAPIError("; ".join(api_errors))
            return "not_found"
        started_at = payment.get("started_at")
        start_time_ms = None
        if isinstance(started_at, datetime):
            start_time_ms = int(_aware(started_at).timestamp() * 1000) - 60_000
        try:
            pay_transactions = await get_pay_transactions(
                start_time_ms=start_time_ms,
                end_time_ms=int(datetime.now(timezone.utc).timestamp() * 1000),
                limit=100,
            )
        except BinanceAPIError as exc:
            api_errors.append(f"Pay history: {exc}")
            pay_transactions = []
        submitted_pay_id = str(tx_hash or "").strip().casefold()
        pay_match = next(
            (
                item for item in pay_transactions
                if str(item.get("transactionId") or "").strip().casefold() == submitted_pay_id
            ),
            None,
        )
        if pay_match:
            mismatch = _pay_mismatch_reason(payment, pay_match)
            if mismatch:
                return mismatch
            canonical_id = str(pay_match["transactionId"]).strip().casefold()
            matched_id = f"binance-pay:{canonical_id}"
            match = {
                "amount": pay_match["amount"],
                "txId": matched_id,
                "source": "binance_pay",
            }
        elif api_errors:
            raise BinanceAPIError("; ".join(api_errors))
        else:
            return "not_found"

    matched_amount = parse_finite_float(match["amount"], minimum=0)
    matched_usdt = matched_amount * parse_finite_float(payment.get("asset_usdt_price", 1.0) or 1.0, minimum=0)
    credit_inr = _payment_credit_inr(payment, matched_amount, settings)
    source_status = payment.get("status")
    if source_status not in {"pending", "expired"}:
        return "duplicate"
    target_status = _matched_payment_status(payment)
    try:
        claimed = await pending_payments_col().find_one_and_update(
            {"_id": payment["_id"], "status": source_status, "matched_tx_id": None},
            {"$set": {
                "status": target_status,
                "matched_tx_id": matched_id,
                "matched_amount": matched_amount,
                "matched_amount_usdt": matched_usdt,
                "matched_asset": asset,
                "matched_source": match.get("source") or "binance_deposit",
                "credited_amount": credit_inr,
            }},
        )
    except DuplicateKeyError:
        return "duplicate"
    if not claimed:
        return "duplicate"
    if target_status == "crediting":
        await _auto_credit(payment, match, settings, context)
        return "completed"
    await _flag_late_review(payment, match, context)
    return "late_review"


async def _send_expired_payment_notification(
    payment: dict, context: ContextTypes.DEFAULT_TYPE,
) -> bool:
    """Claim and deliver one retryable customer expiry notice.

    ``expiry_notified_at`` doubles as the atomic delivery claim.  A final
    Telegram failure removes it so the next scanner pass can retry, while a
    successful delivery leaves it in place.  Fraud/admin side effects are not
    part of this retry helper and therefore cannot be duplicated.
    """
    if not payment.get("expiry_notification_pending"):
        return False
    claimed_at = datetime.now(timezone.utc)
    claimed = await pending_payments_col().find_one_and_update(
        {
            "_id": payment["_id"],
            "status": "expired",
            "expiry_notification_pending": True,
            "expiry_notified_at": {"$exists": False},
        },
        {"$set": {"expiry_notified_at": claimed_at}},
        return_document=ReturnDocument.BEFORE,
    )
    if not claimed:
        return False
    text = (
        "❌ *Payment Request Expired*\n\n"
        f"Your request for {_payment_amount_label(payment)} timed out.\n"
        "If you already sent it, don't worry — we'll still auto-detect it shortly, "
        "or you can submit the hash/Binance Order ID manually from 👛 My Wallet."
    )
    from storefronts import wallet_notices
    delivered = (await wallet_notices.send(context, "crypto", payment, text)
                 if wallet_notices.has_origin(payment, "crypto") else
                 await notify_payment_expired(context, payment["user_id"], text))
    if delivered:
        await pending_payments_col().update_one(
            {"_id": payment["_id"], "expiry_notified_at": claimed_at},
            {"$set": {"expiry_notification_pending": False}},
        )
    else:
        await pending_payments_col().update_one(
            {
                "_id": payment["_id"],
                "status": "expired",
                "expiry_notified_at": claimed_at,
            },
            {"$unset": {"expiry_notified_at": ""}},
        )
    return delivered


async def _expire_payment(
    payment: dict,
    context: ContextTypes.DEFAULT_TYPE,
    *,
    now: datetime | None = None,
) -> bool:
    """Atomically expire one still-unmatched payment and emit side effects once."""
    expired_at = now or datetime.now(timezone.utc)
    claimed = await pending_payments_col().find_one_and_update(
        {
            "_id": payment["_id"],
            "status": "pending",
            "matched_tx_id": None,
            "expires_at": {"$lte": expired_at},
        },
        {"$set": {
            "status": "expired",
            "expired_at": expired_at,
            "expiry_notification_pending": True,
        }},
        return_document=ReturnDocument.BEFORE,
    )
    if not claimed:
        return False

    try:
        await record_fraud_signal(
            payment["user_id"], "expired_payment",
            ref_id=payment["_id"], bot=context.bot,
        )
    except Exception:
        # Expiry itself is already durable. A secondary risk-score write must
        # not prevent the customer/admin notices from being attempted.
        logger.exception("Could not record expiry fraud signal for %s", payment["_id"])

    await _send_expired_payment_notification(
        {**payment, "status": "expired", "expiry_notification_pending": True},
        context,
    )

    try:
        user = await users_col().find_one({"user_id": payment["user_id"]})
        username = user.get("username") if user else None
        await notify_admin_failed_payment(
            context.bot, payment["user_id"], username,
            _payment_amount_label(payment),
            "Payment request expired — no matching deposit found in time.",
            ref_id=str(payment["_id"]),
            full_name=user.get("full_name") if user else None,
        )
    except Exception:
        logger.exception("Could not notify admins about expired payment %s", payment["_id"])
    return True


async def _maybe_send_reminders(payment: dict, settings: dict, now: datetime, context: ContextTypes.DEFAULT_TYPE):
    started = _aware(payment["started_at"])
    expires = _aware(payment["expires_at"])
    elapsed_min = (now - started).total_seconds() / 60
    remaining_min = (expires - now).total_seconds() / 60
    sent = set(payment.get("reminders_sent", []))
    checkpoints = settings.get("payment_reminder_checkpoints", {"5min": 5, "10min": 10})
    final_warn_at = settings.get("payment_final_warning_minutes_before_expiry", 5)

    to_send = []
    for label, minutes in checkpoints.items():
        if label not in sent and elapsed_min >= minutes:
            to_send.append((label, f"⏳ *Payment Pending* — still waiting for your {_payment_amount_label(payment)} deposit."))
    if "final_warning" not in sent and remaining_min <= final_warn_at and remaining_min > 0:
        to_send.append(("final_warning", f"⏰ *Hurry!* Only ~{int(remaining_min)} min left before this payment request expires."))

    if not to_send:
        return

    for label, text in to_send:
        # The marker is the cross-process claim. It remains only when Telegram
        # accepted the reminder; a final delivery failure rolls it back so a
        # later scanner pass can retry. The status/deadline guards also stop a
        # stale candidate from nudging someone whose payment just completed.
        claimed = await pending_payments_col().find_one_and_update(
            {
                "_id": payment["_id"],
                "status": "pending",
                "matched_tx_id": None,
                "expires_at": {"$gt": now},
                "reminders_sent": {"$ne": label},
            },
            {"$addToSet": {"reminders_sent": label}},
            return_document=ReturnDocument.BEFORE,
        )
        if not claimed:
            continue
        from storefronts import wallet_notices
        delivered = (await wallet_notices.send(context, "crypto", payment, text)
                     if wallet_notices.has_origin(payment, "crypto") else
                     await notify_payment_pending(context, payment["user_id"], text))
        if not delivered:
            await pending_payments_col().update_one(
                {"_id": payment["_id"], "reminders_sent": label},
                {"$pull": {"reminders_sent": label}},
            )


async def _auto_credit(payment: dict, match: dict, settings: dict, context: ContextTypes.DEFAULT_TYPE):
    amount_asset = parse_finite_float(match["amount"], minimum=0)
    if amount_asset <= 0:
        raise WalletCreditError("Matched crypto amount must be positive.", "invalid_amount")
    amount_inr = _payment_credit_inr(payment, amount_asset, settings)
    amount_label = _payment_amount_label(payment, amount_asset)
    is_binance_pay = (
        match.get("source") == "binance_pay"
        or str(match.get("txId") or "").startswith("binance-pay:")
    )
    is_direct_bsc = match.get("source") == "bsc_chain"
    source_label = (
        "Binance Pay receipt"
        if is_binance_pay else
        "USDT BSC on-chain transfer"
        if is_direct_bsc else
        f"{payment.get('asset', 'USDT')} {payment.get('binance_network') or payment.get('network', 'crypto')} deposit"
    )
    user, _ = await credit_wallet_once(
        payment["user_id"], amount_inr,
        f"binance_payment:{payment['_id']}",
        "wallet_topup", payment["_id"],
        note=f"Auto-detected {source_label}.",
        **({"retain_marker": True} if (payment.get("checkout_action") or {}).get("type") == "storefront_order" else {}),
    )
    checkout_result = "topup"
    if payment.get("checkout_action"):
        from utils.crypto_checkout import complete_verified_crypto_checkout
        checkout_result = await complete_verified_crypto_checkout(payment, context)
    await pending_payments_col().update_one(
        {"_id": payment["_id"], "status": "crediting"},
        {"$set": {"status": "completed", "completed_at": datetime.now(timezone.utc)}},
    )
    currency_code = get_user_currency(user, settings)
    amount_display = format_price_for_currency(
        amount_inr, currency_code, settings,
    )
    if checkout_result == "topup":
        from storefronts import wallet_notices
        if wallet_notices.has_origin(payment, "crypto"):
            await wallet_notices.send(context, "crypto", payment,
                f"✅ Wallet Credited\n\n{amount_display} has been added to your wallet.", parse_mode=None)
        else:
            await notify_wallet_credit(
                context, payment["user_id"], amount_display, emoji="✅",
            )
    await notify_admin_new_payment(
        context.bot, payment["user_id"], user.get("username") if user else None,
        (
            f"{amount_display} ({amount_label})"
            if amount_display == format_price(amount_inr)
            else f"{amount_display} / {format_price(amount_inr)} internal ({amount_label})"
        ),
        method=(
            f"Auto-detected direct crypto purchase ({source_label})"
            if payment.get("checkout_action") else
            f"Auto-detected {source_label}"
        ),
        ref_id=str(payment["_id"]),
        full_name=user.get("full_name") if user else None,
    )
    logger.info("Auto-credited INR %s for %s to user %s (payment %s, tx %s)", amount_inr, amount_label, payment["user_id"], payment["_id"], match["txId"])


async def _flag_late_review(payment: dict, match: dict, context: ContextTypes.DEFAULT_TYPE):
    """A deposit arrived AFTER expiry — don't auto-credit; let an admin decide (roadmap: Payment Timeout Recovery)."""
    await pending_payments_col().update_one({"_id": payment["_id"]}, {"$set": {"status": "late_review"}})
    from utils.keyboards import add_row, grid_kb, make_button, url_button
    kb = grid_kb([
        make_button("✅ Credit Anyway", f"latepay_credit:{payment['_id']}", style="success"),
        make_button("❌ Reject", f"latepay_reject:{payment['_id']}", style="danger"),
    ], columns=2)
    kb = add_row(kb, [
        url_button("👤 Open User Profile", direct_user_url(payment["user_id"]), pad=False),
    ])
    buyer = await users_col().find_one({"user_id": payment["user_id"]}) or {}
    text = (
        f"⏰ *Late payment detected*\n\n"
        f"{admin_identity_markdown(payment['user_id'], buyer.get('full_name'), buyer.get('username') or payment.get('username'))}\n"
        f"💰 Amount: {_payment_amount_label(payment, match['amount'])}\n"
        f"🧾 Transaction reference: `{match['txId']}`\n"
        f"📌 This arrived after their {_payment_amount_label(payment)} request expired — "
        f"credit it manually if legitimate, or reject."
    )
    for admin_id in SUPER_ADMIN_IDS:
        try:
            await context.bot.send_message(chat_id=admin_id, text=text, parse_mode="Markdown", reply_markup=kb)
        except Exception:
            logger.warning("Could not notify admin %s of late payment %s", admin_id, payment["_id"])
