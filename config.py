"""
config.py — environment variables, crypto contract addresses, and global constants.
"""
import os
import re
import ipaddress
from urllib.parse import urlsplit

from dotenv import load_dotenv

load_dotenv()

# --- Telegram / Bot ---
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()


def _parse_optional_positive_int(name: str) -> int:
    raw_value = os.getenv(name, "").strip()
    if not raw_value:
        return 0
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a positive integer.") from exc
    if value <= 0:
        raise RuntimeError(f"{name} must be a positive integer.")
    return value


# Telegram MTProto credentials used only by the Telegram-account inventory
# feature. Every inventory account receives its own StringSession; these
# credentials may be shared with another app, but session strings must never be.
TELEGRAM_API_ID = _parse_optional_positive_int("API_ID")
TELEGRAM_API_HASH = os.getenv("API_HASH", "").strip()
TELEGRAM_SESSION_ENCRYPTION_KEY = os.getenv(
    "TELEGRAM_SESSION_ENCRYPTION_KEY", ""
).strip()

# Browser-free YouTube Family link inventory. This key protects manager
# passwords at rest; it is never used for Google login/session automation.
# Existing deployments can reuse their retired Google Family encryption key,
# avoiding a secret migration or exposure during the browser-free rollout.
YOUTUBE_FAMILY_ENCRYPTION_KEY = os.getenv(
    "YOUTUBE_FAMILY_ENCRYPTION_KEY", ""
).strip() or os.getenv("GOOGLE_FAMILY_ENCRYPTION_KEY", "").strip()


def _parse_bool_env(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise RuntimeError(f"{name} must be true or false.")


def _parse_optional_int_env(name: str) -> int | None:
    raw = os.getenv(name, "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a numeric Telegram chat ID.") from exc


# Deployment kill switch. Persistent group/thread IDs and UX choices are
# stored in MongoDB after /supportsetup validates the private forum group.
NEW_TOPIC_SUPPORT_ENABLED = _parse_bool_env("NEW_TOPIC_SUPPORT_ENABLED", False)
SUPPORT_GROUP_ID = _parse_optional_int_env("SUPPORT_GROUP_ID")
# Destructive legacy migration is never part of ordinary startup. Operators
# may opt in for one controlled boot only, then remove this variable.
RUN_REAL_LAUNCH_RESET_ONCE = _parse_bool_env("RUN_REAL_LAUNCH_RESET_ONCE", False)

# Optional MyJio + Jio STB fulfillment bridge. The hosted bot and the local
# Windows worker share only an encrypted Mongo queue. Keeping the switch off
# preserves the normal manual-delivery flow even when a plan is configured.
JIO_AUTOMATION_ENABLED = _parse_bool_env("JIO_AUTOMATION_ENABLED", False)
JIO_AUTOMATION_ENCRYPTION_KEY = os.getenv(
    "JIO_AUTOMATION_ENCRYPTION_KEY", ""
).strip()
# Supplier credentials are confined to this OTT project. Prefer a dedicated
# key; an existing project encryption key allows a non-destructive rollout.
SUPPLIER_API_ENCRYPTION_KEY = (
    os.getenv("SUPPLIER_API_ENCRYPTION_KEY", "").strip()
    or TELEGRAM_SESSION_ENCRYPTION_KEY or JIO_AUTOMATION_ENCRYPTION_KEY
)

# Public purchaser API is an optional, separate non-polling service. It uses
# the main OTT user wallet and shop prices; it has no reseller balance.
SHOP_PUBLIC_API_ENABLED = _parse_bool_env("SHOP_PUBLIC_API_ENABLED", False)
STOREFRONTS_ENABLED = _parse_bool_env("STOREFRONTS_ENABLED", False)
STOREFRONT_RUNTIME_ENABLED = _parse_bool_env("STOREFRONT_RUNTIME_ENABLED", False)
# Configuration controls only. This does NOT enable native account processing.
TELEGRAM_STOCK_SECURITY_CONTROLS_ENABLED = _parse_bool_env(
    "TELEGRAM_STOCK_SECURITY_CONTROLS_ENABLED", False
)
# Explicit review/hold admission only; it does not start account processing.
TELEGRAM_STOCK_SECURITY_ADMISSION_ENABLED = _parse_bool_env(
    "TELEGRAM_STOCK_SECURITY_ADMISSION_ENABLED", False
)
# Separate key: never make reseller-token access depend on a supplier vault key.
STOREFRONT_TOKEN_KEY = os.getenv("STOREFRONT_TOKEN_KEY", "").strip()
SHOP_PUBLIC_API_ENCRYPTION_KEY = (
    os.getenv("SHOP_PUBLIC_API_ENCRYPTION_KEY", "").strip()
    or SUPPLIER_API_ENCRYPTION_KEY
)
SHOP_PUBLIC_API_RATE_LIMIT = _parse_optional_positive_int("SHOP_PUBLIC_API_RATE_LIMIT") or 60
if SHOP_PUBLIC_API_RATE_LIMIT > 600:
    raise RuntimeError("SHOP_PUBLIC_API_RATE_LIMIT must be at most 600 per minute.")


def validate_shop_api_base_url(value: str) -> str:
    """Accept a public HTTPS origin for customer links, never private hosts."""
    if not isinstance(value, str):
        raise RuntimeError("SHOP_PUBLIC_API_BASE_URL must be a public HTTPS origin.")
    if not value.strip():
        return ""
    try:
        parsed = urlsplit(value.strip())
        host = parsed.hostname or ""
        if (
            parsed.scheme != "https" or not host or parsed.username or parsed.password
            or parsed.query or parsed.fragment or parsed.path not in {"", "/"}
            or parsed.port not in {None, 443} or any(c.isspace() for c in value)
            or host.endswith((".localhost", ".local", ".internal", ".railway.internal"))
            or host in {"localhost", "0.0.0.0"}
        ):
            raise ValueError
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            if "." not in host or not re.fullmatch(r"[a-zA-Z0-9.-]+", host) or ".." in host:
                raise ValueError from None
        else:
            if not address.is_global:
                raise ValueError
    except ValueError:
        raise RuntimeError("SHOP_PUBLIC_API_BASE_URL must be a public HTTPS origin.") from None
    return value.strip().rstrip("/")


SHOP_PUBLIC_API_BASE_URL = validate_shop_api_base_url(os.getenv("SHOP_PUBLIC_API_BASE_URL", ""))
JIO_AUTOMATION_POLL_SECONDS = (
    _parse_optional_positive_int("JIO_AUTOMATION_POLL_SECONDS") or 2
)
JIO_OTP_TIMEOUT_SECONDS = (
    _parse_optional_positive_int("JIO_OTP_TIMEOUT_SECONDS") or 300
)
JIO_JOB_TIMEOUT_SECONDS = (
    _parse_optional_positive_int("JIO_JOB_TIMEOUT_SECONDS") or 1800
)

# Private Railway service used by the separate reseller bot. The gateway is
# disabled unless explicitly enabled and every internal request is signed.
RESELLER_GATEWAY_ENABLED = _parse_bool_env("RESELLER_GATEWAY_ENABLED", False)
INTERNAL_API_SHARED_SECRET = os.getenv("INTERNAL_API_SHARED_SECRET", "").strip()
INTERNAL_API_MAX_CLOCK_SKEW_SECONDS = (
    _parse_optional_positive_int("INTERNAL_API_MAX_CLOCK_SKEW_SECONDS") or 60
)

# Optional dead-man heartbeat (for example Healthchecks.io/Uptime Kuma push).
# This is an outbound GET, so the Telegram worker needs no public web server.
UPTIME_HEARTBEAT_URL = os.getenv("UPTIME_HEARTBEAT_URL", "").strip()
UPTIME_HEARTBEAT_INTERVAL_SECONDS = (
    _parse_optional_positive_int("UPTIME_HEARTBEAT_INTERVAL_SECONDS") or 300
)


def _parse_admin_ids(raw_value: str) -> list[int]:
    """Parse a comma-separated admin list without crashing the whole service."""
    admin_ids = []
    for value in raw_value.split(","):
        value = value.strip()
        if not value:
            continue
        try:
            admin_ids.append(int(value))
        except ValueError as exc:
            raise RuntimeError(
                "SUPER_ADMIN_IDS must contain comma-separated numeric Telegram user IDs."
            ) from exc
    return admin_ids


SUPER_ADMIN_IDS = _parse_admin_ids(os.getenv("SUPER_ADMIN_IDS", ""))

# --- MongoDB ---
_MONGO_URI_ENV = (
    os.getenv("MONGO_URI", "").strip()
    or os.getenv("MONGO_URL", "").strip()
)
MONGO_URI = _MONGO_URI_ENV or "mongodb://localhost:27017"
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "ott_bot").strip()

# --- Razorpay automatic INR payments ---
# Server-only credentials. They must never be entered in the Telegram admin UI
# or stored in MongoDB, where staff exports/backups could expose them.
RAZORPAY_KEY_ID = os.getenv("RAZORPAY_KEY_ID", "").strip()
RAZORPAY_KEY_SECRET = os.getenv("RAZORPAY_KEY_SECRET", "").strip()
RAZORPAY_API_BASE = "https://api.razorpay.com/v1"

# --- Timezone / Locale ---
TIMEZONE = "Asia/Kolkata"
DEFAULT_CURRENCY = "INR"
DEFAULT_CURRENCY_SYMBOL = "₹"
DEFAULT_LANGUAGE = "hi"

# --- Rate limiting ---
RATE_LIMIT_MESSAGES = 5
RATE_LIMIT_WINDOW_SECONDS = 60

# --- Force-join cache ---
FORCE_JOIN_CACHE_SECONDS = 300  # 5 minutes

# --- Crypto (USDT) verification ---
# Hardcoded OFFICIAL contract addresses — never trust a user-supplied contract.
USDT_CONTRACTS = {
    "TRC20": "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",  # Tron mainnet official USDT
    "BEP20": "0x55d398326f99059fF775485246999027B3197955",  # BNB Smart Chain official USDT
    "ERC20": "0xdAC17F958D2ee523a2206206994597C13D831ec7",  # Ethereum mainnet official USDT
    "SOLANA": "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # Solana mainnet official USDT (SPL mint)
}
USDT_DECIMALS = {
    "TRC20": 6,
    "BEP20": 18,
    "ERC20": 6,
    "SOLANA": 6,
}

# Legacy on-chain fallback must match to one USDT micro-unit. The old 0.02
# tolerance could approve a visibly underpaid order.
USDT_AMOUNT_TOLERANCE = 0.000001

MIN_CONFIRMATIONS = {
    "TRC20": 19,
    "BEP20": 15,
    "ERC20": 12,
    # Solana doesn't expose a numeric confirmation depth the way EVM/Tron do —
    # utils/crypto_verify.py::_verify_solana instead gates on the RPC's own
    # confirmationStatus == "finalized" and reports back confirmations=1 once
    # that's true (0 otherwise), so this just needs to be "1" for the shared
    # `result.confirmations < MIN_CONFIRMATIONS[network]` check in
    # verify_transaction() to mean the same thing here as elsewhere.
    "SOLANA": 1,
}

# Etherscan API v2. The free key supports Ethereum/ERC20; BSC access may
# require a paid Etherscan plan, so BEP20 verification uses BNB Chain's
# official JSON-RPC endpoint below instead.
ETHERSCAN_API_KEY = os.getenv("ETHERSCAN_API_KEY", "")
ETHERSCAN_API_BASE = "https://api.etherscan.io/v2/api"
CHAIN_IDS = {
    "ERC20": 1,
    "BEP20": 56,
}

# Official BNB Smart Chain JSON-RPC. Keyless and sufficient for checking a
# specific transaction receipt, Transfer log, block depth, token contract,
# and recipient. Operators can override it with a private provider if needed.
BSC_RPC_URL = os.getenv("BSC_RPC_URL", "https://bsc-dataseed.bnbchain.org")
# The official public endpoint is suitable for receipt checks but currently
# rejects filtered eth_getLogs calls for busy exchange deposit addresses.
# Keep log polling on its own overridable, read-only RPC endpoint so automatic
# BEP20 detection can watch the address without waiting for Binance to credit it.
BSC_LOG_RPC_URL = os.getenv("BSC_LOG_RPC_URL", "https://bsc.publicnode.com")
BSC_LOG_SCAN_BLOCKS = _parse_optional_positive_int("BSC_LOG_SCAN_BLOCKS") or 2400
BSC_AUTO_CONFIRMATIONS = _parse_optional_positive_int("BSC_AUTO_CONFIRMATIONS") or 1

# TronScan public API
TRONSCAN_API_KEY = os.getenv("TRONSCAN_API_KEY", "")
TRONSCAN_API_BASE = "https://apilist.tronscanapi.com/api"

# Solana JSON-RPC endpoint — unlike Etherscan/TronScan, Solana's own RPC is
# free/keyless and sufficient for what utils/crypto_verify.py needs
# (getTransaction + getSignatureStatuses), so no separate paid explorer API
# key is required. Still overridable via env var for a private/paid RPC
# (public mainnet-beta is rate-limited and can be flaky under load).
SOLANA_RPC_URL = os.getenv("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")

# --- Binance API (Phase 1: automatic payment detection) ---
# Read-only API key/secret — deposit-history permission ONLY, no trade/withdraw.
# Kept in env vars (never in DB/admin UI) since these are live exchange credentials.
BINANCE_API_KEY = os.getenv("BINANCE_API_KEY", "")
BINANCE_API_SECRET = os.getenv("BINANCE_API_SECRET", "")
BINANCE_API_BASE = "https://api.binance.com"


def validate_runtime_config() -> None:
    """Fail before polling when mandatory/paired deployment values are unsafe.

    Optional integrations may be entirely absent. Partially configured secret
    groups fail with variable names so Railway logs point to the exact fix.
    Razorpay is intentionally outside this validator.
    """
    errors: list[str] = []
    if not BOT_TOKEN:
        errors.append("BOT_TOKEN is required")
    if not _MONGO_URI_ENV:
        errors.append("MONGO_URI (or MONGO_URL) must be explicitly configured")
    if not MONGO_DB_NAME or not re.fullmatch(r"[A-Za-z0-9_.-]+", MONGO_DB_NAME):
        errors.append("MONGO_DB_NAME must contain only letters, numbers, dot, underscore or hyphen")
    if not SUPER_ADMIN_IDS or any(type(value) is not int or value <= 0 for value in SUPER_ADMIN_IDS):
        errors.append("SUPER_ADMIN_IDS must contain at least one positive Telegram user ID")
    if UPTIME_HEARTBEAT_URL and not UPTIME_HEARTBEAT_URL.startswith(("https://", "http://")):
        errors.append("UPTIME_HEARTBEAT_URL must start with https:// or http://")

    binance_values = [bool(BINANCE_API_KEY), bool(BINANCE_API_SECRET)]
    if any(binance_values) and not all(binance_values):
        errors.append("BINANCE_API_KEY and BINANCE_API_SECRET must be configured together")

    telegram_values = [
        bool(TELEGRAM_API_ID),
        bool(TELEGRAM_API_HASH),
        bool(TELEGRAM_SESSION_ENCRYPTION_KEY),
    ]
    if any(telegram_values) and not all(telegram_values):
        errors.append(
            "API_ID, API_HASH and TELEGRAM_SESSION_ENCRYPTION_KEY must be configured together"
        )
    elif all(telegram_values):
        try:
            from cryptography.fernet import Fernet

            Fernet(TELEGRAM_SESSION_ENCRYPTION_KEY.encode("ascii"))
        except Exception:
            errors.append("TELEGRAM_SESSION_ENCRYPTION_KEY must be a valid Fernet key")

    if YOUTUBE_FAMILY_ENCRYPTION_KEY:
        try:
            from cryptography.fernet import Fernet

            Fernet(YOUTUBE_FAMILY_ENCRYPTION_KEY.encode("ascii"))
        except Exception:
            errors.append("YOUTUBE_FAMILY_ENCRYPTION_KEY must be a valid Fernet key")

    if JIO_AUTOMATION_ENABLED:
        if not JIO_AUTOMATION_ENCRYPTION_KEY:
            errors.append(
                "JIO_AUTOMATION_ENCRYPTION_KEY is required when JIO_AUTOMATION_ENABLED is true"
            )
        else:
            try:
                from cryptography.fernet import Fernet

                Fernet(JIO_AUTOMATION_ENCRYPTION_KEY.encode("ascii"))
            except Exception:
                errors.append("JIO_AUTOMATION_ENCRYPTION_KEY must be a valid Fernet key")

    if errors:
        raise RuntimeError("Invalid runtime configuration: " + "; ".join(errors))

# --- tx hash format validation regexes ---
TX_HASH_REGEX = {
    "TRC20": r"^[a-fA-F0-9]{64}$",
    "BEP20": r"^0x[a-fA-F0-9]{64}$",
    "ERC20": r"^0x[a-fA-F0-9]{64}$",
    # Base58 (Bitcoin/IPFS alphabet, excludes 0/O/I/l), no fixed length since a
    # signature with leading zero byte(s) encodes a few characters shorter
    # than the usual 87-88 — 64-90 comfortably covers every real Solana
    # transaction signature while still rejecting obvious garbage.
    "SOLANA": r"^[1-9A-HJ-NP-Za-km-z]{64,90}$",
}

# Sales stay OFF until child payment/action/support routing passes release tests.
STOREFRONT_CHECKOUT_ENABLED = os.getenv("STOREFRONT_CHECKOUT_ENABLED", "false").lower() == "true"

# --- Handler group numbers (1..15) to prevent cross-module callback collisions ---
class HandlerGroups:
    # Active support text must be inspected before the shared catalog text
    # router mutates/clears wizard state. Global gates remain earlier at -2/-1.
    SUPPORT_TEXT = 0
    START = 1
    CATALOG = 2
    USER = 3
    SUPPORT = 4
    WALLET = 5
    ADMIN_PANEL = 6
    ADMIN_SERVICES = 7
    ADMIN_ORDERS = 8
    ADMIN_SETTINGS = 9
    ADMIN_USERS = 10
    ADMIN_BROADCAST = 11
    ADMIN_ANALYTICS = 12
    ADMIN_COUPONS = 13
    ADMIN_COMBOS = 14
    ADMIN_WALLET = 15
    ADMIN_CATEGORIES = 16
    ADMIN_GIFTS = 17
    ADMIN_PAYMENTS = 18
    ADMIN_SECURITY = 19
    ADMIN_TICKETS = 20
    ADMIN_BACKUP = 21
    ADMIN_NOTIFICATIONS = 22
    PROFILE = 23
    QR_SCAN = 24
    ADMIN_QR_SCAN = 25
    ADMIN_STAFF = 26
    ADMIN_STOCK_VAULT = 27
    ADMIN_TELEGRAM_ACCOUNTS = 28
    TELEGRAM_ACCOUNTS = 29
    ADMIN_BUSINESS = 30
    # Runs after every existing transactional media handler so payment/order
    # screenshots get first ownership and cannot leak into support topics.
    SUPPORT_MEDIA = 31
    REFERRALS = 32
    ADMIN_REFERRALS = 33
    ADMIN_YOUTUBE_FAMILY = 34
    YOUTUBE_FAMILY = 35
    ASSISTED_ACCESS = 36
    ADMIN_SUPPLIERS = 37
    STOREFRONTS = 38
