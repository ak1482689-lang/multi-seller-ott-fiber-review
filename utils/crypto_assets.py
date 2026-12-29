"""Supported Binance wallet-top-up assets and display helpers.

The option id is deliberately separate from Binance's coin/network pair:
the same coin can be received on several chains, while native coins such as
SOL and token deposits such as USDT on Solana share the same network code.
"""
from decimal import ROUND_DOWN, Decimal

CRYPTO_PAYMENT_OPTIONS: dict[str, dict] = {
    "BTC_BTC": {
        "asset": "BTC", "network": "BTC", "decimals": 8,
        "label": "₿ BTC · Bitcoin",
    },
    "ETH_ETH": {
        "asset": "ETH", "network": "ETH", "decimals": 8,
        "label": "🔷 ETH · Ethereum",
    },
    "SOL_SOL": {
        "asset": "SOL", "network": "SOL", "decimals": 6,
        "label": "🟣 SOL · Solana",
    },
    "BNB_BSC": {
        "asset": "BNB", "network": "BSC", "decimals": 6,
        "label": "🟡 BNB · BNB Smart Chain",
    },
    "LTC_LTC": {
        "asset": "LTC", "network": "LTC", "decimals": 6,
        "label": "⚪ LTC · Litecoin",
    },
    "USDT_SOL": {
        "asset": "USDT", "network": "SOL", "decimals": 4,
        "label": "🟢 USDT · Solana",
    },
    "USDT_ETH": {
        "asset": "USDT", "network": "ETH", "decimals": 4,
        "label": "🟢 USDT · Ethereum (ERC20)",
    },
    "USDT_BSC": {
        "asset": "USDT", "network": "BSC", "decimals": 4,
        "label": "🟢 USDT · BNB Smart Chain (BEP20)",
    },
    "USDC_SOL": {
        "asset": "USDC", "network": "SOL", "decimals": 4,
        "label": "🔵 USDC · Solana",
    },
    "USDC_ETH": {
        "asset": "USDC", "network": "ETH", "decimals": 4,
        "label": "🔵 USDC · Ethereum (ERC20)",
    },
    "USDC_BSC": {
        "asset": "USDC", "network": "BSC", "decimals": 4,
        "label": "🔵 USDC · BNB Smart Chain (BEP20)",
    },
}

BINANCE_PAY_OPTION = {
    "asset": "USDT", "network": "BINANCE_PAY", "decimals": 4,
    "label": "🟡 USDT · Binance Pay",
}


BINANCE_NETWORK_ALIASES = {
    "BTC": "BTC",
    "ETH": "ETH", "ERC20": "ETH",
    "SOL": "SOL", "SOLANA": "SOL",
    "BSC": "BSC", "BNB": "BSC", "BEP20": "BSC",
    "LTC": "LTC",
    "TRX": "TRX", "TRC20": "TRX",
}


def canonical_binance_network(value: str | None) -> str:
    raw = str(value or "").strip().upper()
    return BINANCE_NETWORK_ALIASES.get(raw, raw)


def enabled_crypto_payment_options(settings: dict) -> dict[str, dict]:
    configured = settings.get("binance_payment_assets", {})
    return {
        option_id: option
        for option_id, option in CRYPTO_PAYMENT_OPTIONS.items()
        if configured.get(option_id, True)
    }


def selectable_crypto_payment_options(settings: dict) -> dict[str, dict]:
    """Show configured Pay only while no known access restriction is active."""
    from utils.binance_api import pay_access_restricted

    options = enabled_crypto_payment_options(settings)
    if (settings.get("binance_pay_enabled") and str(settings.get("binance_pay_id") or "").strip()
            and not pay_access_restricted()):
        options["BINANCE_PAY"] = BINANCE_PAY_OPTION
    return options


def onchain_payment_options_by_asset(options: dict) -> dict[str, dict]:
    """Group currently selectable on-chain routes without inventing support."""
    grouped = {}
    for option_id, option in options.items():
        if option.get("network") != "BINANCE_PAY":
            grouped.setdefault(option["asset"], {})[option_id] = option
    return grouped


def display_network_label(network: str, asset: str = "USDT") -> str:
    """Use the selected network name, including legacy manual USDT routes."""
    labels = {
        "BEP20": "BNB Smart Chain (BEP20)",
        "BSC": "BNB Smart Chain (BEP20)",
        "ERC20": "Ethereum (ERC20)",
        "ETH": "Ethereum (ERC20)",
        "TRC20": "Tron (TRC20)",
        "TRX": "Tron (TRC20)",
        "SOL": "Solana",
        "BINANCE_PAY": "Binance Pay",
    }
    return f"{asset} · {labels.get(str(network).upper(), network)}"


def format_crypto_amount(amount, asset: str, decimals: int | None = None) -> str:
    decimals = 4 if decimals is None else int(decimals)
    quantum = Decimal(1).scaleb(-decimals)
    value = Decimal(str(amount)).quantize(quantum, rounding=ROUND_DOWN)
    rendered = format(value, "f").rstrip("0").rstrip(".")
    return f"{rendered or '0'} {asset}"


def asset_option(option_id: str) -> dict | None:
    option = BINANCE_PAY_OPTION if option_id == "BINANCE_PAY" else CRYPTO_PAYMENT_OPTIONS.get(option_id)
    return {**option, "option_id": option_id} if option else None
