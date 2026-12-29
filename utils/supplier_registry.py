"""Pinned supplier integrations; labels never choose a credential destination."""
PROVIDER_BASE_URLS = {
    "prmaster": "https://bot.prmast.website/api/public/reseller",
    "excalibur": "https://arrsnetworkzone.in/api/v1",
    "canboso": "https://canboso.com/api/v2/telegram-buyer",
    "storebat": "https://ventetelegrambotrailway-production.up.railway.app/api/reseller",
    "prodseller": "https://prodseller.com/v1",
    "aitools": "https://bot.aitoolifystudio.io/api/reseller/v1",
    "qamify": "https://api.qamify.site/v1",
    "ggsoma": "https://ggsoma.store/api/partner/v1",
    "khommo": "https://api.khommo.vn/api/partner/v1",
    "stocklara": "https://ins2112131-fwf1.onrender.com/8f71aedd3494e042bb06408f50b7f938",
    "cupponhub": "https://cupponhub.shop/reseller/api",
    # No authentication will be attempted until a secure, verified endpoint exists.
    "somadeth": None,
    "zetocnik": None,
}
PROVIDER_LABELS = {
    "prmaster": "PRMaster · @prmastbot", "excalibur": "Excalibur · @ExcaliburTechBot",
    "canboso": "Canboso · Fat bunny API", "storebat": "storebat",
    "prodseller": "prodseller", "aitools": "aitools", "qamify": "qamify",
    "ggsoma": "ggsoma", "khommo": "khoMMO market", "stocklara": "stock lara",
    "cupponhub": "CupponHub · @Cupponbot",
    "somadeth": "Somadeth · HTTPS required", "zetocnik": "ai shop zetocnik · URL required",
}
INTEGRATION_BLOCKERS = {
    "khommo": "USDT funding credits the VND wallet, not CREDIT. Set an explicit VND-to-INR cost rate; successful purchase and recovery responses still need verification before enabling.",
    "stocklara": "Read-only catalog and balance checks are supported with the owner-declared USDT unit; the API does not expose currency. Purchase/recovery contracts still need verification. Automatic sale remains disabled.",
    "somadeth": "HTTPS API URL required. Authentication over the supplied HTTP endpoint is blocked.",
    "zetocnik": "Full HTTPS API/documentation URL required; /api/v2/docs alone does not identify the supplier.",
}
PARTNER_ADAPTER_KINDS = frozenset({"storebat", "prodseller", "aitools", "qamify"})
REFERENCE_PROVIDERS = PARTNER_ADAPTER_KINDS | {"canboso", "prmaster", "ggsoma", "cupponhub"}
REFERENCE_LOOKUP_PROVIDERS = frozenset({"storebat", "qamify", "ggsoma"})
AUTH_HEADERS = {"storebat": "X-Reseller-Key", "prodseller": "X-API-Key", "cupponhub": "X-API-Key"}
EXCLUSIVE_KEY_PREFIXES = {
    "tgb_": "canboso", "vbr_live_": "storebat", "psk_": "prodseller",
    "qamify_": "qamify", "brk_": "khommo", "zetocnik_": "zetocnik",
    "ch_live_": "cupponhub",
}

# This is the supplier's catalog/billing unit, not the currency customers see
# in the OTT shop and not necessarily the asset used to fund its wallet.
# Pending integrations may have an owner-declared setup unit here. Their
# explicit INTEGRATION_BLOCKERS still prohibit purchases. Stock Lara's observed
# read-only contract allows catalog/balance checks, not verified billing/recovery.
PROVIDER_COST_CURRENCIES = {
    "prmaster": "USD", "excalibur": "USD", "canboso": "USD",
    "storebat": "USD", "qamify": "USD", "ggsoma": "USD",
    "prodseller": "USDT", "aitools": "USDT", "stocklara": "USDT", "khommo": "VND",
    "cupponhub": "USDT",
}


def profile_defaults(kind):
    fields = {"currency": PROVIDER_COST_CURRENCIES.get(kind, "USD")}
    if kind == "khommo":
        fields.update(currency="VND", payment_mode="VND", crypto_only=True, vnd_inr_rate=None)
    if kind in INTEGRATION_BLOCKERS:
        fields["last_error_code"] = "supplier_contract_required"
    return fields
