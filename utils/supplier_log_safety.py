"""Keep query-authenticated supplier keys out of HTTP client diagnostics."""
import logging
import re

_QUERY_SECRET = re.compile(r"([?&](?:key|api_key)=)[^&\s\"'<>]+", re.IGNORECASE)
_TOKEN_SECRET = re.compile(
    r"\b(?:AK_|tgb_|brk_|sk_live_|vbr_live_|ch_live_|psk_|qamify_|zetocnik_|sk_|conn_)[A-Za-z0-9_.-]{8,}",
    re.IGNORECASE,
)
_HEADER_SECRET = re.compile(
    r"((?:Authorization\s*[:=]\s*[\"']?Bearer\s+|X-(?:API|Reseller)-Key\s*[:=]\s*[\"']?))[^\s\"',}]+",
    re.IGNORECASE,
)


class SupplierQuerySecretFilter(logging.Filter):
    def filter(self, record):
        message = record.getMessage()
        redacted = _QUERY_SECRET.sub(r"\1[REDACTED]", message)
        redacted = _HEADER_SECRET.sub(r"\1[REDACTED]", redacted)
        redacted = _TOKEN_SECRET.sub("[REDACTED]", redacted)
        if redacted != message:
            record.msg = redacted
            record.args = ()
        return True


def install_supplier_log_filters():
    # This preserves diagnostics; it does not globally silence other clients.
    for name in ("httpx", "httpcore", "httpcore.http11", "httpcore.http2", "httpcore.connection"):
        logger = logging.getLogger(name)
        if not any(isinstance(item, SupplierQuerySecretFilter) for item in logger.filters):
            logger.addFilter(SupplierQuerySecretFilter())
