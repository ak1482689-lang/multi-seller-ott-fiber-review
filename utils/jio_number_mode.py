"""Secret-free control plane for the single shared OTT/reseller Jio queue."""

MODE_DOCUMENT_ID = "default"
MODE_LABELS = {"adb": "Normal Phone (MyJio / ADB)", "web": "Web API",
               "tv": "TV/STB (MyJio / OBS)"}
MODE_ALIASES = {"phone": "adb", "normal": "adb", "old": "adb", "adb": "adb",
                "api": "web", "web": "web", "tv": "tv", "new": "tv"}


def in_flight_number_filter() -> dict:
    """Fresh, unstarted queued orders may use the newly selected backend.

    Any started challenge, held order, resend window or TV step keeps its
    original backend. This query is checked while holding the device fence.
    """
    return {"$or": [
        {"state": {"$in": [
            "preparing", "awaiting_customer_otp", "awaiting_customer_resend",
            "ready_verify_otp", "ready_stb", "otp_retry_hold",
        ]}},
        {"state": "ready_request_otp", "number_backend": {"$exists": True}},
    ]}
