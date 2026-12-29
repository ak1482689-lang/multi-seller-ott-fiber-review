"""Existing idle policy shared with terminal TV cleanup; in-memory only."""
from datetime import datetime, timedelta, timezone
from importlib import import_module

import mongomock
import pytest


NOW = datetime(2026, 11, 4, 12, tzinfo=timezone.utc)


@pytest.mark.parametrize("surface", ["shared", "legacy_worker"])
@pytest.mark.parametrize("state,expires,busy", [
    ("preparing", "missing", True),
    ("ready_request_otp", "missing", True),
    ("ready_verify_otp", "missing", True),
    ("ready_stb", "missing", True),
    ("otp_retry_hold", "missing", True),
    ("awaiting_customer_otp", "missing", True),
    ("awaiting_customer_otp", None, True),
    ("awaiting_customer_otp", "future", True),
    ("awaiting_customer_otp", "due", False),
    ("awaiting_customer_otp", "past", False),
    ("awaiting_customer_resend", "missing", False),
    ("manual_review", "missing", False),
    ("cancelled", "missing", False),
    ("completed", "missing", False),
])
def test_shared_and_legacy_global_idle_policy_preserve_busy_order_behavior(surface, state, expires, busy):
    jobs = mongomock.MongoClient(tz_aware=True).db.jobs
    record = {"_id": "synthetic-other-job", "state": state,
        "assigned_device_id": "other-device", "number_backend": "web"}
    if expires != "missing":
        record["otp_expires_at"] = {"future": NOW + timedelta(seconds=1),
            "due": NOW, "past": NOW - timedelta(seconds=1)}.get(expires)
    jobs.insert_one(record)
    if surface == "shared":
        query = import_module("utils.jio_customer_controls").idle_cleanup_busy_filter(NOW)
    else:
        query = import_module("workers.jio_stb_worker").JioWorker._idle_cleanup_busy_filter(NOW)
    assert (jobs.find_one(query) is not None) is busy
