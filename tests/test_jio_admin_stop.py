"""Owner Jio emergency stop never silently refunds or loses paid orders."""
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from admin import orders
from tests.conftest import unwrap


class _Cursor:
    def __init__(self, jobs):
        self.jobs = jobs

    def sort(self, *_args):
        return self

    def limit(self, _limit):
        return self

    async def to_list(self, *, length):
        return self.jobs[:length]


@pytest.mark.asyncio
async def test_jio_stop_mobile_lookup_requires_full_exact_number(monkeypatch):
    jobs = [
        {"order_id": "ORD-1", "mobile_ciphertext": "right", "mobile_last4": "3210"},
        {"order_id": "RO-2", "mobile_ciphertext": "wrong", "mobile_last4": "3210"},
    ]
    collection = SimpleNamespace(find=Mock(return_value=_Cursor(jobs)))
    monkeypatch.setattr(orders, "jio_automation_jobs_col", lambda: collection)
    monkeypatch.setattr(orders, "decrypt_secret", lambda value: {
        "right": "9000100022", "wrong": "9000100019",
    }[value])

    assert await orders._active_jio_matches("9000100022") == [jobs[0]]
    query = collection.find.call_args.args[0]
    assert query["mobile_last4"] == "3210"
    assert "ready_stb" in query["state"]["$in"]


@pytest.mark.asyncio
async def test_owner_stop_fences_active_worker_without_refunding(monkeypatch):
    job = {
        "order_id": "RO-260929-0001", "job_source": "reseller_gateway",
        "state": "manual_review", "mobile_last4": "3210",
    }
    collection = SimpleNamespace(find_one_and_update=AsyncMock(return_value=job))
    monkeypatch.setattr(orders, "jio_automation_jobs_col", lambda: collection)
    query = SimpleNamespace(
        data="admin_jio_stop_confirm:RO-260929-0001",
        from_user=SimpleNamespace(id=123), answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )

    await unwrap(orders.jio_stop_confirm_callback)(
        SimpleNamespace(callback_query=query), SimpleNamespace(),
    )

    filt, patch = collection.find_one_and_update.await_args.args
    assert filt["order_id"] == "RO-260929-0001"
    assert "ready_stb" in filt["state"]["$in"]
    assert patch["$set"]["state"] == "manual_review"
    assert patch["$set"]["failure_code"] == "admin_stopped"
    assert {"otp_ciphertext", "lease_owner", "lease_until"} <= set(patch["$unset"])
    assert "mobile_ciphertext" not in patch["$unset"]
    assert "preserved" in query.edit_message_text.await_args.args[0]


@pytest.mark.asyncio
async def test_owner_stop_stale_button_does_not_change_order(monkeypatch):
    collection = SimpleNamespace(find_one_and_update=AsyncMock(return_value=None))
    monkeypatch.setattr(orders, "jio_automation_jobs_col", lambda: collection)
    query = SimpleNamespace(
        data="admin_jio_stop_confirm:ORD-OLD", from_user=SimpleNamespace(id=123),
        answer=AsyncMock(), edit_message_text=AsyncMock(),
    )

    await unwrap(orders.jio_stop_confirm_callback)(
        SimpleNamespace(callback_query=query), SimpleNamespace(),
    )

    assert "no change was made" in query.edit_message_text.await_args.args[0]
