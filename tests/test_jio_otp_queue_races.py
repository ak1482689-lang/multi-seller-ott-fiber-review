"""OTP queue routing and delayed-write regressions; no live MongoDB or ADB."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import mongomock
import pytest

from handlers import jio_automation


def job(**fields):
    now = datetime.now(timezone.utc)
    return {
        "_id": "active-old", "order_id": "ORD-OLD", "user_id": 123,
        "created_at": now - timedelta(hours=1), "state": "awaiting_customer_otp",
        "otp_request_confirmed": True, "otp_generation": 3,
        "mobile_ciphertext": "synthetic-mobile", "otp_expires_at": now + timedelta(minutes=4),
        "otp_expiry_requeues": 0, "invalid_otp_entries_total": 4, "otp_hold_count": 1,
        **fields,
    }


class Jobs:
    """Use Mongo selectors against memory, replacing the snapshot before a write."""

    def __init__(self, *documents, before_write=None):
        self.collection = mongomock.MongoClient(tz_aware=True).db.jobs
        self.collection.insert_many(deepcopy(documents))
        self.before_write = before_write
        self.writes = []

    async def find_one(self, selector, *args, **kwargs):
        return self.collection.find_one(selector, *args, **kwargs)

    async def update_one(self, selector, patch, *args, **kwargs):
        self.writes.append((deepcopy(selector), deepcopy(patch)))
        if self.before_write is not None:
            callback, self.before_write = self.before_write, None
            callback(self.collection)
        return self.collection.update_one(selector, patch, *args, **kwargs)


def message_context(awaiting=None):
    message = SimpleNamespace(text="123456", reply_text=AsyncMock(), delete=AsyncMock())
    context = SimpleNamespace(user_data={"awaiting": awaiting},
                              bot=SimpleNamespace(send_message=AsyncMock()))
    update = SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message)
    return update, context


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["awaiting_customer_otp", "awaiting_customer_resend", "otp_retry_hold", "ready_verify_otp"])
async def test_explicit_child_job_scope_never_consumes_other_store_job(monkeypatch, state):
    own = job(_id="own-store", state="completed")
    other = job(_id="another-store", state=state, created_at=datetime.now(timezone.utc))
    jobs = Jobs(own, other)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    update, context = message_context("jio_otp:another-store")
    assert not await jio_automation.maybe_handle_jio_otp(update, context,
        "jio_otp:another-store", scoped_job_id="own-store")
    assert not jobs.writes
    assert jobs.collection.find_one({"_id": "another-store"})["state"] == state


@pytest.mark.asyncio
async def test_explicit_child_job_scope_submits_only_own_confirmed_request(monkeypatch):
    jobs = Jobs(job(_id="own-store"), job(_id="another-store", created_at=datetime.now(timezone.utc)))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "encrypt_secret", lambda _: "synthetic-code")
    update, context = message_context()
    assert await jio_automation.maybe_handle_jio_otp(update, context, scoped_job_id="own-store")
    assert jobs.collection.find_one({"_id": "own-store"})["state"] == "ready_verify_otp"
    assert jobs.collection.find_one({"_id": "another-store"})["state"] == "awaiting_customer_otp"


@pytest.mark.asyncio
async def test_main_plain_otp_cannot_consume_child_store_job(monkeypatch):
    jobs = Jobs(job(storefront_bot_id=123456, storefront_quote_id="a" * 32))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    update, context = message_context("jio_otp:active-old")
    assert not await jio_automation.maybe_handle_jio_otp(update, context, "jio_otp:active-old")
    assert not jobs.writes


@pytest.mark.asyncio
@pytest.mark.parametrize("competitor", [
    {"state": "awaiting_customer_resend"},
    {"state": "awaiting_customer_otp", "otp_expires_at": datetime(2020, 1, 1, tzinfo=timezone.utc)},
    {"state": "awaiting_customer_otp", "otp_request_confirmed": False},
    {"state": "awaiting_customer_otp", "failure_code": "provider_request_failed"},
    {"state": "otp_retry_hold"},
])
@pytest.mark.parametrize("stale_context", [False, True])
async def test_confirmed_live_order_wins_over_newer_parked_or_stale_prompt(
    monkeypatch, competitor, stale_context,
):
    newer = job(_id="newer-parked", order_id="ORD-NEW", created_at=datetime.now(timezone.utc),
                **competitor)
    jobs = Jobs(job(), newer)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "encrypt_secret", lambda _: "synthetic-code")
    awaiting = "jio_otp:newer-parked" if stale_context else None
    update, context = message_context(awaiting)

    assert await jio_automation.maybe_handle_jio_otp(update, context, awaiting) is True

    saved = jobs.collection.find_one({"_id": "active-old"})
    assert saved["state"] == "ready_verify_otp" and saved["otp_ciphertext"] == "synthetic-code"
    assert saved["invalid_otp_entries_total"] == 4 and saved["otp_hold_count"] == 1
    assert jobs.collection.find_one({"_id": "newer-parked"})["state"] == newer["state"]
    context.bot.send_message.assert_awaited_once()
    update.message.delete.assert_awaited_once()
    update.message.reply_text.assert_not_awaited()


@pytest.mark.asyncio
async def test_live_order_lookup_does_not_select_reseller_or_foreign_customer(monkeypatch):
    own = job(state="awaiting_customer_resend")
    jobs = Jobs(own, job(_id="reseller", job_source="reseller_gateway"),
                job(_id="foreign", user_id=999))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    encrypt = Mock()
    monkeypatch.setattr(jio_automation, "encrypt_secret", encrypt)
    update, context = message_context()
    assert await jio_automation.maybe_handle_jio_otp(update, context) is True
    assert "fresh Jio OTP can be requested" in update.message.reply_text.await_args.args[0]
    assert "expired" not in update.message.reply_text.await_args.args[0]
    encrypt.assert_not_called()
    assert not jobs.writes


@pytest.mark.asyncio
@pytest.mark.parametrize("branch", ["first_expiry", "second_expiry", "encryption_failure", "submit"])
@pytest.mark.parametrize("change", [
    {"otp_generation": 4},
    {"mobile_ciphertext": "replacement-mobile"},
    {"otp_expires_at": datetime(2099, 1, 1, tzinfo=timezone.utc)},
    {"otp_expiry_requeues": 1},
    {"otp_request_confirmed": False},
    {"failure_code": "provider_request_failed"},
    {"state": "completed"},
])
async def test_delayed_otp_write_cannot_change_replaced_customer_window(monkeypatch, branch, change):
    expiry = (datetime.now(timezone.utc) - timedelta(seconds=1)
              if "expiry" in branch else datetime.now(timezone.utc) + timedelta(minutes=4))
    resend_count = 1 if branch == "second_expiry" else 0
    # Each parametrized field must genuinely differ from the loaded snapshot.
    if change == {"otp_expiry_requeues": 1} and resend_count == 1:
        change = {"otp_expiry_requeues": 2}
    document = job(otp_expires_at=expiry, otp_expiry_requeues=resend_count)
    jobs = Jobs(document, before_write=lambda collection: collection.update_one(
        {"_id": document["_id"]}, {"$set": change},
    ))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    encrypt = Mock(side_effect=ValueError("synthetic encryption unavailable")) if branch == "encryption_failure" else Mock(return_value="synthetic-code")
    monkeypatch.setattr(jio_automation, "encrypt_secret", encrypt)
    update, context = message_context("jio_otp:active-old")

    assert await jio_automation.maybe_handle_jio_otp(update, context, "jio_otp:active-old") is True

    saved = jobs.collection.find_one({"_id": document["_id"]})
    for key, value in change.items():
        assert saved[key] == value
    assert saved["state"] == change.get("state", "awaiting_customer_otp")
    assert saved["invalid_otp_entries_total"] == 4 and saved["otp_hold_count"] == 1
    assert "otp_idle_cleanup_pending" not in saved and "otp_ciphertext" not in saved
    assert "This OTP request changed" in update.message.reply_text.await_args.args[0]
    assert "reply_markup" not in update.message.reply_text.await_args.kwargs
    assert context.user_data["awaiting"] is None
    context.bot.send_message.assert_not_awaited()
    update.message.delete.assert_not_awaited()
    assert len(jobs.writes) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("branch", "expected_state", "message_fragment"), [
    ("first_expiry", "awaiting_customer_resend", "That OTP expired"),
    ("second_expiry", "manual_review", "second Jio OTP window"),
    ("encryption_failure", "manual_review", "Secure OTP storage is unavailable"),
])
async def test_unchanged_window_transition_announces_only_durable_outcome(
    monkeypatch, branch, expected_state, message_fragment,
):
    expiry = (datetime.now(timezone.utc) - timedelta(seconds=1)
              if "expiry" in branch else datetime.now(timezone.utc) + timedelta(minutes=4))
    jobs = Jobs(job(otp_expires_at=expiry, otp_expiry_requeues=int(branch == "second_expiry")))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "encrypt_secret", Mock(side_effect=ValueError("synthetic unavailable")))
    update, context = message_context("jio_otp:active-old")
    assert await jio_automation.maybe_handle_jio_otp(update, context, "jio_otp:active-old") is True
    saved = jobs.collection.find_one({"_id": "active-old"})
    assert saved["state"] == expected_state
    assert saved["otp_idle_cleanup_pending"] is True
    assert saved["invalid_otp_entries_total"] == 4 and saved["otp_hold_count"] == 1
    assert message_fragment in update.message.reply_text.await_args.args[0]
    assert context.user_data["awaiting"] is None


@pytest.mark.asyncio
async def test_direct_expiry_park_rejects_stale_generation_and_keeps_new_expiry(monkeypatch):
    old = job(otp_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
    fresh = job(otp_generation=4)
    jobs = Jobs(fresh)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    assert await jio_automation._park_for_customer_resend(old, datetime.now(timezone.utc), "stale expiry") is False
    assert jobs.collection.find_one({"_id": "active-old"})["state"] == "awaiting_customer_otp"


@pytest.mark.asyncio
async def test_ordinary_chat_still_avoids_all_queue_reads(monkeypatch):
    jobs = SimpleNamespace(find_one=AsyncMock(), update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    update, context = message_context()
    update.message.text = "Show me the catalog"
    assert await jio_automation.maybe_handle_jio_otp(update, context) is False
    jobs.find_one.assert_not_awaited()
    jobs.update_one.assert_not_awaited()
