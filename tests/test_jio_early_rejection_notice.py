"""Durable early wrong-OTP notices use only synthetic jobs and Telegram fakes."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import mongomock
import pytest

from handlers import jio_automation
from reseller_gateway import service
from tests.conftest import FakeCursor


def job(**fields):
    now = datetime.now(timezone.utc)
    now = now.replace(microsecond=(now.microsecond // 1000) * 1000)
    return {
        "_id": "synthetic-rejection", "order_id": "ORD-SYNTHETIC", "user_id": 123,
        "state": "ready_verify_otp", "otp_generation": 3, "otp_request_confirmed": True,
        "otp_rejection_event_key": "3:1", "otp_rejection_generation": 3,
        "otp_rejection_detected_at": now, "otp_input_clear_pending": True,
        "lease_owner": "synthetic-worker", "lease_until": now + timedelta(minutes=5),
        "device_fencing_token": 17, "otp_expires_at": now + timedelta(minutes=4),
        "job_expires_at": now + timedelta(minutes=10), "created_at": now,
        "invalid_otp_entries_total": 0, "otp_hold_count": 0,
        "otp_ciphertext": "SYNTHETIC_CODE_NOT_FOR_NOTICE",
        "mobile_ciphertext": "SYNTHETIC_PHONE_NOT_FOR_NOTICE", **fields,
    }


class Jobs:
    def __init__(self, document, *, before_claim=None, before_reread=None):
        self.collection = mongomock.MongoClient(tz_aware=True).db.jobs
        self.collection.insert_one(deepcopy(document))
        self.before_claim = before_claim
        self.before_reread = before_reread
        self.writes = []

    def find(self, selector):
        return FakeCursor(self.collection.find(selector))

    async def find_one(self, selector, *args, **kwargs):
        if self.before_reread is not None:
            callback, self.before_reread = self.before_reread, None
            callback(self.collection)
        return self.collection.find_one(selector, *args, **kwargs)

    async def find_one_and_update(self, selector, patch, **kwargs):
        self.writes.append((deepcopy(selector), deepcopy(patch)))
        if self.before_claim is not None:
            callback, self.before_claim = self.before_claim, None
            callback(self.collection)
        return self.collection.find_one_and_update(selector, patch, **kwargs)

    async def update_one(self, selector, patch):
        self.writes.append((deepcopy(selector), deepcopy(patch)))
        return self.collection.update_one(selector, patch)

    async def update_many(self, selector, patch):
        return self.collection.update_many(selector, patch)


def notice_context():
    return SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))


def test_gateway_exposes_only_the_three_safe_active_rejection_fields():
    result = service._public_state(job())
    assert result["status"] == "activating"
    assert {key: value for key, value in result.items() if key.startswith("otp_rejection")
            or key == "otp_input_clear_pending"} == {
        "otp_rejection_event_key": "3:1", "otp_rejection_generation": 3,
        "otp_input_clear_pending": True,
    }
    assert "SYNTHETIC_CODE_NOT_FOR_NOTICE" not in repr(result)
    assert "SYNTHETIC_PHONE_NOT_FOR_NOTICE" not in repr(result)
    assert "otp_rejection_detected_at" not in result
    assert "lease_owner" not in result


@pytest.mark.parametrize("fields", [
    {"state": "awaiting_customer_otp"}, {"state": "otp_retry_hold"},
    {"state": "manual_review"}, {"state": "ready_stb"}, {"state": "cancelled"},
    {"otp_input_clear_pending": False}, {"otp_input_clear_pending": 1},
    {"otp_rejection_generation": 4}, {"otp_rejection_generation": "3"},
    {"otp_generation": True}, {"otp_generation": "3"},
    {"otp_rejection_event_key": "2:1"}, {"otp_rejection_event_key": "3:0"},
    {"otp_rejection_event_key": "SYNTHETIC_SECRET"},
    {"customer_cancelled_at": datetime.now(timezone.utc)},
    {"customer_cancel_refund_pending": True}, {"lease_owner": ""},
    {"otp_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)},
    {"lease_until": datetime.now(timezone.utc) - timedelta(seconds=1)},
    {"otp_expires_at": None}, {"lease_until": None},
])
@pytest.mark.asyncio
async def test_stale_inactive_or_unowned_events_neither_export_nor_claim_a_notice(monkeypatch, fields):
    document = job(**fields)
    jobs = SimpleNamespace(find_one_and_update=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio_automation._notify_otp_rejection(context, document, datetime.now(timezone.utc))
    jobs.find_one_and_update.assert_not_awaited()
    context.bot.send_message.assert_not_awaited()
    result = service._public_state(document)
    assert "otp_rejection_event_key" not in result
    assert "otp_input_clear_pending" not in result


def test_absent_experimental_marker_does_not_change_gateway_metadata():
    document = job()
    for key in ("otp_rejection_event_key", "otp_rejection_generation", "otp_input_clear_pending"):
        document.pop(key)
    result = service._public_state(document)
    assert "otp_rejection_event_key" not in result
    assert "otp_rejection_generation" not in result
    assert "otp_input_clear_pending" not in result


@pytest.mark.asyncio
async def test_early_notice_is_restart_deduplicated_without_reopening_input_or_counters(monkeypatch):
    document = job()
    jobs = Jobs(document)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio_automation._notify_otp_rejection(context, document, datetime.now(timezone.utc))
    await jio_automation._notify_otp_rejection(
        notice_context(), jobs.collection.find_one({"_id": document["_id"]}), datetime.now(timezone.utc),
    )
    context.bot.send_message.assert_awaited_once()
    message = context.bot.send_message.await_args.kwargs["text"]
    assert "Incorrect Jio OTP" in message and "cleared in the background" in message
    assert "Re-enter the correct 6-digit Jio OTP now" in message
    assert "wait until the bot asks" not in message
    assert "Reply with" not in message and "OTP sent to" not in message
    assert "SYNTHETIC_" not in message
    saved = jobs.collection.find_one({"_id": document["_id"]})
    assert saved["otp_rejection_notice_event_key"] == "3:1"
    assert "otp_rejection_notice_lock_until" not in saved
    for field in ("state", "otp_ciphertext", "lease_owner", "lease_until",
                  "invalid_otp_entries_total", "otp_hold_count", "otp_generation"):
        assert saved[field] == document[field]
    assert "prompt_generation" not in saved


@pytest.mark.parametrize("fields", [
    {"otp_input_clear_pending": False}, {"state": "awaiting_customer_otp"},
    {"otp_generation": 4}, {"device_fencing_token": 18},
    {"lease_owner": "another-worker"}, {"customer_cancel_refund_pending": True},
])
@pytest.mark.parametrize("race_at", ["claim", "reread"])
@pytest.mark.asyncio
async def test_exact_snapshot_cas_rejects_changed_clear_generation_owner_or_fence(monkeypatch, fields, race_at):
    document = job()
    def change(collection):
        collection.update_one({"_id": document["_id"]}, {"$set": fields})
    jobs = Jobs(document, **{f"before_{race_at}": change})
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio_automation._notify_otp_rejection(context, document, datetime.now(timezone.utc))
    context.bot.send_message.assert_not_awaited()
    saved = jobs.collection.find_one({"_id": document["_id"]})
    assert "otp_rejection_notice_event_key" not in saved
    assert "otp_rejection_notice_lock_until" not in saved


@pytest.mark.asyncio
async def test_failed_send_releases_the_claim_and_logs_only_the_error_type(monkeypatch, caplog):
    document = job()
    jobs = Jobs(document)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    context.bot.send_message.side_effect = RuntimeError("SYNTHETIC_CODE_NOT_FOR_LOGS")
    await jio_automation._notify_otp_rejection(context, document, datetime.now(timezone.utc))
    saved = jobs.collection.find_one({"_id": document["_id"]})
    assert "otp_rejection_notice_event_key" not in saved
    assert "otp_rejection_notice_lock_until" not in saved
    assert "RuntimeError" in caplog.text
    assert "SYNTHETIC_CODE_NOT_FOR_LOGS" not in caplog.text
    context.bot.send_message.side_effect = None
    await jio_automation._notify_otp_rejection(context, saved, datetime.now(timezone.utc))
    assert jobs.collection.find_one({"_id": document["_id"]})["otp_rejection_notice_event_key"] == "3:1"


@pytest.mark.asyncio
async def test_next_wrong_entry_in_the_same_generation_gets_its_own_notice(monkeypatch):
    document = job()
    jobs = Jobs(document)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio_automation._notify_otp_rejection(context, document, datetime.now(timezone.utc))
    jobs.collection.update_one({"_id": document["_id"]}, {"$set": {
        "otp_rejection_event_key": "3:2", "invalid_otp_entries_total": 1,
    }})
    await jio_automation._notify_otp_rejection(
        context, jobs.collection.find_one({"_id": document["_id"]}), datetime.now(timezone.utc),
    )
    assert context.bot.send_message.await_count == 2
    assert jobs.collection.find_one({"_id": document["_id"]})["otp_rejection_notice_event_key"] == "3:2"


@pytest.mark.asyncio
async def test_new_rejection_does_not_inherit_the_previous_event_lock(monkeypatch):
    document = job()
    jobs = Jobs(document)
    jobs.collection.update_one({"_id": document["_id"]}, {"$set": {
        "otp_rejection_notice_lock_event_key": "3:1",
        "otp_rejection_notice_lock_until": datetime.now(timezone.utc) + timedelta(minutes=1),
        "otp_rejection_event_key": "3:2", "invalid_otp_entries_total": 1,
    }})
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio_automation._notify_otp_rejection(
        context, jobs.collection.find_one({"_id": document["_id"]}), datetime.now(timezone.utc),
    )
    context.bot.send_message.assert_awaited_once()
    saved = jobs.collection.find_one({"_id": document["_id"]})
    assert saved["otp_rejection_notice_event_key"] == "3:2"
    assert "otp_rejection_notice_lock_until" not in saved


@pytest.mark.asyncio
async def test_reconciler_discovers_an_early_notice_and_does_not_send_a_correction_prompt(monkeypatch):
    document = job()
    jobs = Jobs(document)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    context = notice_context()
    await jio_automation.reconcile_jio_automation_jobs(context)
    await jio_automation.reconcile_jio_automation_jobs(context)
    context.bot.send_message.assert_awaited_once()
    assert "cleared in the background" in context.bot.send_message.await_args.kwargs["text"]


@pytest.mark.asyncio
async def test_cleared_event_uses_only_the_existing_correction_prompt(monkeypatch):
    document = job(state="awaiting_customer_otp", otp_input_clear_pending=False,
                   otp_retry_reason="incorrect_otp", prompt_generation=2)
    jobs = Jobs(document)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio_automation._notify_otp_rejection(context, document, datetime.now(timezone.utc))
    await jio_automation._prompt_for_otp(context, document, datetime.now(timezone.utc))
    context.bot.send_message.assert_awaited_once()
    text = context.bot.send_message.await_args.kwargs["text"]
    assert "Re-enter the correct 6-digit" in text and "Clearing" not in text


@pytest.mark.asyncio
async def test_reseller_gateway_job_is_not_notified_by_the_ott_bot(monkeypatch):
    jobs = SimpleNamespace(find_one_and_update=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio_automation._notify_otp_rejection(
        context, job(job_source="reseller_gateway"), datetime.now(timezone.utc),
    )
    jobs.find_one_and_update.assert_not_awaited()
    context.bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_new_code_is_buffered_without_replacing_the_owned_attempt_while_clearing(monkeypatch):
    document = job()
    jobs = Jobs(document)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "encrypt_secret", lambda value: "synthetic-correction-cipher")
    message = SimpleNamespace(text="123456", reply_text=AsyncMock(), delete=AsyncMock())
    update = SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message)
    context = SimpleNamespace(user_data={"awaiting": None}, bot=SimpleNamespace(send_message=AsyncMock()))

    assert await jio_automation.maybe_handle_jio_otp(update, context) is True

    saved = jobs.collection.find_one({"_id": document["_id"]})
    assert saved["state"] == "ready_verify_otp"
    assert saved["otp_ciphertext"] == document["otp_ciphertext"]
    assert saved["otp_input_clear_pending"] is True
    assert saved["otp_correction_ciphertext"] == "synthetic-correction-cipher"
    assert saved["otp_correction_event_key"] == "3:1"
    assert saved["otp_correction_mobile_ciphertext"] == document["mobile_ciphertext"]
    assert saved["lease_owner"] == document["lease_owner"]
    assert saved["invalid_otp_entries_total"] == 0
    assert "123456" not in repr(jobs.writes)
