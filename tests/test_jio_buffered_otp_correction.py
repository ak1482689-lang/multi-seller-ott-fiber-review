"""Synthetic correction replies, ownership races and one-message rejection UX."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from handlers import jio_automation as jio
from reseller_gateway import service

from tests.test_jio_early_rejection_notice import Jobs, job, notice_context


def reply(text="123456"):
    message = SimpleNamespace(text=text, reply_text=AsyncMock(), delete=AsyncMock())
    return SimpleNamespace(
        effective_user=SimpleNamespace(id=123), message=message
    ), SimpleNamespace(
        user_data={},
        bot=SimpleNamespace(send_message=AsyncMock()),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ["12345", "1234567", "1" * 80, "123 456", "１２３４５６"])
@pytest.mark.parametrize("clearing", [False, True])
async def test_wrong_length_or_non_ascii_numeric_never_reaches_support(monkeypatch, text, clearing):
    document = (
        job() if clearing else job(state="awaiting_customer_otp", otp_input_clear_pending=False)
    )
    jobs = Jobs(document)
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    encrypt = AsyncMock()
    monkeypatch.setattr(jio, "encrypt_secret", encrypt)
    update, context = reply(text)
    assert await jio.maybe_handle_jio_otp(update, context) is True
    assert "only the 6-digit" in update.message.reply_text.await_args.args[0]
    encrypt.assert_not_called()
    assert not jobs.writes
    context.bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_buffer_is_single_slot_and_never_overwrites_the_first_corrected_reply(monkeypatch):
    document = job()
    jobs = Jobs(document)
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    first = await jio._queue_otp_correction(document, "encrypted-one", datetime.now(UTC))
    # Use the exact stored BSON revision in the second attempt.
    current = jobs.collection.find_one({"_id": "synthetic-rejection"})
    assert first is not None
    assert await jio._queue_otp_correction(current, "encrypted-two", datetime.now(UTC)) is None
    assert jobs.collection.find_one({})["otp_correction_ciphertext"] == "encrypted-one"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"otp_generation": 4},
        {"mobile_ciphertext": "changed-phone"},
        {"otp_ciphertext": "new-attempt"},
        {"device_fencing_token": 18},
        {"lease_owner": "new-owner"},
        {"customer_cancelled_at": datetime.now(UTC)},
        {"state": "cancelled"},
        {"otp_request_confirmed": False},
    ],
)
async def test_buffer_cas_refuses_stale_owned_snapshot(monkeypatch, change):
    document = job()
    jobs = Jobs(
        document,
        before_claim=lambda col: col.update_one({"_id": document["_id"]}, {"$set": change}),
    )
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    assert await jio._queue_otp_correction(document, "encrypted-code", datetime.now(UTC)) is None
    assert "otp_correction_ciphertext" not in jobs.collection.find_one({})


@pytest.mark.parametrize(
    "change",
    [
        {"invalid_otp_entries_total": 3, "otp_rejection_event_key": "3:4"},
        {"invalid_otp_entries_total": 5, "otp_hold_count": 1, "otp_rejection_event_key": "3:6"},
        {"invalid_otp_entries_total": False},
        {"otp_hold_count": False},
        {"otp_request_confirmed": False},
        {"failure_code": "provider_request_unavailable"},
    ],
)
def test_hold_limit_or_unconfirmed_event_does_not_offer_correction(change):
    assert not jio._otp_rejection_metadata(job(**change), datetime.now(UTC))


@pytest.mark.asyncio
async def test_early_notice_then_late_waiting_phase_sends_only_one_message(monkeypatch):
    document = job()
    jobs = Jobs(document)
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio._notify_otp_rejection(context, document, datetime.now(UTC))
    jobs.collection.update_one(
        {"_id": document["_id"]},
        {
            "$set": {
                "state": "awaiting_customer_otp",
                "otp_input_clear_pending": False,
                "otp_retry_reason": "incorrect_otp",
                "prompt_generation": 2,
            }
        },
    )
    await jio._prompt_for_otp(context, jobs.collection.find_one({}), datetime.now(UTC))
    context.bot.send_message.assert_awaited_once()
    assert jobs.collection.find_one({})["prompt_generation"] == 3


@pytest.mark.asyncio
async def test_inflight_early_send_blocks_late_prompt_until_its_ack(monkeypatch):
    jobs = Jobs(
        job(
            state="awaiting_customer_otp",
            otp_input_clear_pending=False,
            otp_retry_reason="incorrect_otp",
            prompt_generation=2,
            otp_rejection_notice_lock_event_key="3:1",
            otp_rejection_notice_lock_until=datetime.now(UTC) + timedelta(minutes=1),
        )
    )
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio._prompt_for_otp(context, jobs.collection.find_one({}), datetime.now(UTC))
    context.bot.send_message.assert_not_awaited()
    # A failed/missing early send releases/expires its lock: late fallback works.
    jobs.collection.update_one({}, {"$unset": {"otp_rejection_notice_lock_until": ""}})
    await jio._prompt_for_otp(context, jobs.collection.find_one({}), datetime.now(UTC))
    context.bot.send_message.assert_awaited_once()


@pytest.mark.asyncio
async def test_reply_racing_requeue_is_accepted_without_another_customer_message(monkeypatch):
    document = job()

    def clear(col):
        col.update_one(
            {},
            {
                "$set": {
                    "state": "awaiting_customer_otp",
                    "otp_retry_reason": "incorrect_otp",
                    "otp_input_clear_pending": False,
                },
                "$unset": {"otp_ciphertext": ""},
            },
        )

    jobs = Jobs(document, before_claim=clear)
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio, "encrypt_secret", lambda _value: "encrypted-new-code")
    update, context = reply()
    assert await jio.maybe_handle_jio_otp(update, context) is True
    current = jobs.collection.find_one({})
    assert current["state"] == "ready_verify_otp"
    assert current["otp_ciphertext"] == "encrypted-new-code"
    assert current["otp_correction_requires_clear"] is True
    assert "otp_rejection_event_key" not in current


@pytest.mark.asyncio
async def test_gateway_buffers_and_idempotent_replay_keeps_owned_old_otp(monkeypatch):
    document = job(job_source="reseller_gateway")
    jobs = Jobs(document)
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(service, "encrypt_secret", lambda _value: "encrypted-correction")
    result = await service.submit_external_otp(
        document["order_id"],
        "123456",
        "correction-1",
        expected_otp_generation=3,
        expected_rejection_event_key="3:1",
    )
    assert result["status"] == "activating" and result["otp_correction_pending"] is True
    current = jobs.collection.find_one({})
    assert current["otp_ciphertext"] == document["otp_ciphertext"]
    assert current["lease_owner"] == document["lease_owner"]
    repeated = await service.submit_external_otp(document["order_id"], "123456", "correction-1")
    assert repeated["otp_correction_pending"] is True
    with pytest.raises(ValueError, match="otp_correction_pending"):
        await service.submit_external_otp(
            document["order_id"],
            "654321",
            "correction-2",
            expected_otp_generation=3,
            expected_rejection_event_key="3:1",
        )
    assert "123456" not in repr(jobs.writes) and "654321" not in repr(jobs.writes)
    assert "encrypted-correction" not in repr(result)


@pytest.mark.asyncio
@pytest.mark.parametrize("otp", ["12345", "1234567", "123 456", "１２３４５６"])
async def test_gateway_rejects_invalid_otp_before_any_database_write(monkeypatch, otp):
    jobs = SimpleNamespace(find_one=AsyncMock(), find_one_and_update=AsyncMock())
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    with pytest.raises(ValueError, match="invalid_otp"):
        await service.submit_external_otp("RO-SYNTHETIC", otp, "synthetic-key")
    jobs.find_one.assert_not_awaited()
    jobs.find_one_and_update.assert_not_awaited()


@pytest.mark.asyncio
async def test_lease_renewal_keeps_same_owned_correction_window_usable(monkeypatch):
    document = job()
    jobs = Jobs(
        document,
        before_claim=lambda col: col.update_one(
            {},
            {
                "$set": {
                    "lease_until": datetime.now(UTC) + timedelta(minutes=8),
                }
            },
        ),
    )
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    result = await jio._queue_otp_correction(document, "encrypted-renewal", datetime.now(UTC))
    assert result is not None
    assert result["otp_ciphertext"] == document["otp_ciphertext"]


@pytest.mark.asyncio
async def test_reply_racing_clear_and_early_notice_ack_does_not_need_retry_reason(monkeypatch):
    document = job()

    def clear_and_ack(col):
        col.update_one(
            {},
            {
                "$set": {
                    "state": "awaiting_customer_otp",
                    "otp_input_clear_pending": False,
                    "otp_rejection_notice_event_key": "3:1",
                    "prompt_generation": 3,
                },
                "$unset": {"otp_ciphertext": "", "otp_retry_reason": ""},
            },
        )

    jobs = Jobs(document, before_claim=clear_and_ack)
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio, "encrypt_secret", lambda _value: "encrypted-after-ack")
    update, context = reply()
    assert await jio.maybe_handle_jio_otp(update, context) is True
    current = jobs.collection.find_one({})
    assert current["state"] == "ready_verify_otp"
    assert current["otp_ciphertext"] == "encrypted-after-ack"
    assert current["otp_correction_requires_clear"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "expected",
    [
        {},
        {"expected_otp_generation": 2, "expected_rejection_event_key": "3:1"},
        {"expected_otp_generation": 3, "expected_rejection_event_key": "3:2"},
    ],
)
async def test_gateway_never_buffers_an_unbound_or_stale_correction(monkeypatch, expected):
    jobs = Jobs(job(job_source="reseller_gateway"))
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    with pytest.raises(ValueError, match="otp_state_changed"):
        await service.submit_external_otp("ORD-SYNTHETIC", "123456", "bound-key", **expected)
    assert not jobs.writes


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields, expected",
    [
        ({"otp_input_clear_pending": False}, "already being processed"),
        ({"state": "ready_stb"}, "already being processed"),
        ({"invalid_otp_entries_total": 3, "otp_rejection_event_key": "3:4"}, "temporary pause"),
        (
            {"invalid_otp_entries_total": 5, "otp_hold_count": 1, "otp_rejection_event_key": "3:6"},
            "limit was reached",
        ),
        ({"otp_correction_ciphertext": "encrypted-first-reply"}, "already saved securely"),
        ({"otp_expires_at": datetime.now(UTC) - timedelta(seconds=1)}, "already being processed"),
    ],
)
async def test_numeric_reply_belongs_to_jio_even_when_correction_is_not_allowed(
    monkeypatch,
    fields,
    expected,
):
    document = job(**fields)
    jobs = Jobs(document)
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    encrypt = AsyncMock()
    monkeypatch.setattr(jio, "encrypt_secret", encrypt)
    update, context = reply()
    assert await jio.maybe_handle_jio_otp(update, context) is True
    assert expected in update.message.reply_text.await_args.args[0]
    encrypt.assert_not_called()
    assert not jobs.writes


@pytest.mark.asyncio
@pytest.mark.parametrize("race_at", ["before_claim", "before_reread"])
async def test_early_ask_is_not_sent_after_a_corrected_code_has_been_buffered(monkeypatch, race_at):
    document = job()
    jobs = Jobs(
        document,
        **{
            race_at: lambda col: col.update_one(
                {},
                {
                    "$set": {
                        "otp_correction_ciphertext": "encrypted-queued-reply",
                    }
                },
            )
        },
    )
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    context = notice_context()
    await jio._notify_otp_rejection(context, document, datetime.now(UTC))
    context.bot.send_message.assert_not_awaited()
    assert "otp_rejection_notice_lock_until" not in jobs.collection.find_one({})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields",
    [
        {"otp_input_clear_pending": False},
        {"invalid_otp_entries_total": 3, "otp_rejection_event_key": "3:4"},
        {"invalid_otp_entries_total": 5, "otp_hold_count": 1, "otp_rejection_event_key": "3:6"},
    ],
)
async def test_explicit_support_never_relays_an_in_progress_or_locked_jio_code(monkeypatch, fields):
    from support import handlers
    from telegram.ext import ApplicationHandlerStop

    jobs = Jobs(job(**fields))
    monkeypatch.setattr(jio, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(
        handlers,
        "get_customer",
        AsyncMock(
            return_value={
                "support_session_active": True,
                "support_session_customer_requested": True,
            }
        ),
    )
    relay = AsyncMock()
    monkeypatch.setattr(handlers, "relay_customer_message", relay)
    update, context = reply()
    update.effective_message = update.message
    update.effective_chat = SimpleNamespace(type="private")
    with pytest.raises(ApplicationHandlerStop):
        await handlers.support_text_handler(update, context)
    relay.assert_not_awaited()
    update.message.reply_text.assert_awaited_once()
    assert not jobs.writes
