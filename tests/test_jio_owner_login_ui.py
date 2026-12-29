"""Private owner UI, restart-safe input routing and result delivery."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

from bson import BSON
from cryptography.fernet import Fernet
import mongomock
import pytest
from telegram.error import BadRequest, NetworkError
from telegram.ext import ApplicationHandlerStop

from tests.test_supplier_catalog import Collection
from tests.test_jio_web_login import linked_login


def event(*, user=11, chat_type="private", data="admin_jio_login", text=None):
    message = SimpleNamespace(text=text, reply_text=AsyncMock(), delete=AsyncMock())
    query = SimpleNamespace(data=data, answer=AsyncMock(), edit_message_text=AsyncMock(), message=message) if data else None
    return SimpleNamespace(effective_user=SimpleNamespace(id=user), effective_chat=SimpleNamespace(id=user, type=chat_type),
        callback_query=query, message=message, effective_message=message)


@pytest.fixture
def ui(monkeypatch):
    from admin import jio_login
    db = mongomock.MongoClient(tz_aware=True).db
    key = Fernet.generate_key().decode()
    db.workers.insert_one({"_id": "worker", "device_id": "device-a", "last_seen_at": datetime.now(timezone.utc),
        "owner_login_capability": 1, "dry_run": False, "number_backend": "adb", "state": "ready"})
    monkeypatch.setattr(jio_login, "jio_owner_login_col", lambda: Collection(db.control))
    monkeypatch.setattr(jio_login, "jio_worker_status_col", lambda: Collection(db.workers))
    monkeypatch.setattr(jio_login, "JIO_AUTOMATION_ENCRYPTION_KEY", key)
    monkeypatch.setattr(jio_login, "SUPER_ADMIN_IDS", [11])
    ctx = SimpleNamespace(user_data={}, bot=SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=1))))
    return jio_login, db, key, ctx


async def open_and_number(ui):
    module, db, _, ctx = ui
    await module.login_callback(event(), ctx)
    await module.maybe_handle_owner_login_input(event(data=None, text="9000100011"), ctx)
    return db.control.find_one({"_id": "default"})


@pytest.mark.parametrize("user,chat", [(22, "private"), (11, "group"), (11, "supergroup"), (11, "channel")])
async def test_only_private_super_owner_can_open_reconnect(ui, user, chat):
    module, db, _, ctx = ui
    await module.login_callback(event(user=user, chat_type=chat), ctx)
    assert db.control.count_documents({}) == 0


async def test_entering_number_does_not_send_sms_until_explicit_confirm(ui):
    from utils.jio_owner_login import open_command
    module, db, key, ctx = ui
    row = await open_and_number(ui)
    assert row["state"] == "confirm" and row.get("command_state") != "queued"
    assert "9000100011" not in str(row)
    old_token = row["ui_token"]
    await module.login_callback(event(data="admin_jio_login_send:" + old_token), ctx)
    queued = db.control.find_one({"_id": "default"})
    assert open_command(key, queued) == {"mobile": "9000100011", "flow": "MOBILE"}
    assert queued["command_state"] == "queued"
    await module.login_callback(event(data="admin_jio_login_send:" + old_token), ctx)
    assert db.control.find_one({"_id": "default"})["command_id"] == queued["command_id"]


@pytest.mark.parametrize("text", ["12345", "1234567", "12x456", "１２３４５６", "123 456"])
async def test_invalid_owner_otp_stays_in_login_not_support(ui, text):
    module, db, _, ctx = ui
    row = await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"state": "owner_otp_required", "command_state": "done"}})
    msg = event(data=None, text=text)
    assert await module.maybe_handle_owner_login_input(msg, ctx) is True
    assert "6-digit" in msg.message.reply_text.await_args.args[0]
    assert db.control.find_one({"_id": "default"}).get("command_ciphertext") is None


async def test_plain_owner_otp_survives_bot_restart_and_is_deleted_best_effort(ui):
    from utils.jio_owner_login import open_command
    module, db, key, ctx = ui
    await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"state": "fiber_otp_required", "command_state": "done"}})
    ctx.user_data.clear()
    msg = event(data=None, text="123456")
    msg.message.delete.side_effect = NetworkError("Synthetic delete failure")
    assert await module.maybe_handle_owner_login_input(msg, ctx) is True
    row = db.control.find_one({"_id": "default"})
    assert row["action"] == "link_verify" and open_command(key, row)["otp"] == "123456"
    assert "123456" not in str(row)
    assert db.control.find_one({"_id": "profile"}).get("otp") is None


async def test_owner_login_otp_is_consumed_before_support_forwarding(ui, monkeypatch):
    from support import handlers
    module, db, _, ctx = ui
    await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"state": "owner_otp_required", "command_state": "done"}})
    lookup = AsyncMock(side_effect=AssertionError("Owner OTP must not enter support"))
    monkeypatch.setattr(handlers, "get_customer", lookup)
    with pytest.raises(ApplicationHandlerStop):
        await handlers.support_text_handler(event(data=None, text="123456"), ctx)
    lookup.assert_not_called()


async def test_other_owner_cannot_overwrite_active_session(ui, monkeypatch):
    module, db, _, ctx = ui
    await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"owner_id": 12, "state": "owner_otp_required"}})
    monkeypatch.setattr(module, "SUPER_ADMIN_IDS", [11, 12])
    await module.login_callback(event(), ctx)
    assert db.control.find_one({"_id": "default"})["owner_id"] == 12


async def test_old_worker_is_not_offered_a_login_that_it_cannot_process(ui):
    module, db, _, ctx = ui
    db.workers.update_one({}, {"$unset": {"owner_login_capability": ""}})
    msg = event()
    await module.login_callback(msg, ctx)
    assert db.control.count_documents({}) == 0
    assert "worker" in msg.callback_query.edit_message_text.await_args.args[0].lower()


async def test_result_delivery_retries_without_repeating_successful_notice(ui):
    module, db, _, ctx = ui
    await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"state": "owner_otp_required", "command_state": "done", "result_version": "result-1"}})
    ctx.bot.send_message.side_effect = NetworkError("Synthetic send failure")
    await module.reconcile_owner_login(ctx)
    assert not db.control.find_one({"_id": "default"}).get("notified_version")
    ctx.bot.send_message.side_effect = None
    db.control.update_one({"_id": "default"}, {"$unset": {"notice_retry_at": ""}})
    await module.reconcile_owner_login(ctx)
    await module.reconcile_owner_login(ctx)
    assert ctx.bot.send_message.await_count == 2
    assert db.control.find_one({"_id": "default"})["notified_version"] == "result-1"


async def test_cancel_replaces_unclaimed_send_but_never_running_post(ui):
    module, db, _, ctx = ui
    row = await open_and_number(ui)
    await module.login_callback(event(data="admin_jio_login_send:" + row["ui_token"]), ctx)
    row = db.control.find_one({"_id": "default"})
    await module.login_callback(event(data="admin_jio_login_cancel:" + row["ui_token"]), ctx)
    assert db.control.find_one({"_id": "default"})["action"] == "cancel"
    db.control.update_one({"_id": "default"}, {"$set": {"command_state": "running"}})
    row = db.control.find_one({"_id": "default"})
    await module.login_callback(event(data="admin_jio_login_cancel:" + row["ui_token"]), ctx)
    assert db.control.find_one({"_id": "default"})["command_id"] == row["command_id"]


async def test_expired_offline_command_loses_encrypted_otp(ui):
    module, db, _, ctx = ui
    row = await open_and_number(ui)
    await module.login_callback(event(data="admin_jio_login_send:" + row["ui_token"]), ctx)
    db.control.update_one({"_id": "default"}, {"$set": {
        "command_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    await module.reconcile_owner_login(ctx)
    row = db.control.find_one({"_id": "default"})
    assert row["state"] == "expired" and "command_ciphertext" not in row


async def test_web_expiry_alert_is_once_per_failure_episode(ui):
    module, db, _, ctx = ui
    db.workers.update_one({}, {"$set": {"number_backend": "web", "state": "degraded", "last_error_code": "web_session_expired"}})
    await module.reconcile_owner_login(ctx)
    await module.reconcile_owner_login(ctx)
    assert ctx.bot.send_message.await_count == 1
    assert "expired" in ctx.bot.send_message.await_args.kwargs["text"].lower()
    db.workers.update_one({}, {"$set": {"state": "ready"}, "$unset": {"last_error_code": ""}})
    await module.reconcile_owner_login(ctx)
    db.workers.update_one({}, {"$set": {"state": "degraded", "last_error_code": "web_session_expired"}})
    await module.reconcile_owner_login(ctx)
    assert ctx.bot.send_message.await_count == 2


async def test_saved_login_is_reused_masked_without_auto_sms(ui):
    module, db, _, ctx = ui
    await open_and_number(ui)
    row = db.control.find_one({"_id": "default"})
    db.control.update_one({"_id": "default"}, {"$set": {"state": "cancelled"}})
    msg = event(data="admin_jio_login_new:" + row["ui_token"])
    await module.login_callback(msg, ctx)
    text = msg.callback_query.edit_message_text.await_args.args[0]
    assert "******0000" in text and "9000100011" not in text
    assert db.control.find_one({"_id": "default"})["state"] == "confirm"


async def test_expired_confirmation_cannot_queue_a_login_and_offers_reconnect(ui):
    module, db, _, ctx = ui
    row = await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    msg = event(data="admin_jio_login_send:" + row["ui_token"])
    await module.login_callback(msg, ctx)
    assert db.control.find_one({"_id": "default"})["command_state"] == "done"
    assert "expired" in msg.callback_query.edit_message_text.await_args.args[0].lower()
    kb = msg.callback_query.edit_message_text.await_args.kwargs["reply_markup"]
    assert any("Reconnect" in button.text for line in kb.inline_keyboard for button in line)


async def test_bot_to_real_local_recovery_with_wrong_then_correct_link_otp(ui, linked_login, monkeypatch, tmp_path):
    from workers import jio_owner_login as bridge
    from workers.jio_stb_worker import JioWorker
    from workers.jio_web_api import SessionVault
    from workers.jio_web_login import OwnerLoginRecovery
    from unittest.mock import Mock
    module, db, key, ctx = ui
    engine, initial_vault, provider, _ = linked_login
    vault = SessionVault(tmp_path / "integrated.enc", key)
    vault.save(initial_vault.load())
    real_recovery = OwnerLoginRecovery(vault, transport=engine.transport)
    monkeypatch.setattr(bridge, "OwnerLoginRecovery", lambda _vault: real_recovery)
    worker = object.__new__(JioWorker)
    worker.owner_logins, worker.jobs = db.control, db.jobs
    worker.config = SimpleNamespace(device_id="device-a", worker_id="worker", dry_run=False,
        web_session_path=str(vault.path), encryption_key=key)
    worker.acquire_device_lease, worker.release_device_lease = Mock(return_value=1), Mock()
    worker._number_backend = "adb"
    row = await open_and_number(ui)
    await module.login_callback(event(data="admin_jio_login_send:" + row["ui_token"]), ctx)
    worker.owner_login_tick()
    assert db.control.find_one({"_id": "default"})["state"] == "owner_otp_required"
    await module.maybe_handle_owner_login_input(event(data=None, text="123456"), ctx)
    worker.owner_login_tick()
    row = db.control.find_one({"_id": "default"})
    assert row["state"] == "fiber_link_required"
    await module.login_callback(event(data="admin_jio_login_link:" + row["ui_token"]), ctx)
    worker.owner_login_tick()
    provider["wrong"] = True
    await module.maybe_handle_owner_login_input(event(data=None, text="654321"), ctx)
    worker.owner_login_tick()
    assert db.control.find_one({"_id": "default"})["error_code"] == "customer_otp_rejected"
    provider["wrong"] = False
    await module.maybe_handle_owner_login_input(event(data=None, text="123456"), ctx)
    worker.owner_login_tick()
    row = db.control.find_one({"_id": "default"})
    assert row["state"] == "connected" and worker._number_backend == "adb"
    assert "command_ciphertext" not in row
    assert "123456" not in str(row) and "654321" not in str(row)


async def test_late_owner_otp_cannot_reach_support_after_queued_command_expires(ui, monkeypatch):
    from support import handlers
    module, db, _, ctx = ui
    await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"state": "owner_otp_required", "command_state": "done"}})
    await module.maybe_handle_owner_login_input(event(data=None, text="123456"), ctx)
    db.control.update_one({"_id": "default"}, {"$set": {"command_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    await module.reconcile_owner_login(ctx)
    ctx.user_data.clear()
    relay = AsyncMock()
    monkeypatch.setattr(handlers, "get_customer", AsyncMock(return_value={"support_session_active": True}))
    monkeypatch.setattr(handlers, "_consume_jio_otp_input", AsyncMock(return_value=False))
    monkeypatch.setattr(handlers, "relay_customer_message", relay)
    with pytest.raises(ApplicationHandlerStop):
        await handlers.support_text_handler(event(data=None, text="123456"), ctx)
    relay.assert_not_called()


async def test_expired_number_wizard_does_not_capture_unrelated_owner_text(ui):
    module, db, _, ctx = ui
    await module.login_callback(event(), ctx)
    db.control.update_one({"_id": "default"}, {"$set": {"expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    assert await module.maybe_handle_owner_login_input(event(data=None, text="hello"), ctx) is False


async def test_late_otp_guard_survives_session_replacement_but_is_bounded(ui):
    module, db, _, ctx = ui
    await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"state": "owner_otp_required", "command_state": "done"}})
    await module.maybe_handle_owner_login_input(event(data=None, text="123456"), ctx)
    db.control.update_one({"_id": "default"}, {"$set": {"owner_id": 12, "state": "confirm", "input_kind": None}})
    assert await module.maybe_handle_owner_login_input(event(data=None, text="123456"), ctx) is True
    assert await module.maybe_handle_owner_login_input(event(data=None, text="hello"), ctx) is False
    db.control.update_one({"_id": "input-guard:11"}, {"$set": {"expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    assert await module.maybe_handle_owner_login_input(event(data=None, text="123456"), ctx) is False


async def test_cancel_queue_keeps_existing_device_reservation(ui):
    module, db, _, ctx = ui
    row = await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {
        "state": "owner_otp_required", "command_state": "done", "reserves_device": True}})
    await module.login_callback(event(data="admin_jio_login_cancel:" + row["ui_token"]), ctx)
    row = db.control.find_one({"_id": "default"})
    assert row["action"] == "cancel" and row["reserves_device"] is True


async def test_repeated_status_refresh_ignores_only_unchanged_message(ui):
    module, _, _, ctx = ui
    await open_and_number(ui)
    msg = event()
    msg.callback_query.edit_message_text.side_effect = BadRequest("Message is not modified")
    await module.login_callback(msg, ctx)
    msg.callback_query.edit_message_text.side_effect = BadRequest("Synthetic different Telegram error")
    with pytest.raises(BadRequest, match="Synthetic different"):
        await module.login_callback(msg, ctx)


@pytest.mark.parametrize("action", ["send", "check", "cancel"])
async def test_login_controls_accept_real_bson_large_telegram_owner_id(ui, monkeypatch, action):
    from utils.jio_owner_login import open_command
    module, db, key, ctx = ui
    row = await open_and_number(ui)
    owner = 8_000_000_123
    monkeypatch.setattr(module, "SUPER_ADMIN_IDS", [owner])
    # Real Mongo BSON decodes a >32-bit Telegram ID as bson.int64.Int64;
    # mongomock's default Python-int path hid this production regression.
    row = BSON.encode({**row, "owner_id": owner}).decode()
    db.control.replace_one({"_id": "default"}, row)
    msg = event(user=owner, data=f"admin_jio_login_{action}:{row['ui_token']}")
    await module.login_callback(msg, ctx)
    queued = db.control.find_one({"_id": "default"})
    expected = {"mobile": "9000100011", "flow": "MOBILE"} if action == "send" else {}
    assert open_command(key, queued) == expected
    assert queued["action"] == ("start" if action == "send" else action)
    assert queued["command_state"] == "queued"
    assert "unavailable" not in msg.callback_query.edit_message_text.await_args.args[0].lower()


async def test_unreadable_saved_profile_asks_for_fresh_number_without_reconnect_loop(ui):
    module, db, _, ctx = ui
    db.control.insert_one({"_id": "profile", "mobile_ciphertext": "invalid-old-cipher", "mobile_last4": "0000"})
    msg = event()
    await module.login_callback(msg, ctx)
    row = db.control.find_one({"_id": "default"})
    assert row["state"] == "awaiting_mobile" and not row.get("mobile_ciphertext")
    assert "10 digits" in msg.callback_query.edit_message_text.await_args.args[0]
    # Profile is preserved until the owner deliberately supplies a replacement.
    assert db.control.find_one({"_id": "profile"})["mobile_ciphertext"] == "invalid-old-cipher"


async def test_corrupt_confirmation_returns_to_number_input_and_can_recover(ui):
    from utils.jio_owner_login import open_command
    module, db, key, ctx = ui
    row = await open_and_number(ui)
    db.control.update_one({"_id": "default"}, {"$set": {"mobile_ciphertext": "invalid-cipher"}})
    msg = event(data="admin_jio_login_send:" + row["ui_token"])
    await module.login_callback(msg, ctx)
    row = db.control.find_one({"_id": "default"})
    assert row["state"] == "awaiting_mobile" and not row.get("mobile_ciphertext")
    assert msg.callback_query.edit_message_text.await_args.kwargs.get("reply_markup") is not None
    await module.maybe_handle_owner_login_input(event(data=None, text="9000100012"), ctx)
    row = db.control.find_one({"_id": "default"})
    await module.login_callback(event(data="admin_jio_login_send:" + row["ui_token"]), ctx)
    assert open_command(key, db.control.find_one({"_id": "default"}))["mobile"] == "9000100012"
