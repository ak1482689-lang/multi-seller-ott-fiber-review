"""Backend switching is fenced, owner-only and restart safe; no live I/O."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import mongomock
import pytest

from admin import jio_mode
from utils.jio_number_mode import in_flight_number_filter
from utils.jio_owner_login import SOURCE
from workers.jio_stb_worker import JioWorker, WorkerError


def mode_worker(current="adb", desired="web"):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(number_backend=current, worker_id="test-mode-worker")
    worker._number_backend = current
    worker._mode_initialized = True
    worker.mode_control = SimpleNamespace(
        find_one=Mock(return_value={"_id": "default", "desired_backend": desired,
                                    "applied_backend": current, "revision": 7}),
        update_one=Mock(return_value=SimpleNamespace(matched_count=1)),
    )
    worker.jobs = SimpleNamespace(find_one=Mock(return_value=None))
    worker.acquire_device_lease = Mock(return_value=1)
    worker.release_device_lease = Mock()
    worker._web_call = Mock()
    worker._check_phone_preflight = Mock()
    worker.heartbeat = Mock()
    return worker


def test_idle_switch_validates_api_before_persisting_and_preserves_tv_checkpoint():
    worker = mode_worker()
    worker._app_list_ready_until_monotonic = 1234
    assert worker.refresh_number_backend(force=True) is True
    assert worker.number_backend() == "web"
    worker._web_call.assert_called_once_with("ensure_idle_context", require_auth=True)
    assert worker.mode_control.update_one.call_args.args[1]["$set"]["applied_backend"] == "web"
    assert worker._app_list_ready_until_monotonic == 1234
    worker.release_device_lease.assert_called_once()


@pytest.mark.parametrize("state", [
    "preparing", "awaiting_customer_otp", "awaiting_customer_resend",
    "ready_verify_otp", "ready_stb", "otp_retry_hold", "ready_request_otp",
])
def test_any_started_order_blocks_switch_and_does_not_touch_devices(state):
    worker = mode_worker()
    worker.jobs.find_one.return_value = {"_id": "test-order", "state": state}
    assert worker.refresh_number_backend(force=True) is False
    assert worker.number_backend() == "adb"
    assert worker._mode_switch_blocked == "active_order"
    worker._web_call.assert_not_called()
    worker._check_phone_preflight.assert_not_called()
    worker.release_device_lease.assert_called_once()
    assert worker.jobs.find_one.call_args.args[0] == in_flight_number_filter()


def test_another_worker_device_lease_blocks_switch():
    worker = mode_worker()
    worker.acquire_device_lease.return_value = None
    assert worker.refresh_number_backend(force=True) is False
    assert worker._mode_switch_blocked == "device_busy"
    worker._web_call.assert_not_called()


def fenced_mode_worker(current="adb", desired="web"):
    worker = mode_worker(current=current, desired=desired)
    db = mongomock.MongoClient(tz_aware=True).db
    worker.jobs, worker.device_leases, worker.owner_logins = db.jobs, db.leases, db.owner_logins
    worker.config.device_id = "test-device"
    worker.acquire_device_lease = JioWorker.acquire_device_lease.__get__(worker)
    worker.release_device_lease = JioWorker.release_device_lease.__get__(worker)
    return worker


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("cleanup", [
    {"state": "manual_review", "otp_idle_cleanup_pending": True},
    {"state": "cancelled", "otp_request_confirmed": True},
    {"state": "cancelled", "otp_idle_cleanup_pending": True, "number_backend": "tv"},
    {"state": "cancelled", "otp_idle_cleanup_pending": True, "number_backend": ["web"]},
])
def test_mode_switch_waits_for_physical_otp_cleanup(cleanup, late):
    worker = fenced_mode_worker()
    if late:
        worker._web_call.side_effect = lambda *args, **kwargs: worker.jobs.insert_one(cleanup)
    else:
        worker.jobs.insert_one(cleanup)
    assert worker.refresh_number_backend(force=True) is False
    assert worker.number_backend() == "adb"
    assert worker._mode_switch_blocked == "otp_cleanup_pending"
    assert worker._web_call.call_count == int(late)
    assert worker.jobs.count_documents({}) == 1


@pytest.mark.parametrize("record", [
    {"state": "manual_review", "number_backend": "web", "otp_idle_cleanup_pending": True},
    {"state": "cancelled", "otp_request_confirmed": True, "otp_idle_cleanup_pending": False},
    {"state": "ready_request_otp"},
])
def test_non_blocking_rows_leave_switch_to_existing_web_validation(record):
    worker = fenced_mode_worker()
    worker.jobs.insert_one(record)
    assert worker.refresh_number_backend(force=True) is True
    assert worker.number_backend() == "web"
    worker._web_call.assert_called_once_with("ensure_idle_context", require_auth=True)


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("owner_state", ["queued", "running", "manual_review", "owner_otp_required"])
def test_mode_switch_waits_for_owner_recovery(owner_state, late):
    worker = fenced_mode_worker("web", "adb")
    recovery = {"_id": "default", "source": SOURCE, "device_id": worker.config.device_id}
    if owner_state in ("queued", "running"):
        recovery["command_state"] = owner_state
    else:
        recovery.update(state=owner_state, reserves_device=owner_state == "manual_review",
                        expires_at=datetime.now(timezone.utc) + timedelta(minutes=5))
    if late:
        worker._web_call.side_effect = lambda *args, **kwargs: worker.owner_logins.insert_one(recovery)
    else:
        worker.owner_logins.insert_one(recovery)
    assert worker.refresh_number_backend(force=True) is False
    assert worker._mode_switch_blocked == "owner_recovery_active"
    assert worker.number_backend() == "web"
    assert worker._web_call.call_count == int(late)
    worker._check_phone_preflight.assert_not_called()


@pytest.mark.parametrize("hold", ["active_order", "tv_history_held", "lease_lost"])
def test_mode_switch_rechecks_every_boundary_after_web_validation(hold):
    worker = fenced_mode_worker()
    worker._tv_lane_pending = Mock(return_value=False)

    def during_validation(*args, **kwargs):
        if hold == "active_order":
            worker.jobs.insert_one({"state": "ready_request_otp", "number_backend": "adb"})
        elif hold == "tv_history_held":
            worker._tv_lane_pending.return_value = True
        else:
            worker.device_leases.update_one({"_id": worker.config.device_id}, {"$set": {
                "owner": "another-worker", "fencing_token": 2,
            }})

    worker._web_call.side_effect = during_validation
    assert worker.refresh_number_backend(force=True) is False
    assert worker._mode_switch_blocked == hold
    assert worker.number_backend() == "adb"
    assert "applied_backend" not in worker.mode_control.update_one.call_args.args[1]["$set"]
    if hold == "lease_lost":
        assert worker.device_leases.find_one()["owner"] == "another-worker"


def test_mode_switch_does_not_borrow_its_own_current_action_lease():
    worker = fenced_mode_worker()
    token = worker.acquire_device_lease()
    before = worker.device_leases.find_one()
    assert worker.refresh_number_backend(force=True) is False
    assert worker._device_fencing_token == token
    assert worker.device_leases.find_one() == before
    worker._web_call.assert_not_called()


def test_live_process_does_not_adopt_or_overwrite_a_peer_switch_from_stale_state():
    worker = mode_worker()
    worker.mode_control.find_one.return_value.update(applied_backend="web", desired_backend="adb")
    assert worker.refresh_number_backend(force=True) is False
    assert worker.number_backend() == "adb"
    worker.acquire_device_lease.assert_not_called()
    worker._web_call.assert_not_called()
    worker.mode_control.update_one.assert_not_called()


@pytest.mark.parametrize("code", ["web_session_missing", "web_session_expired", "web_previous_update_pending"])
def test_failed_api_validation_keeps_phone_and_reports_reason(code):
    worker = mode_worker()
    worker._web_call.side_effect = WorkerError(code, "safe test message")
    assert worker.refresh_number_backend(force=True) is False
    assert worker.number_backend() == "adb"
    assert worker._mode_switch_blocked == code
    assert "applied_backend" not in worker.mode_control.update_one.call_args.args[1]["$set"]


def test_phone_switch_checks_pending_api_context_without_requiring_live_login():
    worker = mode_worker("web", "adb")
    assert worker.refresh_number_backend(force=True) is True
    worker._web_call.assert_called_once_with("ensure_idle_context", require_auth=False)
    worker._check_phone_preflight.assert_called_once()
    assert worker.number_backend() == "adb"


def test_no_ready_phone_means_no_false_applied_mode():
    worker = mode_worker("web", "adb")
    worker._check_phone_preflight.side_effect = WorkerError("phone_not_ready", "safe test message")
    assert worker.refresh_number_backend(force=True) is False
    assert worker.number_backend() == "web"


def test_owner_changing_mode_during_validation_fences_old_request():
    worker = mode_worker()
    worker.mode_control.update_one.return_value.matched_count = 0
    assert worker.refresh_number_backend(force=True) is False
    assert worker.number_backend() == "adb"
    assert worker.mode_control.update_one.call_args.args[0]["revision"] == 7


def test_worker_restart_restores_applied_mode_before_processing_old_otp():
    worker = mode_worker("adb", "web")
    worker._mode_initialized = False
    worker.mode_control.find_one.return_value["applied_backend"] = "web"
    assert worker.refresh_number_backend(force=True) is False
    assert worker.number_backend() == "web"
    worker.acquire_device_lease.assert_not_called()


def test_unchanged_mode_reads_control_only_once_per_cache_window(monkeypatch):
    worker = mode_worker("adb", "adb")
    monkeypatch.setattr("workers.jio_stb_worker.time.monotonic", lambda: 100)
    worker.refresh_number_backend()
    worker.refresh_number_backend()
    worker.mode_control.find_one.assert_called_once()
    worker.acquire_device_lease.assert_not_called()


def test_expired_session_backoff_does_not_block_phone_queue_with_repeated_http(monkeypatch):
    worker = mode_worker()
    worker._web_call.side_effect = WorkerError("web_session_expired", "safe")
    clock = [100]
    monkeypatch.setattr("workers.jio_stb_worker.time.monotonic", lambda: clock[0])
    worker.refresh_number_backend()
    clock[0] = 106
    worker.refresh_number_backend()
    assert worker.mode_control.find_one.call_count == 2
    worker._web_call.assert_called_once()
    assert worker.number_backend() == "adb"
    clock[0] = 401
    worker.refresh_number_backend()
    assert worker._web_call.call_count == 2


def test_fresh_owner_request_bypasses_failed_session_backoff(monkeypatch):
    worker = mode_worker()
    worker._web_call.side_effect = WorkerError("web_session_expired", "safe")
    clock = [100]
    monkeypatch.setattr("workers.jio_stb_worker.time.monotonic", lambda: clock[0])
    worker.refresh_number_backend()
    clock[0] = 106
    worker.mode_control.find_one.return_value["revision"] = 8
    worker.refresh_number_backend()
    assert worker._web_call.call_count == 2


def owner_update(user_id=11, *, chat_type="private", data=None):
    query = SimpleNamespace(data=data, answer=AsyncMock(), edit_message_text=AsyncMock()) if data else None
    return SimpleNamespace(effective_user=SimpleNamespace(id=user_id),
                           effective_chat=SimpleNamespace(type=chat_type),
                           callback_query=query, message=SimpleNamespace(reply_text=AsyncMock()))


@pytest.fixture
def owner_screen(monkeypatch):
    monkeypatch.setattr(jio_mode, "SUPER_ADMIN_IDS", [11])
    modes = SimpleNamespace(find_one=AsyncMock(return_value={"desired_backend": "web", "applied_backend": "adb"}),
                            update_one=AsyncMock())
    status = SimpleNamespace(find_one=AsyncMock(return_value={
        "last_seen_at": datetime.now(timezone.utc), "number_backend": "adb",
        "mode_switch_blocked": "web_previous_update_pending",
    }))
    monkeypatch.setattr(jio_mode, "mode_collection", lambda: modes)
    monkeypatch.setattr(jio_mode, "jio_worker_status_col", lambda: status)
    return modes


@pytest.mark.asyncio
@pytest.mark.parametrize("argument,expected", [("phone", "adb"), ("api", "web")])
async def test_owner_command_saves_desired_only_not_applied(owner_screen, argument, expected):
    update = owner_update()
    await jio_mode.mode_command(update, SimpleNamespace(args=[argument]))
    change = owner_screen.update_one.await_args.args[1]
    assert change["$set"]["desired_backend"] == expected
    assert "applied_backend" not in change["$set"]
    assert change["$inc"]["revision"] == 1
    assert "Pending worker validation" in update.message.reply_text.await_args.args[0]


@pytest.mark.asyncio
async def test_non_owner_cannot_change_or_read_session_status(owner_screen):
    update = owner_update(22, data="admin_jio_mode_set:web")
    await jio_mode.mode_callback(update, SimpleNamespace())
    owner_screen.update_one.assert_not_awaited()
    owner_screen.find_one.assert_not_awaited()
    update.callback_query.answer.assert_awaited_once()


@pytest.mark.asyncio
async def test_owner_in_group_cannot_change_mode(owner_screen):
    update = owner_update(chat_type="supergroup", data="admin_jio_mode_set:web")
    await jio_mode.mode_callback(update, SimpleNamespace())
    owner_screen.update_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_button_and_command_share_same_request_flow(owner_screen):
    update = owner_update(data="admin_jio_mode_set:adb")
    await jio_mode.mode_callback(update, SimpleNamespace())
    assert owner_screen.update_one.await_args.args[1]["$set"]["desired_backend"] == "adb"
    markup = update.callback_query.edit_message_text.await_args.kwargs["reply_markup"]
    callbacks = {button.callback_data for row in markup.inline_keyboard for button in row}
    assert {"admin_jio_mode_set:web", "admin_jio_mode_set:adb", "admin_jio_mode"} <= callbacks


@pytest.mark.asyncio
@pytest.mark.parametrize("arguments", [["random"], ["api", "now"]])
async def test_invalid_command_does_not_write_anything(owner_screen, arguments):
    update = owner_update()
    await jio_mode.mode_command(update, SimpleNamespace(args=arguments))
    owner_screen.update_one.assert_not_awaited()
    assert "Use /jiomode phone" in update.message.reply_text.await_args.args[0]


def test_mode_handlers_are_registered_and_button_pattern_is_narrow():
    app = SimpleNamespace(add_handler=Mock())
    jio_mode.register(app)
    command, callback = [call.args[0] for call in app.add_handler.call_args_list]
    assert "jiomode" in command.commands
    assert callback.pattern.fullmatch("admin_jio_mode")
    assert callback.pattern.fullmatch("admin_jio_mode_set:web")
    assert not callback.pattern.fullmatch("admin_jio_auto:service:plan")
