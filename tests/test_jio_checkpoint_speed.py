"""Offline regressions for TV checkpoint reuse and isolated app-step pacing.

No MongoDB, ADB process, phone, STB or real customer record is used here.
"""

from datetime import datetime, timedelta, timezone
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock, call
from xml.etree.ElementTree import fromstring

import pytest
import mongomock
from cryptography.fernet import Fernet
from pymongo.errors import PyMongoError

from workers.jio_stb_worker import (
    JIOHOME_PACKAGE,
    LIVE_SESSION_STATES,
    TARGET_APP_POST_OPEN_STEPS,
    VERIFIED_STB_PROFILE,
    AdbDevice,
    JioWorker,
    WorkerConfig,
    WorkerError,
    build_parser,
)

APP_ROWS = {"jiohotstar": 8, "hoichoi": 6, "sonyliv": 22, "zee5": 27}
PHONE_BOOT_ID = "47a7b908-8091-4db6-979b-2f1d057f7ae9"


class MemoryCheckpoints:
    """One synthetic device's checkpoint, with Mongo-like $set behavior."""

    def __init__(self, document=None):
        self.document = document
        self.operations = []

    def find_one(self, query, _projection):
        assert query == {"_id": "synthetic-device"}
        self.operations.append(("read", query))
        return self.document

    def update_one(self, query, update, upsert=False):
        assert query == {"_id": "synthetic-device"}
        self.operations.append(("write", update))
        self.document = {**(self.document or {}), **update["$set"], **query}


def worker_at_list(*, checkpoints=None, tv_delay=62):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        device_id="synthetic-device",
        stb_clear_data_enabled=True,
        stb_hotstar_post_clear_enabled=False,
        live_profile_ack=VERIFIED_STB_PROFILE,
        settings_sequence=("HOME", "LEFT", "LEFT", "LEFT", "RIGHT", "RIGHT", "RIGHT", "OK"),
        list_normalize_up_count=30,
        row_step_delay_ms=10,
        tv_key_delay_ms=tv_delay,
        app_list_ready_ttl_seconds=900,
        app_down_count=lambda target: APP_ROWS[target],
    )
    worker.device = SimpleNamespace(
        require_unlocked=Mock(),
        shell=Mock(return_value=""),
        remote_repeat=Mock(),
        remote_key=Mock(),
        foreground_package=Mock(return_value=JIOHOME_PACKAGE),
        boot_id=Mock(return_value=PHONE_BOOT_ID),
    )
    worker._ensure_jio_remote_ready = Mock()
    worker._app_list_ready_until_monotonic = float("inf")
    worker._durable_app_list_loaded = False
    if checkpoints is not None:
        worker.tv_checkpoints = checkpoints
        worker._app_list_ready_until_monotonic = 0.0
    return worker


def test_pacing_defaults_keep_cold_myjio_and_list_navigation_independent(monkeypatch):
    for key in ("JIO_STB_STEP_DELAY_MS", "JIO_STB_ROW_STEP_DELAY_MS", "JIO_STB_TV_KEY_DELAY_MS", "JIO_STB_APP_LIST_READY_TTL_SECONDS"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("MONGO_URI", "mongodb://synthetic.invalid")
    monkeypatch.setenv("MONGO_DB_NAME", "synthetic_jio")
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("JIO_PHONE_SERIAL", "SYNTHETIC-SERIAL")

    config = WorkerConfig.from_env()

    assert config.step_delay_ms == 800
    assert config.row_step_delay_ms == 10
    assert config.tv_key_delay_ms == 62
    assert config.app_list_ready_ttl_seconds == 0


def test_app_info_keys_use_62ms_without_shortening_explicit_waits(monkeypatch):
    worker = worker_at_list()
    worker.device = AdbDevice(SimpleNamespace(step_delay_ms=800))
    worker.device.tap_reference = Mock()
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    worker._tv_key("OK")
    worker._tv_key("WAIT:12")
    worker._tv_key("WAIT:30")
    worker.device.remote_key("HOME", expected_package=JIOHOME_PACKAGE)

    assert sleep.call_args_list == [call(0.062), call(12.0), call(30.0), call(0.8)]
    assert worker.device.tap_reference.call_count == 2


@pytest.mark.parametrize("configured_delay", [1, 25, 49])
def test_halved_tv_controls_keep_50ms_safety_floor(configured_delay):
    worker = worker_at_list(tv_delay=configured_delay)

    worker._tv_key("OK")

    worker.device.remote_key.assert_called_once_with(
        "OK", expected_package=JIOHOME_PACKAGE, delay_ms=50,
    )


@pytest.mark.parametrize("target", APP_ROWS)
def test_prepared_aha_checkpoint_skips_home_settings_and_keeps_10ms_rows(monkeypatch, target):
    checkpoints = MemoryCheckpoints({
        "_id": "synthetic-device",
        "state": "applications_list_top",
        "ready_until": datetime.now(timezone.utc) + timedelta(minutes=5),
    })
    worker = worker_at_list(checkpoints=checkpoints)
    worker.device.remote_repeat.side_effect = lambda *_args, **_kwargs: (
        None if checkpoints.document["state"] == "not_ready"
        else pytest.fail("Target movement happened before checkpoint consumption")
    )
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app(target, clear_data=False, open_app=False)

    assert worker.device.remote_repeat.call_args_list == [
        call("UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=10),
        call("DOWN", APP_ROWS[target], expected_package=JIOHOME_PACKAGE, delay_ms=10),
    ]
    worker.device.remote_key.assert_called_once_with("OK", expected_package=JIOHOME_PACKAGE, delay_ms=62)
    assert checkpoints.document["state"] == "not_ready"
    # The durable checkpoint is consumed before the first target movement.
    assert checkpoints.operations[0][0] == "read"
    assert checkpoints.operations[1][1]["$set"]["state"] == "not_ready"


@pytest.mark.parametrize("target", APP_ROWS)
def test_app_launch_wait_is_10_seconds_and_exit_navigation_is_preserved(monkeypatch, target):
    worker = worker_at_list()
    events = []
    worker.device.remote_key.side_effect = lambda key, **_kwargs: events.append(key)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app(
        target,
        clear_data=True,
        open_app=True,
        on_activation_step=lambda: events.append("ACTIVATION_CHECKPOINT"),
    )

    post_open = list(TARGET_APP_POST_OPEN_STEPS[target])
    assert post_open.count("WAIT:5") == (2 if target == "jiohotstar" else 1 if target == "zee5" else 0)
    assert post_open.count("WAIT:10") == (0 if target == "jiohotstar" else 1)
    assert "WAIT:30" not in post_open
    assert "WAIT:60" not in post_open
    expected = {
        "jiohotstar": ["WAIT:12", "OK", "WAIT:5", "OK", "WAIT:5", "BACK", "BACK", "BACK"],
        "hoichoi": ["WAIT:10", "BACK", "UP", "OK", "BACK"],
        "sonyliv": ["WAIT:10", "BACK", "BACK", "OK", "BACK"],
        "zee5": ["WAIT:10", "OK", "DOWN", "DOWN", "OK", "WAIT:5", "BACK", "UP", "OK", "BACK"],
    }
    # Exact clear-before-open controls must remain ordered; speed is cosmetic.
    assert events == ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK", "ACTIVATION_CHECKPOINT", *expected[target]]
    assert events.count("ACTIVATION_CHECKPOINT") == 1


def test_uncertain_fast_down_stops_before_app_selection_or_clear(monkeypatch):
    worker = worker_at_list()
    worker.device.remote_repeat.side_effect = WorkerError("remote_rows_uncertain", "Synthetic incomplete row batch")
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    with pytest.raises(WorkerError, match="Synthetic incomplete") as caught:
        worker.clear_and_open_app("sonyliv", clear_data=True, open_app=True)

    assert caught.value.code == "remote_rows_uncertain"
    worker.device.remote_key.assert_not_called()
    assert worker._application_list_ready() is False


def test_pre_open_clear_keeps_transition_waits_with_two_second_info_wait(monkeypatch):
    worker = worker_at_list()
    waits = []
    test_thread = threading.get_ident()
    original_sleep = time.sleep

    def record_worker_sleep(seconds):
        if threading.get_ident() == test_thread:
            waits.append(seconds)
        else:
            # A background test helper must not pollute this worker's timing
            # assertion or lose its own real scheduling delay.
            original_sleep(seconds)

    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", record_worker_sleep)

    worker.clear_and_open_app("hoichoi", clear_data=True, open_app=True)

    # Enter App Info, open clear confirmation, finish Clear Data.
    assert waits == [2.0, 0.75, 0.816]
    assert sum(waits) + 7 * 0.062 == pytest.approx(4.0)


def test_hotstar_optional_post_clear_uses_three_second_budget(monkeypatch):
    worker = worker_at_list()
    worker.config.stb_hotstar_post_clear_enabled = True
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    worker.clear_and_open_app("jiohotstar", clear_data=True, open_app=True)

    # Initial App Info wait is two seconds; post-launch clear pacing stays unchanged.
    assert sleep.call_args_list == [call(2.0), call(0.75), call(2.002)]


@pytest.mark.parametrize("bad_value", ["-1", "not-seconds"])
def test_checkpoint_ttl_rejects_invalid_values(monkeypatch, bad_value):
    monkeypatch.setenv("MONGO_URI", "mongodb://synthetic.invalid")
    monkeypatch.setenv("MONGO_DB_NAME", "synthetic_jio")
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("JIO_PHONE_SERIAL", "SYNTHETIC-SERIAL")
    monkeypatch.setenv("JIO_STB_APP_LIST_READY_TTL_SECONDS", bad_value)

    with pytest.raises((RuntimeError, ValueError)):
        WorkerConfig.from_env()


@pytest.mark.parametrize("ttl", [0, 300, 1800])
def test_checkpoint_ttl_supports_tracked_and_expiring_modes(monkeypatch, ttl):
    monkeypatch.setenv("MONGO_URI", "mongodb://synthetic.invalid")
    monkeypatch.setenv("MONGO_DB_NAME", "synthetic_jio")
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("JIO_PHONE_SERIAL", "SYNTHETIC-SERIAL")
    monkeypatch.setenv("JIO_STB_APP_LIST_READY_TTL_SECONDS", str(ttl))

    assert WorkerConfig.from_env().app_list_ready_ttl_seconds == ttl


def test_persistent_saved_aha_survives_long_idle_and_worker_restart(monkeypatch):
    checkpoints = MemoryCheckpoints()
    first = worker_at_list(checkpoints=checkpoints)
    first.config.app_list_ready_ttl_seconds = 0
    first._mark_application_list_ready()
    assert checkpoints.document["position_schema"] == 2
    assert checkpoints.document["persistent_ready"] is True
    assert checkpoints.document["phone_boot_id"] == PHONE_BOOT_ID
    assert checkpoints.document["ready_until"] is None
    checkpoints.document["updated_at"] = datetime.now(timezone.utc) - timedelta(days=2)

    restarted = worker_at_list(checkpoints=checkpoints)
    restarted.config.app_list_ready_ttl_seconds = 0
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    restarted.clear_and_open_app("sonyliv", clear_data=False, open_app=False)

    assert restarted.device.remote_repeat.call_args_list == [
        call("UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=10),
        call("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10),
    ]
    restarted.device.remote_key.assert_called_once_with("OK", expected_package=JIOHOME_PACKAGE, delay_ms=62)
    assert checkpoints.document["state"] == "not_ready"


@pytest.mark.parametrize("failure_code,should_invalidate", [
    ("phone_locked", False),
    ("adb_timeout", True),
    ("remote_not_ready", True),
])
def test_recovering_order_only_discards_tv_position_for_real_connection_failure(
    failure_code, should_invalidate,
):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="synthetic-worker")
    worker.device = SimpleNamespace(recover_transport=Mock(
        side_effect=WorkerError("phone_locked", "synthetic locked phone")
    ))
    worker.heartbeat = Mock()
    worker.defer_recoverable_error = Mock(return_value=True)
    worker._invalidate_application_list_ready = Mock()
    job = {
        "_id": "synthetic-order", "state": "ready_request_otp",
        "lease_owner": "synthetic-worker",
        "recovery_state": "paused_infrastructure", "failure_code": failure_code,
    }
    worker.jobs = mongomock.MongoClient(tz_aware=True).db.jobs
    worker.jobs.insert_one(job)

    worker.process_job(job)

    assert worker._invalidate_application_list_ready.called is should_invalidate
    worker.device.recover_transport.assert_called_once_with()
    worker.defer_recoverable_error.assert_called_once()


def test_locked_phone_preflight_preserves_saved_tv_position(monkeypatch):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        worker_id="synthetic", dry_run=False, stb_clear_data_enabled=False,
        experimental_fast_mode=False,
    )
    worker.device = SimpleNamespace(recover_transport=Mock())
    worker.preflight = Mock()
    worker.run_once = Mock(side_effect=KeyboardInterrupt)
    worker.heartbeat = Mock()
    worker._invalidate_application_list_ready = Mock()

    with pytest.raises(KeyboardInterrupt):
        worker.run_forever(initial_preflight_error=WorkerError("phone_locked", "locked"))

    worker.device.recover_transport.assert_called_once_with()
    worker.preflight.assert_called_once_with()
    worker._invalidate_application_list_ready.assert_not_called()


@pytest.mark.parametrize("field,value", [
    ("position_schema", None),
    ("position_schema", 1),
    ("persistent_ready", False),
    ("phone_boot_id", "15fc8f72-c272-439c-a75c-b9b59d8d729c"),
    ("state", "not_ready"),
])
def test_untrusted_or_rebooted_permanent_checkpoint_is_not_reused(field, value):
    document = {
        "state": "applications_list_top",
        "position_schema": 2,
        "persistent_ready": True,
        "phone_boot_id": PHONE_BOOT_ID,
        "ready_until": None,
    }
    document[field] = value
    worker = worker_at_list(checkpoints=MemoryCheckpoints(document))
    worker.config.app_list_ready_ttl_seconds = 0

    assert worker._application_list_ready(force_reload=True) is False
    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()


def test_legacy_checkpoint_with_expired_date_is_not_silently_promoted_to_persistent():
    checkpoints = MemoryCheckpoints({
        "state": "applications_list_top",
        "ready_until": datetime.now(timezone.utc) - timedelta(seconds=1),
    })
    worker = worker_at_list(checkpoints=checkpoints)
    worker.config.app_list_ready_ttl_seconds = 0

    assert worker._application_list_ready(force_reload=True) is False
    assert all(operation[0] == "read" for operation in checkpoints.operations)


def test_positive_ttl_still_expires_even_for_schema_two_record():
    checkpoints = MemoryCheckpoints({
        "state": "applications_list_top",
        "position_schema": 2,
        "persistent_ready": True,
        "phone_boot_id": PHONE_BOOT_ID,
        "ready_until": datetime.now(timezone.utc) - timedelta(seconds=1),
    })
    worker = worker_at_list(checkpoints=checkpoints)
    worker.config.app_list_ready_ttl_seconds = 900

    assert worker._application_list_ready(force_reload=True) is False


def test_saved_aha_persistent_checkpoint_is_consumed_not_reused_twice():
    checkpoints = MemoryCheckpoints()
    worker = worker_at_list(checkpoints=checkpoints)
    worker.config.app_list_ready_ttl_seconds = 0
    worker._mark_application_list_ready()

    assert worker._application_list_ready(force_reload=True) is True
    worker._invalidate_application_list_ready()
    assert worker._application_list_ready(force_reload=True) is False
    assert checkpoints.document["state"] == "not_ready"


def test_persistent_checkpoint_boot_read_failure_cannot_send_tv_commands():
    checkpoints = MemoryCheckpoints({
        "state": "applications_list_top",
        "position_schema": 2,
        "persistent_ready": True,
        "phone_boot_id": PHONE_BOOT_ID,
        "ready_until": None,
    })
    worker = worker_at_list(checkpoints=checkpoints)
    worker.config.app_list_ready_ttl_seconds = 0
    worker.device.boot_id.side_effect = WorkerError("adb_timeout", "Synthetic boot read failure")

    with pytest.raises(WorkerError):
        worker.clear_and_open_app("jiohotstar", clear_data=True, open_app=True)

    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()


@pytest.mark.parametrize("value", [PHONE_BOOT_ID, PHONE_BOOT_ID.upper() + "\n"])
def test_boot_identity_is_read_without_ui_actions_and_normalized(value):
    device = AdbDevice(SimpleNamespace())
    device.shell = Mock(return_value=value)

    assert device.boot_id() == PHONE_BOOT_ID
    device.shell.assert_called_once_with("cat", "/proc/sys/kernel/random/boot_id", timeout=10)


@pytest.mark.parametrize("value", ["", "SYNTHETIC-SERIAL", PHONE_BOOT_ID + "\n" + PHONE_BOOT_ID])
def test_malformed_boot_identity_is_never_accepted_as_checkpoint_proof(value):
    device = AdbDevice(SimpleNamespace())
    device.shell = Mock(return_value=value)

    with pytest.raises(WorkerError) as caught:
        device.boot_id()

    assert caught.value.code == "phone_not_ready"


def test_database_invalidation_failure_stops_before_any_tv_movement(monkeypatch):
    checkpoints = MemoryCheckpoints()
    worker = worker_at_list(checkpoints=checkpoints)
    worker.config.app_list_ready_ttl_seconds = 0
    worker._mark_application_list_ready()
    checkpoints.update_one = Mock(side_effect=PyMongoError("Synthetic outage"))
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    with pytest.raises(WorkerError) as caught:
        worker.clear_and_open_app("sonyliv", clear_data=True, open_app=True)

    assert caught.value.code == "tv_checkpoint_unavailable"
    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()


@pytest.mark.parametrize("selector", ["Saved TV", "Retry scan"])
def test_remote_connection_recovery_discards_parked_checkpoint(monkeypatch, selector):
    worker = worker_at_list()
    worker.config.stb_device_label = "Saved TV"
    worker._invalidate_application_list_ready = Mock()
    # Exercise the real recovery method, not the fixture shortcut.
    del worker._ensure_jio_remote_ready
    worker.device.launch_activity = Mock()
    worker.device.dump_ui = Mock(side_effect=[
        fromstring(f"<hierarchy><node resource-id='remote_device_picker' text='{selector}' bounds='[0,0][100,100]' /></hierarchy>"),
        fromstring("<hierarchy><node resource-id='remote_dpad' /></hierarchy>"),
    ])
    worker.device.soft_keyboard_visible = Mock(return_value=False)
    worker.device.tap_known_android_permission = Mock(return_value=False)
    worker.device.tap_exact_label_in_root = Mock(side_effect=lambda _root, label, **_kwargs: label == selector)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker._ensure_jio_remote_ready()

    worker._invalidate_application_list_ready.assert_called_once_with()
    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()


def test_reconnect_does_not_tap_if_durable_position_cannot_be_invalidated(monkeypatch):
    checkpoints = MemoryCheckpoints()
    worker = worker_at_list(checkpoints=checkpoints)
    worker.config.app_list_ready_ttl_seconds = 0
    worker.config.stb_device_label = "Saved TV"
    worker._mark_application_list_ready()
    checkpoints.update_one = Mock(side_effect=PyMongoError("Synthetic outage"))
    del worker._ensure_jio_remote_ready
    worker.device.launch_activity = Mock()
    worker.device.dump_ui = Mock(return_value=fromstring(
        "<hierarchy><node text='Saved TV' bounds='[0,0][100,100]' /></hierarchy>"
    ))
    worker.device.tap_known_android_permission = Mock(return_value=False)
    worker.device.tap_exact_label_in_root = Mock(return_value=True)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    with pytest.raises(WorkerError) as caught:
        worker._ensure_jio_remote_ready()

    assert caught.value.code == "tv_checkpoint_unavailable"
    worker.device.tap_exact_label_in_root.assert_not_called()
    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()


def test_already_connected_remote_preserves_parked_checkpoint(monkeypatch):
    worker = worker_at_list()
    worker.config.stb_device_label = "Saved TV"
    worker._invalidate_application_list_ready = Mock()
    del worker._ensure_jio_remote_ready
    worker.device.launch_activity = Mock()
    worker.device.dump_ui = Mock(return_value=fromstring(
        "<hierarchy><node resource-id='remote_dpad' /></hierarchy>"
    ))
    worker.device.soft_keyboard_visible = Mock(return_value=False)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker._ensure_jio_remote_ready()

    worker._invalidate_application_list_ready.assert_not_called()
    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()


def reset_worker(*, lease=1, live_job=None):
    worker = worker_at_list(checkpoints=MemoryCheckpoints({
        "state": "applications_list_top",
        "position_schema": 2,
        "persistent_ready": True,
        "phone_boot_id": PHONE_BOOT_ID,
        "ready_until": None,
    }))
    worker.config.app_list_ready_ttl_seconds = 0
    worker.acquire_device_lease = Mock(return_value=lease)
    worker.release_device_lease = Mock()
    worker.jobs = SimpleNamespace(find_one=Mock(return_value=live_job))
    return worker


def assert_no_device_actions(worker):
    worker.device.require_unlocked.assert_not_called()
    worker.device.shell.assert_not_called()
    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()
    worker.device.boot_id.assert_not_called()
    worker._ensure_jio_remote_ready.assert_not_called()


def test_manual_checkpoint_reset_skips_when_other_worker_holds_device_lease():
    worker = reset_worker(lease=None)

    assert worker.reset_parked_tv_checkpoint_if_idle() is False

    worker.jobs.find_one.assert_not_called()
    worker.release_device_lease.assert_not_called()
    assert worker.tv_checkpoints.document["state"] == "applications_list_top"
    assert_no_device_actions(worker)


@pytest.mark.parametrize("live_state", LIVE_SESSION_STATES)
def test_manual_checkpoint_reset_cannot_interrupt_a_live_order(live_state):
    worker = reset_worker(live_job={"_id": "synthetic-order", "state": live_state})

    assert worker.reset_parked_tv_checkpoint_if_idle() is False

    worker.jobs.find_one.assert_called_once_with(
        {"state": {"$in": list(LIVE_SESSION_STATES)}}, {"_id": 1},
    )
    worker.release_device_lease.assert_called_once_with()
    assert worker.tv_checkpoints.document["state"] == "applications_list_top"
    assert_no_device_actions(worker)


def test_manual_checkpoint_reset_changes_only_position_while_idle():
    worker = reset_worker()
    events = []
    worker.acquire_device_lease.side_effect = lambda: events.append("lease") or 1
    worker.jobs.find_one.side_effect = lambda *_args: events.append("live-check") or None
    worker.release_device_lease.side_effect = lambda: events.append("release")

    assert worker.reset_parked_tv_checkpoint_if_idle() is True

    assert events == ["lease", "live-check", "release"]
    assert worker.tv_checkpoints.document["state"] == "not_ready"
    assert worker._app_list_ready_until_monotonic == 0
    assert len(worker.tv_checkpoints.operations) == 1
    assert worker.tv_checkpoints.operations[0][0] == "write"
    assert_no_device_actions(worker)


@pytest.mark.parametrize("failure_location", ["live-check", "invalidation"])
def test_manual_checkpoint_reset_releases_lease_after_database_failure(failure_location):
    worker = reset_worker()
    if failure_location == "live-check":
        worker.jobs.find_one.side_effect = PyMongoError("Synthetic live read outage")
        expected_error = PyMongoError
    else:
        worker.tv_checkpoints.update_one = Mock(side_effect=PyMongoError("Synthetic write outage"))
        expected_error = WorkerError

    with pytest.raises(expected_error):
        worker.reset_parked_tv_checkpoint_if_idle()

    worker.release_device_lease.assert_called_once_with()
    assert_no_device_actions(worker)


def test_cli_checkpoint_reset_flag_is_opt_in_and_keeps_preflight_once_options():
    parser = build_parser()

    assert parser.parse_args([]).reset_tv_checkpoint is False
    args = parser.parse_args(["--reset-tv-checkpoint"])
    assert args.reset_tv_checkpoint is True
    assert args.preflight is False
    assert args.once is False
    assert parser.parse_args(["--preflight"]).preflight is True
    assert parser.parse_args(["--once"]).once is True


def test_schema_two_expiring_checkpoint_is_rejected_after_phone_reboot():
    checkpoints = MemoryCheckpoints({
        "state": "applications_list_top",
        "position_schema": 2,
        "persistent_ready": False,
        "phone_boot_id": "15fc8f72-c272-439c-a75c-b9b59d8d729c",
        "ready_until": datetime.now(timezone.utc) + timedelta(minutes=10),
    })
    worker = worker_at_list(checkpoints=checkpoints)
    worker.config.app_list_ready_ttl_seconds = 900

    assert worker._application_list_ready(force_reload=True) is False
    worker.device.remote_key.assert_not_called()
    worker.device.remote_repeat.assert_not_called()
