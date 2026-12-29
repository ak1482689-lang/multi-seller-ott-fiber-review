"""Synthetic TV-boundary tests: never select an app from an uncertain row."""

from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from workers.jio_stb_worker import (
    BOUNDED_UI_RECOVERY_ERRORS,
    INFRASTRUCTURE_RECOVERY_ERRORS,
    JIOHOME_PACKAGE,
    JioWorker,
    RETRYABLE_STB_ERRORS,
    VERIFIED_STB_PROFILE,
    WorkerError,
)


def prepared_worker():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        worker_id="test-worker",
        stb_clear_data_enabled=True,
        live_profile_ack=VERIFIED_STB_PROFILE,
        settings_sequence=("HOME", "OK"),
        list_normalize_up_count=30,
        row_step_delay_ms=10,
        tv_key_delay_ms=250,
        app_down_count=lambda _app: 22,
    )
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), shell=Mock(return_value=""),
        remote_repeat=Mock(), remote_key=Mock(),
    )
    worker._ensure_jio_remote_ready = Mock()
    worker._app_list_ready_until_monotonic = float("inf")
    return worker


def test_uncertain_down_consumes_checkpoint_without_app_selection_or_data_clear():
    worker = prepared_worker()
    worker.device.remote_repeat.side_effect = [None, WorkerError(
        "remote_rows_uncertain", "The row batch could not be confirmed",
    )]

    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_app("sonyliv", clear_data=True, open_app=True)

    assert error.value.code == "remote_rows_uncertain"
    assert worker.device.remote_repeat.call_args_list == [
        call("UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=10),
        call("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10),
    ]
    worker.device.remote_key.assert_not_called()
    assert worker._application_list_ready() is False


def test_manual_retry_after_uncertain_down_rebuilds_top_before_reselecting(monkeypatch):
    worker = prepared_worker()
    worker.device.remote_repeat.side_effect = [None, WorkerError("remote_rows_uncertain", "Unconfirmed")]
    with pytest.raises(WorkerError):
        worker.clear_and_open_app("sonyliv", clear_data=False, open_app=False)
    worker.device.remote_repeat.reset_mock(side_effect=True)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app("sonyliv", clear_data=False, open_app=False)

    assert worker.device.remote_key.call_args_list[:2] == [
        call("HOME", expected_package=JIOHOME_PACKAGE),
        call("OK", expected_package=JIOHOME_PACKAGE),
    ]
    assert worker.device.remote_repeat.call_args_list == [
        call("UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=10),
        call("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10),
    ]


def test_uncertain_batch_is_not_automatically_recovered_from_an_unknown_position():
    assert "remote_rows_uncertain" not in RETRYABLE_STB_ERRORS
    assert "remote_rows_uncertain" not in INFRASTRUCTURE_RECOVERY_ERRORS
    assert "remote_rows_uncertain" not in BOUNDED_UI_RECOVERY_ERRORS
    worker = prepared_worker()
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()

    worker.fail_job(
        {"_id": "synthetic-job", "state": "ready_stb"}, "stb",
        WorkerError("remote_rows_uncertain", "Unconfirmed batch"),
    )

    update = worker.jobs.update_one.call_args.args[1]
    assert update["$set"]["state"] == "manual_review"
    assert update["$set"]["failure_code"] == "remote_rows_uncertain"
    assert "next_attempt_at" not in update["$set"]
    assert "lease_owner" in update["$unset"]
