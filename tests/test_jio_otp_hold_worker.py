"""Offline worker hold/standby/input regressions: no real MongoDB or ADB."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree.ElementTree import Element, SubElement

import mongomock
import pytest

from tests.test_jio_mobile_replacement_safety import NumberDevice, editor
from workers.jio_stb_worker import MYJIO_PACKAGE, AdbDevice, JioWorker, WorkerError


def job(**fields):
    now = datetime.now(timezone.utc)
    return {"_id": "held-job", "state": "ready_verify_otp", "created_at": now,
            "updated_at": now, "lease_owner": "offline-worker",
            "lease_until": now + timedelta(minutes=5), "device_fencing_token": 9,
            "otp_generation": 3, "mobile_ciphertext": "synthetic-mobile",
            "otp_ciphertext": "synthetic-otp", "otp_request_confirmed": True,
            "otp_expires_at": now + timedelta(minutes=5),
            "job_expires_at": now + timedelta(minutes=10), "attempts": {"verify_otp": 0},
            **fields}


def worker_with(*documents):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="offline-worker", device_id="offline-device",
                                    lease_seconds=120, dry_run=False)
    worker.jobs = mongomock.MongoClient(tz_aware=True).db.jobs
    if documents:
        worker.jobs.insert_many(deepcopy(documents))
    worker.acquire_device_lease = Mock(return_value=9)
    worker._require_device_input_owned = Mock()
    worker.heartbeat = Mock()
    worker.decrypt = Mock(return_value="9000100020")
    return worker


def otp_page(value="", *, destination="6789", masked=False, reversed_order=False):
    root = Element("hierarchy")
    SubElement(root, "node", text="Enter OTP")
    SubElement(root, "node", text=f"OTP sent to mobile ending {destination}")
    cells = list(range(6))
    if reversed_order:
        cells.reverse()
    for index in cells:
        x = 100 + 100 * index
        SubElement(root, "node", text="*" if masked else value[index:index + 1], **{
            "class": "android.widget.EditText", "bounds": f"[{x},400][{x + 80},480]",
        })
    return root


@pytest.mark.parametrize("previous", [0, 1, 2])
def test_first_three_rejections_keep_same_otp_without_resend(previous):
    document = job(invalid_otp_entries=previous, invalid_otp_entries_total=previous)
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "awaiting_customer_otp"
    assert saved["otp_retry_reason"] == "incorrect_otp"
    assert saved["invalid_otp_entries_total"] == previous + 1
    assert saved["otp_generation"] == document["otp_generation"]
    assert saved["otp_expires_at"] == document["otp_expires_at"].replace(
        microsecond=(document["otp_expires_at"].microsecond // 1000) * 1000)
    assert "otp_ciphertext" not in saved and "lease_owner" not in saved
    assert "otp_hold_count" not in saved


def test_fourth_confirmed_rejection_persists_one_bounded_hold_and_extends_expiry():
    document = job(invalid_otp_entries=3, invalid_otp_entries_total=3)
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "otp_retry_hold" and saved["otp_hold_count"] == 1
    assert saved["invalid_otp_entries_total"] == 4
    assert saved["otp_hold_until"] - saved["otp_hold_started_at"] == timedelta(minutes=30)
    assert saved["job_expires_at"] >= saved["otp_hold_until"] + timedelta(minutes=5)
    assert "otp_ciphertext" not in saved and "next_attempt_at" not in saved


@pytest.mark.parametrize(("total", "expected"), [(4, "awaiting_customer_otp"), (5, "manual_review")])
def test_resend_cannot_reset_total_or_start_a_second_hold(total, expected):
    document = job(otp_generation=100, invalid_otp_entries=0,
                   invalid_otp_entries_total=total, otp_hold_count=1)
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == expected
    assert saved["invalid_otp_entries_total"] == total + 1
    assert saved["otp_hold_count"] == 1


@pytest.mark.parametrize("corrupt", [-1, "0", True, []])
def test_malformed_total_fails_closed_to_owner_review(corrupt):
    document = job(invalid_otp_entries_total=corrupt)
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    assert worker.jobs.find_one({"_id": document["_id"]})["state"] == "manual_review"


def test_stale_device_fence_cannot_count_rejection_or_overwrite_new_job():
    snapshot = job(invalid_otp_entries_total=3)
    worker = worker_with({**snapshot, "device_fencing_token": 10})
    worker.requeue_rejected_customer_otp(snapshot)
    saved = worker.jobs.find_one({"_id": snapshot["_id"]})
    assert saved["state"] == "ready_verify_otp"
    assert saved["invalid_otp_entries_total"] == 3


def held(**fields):
    now = datetime.now(timezone.utc)
    return {**job(state="otp_retry_hold", lease_owner=None, lease_until=None,
                  otp_hold_started_at=now, otp_hold_until=now + timedelta(minutes=30),
                  invalid_otp_entries_total=4, otp_hold_count=1), **fields}


def test_hold_yields_to_pending_number_request():
    worker = worker_with(held(), job(_id="new-job", state="ready_request_otp",
                                    lease_owner=None, lease_until=None))
    assert worker.claim_job()["_id"] == "new-job"


def test_hold_resumes_early_when_no_other_order_exists():
    worker = worker_with(held())
    assert worker.claim_job()["_id"] == "held-job"


def test_hold_deadline_makes_order_eligible_ahead_of_new_not_started_jobs():
    worker = worker_with(held(otp_hold_until=datetime.now(timezone.utc) - timedelta(seconds=1)),
                         job(_id="new-job", state="ready_request_otp",
                             lease_owner=None, lease_until=None))
    assert worker.claim_job()["_id"] == "held-job"


@pytest.mark.parametrize("active_state", ["awaiting_customer_otp", "ready_verify_otp", "ready_stb"])
def test_overdue_hold_never_interrupts_an_active_otp_or_tv_session(active_state):
    worker = worker_with(held(otp_hold_until=datetime.now(timezone.utc) - timedelta(seconds=1)),
                         job(_id="active-job", state=active_state, lease_owner=None, lease_until=None))
    claimed = worker.claim_job()
    if active_state == "awaiting_customer_otp":
        assert claimed is None
    else:
        assert claimed["_id"] == "active-job"


@pytest.mark.parametrize(("destination", "expired", "expected"), [
    ("6789", False, "awaiting_customer_otp"),
    ("9999", False, "awaiting_customer_resend"),
    ("6789", True, "awaiting_customer_resend"),
])
def test_hold_resume_requires_same_destination_and_valid_window(destination, expired, expected):
    document = held()
    if expired:
        document["otp_expires_at"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    worker = worker_with(document)
    claimed = worker.claim_job()
    worker.device = SimpleNamespace(foreground_package=Mock(return_value=MYJIO_PACKAGE),
                                    dump_ui=Mock(return_value=otp_page(destination=destination)))
    worker.request_otp = Mock(side_effect=AssertionError("No automatic Generate OTP"))
    worker.resume_held_customer_otp(claimed)
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == expected
    assert saved["invalid_otp_entries_total"] == 4 and saved["otp_hold_count"] == 1
    assert "otp_hold_released_at" in saved
    worker.request_otp.assert_not_called()


@pytest.mark.parametrize("resend_count", [None, 0, 1, 2, True, "1", -1])
@pytest.mark.parametrize("window_lost", ["expired", "wrong_destination"])
def test_released_hold_respects_fresh_request_quota_and_marks_idle_cleanup(resend_count, window_lost):
    expiry = datetime.now(timezone.utc) + timedelta(minutes=4)
    if window_lost == "expired":
        expiry -= timedelta(minutes=5)
    document = held(otp_expires_at=expiry, otp_expiry_requeues=resend_count,
                    otp_accepted_at=datetime.now(timezone.utc), resend_available_at=expiry)
    worker = worker_with(document)
    claimed = worker.claim_job()
    worker.device = SimpleNamespace(foreground_package=Mock(return_value=MYJIO_PACKAGE),
                                    dump_ui=Mock(return_value=otp_page(destination="1111")))
    worker.request_otp = Mock(side_effect=AssertionError("No automatic Generate OTP"))
    worker.resume_held_customer_otp(claimed)
    saved = worker.jobs.find_one({"_id": document["_id"]})
    can_request_fresh = resend_count is None or type(resend_count) is int and resend_count == 0
    assert saved["state"] == ("awaiting_customer_resend" if can_request_fresh else "manual_review")
    assert saved["otp_idle_cleanup_pending"] is True and saved["otp_request_confirmed"] is False
    assert saved["invalid_otp_entries_total"] == 4 and saved["otp_hold_count"] == 1
    assert "otp_accepted_at" in saved  # Hold expiry must not reopen automatic-refund eligibility.
    assert saved["otp_expiry_requeues"] == resend_count
    assert "otp_expires_at" not in saved and "otp_ciphertext" not in saved
    assert ("resend_available_at" in saved) is can_request_fresh
    worker.request_otp.assert_not_called()


def test_same_valid_held_window_is_reusable_even_after_fresh_allowance_is_spent():
    document = held(otp_expiry_requeues=1)
    worker = worker_with(document)
    claimed = worker.claim_job()
    worker.device = SimpleNamespace(foreground_package=Mock(return_value=MYJIO_PACKAGE),
                                    dump_ui=Mock(return_value=otp_page()))
    worker.request_otp = Mock(side_effect=AssertionError("Do not resend a valid OTP"))
    worker.resume_held_customer_otp(claimed)
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "awaiting_customer_otp" and saved["otp_request_confirmed"] is True
    assert saved["otp_expiry_requeues"] == 1 and saved["invalid_otp_entries_total"] == 4
    assert "otp_ciphertext" not in saved
    worker.request_otp.assert_not_called()


def test_legacy_hold_without_resend_counter_can_offer_one_confirmed_request():
    document = held(otp_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
    assert "otp_expiry_requeues" not in document
    worker = worker_with(document)
    worker.resume_held_customer_otp(worker.claim_job())
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "awaiting_customer_resend"
    assert saved["otp_idle_cleanup_pending"] is True
    assert "otp_expiry_requeues" not in saved


def test_exhausted_hold_can_clear_abandoned_number_as_soon_as_phone_is_idle():
    document = held(otp_expiry_requeues=1,
                    otp_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
    worker = worker_with(document)
    worker.resume_held_customer_otp(worker.claim_job())
    worker.device = NumberDevice("9000100022")
    worker._open_mobile_entry = Mock(return_value=(None, editor("9000100022")))
    assert worker.prepare_expired_otp_standby_if_idle() is True
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "manual_review" and saved["otp_idle_cleanup_pending"] is False
    assert worker.device.number == ""
    assert not any(event[0] in {"type", "generate"} for event in worker.device.events)


def test_expired_otp_moves_to_resend_without_generating_otp():
    document = job(state="awaiting_customer_otp",
                   otp_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
    worker = worker_with(document)
    worker._expire_unconfirmed_otp_requests(datetime.now(timezone.utc))
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "awaiting_customer_resend"
    assert saved["otp_idle_cleanup_pending"] is True
    assert "otp_ciphertext" not in saved and "otp_expires_at" not in saved


def test_idle_expired_window_clears_all_ten_digits_without_a_cold_restart():
    document = job(state="awaiting_customer_resend", otp_idle_cleanup_pending=True)
    worker = worker_with(document)
    worker.device = NumberDevice("9000100022")
    worker._open_mobile_entry = Mock(return_value=(None, editor("9000100022")))
    assert worker.prepare_expired_otp_standby_if_idle() is True
    assert worker.device.number == ""
    worker._open_mobile_entry.assert_called_once()
    assert worker._open_mobile_entry.call_args.kwargs["warm_only"] is True
    assert worker.jobs.find_one({"_id": document["_id"]})["otp_idle_cleanup_pending"] is False
    assert not any(event[0] in {"type", "generate"} for event in worker.device.events)


@pytest.mark.parametrize("other_state", [
    "preparing", "ready_request_otp", "awaiting_customer_otp", "ready_verify_otp",
    "ready_stb", "otp_retry_hold",
])
def test_idle_cleanup_does_not_touch_phone_while_any_live_order_exists(other_state):
    worker = worker_with(job(state="awaiting_customer_resend", otp_idle_cleanup_pending=True),
                         job(_id="new-job", state=other_state))
    worker._open_mobile_entry = Mock(side_effect=AssertionError("Live order must be preserved"))
    assert worker.prepare_expired_otp_standby_if_idle() is False
    worker._open_mobile_entry.assert_not_called()


def test_queue_arrival_between_navigation_and_clear_prevents_number_deletion():
    worker = worker_with(job(state="awaiting_customer_resend", otp_idle_cleanup_pending=True))
    worker.device = NumberDevice("9000100022")

    def navigate(**_kwargs):
        worker.jobs.insert_one(job(_id="arriving-job", state="ready_request_otp"))
        return None, editor("9000100022")

    worker._open_mobile_entry = Mock(side_effect=navigate)
    assert worker.prepare_expired_otp_standby_if_idle() is False
    assert worker.device.number == "9000100022"


def test_six_cells_are_ordered_by_visual_bounds_not_accessibility_traversal():
    assert JioWorker._visible_otp_digits(otp_page("123456", reversed_order=True)) == "123456"


@pytest.mark.parametrize("text", ["*", "•", "OTP", "Enter OTP", "abc123"])
def test_masked_or_non_numeric_otp_is_not_proven_empty(text):
    root = Element("hierarchy")
    SubElement(root, "node", text=text, **{"class": "android.widget.EditText"})
    assert JioWorker._visible_otp_digits(root) is None


def test_clear_correction_uses_end_of_every_cell_and_requires_visible_empty_result():
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(clear_otp_cells=Mock(), dump_ui=Mock(return_value=otp_page()))
    guard = Mock()
    assert worker._visible_otp_digits(worker._clear_otp_editors(
        otp_page("654321"), before_input=guard)) == ""
    points = worker.device.clear_otp_cells.call_args.args[0]
    assert points == [(672, 440), (572, 440), (472, 440), (372, 440), (272, 440), (172, 440)]
    assert worker.device.clear_otp_cells.call_args.kwargs["before_input"] is guard


def test_unknown_clear_result_never_allows_new_otp_typing():
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(clear_otp_cells=Mock(), dump_ui=Mock(return_value=otp_page(masked=True)))
    with pytest.raises(WorkerError, match="empty OTP field"):
        worker._clear_otp_editors(otp_page("654321"))


@pytest.mark.parametrize("points", [[], [(True, 2)], [(5001, 2)], [(1, -1)], [(1, 2, 3)]])
def test_invalid_input_coordinates_never_launch_an_adb_script(points):
    device = AdbDevice(SimpleNamespace())
    device.shell = Mock()
    with pytest.raises(WorkerError):
        device.clear_otp_cells(points, expected_package=MYJIO_PACKAGE)
    device.shell.assert_not_called()


def test_second_batch_checks_order_guard_before_entering_remaining_digits():
    device = AdbDevice(SimpleNamespace())
    device.require_foreground = Mock()
    device.shell = Mock()
    guard = Mock(side_effect=[None, WorkerError("job_state_changed", "Order cancelled")])
    with pytest.raises(WorkerError):
        device.type_otp_cells("123456", [(100 + i, 200) for i in range(6)],
                              expected_package=MYJIO_PACKAGE, before_input=guard)
    assert device.shell.call_count == 1
    assert "input text 4" not in device.shell.call_args.args[-1]


def test_failed_input_batch_retains_fence_until_remote_timeout_and_hides_secret(monkeypatch):
    import time
    real_monotonic = time.monotonic
    device = AdbDevice(SimpleNamespace())
    device.require_foreground = Mock()
    device.shell = Mock(side_effect=WorkerError("adb_timeout", "secret=123456"))
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time", SimpleNamespace(
        monotonic=Mock(side_effect=[100, 101]), sleep=sleep))
    assert time.monotonic is real_monotonic  # Synthetic ticks must not reach Mongo monitor threads.
    with pytest.raises(WorkerError) as caught:
        device.type_otp_cells("123456", [(100 + i, 200) for i in range(6)], expected_package=MYJIO_PACKAGE)
    assert caught.value.code == "otp_input_incomplete"
    assert "123456" not in str(caught.value)
    sleep.assert_called_once_with(8)
    assert device.shell.call_count == 1


def health_worker():
    worker = worker_with()
    del worker.heartbeat
    worker.config.dry_run = False
    worker.config.stb_clear_data_enabled = True
    worker.config.live_profile_ack = ""
    worker.config.phone_serial = "TEST-SERIAL-1234"
    worker.config.configured_apps = lambda: ["jiohotstar"]
    worker.status = SimpleNamespace(update_one=Mock())
    worker._last_heartbeat_monotonic = 0.0
    worker._application_list_ready = Mock(side_effect=WorkerError("adb_command_failed", "private detail"))
    return worker


@pytest.mark.parametrize("code", ["adb_command_failed", "phone_locked", "database_unavailable"])
def test_failed_preflight_health_never_reads_adb_again_before_recovery(code):
    worker = health_worker()
    worker.heartbeat("degraded", code, force=True)
    worker._application_list_ready.assert_not_called()
    fields = worker.status.update_one.call_args.args[1]["$set"]
    assert fields["state"] == "degraded" and fields["last_error_code"] == code
    assert fields["stb_app_list_ready"] is False


def test_disconnect_during_normal_health_read_publishes_degraded_instead_of_crashing():
    worker = health_worker()
    worker.heartbeat("ready", force=True)
    fields = worker.status.update_one.call_args.args[1]["$set"]
    assert fields["state"] == "degraded"
    assert fields["last_error_code"] == "adb_command_failed"
    assert fields["stb_app_list_ready"] is False
    assert "private detail" not in repr(fields)
    assert worker._app_list_ready_until_monotonic == 0.0


def test_programming_errors_in_health_are_not_hidden_as_transport_failures():
    worker = health_worker()
    worker._application_list_ready.side_effect = ValueError("coding bug")
    with pytest.raises(ValueError):
        worker.heartbeat("ready", force=True)
