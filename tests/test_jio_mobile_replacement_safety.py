"""Synthetic, offline MyJio number edits; no ADB or real job access."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, call
from xml.etree.ElementTree import Element, SubElement, fromstring

import pytest

from workers.jio_stb_worker import (
    MOBILE_ALREADY_REGISTERED,
    MYJIO_PACKAGE,
    OTP_REQUESTED,
    JioWorker,
    WorkerError,
)

OLD_NUMBER = "9000100022"
NEW_NUMBER = "9000100020"


def editor(number="", *, registered=None):
    root = Element("hierarchy")
    SubElement(root, "node", text="Registered mobile number")
    if registered is not None:
        SubElement(root, "node", text="Current number :")
        SubElement(root, "node", text=registered, **{"class": "android.widget.TextView"})
    SubElement(root, "node", text=number, **{
        "class": "android.widget.EditText", "bounds": "[20,800][1000,1000]",
    })
    SubElement(root, "node", text="Generate OTP", enabled="true", clickable="true",
               bounds="[100,1100][980,1300]")
    return root


class NumberDevice:
    """Models a cursor-aware field without connecting any device."""

    def __init__(self, number="", *, broken_end=False, broken_forward=False):
        self.number = number
        self.cursor = len(number) // 2
        self.broken_end = broken_end
        self.broken_forward = broken_forward
        self.events = []
        self.require_unlocked = Mock()
        self.foreground_package = Mock(return_value=MYJIO_PACKAGE)
        self.require_foreground = Mock()
        self.resume_package = Mock()
        self.tap_reference = Mock()
        self.dump_count = 0

    def tap(self, x, y, **kwargs):
        assert kwargs["expected_package"] == MYJIO_PACKAGE
        if y == 900:
            self.events.append(("focus", x, y))
            self.cursor = len(self.number) if x > 950 else len(self.number) // 2
        else:
            self.events.append(("generate", x, y))

    def clear_focused_text(self, max_characters, **kwargs):
        assert kwargs["expected_package"] == MYJIO_PACKAGE
        self.events.append(("clear", max_characters))
        if not self.broken_end:
            self.cursor = len(self.number)
        else:
            self.cursor = min(self.cursor, 4)
        amount = min(self.cursor, max_characters)
        self.number = self.number[:self.cursor - amount] + self.number[self.cursor:]
        self.cursor -= amount

    def clear_focused_text_from_start(self, max_characters, **kwargs):
        assert kwargs["expected_package"] == MYJIO_PACKAGE
        self.events.append(("forward_clear", max_characters))
        if not self.broken_forward:
            self.number = self.number[max_characters:]
            self.cursor = 0

    def type_digits(self, number, **kwargs):
        assert kwargs["expected_package"] == MYJIO_PACKAGE
        assert self.number == "", "Replacement reached a field containing old digits"
        assert len(number) == 10
        self.events.append(("type", len(number)))
        self.number = self.number[:self.cursor] + number + self.number[self.cursor:]
        self.cursor += len(number)

    def dump_ui(self, **kwargs):
        assert kwargs["expected_package"] == MYJIO_PACKAGE
        self.dump_count += 1
        self.events.append(("scan",))
        return editor(self.number)


def parked_worker(number="", **device_options):
    worker = object.__new__(JioWorker)
    worker.device = NumberDevice(number, **device_options)
    worker._myjio_mobile_entry_ready = True
    worker._prepared_mobile_entry_root = editor(number)
    worker._open_mobile_entry = Mock(side_effect=AssertionError("Cold route is forbidden here"))
    # These tests isolate safe number replacement; provider response evidence
    # is covered separately in test_jio_provider_request_recovery.py.
    worker._observe_otp_request = Mock(return_value=OTP_REQUESTED)
    return worker


def test_populated_editor_taps_end_fully_clears_then_enters_ten_digits(monkeypatch):
    worker = parked_worker(OLD_NUMBER)
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)
    submit = Mock(side_effect=lambda: worker.device.events.append(("submit_checkpoint",)))

    assert worker.request_otp(NEW_NUMBER, before_submit=submit) == OTP_REQUESTED

    assert worker.device.number == NEW_NUMBER
    assert worker.device.events == [
        ("focus", 984, 900), ("clear", 10), ("scan",), ("type", 10),
        ("scan",), ("submit_checkpoint",), ("generate", 540, 1200),
    ]
    worker._open_mobile_entry.assert_not_called()
    sleep.assert_not_called()


def test_ignored_move_end_gets_one_forward_clear_before_new_input():
    worker = parked_worker(OLD_NUMBER, broken_end=True)

    assert worker.request_otp(NEW_NUMBER) == OTP_REQUESTED

    assert worker.device.number == NEW_NUMBER
    kinds = [event[0] for event in worker.device.events]
    assert kinds == ["focus", "clear", "scan", "focus", "forward_clear", "scan",
                     "type", "scan", "generate"]


def test_failed_full_clear_never_types_replacement_or_generates_otp():
    worker = parked_worker(OLD_NUMBER, broken_end=True, broken_forward=True)
    submit = Mock()

    with pytest.raises(WorkerError) as caught:
        worker.request_otp(NEW_NUMBER, before_submit=submit)

    assert caught.value.code == "mobile_field_not_cleared"
    assert all(event[0] not in {"type", "generate"} for event in worker.device.events)
    submit.assert_not_called()


def test_blank_warm_editor_avoids_clear_and_extra_hierarchy_dump(monkeypatch):
    worker = parked_worker()
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    assert worker.request_otp(NEW_NUMBER) == OTP_REQUESTED

    assert worker.device.dump_count == 1
    assert [event[0] for event in worker.device.events] == ["focus", "type", "scan", "generate"]
    sleep.assert_not_called()


def test_same_registered_number_still_skips_all_number_input_and_otp():
    worker = parked_worker()
    worker._prepared_mobile_entry_root = editor(registered=NEW_NUMBER)
    submit = Mock()

    assert worker.request_otp(NEW_NUMBER, before_submit=submit) == MOBILE_ALREADY_REGISTERED

    assert worker.device.events == []
    submit.assert_not_called()


@pytest.mark.parametrize("header", [True, False])
def test_abandoned_otp_navigates_back_once_and_reuses_personal_information(header, monkeypatch):
    otp = fromstring('<hierarchy><node text="Enter OTP" />'
                     '<node class="android.widget.EditText" /></hierarchy>')
    if header:
        SubElement(otp, "node", **{
            "content-desc": "Back button", "clickable": "true", "bounds": "[20,40][120,140]",
        })
    personal = fromstring('<hierarchy><node text="Personal information" />'
                          '<node text="Registered mobile number" clickable="true" '
                          'bounds="[20,350][1000,450]" /></hierarchy>')
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(side_effect=[otp, personal]), tap=Mock(), require_foreground=Mock(),
        shell=Mock(), resume_package=Mock(),
    )
    worker._wait_for_mobile_entry = Mock(return_value=editor(OLD_NUMBER))
    worker._wait_for_myjio_text = Mock(side_effect=AssertionError("Cold navigation forbidden"))
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    outcome, root = worker._open_mobile_entry()

    assert outcome is None
    assert worker._mobile_edit_digits(worker._mobile_edit_node(root)) == OLD_NUMBER
    if header:
        assert worker.device.tap.call_args_list == [
            call(70, 90, expected_package=MYJIO_PACKAGE),
            call(510, 400, expected_package=MYJIO_PACKAGE),
        ]
        worker.device.shell.assert_not_called()
    else:
        worker.device.shell.assert_called_once_with("input", "keyevent", "4")
        worker.device.tap.assert_called_once_with(510, 400, expected_package=MYJIO_PACKAGE)
    worker.device.resume_package.assert_not_called()
    worker._wait_for_myjio_text.assert_not_called()
    sleep.assert_not_called()


def test_guard_loss_after_clear_prevents_replacement_and_submit_marker():
    worker = parked_worker(OLD_NUMBER)
    submit = Mock()

    def guard():
        if any(event[0] == "clear" for event in worker.device.events):
            raise WorkerError("job_state_changed", "Synthetic cancellation")

    with pytest.raises(WorkerError) as caught:
        worker.request_otp(NEW_NUMBER, before_input=guard, before_submit=submit)

    assert caught.value.code == "job_state_changed"
    assert all(event[0] not in {"type", "generate"} for event in worker.device.events)
    submit.assert_not_called()


def synthetic_job():
    return {
        "_id": "synthetic-order", "state": "ready_request_otp", "lease_owner": "synthetic-worker",
        "device_fencing_token": 9, "otp_generation": 2, "mobile_ciphertext": "synthetic-ciphertext",
        "cycle_number": 1, "job_kind": "monthly_cycle",
        "lease_until": datetime.now(timezone.utc) + timedelta(minutes=5),
    }


def ownership_worker():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="synthetic-worker", device_id="synthetic-device")
    worker._device_fencing_token = 9
    worker.jobs = SimpleNamespace(find_one=Mock(return_value={"_id": "synthetic-order"}))
    worker.device_leases = SimpleNamespace(find_one=Mock(return_value={"_id": "synthetic-device"}))
    worker.heartbeat = Mock()
    return worker


def test_input_guard_checks_exact_job_revision_cancel_actor_and_device_fences():
    worker = ownership_worker()
    job = synthetic_job()

    worker._require_otp_request_owned(job)

    query, projection = worker.jobs.find_one.call_args.args
    expiry = query.pop("lease_until")
    assert expiry["$type"] == "date"
    assert expiry["$gt"].tzinfo == timezone.utc
    assert query == {
        "_id": job["_id"], "state": "ready_request_otp", "lease_owner": "synthetic-worker",
        "device_fencing_token": 9, "cycle_number": 1, "job_kind": "monthly_cycle",
        "number_backend": {"$exists": False},
        "otp_generation": 2, "mobile_ciphertext": "synthetic-ciphertext",
        "customer_cancelled_at": {"$exists": False}, "customer_cancel_refund_pending": {"$ne": True},
    }
    assert projection == {"_id": 1}
    device_query, projection = worker.device_leases.find_one.call_args.args
    assert device_query["owner"] == "synthetic-worker"
    assert device_query["fencing_token"] == 9
    assert device_query["lease_until"]["$gt"].tzinfo == timezone.utc
    assert device_query["lease_until"]["$type"] == "date"
    assert projection == {"_id": 1}


@pytest.mark.parametrize("missing", ["job", "device", "token"])
def test_stale_job_or_lost_device_lease_is_rejected_before_any_input(missing):
    worker = ownership_worker()
    job = synthetic_job()
    if missing == "job":
        worker.jobs.find_one.return_value = None
    elif missing == "device":
        worker.device_leases.find_one.return_value = None
    else:
        worker._device_fencing_token = 10

    with pytest.raises(WorkerError) as caught:
        worker._require_otp_request_owned(job)

    assert caught.value.code == ("job_state_changed" if missing == "job" else "lease_lost")


def test_stale_request_failure_is_not_written_over_changed_or_cancelled_job():
    worker = ownership_worker()
    worker.jobs.find_one.return_value = None
    worker.jobs.update_one = Mock()
    worker.defer_recoverable_error = Mock()

    worker.fail_job(synthetic_job(), "request_otp", WorkerError("mobile_input_not_ready", "Synthetic"))

    worker.jobs.update_one.assert_not_called()
    worker.defer_recoverable_error.assert_not_called()


def test_process_request_before_input_does_not_mark_submit_and_generate_cas_is_revision_fenced():
    worker = ownership_worker()
    worker.config.dry_run = False
    worker.config.otp_timeout_seconds = 300
    worker.jobs.update_one = Mock(return_value=SimpleNamespace(matched_count=1))
    worker.decrypt = Mock(return_value=NEW_NUMBER)
    worker.heartbeat = Mock()
    observed = []

    def request(_number, *, before_input, before_submit):
        before_input()
        observed.append(worker.jobs.update_one.call_count)
        before_submit()
        observed.append(worker.jobs.update_one.call_count)
        return OTP_REQUESTED

    worker.request_otp = Mock(side_effect=request)

    worker.process_job(synthetic_job())

    assert observed == [0, 1]
    assert worker.jobs.update_one.call_count == 2
    for index, invocation in enumerate(worker.jobs.update_one.call_args_list):
        query = invocation.args[0].copy()
        expiry = query.pop("lease_until")
        assert query == {
            "_id": "synthetic-order", "state": "ready_request_otp",
            "lease_owner": "synthetic-worker", "device_fencing_token": 9,
            "cycle_number": 1, "job_kind": "monthly_cycle", "otp_generation": 2,
            "mobile_ciphertext": "synthetic-ciphertext",
            "customer_cancelled_at": {"$exists": False},
            "customer_cancel_refund_pending": {"$ne": True},
            "number_backend": ({"$exists": False} if index == 0 else
                {"$eq": "adb", "$type": "string", "$not": {"$type": "array"}}),
        }
        assert expiry["$type"] == "date"
        assert expiry["$gt"].tzinfo == timezone.utc
    checkpoint = worker.jobs.update_one.call_args_list[0].args[1]
    assert isinstance(checkpoint["$set"]["otp_submit_started_at"], datetime)
    result = worker.jobs.update_one.call_args_list[1].args[1]
    assert result["$set"]["otp_generation"] == 3
    assert result["$set"]["state"] == "awaiting_customer_otp"


def test_process_changed_request_stops_without_failure_or_submit_writes():
    worker = ownership_worker()
    worker.config.dry_run = False
    worker.config.otp_timeout_seconds = 300
    worker.jobs.find_one.return_value = None
    worker.jobs.update_one = Mock()
    worker.decrypt = Mock(return_value=NEW_NUMBER)
    worker.fail_job = Mock()

    def request(_number, *, before_input, before_submit):
        before_input()
        pytest.fail("Stale job passed the input fence")

    worker.request_otp = Mock(side_effect=request)

    worker.process_job(synthetic_job())

    worker.jobs.update_one.assert_not_called()
    worker.fail_job.assert_not_called()


def test_same_number_outcome_atomically_closes_actions_without_claiming_an_otp():
    worker = ownership_worker()
    worker.config.dry_run = False
    worker.config.otp_timeout_seconds = 300
    worker.jobs.update_one = Mock(return_value=SimpleNamespace(matched_count=1))
    worker.decrypt = Mock(return_value=NEW_NUMBER)
    worker.request_otp = Mock(return_value=MOBILE_ALREADY_REGISTERED)
    worker.job_still_owned = Mock(side_effect=[True, False])
    job = {**synthetic_job(), "mobile_change_count": 2}

    worker.process_job(job)

    update = worker.jobs.update_one.call_args.args[1]
    assert update["$set"]["state"] == "ready_stb"
    assert update["$set"]["customer_actions_closed_reason"] == "same_mobile_verified"
    assert update["$set"]["customer_actions_closed_at"] == update["$set"]["myjio_verified_at"]
    assert "otp_accepted_at" not in update["$set"]
    assert "mobile_change_count" not in update["$set"]
    assert "mobile_change_count" not in update["$unset"]


class CurrentJobCollection:
    """Evaluate only the guard's field predicates against a synthetic job."""

    def __init__(self, document):
        self.document = document

    def find_one(self, query, projection):
        assert projection == {"_id": 1}
        for key, expected in query.items():
            value = self.document.get(key)
            if isinstance(expected, dict):
                if "$exists" in expected and (key in self.document) != expected["$exists"]:
                    return None
                if "$ne" in expected and value == expected["$ne"]:
                    return None
                if "$type" in expected and not isinstance(value, datetime):
                    return None
                if "$gt" in expected and (value is None or value <= expected["$gt"]):
                    return None
            elif value != expected:
                return None
        return {"_id": self.document["_id"]}


@pytest.mark.parametrize("change", [
    {"state": "cancelled"}, {"lease_owner": "different-worker"},
    {"device_fencing_token": 10}, {"otp_generation": 3},
    {"mobile_ciphertext": "different-synthetic-ciphertext"},
    {"customer_cancelled_at": datetime.now(timezone.utc)},
    {"customer_cancel_refund_pending": True},
    {"lease_until": datetime.now(timezone.utc) - timedelta(seconds=1)},
    {"lease_until": "malformed-timestamp"}, {"lease_until": None},
])
def test_changed_or_expired_job_cannot_pass_input_revision_guard(change):
    worker = ownership_worker()
    snapshot = synthetic_job()
    worker.jobs = CurrentJobCollection({**snapshot, **change})

    with pytest.raises(WorkerError) as caught:
        worker._require_otp_request_owned(snapshot)

    assert caught.value.code == "job_state_changed"
    worker.device_leases.find_one.assert_not_called()
