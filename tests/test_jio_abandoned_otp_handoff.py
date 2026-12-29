"""Cancelled/expired OTP -> blank editor or next queued order; fully offline."""
from datetime import datetime, timedelta, timezone
from itertools import count
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree.ElementTree import Element, SubElement

import mongomock
import pytest

from tests.test_jio_mobile_replacement_safety import NEW_NUMBER, OLD_NUMBER, NumberDevice, editor
from workers.jio_stb_worker import MYJIO_PACKAGE, JioWorker, WorkerError


class AbandonedPhone(NumberDevice):
    """Back first closes a visible keyboard; only the next Back leaves OTP."""

    def __init__(self, *, keyboard=True, header=False):
        super().__init__(OLD_NUMBER)
        self.page = "otp"
        self.keyboard = keyboard
        self.header = header
        self.sent_to = OLD_NUMBER
        self.resume_package = Mock(side_effect=AssertionError("No cold restart"))

    def dump_ui(self, **kwargs):
        assert kwargs["expected_package"] == MYJIO_PACKAGE
        self.events.append(("scan", self.page))
        if self.page == "editor":
            return editor(self.number)
        root = Element("hierarchy")
        SubElement(root, "node", text="Verify mobile number")
        SubElement(root, "node", text=f"OTP has been sent successfully to +91-{self.sent_to}")
        if self.header:
            SubElement(root, "node", **{
                "content-desc": "Back button", "clickable": "true", "bounds": "[20,40][120,140]",
            })
        for index in range(6):
            x = 100 + index * 100
            SubElement(root, "node", text="", **{
                "class": "android.widget.EditText", "bounds": f"[{x},400][{x+80},480]",
            })
        return root

    def soft_keyboard_visible(self):
        return self.keyboard

    def shell(self, *args):
        assert args == ("input", "keyevent", "4")
        self.events.append(("back",))
        if self.keyboard:
            self.keyboard = False
        elif self.page == "otp":
            self.page = "editor"
        else:
            raise AssertionError("Back escaped the number editor")

    def tap(self, x, y, **kwargs):
        if self.page == "otp" and self.header and y == 90:
            self.events.append(("header",))
            self.page = "editor"
            return
        assert self.page == "editor", "Must leave abandoned OTP before number input"
        super().tap(x, y, **kwargs)
        if y == 1200:
            self.sent_to = self.number
            self.page = "otp"


def worker_for(monkeypatch, *, reason="cancelled", queued=False, keyboard=True, header=False):
    now = datetime.now(timezone.utc)
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        worker_id="synthetic-worker", device_id="synthetic-phone", lease_seconds=300,
        device_lease_seconds=300, dry_run=False, otp_timeout_seconds=300,
    )
    memory = mongomock.MongoClient(tz_aware=True).db
    worker.jobs, worker.device_leases = memory.jobs, memory.leases
    abandoned = {
        "_id": "abandoned", "state": "cancelled", "otp_idle_cleanup_pending": True,
        "otp_generation": 2, "updated_at": now, "created_at": now - timedelta(minutes=20),
    }
    if reason == "timeout":
        abandoned.update(state="awaiting_customer_otp", otp_request_confirmed=True,
            customer_action_deadline_at=now - timedelta(seconds=1),
            otp_expires_at=now - timedelta(seconds=1))
    worker.jobs.insert_one(abandoned)
    if queued:
        worker.jobs.insert_one({
            "_id": "queued", "state": "ready_request_otp", "created_at": now,
            "mobile_ciphertext": "synthetic-new-mobile", "otp_generation": 0,
        })
    worker.device = AbandonedPhone(keyboard=keyboard, header=header)
    worker.decrypt = lambda ciphertext: {"synthetic-new-mobile": NEW_NUMBER}[ciphertext]
    worker.heartbeat = Mock()
    worker.owner_login_tick = Mock(return_value=False)
    worker.fail_job = Mock()  # Failure handling has separate tests; it may not hide this regression.
    worker._wait_for_myjio_text = Mock(side_effect=WorkerError("unexpected_phone_screen", "No cold route"))
    ticks = count(0, 0.2)
    monkeypatch.setattr("workers.jio_stb_worker.time", SimpleNamespace(
        monotonic=lambda: next(ticks), sleep=Mock(),
    ))
    return worker


@pytest.mark.parametrize("reason", ["cancelled", "timeout"])
@pytest.mark.parametrize("keyboard,header", [(True, False), (False, False), (True, True)])
def test_abandoned_otp_is_blank_on_the_same_idle_tick(monkeypatch, reason, keyboard, header):
    worker = worker_for(monkeypatch, reason=reason, keyboard=keyboard, header=header)

    assert worker.run_once() is False

    assert worker.device.page == "editor"
    assert worker.device.number == ""
    saved = worker.jobs.find_one({"_id": "abandoned"})
    assert saved["state"] == ("cancelled" if reason == "cancelled" else "manual_review")
    assert saved["otp_idle_cleanup_pending"] is False
    assert not any(event[0] in {"type", "generate"} for event in worker.device.events)
    worker._wait_for_myjio_text.assert_not_called()


@pytest.mark.parametrize("reason", ["cancelled", "timeout"])
def test_queued_order_replaces_old_number_without_idle_poll_or_home_navigation(monkeypatch, reason):
    worker = worker_for(monkeypatch, reason=reason, queued=True)

    assert worker.run_once() is True

    assert worker.device.number == NEW_NUMBER and worker.device.sent_to == NEW_NUMBER
    saved = worker.jobs.find_one({"_id": "queued"})
    assert saved["state"] == "awaiting_customer_otp" and saved["otp_request_confirmed"] is True
    assert saved["otp_generation"] == 1
    kinds = [event[0] for event in worker.device.events]
    assert kinds.index("clear") < kinds.index("type") < kinds.index("generate")
    assert kinds.count("generate") == 1
    assert worker.jobs.find_one({"_id": "abandoned"})["state"] == (
        "cancelled" if reason == "cancelled" else "manual_review")
    worker.fail_job.assert_not_called()
    worker._wait_for_myjio_text.assert_not_called()


def test_active_customer_otp_is_never_cleared_for_abandoned_cleanup(monkeypatch):
    worker = worker_for(monkeypatch, queued=True)
    worker.jobs.update_one({"_id": "queued"}, {"$set": {
        "state": "awaiting_customer_otp", "otp_request_confirmed": True,
        "otp_expires_at": datetime.now(timezone.utc) + timedelta(minutes=10),
    }})

    assert worker.run_once() is False

    assert worker.device.events == []
    assert worker.device.page == "otp" and worker.device.number == OLD_NUMBER
    assert worker.jobs.find_one({"_id": "abandoned"})["otp_idle_cleanup_pending"] is True


@pytest.mark.parametrize("race", ["cancel", "new_number_revision", "lease_lost"])
def test_next_order_cannot_navigate_after_ownership_changes_while_hiding_keyboard(monkeypatch, race):
    worker = worker_for(monkeypatch, queued=True)
    back = worker.device.shell

    def change_during_keyboard_back(*args):
        back(*args)
        if race == "cancel":
            worker.jobs.update_one({"_id": "queued"}, {"$set": {"state": "cancelled"}})
        elif race == "new_number_revision":
            worker.jobs.update_one({"_id": "queued"}, {"$inc": {"otp_generation": 1}})
        else:
            worker.device_leases.update_one({"_id": "synthetic-phone"}, {"$set": {"owner": "other-worker"}})

    worker.device.shell = change_during_keyboard_back

    assert worker.run_once() is True

    assert [event[0] for event in worker.device.events].count("back") == 1
    assert worker.device.page == "otp" and worker.device.number == OLD_NUMBER
    assert not any(event[0] in {"clear", "type", "generate"} for event in worker.device.events)
    worker.fail_job.assert_not_called()


def test_keyboard_back_that_already_reaches_editor_is_not_followed_by_another_back(monkeypatch):
    worker = worker_for(monkeypatch)
    back = worker.device.shell

    def concurrent_transition(*args):
        back(*args)
        worker.device.page = "editor"

    worker.device.shell = concurrent_transition

    assert worker.run_once() is False

    assert worker.device.number == "" and worker.device.page == "editor"
    assert [event[0] for event in worker.device.events].count("back") == 1


def test_preupdate_cancelled_confirmed_request_is_cleaned_once_without_rewriting_history(monkeypatch):
    worker = worker_for(monkeypatch)
    worker.jobs.update_one({"_id": "abandoned"}, {
        "$unset": {"otp_idle_cleanup_pending": ""},
        "$set": {"otp_request_confirmed": True, "failure_code": "admin_cancelled"},
    })

    assert worker.run_once() is False

    saved = worker.jobs.find_one({"_id": "abandoned"})
    assert worker.device.number == "" and worker.device.page == "editor"
    assert saved["state"] == "cancelled" and saved["failure_code"] == "admin_cancelled"
    assert saved["otp_idle_cleanup_pending"] is False
    worker.device.events.clear()
    assert worker.run_once() is False
    assert worker.device.events == []


@pytest.mark.parametrize("fields", [
    {}, {"otp_request_confirmed": False},
    {"otp_request_confirmed": True, "otp_idle_cleanup_pending": False},
])
def test_legacy_cancel_without_proven_otp_or_with_completed_cleanup_is_not_replayed(monkeypatch, fields):
    worker = worker_for(monkeypatch)
    worker.jobs.update_one({"_id": "abandoned"}, {"$unset": {"otp_idle_cleanup_pending": ""}})
    if fields:
        worker.jobs.update_one({"_id": "abandoned"}, {"$set": fields})

    assert worker.run_once() is False

    assert worker.device.events == [] and worker.device.number == OLD_NUMBER
