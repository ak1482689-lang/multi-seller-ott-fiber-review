"""Pending mode changes cannot silently start a new order on the old backend."""
from contextlib import nullcontext
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import mongomock
import pytest

from workers.jio_stb_worker import JioWorker, WorkerError
from workers import jio_web_release


def worker_with_queue(current="adb", desired="web"):
    worker = object.__new__(JioWorker)
    worker._number_backend = current
    worker.config = SimpleNamespace(dry_run=False, worker_id="offline", lease_seconds=600)
    db = mongomock.MongoClient(tz_aware=True).db
    worker.jobs = db.jobs
    worker.mode_control = db.modes
    worker.mode_control.insert_one({"_id": "default", "desired_backend": desired, "revision": 1})
    worker.acquire_device_lease = Mock(return_value=1)
    worker.release_device_lease = Mock()
    worker._require_device_input_owned = Mock()
    worker._expire_unconfirmed_otp_requests = Mock()
    return worker


def add_job(worker, **fields):
    worker.jobs.insert_one({"_id": "new-order", "state": "ready_request_otp",
                            "created_at": datetime.now(timezone.utc), **fields})


@pytest.mark.parametrize("current,desired", [("adb", "web"), ("web", "adb")])
def test_new_order_waits_instead_of_falling_back(current, desired):
    worker = worker_with_queue(current, desired)
    add_job(worker)
    assert worker.claim_job() is None
    assert "number_backend" not in worker.jobs.find_one()
    assert "lease_owner" not in worker.jobs.find_one()


@pytest.mark.parametrize("backend", ["adb", "web"])
def test_applied_mode_pins_new_order_before_any_phone_or_api_input(backend):
    worker = worker_with_queue(backend, backend)
    add_job(worker)
    assert worker.claim_job()["number_backend"] == backend


def test_existing_bound_request_may_finish_on_phone_while_api_is_requested():
    worker = worker_with_queue()
    add_job(worker, number_backend="adb")
    assert worker.claim_job()["number_backend"] == "adb"


def test_worker_cannot_relabel_another_backends_existing_request():
    worker = worker_with_queue("web", "web")
    add_job(worker, number_backend="adb")
    assert worker.claim_job() is None
    assert worker.jobs.find_one()["number_backend"] == "adb"


@pytest.mark.parametrize("number_backend", [None, "adb"])
def test_worker_cannot_claim_from_stale_cached_applied_mode(number_backend):
    # Another worker validated Web; the owner has since requested Phone.
    # This stale worker's Phone cache agrees only with the pending request.
    worker = worker_with_queue("adb", "adb")
    worker.mode_control.update_one({}, {"$set": {"applied_backend": "web"}})
    add_job(worker, **({"number_backend": number_backend} if number_backend else {}))
    before = worker.jobs.find_one()
    assert worker.claim_job() is None
    assert worker.jobs.find_one() == before
    worker.release_device_lease.assert_called_once()


def test_current_applied_backend_can_resume_existing_verification_during_pending_switch():
    worker = worker_with_queue("adb", "web")
    worker.mode_control.update_one({}, {"$set": {"applied_backend": "adb"}})
    worker.jobs.insert_one({"_id": "started-order", "state": "ready_verify_otp", "number_backend": "adb"})
    assert worker.claim_job()["number_backend"] == "adb"


def test_review_release_cannot_interrupt_active_order_or_wrong_mode(monkeypatch):
    worker = worker_with_queue()
    add_job(worker, number_backend="adb")
    factory = Mock()
    monkeypatch.setattr(jio_web_release.JioWebApiClient, "from_vault", factory)
    with pytest.raises(WorkerError, match="active order"):
        jio_web_release.release_confirmed_test(worker, SimpleNamespace())
    factory.assert_not_called()
    worker.release_device_lease.assert_called_once()


def test_explicit_release_uses_locked_vault_and_fenced_approval(monkeypatch):
    worker = worker_with_queue()
    api = Mock()
    api.__enter__ = Mock(return_value=api)
    api.__exit__ = Mock(return_value=False)
    api.approve_confirmed_test.side_effect = lambda before_save: before_save() or {"mobile_last4": "0000"}
    factory = Mock(return_value=api)
    monkeypatch.setattr(jio_web_release.JioWebApiClient, "from_vault", factory)
    vault = SimpleNamespace(locked=Mock(return_value=nullcontext()))
    assert jio_web_release.release_confirmed_test(worker, vault) == {"mobile_last4": "0000"}
    vault.locked.assert_called_once()
    worker.release_device_lease.assert_called_once()
