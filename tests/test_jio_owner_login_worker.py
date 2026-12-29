"""Owner reconnect control-plane tests: in-memory Mongo, no SMS or devices."""
import copy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

from bson import BSON
from cryptography.fernet import Fernet
import mongomock
import pytest

from workers.jio_stb_worker import JioWorker
from workers.jio_web_api import JioWebError


@pytest.fixture
def control(monkeypatch, tmp_path):
    from workers import jio_owner_login as bridge
    from utils.jio_owner_login import seal_command
    key = Fernet.generate_key().decode()
    db = mongomock.MongoClient().db
    worker = object.__new__(JioWorker)
    worker.owner_logins, worker.jobs = db.jio_owner_login, db.jobs
    worker.config = SimpleNamespace(dry_run=False, device_id="device-a", worker_id="worker-a",
        encryption_key=key, web_session_path=str(tmp_path / "session.enc"))
    worker.acquire_device_lease = Mock(return_value=1)
    worker.release_device_lease = Mock()
    worker._number_backend = "adb"
    recovery = SimpleNamespace(start=Mock(return_value={"state": "owner_otp_required", "mobile_last4": "0000"}),
        finish=Mock(return_value={"state": "connected", "authenticated": True}),
        link_start=Mock(return_value={"state": "fiber_otp_required", "mobile_last4": "1111"}),
        link_finish=Mock(return_value={"state": "connected"}), status=Mock(return_value={"state": "expired"}),
        cancel=Mock(return_value={"state": "cancelled"}))
    monkeypatch.setattr(bridge, "OwnerLoginRecovery", lambda _vault: recovery)
    now = datetime.now(timezone.utc)
    doc = {"_id": "default", "source": "ott_owner_bot", "session_id": "a" * 32, "owner_id": 11,
        "device_id": "device-a", "state": "confirm", "expires_at": now + timedelta(minutes=10)}
    doc.update(seal_command(key, doc, "start", {"mobile": "9000100011", "flow": "MOBILE"}, now=now))
    worker.owner_logins.insert_one(doc)
    return worker, recovery, key, doc


def test_owner_start_is_claimed_once_and_preserves_backend(control):
    worker, recovery, _, _ = control
    assert worker.owner_login_tick() is True
    saved = worker.owner_logins.find_one({"_id": "default"})
    assert saved["state"] == "owner_otp_required"
    assert saved["command_state"] == "done"
    assert "command_ciphertext" not in saved
    assert "9000100011" not in str(saved)
    assert worker._number_backend == "adb"
    worker.owner_login_tick()
    recovery.start.assert_called_once_with("9000100011", flow="MOBILE")


@pytest.mark.parametrize("change", [{"device_id": "other"}, {"dry_run": True}])
def test_wrong_device_or_dry_run_never_sends_login_sms(control, change):
    worker, recovery, _, _ = control
    for name, value in change.items():
        setattr(worker.config, name, value)
    worker.owner_login_tick()
    recovery.start.assert_not_called()


def test_device_fence_and_active_customer_order_defer_owner_login(control):
    worker, recovery, _, _ = control
    worker.acquire_device_lease.return_value = None
    assert worker.owner_login_tick() is False
    worker.release_device_lease.assert_not_called()
    worker.acquire_device_lease.return_value = 1
    worker.jobs.insert_one({"_id": "customer", "state": "awaiting_customer_otp"})
    assert worker.owner_login_tick() is False
    recovery.start.assert_not_called()
    assert worker.owner_logins.find_one()["command_state"] == "queued"


def test_owner_or_action_tampering_cannot_reuse_an_encrypted_command(control):
    worker, recovery, _, _ = control
    worker.owner_logins.update_one({"_id": "default"}, {"$set": {"owner_id": 22}})
    worker.owner_login_tick()
    recovery.start.assert_not_called()
    assert worker.owner_logins.find_one()["error_code"] == "invalid_owner_command"


def test_expired_command_is_not_sent_and_ciphertext_is_cleared(control):
    worker, recovery, _, _ = control
    worker.owner_logins.update_one({"_id": "default"}, {"$set": {
        "command_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)}})
    worker.owner_login_tick()
    recovery.start.assert_not_called()
    assert "command_ciphertext" not in worker.owner_logins.find_one()


def test_crash_after_claim_only_reconciles_never_replays_start(control):
    worker, recovery, _, _ = control
    worker.owner_logins.update_one({"_id": "default"}, {"$set": {"command_state": "running"},
        "$unset": {"command_ciphertext": ""}})
    worker.owner_login_tick()
    recovery.start.assert_not_called()
    recovery.status.assert_called_once_with()
    assert worker.owner_logins.find_one()["state"] == "expired"


def test_wrong_owner_otp_keeps_same_challenge_without_storing_code(control):
    from utils.jio_owner_login import seal_command
    worker, recovery, key, doc = control
    worker.owner_login_tick()
    row = worker.owner_logins.find_one()
    row.update(seal_command(key, row, "verify", {"otp": "123456"}))
    worker.owner_logins.replace_one({"_id": "default"}, row)
    recovery.finish.side_effect = JioWebError("customer_otp_rejected")
    worker.owner_login_tick()
    saved = worker.owner_logins.find_one()
    assert saved["state"] == "owner_otp_required"
    assert saved["error_code"] == "customer_otp_rejected"
    assert "command_ciphertext" not in saved and "123456" not in str(saved)


def test_encrypted_otp_is_bound_to_its_specific_command(control):
    from utils.jio_owner_login import seal_command, open_command
    worker, _, key, row = control
    row = copy.deepcopy(row)
    row.update(seal_command(key, row, "verify", {"otp": "123456"}))
    assert b"123456" not in row["command_ciphertext"].encode()
    assert open_command(key, row)["otp"] == "123456"
    row["command_id"] = "b" * 32
    with pytest.raises(ValueError):
        open_command(key, row)


@pytest.mark.parametrize("action,values", [
    ("start", {"mobile": "9000100011", "flow": "MOBILE"}), ("check", {}),
    ("cancel", {}), ("link", {}), ("verify", {"otp": "123456"}),
    ("link_verify", {"otp": "123456"}),
])
def test_command_binding_survives_bson_int64_owner_roundtrip(control, action, values):
    from utils.jio_owner_login import seal_command, open_command
    _, _, key, document = control
    row = BSON.encode({**document, "owner_id": 8_000_000_123}).decode()
    row.update(seal_command(key, row, action, values))
    assert open_command(key, BSON.encode(row).decode()) == values


@pytest.mark.parametrize("owner", [True, False, "9000100007", 9000100007.0, 0, -1, None])
def test_command_binding_does_not_coerce_non_integer_or_invalid_owners(control, owner):
    from utils.jio_owner_login import seal_command
    _, _, key, row = control
    with pytest.raises(ValueError, match="Invalid owner command"):
        seal_command(key, {**row, "owner_id": owner}, "check")


def test_running_verification_reconciles_even_after_otp_window_expires(control):
    worker, recovery, _, _ = control
    worker.owner_logins.update_one({"_id": "default"}, {"$set": {
        "command_state": "running", "action": "verify", "expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)},
        "$unset": {"command_ciphertext": ""}})
    recovery.cancel.side_effect = JioWebError("web_login_uncertain")
    recovery.status.return_value = {"state": "connected"}
    worker.owner_login_tick()
    assert worker.owner_logins.find_one()["state"] == "connected"
    recovery.status.assert_called_once_with()
    recovery.cancel.assert_not_called()


def test_explicit_status_check_is_allowed_after_input_expiry(control):
    from utils.jio_owner_login import seal_command
    worker, recovery, key, _ = control
    row = worker.owner_logins.find_one()
    row["expires_at"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    row.update(seal_command(key, row, "check"))
    worker.owner_logins.replace_one({"_id": "default"}, row)
    recovery.status.return_value = {"state": "connected"}
    worker.owner_login_tick()
    assert worker.owner_logins.find_one()["state"] == "connected"
    recovery.cancel.assert_not_called()


def test_customer_admission_rechecks_owner_reservation_under_device_fence():
    from tests.test_jio_mode_routing_barrier import worker_with_queue, add_job
    worker = worker_with_queue("adb", "adb")
    worker.config.device_id = "device-a"
    worker.owner_logins = worker.jobs.database.owner_logins
    worker.owner_logins.insert_one({"_id": "default", "source": "ott_owner_bot", "device_id": "device-a",
        "state": "confirm", "expires_at": datetime.now(timezone.utc) + timedelta(minutes=5)})
    add_job(worker)
    def acquire():
        worker.owner_logins.update_one({"_id": "default"}, {"$set": {"state": "owner_otp_required"}})
        return 1
    worker.acquire_device_lease.side_effect = acquire
    assert worker.claim_job() is None
    assert "number_backend" not in worker.jobs.find_one()


def test_running_command_releases_reservation_only_after_reconciliation(control):
    worker, recovery, _, _ = control
    worker.owner_logins.update_one({"_id": "default"}, {"$set": {
        "command_state": "running", "action": "verify", "reserves_device": True}})
    recovery.status.return_value = {"state": "manual_review"}
    worker.owner_login_tick()
    assert worker.owner_logins.find_one({"_id": "default"})["reserves_device"] is True
    from utils.jio_owner_login import seal_command
    row = worker.owner_logins.find_one({"_id": "default"})
    row.update(seal_command(worker.config.encryption_key, row, "check"))
    worker.owner_logins.replace_one({"_id": "default"}, row)
    recovery.status.return_value = {"state": "connected"}
    worker.owner_login_tick()
    assert worker.owner_logins.find_one({"_id": "default"})["reserves_device"] is False
