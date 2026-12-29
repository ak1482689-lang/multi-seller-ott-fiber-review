"""Legacy worker must not interpret unsupported TV jobs as Phone. Offline only."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tests.test_jio_mode_routing_barrier import worker_with_queue, add_job
from tests.test_jio_activation_cleanup_outcome import synthetic_worker
from tests.test_jio_otp_hold_worker import worker_with, held
from tests.test_jio_provider_request_recovery import otp_page
from workers.jio_stb_worker import JioWorker, WorkerError, MYJIO_PACKAGE


def unavailable_physical_port(*args, **options):
    raise WorkerError("synthetic_device_boundary_reached", "Forbidden physical port was reached")


@pytest.mark.parametrize("state", ["ready_verify_otp", "ready_stb", "awaiting_customer_resend", "otp_retry_hold"])
@pytest.mark.parametrize("backend", ["tv", "unavailable", None])
def test_unsupported_selected_session_is_not_claimed_or_relabelled(state, backend):
    worker = worker_with_queue("adb", "adb")
    add_job(worker, state=state, number_backend=backend)
    before = worker.jobs.find_one()
    try:
        result = worker.claim_job()
    except WorkerError as error:
        assert error.code == "number_backend_unavailable"
    else:
        assert result is None
    assert worker.jobs.find_one() == before


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("backend", ["tv", None, [], ["adb"], True])
def test_fresh_or_dry_run_cannot_claim_an_explicit_unsupported_binding(dry_run, backend):
    worker = worker_with_queue("adb", "adb")
    worker.config.dry_run = dry_run
    add_job(worker, number_backend=backend)
    before = worker.jobs.find_one()
    assert worker.claim_job() is None
    assert worker.jobs.find_one() == before


def test_unsupported_cooldown_cannot_claim_its_old_phone_screen():
    worker = worker_with_queue("adb", "adb")
    add_job(worker, number_backend="tv", failure_code="provider_otp_cooldown",
            next_attempt_at=datetime.now(timezone.utc) - timedelta(seconds=1))
    before = worker.jobs.find_one()
    try:
        result = worker.claim_job()
    except WorkerError as error:
        assert error.code == "number_backend_unavailable"
    else:
        assert result is None
    assert worker.jobs.find_one() == before


def test_unsupported_held_session_is_not_skipped_for_another_customers_number():
    worker = worker_with(held(number_backend="tv"), {
        "_id": "fresh-other-order", "state": "ready_request_otp",
        "created_at": datetime.now(timezone.utc),
    })
    before = list(worker.jobs.find())
    try:
        result = worker.claim_job()
    except WorkerError as error:
        assert error.code == "number_backend_unavailable"
    else:
        assert result is None
    assert list(worker.jobs.find()) == before


@pytest.mark.parametrize("desired", ["tv", "unknown"])
def test_unknown_requested_mode_blocks_fresh_unbound_but_not_existing_phone_work(desired):
    worker = worker_with_queue("adb", desired)
    add_job(worker)
    assert worker.claim_job() is None
    assert "number_backend" not in worker.jobs.find_one()
    worker.jobs.update_one({}, {"$set": {"number_backend": "adb"}})
    assert worker.claim_job()["number_backend"] == "adb"


def test_adding_a_ui_label_is_not_permission_for_legacy_tv_execution(monkeypatch):
    monkeypatch.setitem(__import__("utils.jio_number_mode", fromlist=["MODE_LABELS"]).MODE_LABELS, "tv", "TV")
    worker = worker_with_queue("adb", "adb")
    add_job(worker, state="ready_stb", number_backend="tv")
    try:
        result = worker.claim_job()
    except WorkerError as error:
        assert error.code == "number_backend_unavailable"
    else:
        assert result is None
    assert "lease_owner" not in worker.jobs.find_one()


def test_atomic_claim_rechecks_backend_after_candidate_selection(monkeypatch):
    worker = worker_with_queue("adb", "adb")
    add_job(worker, state="ready_stb", number_backend="adb")
    original = worker.jobs.find_one_and_update
    def retag_then_claim(query, update, **options):
        worker.jobs.update_one({}, {"$set": {"number_backend": "tv"}})
        return original(query, update, **options)
    monkeypatch.setattr(worker.jobs, "find_one_and_update", retag_then_claim)
    assert worker.claim_job() is None
    saved = worker.jobs.find_one()
    assert saved["number_backend"] == "tv" and "lease_owner" not in saved


@pytest.mark.parametrize("state,fields", [
    ("awaiting_customer_otp", {"otp_request_confirmed": True}),
    ("awaiting_customer_resend", {"otp_request_confirmed": True}),
    ("otp_retry_hold", {"otp_request_confirmed": True}),
    ("awaiting_customer_otp", {"otp_request_confirmed": False}),
])
def test_legacy_expiry_and_migration_never_mutate_tv_jobs(state, fields):
    worker = worker_with_queue("adb", "adb")
    now = datetime.now(timezone.utc)
    add_job(worker, state=state, number_backend="tv", otp_expires_at=now - timedelta(minutes=1),
            customer_action_deadline_at=now - timedelta(minutes=1), **fields)
    before = worker.jobs.find_one()
    JioWorker._expire_unconfirmed_otp_requests(worker, now)
    assert worker.jobs.find_one() == before


def test_legacy_dry_run_dispatch_does_not_even_mark_tv_checked():
    worker = worker_with_queue("adb", "adb")
    worker.config.dry_run = True
    worker.heartbeat = Mock()
    add_job(worker, number_backend="tv", lease_owner="offline")
    before = worker.jobs.find_one()
    with pytest.raises(WorkerError) as error:
        worker.process_job(before)
    assert error.value.code == "number_backend_unavailable"
    assert worker.jobs.find_one() == before


def test_tv_activation_receipt_cannot_be_completed_by_legacy_restart_recovery():
    worker, job = synthetic_worker(activation_checkpoint=True)
    job["number_backend"] = "tv"
    worker.jobs.document["number_backend"] = "tv"
    before = deepcopy(worker.jobs.document)
    with pytest.raises(WorkerError) as error:
        worker.process_job(job)
    assert error.value.code == "number_backend_unavailable"
    assert worker.jobs.document == before


def test_direct_held_resume_rejects_tv_before_any_device_or_job_operation():
    document = held(number_backend="tv")
    worker = worker_with(document)
    worker.device = SimpleNamespace(foreground_package=unavailable_physical_port)
    before = worker.jobs.find_one()
    with pytest.raises(WorkerError) as error:
        worker.resume_held_customer_otp(before)
    assert error.value.code == "number_backend_unavailable"
    assert worker.jobs.find_one() == before


def postcheck_worker(backend="adb"):
    worker = worker_with_queue("adb", "adb")
    add_job(worker, state="awaiting_customer_otp", number_backend=backend,
            mobile_ciphertext="synthetic-mobile", otp_generation=1, otp_postcheck_pending=True,
            otp_expires_at=datetime.now(timezone.utc) + timedelta(minutes=5))
    events = []
    def foreground():
        events.append("phone-read")
        return MYJIO_PACKAGE
    worker.device = SimpleNamespace(foreground_package=foreground, dump_ui=lambda **options: otp_page())
    worker.decrypt = lambda value: "9000100020"
    return worker, events


def test_direct_tv_postcheck_does_not_read_phone_or_confirm_old_phone_banner():
    worker, events = postcheck_worker("tv")
    before = worker.jobs.find_one()
    with pytest.raises(WorkerError) as error:
        worker.postcheck_waiting_otp_request()
    assert error.value.code == "number_backend_unavailable"
    assert events == [] and worker.jobs.find_one() == before


@pytest.mark.parametrize("retag", ["tv", ["adb", "tv"]])
def test_phone_postcheck_cannot_confirm_job_retagged_to_tv_during_read(retag):
    worker, events = postcheck_worker()
    def retag_during_read(**options):
        worker.jobs.update_one({}, {"$set": {"number_backend": retag}})
        return otp_page()
    worker.device.dump_ui = retag_during_read
    worker.postcheck_waiting_otp_request()
    assert worker.jobs.find_one().get("otp_request_confirmed") is not True


def test_direct_tv_cleanup_holds_before_phone_navigation_or_cleanup_marker_change():
    worker = worker_with_queue("adb", "adb")
    worker.device = SimpleNamespace(require_unlocked=unavailable_physical_port)
    add_job(worker, state="cancelled", number_backend="tv", otp_idle_cleanup_pending=True)
    before = worker.jobs.find_one()
    with pytest.raises(WorkerError) as error:
        worker.prepare_expired_otp_standby_if_idle()
    assert error.value.code == "number_backend_unavailable"
    assert worker.jobs.find_one() == before


@pytest.mark.parametrize("backend", ["adb", "web", "missing"])
def test_supported_and_legacy_selected_jobs_keep_existing_claim_behavior(backend):
    worker = worker_with_queue("adb", "adb")
    add_job(worker, state="ready_stb", **({} if backend == "missing" else {"number_backend": backend}))
    assert worker.claim_job()["_id"] == "new-order"


@pytest.mark.parametrize("state,cleanup", [
    ("preparing", False), ("ready_request_otp", False),
    ("awaiting_customer_otp", False), ("ready_verify_otp", False),
    ("ready_stb", False), ("awaiting_customer_resend", False),
    ("otp_retry_hold", False), ("cancelled", True), ("manual_review", True),
])
def test_any_unavailable_lane_holds_even_when_supported_order_is_older(state, cleanup):
    worker = worker_with_queue("adb", "adb")
    add_job(worker, created_at=datetime.now(timezone.utc) - timedelta(minutes=1))
    worker.jobs.insert_one({"_id": "newer-tv-lane", "state": state, "number_backend": "tv",
        "created_at": datetime.now(timezone.utc), "otp_idle_cleanup_pending": cleanup})
    before = list(worker.jobs.find())
    assert worker.claim_job() is None
    assert list(worker.jobs.find()) == before


def test_unavailable_lane_does_not_fall_through_idle_maintenance(monkeypatch):
    worker = worker_with_queue("adb", "adb")
    add_job(worker, number_backend="tv", state="awaiting_customer_resend")
    worker.owner_login_tick = lambda: False
    worker.refresh_number_backend = lambda: False
    worker.heartbeat = lambda *args, **options: None
    worker._device_fencing_token = 1
    events = []
    worker.postcheck_waiting_otp_request = lambda: events.append("postcheck")
    worker.prepare_expired_otp_standby_if_idle = lambda: events.append("cleanup")
    assert worker.run_once() is False
    assert events == []


def test_finished_tv_history_without_pending_cleanup_does_not_block_phone():
    worker = worker_with_queue("adb", "adb")
    add_job(worker)
    worker.jobs.insert_one({"_id": "finished-tv", "state": "completed", "number_backend": "tv"})
    assert worker.claim_job()["_id"] == "new-order"


def test_supported_legacy_window_migrates_but_tv_window_does_not():
    worker = worker_with_queue("adb", "adb")
    now = datetime.now(timezone.utc)
    for backend in ("adb", "tv"):
        worker.jobs.insert_one({"_id": backend, "number_backend": backend,
            "state": "awaiting_customer_otp", "otp_request_confirmed": True,
            "otp_generation": 1, "mobile_ciphertext": "synthetic-mobile",
            "otp_submit_started_at": now - timedelta(minutes=1),
            "otp_expires_at": now + timedelta(minutes=4)})
    before = worker.jobs.find_one({"_id": "tv"})
    JioWorker._expire_unconfirmed_otp_requests(worker, now)
    assert worker.jobs.find_one({"_id": "tv"}) == before
    assert worker.jobs.find_one({"_id": "adb"})["customer_action_deadline_at"] > now


@pytest.mark.parametrize("retag", ["tv", ["adb", "tv"]])
def test_cleanup_retag_race_stops_before_phone_navigation(monkeypatch, retag):
    worker = worker_with_queue("adb", "adb")
    add_job(worker, state="cancelled", number_backend="adb", otp_idle_cleanup_pending=True)
    events = []
    def phone_read():
        events.append("phone-read")
        unavailable_physical_port()
    worker.device = SimpleNamespace(require_unlocked=phone_read)
    original = worker.jobs.find_one
    def retag_after_candidate(query, *args, **options):
        value = original(query, *args, **options)
        if "sort" in options:
            worker.jobs.update_one({}, {"$set": {"number_backend": retag}})
        return value
    monkeypatch.setattr(worker.jobs, "find_one", retag_after_candidate)
    assert worker.prepare_expired_otp_standby_if_idle() is False
    assert events == []
    assert original({})["otp_idle_cleanup_pending"] is True


def test_added_tv_label_and_restored_applied_mode_cannot_pin_fresh_job(monkeypatch):
    labels = __import__("utils.jio_number_mode", fromlist=["MODE_LABELS"]).MODE_LABELS
    monkeypatch.setitem(labels, "tv", "TV")
    worker = worker_with_queue("adb", "tv")
    worker.mode_control.update_one({}, {"$set": {"applied_backend": "tv"}})
    worker.refresh_number_backend(force=True)
    assert worker.number_backend() == "tv"  # Actual existing control restoration.
    add_job(worker)
    before = worker.jobs.find_one()
    assert worker.claim_job() is None
    assert worker.jobs.find_one() == before


@pytest.mark.parametrize("retag", ["tv", ["adb", "tv"]])
def test_stale_supported_dispatch_cannot_complete_retagged_activation(retag):
    worker, job = synthetic_worker(activation_checkpoint=True)
    job["number_backend"] = "adb"
    worker.jobs.document["number_backend"] = retag
    before = deepcopy(worker.jobs.document)
    worker.process_job(job)
    assert worker.jobs.document == before


def test_stale_held_snapshot_cannot_rewrite_tv_job():
    snapshot = held(number_backend="adb", lease_owner="offline-worker",
                    lease_until=datetime.now(timezone.utc) + timedelta(minutes=3))
    worker = worker_with({**snapshot, "number_backend": "tv"})
    worker.device = SimpleNamespace(foreground_package=lambda: MYJIO_PACKAGE,
                                    dump_ui=lambda **options: otp_page())
    before = worker.jobs.find_one()
    worker.resume_held_customer_otp(snapshot)
    assert worker.jobs.find_one() == before


def test_array_retag_during_legacy_migration_cannot_inherit_phone_deadline(monkeypatch):
    worker = worker_with_queue("adb", "adb")
    now = datetime.now(timezone.utc)
    add_job(worker, state="awaiting_customer_otp", number_backend="adb",
            otp_request_confirmed=True, otp_submit_started_at=now - timedelta(minutes=1))
    original = worker.jobs.update_one
    def retag_then_update(query, update, **options):
        original({}, {"$set": {"number_backend": ["adb", "tv"]}})
        return original(query, update, **options)
    monkeypatch.setattr(worker.jobs, "update_one", retag_then_update)
    JioWorker._expire_unconfirmed_otp_requests(worker, now)
    assert "customer_action_deadline_at" not in worker.jobs.find_one()


def test_cancelled_legacy_tv_without_cleanup_marker_still_holds_unknown_screen():
    worker = worker_with_queue("adb", "adb")
    add_job(worker)
    worker.jobs.insert_one({"_id": "legacy-tv-cancel", "state": "cancelled", "number_backend": "tv",
                            "otp_request_confirmed": True})
    before = list(worker.jobs.find())
    assert worker.claim_job() is None
    assert list(worker.jobs.find()) == before


@pytest.mark.parametrize("when", ["before_submit", "after_submit", "after_verify"])
def test_verify_checkpoint_and_transition_cannot_write_after_backend_retag(when):
    snapshot = held(state="ready_verify_otp", number_backend="adb", lease_owner="offline-worker",
                    lease_until=datetime.now(timezone.utc) + timedelta(minutes=3))
    worker = worker_with(snapshot)
    worker.config.recovery_timeout_seconds = 1800
    worker.config.otp_timeout_seconds = 300
    worker.decrypt = lambda ciphertext: "123456" if ciphertext == "synthetic-otp" else "9000100020"
    after_retag = []
    def retag():
        worker.jobs.update_one({}, {"$set": {"number_backend": "tv"}})
        after_retag.append(worker.jobs.find_one())
    def verification_port(mobile, otp, *, before_input, before_submit, after_submit, **options):
        before_input()
        if when == "before_submit":
            retag()
        before_submit()
        if when == "after_submit":
            retag()
        after_submit()
        if when == "after_verify":
            retag()
    worker.verify_otp = verification_port
    worker.process_job(snapshot)
    assert len(after_retag) == 1
    assert worker.jobs.find_one() == after_retag[0]


@pytest.mark.parametrize("retag", [None, "tv", ["adb", "tv"]])
def test_legacy_request_advances_only_on_its_acknowledged_new_binding(monkeypatch, retag):
    from tests.test_jio_abandoned_otp_handoff import worker_for
    worker = worker_for(monkeypatch, queued=True)
    original_tap = worker.device.tap
    def generate_then_retag(x, y, **options):
        original_tap(x, y, **options)
        if y == 1200 and retag is not None:
            worker.jobs.update_one({"_id": "queued"}, {"$set": {"number_backend": retag}})
    worker.device.tap = generate_then_retag
    assert worker.run_once() is True
    saved = worker.jobs.find_one({"_id": "queued"})
    if retag is None:
        assert saved["state"] == "awaiting_customer_otp"
        assert saved["otp_request_confirmed"] is True
        assert saved["number_backend"] == "adb"
        assert saved["otp_generation"] == 1
    else:
        assert saved["state"] == "ready_request_otp"
        assert saved["number_backend"] == retag
        assert saved["otp_generation"] == 0
    assert [event[0] for event in worker.device.events].count("generate") == 1
