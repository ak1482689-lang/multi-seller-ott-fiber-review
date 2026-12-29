"""Durable correction races and mandatory blank checks; synthetic jobs/UI only."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tests.test_jio_otp_hold_worker import job, otp_page, worker_with
from workers.jio_stb_worker import JioWorker, OTP_CORRECTION_FIELDS, OTP_CORRECTION_PHASE_FIELDS, OTP_REQUESTED, WorkerError


def rejected_job(**overrides):
    document = job(invalid_otp_entries_total=1, invalid_otp_entries=1,
                   otp_rejection_event_key="3:2", otp_rejection_generation=3,
                   otp_input_clear_pending=True,
                   otp_verify_submit_started_at=datetime.now(timezone.utc),
                   otp_verify_input_completed_at=datetime.now(timezone.utc))
    document.update(overrides)
    return document


def correction(document, **overrides):
    fields = {
        "otp_correction_ciphertext": "synthetic-correction-ciphertext",
        "otp_correction_event_key": document["otp_rejection_event_key"],
        "otp_correction_generation": document["otp_generation"],
        "otp_correction_mobile_ciphertext": document["mobile_ciphertext"],
        "otp_correction_received_at": datetime.now(timezone.utc),
    }
    fields.update(overrides)
    return fields


def saved(worker, document):
    return worker.jobs.find_one({"_id": document["_id"]})


def test_queued_correction_promotes_without_lease_or_old_input_checkpoint():
    document = rejected_job()
    document.update(correction(document))
    worker = worker_with(document)

    worker.requeue_rejected_customer_otp(document)
    current = saved(worker, document)

    assert current["state"] == "ready_verify_otp"
    assert current["otp_ciphertext"] == "synthetic-correction-ciphertext"
    assert current["otp_generation"] == 3
    assert current["invalid_otp_entries_total"] == 2
    assert current["attempts"]["verify_otp"] == 1
    assert current["otp_correction_requires_clear"] is True
    assert current["otp_input_clear_pending"] is False
    assert not set(OTP_CORRECTION_FIELDS) & current.keys()
    assert not {"lease_owner", "lease_until", "otp_rejection_event_key",
                "otp_verify_submit_started_at", "otp_verify_input_completed_at"} & current.keys()


def test_a_correction_received_between_snapshot_and_write_is_not_erased():
    document = rejected_job()
    worker = worker_with(document)
    original_update = worker.jobs.update_one
    events = []

    def update(query, patch, **kwargs):
        if not events and patch.get("$set", {}).get("state") == "awaiting_customer_otp":
            events.append("arrived")
            original_update({"_id": document["_id"]}, {"$set": correction(document)})
        return original_update(query, patch, **kwargs)

    worker.jobs.update_one = Mock(side_effect=update)
    worker.requeue_rejected_customer_otp(document)

    assert events == ["arrived"]
    assert saved(worker, document)["otp_ciphertext"] == "synthetic-correction-ciphertext"
    assert saved(worker, document)["invalid_otp_entries_total"] == 2
    assert worker.jobs.update_one.call_count == 2


def test_old_callback_cannot_count_the_same_rejection_twice_after_promotion():
    document = rejected_job()
    document.update(correction(document))
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    first = saved(worker, document)
    worker.requeue_rejected_customer_otp(document)
    assert saved(worker, document) == first


@pytest.mark.parametrize("pending", [False, True])
def test_restart_never_decrypts_or_retypes_the_durably_rejected_code(pending):
    document = rejected_job()
    if pending:
        document.update(correction(document))
    worker = worker_with(document)
    worker.verify_otp = Mock(side_effect=AssertionError("Rejected code must never be replayed"))
    worker.decrypt = Mock(side_effect=AssertionError("No need to decrypt a rejected attempt"))

    worker.process_job(document)

    worker.verify_otp.assert_not_called()
    worker.decrypt.assert_not_called()
    assert saved(worker, document)["invalid_otp_entries_total"] == 2
    assert saved(worker, document)["state"] == ("ready_verify_otp" if pending else "awaiting_customer_otp")


@pytest.mark.parametrize("changed", [
    {"otp_correction_generation": 2},
    {"otp_correction_event_key": "3:1"},
    {"otp_correction_mobile_ciphertext": "another-number-ciphertext"},
    {"otp_rejection_generation": 2},
    {"otp_rejection_generation": True},
    {"otp_rejection_event_key": "3:3"},
    {"otp_correction_received_at": None},
    {"otp_correction_received_at": datetime.now(timezone.utc) + timedelta(days=1)},
    {"otp_correction_ciphertext": ""},
    {"otp_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)},
    {"job_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1)},
    {"otp_request_confirmed": False},
])
def test_stale_or_expired_sidecars_are_never_promoted(changed):
    document = rejected_job()
    document.update(correction(document))
    document.update(changed)
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    current = saved(worker, document)
    assert current["state"] == "awaiting_customer_otp"
    assert "otp_ciphertext" not in current
    assert current["otp_correction_requires_clear"] is True
    assert not set(OTP_CORRECTION_FIELDS) & current.keys()


@pytest.mark.parametrize("changed", [
    {"otp_generation": 4}, {"mobile_ciphertext": "new-mobile-ciphertext"},
    {"otp_ciphertext": "new-otp-ciphertext"}, {"device_fencing_token": 10},
    {"otp_rejection_event_key": "3:3"}, {"otp_rejection_generation": 4},
    {"state": "cancelled"}, {"lease_owner": "different-worker"},
    {"customer_cancelled_at": datetime.now(timezone.utc)},
    {"customer_cancel_refund_pending": True},
    {"lease_until": datetime.now(timezone.utc) - timedelta(seconds=1)},
])
def test_changed_attempt_or_cancellation_is_not_overwritten(changed):
    original = rejected_job()
    actual = {**original, **correction(original), **changed}
    worker = worker_with(actual)
    before = saved(worker, actual)
    worker.requeue_rejected_customer_otp(original)
    assert saved(worker, actual) == before


@pytest.mark.parametrize(("previous", "hold_count", "expected"), [
    (3, 0, "otp_retry_hold"), (5, 1, "manual_review"),
])
def test_fourth_and_sixth_rejections_cannot_consume_a_queued_correction(previous, hold_count, expected):
    document = rejected_job(invalid_otp_entries_total=previous, otp_hold_count=hold_count,
                            otp_rejection_event_key=f"3:{previous + 1}")
    document.update(correction(document))
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    current = saved(worker, document)
    assert current["state"] == expected
    assert current["invalid_otp_entries_total"] == previous + 1
    assert "otp_ciphertext" not in current
    assert not set(OTP_CORRECTION_FIELDS) & current.keys()
    assert "otp_correction_requires_clear" not in current


def test_fifth_rejection_after_released_hold_can_consume_valid_correction():
    document = rejected_job(invalid_otp_entries_total=4, otp_hold_count=1,
                            otp_rejection_event_key="3:5")
    document.update(correction(document))
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    current = saved(worker, document)
    assert current["state"] == "ready_verify_otp"
    assert current["invalid_otp_entries_total"] == 5
    assert current["otp_hold_count"] == 1


@pytest.mark.parametrize("experimental", [False, True])
def test_clear_failure_still_preserves_and_promotes_queued_correction_with_required_blank_check(experimental):
    document = job(invalid_otp_entries_total=1)
    worker = worker_with(document)
    worker.config.experimental_fast_mode = experimental
    worker._require_otp_verify_owned = Mock()

    def rejected(_mobile, _otp, **options):
        options["on_rejection"]()
        snapshot = saved(worker, document)
        assert snapshot["otp_input_clear_pending"] is True
        assert snapshot["otp_ciphertext"] == document["otp_ciphertext"]
        worker.jobs.update_one({"_id": document["_id"]}, {"$set": correction(snapshot)})
        # verify_otp preserves confirmed rejection even if its pre-clear failed.
        raise WorkerError("customer_otp_rejected", "Synthetic rejection after unsuccessful clear")

    worker.verify_otp = Mock(side_effect=rejected)
    worker.process_job(document)
    current = saved(worker, document)
    assert current["state"] == "ready_verify_otp"
    assert current["otp_correction_requires_clear"] is True
    assert current["otp_ciphertext"] == "synthetic-correction-ciphertext"
    assert current["invalid_otp_entries_total"] == 2


def test_promoted_correction_forces_clear_even_if_first_visible_capture_is_empty():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=False)
    worker._ensure_myjio_foreground = Mock()
    worker._recover_myjio_network_screen = lambda root: root
    worker._verification_screen_state = Mock(side_effect=["otp_entry", "verified", "verified"])
    events = []
    worker._clear_otp_editors = Mock(side_effect=lambda *args, **kwargs: (events.append("clear"), otp_page())[1])
    worker.device = SimpleNamespace(require_unlocked=Mock(),
        dump_ui=Mock(side_effect=[otp_page(), otp_page("654321")]),
        type_digits=Mock(side_effect=lambda *args, **kwargs: events.append("type")))

    worker.verify_otp("9000100020", "654321", force_clear_before_input=True)

    assert events == ["clear", "type"]
    worker._clear_otp_editors.assert_called_once()


def test_failed_forced_blank_proof_cannot_inject_new_code_or_increment_counter():
    worker = object.__new__(JioWorker)
    worker._ensure_myjio_foreground = Mock()
    worker._recover_myjio_network_screen = lambda root: root
    worker._verification_screen_state = Mock(return_value="otp_entry")
    worker._clear_otp_editors = Mock(return_value=otp_page("123456"))
    worker.device = SimpleNamespace(require_unlocked=Mock(), dump_ui=Mock(return_value=otp_page()),
                                    type_digits=Mock())
    submit = Mock()
    with pytest.raises(WorkerError) as error:
        worker.verify_otp("9000100020", "654321", force_clear_before_input=True,
                          before_submit=submit)
    assert error.value.code == "otp_field_not_cleared"
    worker.device.type_digits.assert_not_called()
    submit.assert_not_called()


def test_worker_passes_required_clear_flag_to_next_claim_without_reusing_input_checkpoint():
    document = job(otp_correction_requires_clear=True)
    worker = worker_with(document)
    worker.verify_otp = Mock(side_effect=WorkerError("otp_field_not_cleared", "Synthetic failed blank check"))
    worker.defer_verify_interruption = Mock()
    worker.clear_and_open_app = Mock()
    worker.process_job(document)
    options = worker.verify_otp.call_args.kwargs
    assert options["force_clear_before_input"] is True
    assert options["submitted_before"] is False
    assert options["input_completed_before"] is False
    worker.defer_verify_interruption.assert_called_once()
    worker.clear_and_open_app.assert_not_called()
    assert saved(worker, document)["otp_correction_requires_clear"] is True


def test_correction_values_never_appear_in_audit_or_failure_log(caplog):
    document = rejected_job()
    document.update(correction(document))
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    current = saved(worker, document)
    for value in (document["otp_ciphertext"], document["otp_correction_ciphertext"],
                  document["mobile_ciphertext"]):
        assert value not in repr(current.get("audit", []))
        assert value not in caplog.text


@pytest.mark.parametrize("cancelled", [
    {"customer_cancelled_at": datetime.now(timezone.utc)},
    {"customer_cancel_refund_pending": True},
])
def test_input_guard_stops_clearing_and_typing_after_customer_cancellation(cancelled):
    document = job(**cancelled)
    worker = worker_with(document)
    with pytest.raises(WorkerError) as error:
        worker._require_otp_verify_owned(document)
    assert error.value.code == "job_state_changed"
    worker._require_device_input_owned.assert_not_called()


@pytest.mark.parametrize("action", ["expire", "resend", "failure", "new_generation"])
def test_expiry_terminal_and_new_generation_transitions_remove_all_correction_material(action):
    document = rejected_job(otp_correction_requires_clear=True)
    document.update(correction(document))
    if action == "expire":
        document.update(state="awaiting_customer_otp",
                        otp_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
    elif action == "new_generation":
        document["state"] = "ready_request_otp"
        document.pop("otp_verify_submit_started_at")
        document.pop("otp_verify_input_completed_at")
    worker = worker_with(document)
    if action == "expire":
        worker._expire_unconfirmed_otp_requests(datetime.now(timezone.utc))
    elif action == "resend":
        worker.wait_for_customer_resend(document, failure_code="synthetic_expiry", note="Synthetic expiry")
    elif action == "failure":
        worker.defer_recoverable_error = Mock(return_value=False)
        worker.fail_job(document, "verify_otp", WorkerError("synthetic_failure", "Synthetic failure"))
    else:
        worker.config.otp_timeout_seconds = 300
        worker.request_otp = Mock(return_value=OTP_REQUESTED)
        worker.process_job(document)
        assert saved(worker, document)["otp_generation"] == document["otp_generation"] + 1
    current = saved(worker, document)
    assert not set(OTP_CORRECTION_PHASE_FIELDS) & current.keys()
    assert "otp_ciphertext" not in current
