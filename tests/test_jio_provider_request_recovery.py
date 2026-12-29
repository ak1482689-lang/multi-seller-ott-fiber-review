"""Offline provider-response and durable retry regressions; never touches ADB."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree.ElementTree import Element, SubElement

import pytest

from workers.jio_stb_worker import (
    MYJIO_PACKAGE,
    OTP_REQUEST_UNCONFIRMED,
    OTP_REQUESTED,
    JioWorker,
    WorkerError,
)

MOBILE = "9000100020"


def number_page(message="", *, mobile=MOBILE):
    root = Element("hierarchy")
    SubElement(root, "node", text="Registered mobile number")
    SubElement(root, "node", text="You will receive an OTP on this number")
    SubElement(root, "node", text=mobile, **{
        "class": "android.widget.EditText", "bounds": "[20,800][1000,1000]",
    })
    SubElement(root, "node", text="Generate OTP", clickable="true", enabled="true",
               bounds="[20,1100][1000,1300]")
    if message:
        SubElement(root, "node", text=message)
    return root


def otp_page(message="", *, destination=MOBILE[-4:]):
    root = Element("hierarchy")
    SubElement(root, "node", text="Enter OTP")
    SubElement(root, "node", text=f"OTP sent to number ending {destination}")
    for _ in range(6):
        SubElement(root, "node", text="", **{"class": "android.widget.EditText"})
    if message:
        SubElement(root, "node", text=message)
    return root


@pytest.mark.parametrize(("message", "code"), [
    ("Something went wrong. Please try again later.", "provider_request_failed"),
    ("We are unable to process your request at this moment. Please try again after sometime.",
     "provider_request_unavailable"),
    ("We are unable to process your required at this moment.", "provider_request_unavailable"),
    ("OTP request limit reached. Please try again later.", "provider_otp_limit"),
    ("Resend OTP in 30 seconds", "provider_otp_cooldown"),
    ("Please try again later.", None),
    ("", None),
])
def test_provider_message_on_generate_page_is_not_a_false_otp_limit(message, code):
    assert JioWorker._provider_request_failure(number_page(message)) == code


@pytest.mark.parametrize("root", [
    number_page(), number_page("Enter OTP"), otp_page(destination="9999"),
])
def test_a_number_editor_or_wrong_destination_never_confirms_otp(root):
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False


def test_six_input_digits_cannot_be_mistaken_for_otp_destination():
    root = otp_page(destination="")
    editors = JioWorker._otp_editors(root)
    editors[0].set("text", MOBILE[-4:])
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False


def observer(root):
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(dump_ui=Mock(return_value=root))
    return worker


def test_confirmed_request_allows_normal_resend_countdown_without_duplicate_tap():
    worker = observer(otp_page("Resend OTP in 30 seconds"))
    assert worker._observe_otp_request(MOBILE, timeout=0) == OTP_REQUESTED
    worker.device.dump_ui.assert_called_once_with(expected_package=MYJIO_PACKAGE)


@pytest.mark.parametrize(("message", "code"), [
    ("Something went wrong. Please try again later.", "provider_request_failed"),
    ("We are unable to process your request at this moment", "provider_request_unavailable"),
    ("OTP limit reached", "provider_otp_limit"),
])
def test_visible_rejection_wins_even_if_stale_otp_widgets_remain(message, code):
    worker = observer(otp_page(message))
    with pytest.raises(WorkerError) as error:
        worker._observe_otp_request(MOBILE, timeout=0)
    assert error.value.code == code


def test_unknown_response_does_not_claim_otp_sent():
    worker = observer(number_page())
    assert worker._observe_otp_request(MOBILE, timeout=0) == OTP_REQUEST_UNCONFIRMED


def test_retry_waits_for_stale_error_to_clear_then_confirms_without_extra_generate(monkeypatch):
    worker = observer(number_page())
    worker.device.dump_ui.side_effect = [
        number_page("Something went wrong. Please try again later."), otp_page(),
    ]
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())
    assert worker._observe_otp_request(
        MOBILE, stale_failure_code="provider_request_failed",
    ) == OTP_REQUESTED
    assert worker.device.dump_ui.call_count == 2


def test_persistent_stale_error_after_retry_is_bounded_failure_not_false_success():
    worker = observer(number_page("Something went wrong. Please try again later."))
    with pytest.raises(WorkerError) as error:
        worker._observe_otp_request(
            MOBILE, timeout=0, stale_failure_code="provider_request_failed",
        )
    assert error.value.code == "provider_request_failed"


def test_new_rate_limit_during_stale_error_retry_wins_immediately():
    worker = observer(number_page("OTP request limit reached"))
    with pytest.raises(WorkerError) as error:
        worker._observe_otp_request(MOBILE, stale_failure_code="provider_request_failed")
    assert error.value.code == "provider_otp_limit"


def test_same_page_provider_retry_uses_only_one_generate_click_no_back_or_retyping():
    root = number_page("Something went wrong. Please try again later.")
    worker = object.__new__(JioWorker)
    worker._consume_ready_mobile_entry = Mock(return_value=root)
    worker._open_mobile_entry = Mock(side_effect=AssertionError("No cold navigation"))
    worker._recover_myjio_network_screen = Mock(side_effect=AssertionError("No app restart"))
    worker.device = SimpleNamespace(
        dump_ui=Mock(side_effect=[root, otp_page()]), tap=Mock(), type_digits=Mock(),
        shell=Mock(), clear_focused_text=Mock(),
    )
    guard, submit = Mock(), Mock()

    assert worker.request_otp(
        MOBILE, before_input=guard, before_submit=submit, reuse_provider_retry=True,
    ) == OTP_REQUESTED

    submit.assert_called_once_with()
    worker.device.tap.assert_called_once_with(510, 1200, expected_package=MYJIO_PACKAGE)
    worker.device.type_digits.assert_not_called()
    worker.device.clear_focused_text.assert_not_called()
    worker.device.shell.assert_not_called()
    worker._open_mobile_entry.assert_not_called()


def synthetic_job(**updates):
    now = datetime.now(timezone.utc)
    job = {
        "_id": "provider-synthetic", "state": "ready_request_otp",
        "lease_owner": "synthetic-worker", "lease_until": now + timedelta(minutes=5),
        "device_fencing_token": 12, "mobile_ciphertext": "synthetic-ciphertext",
        "otp_generation": 3, "job_expires_at": now + timedelta(minutes=10),
        "attempts": {"request_otp": 0},
    }
    return {**job, **updates}


def process_worker():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="synthetic-worker", otp_timeout_seconds=300,
        recovery_timeout_seconds=1800,
    )
    worker.jobs = SimpleNamespace(
        find_one=Mock(return_value={"_id": "provider-synthetic"}),
        update_one=Mock(return_value=SimpleNamespace(matched_count=1)),
        update_many=Mock(),
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock(return_value=MOBILE)
    return worker


@pytest.mark.parametrize(("code", "expected_seconds"), [
    ("provider_request_unavailable", 60), ("provider_request_failed", 0),
])
def test_explicit_rejection_durably_clears_submit_and_never_asks_customer_otp(code, expected_seconds):
    worker = process_worker()
    job = synthetic_job()

    def rejected(_mobile, *, before_input, before_submit):
        before_input()
        before_submit()
        raise WorkerError(code, "Synthetic provider rejection")

    worker.request_otp = Mock(side_effect=rejected)
    worker.process_job(job)

    query, patch = worker.jobs.update_one.call_args.args
    fields = patch["$set"]
    assert fields["state"] == "ready_request_otp"
    assert fields["otp_request_confirmed"] is False
    assert fields["failure_code"] == code
    assert fields["next_attempt_at"] - fields["updated_at"] == timedelta(seconds=expected_seconds)
    assert fields["provider_request_retry_deadline"] == job["job_expires_at"]
    assert "job_expires_at" not in fields
    assert "otp_generation" not in fields
    assert "otp_submit_started_at" in patch["$unset"]
    assert "otp_expires_at" in patch["$unset"]
    assert query["state"] == "ready_request_otp"
    assert query["mobile_ciphertext"] == job["mobile_ciphertext"]
    assert query["otp_generation"] == 3
    assert query["device_fencing_token"] == 12
    assert query["lease_until"]["$type"] == "date"
    assert query["customer_cancelled_at"] == {"$exists": False}


def test_second_something_went_wrong_is_not_an_uncontrolled_resend_loop():
    worker = process_worker()
    worker._defer_provider_request_rejection(
        synthetic_job(otp_postcheck_error_retries=1),
        WorkerError("provider_request_failed", "Synthetic"),
    )
    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == "manual_review"
    assert patch["$set"]["otp_request_confirmed"] is False
    assert "$inc" not in patch
    assert "next_attempt_at" in patch["$unset"]


def test_repeated_unable_failure_keeps_original_deadline_and_sixty_second_gap():
    worker = process_worker()
    deadline = datetime.now(timezone.utc) + timedelta(minutes=3)
    worker._defer_provider_request_rejection(
        synthetic_job(provider_request_retry_deadline=deadline, provider_request_retry_count=4),
        WorkerError("provider_request_unavailable", "Synthetic"),
    )
    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["provider_request_retry_deadline"] == deadline
    assert patch["$set"]["next_attempt_at"] - patch["$set"]["updated_at"] == timedelta(seconds=60)
    assert patch["$inc"] == {"provider_request_retry_count": 1}
    assert "otp_generation" not in patch["$set"]


def test_expired_provider_retry_window_stops_before_any_input_or_generate():
    worker = process_worker()
    worker.request_otp = Mock()
    worker.process_job(synthetic_job(
        failure_code="provider_request_unavailable",
        provider_request_retry_deadline=datetime.now(timezone.utc) - timedelta(seconds=1),
    ))
    worker.request_otp.assert_not_called()
    worker.decrypt.assert_not_called()
    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == "manual_review"
    assert patch["$set"]["otp_request_confirmed"] is False


def test_unable_retry_near_expiry_is_due_at_deadline_not_extended_after_expiry():
    worker = process_worker()
    expiry = datetime.now(timezone.utc) + timedelta(seconds=10)
    worker._defer_provider_request_rejection(
        synthetic_job(job_expires_at=expiry), WorkerError("provider_request_unavailable", "Synthetic"),
    )
    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["next_attempt_at"] == expiry
    assert patch["$set"]["provider_request_retry_deadline"] == expiry


def test_cancelled_or_changed_job_fence_prevents_next_retry_tap():
    worker = process_worker()
    worker.jobs.find_one.return_value = None
    submit = Mock()

    def retry(_mobile, *, before_input, before_submit, reuse_provider_retry):
        assert reuse_provider_retry is True
        before_input()
        submit()
        pytest.fail("A cancelled retry reached Generate")

    worker.request_otp = Mock(side_effect=retry)
    worker.process_job(synthetic_job(failure_code="provider_request_unavailable"))
    worker.jobs.update_one.assert_not_called()
    submit.assert_not_called()


def test_submit_crash_checkpoint_is_observed_without_fresh_request_or_false_prompt():
    worker = process_worker()
    worker.request_otp = Mock()
    worker.process_job(synthetic_job(otp_submit_started_at=datetime.now(timezone.utc)))
    worker.request_otp.assert_not_called()
    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["state"] == "awaiting_customer_otp"
    assert fields["otp_request_confirmed"] is False
    assert fields["otp_postcheck_pending"] is True


def test_ambiguous_response_has_pending_observer_not_a_confirmed_otp_prompt():
    worker = process_worker()
    worker.request_otp = Mock(return_value=OTP_REQUEST_UNCONFIRMED)
    worker.process_job(synthetic_job())
    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["otp_request_confirmed"] is False
    assert fields["otp_postcheck_pending"] is True
    assert fields["otp_request_warning"] == "otp_request_unconfirmed"


def test_confirmed_response_requires_no_second_background_tree():
    worker = process_worker()
    worker.request_otp = Mock(return_value=OTP_REQUESTED)
    worker.process_job(synthetic_job())
    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["otp_request_confirmed"] is True
    assert fields["otp_postcheck_pending"] is False


def postcheck_worker(root, **job_fields):
    worker = process_worker()
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=MYJIO_PACKAGE), dump_ui=Mock(return_value=root),
    )
    worker.jobs.find_one.return_value = synthetic_job(
        state="awaiting_customer_otp", otp_postcheck_pending=True,
        otp_request_confirmed=False, **job_fields,
    )
    return worker


def test_uncertain_submission_promotes_only_matching_otp_screen():
    worker = postcheck_worker(otp_page())
    worker.postcheck_waiting_otp_request()
    query, patch = worker.jobs.update_one.call_args.args
    assert query["mobile_ciphertext"] == "synthetic-ciphertext"
    assert patch["$set"]["otp_request_confirmed"] is True
    assert "otp_postcheck_pending" in patch["$unset"]


def test_unavailable_postcheck_creates_sixty_second_retry_never_otp_prompt():
    worker = postcheck_worker(number_page("We are unable to process your request at this moment."))
    worker.postcheck_waiting_otp_request()
    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["state"] == "ready_request_otp"
    assert fields["otp_request_confirmed"] is False
    assert fields["next_attempt_at"] - fields["updated_at"] == timedelta(seconds=60)


def test_loading_or_other_destination_postcheck_does_not_drop_observer_or_retry():
    worker = postcheck_worker(otp_page(destination="0000"))
    worker.postcheck_waiting_otp_request()
    worker.jobs.update_one.assert_not_called()


def test_expired_uncertain_requests_are_closed_before_next_queue_claim():
    worker = process_worker()
    now = datetime.now(timezone.utc)
    worker._expire_unconfirmed_otp_requests(now)
    query, patch = worker.jobs.update_many.call_args.args
    assert {key: query[key] for key in ("state", "otp_request_confirmed", "otp_expires_at")} == {
        "state": "awaiting_customer_otp", "otp_request_confirmed": {"$ne": True},
        "otp_expires_at": {"$type": "date", "$lte": now},
    }
    assert patch["$set"]["state"] == "manual_review"
    assert patch["$set"]["failure_code"] == "otp_request_unconfirmed"
    assert patch["$set"]["otp_request_confirmed"] is False


def test_provider_retry_reserves_same_screen_while_cooldown_is_future():
    worker = process_worker()
    worker.acquire_device_lease = Mock(return_value=12)
    worker.jobs.find_one.side_effect = [None, None, None, synthetic_job(
        failure_code="provider_request_unavailable",
        next_attempt_at=datetime.now(timezone.utc) + timedelta(seconds=59),
    )]
    worker.jobs.find_one_and_update = Mock()

    assert worker.claim_job() is None
    worker.jobs.find_one_and_update.assert_not_called()
    query = worker.jobs.find_one.call_args.args[0]
    assert "provider_request_unavailable" in query["failure_code"]["$in"]
    assert "provider_request_failed" in query["failure_code"]["$in"]


def test_strong_rate_limit_after_submit_goes_manual_not_generate_retry():
    worker = process_worker()

    def limited(_mobile, *, before_input, before_submit):
        before_input()
        before_submit()
        raise WorkerError("provider_otp_limit", "Synthetic rate limit")

    worker.request_otp = Mock(side_effect=limited)
    worker.process_job(synthetic_job())
    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == "manual_review"
    assert patch["$set"]["failure_code"] == "provider_otp_limit"
    assert "next_attempt_at" not in patch["$set"]
