"""Synthetic MyJio destination regressions; no ADB, network or real accounts."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree.ElementTree import Element, SubElement

import pytest
import mongomock

from workers.jio_stb_worker import (
    MYJIO_PACKAGE,
    OTP_REQUEST_UNCONFIRMED,
    OTP_REQUESTED,
    JioWorker,
    WorkerError,
)

# Synthetic values only. Every visible digit in the mask must match its
# position in the requested mobile, including the prefix and middle digit.
MOBILE = "9000100016"
MASKED_MOBILE = "+91-9*7****383"


def otp_page(*, destination=MASKED_MOBILE, header=None, attribute="text",
             editors=6, enabled=True, combined=False,
             heading="OTP has been sent successfully to", extra=()):
    root = Element("hierarchy")
    if header is not None:
        SubElement(root, "node", text=f"Current number: {header}", **{
            "class": "android.widget.TextView", "resource-id": "current_number",
        })
    SubElement(root, "node", text="Verify mobile number", **{"class": "android.widget.TextView"})
    if destination is not None:
        if not combined:
            SubElement(root, "node", **{attribute: heading, "class": "android.widget.TextView"})
        SubElement(root, "node", **{
            attribute: f"{heading} {destination}" if combined else destination,
            "class": "android.widget.TextView", "resource-id": "otp_destination",
        })
    for index in range(editors):
        x = 100 + 100 * index
        SubElement(root, "node", text="", **{
            "class": "android.widget.EditText",
            "enabled": "true" if enabled else "false",
            "bounds": f"[{x},400][{x + 80},480]",
        })
    for message in extra:
        SubElement(root, "node", text=message, **{"class": "android.widget.TextView"})
    return root


def observer(root):
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(dump_ui=Mock(return_value=root))
    return worker


@pytest.mark.parametrize("attribute", ["text", "content-desc"])
@pytest.mark.parametrize("combined", [False, True])
def test_masked_three_digit_tail_confirms_the_matching_requested_mobile(attribute, combined):
    root = otp_page(attribute=attribute, combined=combined)
    assert JioWorker._otp_destination_matches(root, MOBILE) is True
    assert JioWorker._confirmed_otp_page(root, MOBILE) is True
    worker = observer(root)
    assert worker._observe_otp_request(MOBILE, timeout=0) == OTP_REQUESTED
    worker.device.dump_ui.assert_called_once_with(expected_package=MYJIO_PACKAGE)


@pytest.mark.parametrize("mobile", [
    "9000100008",  # Visible prefix differs.
    "9000100015",  # Visible middle digit differs.
    "9000100017",  # Visible tail differs.
])
def test_every_visible_mask_digit_must_match_the_requested_mobile(mobile):
    root = otp_page()
    assert JioWorker._otp_destination_matches(root, mobile) is False
    assert JioWorker._confirmed_otp_page(root, mobile) is False
    assert observer(root)._observe_otp_request(mobile, timeout=0) == OTP_REQUEST_UNCONFIRMED


@pytest.mark.parametrize("wrong_destination", [
    "+91-8*7****383", "+91-9*6****383", "+91-9*7****384",
])
def test_matching_full_header_cannot_qualify_a_wrong_otp_destination(wrong_destination):
    root = otp_page(destination=wrong_destination, header=MOBILE)
    assert JioWorker._ui_contains_mobile(root, MOBILE) is True
    assert JioWorker._otp_destination_matches(root, MOBILE) is False
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False
    assert observer(root)._observe_otp_request(MOBILE, timeout=0) == OTP_REQUEST_UNCONFIRMED


def test_old_header_does_not_override_the_correct_masked_destination():
    root = otp_page(header="9000100008")
    assert JioWorker._otp_destination_matches(root, MOBILE) is True
    assert JioWorker._confirmed_otp_page(root, MOBILE) is True


def test_unrelated_full_header_is_not_proof_of_an_otp_destination():
    root = otp_page(destination=None, header=MOBILE)
    assert JioWorker._otp_destination_matches(root, MOBILE) is False
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False


def test_missing_recipient_cannot_fall_back_to_a_following_current_number_header():
    root = otp_page(destination=None)
    SubElement(root, "node", text="OTP has been sent successfully to")
    SubElement(root, "node", text=f"Current number: {MOBILE}")
    assert JioWorker._otp_destination_matches(root, MOBILE) is False
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False


def test_editable_otp_digits_cannot_supply_missing_destination_evidence():
    root = otp_page(destination=None)
    for node in JioWorker._otp_editors(root):
        node.set("text", MOBILE)
    assert JioWorker._otp_destination_matches(root, MOBILE) is False
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False


@pytest.mark.parametrize("attribute", ["text", "content-desc"])
def test_aggregate_parent_containing_editor_data_is_not_destination_evidence(attribute):
    root = otp_page(destination=None)
    parent = SubElement(root, "node", **{
        attribute: f"OTP has been sent successfully to {MOBILE}",
        "class": "android.view.View",
    })
    SubElement(parent, "node", text=MOBILE, **{"class": "android.widget.EditText"})
    assert JioWorker._otp_destination_matches(root, MOBILE) is False
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False


@pytest.mark.parametrize("destination", [MOBILE, f"+91-{MOBILE}"])
def test_explicit_full_destination_still_confirms(destination):
    root = otp_page(destination=destination)
    assert JioWorker._otp_destination_matches(root, MOBILE) is True
    assert JioWorker._confirmed_otp_page(root, MOBILE) is True


def test_explicit_legacy_four_digit_destination_still_confirms():
    root = otp_page(destination=None)
    SubElement(root, "node", text=f"OTP sent to number ending {MOBILE[-4:]}")
    assert JioWorker._otp_destination_matches(root, MOBILE) is True
    assert JioWorker._confirmed_otp_page(root, MOBILE) is True


@pytest.mark.parametrize("heading", ["OTP sent to", "We have sent a 6 digit OTP on"])
@pytest.mark.parametrize("combined", [False, True])
def test_other_explicit_sent_to_wording_matches_only_the_destination(heading, combined):
    root = otp_page(heading=heading, combined=combined)
    assert JioWorker._otp_destination_matches(root, MOBILE) is True
    assert JioWorker._confirmed_otp_page(root, MOBILE) is True


@pytest.mark.parametrize("destination", ["9000100020", "+919000100020"])
def test_country_prefix_is_not_confused_with_a_national_number_starting_91(destination):
    root = otp_page(destination=destination)
    assert JioWorker._otp_destination_matches(root, "9000100020") is True
    assert JioWorker._confirmed_otp_page(root, "9000100020") is True


@pytest.mark.parametrize("destination", [
    "*******383",  # Three trailing digits without a visible leading digit.
    "+91-9*7***383",  # Nine national positions; never guess the missing mask.
    "+92-9*7****383",  # Wrong country prefix with an otherwise matching mask.
    "+92-9000100016",  # Wrong country prefix with an otherwise full match.
])
def test_incomplete_or_wrong_country_destination_is_not_accepted(destination):
    root = otp_page(destination=destination, header=MOBILE)
    assert JioWorker._otp_destination_matches(root, MOBILE) is False
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False


@pytest.mark.parametrize(("message", "code"), [
    ("Something went wrong. Please try again later.", "provider_request_failed"),
    ("We are unable to process your request at this moment.", "provider_request_unavailable"),
    ("OTP request limit reached.", "provider_otp_limit"),
])
def test_provider_rejection_overrides_a_matching_masked_destination(message, code):
    root = otp_page(extra=(message,))
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False
    with pytest.raises(WorkerError) as error:
        observer(root)._observe_otp_request(MOBILE, timeout=0)
    assert error.value.code == code


@pytest.mark.parametrize(("message", "code"), [
    ("Something went wrong. Please try again later.", "provider_request_failed"),
    ("We are unable to process your request at this moment.", "provider_request_unavailable"),
    ("OTP request limit reached.", "provider_otp_limit"),
])
def test_provider_rejection_overrides_normal_countdown_during_confirmation_and_observation(message, code):
    root = otp_page(extra=("Resend OTP in 30 seconds", message))
    assert JioWorker._otp_destination_matches(root, MOBILE) is True
    assert JioWorker._provider_request_failure(root) == code
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False
    worker = observer(root)
    worker.request_otp = Mock()
    with pytest.raises(WorkerError) as error:
        worker._observe_otp_request(MOBILE, timeout=0)
    assert error.value.code == code
    worker.request_otp.assert_not_called()


@pytest.mark.parametrize(("message", "code"), [
    ("Something went wrong. Please try again later.", "provider_request_failed"),
    ("We are unable to process your request at this moment.", "provider_request_unavailable"),
    ("OTP request limit reached.", "provider_otp_limit"),
])
def test_postcheck_cannot_confirm_a_matching_mask_with_countdown_and_provider_rejection(message, code):
    worker = observer(otp_page(extra=("Resend OTP in 30 seconds", message)))
    worker.device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    job = {
        "_id": "synthetic-countdown-postcheck", "state": "awaiting_customer_otp",
        "otp_generation": 3, "otp_postcheck_pending": True,
        "mobile_ciphertext": "synthetic-encrypted-mobile",
    }
    worker.jobs = SimpleNamespace(find_one=Mock(return_value=job), update_one=Mock())
    worker.decrypt = Mock(return_value=MOBILE)
    worker._defer_provider_request_rejection = Mock()
    worker.request_otp = Mock()

    worker.postcheck_waiting_otp_request()

    if code == "provider_otp_limit":
        worker._defer_provider_request_rejection.assert_not_called()
        selector, patch = worker.jobs.update_one.call_args.args
        assert selector["mobile_ciphertext"] == "synthetic-encrypted-mobile"
        assert patch["$set"]["state"] == "manual_review"
        assert patch["$set"]["otp_request_confirmed"] is False
        assert patch["$set"]["failure_code"] == code
    else:
        worker.jobs.update_one.assert_not_called()
        worker._defer_provider_request_rejection.assert_called_once()
        deferred_job, error = worker._defer_provider_request_rejection.call_args.args
        assert deferred_job is job and error.code == code
        selector = worker._defer_provider_request_rejection.call_args.kwargs["query"]
        assert selector["mobile_ciphertext"] == "synthetic-encrypted-mobile"
        assert selector["otp_postcheck_pending"] is True
    worker.request_otp.assert_not_called()


@pytest.mark.parametrize(("message", "code"), [
    ("Something went wrong. Please try again later.", "provider_request_failed"),
    ("We are unable to process your request at this moment.", "provider_request_unavailable"),
    ("OTP request limit reached.", "provider_otp_limit"),
])
def test_hold_cannot_resume_a_matching_mask_with_countdown_and_provider_rejection(message, code):
    worker = observer(otp_page(extra=("Resend OTP in 30 seconds", message)))
    worker.device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    worker._require_device_input_owned = Mock()
    worker._owned_job_query = Mock(return_value={"_id": "synthetic-countdown-hold"})
    worker.jobs = SimpleNamespace(
        find_one=Mock(side_effect=[{"_id": "synthetic-countdown-hold"}, None, None]),
        update_one=Mock(),
    )
    worker.decrypt = Mock(return_value=MOBILE)
    worker.heartbeat = Mock()
    worker.request_otp = Mock()
    job = {
        "_id": "synthetic-countdown-hold", "state": "otp_retry_hold", "otp_generation": 3,
        "mobile_ciphertext": "synthetic-encrypted-mobile",
        "otp_expires_at": datetime.now(timezone.utc) + timedelta(minutes=4),
        "otp_expiry_requeues": 0, "otp_hold_count": 1, "invalid_otp_entries_total": 4,
    }

    assert JioWorker._provider_request_failure(worker.device.dump_ui.return_value) == code
    worker.resume_held_customer_otp(job)

    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == "awaiting_customer_resend"
    assert patch["$set"]["otp_request_confirmed"] is False
    assert patch["$set"]["otp_idle_cleanup_pending"] is True
    assert "otp_ciphertext" in patch["$unset"]
    assert not {"otp_hold_count", "invalid_otp_entries_total"} & (
        patch["$set"].keys() | patch["$unset"].keys()
    )
    worker.request_otp.assert_not_called()


def test_stale_generate_control_does_not_confirm_even_with_matching_destination():
    root = otp_page(extra=("Generate OTP",))
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False
    assert observer(root)._observe_otp_request(MOBILE, timeout=0) == OTP_REQUEST_UNCONFIRMED


def test_destination_text_without_an_otp_input_screen_does_not_confirm():
    root = otp_page(editors=0)
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False
    assert observer(root)._observe_otp_request(MOBILE, timeout=0) == OTP_REQUEST_UNCONFIRMED


def test_disabled_otp_editors_do_not_confirm_a_matching_destination():
    root = otp_page(enabled=False)
    assert JioWorker._confirmed_otp_page(root, MOBILE) is False
    assert observer(root)._observe_otp_request(MOBILE, timeout=0) == OTP_REQUEST_UNCONFIRMED


def test_resend_reuses_the_correct_masked_destination_without_number_navigation():
    root = otp_page()
    SubElement(root, "node", text="Resend OTP", enabled="true", clickable="true")
    worker = observer(root)
    worker._ensure_myjio_foreground = Mock()
    worker._tap_myjio_node = Mock()
    worker._observe_otp_request = Mock(return_value=OTP_REQUESTED)
    before_submit = Mock()

    assert worker._resend_on_verified_otp_page(MOBILE, before_submit) == OTP_REQUESTED

    before_submit.assert_called_once_with()
    worker._tap_myjio_node.assert_called_once()
    worker._observe_otp_request.assert_called_once_with(MOBILE)


def test_resend_does_not_tap_a_wrong_destination_despite_matching_old_header():
    root = otp_page(destination="+91-9*6****383", header=MOBILE)
    SubElement(root, "node", text="Resend OTP", enabled="true", clickable="true")
    worker = observer(root)
    worker._ensure_myjio_foreground = Mock()
    worker._tap_myjio_node = Mock()
    worker._observe_otp_request = Mock()
    before_submit = Mock()

    with pytest.raises(WorkerError) as error:
        worker._resend_on_verified_otp_page(MOBILE, before_submit)

    assert error.value.code == "otp_resend_destination_unconfirmed"
    before_submit.assert_not_called()
    worker._tap_myjio_node.assert_not_called()
    worker._observe_otp_request.assert_not_called()


@pytest.mark.parametrize(("message", "enabled", "code"), [
    ("Something went wrong. Please try again later.", True, "provider_request_failed"),
    ("We are unable to process your request at this moment.", True, "provider_request_unavailable"),
    ("OTP request limit reached.", True, "provider_otp_limit"),
    ("Resend OTP in 30 seconds", True, "provider_otp_cooldown"),
    ("", False, "provider_otp_cooldown"),
])
def test_resend_never_taps_during_provider_failure_cooldown_or_disabled_button(message, enabled, code):
    root = otp_page(extra=(message,) if message else ())
    SubElement(root, "node", text="Resend OTP", clickable="true",
               enabled="true" if enabled else "false")
    worker = observer(root)
    worker._ensure_myjio_foreground = Mock()
    worker._tap_myjio_node = Mock()
    worker._observe_otp_request = Mock()
    before_submit = Mock()

    with pytest.raises(WorkerError) as error:
        worker._resend_on_verified_otp_page(MOBILE, before_submit)

    assert error.value.code == code
    before_submit.assert_not_called()
    worker._tap_myjio_node.assert_not_called()
    worker._observe_otp_request.assert_not_called()


@pytest.mark.parametrize(("destination", "expected_state"), [
    (MASKED_MOBILE, "awaiting_customer_otp"),
    ("+91-9*6****383", "awaiting_customer_resend"),
])
def test_hold_resume_reuses_the_destination_matcher_not_the_old_header(destination, expected_state):
    worker = observer(otp_page(destination=destination, header=MOBILE))
    worker.device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    worker._require_device_input_owned = Mock()
    worker._owned_job_query = Mock(return_value={"_id": "synthetic-held-mask"})
    worker.jobs = SimpleNamespace(
        find_one=Mock(side_effect=[{"_id": "synthetic-held-mask"}, None, None]),
        update_one=Mock(),
    )
    worker.decrypt = Mock(return_value=MOBILE)
    worker.heartbeat = Mock()
    worker.request_otp = Mock()
    now = datetime.now(timezone.utc)
    job = {
        "_id": "synthetic-held-mask", "state": "otp_retry_hold", "otp_generation": 3,
        "mobile_ciphertext": "synthetic-encrypted-mobile", "otp_ciphertext": "synthetic-expired-code",
        "otp_expires_at": now + timedelta(minutes=4), "otp_expiry_requeues": 0,
    }

    worker.resume_held_customer_otp(job)

    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == expected_state
    assert "otp_ciphertext" in patch["$unset"]
    worker.decrypt.assert_called_once_with("synthetic-encrypted-mobile")
    worker.request_otp.assert_not_called()


def test_uncertain_request_postcheck_confirms_the_masked_destination_without_new_request():
    worker = observer(otp_page())
    worker.device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    job = {
        "_id": "synthetic-postcheck-mask", "state": "awaiting_customer_otp", "otp_generation": 3,
        "otp_postcheck_pending": True, "mobile_ciphertext": "synthetic-encrypted-mobile",
    }
    worker.jobs = SimpleNamespace(find_one=Mock(return_value=job), update_one=Mock())
    worker.decrypt = Mock(return_value=MOBILE)
    worker.request_otp = Mock()

    worker.postcheck_waiting_otp_request()

    selector = worker.jobs.find_one.call_args.args[0]
    assert selector["otp_expires_at"]["$gt"] <= datetime.now(timezone.utc)
    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["otp_request_confirmed"] is True
    assert "otp_postcheck_pending" in patch["$unset"]
    worker.decrypt.assert_called_once_with("synthetic-encrypted-mobile")
    worker.request_otp.assert_not_called()


@pytest.mark.parametrize("naive_expiry", [False, True])
def test_expired_code_is_not_decrypted_or_typed_even_on_matching_masked_page(naive_expiry, caplog):
    expired_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    if naive_expiry:
        expired_at = expired_at.replace(tzinfo=None)
    worker = observer(otp_page())
    worker.config = SimpleNamespace(dry_run=False, worker_id="synthetic-worker")
    worker.heartbeat = Mock()
    worker.decrypt = Mock(return_value="654321")
    worker.verify_otp = Mock()
    worker.request_otp = Mock()
    worker.wait_for_customer_resend = Mock()
    worker.device.type_digits = Mock()
    job = {
        "_id": "synthetic-expired-mask-job", "state": "ready_verify_otp",
        "lease_owner": "synthetic-worker",
        "mobile_ciphertext": "synthetic-encrypted-mobile",
        "otp_ciphertext": "synthetic-encrypted-otp", "otp_expires_at": expired_at,
    }
    worker.jobs = mongomock.MongoClient(tz_aware=True).db.jobs
    worker.jobs.insert_one(job)

    worker.process_job(job)

    worker.wait_for_customer_resend.assert_called_once_with(
        job, failure_code="otp_window_expired_during_recovery",
        note="The preserved OTP expired; waiting for customer-confirmed resend.",
    )
    worker.decrypt.assert_not_called()
    worker.verify_otp.assert_not_called()
    worker.request_otp.assert_not_called()
    worker.device.dump_ui.assert_not_called()
    worker.device.type_digits.assert_not_called()
    assert "654321" not in caplog.text
    assert MOBILE not in caplog.text
