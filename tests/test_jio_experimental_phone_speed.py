"""Reversible phone speed tests. Synthetic UI/jobs only; no device commands."""

from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree.ElementTree import SubElement

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_mobile_replacement_safety import (
    NEW_NUMBER,
    OLD_NUMBER,
    editor,
    parked_worker,
)
from tests.test_jio_otp_hold_worker import job, otp_page, worker_with
from workers.jio_stb_worker import (
    GENERATE_OTP_FAST_DELAY_SECONDS,
    MYJIO_PACKAGE,
    JioWorker,
    WorkerError,
)


def fast_number_worker():
    worker = parked_worker(OLD_NUMBER)
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    return worker


def test_fast_number_still_proves_empty_before_typing_and_complete_before_generate(monkeypatch):
    worker = fast_number_worker()

    def native_clear(device, centers, *, expected_package, before_input):
        assert expected_package == MYJIO_PACKAGE
        assert len(centers) == 1
        device.events.append(("fast_clear",))
        device.number = ""
        return True

    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", native_clear)
    worker.request_otp(NEW_NUMBER)

    assert worker.device.number == NEW_NUMBER
    assert [event[0] for event in worker.device.events] == [
        "fast_clear", "scan", "type", "scan", "generate",
    ]


def test_unavailable_native_clear_uses_original_verified_number_flow(monkeypatch):
    worker = fast_number_worker()
    native = Mock(return_value=False)
    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", native)
    worker.request_otp(NEW_NUMBER)
    native.assert_called_once()
    assert [event[0] for event in worker.device.events] == [
        "focus", "clear", "scan", "type", "scan", "generate",
    ]


def test_ignored_native_select_all_falls_back_only_after_a_completed_capture(monkeypatch):
    worker = fast_number_worker()
    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", Mock(return_value=True))
    worker.request_otp(NEW_NUMBER)
    assert [event[0] for event in worker.device.events] == [
        "scan", "focus", "clear", "scan", "type", "scan", "generate",
    ]


def test_uncertain_native_number_clear_never_types_or_requests_otp(monkeypatch):
    worker = fast_number_worker()
    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", Mock(
        side_effect=WorkerError("experimental_input_uncertain", "Synthetic partial input"),
    ))
    with pytest.raises(WorkerError) as error:
        worker.request_otp(NEW_NUMBER)
    assert error.value.code == "experimental_input_uncertain"
    assert worker.device.events == []


def test_cancellation_after_native_clear_blocks_number_input_and_generate(monkeypatch):
    worker = fast_number_worker()

    def cleared(*args, **kwargs):
        worker.device.number = ""
        return True

    def guard():
        if worker.device.dump_count:
            raise WorkerError("job_state_changed", "Synthetic cancelled job")

    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", cleared)
    with pytest.raises(WorkerError):
        worker.request_otp(NEW_NUMBER, before_input=guard)
    assert all(event[0] not in {"type", "generate"} for event in worker.device.events)


def test_fast_mode_off_uses_the_exact_original_number_commands(monkeypatch):
    worker = parked_worker(OLD_NUMBER)
    worker.config = SimpleNamespace(experimental_fast_mode=False)
    native = Mock(side_effect=AssertionError("Experimental path must stay OFF"))
    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", native)
    worker.request_otp(NEW_NUMBER)
    native.assert_not_called()
    assert [event[0] for event in worker.device.events] == [
        "focus", "clear", "scan", "type", "scan", "generate",
    ]


def test_ten_ms_number_settle_keeps_owned_submission_check_before_generate(monkeypatch):
    worker = parked_worker()
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    sleeps = []
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleeps.append)

    def cancelled():
        assert sleeps == [0.01]
        assert worker.device.number == NEW_NUMBER
        raise WorkerError("job_no_longer_owned", "Synthetic cancelled order")

    with pytest.raises(WorkerError) as error:
        worker.request_otp(NEW_NUMBER, before_submit=cancelled)
    assert error.value.code == "job_no_longer_owned"
    assert [event[0] for event in worker.device.events] == ["focus", "type", "scan"]


@pytest.mark.parametrize("existing_number", ["", OLD_NUMBER])
def test_ten_ms_settle_applies_to_new_and_replacement_number_without_hidden_wait(
    monkeypatch, existing_number,
):
    worker = parked_worker(existing_number)
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    sleeps = []
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleeps.append)

    def clear(device, *args, **kwargs):
        device.number = ""
        device.cursor = 0
        return True

    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", clear)
    submit = Mock(side_effect=lambda: worker.device.events.append(("guard",)))
    worker.request_otp(NEW_NUMBER, before_submit=submit)

    assert GENERATE_OTP_FAST_DELAY_SECONDS == 0.010
    assert sleeps == [GENERATE_OTP_FAST_DELAY_SECONDS]
    assert worker.device.number == NEW_NUMBER
    assert [event[0] for event in worker.device.events][-3:] == ["scan", "guard", "generate"]
    submit.assert_called_once()


def test_stale_blank_editor_replacement_retry_also_uses_only_ten_ms_settle(monkeypatch):
    worker = parked_worker()
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    sleeps = []
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleeps.append)
    original_wait = worker._wait_for_generate_otp
    attempts = []

    def wait(mobile):
        attempts.append(mobile)
        if len(attempts) == 1:
            raise WorkerError("mobile_input_not_ready", "Synthetic stale field")
        return original_wait(mobile)

    def clear(device, *args, **kwargs):
        device.number = ""
        device.cursor = 0
        return True

    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", clear)
    worker._wait_for_generate_otp = wait
    worker.request_otp(NEW_NUMBER)

    assert attempts == [NEW_NUMBER, NEW_NUMBER]
    assert sleeps == [GENERATE_OTP_FAST_DELAY_SECONDS] * 2
    assert worker.device.number == NEW_NUMBER
    assert sum(event[0] == "generate" for event in worker.device.events) == 1


@pytest.mark.parametrize("enabled, expected_delay", [(True, 0.010), (False, 0.040)])
@pytest.mark.parametrize("not_ready", ["incomplete_number", "disabled_button"])
def test_generate_readiness_retry_has_ten_ms_fast_delay_but_never_skips_evidence(
    monkeypatch, enabled, expected_delay, not_ready,
):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=enabled)
    first = editor(NEW_NUMBER[:-1] if not_ready == "incomplete_number" else NEW_NUMBER)
    if not_ready == "disabled_button":
        next(node for node in first.iter("node") if node.attrib.get("text") == "Generate OTP").set(
            "enabled", "false",
        )
    ready = editor(NEW_NUMBER)
    worker.device = SimpleNamespace(dump_ui=Mock(side_effect=[first, ready]))
    worker._recover_myjio_network_screen = lambda root: root
    sleeps = []
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleeps.append)

    root, button = worker._wait_for_generate_otp(NEW_NUMBER)

    assert root is ready
    assert button.attrib["enabled"] == "true"
    assert sleeps == [expected_delay]
    assert worker.device.dump_ui.call_count == 2


def test_fast_otp_clear_requires_a_readably_empty_capture(monkeypatch):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    worker.device = SimpleNamespace(dump_ui=Mock(return_value=otp_page()), clear_otp_cells=Mock())
    native = Mock(return_value=True)
    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", native)
    cleared = worker._clear_otp_editors(otp_page("123456"))
    assert worker._visible_otp_digits(cleared) == ""
    assert len(native.call_args.args[1]) == 6
    worker.device.clear_otp_cells.assert_not_called()


def test_fast_otp_clear_with_remaining_digits_uses_verified_original_fallback(monkeypatch):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    worker.device = SimpleNamespace(
        dump_ui=Mock(side_effect=[otp_page("123456"), otp_page()]), clear_otp_cells=Mock(),
    )
    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", Mock(return_value=True))
    cleared = worker._clear_otp_editors(otp_page("123456"))
    worker.device.clear_otp_cells.assert_called_once()
    assert worker._visible_otp_digits(cleared) == ""


def test_wrong_otp_notice_callback_runs_before_clearing_old_digits():
    worker = object.__new__(JioWorker)
    root = otp_page("123456")
    SubElement(root, "node", text="Incorrect OTP")
    worker.device = SimpleNamespace(require_unlocked=Mock(), dump_ui=Mock(return_value=root))
    worker._ensure_myjio_foreground = Mock()
    worker._recover_myjio_network_screen = Mock(return_value=root)
    events = []
    worker._clear_otp_editors = Mock(side_effect=lambda *args, **kwargs: events.append("clear"))
    with pytest.raises(WorkerError) as error:
        worker.verify_otp("9000100020", "123456", input_completed_before=True,
                          on_rejection=lambda: events.append("notice"))
    assert error.value.code == "customer_otp_rejected"
    assert events == ["notice", "clear"]


@pytest.mark.parametrize("changed", ["masked", "missing", "count", "number_editor"])
def test_fast_clear_changed_or_unreadable_screen_stops_before_fallback(monkeypatch, changed):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    root = otp_page(masked=changed == "masked")
    if changed in {"missing", "count"}:
        editors = JioWorker._otp_editors(root)
        for element in (editors if changed == "missing" else editors[:1]):
            root.remove(element)
    elif changed == "number_editor":
        SubElement(root, "node", text="Generate OTP")
    worker.device = SimpleNamespace(dump_ui=Mock(return_value=root), clear_otp_cells=Mock())
    monkeypatch.setattr("workers.jio_experimental_speed.run_fast_clear", Mock(return_value=True))
    with pytest.raises(WorkerError) as error:
        worker._clear_otp_editors(otp_page("123456"))
    assert error.value.code == "otp_field_not_cleared"
    worker.device.clear_otp_cells.assert_not_called()


@pytest.mark.parametrize("enabled", [False, True])
def test_durable_early_event_does_not_reopen_input_or_increment_before_clear(enabled):
    document = job(invalid_otp_entries_total=1)
    worker = worker_with(document)
    worker.config.experimental_fast_mode = enabled
    worker.decrypt = Mock(side_effect=["9000100020", "123456"])
    worker._require_otp_verify_owned = Mock()
    before_clear = []

    def rejected(mobile, otp, **options):
        options["on_rejection"]()
        snapshot = worker.jobs.find_one({"_id": document["_id"]})
        before_clear.append(snapshot)
        raise WorkerError("customer_otp_rejected", "Synthetic rejection")

    worker.verify_otp = Mock(side_effect=rejected)
    worker.process_job(document)
    observed = before_clear[0]
    assert observed["state"] == "ready_verify_otp"
    assert observed["invalid_otp_entries_total"] == 1
    assert observed["lease_owner"] == document["lease_owner"]
    assert observed["otp_ciphertext"] == document["otp_ciphertext"]
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["invalid_otp_entries_total"] == 2
    assert saved["state"] == "awaiting_customer_otp"
    assert observed["otp_input_clear_pending"] is True
    assert observed["otp_rejection_event_key"] == "3:2"
    assert saved["otp_input_clear_pending"] is False


def test_advisory_clear_flag_failure_does_not_mask_or_replay_a_confirmed_rejection():
    document = job(invalid_otp_entries_total=1)
    worker = worker_with(document)
    worker.config.experimental_fast_mode = True
    worker.decrypt = Mock(side_effect=["9000100020", "123456"])
    worker._require_otp_verify_owned = Mock()
    original_update = worker.jobs.update_one

    def update(query, patch, **kwargs):
        if patch == {"$set": {"otp_input_clear_pending": False}}:
            raise AutoReconnect("Synthetic advisory-write outage")
        return original_update(query, patch, **kwargs)

    worker.jobs.update_one = Mock(side_effect=update)
    worker.defer_verify_interruption = Mock()

    def rejected(mobile, otp, **options):
        options["on_rejection"]()
        raise WorkerError("customer_otp_rejected", "Synthetic confirmed rejection")

    worker.verify_otp = Mock(side_effect=rejected)
    worker.process_job(document)
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "awaiting_customer_otp"
    assert saved["invalid_otp_entries_total"] == 2
    assert saved["otp_input_clear_pending"] is False
    assert "otp_ciphertext" not in saved
    worker.defer_verify_interruption.assert_not_called()
