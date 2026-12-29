"""Customer deadlines are queue policy, never guessed provider OTP validity."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from unittest.mock import AsyncMock
from xml.etree.ElementTree import Element, SubElement

import pytest
import mongomock

from workers.jio_stb_worker import JioWorker, OTP_REQUESTED
from workers.jio_web_api import JioWebError
from tests.test_jio_web_api import scenario, NEW


def request_worker():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="synthetic-worker", otp_timeout_seconds=300)
    worker.jobs = SimpleNamespace(update_one=Mock(return_value=SimpleNamespace(matched_count=1)))
    worker.heartbeat = Mock()
    worker.decrypt = Mock(return_value="9000100022")
    worker.request_otp = Mock(return_value=OTP_REQUESTED)
    return worker


def request_job(**fields):
    return {"_id": "JIO-SYNTHETIC", "state": "ready_request_otp", "lease_owner": "synthetic-worker",
            "mobile_ciphertext": "synthetic-mobile", "attempts": {"request_otp": 0}, **fields}


@pytest.mark.parametrize("remaining", [900, 240])
def test_confirmed_request_uses_remaining_customer_budget_not_five_minute_provider_ttl(remaining):
    worker = request_worker()
    worker.process_job(request_job(customer_input_remaining_seconds=remaining))
    fields = worker.jobs.update_one.call_args_list[-1].args[1]["$set"]
    assert fields["state"] == "awaiting_customer_otp"
    duration = (fields["otp_expires_at"] - fields["updated_at"]).total_seconds()
    assert duration == remaining
    assert fields["customer_action_deadline_at"] == fields["otp_expires_at"]


def test_customer_confirmed_resend_does_not_restart_the_customer_deadline():
    worker = request_worker()
    original = datetime.now(timezone.utc) + timedelta(minutes=2)
    worker.process_job(request_job(customer_action_deadline_at=original, otp_expiry_requeues=1))
    fields = worker.jobs.update_one.call_args_list[-1].args[1]["$set"]
    assert fields["otp_expires_at"] == original


def test_customer_deadline_moves_to_review_without_claiming_the_provider_otp_expired():
    raw = mongomock.MongoClient(tz_aware=True).db.jobs
    now = datetime.now(timezone.utc)
    raw.insert_one({"_id": "j", "state": "awaiting_customer_otp", "otp_request_confirmed": True,
        "customer_action_deadline_at": now - timedelta(seconds=1), "otp_expires_at": now - timedelta(seconds=1)})
    worker = request_worker()
    worker.jobs = raw
    worker._expire_unconfirmed_otp_requests(now)
    saved = raw.find_one({"_id": "j"})
    assert saved["state"] == "manual_review"
    assert saved["failure_code"] == "customer_action_timeout"
    assert worker.request_otp.call_count == 0


@pytest.mark.parametrize("message, expected", [
    ("OTP has expired. Request a new OTP.", "expired"),
    ("Incorrect OTP. Please try again.", "rejected"),
    ("Invalid or expired OTP", "not_accepted"),
])
def test_phone_distinguishes_explicit_expiry_from_wrong_or_ambiguous_codes(message, expected):
    root = Element("hierarchy")
    SubElement(root, "node", text=message)
    assert JioWorker._verification_screen_state(root, "9000100022") == expected


def test_api_explicit_expiry_never_counts_as_wrong_otp_or_replays_verification(scenario):
    provider, session, _, make = scenario
    provider.update_on_verify = False
    provider.verify_response = {"errorCode": "OTP_EXPIRED", "errorMessage": "OTP has expired"}
    rejected = Mock()
    with make() as api:
        api.request_otp(NEW)
        with pytest.raises(JioWebError) as failure:
            api.verify_otp(NEW, "123456", on_rejection=rejected)
        assert failure.value.code == "provider_otp_expired"
        assert rejected.call_count == 0
        with pytest.raises(JioWebError) as repeated:
            api.verify_otp(NEW, "123456")
        assert repeated.value.code == "provider_otp_expired"
    assert len(provider.posts) == 2  # one request, one verification; no SMS resend
    assert session["pending"]["phase"] == "requested"


def test_explicit_customer_optout_is_not_removed_when_resuming_a_promo():
    from admin.broadcast import _resume_filter
    raw = mongomock.MongoClient().db.users
    raw.insert_many([{"user_id": 1}, {"user_id": 2, "promo_opt_out": True}])
    query = _resume_filter({"kind": "auto_service", "upper_user_id": 10,
        "query_filter": {"promo_opt_out": {"$ne": True}}})
    assert [row["user_id"] for row in raw.find(query)] == [1]


def test_received_on_time_code_survives_device_recovery_after_customer_deadline():
    from tests.test_jio_otp_hold_worker import job, worker_with
    from workers.jio_stb_worker import WorkerError
    now = datetime.now(timezone.utc)
    document = job(customer_action_deadline_at=now - timedelta(seconds=1),
                   otp_expires_at=now - timedelta(seconds=1), otp_received_at=now - timedelta(seconds=2))
    worker = worker_with(document)
    worker.defer_verify_interruption(document, WorkerError("myjio_not_ready", "Synthetic interruption"))
    saved = worker.jobs.find_one({"_id": document["_id"]})
    assert saved["state"] == "ready_verify_otp"
    assert saved["otp_ciphertext"] == "synthetic-otp"
    assert saved["verify_recovery_attempts"] == 1


def test_expiry_reported_immediately_after_input_is_not_a_missing_digit_error():
    from tests.test_jio_otp_hold_worker import otp_page
    from workers.jio_stb_worker import WorkerError
    expired = Element("hierarchy")
    SubElement(expired, "node", text="OTP has expired")
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(number_mode="phone")
    worker._ensure_myjio_foreground = Mock()
    worker._recover_myjio_network_screen = lambda root: root
    worker.device = SimpleNamespace(require_unlocked=Mock(), tap=Mock(), type_digits=Mock(),
        dump_ui=Mock(side_effect=[otp_page(destination="3210"), expired]))
    with pytest.raises(WorkerError) as error:
        worker.verify_otp("9000100022", "123456")
    assert error.value.code == "provider_otp_expired"


@pytest.mark.parametrize("state", ["awaiting_customer_otp", "awaiting_customer_resend"])
@pytest.mark.asyncio
async def test_gateway_customer_requested_resend_preserves_deadline_and_irreversible_flags(monkeypatch, state):
    from reseller_gateway import service
    from tests.test_jio_early_rejection_notice import Jobs, job
    now = datetime.now(timezone.utc).replace(microsecond=0)
    deadline = now + timedelta(minutes=4)
    jobs = Jobs(job(job_source="reseller_gateway", state=state, lease_until=None,
        customer_action_deadline_at=deadline, otp_expires_at=deadline,
        otp_accepted_at=now, customer_actions_closed_at=now, invalid_otp_entries_total=2,
        otp_input_clear_pending=False))
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    result = await service.request_external_otp_resend("ORD-SYNTHETIC", "resend-1")
    saved = jobs.collection.find_one()
    assert result["status"] == "queued"
    assert saved["customer_action_deadline_at"] == deadline
    assert saved["otp_accepted_at"] == now and saved["customer_actions_closed_at"] == now
    assert saved["invalid_otp_entries_total"] == 2
    assert saved["otp_expiry_requeues"] == 1
    assert "otp_ciphertext" not in saved
    await service.request_external_otp_resend("ORD-SYNTHETIC", "resend-1")
    assert jobs.collection.find_one()["otp_expiry_requeues"] == 1


@pytest.mark.asyncio
async def test_gateway_does_not_resend_after_customer_budget_ends(monkeypatch):
    from reseller_gateway import service
    from tests.test_jio_early_rejection_notice import Jobs, job
    jobs = Jobs(job(job_source="reseller_gateway", state="awaiting_customer_resend", lease_until=None,
        customer_action_deadline_at=datetime.now(timezone.utc) - timedelta(seconds=1)))
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    with pytest.raises(ValueError, match="customer_action_timeout"):
        await service.request_external_otp_resend("ORD-SYNTHETIC", "late-resend")
    assert jobs.collection.find_one()["state"] == "awaiting_customer_resend"


@pytest.mark.asyncio
async def test_gateway_resend_loses_to_concurrent_otp_receipt(monkeypatch):
    from reseller_gateway import service
    from tests.test_jio_early_rejection_notice import Jobs, job
    def received(raw):
        raw.update_one({}, {"$set": {"state": "ready_verify_otp", "otp_ciphertext": "new-code"}})
    jobs = Jobs(job(job_source="reseller_gateway", state="awaiting_customer_otp", lease_until=None),
                before_claim=received)
    monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
    with pytest.raises(ValueError, match="otp_resend_state_changed"):
        await service.request_external_otp_resend("ORD-SYNTHETIC", "race-resend")
    saved = jobs.collection.find_one()
    assert saved["state"] == "ready_verify_otp" and saved["otp_ciphertext"] == "new-code"
    assert "otp_expiry_requeues" not in saved


@pytest.mark.asyncio
async def test_main_bot_resend_clears_old_secret_without_reopening_cancel_refund(monkeypatch):
    from handlers import jio_automation as automation
    from tests.test_jio_early_rejection_notice import Jobs, job
    now = datetime.now(timezone.utc).replace(microsecond=0)
    jobs = Jobs(job(state="awaiting_customer_otp", lease_until=None, otp_input_clear_pending=False,
                    otp_accepted_at=now, customer_actions_closed_at=now,
                    customer_action_deadline_at=now + timedelta(minutes=3)))
    monkeypatch.setattr(automation, "jio_automation_jobs_col", lambda: jobs)
    query = SimpleNamespace(data="jio_resend:synthetic-rejection", from_user=SimpleNamespace(id=123),
                            answer=AsyncMock(), edit_message_text=AsyncMock())
    await automation.jio_resend_otp_callback(SimpleNamespace(callback_query=query),
                                            SimpleNamespace(user_data={}))
    saved = jobs.collection.find_one()
    assert saved["state"] == "ready_request_otp"
    assert "otp_ciphertext" not in saved
    assert saved["otp_accepted_at"] == now and saved["customer_actions_closed_at"] == now


@pytest.mark.asyncio
async def test_main_bot_cannot_resend_gateway_job_even_for_same_telegram_user(monkeypatch):
    from handlers import jio_automation as automation
    from tests.test_jio_early_rejection_notice import Jobs, job
    jobs = Jobs(job(state="awaiting_customer_resend", job_source="reseller_gateway", lease_until=None))
    monkeypatch.setattr(automation, "jio_automation_jobs_col", lambda: jobs)
    query = SimpleNamespace(data="jio_resend:synthetic-rejection", from_user=SimpleNamespace(id=123),
                            answer=AsyncMock(), edit_message_text=AsyncMock())
    await automation.jio_resend_otp_callback(SimpleNamespace(callback_query=query),
                                            SimpleNamespace(user_data={}))
    assert jobs.collection.find_one()["state"] == "awaiting_customer_resend"
    assert not jobs.writes


def test_gateway_exports_customer_requested_resend_hint_without_exposing_secrets():
    from reseller_gateway.service import _public_state
    value = {"order_id": "RO-SYNTHETIC", "state": "awaiting_customer_otp", "otp_request_confirmed": True,
             "customer_action_deadline_at": datetime.now(timezone.utc) + timedelta(minutes=2),
             "mobile_ciphertext": "never-public", "otp_ciphertext": "never-public"}
    assert _public_state(value)["can_request_fresh_otp"] is True
    assert _public_state({**value, "otp_expiry_requeues": 1})["can_request_fresh_otp"] is False
    assert _public_state({**value, "customer_action_deadline_at": datetime.now(timezone.utc) - timedelta(seconds=1)})["can_request_fresh_otp"] is False


def test_late_otp_page_confirmation_starts_remaining_budget_not_uncertain_request_timer():
    from tests.test_jio_otp_hold_worker import job, worker_with, otp_page
    from workers.jio_stb_worker import MYJIO_PACKAGE
    now = datetime.now(timezone.utc)
    document = job(state="awaiting_customer_otp", otp_request_confirmed=False, otp_postcheck_pending=True,
                   customer_input_remaining_seconds=240, otp_expires_at=now + timedelta(seconds=30))
    worker = worker_with(document)
    worker.device = SimpleNamespace(foreground_package=Mock(return_value=MYJIO_PACKAGE),
                                     dump_ui=Mock(return_value=otp_page()))
    worker.postcheck_waiting_otp_request()
    saved = worker.jobs.find_one()
    assert saved["otp_request_confirmed"] is True
    assert (saved["customer_action_deadline_at"] - saved["updated_at"]).total_seconds() == 240
    assert saved["otp_expires_at"] == saved["customer_action_deadline_at"]


def test_timely_buffered_correction_survives_slow_clear_at_customer_deadline():
    from tests.test_jio_queued_otp_correction_worker import rejected_job, correction
    from tests.test_jio_otp_hold_worker import worker_with
    now = datetime.now(timezone.utc)
    document = rejected_job(customer_action_deadline_at=now - timedelta(seconds=1),
                             otp_expires_at=now - timedelta(seconds=1))
    document.update(correction(document, otp_correction_received_at=now - timedelta(seconds=2)))
    worker = worker_with(document)
    worker.requeue_rejected_customer_otp(document)
    saved = worker.jobs.find_one()
    assert saved["state"] == "ready_verify_otp"
    assert saved["otp_ciphertext"] == "synthetic-correction-ciphertext"


def test_web_can_finish_timely_accepted_code_without_local_provider_ttl_guess(scenario):
    provider, session, _, make = scenario
    with make() as api:
        api.request_otp(NEW)
        api.clock = lambda: 2000  # local policy timer passed while device slot recovered
        api.verify_otp(NEW, "123456", customer_deadline_accepted=True)
    assert len(provider.posts) == 2
    assert session["pending"] is None


def test_legacy_confirmed_request_recovers_original_deadline_not_five_minute_cutoff():
    from tests.test_jio_otp_hold_worker import job, worker_with
    now = datetime.now(timezone.utc).replace(microsecond=0)
    started = now - timedelta(minutes=6)
    document = job(state="awaiting_customer_otp", otp_submit_started_at=started,
                   otp_expires_at=started + timedelta(minutes=5))
    worker = worker_with(document)
    worker._expire_unconfirmed_otp_requests(now)
    saved = worker.jobs.find_one()
    assert saved["state"] == "awaiting_customer_otp"
    assert saved["customer_action_deadline_at"] == started + timedelta(minutes=15)
    worker._expire_unconfirmed_otp_requests(now + timedelta(minutes=1))
    assert worker.jobs.find_one()["customer_action_deadline_at"] == started + timedelta(minutes=15)


def test_zero_customer_budget_never_sends_another_otp():
    worker = request_worker()
    worker.process_job(request_job(customer_input_remaining_seconds=0))
    assert worker.request_otp.call_count == 0
    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["state"] == "manual_review" and fields["failure_code"] == "customer_action_timeout"
