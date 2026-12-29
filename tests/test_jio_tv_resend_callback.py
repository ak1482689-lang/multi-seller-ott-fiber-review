"""Local synthetic customer callback: consent and queue revision share one CAS."""
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.test_jio_tv_resend_handoff import awaiting, history, api, NOW
from tests.test_jio_early_rejection_notice import Jobs
from workers.jio_tv_input_journal import TvActionScope
from workers.jio_tv_request_handoff import TvHandoffError


async def call(monkeypatch, document, *, race=None):
    from handlers import jio_automation
    jobs = Jobs(document)
    original = jobs.update_one
    async def update(query, patch):
        if race:
            jobs.collection.update_one({}, {"$set": race})
        return await original(query, patch)
    jobs.update_one = update
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    query = SimpleNamespace(data=f"jio_resend:{document['_id']}", from_user=SimpleNamespace(id=123),
        answer=AsyncMock(), edit_message_text=AsyncMock())
    await jio_automation.jio_resend_otp_callback(SimpleNamespace(callback_query=query),
        SimpleNamespace(user_data={}))
    return jobs, query


def document():
    from datetime import datetime, timezone
    journey, _ = awaiting()
    job = journey.db.jobs.find_one()
    job["order_id"] = "synthetic-resend-order"
    # Real callback time, synthetic future customer window; never a live service.
    current = datetime.now(timezone.utc)
    job["customer_action_deadline_at"] = current.replace(microsecond=current.microsecond // 1000 * 1000) + timedelta(minutes=2)
    return job


@pytest.mark.asyncio
async def test_tv_resend_records_explicit_consent_and_requeues_in_the_same_existing_cas(monkeypatch):
    original = document()
    jobs, _ = await call(monkeypatch, original)
    job = jobs.collection.find_one()
    assert job["state"] == "ready_request_otp" and job["otp_expiry_requeues"] == 1
    assert "tv_resend_authorization" in job
    marker = job["tv_resend_authorization"]
    assert marker["parent_request"] == original["tv_otp_request_ref"]
    assert marker["requested_at"] == job["updated_at"]
    assert marker["customer_action_deadline_at"] == original["customer_action_deadline_at"]
    assert len(jobs.writes) == 1 and len(jobs.writes[0][0]["$and"]) == 3
    assert set(jobs.writes[0][1]["$set"]) == {
        "state", "updated_at", "job_expires_at", "tv_resend_authorization"}


@pytest.mark.asyncio
@pytest.mark.parametrize("patch", [{"tv_otp_request_ref": None}, {"tv_resend_authorization": {}},
    {"myjio_verified_at": NOW}, {"tv_apps_checkpoint": {}},
    {"tv_otp_request_qualification_id": "wrong"}, {"user_id": 456}])
async def test_invalid_tv_consent_has_sanitized_hold_and_no_update(monkeypatch, patch):
    job = {**document(), **patch}
    jobs, query = await call(monkeypatch, job)
    assert jobs.writes == [] and jobs.collection.find_one()["state"] == "awaiting_customer_otp"
    assert query.answer.await_count == 1 and query.edit_message_text.await_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("race", [{"tv_otp_request_ref.schema": 1.0},
    {"customer_cancelled_at": NOW}, {"attempts.request_otp": 1.0}, {"tv_otp_outcome": {}}])
async def test_tv_callback_loses_exact_cas_if_parent_cancel_or_history_changes(monkeypatch, race):
    jobs, query = await call(monkeypatch, document(), race=race)
    assert jobs.collection.find_one()["state"] == "awaiting_customer_otp"
    assert "tv_resend_authorization" not in jobs.collection.find_one()
    assert query.edit_message_text.await_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["phone", "web"])
async def test_non_tv_callback_keeps_existing_query_and_update_without_consent(monkeypatch, backend):
    jobs, _ = await call(monkeypatch, {**document(), "number_backend": backend,
        "tv_otp_request_ref": None})
    job = jobs.collection.find_one()
    assert job["state"] == "ready_request_otp" and "tv_resend_authorization" not in job
    assert len(jobs.writes[0][0]["$and"]) == 2


@pytest.mark.asyncio
async def test_tv_gateway_customer_callback_remains_excluded(monkeypatch):
    jobs, _ = await call(monkeypatch, {**document(), "job_source": "reseller_gateway"})
    assert jobs.writes == []


_SUBMIT_EVIDENCE = ("otp_submit_started_at", "otp_verify_submit_started_at",
    "otp_verify_input_completed_at")


def runtime(journey, jobs):
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    journey.gate._jobs = jobs.collection
    journey.gate._clock = lambda: now
    jobs.collection.update_one({}, {"$set": {
        "lease_owner": "worker-A", "lease_until": now + timedelta(minutes=5)}})
    journey.db.leases.update_one({}, {"$set": {"lease_until": now + timedelta(minutes=5)}})
    scope = TvActionScope.from_job(jobs.collection.find_one())
    return scope, now


@pytest.mark.asyncio
@pytest.mark.parametrize("marker", _SUBMIT_EVIDENCE)
async def test_tv_callback_cannot_erase_unknown_submit_before_runtime_history_guard(monkeypatch, marker):
    journey, _ = awaiting()
    original = {**document(), marker: NOW}
    jobs, _ = await call(monkeypatch, original)
    assert jobs.collection.find_one()["state"] == "ready_request_otp"
    scope, now = runtime(journey, jobs)
    with pytest.raises(TvHandoffError):
        api().require_resend_authorization(journey.gate, scope, now=now)
    assert marker in jobs.collection.find_one()
    assert journey.db.intents.count_documents({"action": "resend_otp"}) == 0


@pytest.mark.asyncio
async def test_tv_callback_retained_submit_markers_allow_exact_proven_negative_history(monkeypatch):
    journey, parent = awaiting()
    _, marker = history(journey, parent)
    original = {**document(), **dict.fromkeys(_SUBMIT_EVIDENCE, NOW),
        "tv_otp_outcome": marker, "attempts": {"request_otp": 1, "verify_otp": 1}}
    jobs, _ = await call(monkeypatch, original)
    scope, now = runtime(journey, jobs)
    assert api().require_resend_authorization(journey.gate, scope, now=now) == parent
    assert all(name in jobs.collection.find_one() for name in _SUBMIT_EVIDENCE)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["adb", "web"])
async def test_legacy_callback_keeps_its_existing_submit_metadata_cleanup(monkeypatch, backend):
    jobs, _ = await call(monkeypatch, {**document(), "number_backend": backend,
        **dict.fromkeys(_SUBMIT_EVIDENCE, NOW)})
    assert jobs.collection.find_one()["state"] == "ready_request_otp"
    assert all(name not in jobs.collection.find_one() for name in _SUBMIT_EVIDENCE)
