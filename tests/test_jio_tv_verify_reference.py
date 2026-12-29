"""Pinned challenge composition on existing synthetic devices, not live Resend."""
from datetime import timedelta

import pytest

from tests.test_jio_tv_input_journal import db, scope, NOW
from tests.test_jio_tv_request_flow import env as request_env
from tests.test_jio_tv_verify_flow import env, make
from tests.test_jio_tv_challenge_pin import accepted as consumer_accepted, consumer, prepare_stage, run as run_consumer
from workers.jio_tv_input_journal import TvActionScope, TvJournalError
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_verify_flow import TvVerifyFlowError


def accepted(env, *, resend=False, saved=True):
    """Seed real journal facts only; this does NOT implement a Resend controller."""
    database, device, journal, current, original = env
    reference = journal.request_reference(original)
    if resend:
        database.jobs.update_one({}, {"$set": {"state": "ready_request_otp",
            "otp_expiry_requeues": 1, "otp_request_confirmed": False}})
        request = scope(database)
        journal.perform(request, "resend_otp", lambda: True, parent_request=reference)
        observed = NOW + timedelta(seconds=device.now - 100)
        journal.confirm_otp_request(request, action="resend_otp", observed_at=observed,
            before_confirm=lambda: journal.require_owned(request))
        reference = journal.request_reference(request, action="resend_otp")
        evidence = journal.request_evidence_for(request, reference=reference)
        device.now += 1
        database.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
            "otp_generation": reference.otp_generation + 1, "otp_request_confirmed": True,
            "tv_otp_request_intent_id": reference.intent_id,
            "tv_otp_request_qualification_id": evidence._qualification_id,
            "tv_otp_requested_at": evidence.observed_at,
            "tv_otp_request_recorded_at": evidence.recorded_at,
            "otp_received_at": NOW + timedelta(seconds=device.now - 100)}})
        current = scope(database)
    if saved:
        database.jobs.update_one({}, {"$set": {"tv_otp_request_ref": reference.to_metadata()}})
    return (database, device, journal, current, original), reference


@pytest.mark.parametrize("resend,saved,explicit", [
    (False, True, False), (True, True, False), (True, False, True)])
def test_pin_composes_generate_or_resend_through_existing_profile_and_apps(env, resend, saved, explicit):
    current_env, reference = accepted(env, resend=resend, saved=saved)
    database, device, _, current, _ = current_env
    kwargs = {"request_ref": reference} if explicit else {}
    assert make(current_env).run(current, after=device.now, **kwargs).state == "applied"
    assert database.jobs.find_one()["state"] == "ready_stb"
    assert database.intents.find_one({"action": "submit_otp"})["parent_request"] == reference.to_metadata()
    assert device.keys == ["DOWN", "OK", "OK", "BACK", "BACK"]
    assert database.intents.count_documents({"action": "resend_otp"}) == int(resend)


@pytest.mark.parametrize("bad", [None, {}, {"schema": True},
    "synthetic-private-invalid-ref", ["not-a-reference"]])
def test_present_invalid_saved_reference_never_falls_back_to_generate(env, bad):
    database, device, _, current, _ = env
    database.jobs.update_one({}, {"$set": {"tv_otp_request_ref": bad}})
    with pytest.raises(TvVerifyFlowError) as error:
        make(env).run(current, after=device.now)
    assert "synthetic-private" not in str(error.value)
    assert device.phone_device.executions == 0 and device.keys == []
    assert database.intents.count_documents({"action": "submit_otp"}) == 0


def test_explicit_run_pin_must_match_present_saved_reference(env):
    current_env, reference = accepted(env, resend=True)
    database, device, _, current, original = current_env
    wrong = current_env[2].request_reference(original)
    with pytest.raises(TvVerifyFlowError):
        make(current_env).run(current, after=device.now, request_ref=wrong)
    assert reference != wrong and device.keys == [] and device.phone_device.executions == 0


@pytest.mark.parametrize("field,value", [
    ("tv_otp_request_ref", None), ("tv_otp_request_intent_id", "different-request"),
    ("tv_otp_requested_at", NOW), ("tv_otp_request_qualification_id", "different-qualification")])
def test_pinned_challenge_revocation_during_upload_stops_before_any_batch(env, field, value):
    current_env, reference = accepted(env, resend=True)
    database, device, _, current, _ = current_env
    device.phone_device.after_push = lambda: database.jobs.update_one({}, {"$set": {field: value}})
    with pytest.raises(TvVerifyFlowError):
        make(current_env).run(current, after=device.now, request_ref=reference)
    assert device.phone_device.executions == 0 and device.keys == []
    assert database.intents.count_documents({"action": "submit_otp"}) == 0


@pytest.mark.parametrize("resend", [False, True])
def test_explicit_journal_pin_matches_original_accepted_markers_without_writes(env, resend):
    current_env, reference = accepted(env, resend=resend)
    database, _, journal, current, _ = current_env
    before = database.jobs.find_one(), list(database.intents.find())
    receipt = journal.require_otp_challenge(current, request_ref=reference)
    assert receipt._intent_id == reference.intent_id and receipt.state == "otp_sent"
    assert (database.jobs.find_one(), list(database.intents.find())) == before


@pytest.mark.parametrize("field,value", [
    ("tv_otp_request_ref", None), ("tv_otp_request_intent_id", "different-request"),
    ("tv_otp_request_recorded_at", NOW), ("tv_otp_request_qualification_id", "different-qualification")])
def test_journal_pin_rejects_changed_current_markers(env, field, value):
    current_env, reference = accepted(env)
    database, _, journal, current, _ = current_env
    database.jobs.update_one({}, {"$set": {field: value}})
    with pytest.raises(TvJournalError):
        journal.require_otp_challenge(current, request_ref=reference)


@pytest.mark.parametrize("outcome", ["otp_rejected", "otp_expired", "success"])
def test_saved_submit_parent_recovers_without_mutable_current_pin_or_new_input(env, outcome, monkeypatch):
    current_env, reference = accepted(env, resend=True)
    database, device, _, current, _ = current_env
    device.result = outcome
    result = make(current_env).run(current, after=device.now, request_ref=reference)
    assert result.state == ("applied" if outcome == "success" else outcome)
    database.jobs.update_one({}, {"$set": {"tv_otp_request_ref": None,
        "tv_otp_request_intent_id": "changed-after-completion", "customer_cancelled_at": NOW},
        "$unset": {"lease_owner": "", "tv_otp_request_qualification_id": ""}})
    before = database.jobs.find_one(), list(database.intents.find())
    counts = device.phone_device.executions, len(device.keys), len(device.reads)
    monkeypatch.setattr(device, "observe", lambda **kwargs: pytest.fail("factual recovery observed"))
    repeated = make(current_env).run(current, after=device.now)
    assert repeated.state == ("already_applied" if outcome == "success" else outcome)
    assert (device.phone_device.executions, len(device.keys), len(device.reads)) == counts
    assert (database.jobs.find_one(), list(database.intents.find())) == before


@pytest.mark.parametrize("kind", ["keypad", "entry", "verify", "apps"])
def test_saved_resend_does_not_admit_an_omitted_pin_standalone_caller(db, kind):
    device, reference = consumer_accepted(db)
    prepare_stage(kind, device, db, reference)
    before = list(db.intents.find())
    with pytest.raises(RuntimeError):
        run_consumer(kind, consumer(kind, device, db), device)
    assert device.phone_device.executions == 0 and device.keys == [] and device.navigation_calls == []
    assert list(db.intents.find()) == before


@pytest.mark.parametrize("change", ["null", "other-ref", "float-leaf", "array-leaf", "removed", "inserted"])
def test_apps_promotion_binds_optional_typed_reference_through_final_cas(env, monkeypatch, change):
    current_env, reference = accepted(env, resend=True, saved=change != "inserted")
    database, device, _, current, _ = current_env
    original = type(database.jobs).find_one_and_update
    def changed(collection, query, update, *args, **kwargs):
        if collection.name == "jobs" and update.get("$set", {}).get("state") == "ready_stb":
            if change == "removed":
                collection.update_one({}, {"$unset": {"tv_otp_request_ref": ""}})
            else:
                field, value = {
                    "null": ("tv_otp_request_ref", None),
                    "other-ref": ("tv_otp_request_ref.intent_id", "f" * 64),
                    "float-leaf": ("tv_otp_request_ref.schema", 1.0),
                    "array-leaf": ("tv_otp_request_ref.schema", [1]),
                    "inserted": ("tv_otp_request_ref", reference.to_metadata()),
                }[change]
                collection.update_one({}, {"$set": {field: value}})
        return original(collection, query, update, *args, **kwargs)
    monkeypatch.setattr(type(database.jobs), "find_one_and_update", changed)
    with pytest.raises(TvVerifyFlowError):
        make(current_env).run(current, after=device.now, request_ref=reference)
    job = database.jobs.find_one()
    assert job["state"] == "ready_verify_otp" and "tv_apps_checkpoint" not in job
    assert database.intents.find_one({"action": "return_apps"})["state"] == "transport_acked"
