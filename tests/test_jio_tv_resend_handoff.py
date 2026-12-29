"""Synthetic metadata-only Resend authority/history and same-job handoff."""
from copy import deepcopy
from datetime import timedelta
from importlib import import_module
import json

from pymongo.errors import AutoReconnect
from bson import BSON, Int64
import pytest

from tests.test_jio_tv_request_lineage import Journey, NOW, MOBILE
from workers.jio_tv_input_journal import TvActionScope
from workers.jio_tv_request_handoff import TvHandoffError


def api():
    return import_module("workers.jio_tv_resend_handoff")


def awaiting(*, cycle=0, kind="activation"):
    journey = Journey(cycle=cycle, kind=kind)
    parent = journey.reference(journey.initial, "generate_otp")
    evidence = journey.gate.otp_request_evidence(journey.initial)
    journey.now = NOW + timedelta(seconds=2)
    journey.db.jobs.update_one({}, {"$set": {"state": "awaiting_customer_otp",
        "user_id": 123, "otp_generation": 3, "otp_request_confirmed": True,
        "tv_otp_request_ref": parent.to_metadata(), "tv_otp_request_intent_id": parent.intent_id,
        "tv_otp_requested_at": evidence.observed_at, "tv_otp_request_recorded_at": evidence.recorded_at,
        "tv_otp_request_qualification_id": "qualification-A", "attempts": {"request_otp": 1},
        "customer_action_deadline_at": NOW + timedelta(seconds=120), "audit": []},
        "$unset": {"lease_owner": "", "lease_until": ""}})
    return journey, parent


def queued(**options):
    journey, parent = awaiting(**options)
    job = journey.db.jobs.find_one()
    marker = {"schema": 1, "parent_request": parent.to_metadata(), "otp_generation": 3,
        "otp_expiry_requeues": 1, "requested_at": journey.now,
        "customer_action_deadline_at": NOW + timedelta(seconds=120)}
    journey.db.jobs.update_one({}, {"$set": {"state": "ready_request_otp",
        "lease_owner": "worker-A", "lease_until": NOW + timedelta(minutes=5),
        "otp_expiry_requeues": 1, "tv_resend_authorization": marker},
        "$unset": {"otp_request_confirmed": ""}})
    return journey, parent, journey.scope()


def accepted(**options):
    journey, parent, scope = queued(**options)
    journey.now += timedelta(seconds=1)
    journey.gate.perform(scope, "resend_otp", lambda: True, parent_request=parent)
    journey.gate.confirm_otp_request(scope, action="resend_otp", observed_at=journey.now,
        before_confirm=lambda: True)
    return journey, parent, scope


def commit(journey):
    return api().TvResendCommitter(journey.gate, guard=lambda: True, clock=lambda: journey.now)


def test_authorization_plans_only_exact_metadata_on_released_job():
    journey, parent = awaiting()
    job = journey.db.jobs.find_one()
    plan = api().plan_resend_authorization(job, user_id=123, now=journey.now)
    assert plan.update == {"$set": {"tv_resend_authorization": {"schema": 1,
        "parent_request": parent.to_metadata(), "otp_generation": 3, "otp_expiry_requeues": 1,
        "requested_at": NOW + timedelta(seconds=2),
        "customer_action_deadline_at": NOW + timedelta(seconds=120)}}}
    assert journey.db.jobs.find_one(plan.query) == job
    assert "lease_owner" not in job and journey.db.jobs.find_one() == job
    assert MOBILE not in repr(plan)


@pytest.mark.parametrize("patch", [{"user_id": 456}, {"user_id": True},
    {"number_backend": "phone"}, {"otp_generation": True}, {"otp_generation": 4},
    {"otp_expiry_requeues": True}, {"otp_expiry_requeues": 1},
    {"state": "ready_verify_otp"}, {"customer_cancelled_at": NOW},
    {"customer_cancel_refund_pending": True}, {"myjio_verified_at": NOW},
    {"tv_apps_checkpoint": {}}, {"tv_activation_step_at": NOW},
    {"customer_action_deadline_at": NOW}, {"tv_resend_authorization": None},
    {"tv_otp_request_ref": None}, {"tv_otp_request_ref": {}},
    {"tv_otp_request_qualification_id": "other"}, {"tv_qualification_id": None},
    {"tv_otp_requested_at": NOW + timedelta(seconds=1)}, {"otp_request_confirmed": False}])
def test_authorization_refuses_changed_missing_positive_or_duplicate_facts(patch):
    journey, _ = awaiting()
    journey.db.jobs.update_one({}, {"$set": patch})
    before = journey.db.jobs.find_one()
    with pytest.raises(TvHandoffError):
        api().plan_resend_authorization(before, user_id=123, now=journey.now)
    assert journey.db.jobs.find_one() == before


def test_absent_legacy_reference_normalizes_but_present_invalid_never_falls_back():
    journey, parent = awaiting()
    journey.db.jobs.update_one({}, {"$unset": {"tv_otp_request_ref": ""}})
    plan = api().plan_resend_authorization(journey.db.jobs.find_one(), user_id=123, now=journey.now)
    assert plan.update["$set"]["tv_resend_authorization"]["parent_request"] == parent.to_metadata()


def test_stored_bson_long_telegram_principal_matches_python_callback_identity_without_loosening_protocol_ints():
    journey, _ = awaiting()
    principal = BSON(BSON.encode({"user_id": 9000100010})).decode()["user_id"]
    assert type(principal) is Int64
    job = {**journey.db.jobs.find_one(), "user_id": principal}
    plan = api().plan_resend_authorization(job, user_id=9000100010, now=journey.now)
    assert plan.query["user_id"]["$type"] == "long"
    assert plan.query["otp_generation"]["$type"] == "int"


@pytest.mark.parametrize("field,value", [("tv_otp_request_ref.schema", 1.0),
    ("attempts.request_otp", 1.0), ("tv_otp_requested_at", NOW),
    ("otp_expiry_requeues", [0]), ("customer_actions_closed_at", NOW),
    ("tv_otp_outcome", {}), ("mobile_ciphertext", "synthetic-other-cipher")])
def test_authorization_cas_binds_typed_leaves_and_retained_history(field, value):
    journey, _ = awaiting()
    plan = api().plan_resend_authorization(journey.db.jobs.find_one(), user_id=123, now=journey.now)
    journey.db.jobs.update_one({}, {"$set": {field: value}})
    assert journey.db.jobs.find_one(plan.query) is None


def test_runtime_authorization_is_read_only_and_requires_explicit_customer_marker():
    journey, parent, scope = queued()
    before = journey.snapshot()
    assert api().require_resend_authorization(journey.gate, scope, now=journey.now) == parent
    assert journey.snapshot() == before
    journey.db.jobs.update_one({}, {"$unset": {"tv_resend_authorization": ""}})
    with pytest.raises(TvHandoffError):
        api().require_resend_authorization(journey.gate, scope, now=journey.now)


@pytest.mark.parametrize("field,value", [("tv_resend_authorization.schema", True),
    ("tv_resend_authorization.extra", True), ("tv_resend_authorization.parent_request.schema", 1.0),
    ("tv_resend_authorization.otp_generation", 4), ("tv_resend_authorization.otp_expiry_requeues", 0),
    ("tv_resend_authorization.requested_at", NOW + timedelta(seconds=10)),
    ("customer_action_deadline_at", NOW + timedelta(seconds=121)),
    ("otp_request_confirmed", True), ("customer_cancelled_at", NOW),
    ("tv_otp_request_intent_id", "f" * 64), ("tv_qualification_id", "other"),
    ("tv_otp_request_recorded_at", NOW + timedelta(seconds=1)), ("myjio_verified_at", NOW)])
def test_runtime_marker_parent_deadline_and_owned_scope_are_exact(field, value):
    journey, _, scope = queued()
    journey.db.jobs.update_one({}, {"$set": {field: value}})
    with pytest.raises(TvHandoffError):
        api().require_resend_authorization(journey.gate, scope, now=journey.now)


def history(journey, parent, *, count=1):
    rows = []
    for index in range(count):
        observed = NOW + timedelta(milliseconds=100 + 200 * index)
        row = {"_id": f"{index + 10:064x}", "schema": 1, "scope_schema": 2,
            "action": "submit_otp", "state": "transport_acked", "job_id": "synthetic-lineage-job",
            "cycle_number": 0, "otp_generation": 3, "otp_expiry_requeues": 0,
            "device_id": "device-A", "qualification_id": "qualification-A",
            "parent_request": parent.to_metadata(), "provider_outcome": "otp_rejected",
            "provider_observed_at": observed, "provider_recorded_at": observed + timedelta(milliseconds=50)}
        journey.db.intents.insert_one(row)
        rows.append(row)
    last = rows[-1]
    marker = {"schema": 1, "intent_id": last["_id"], "outcome": "otp_rejected",
        "provider_observed_at": last["provider_observed_at"],
        "provider_recorded_at": last["provider_recorded_at"], "request_intent_id": parent.intent_id,
        "qualification_id": "qualification-A", "device_id": "device-A",
        "queue_state": "awaiting_customer_otp", "committed_at": NOW + timedelta(seconds=1.8)}
    journey.db.jobs.update_one({}, {"$set": {"tv_otp_outcome": marker, "attempts.verify_otp": count}})
    return rows, marker


@pytest.mark.parametrize("count", [1, 6])
def test_runtime_accepts_only_explicit_negative_bounded_history_with_retained_latest_marker(count):
    journey, parent, scope = queued()
    history(journey, parent, count=count)
    before = journey.snapshot()
    assert api().require_resend_authorization(journey.gate, scope, now=journey.now) == parent
    assert journey.snapshot() == before


@pytest.mark.parametrize("field,value", [("schema", True), ("scope_schema", 1),
    ("state", "intent"), ("provider_outcome", "number_verified"),
    ("provider_outcome", None), ("parent_request", None), ("otp_expiry_requeues", 1),
    ("qualification_id", "other"), ("device_id", "other"),
    ("provider_recorded_at", NOW + timedelta(seconds=3)),
    ("provider_observed_at", NOW - timedelta(seconds=1)), ("otp_generation", 3.0)])
def test_runtime_holds_unknown_positive_malformed_or_future_submit_history(field, value):
    journey, parent, scope = queued()
    rows, _ = history(journey, parent)
    journey.db.intents.update_one({"_id": rows[0]["_id"]}, {"$set": {field: value}})
    with pytest.raises(TvHandoffError):
        api().require_resend_authorization(journey.gate, scope, now=journey.now)


@pytest.mark.parametrize("change", ["overflow", "missing-marker", "marker-only", "attempt-only", "ambiguous"])
def test_history_uncertainty_cannot_be_hidden_by_counter_or_retained_metadata(change):
    journey, parent, scope = queued()
    rows, _ = history(journey, parent, count=7 if change == "overflow" else 2)
    if change == "missing-marker":
        journey.db.jobs.update_one({}, {"$unset": {"tv_otp_outcome": ""}})
    elif change in {"marker-only", "attempt-only"}:
        journey.db.intents.delete_many({"action": "submit_otp"})
        if change == "attempt-only":
            journey.db.jobs.update_one({}, {"$unset": {"tv_otp_outcome": ""}})
    elif change == "ambiguous":
        journey.db.intents.update_one({"_id": rows[0]["_id"]}, {"$set": {
            "provider_observed_at": rows[1]["provider_observed_at"],
            "provider_recorded_at": rows[1]["provider_recorded_at"]}})
    with pytest.raises(TvHandoffError):
        api().require_resend_authorization(journey.gate, scope, now=journey.now)


def test_history_query_is_exact_bounded_metadata_only_and_errors_hold(monkeypatch):
    journey, parent, scope = queued()
    calls = []
    original = journey.gate._intents.find
    def find(query, projection, **kwargs):
        calls.append((query, projection, kwargs))
        return original(query, projection, **kwargs)
    monkeypatch.setattr(journey.gate._intents, "find", find)
    api().require_resend_submit_history(journey.gate, scope, parent_request=parent,
        outcome_marker=None, requested_at=journey.now)
    query, projection, options = next(call for call in calls if call[0].get("action") == "submit_otp")
    assert query == {"job_id": "synthetic-lineage-job", "cycle_number": 0,
        "otp_generation": 3, "action": "submit_otp"}
    assert options == {"max_time_ms": 2000}
    assert not {"otp_ciphertext", "mobile_ciphertext"} & set(projection)
    def fail(*args, **kwargs):
        raise AutoReconnect("synthetic-private-history")
    monkeypatch.setattr(journey.gate._intents, "find", fail)
    with pytest.raises(TvHandoffError) as raised:
        api().require_resend_submit_history(journey.gate, scope, parent_request=parent,
            outcome_marker=None, requested_at=journey.now)
    assert "synthetic-private" not in str(raised.value)


@pytest.mark.parametrize("change", ["deadline", "consent", "confirmed-integer"])
def test_runtime_finishes_history_reads_with_fresh_deadline_and_exact_typed_authority(monkeypatch, change):
    journey, _, scope = queued()
    if change == "confirmed-integer":
        journey.db.jobs.update_one({}, {"$set": {"otp_request_confirmed": 0}})
    original = journey.gate._intents.find
    def delayed(query, *args, **kwargs):
        result = original(query, *args, **kwargs)
        if query.get("action") == "submit_otp":
            if change == "deadline":
                journey.now = NOW + timedelta(seconds=121)
            elif change == "consent":
                journey.db.jobs.update_one({}, {"$set": {"tv_resend_authorization.schema": 1.0}})
        return result
    monkeypatch.setattr(journey.gate._intents, "find", delayed)
    with pytest.raises(TvHandoffError):
        api().require_resend_authorization(journey.gate, scope, now=NOW + timedelta(seconds=2))


def test_committer_needs_original_consent_even_with_accepted_journal_evidence():
    journey, _, scope = accepted()
    journey.db.jobs.update_one({}, {"$unset": {"tv_resend_authorization": ""}})
    before = journey.snapshot()
    with pytest.raises(TvHandoffError):
        commit(journey).commit(scope)
    assert journey.snapshot() == before


def test_committer_without_provider_acceptance_leaves_the_existing_job_unchanged():
    journey, _, scope = queued()
    before = journey.snapshot()
    with pytest.raises(TvHandoffError):
        commit(journey).commit(scope)
    assert journey.snapshot() == before


def test_retained_negative_history_and_original_closure_survive_committed_resend():
    journey, parent, scope = queued()
    _, marker = history(journey, parent)
    journey.db.jobs.update_one({}, {"$set": {"customer_actions_closed_at": NOW,
        "customer_actions_closed_reason": "otp_accepted"}})
    journey.now += timedelta(seconds=1)
    journey.gate.perform(scope, "resend_otp", lambda: True, parent_request=parent)
    journey.gate.confirm_otp_request(scope, action="resend_otp", observed_at=journey.now,
        before_confirm=lambda: True)
    assert commit(journey).commit(scope).state == "applied"
    saved = journey.db.jobs.find_one()
    assert saved["tv_otp_outcome"] == marker and saved["customer_actions_closed_at"] == NOW
    assert saved["attempts"] == {"request_otp": 2, "verify_otp": 1}


def test_committer_preserves_original_deadline_closure_outcome_and_records_new_typed_reference():
    journey, parent, scope = accepted()
    journey.db.jobs.update_one({}, {"$set": {"customer_actions_closed_at": NOW,
        "customer_actions_closed_reason": "otp_accepted", "otp_ciphertext": "synthetic-old-secret"}})
    assert commit(journey).commit(scope).state == "applied"
    job = journey.db.jobs.find_one()
    assert job["state"] == "awaiting_customer_otp" and job["otp_generation"] == 4
    assert job["attempts"] == {"request_otp": 2} and job["otp_expiry_requeues"] == 1
    assert job["customer_action_deadline_at"] == job["otp_expires_at"] == NOW + timedelta(seconds=120)
    assert job["customer_actions_closed_at"] == NOW
    assert job["tv_otp_request_ref"] == {"schema": 1,
        "intent_id": journey.gate._action(scope, "resend_otp"), "action": "resend_otp",
        "otp_generation": 3, "otp_expiry_requeues": 1}
    assert job["tv_otp_requested_at"] == NOW + timedelta(seconds=3)
    assert "lease_owner" not in job and "otp_ciphertext" not in job
    assert commit(journey).commit(scope).state == "already_applied"
    assert journey.db.jobs.find_one() == job and len(job["audit"]) == 1
    assert MOBILE not in repr(commit(journey).commit(scope))


def test_proven_late_acceptance_commits_review_without_restarting_window():
    journey, _, scope = accepted()
    journey.now = NOW + timedelta(seconds=121)
    assert commit(journey).commit(scope).state == "applied"
    job = journey.db.jobs.find_one()
    assert job["state"] == "manual_review" and job["otp_idle_cleanup_pending"] is True
    assert job["customer_action_deadline_at"] == NOW + timedelta(seconds=120)
    assert "otp_expires_at" not in job


def test_lost_ack_holds_then_factual_recovery_has_no_second_increment(monkeypatch):
    journey, _, scope = accepted()
    current = commit(journey)
    write = current._jobs.find_one_and_update
    def lost(*args, **kwargs):
        write(*args, **kwargs)
        raise AutoReconnect("synthetic-private-write")
    monkeypatch.setattr(current._jobs, "find_one_and_update", lost)
    with pytest.raises(TvHandoffError, match="^tv_handoff_write_uncertain$"):
        current.commit(scope)
    before = journey.db.jobs.find_one()
    assert commit(journey).commit(scope).state == "already_applied"
    assert journey.db.jobs.find_one() == before


@pytest.mark.parametrize("field,value", [("tv_resend_authorization.schema", 1.0),
    ("attempts.request_otp", 1.0), ("tv_otp_outcome", {}), ("customer_cancelled_at", NOW),
    ("tv_otp_request_ref.schema", 1.0), ("customer_action_deadline_at", NOW + timedelta(seconds=121))])
def test_final_commit_cas_does_not_overwrite_changed_consent_history_or_attempts(monkeypatch, field, value):
    journey, _, scope = accepted()
    current = commit(journey)
    write = current._jobs.find_one_and_update
    def race(*args, **kwargs):
        journey.db.jobs.update_one({}, {"$set": {field: value}})
        return write(*args, **kwargs)
    monkeypatch.setattr(current._jobs, "find_one_and_update", race)
    with pytest.raises(TvHandoffError):
        current.commit(scope)
    assert journey.db.jobs.find_one()["otp_generation"] == 3


@pytest.mark.parametrize("field,value", [("tv_otp_request_ref.schema", 1.0),
    ("tv_otp_requested_at", NOW), ("tv_otp_request_qualification_id", "other"),
    ("tv_resend_authorization.requested_at", NOW - timedelta(seconds=2)),
    ("tv_resend_authorization.parent_request.intent_id", "b" * 64)])
def test_already_applied_receipt_requires_original_reference_evidence_and_consent(field, value):
    journey, _, scope = accepted()
    commit(journey).commit(scope)
    journey.db.jobs.update_one({}, {"$set": {field: value}})
    with pytest.raises(TvHandoffError):
        commit(journey).commit(scope)


def test_already_applied_cannot_adopt_changed_original_provider_device_metadata():
    journey, _, scope = accepted()
    commit(journey).commit(scope)
    journey.db.intents.update_many({}, {"$set": {"device_id": "other-device"}})
    with pytest.raises(TvHandoffError):
        commit(journey).commit(scope)


@pytest.mark.parametrize("absent", [(), ("cycle_number",), ("job_kind",),
    ("cycle_number", "job_kind")])
@pytest.mark.parametrize("lost_ack", [False, True])
def test_optional_null_or_absent_coordinates_return_receipt_and_recover_lost_ack(
        monkeypatch, absent, lost_ack):
    journey, _, scope = accepted(cycle=None, kind=None)
    if absent:
        journey.db.jobs.update_one({}, {"$unset": dict.fromkeys(absent, "")})
    current = commit(journey)
    if lost_ack:
        write = current._jobs.find_one_and_update
        def lost(*args, **kwargs):
            write(*args, **kwargs)
            raise AutoReconnect("synthetic-lost-optional-coordinate-ack")
        monkeypatch.setattr(current._jobs, "find_one_and_update", lost)
        with pytest.raises(TvHandoffError, match="^tv_handoff_write_uncertain$"):
            current.commit(scope)
    else:
        assert current.commit(scope).state == "applied"
    before = journey.db.jobs.find_one()
    assert before["otp_generation"] == 4 and before["attempts"]["request_otp"] == 2
    assert all(name not in before for name in absent)
    assert commit(journey).commit(scope).state == "already_applied"
    assert journey.db.jobs.find_one() == before
