"""Synthetic accepted-request lineage; no provider/navigation/job handoff proof."""
from datetime import datetime, timedelta, timezone
from importlib import import_module
import json

import mongomock
from bson import ObjectId
from pymongo.errors import AutoReconnect
import pytest

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError


NOW = datetime(2026, 11, 4, 2, tzinfo=timezone.utc)
MOBILE = "synthetic-encrypted-lineage-mobile"
OTP = "synthetic-encrypted-lineage-otp"


def refs():
    return import_module("workers.jio_tv_request_reference")


class Journey:
    """Explicit in-memory state changes model an unimplemented future handoff."""

    def __init__(self, *, tz_aware=True, job_id="synthetic-lineage-job", cycle=0, kind="activation"):
        self.db = mongomock.MongoClient(tz_aware=tz_aware).db
        self.db.jobs.insert_one({"_id": job_id, "state": "ready_request_otp",
            "number_backend": "tv", "lease_owner": "worker-A", "assigned_device_id": "device-A",
            "device_fencing_token": 7, "lease_until": NOW + timedelta(minutes=5),
            "otp_generation": 2, "mobile_ciphertext": MOBILE, "cycle_number": cycle,
            "job_kind": kind, "tv_qualification_id": "qualification-A"})
        self.db.leases.insert_one({"_id": "device-A", "owner": "worker-A", "fencing_token": 7,
            "lease_until": NOW + timedelta(minutes=5)})
        self.now = NOW
        self.gate = TvInputJournal(self.db.jobs, self.db.leases, self.db.intents,
            clock=lambda: self.now)
        self.initial = self.scope()
        self.gate.perform(self.initial, "generate_otp", lambda: True)
        self.gate.confirm_otp_request(self.initial, observed_at=NOW - timedelta(seconds=1),
            before_confirm=lambda: True)

    def scope(self):
        return TvActionScope.from_job(self.db.jobs.find_one())

    def reference(self, scope, action):
        values = dict(scope._bindings)
        return refs().TvOtpRequestRef(1, self.gate._action(scope, action), action,
            values["otp_generation"], values["otp_expiry_requeues"])

    def queue_resend(self):
        self.now = NOW + timedelta(seconds=2)
        self.db.jobs.update_one({}, {"$set": {"state": "ready_request_otp",
            "otp_generation": 3, "otp_expiry_requeues": 1, "otp_request_confirmed": False}})
        return self.scope()

    def resend(self):
        parent = self.reference(self.initial, "generate_otp")
        scope = self.queue_resend()
        self.gate.perform(scope, "resend_otp", lambda: True, parent_request=parent)
        self.gate.confirm_otp_request(scope, action="resend_otp",
            observed_at=self.now - timedelta(seconds=1), before_confirm=lambda: True)
        return scope, self.reference(scope, "resend_otp")

    def submitted(self, outcome="otp_rejected"):
        _, parent = self.resend()
        self.now = NOW + timedelta(seconds=4)
        self.db.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
            "otp_generation": 4, "otp_ciphertext": OTP, "otp_request_confirmed": True}})
        scope = self.scope()
        self.gate.perform(scope, "submit_otp", lambda: True, parent_request=parent)
        self.gate.confirm_otp_submit(scope, outcome=outcome,
            observed_at=self.now - timedelta(seconds=1), before_confirm=lambda: True)
        return scope, parent

    def snapshot(self):
        return [list(self.db[name].find()) for name in ("jobs", "leases", "intents")]


def test_generate_reference_preserves_old_id_and_original_coordinates():
    journey = Journey()
    reference = journey.gate.request_reference(journey.initial)
    assert reference == journey.reference(journey.initial, "generate_otp")
    assert reference.to_metadata() == {"schema": 1,
        "intent_id": journey.gate._action(journey.initial, "generate_otp"),
        "action": "generate_otp", "otp_generation": 2, "otp_expiry_requeues": 0}
    assert journey.gate.otp_request_evidence(journey.initial)._intent_id == reference.intent_id


def test_existing_generate_resend_submit_ids_are_golden_and_execution_independent():
    journey = Journey()
    assert journey.gate._action(journey.initial, "generate_otp") == (
        "048d77b5307984d452f9531bab106e8c32b7946f3b08b8a6b5fe58af9acc165c")
    changed = TvActionScope.from_job({**journey.db.jobs.find_one(), "lease_owner": "worker-B",
        "assigned_device_id": "device-B", "device_fencing_token": 8,
        "tv_qualification_id": "qualification-B", "otp_expiry_requeues": 0})
    assert journey.gate._action(changed, "generate_otp") == journey.gate._action(journey.initial, "generate_otp")
    scope = journey.queue_resend()
    assert journey.gate._action(scope, "resend_otp") == (
        "15ad9a16ac4f7385cc6b6c5284df41c75c6f321ecde03105a77629274b4fbc33")
    journey.db.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
        "otp_generation": 4, "otp_ciphertext": OTP, "otp_request_confirmed": True}})
    assert journey.gate._action(journey.scope(), "submit_otp") == (
        "158eaa39adf7410c01dd591f63f5f6a4fe69491beb842df5209767cdfef1b571")


@pytest.mark.parametrize("patch", [{"otp_generation": 2}, {"otp_generation": 4},
    {"otp_expiry_requeues": 0}, {"otp_expiry_requeues": 2}])
def test_parent_relation_cannot_authorize_another_resend_revision(patch):
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    journey.queue_resend()
    journey.db.jobs.update_one({}, {"$set": patch})
    calls = []
    with pytest.raises(TvJournalError):
        journey.gate.perform(journey.scope(), "resend_otp", lambda: calls.append("input"),
            parent_request=parent)
    assert calls == [] and journey.db.intents.count_documents({"action": "resend_otp"}) == 0


def test_parent_argument_is_not_allowed_for_generate():
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    with pytest.raises(TvJournalError):
        journey.gate.perform(journey.initial, "generate_otp", lambda: True, parent_request=parent)
    assert "parent_request" not in journey.db.intents.find_one({"action": "generate_otp"})


def test_parent_is_saved_before_resend_callback_and_cannot_be_attached_at_confirmation():
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    scope = journey.queue_resend()
    observed = []
    def execute():
        row = journey.db.intents.find_one({"action": "resend_otp"})
        observed.append(row["parent_request"])
        assert row["state"] == "intent" and "provider_outcome" not in row
    journey.gate.perform(scope, "resend_otp", execute, parent_request=parent)
    assert observed == [parent.to_metadata()]
    journey.gate.confirm_otp_request(scope, action="resend_otp", observed_at=journey.now,
        before_confirm=lambda: True)
    assert journey.db.intents.find_one({"action": "resend_otp"})["parent_request"] == parent.to_metadata()
    assert journey.gate.otp_request_receipt(scope, action="resend_otp").state == "otp_sent"
    assert journey.gate.request_reference(scope, action="resend_otp").action == "resend_otp"
    assert MOBILE not in json.dumps(list(journey.db.intents.find()), default=str)


def test_parentless_legacy_resend_ack_cannot_become_provider_acceptance():
    journey = Journey()
    scope = journey.queue_resend()
    journey.gate.perform(scope, "resend_otp", lambda: True)
    with pytest.raises(TvJournalError):
        journey.gate.confirm_otp_request(scope, action="resend_otp", observed_at=journey.now,
            before_confirm=lambda: True)
    assert "provider_outcome" not in journey.db.intents.find_one({"action": "resend_otp"})


@pytest.mark.parametrize("options", [{"cycle": None, "kind": None},
    {"job_id": ObjectId("000000000000000000000031")}])
def test_resend_retains_supported_null_optional_fields_and_object_id_identity(options):
    journey = Journey(**options)
    scope, reference = journey.resend()
    evidence = journey.gate.request_evidence_for(scope, reference=reference)
    assert evidence._intent_id == reference.intent_id
    assert evidence.recorded_at == NOW + timedelta(seconds=2)


@pytest.mark.parametrize("patch", [{"_id": "other-job"}, {"cycle_number": 1},
    {"job_kind": "renewal"}, {"mobile_ciphertext": "synthetic-other-encrypted-mobile"}])
def test_reference_cannot_cross_bound_job_mobile_cycle_or_kind(patch):
    journey = Journey()
    reference = journey.reference(journey.initial, "generate_otp")
    wrong = TvActionScope.from_job({**journey.db.jobs.find_one(), **patch})
    with pytest.raises(TvJournalError):
        journey.gate.request_evidence_for(wrong, reference=reference)


@pytest.mark.parametrize("field,value", [("otp_generation", 1), ("otp_expiry_requeues", 1),
    ("action", "resend_otp"), ("intent_id", "b" * 64)])
def test_reference_coordinates_and_action_must_recompute_the_exact_id(field, value):
    journey = Journey()
    data = journey.reference(journey.initial, "generate_otp").to_metadata()
    data[field] = value
    reference = refs().TvOtpRequestRef.from_metadata(data)
    with pytest.raises(TvJournalError):
        journey.gate.request_evidence_for(journey.initial, reference=reference)


def test_missing_exact_reference_never_adopts_neighboring_generate(monkeypatch):
    journey = Journey()
    reference = journey.reference(journey.initial, "generate_otp")
    row = journey.db.intents.find_one()
    neighbor = TvActionScope.from_job({**journey.db.jobs.find_one(), "otp_generation": 1})
    row.update(_id=journey.gate._action(neighbor, "generate_otp"), otp_generation=1)
    journey.db.intents.insert_one(row)
    journey.db.intents.delete_one({"_id": reference.intent_id})
    original = journey.gate._intents.find_one
    lookups = []
    def find(query, *args, **kwargs):
        lookups.append(query)
        return original(query, *args, **kwargs)
    monkeypatch.setattr(journey.gate._intents, "find_one", find)
    assert journey.gate.request_evidence_for(journey.initial, reference=reference) is None
    assert lookups and all(query.get("_id") == reference.intent_id for query in lookups)


@pytest.mark.parametrize("field,value", [("device_id", "device-B"),
    ("qualification_id", "qualification-B"), ("qualification_id", None)])
def test_original_parent_identity_cannot_authorize_another_active_context(field, value):
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    journey.db.intents.update_one({}, {"$set": {field: value}})
    scope = journey.queue_resend()
    calls = []
    with pytest.raises(TvJournalError):
        journey.gate.perform(scope, "resend_otp", lambda: calls.append("input"), parent_request=parent)
    assert calls == [] and journey.db.intents.count_documents({"action": "resend_otp"}) == 0


@pytest.mark.parametrize("outcome", ["otp_rejected", "otp_expired", "number_verified"])
@pytest.mark.parametrize("tz_aware", [True, False])
def test_historical_submit_follows_saved_resend_parent_not_mutable_job(outcome, tz_aware):
    journey = Journey(tz_aware=tz_aware)
    scope, parent = journey.submitted(outcome)
    if outcome == "number_verified":
        journey.gate.perform(scope, "return_apps", lambda: True)
    journey.db.jobs.update_one({}, {"$set": {"state": "cancelled", "lease_owner": "other-owner",
        "tv_otp_request_ref": None, "tv_otp_request_intent_id": "c" * 64,
        "customer_cancelled_at": journey.now}})
    journey.db.leases.delete_many({})
    journey.now += timedelta(hours=1)
    before = journey.snapshot()
    if outcome == "number_verified":
        evidence = journey.gate.verified_number_evidence(scope)
        assert evidence._intent_id == journey.gate._action(scope, "submit_otp")
        assert journey.gate.apps_return_evidence(scope)._verified == evidence
    else:
        evidence = journey.gate.negative_otp_evidence(scope)
        assert evidence.outcome == outcome and evidence._request._intent_id == parent.intent_id
        assert evidence._request.recorded_at == NOW + timedelta(seconds=2)
    assert journey.snapshot() == before


@pytest.mark.parametrize("bad", [None, {}, {"schema": True}, "private-malformed-parent"])
def test_present_invalid_submit_parent_never_falls_back_to_convincing_generate(bad):
    journey = Journey()
    scope, parent = journey.submitted()
    # Plant a fully accepted Generate at the old implicit N-1/current counter.
    source = journey.db.intents.find_one({"action": "generate_otp"})
    values = dict(scope._bindings)
    values.update(state="ready_request_otp", otp_generation=3)
    values.pop("otp_ciphertext", None)
    decoy = TvActionScope.from_job(values)
    source.update(_id=journey.gate._action(decoy, "generate_otp"), otp_generation=3,
        otp_expiry_requeues=1)
    journey.db.intents.insert_one(source)
    journey.db.intents.update_one({"action": "submit_otp"}, {"$set": {"parent_request": bad}})
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        journey.gate.negative_otp_evidence(scope)
    assert parent.intent_id != source["_id"]


def test_parent_read_scope_race_stops_before_reservation_or_input(monkeypatch):
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    scope = journey.queue_resend()
    original = journey.gate._intents.find_one
    def find(query, *args, **kwargs):
        result = original(query, *args, **kwargs)
        if query.get("_id") == parent.intent_id:
            journey.db.jobs.update_one({}, {"$set": {"customer_cancelled_at": journey.now}})
        return result
    monkeypatch.setattr(journey.gate._intents, "find_one", find)
    calls = []
    with pytest.raises(TvJournalError):
        journey.gate.perform(scope, "resend_otp", lambda: calls.append("input"), parent_request=parent)
    assert calls == [] and journey.db.intents.count_documents({"action": "resend_otp"}) == 0


def test_lost_insert_ack_keeps_parent_and_never_replays(monkeypatch):
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    scope = journey.queue_resend()
    original = journey.gate._intents.insert_one
    def lost(record):
        original(record)
        raise AutoReconnect("synthetic-private-lost-ack")
    monkeypatch.setattr(journey.gate._intents, "insert_one", lost)
    calls = []
    with pytest.raises(TvJournalError) as raised:
        journey.gate.perform(scope, "resend_otp", lambda: calls.append("input"), parent_request=parent)
    assert "synthetic-private" not in str(raised.value)
    assert journey.db.intents.find_one({"action": "resend_otp"})["parent_request"] == parent.to_metadata()
    monkeypatch.setattr(journey.gate._intents, "insert_one", original)
    with pytest.raises(TvJournalError, match="^tv_input_already_reserved$"):
        journey.gate.perform(scope, "resend_otp", lambda: calls.append("replay"), parent_request=parent)
    assert calls == []


@pytest.mark.parametrize("field,value", [("schema", 1.0), ("scope_schema", 2.0),
    ("otp_generation", 3.0), ("otp_expiry_requeues", 1.0),
    ("device_id", "other-device"), ("qualification_id", "other-qualification"),
    ("cycle_number", False), ("parent_request.schema", 1.0),
    ("otp_generation", [3]), ("device_id", ["device-A"]),
    ("parent_request.schema", [1]), ("parent_request.otp_expiry_requeues", [0]),
    ("action", ["resend_otp"]), ("state", ["transport_acked"])])
def test_resend_confirmation_binds_original_typed_metadata_across_final_callback(field, value):
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    scope = journey.queue_resend()
    journey.gate.perform(scope, "resend_otp", lambda: True, parent_request=parent)
    def before_confirm():
        journey.db.intents.update_one({"action": "resend_otp"}, {"$set": {field: value}})
        return True
    with pytest.raises(TvJournalError):
        journey.gate.confirm_otp_request(scope, action="resend_otp", observed_at=journey.now,
            before_confirm=before_confirm)
    assert "provider_outcome" not in journey.db.intents.find_one({"action": "resend_otp"})


@pytest.mark.parametrize("field,value", [("device_id", "other-device"),
    ("qualification_id", "other-qualification")])
def test_resend_confirmation_rejects_preexisting_parent_context_mismatch(field, value):
    journey = Journey()
    parent = journey.reference(journey.initial, "generate_otp")
    scope = journey.queue_resend()
    journey.gate.perform(scope, "resend_otp", lambda: True, parent_request=parent)
    journey.db.intents.update_one({"action": "resend_otp"}, {"$set": {field: value}})
    with pytest.raises(TvJournalError):
        journey.gate.confirm_otp_request(scope, action="resend_otp", observed_at=journey.now,
            before_confirm=lambda: True)
    assert "provider_outcome" not in journey.db.intents.find_one({"action": "resend_otp"})


def test_valid_duplicate_with_different_parent_cannot_change_first_reservation():
    journey = Journey()
    request, resend_parent = journey.resend()
    # This accepted Generate is deliberately legacy low-level metadata, not a
    # call to the strict initial request flow (which rejects positive counters).
    journey.gate.perform(request, "generate_otp", lambda: True)
    journey.gate.confirm_otp_request(request, observed_at=journey.now, before_confirm=lambda: True)
    generate_parent = journey.reference(request, "generate_otp")
    journey.db.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
        "otp_generation": 4, "otp_ciphertext": OTP, "otp_request_confirmed": True}})
    scope = journey.scope()
    calls = []
    journey.gate.perform(scope, "submit_otp", lambda: calls.append("first"), parent_request=resend_parent)
    with pytest.raises(TvJournalError, match="^tv_input_already_reserved$"):
        journey.gate.perform(scope, "submit_otp", lambda: calls.append("replay"),
            parent_request=generate_parent)
    assert calls == ["first"]
    assert journey.db.intents.find_one({"action": "submit_otp"})["parent_request"] == resend_parent.to_metadata()
