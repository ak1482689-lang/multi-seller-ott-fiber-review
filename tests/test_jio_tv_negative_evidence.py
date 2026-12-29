"""Read-only exact negative Submit facts; synthetic journal data only."""
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone

import mongomock
from pymongo.errors import AutoReconnect
import pytest

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError


NOW = datetime(2026, 11, 2, 2, tzinfo=timezone.utc)
MOBILE = "synthetic-encrypted-negative-mobile"
OTP = "synthetic-encrypted-negative-otp"


def setup(*, tz_aware=True):
    database = mongomock.MongoClient(tz_aware=tz_aware).db
    database.jobs.insert_one({"_id": "synthetic-negative-job", "state": "ready_request_otp",
        "number_backend": "tv", "lease_owner": "worker-A", "assigned_device_id": "device-A",
        "device_fencing_token": 7, "lease_until": NOW + timedelta(minutes=5),
        "otp_generation": 2, "mobile_ciphertext": MOBILE, "cycle_number": 0,
        "job_kind": "activation", "tv_qualification_id": "qualification-A"})
    database.leases.insert_one({"_id": "device-A", "owner": "worker-A", "fencing_token": 7,
        "lease_until": NOW + timedelta(minutes=5)})
    moment = [NOW - timedelta(seconds=5)]
    journal = TvInputJournal(database.jobs, database.leases, database.intents,
        clock=lambda: moment[0])
    request = TvActionScope.from_job(database.jobs.find_one())
    journal.perform(request, "generate_otp", lambda: True)
    journal.confirm_otp_request(request, observed_at=moment[0] - timedelta(seconds=1),
        before_confirm=lambda: True)
    database.jobs.update_one({}, {"$set": {"state": "ready_verify_otp", "otp_generation": 3,
        "otp_ciphertext": OTP, "otp_request_confirmed": True}})
    moment[0] = NOW
    scope = TvActionScope.from_job(database.jobs.find_one())
    journal.perform(scope, "submit_otp", lambda: True)
    journal.confirm_otp_submit(scope, outcome="otp_rejected", observed_at=NOW - timedelta(seconds=1),
        before_confirm=lambda: True)
    return database, journal, scope, moment


@pytest.mark.parametrize("outcome", ["otp_rejected", "otp_expired"])
@pytest.mark.parametrize("tz_aware", [True, False])
def test_negative_fact_preserves_original_times_private_lineage_and_no_mutation(outcome, tz_aware):
    database, journal, scope, moment = setup(tz_aware=tz_aware)
    database.intents.update_one({"action": "submit_otp"}, {"$set": {"provider_outcome": outcome}})
    database.jobs.update_one({}, {"$set": {"state": "cancelled", "customer_cancelled_at": NOW}})
    database.leases.delete_many({})
    moment[0] += timedelta(hours=1)
    before = [list(database[name].find()) for name in ("jobs", "leases", "intents")]

    evidence = journal.negative_otp_evidence(scope)

    assert evidence.outcome == outcome
    assert evidence.observed_at == NOW - timedelta(seconds=1)
    assert evidence.recorded_at == NOW
    assert evidence.observed_at.tzinfo is evidence.recorded_at.tzinfo is timezone.utc
    assert evidence._request.observed_at == NOW - timedelta(seconds=6)
    assert evidence._request.recorded_at == NOW - timedelta(seconds=5)
    assert evidence._qualification_id == evidence._request._qualification_id == "qualification-A"
    assert evidence._device_id == evidence._request._device_id == "device-A"
    assert evidence._intent_id == database.intents.find_one({"action": "submit_otp"})["_id"]
    assert evidence._request._intent_id == database.intents.find_one({"action": "generate_otp"})["_id"]
    for private in (MOBILE, OTP, "synthetic-negative-job", "worker-A", "device-A",
                    "qualification-A", evidence._intent_id, evidence._request._intent_id):
        assert private not in repr(evidence)
    with pytest.raises(FrozenInstanceError):
        evidence.outcome = "number_verified"
    assert [list(database[name].find()) for name in ("jobs", "leases", "intents")] == before


@pytest.mark.parametrize("action", ["generate_otp", "submit_otp"])
@pytest.mark.parametrize("mode", ["missing", "unconfirmed"])
def test_missing_exact_accepted_lineage_returns_none(action, mode):
    database, journal, scope, _ = setup()
    if mode == "missing":
        database.intents.delete_one({"action": action})
    else:
        database.intents.update_one({"action": action}, {"$unset": {"provider_outcome": "",
            "provider_observed_at": "", "provider_recorded_at": ""}})
    assert journal.negative_otp_evidence(scope) is None


def test_positive_submit_does_not_become_negative_evidence():
    database, journal, scope, _ = setup()
    database.intents.update_one({"action": "submit_otp"}, {"$set": {"provider_outcome": "number_verified"}})
    assert journal.negative_otp_evidence(scope) is None


@pytest.mark.parametrize("patch", [{"otp_generation": 4}, {"cycle_number": 1},
    {"mobile_ciphertext": "synthetic-different-encrypted-mobile"}, {"otp_expiry_requeues": 1},
    {"otp_ciphertext": "synthetic-different-encrypted-otp"}])
def test_neighboring_scope_never_adopts_existing_negative_evidence(patch):
    database, journal, _, _ = setup()
    scope = TvActionScope.from_job({**database.jobs.find_one(), **patch})
    assert journal.negative_otp_evidence(scope) is None


@pytest.mark.parametrize("action,patch", [
    ("submit_otp", {"schema": True}), ("submit_otp", {"scope_schema": True}),
    ("submit_otp", {"state": "intent"}), ("submit_otp", {"provider_outcome": "unknown"}),
    ("submit_otp", {"job_id": "other-job"}), ("submit_otp", {"cycle_number": False}),
    ("submit_otp", {"otp_generation": 3.0}), ("submit_otp", {"otp_expiry_requeues": False}),
    ("submit_otp", {"provider_observed_at": "private malformed timestamp"}),
    ("submit_otp", {"provider_recorded_at": NOW + timedelta(seconds=1)}),
    ("submit_otp", {"provider_observed_at": NOW - timedelta(seconds=3)}),
    ("submit_otp", {"provider_recorded_at": NOW - timedelta(seconds=2)}),
    ("generate_otp", {"schema": True}), ("generate_otp", {"scope_schema": 1}),
    ("generate_otp", {"otp_generation": 1}), ("generate_otp", {"cycle_number": False}),
    ("generate_otp", {"provider_outcome": "otp_rejected"}),
    ("generate_otp", {"provider_recorded_at": None}),
    ("generate_otp", {"provider_observed_at": NOW - timedelta(seconds=8)}),
])
def test_corrupt_original_metadata_raises_only_sanitized_error(action, patch):
    database, journal, scope, _ = setup()
    database.intents.update_one({"action": action}, {"$set": patch})
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        journal.negative_otp_evidence(scope)


@pytest.mark.parametrize("action,patch", [
    ("generate_otp", {"device_id": "device-B"}), ("submit_otp", {"device_id": "device-B"}),
    ("generate_otp", {"qualification_id": "qualification-B"}),
    ("submit_otp", {"qualification_id": "qualification-B"}),
    ("generate_otp", {"qualification_id": None}), ("submit_otp", {"qualification_id": None}),
    ("generate_otp", {"qualification_id": True}), ("submit_otp", {"qualification_id": ""}),
    ("submit_otp", {"provider_observed_at": NOW - timedelta(seconds=6),
                    "provider_recorded_at": NOW - timedelta(seconds=5)}),
])
def test_inconsistent_original_lineage_is_not_a_negative_fact(action, patch):
    database, journal, scope, _ = setup()
    database.intents.update_one({"action": action}, {"$set": patch})
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        journal.negative_otp_evidence(scope)


def test_same_missing_original_qualification_remains_legacy_fact_only():
    database, journal, scope, _ = setup()
    database.intents.update_many({}, {"$unset": {"qualification_id": ""}})
    evidence = journal.negative_otp_evidence(scope)
    assert evidence.outcome == "otp_rejected"
    assert evidence._qualification_id is evidence._request._qualification_id is None


def test_current_qualification_does_not_rewrite_original_factual_identity():
    database, journal, _, _ = setup()
    scope = TvActionScope.from_job({**database.jobs.find_one(),
        "tv_qualification_id": "qualification-B", "assigned_device_id": "device-B"})
    evidence = journal.negative_otp_evidence(scope)
    assert evidence._qualification_id == evidence._request._qualification_id == "qualification-A"
    assert evidence._device_id == evidence._request._device_id == "device-A"


def test_equal_request_recording_and_submit_observation_is_valid_order():
    database, journal, scope, _ = setup()
    database.intents.update_one({"action": "submit_otp"}, {"$set": {
        "provider_observed_at": NOW - timedelta(seconds=5),
        "provider_recorded_at": NOW - timedelta(seconds=4)}})
    evidence = journal.negative_otp_evidence(scope)
    assert evidence._request.recorded_at == evidence.observed_at


def test_reader_failure_is_sanitized_and_never_checks_current_ownership(monkeypatch):
    _, journal, scope, _ = setup()
    def unavailable(*args, **kwargs):
        raise AutoReconnect("private database detail " + OTP)
    def no_ownership(*args, **kwargs):
        pytest.fail("historical fact must not require a live owner")
    monkeypatch.setattr(journal, "require_owned", no_ownership)
    monkeypatch.setattr(journal._intents, "find_one", unavailable)
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$") as error:
        journal.negative_otp_evidence(scope)
    assert OTP not in str(error.value) and "database detail" not in str(error.value)
