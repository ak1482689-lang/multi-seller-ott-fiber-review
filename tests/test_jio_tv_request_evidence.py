"""Offline historical metadata, never prompt or provider-operation authority."""
from datetime import datetime, timedelta, timezone

import mongomock
from pymongo.errors import AutoReconnect
import pytest

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError


NOW = datetime(2026, 10, 31, 0, 0, 0, tzinfo=timezone.utc)
MOBILE = "synthetic-encrypted-mobile-evidence-revision"


def setup(*, tz_aware=True, observed_at=NOW - timedelta(seconds=1)):
    db = mongomock.MongoClient(tz_aware=tz_aware).db
    db.jobs.insert_one({"_id": "synthetic-job", "state": "ready_request_otp",
        "number_backend": "tv", "lease_owner": "worker-A", "assigned_device_id": "device-A",
        "device_fencing_token": 7, "lease_until": NOW + timedelta(seconds=60),
        "otp_generation": 2, "mobile_ciphertext": MOBILE, "cycle_number": 0,
        "job_kind": "activation"})
    db.leases.insert_one({"_id": "device-A", "owner": "worker-A", "fencing_token": 7,
        "lease_until": NOW + timedelta(seconds=60)})
    current = TvActionScope.from_job(db.jobs.find_one())
    gate = TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: NOW)
    gate.perform(current, "generate_otp", lambda: True)
    gate.confirm_otp_request(current, observed_at=observed_at, before_confirm=lambda: True)
    return db, gate, current


def test_restart_reads_original_provider_times_without_mutating_jobs_or_intents():
    db, _, current = setup()
    before = [list(db[name].find()) for name in ("jobs", "leases", "intents")]
    restarted = TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: NOW + timedelta(minutes=20))
    evidence = restarted.otp_request_evidence(current)
    assert evidence.observed_at == datetime(2026, 10, 30, 23, 59, 59, tzinfo=timezone.utc)
    assert evidence.recorded_at == NOW
    assert evidence.observed_at.tzinfo is timezone.utc
    assert evidence.recorded_at.tzinfo is timezone.utc
    assert [list(db[name].find()) for name in ("jobs", "leases", "intents")] == before
    for private in ("synthetic-job", "worker-A", "device-A", MOBILE, db.intents.find_one()["_id"]):
        assert private not in repr(evidence)
    with pytest.raises(AttributeError):
        evidence.observed_at = NOW


def test_default_pymongo_naive_bson_dates_are_interpreted_as_utc():
    db, _, current = setup(tz_aware=False)
    reader = TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: NOW)
    evidence = reader.otp_request_evidence(current)
    assert evidence.observed_at == NOW - timedelta(seconds=1)
    assert evidence.recorded_at == NOW and evidence.recorded_at.tzinfo is timezone.utc


def test_factual_read_survives_changed_current_owner_cancel_and_expired_lease():
    db, gate, current = setup()
    db.jobs.update_one({}, {"$set": {"state": "cancelled", "lease_owner": "worker-B",
        "device_fencing_token": 8, "customer_cancelled_at": NOW}})
    db.leases.delete_many({})
    before = db.jobs.find_one()
    assert gate.otp_request_evidence(current).observed_at == NOW - timedelta(seconds=1)
    assert db.jobs.find_one() == before  # fact is not a transition/prompt capability
    with pytest.raises(TvJournalError, match="^tv_input_scope_lost$"):
        gate.require_owned(current)


@pytest.mark.parametrize("patch", [
    {"otp_generation": 3}, {"mobile_ciphertext": "synthetic-other-encrypted-mobile"},
    {"cycle_number": 1}, {"job_kind": "renewal"}, {"otp_expiry_requeues": 1},
])
def test_new_revision_never_adopts_neighboring_generate_receipt(patch):
    db, gate, _ = setup()
    job = db.jobs.find_one()
    current = TvActionScope.from_job({**job, **patch})
    assert gate.otp_request_evidence(current) is None


@pytest.mark.parametrize("mode", ["missing", "unconfirmed"])
def test_no_provider_acceptance_is_not_timestamped_evidence(mode):
    db, gate, current = setup()
    if mode == "missing":
        db.intents.delete_many({})
    else:
        db.intents.update_one({}, {"$unset": {"provider_outcome": "",
            "provider_observed_at": "", "provider_recorded_at": ""}})
    assert gate.otp_request_evidence(current) is None


@pytest.mark.parametrize("patch", [
    {"schema": True}, {"schema": 2}, {"scope_schema": 1}, {"scope_schema": None},
    {"action": "resend_otp"}, {"state": "intent"}, {"provider_outcome": "otp_expired"},
    {"provider_outcome": None}, {"job_id": "other-job"}, {"otp_generation": 3},
    {"cycle_number": False}, {"cycle_number": 1}, {"otp_expiry_requeues": False},
    {"otp_expiry_requeues": 1},
])
def test_corrupt_or_wrong_scope_metadata_cannot_supply_transition_evidence(patch):
    db, gate, current = setup()
    db.intents.update_one({}, {"$set": patch})
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        gate.otp_request_evidence(current)


@pytest.mark.parametrize("patch", [
    {"provider_observed_at": None}, {"provider_recorded_at": None},
    {"provider_observed_at": "private malformed date"},
    {"provider_recorded_at": NOW + timedelta(seconds=1)},
    {"provider_observed_at": NOW + timedelta(seconds=1)},
    {"provider_recorded_at": NOW - timedelta(seconds=2)},
    {"provider_observed_at": NOW - timedelta(seconds=2, microseconds=1)},
])
def test_unordered_future_or_originally_stale_timestamps_fail_closed(patch):
    db, gate, current = setup()
    db.intents.update_one({}, {"$set": patch})
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        gate.otp_request_evidence(current)


def test_exact_two_second_original_recording_gap_remains_factual_evidence():
    _, gate, current = setup(observed_at=NOW - timedelta(seconds=2))
    assert gate.otp_request_evidence(current).observed_at == NOW - timedelta(seconds=2)


def test_db_error_is_sanitized_without_leaking_record_or_ciphertext(monkeypatch):
    db, gate, current = setup()
    def unavailable(*args, **kwargs):
        raise AutoReconnect(f"private database detail {MOBILE}")
    # with_options creates a distinct collection handle; fault its actual IO
    # port, not another handle that production never calls.
    monkeypatch.setattr(gate._intents, "find_one", unavailable)
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$") as error:
        gate.otp_request_evidence(current)
    assert MOBILE not in str(error.value) and "database detail" not in str(error.value)


def test_verify_scope_cannot_read_a_generate_evidence_key():
    db, gate, _ = setup()
    current = TvActionScope.from_job({**db.jobs.find_one(), "state": "ready_verify_otp",
        "otp_ciphertext": "synthetic-encrypted-otp-revision"})
    with pytest.raises(TvJournalError, match="^tv_input_action_invalid$"):
        gate.otp_request_evidence(current)


def test_missing_original_device_identity_is_not_handoff_evidence():
    db, gate, current = setup()
    db.intents.update_one({}, {"$unset": {"device_id": ""}})
    with pytest.raises(TvJournalError, match="^tv_input_provider_receipt_unavailable$"):
        gate.otp_request_evidence(current)
