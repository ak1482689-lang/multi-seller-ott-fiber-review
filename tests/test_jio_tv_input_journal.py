"""Offline durable intent tests; never use actual orders/devices/provider input."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from importlib import import_module
import json

import mongomock
from pymongo.errors import AutoReconnect
import pytest


NOW = datetime(2026, 10, 29, 10, 0, tzinfo=timezone.utc)
MOBILE = "synthetic-encrypted-mobile-revision-1"
OTP = "synthetic-encrypted-code-revision-1"


def api():
    return import_module("workers.jio_tv_input_journal")


@pytest.fixture
def db():
    database = mongomock.MongoClient(tz_aware=True).db
    database.jobs.insert_one({"_id": "job-synthetic", "state": "ready_request_otp", "number_backend": "tv",
        "lease_owner": "worker-A", "assigned_device_id": "device-A", "device_fencing_token": 7,
        "lease_until": NOW + timedelta(seconds=60), "otp_generation": 2, "mobile_ciphertext": MOBILE,
        "cycle_number": 0, "job_kind": "activation"})
    database.leases.insert_one({"_id": "device-A", "owner": "worker-A", "fencing_token": 7,
        "lease_until": NOW + timedelta(seconds=60)})
    return database


def scope(db):
    return api().TvActionScope.from_job(db.jobs.find_one())


def journal(db, intents=None):
    return api().TvInputJournal(db.jobs, db.leases, db.intents if intents is None else intents, clock=lambda: NOW)


def test_intent_is_persisted_before_input_and_ack_is_not_provider_success(db):
    snapshot = db.jobs.find_one()
    def execute():
        record = db.intents.find_one()
        assert record["state"] == "intent"
        return True
    receipt = journal(db).perform(scope(db), "generate_otp", execute)
    assert receipt.state == "transport_acked"
    assert db.intents.find_one()["state"] == "transport_acked"
    assert db.jobs.find_one() == snapshot  # no invented order/challenge success
    raw = json.dumps(db.intents.find_one(), default=str)
    assert MOBILE not in raw and "ciphertext" not in raw
    assert "updated" not in raw and "verified" not in raw


def test_new_instance_after_restart_cannot_repeat_acknowledged_input(db):
    calls = []
    current = scope(db)
    journal(db).perform(current, "generate_otp", lambda: calls.append("input"))
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(current, "generate_otp", lambda: calls.append("replay"))
    assert calls == ["input"]


def test_new_lease_owner_cannot_repeat_the_same_scoped_effect(db):
    calls = []
    journal(db).perform(scope(db), "generate_otp", lambda: calls.append("input"))
    db.jobs.update_one({}, {"$set": {"lease_owner": "worker-B", "device_fencing_token": 8}})
    db.leases.update_one({}, {"$set": {"owner": "worker-B", "fencing_token": 8}})
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(scope(db), "generate_otp", lambda: calls.append("replay"))
    assert calls == ["input"]


def test_concurrent_reservations_have_only_one_input(db):
    current = scope(db)
    calls = []
    def run(_):
        try:
            return journal(db).perform(current, "generate_otp", lambda: calls.append("input")).state
        except api().TvJournalError as error:
            return error.code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, range(2)))
    assert sorted(results) == ["transport_acked", "tv_input_already_reserved"]
    assert calls == ["input"] and db.intents.count_documents({}) == 1


@pytest.mark.parametrize("patch", [
    {"state": "cancelled"}, {"number_backend": "adb"}, {"otp_generation": 3},
    {"mobile_ciphertext": "synthetic-new-encrypted-mobile"}, {"cycle_number": 1},
    {"job_kind": "renewal"}, {"device_fencing_token": 8}, {"lease_owner": "worker-B"},
    {"lease_until": NOW}, {"customer_cancelled_at": NOW}, {"customer_cancel_refund_pending": True},
])
def test_changed_or_cancelled_job_revision_never_receives_input(db, patch):
    current = scope(db)
    db.jobs.update_one({}, {"$set": patch})
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db).perform(current, "generate_otp", lambda: calls.append("input"))
    assert calls == [] and db.intents.count_documents({}) == 0


@pytest.mark.parametrize("patch", [{"owner": "worker-B"}, {"fencing_token": 8}, {"lease_until": NOW}])
def test_expired_or_replaced_device_lease_never_receives_input(db, patch):
    db.leases.update_one({}, {"$set": patch})
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db).perform(scope(db), "generate_otp", lambda: calls.append("input"))
    assert calls == []


@pytest.mark.parametrize("expires", ["job", "device", "both"])
@pytest.mark.parametrize("delayed_collection", ["jobs", "leases"])
def test_slow_post_reservation_reads_cannot_dispatch_after_a_lease_expires(db, monkeypatch, expires, delayed_collection):
    current = scope(db)
    moment = [NOW]
    if expires == "job":
        db.leases.update_one({}, {"$set": {"lease_until": NOW + timedelta(seconds=120)}})
    elif expires == "device":
        db.jobs.update_one({}, {"$set": {"lease_until": NOW + timedelta(seconds=120)}})
    collection = db[delayed_collection]
    read = collection.find_one
    def delayed(*args, **kwargs):
        value = read(*args, **kwargs)
        if db.intents.count_documents({}):
            moment[0] = NOW + timedelta(seconds=61)
        return value
    monkeypatch.setattr(collection, "find_one", delayed)
    reader = api().TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: moment[0])
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        reader.perform(current, "generate_otp", lambda: calls.append("expired input"))
    assert calls == [] and db.intents.find_one()["state"] == "intent"


@pytest.mark.parametrize("field", ["reserved_at", "transport_acked_at"])
def test_any_ttl_on_intents_is_rejected_before_it_can_erase_replay_protection(db, field):
    db.intents.create_index(field, expireAfterSeconds=0, name="unrelated_ttl")
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_journal_unavailable$"):
        journal(db).perform(scope(db), "generate_otp", lambda: calls.append("unsafe input"))
    assert calls == []


def test_immediate_pre_dispatch_guard_checks_expiry_after_slow_reads(db, monkeypatch):
    current = scope(db)
    moment = [NOW]
    read = db.leases.find_one
    def delayed(*args, **kwargs):
        value = read(*args, **kwargs)
        moment[0] = NOW + timedelta(seconds=61)
        return value
    monkeypatch.setattr(db.leases, "find_one", delayed)
    reader = api().TvInputJournal(db.jobs, db.leases, db.intents, clock=lambda: moment[0])
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        reader.require_owned(current)
    assert db.intents.count_documents({}) == 0


class Intents:
    def __init__(self, raw, *, after_insert=None, lost_insert=False, lost_ack=False):
        self.raw = raw
        self.after_insert, self.lost_insert, self.lost_ack = after_insert, lost_insert, lost_ack
    def with_options(self, **options):
        self.raw = self.raw.with_options(**options)
        return self
    def insert_one(self, document):
        result = self.raw.insert_one(document)
        if self.after_insert:
            self.after_insert()
        if self.lost_insert:
            raise AutoReconnect("synthetic private value must not escape")
        return result
    def create_index(self, *args, **kwargs):
        return self.raw.create_index(*args, **kwargs)
    def index_information(self):
        return self.raw.index_information()
    def update_one(self, *args, **kwargs):
        result = self.raw.update_one(*args, **kwargs)
        if self.lost_ack:
            raise AutoReconnect("synthetic private value must not escape")
        return result
    def find_one(self, *args, **kwargs):
        return self.raw.find_one(*args, **kwargs)


def test_cancel_after_reservation_preserves_uncertain_intent_without_input(db):
    current = scope(db)
    store = Intents(db.intents, after_insert=lambda: db.jobs.update_one({}, {"$set": {"state": "cancelled"}}))
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db, store).perform(current, "generate_otp", lambda: calls.append("input"))
    assert calls == [] and db.intents.find_one()["state"] == "intent"


def test_lost_insert_ack_cannot_dispatch_or_be_replayed_after_restart(db):
    current = scope(db)
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_journal_unavailable$"):
        journal(db, Intents(db.intents, lost_insert=True)).perform(current, "generate_otp", lambda: calls.append("input"))
    assert calls == []
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(current, "generate_otp", lambda: calls.append("replay"))
    assert calls == []


def test_uncertain_input_also_blocks_different_actions_on_the_same_device(db):
    current = scope(db)
    with pytest.raises(api().TvJournalError, match="^tv_input_action_uncertain$"):
        journal(db).perform(current, "enter_mobile", lambda: False)
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(current, "generate_otp", lambda: pytest.fail("unresolved earlier input"))
    assert db.intents.count_documents({}) == 1


def test_successful_transport_releases_lane_but_not_its_one_shot_effect(db):
    current = scope(db)
    journal(db).perform(current, "enter_mobile", lambda: True)
    assert journal(db).perform(current, "generate_otp", lambda: None).state == "transport_acked"
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(current, "enter_mobile", lambda: pytest.fail("completed effect must not repeat"))


def test_existing_index_without_the_uncertain_lane_contract_cannot_enable_input(db):
    db.intents.create_index("device_id", name="tv_one_uncertain_input_per_device")
    with pytest.raises(api().TvJournalError, match="^tv_input_journal_unavailable$"):
        journal(db)


@pytest.mark.parametrize("receipt", [False, 0, 1, "ok", {}])
def test_unconfirmed_transport_receipt_stays_intent_and_cannot_replay(db, receipt):
    current = scope(db)
    with pytest.raises(api().TvJournalError, match="^tv_input_action_uncertain$"):
        journal(db).perform(current, "generate_otp", lambda: receipt)
    assert journal(db).receipt(current, "generate_otp").state == "intent"
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(current, "generate_otp", lambda: pytest.fail("must not replay"))


def test_lost_completion_ack_returns_no_success_and_cannot_replay(db):
    calls = []
    current = scope(db)
    with pytest.raises(api().TvJournalError, match="^tv_input_journal_unavailable$"):
        journal(db, Intents(db.intents, lost_ack=True)).perform(current, "generate_otp", lambda: calls.append("input"))
    assert journal(db).receipt(current, "generate_otp").state == "transport_acked"
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(current, "generate_otp", lambda: calls.append("replay"))
    assert calls == ["input"]


def test_transport_failure_never_leaks_private_exception_or_claims_ack(db):
    current = scope(db)
    def execute():
        raise TimeoutError("private OTP 654321")
    with pytest.raises(api().TvJournalError, match="^tv_input_action_uncertain$") as error:
        journal(db).perform(current, "generate_otp", execute)
    assert "654321" not in repr(error.value)
    assert journal(db).receipt(current, "generate_otp").state == "intent"


def test_cancellation_during_input_does_not_mark_transport_completed(db):
    current = scope(db)
    def execute():
        db.jobs.update_one({}, {"$set": {"state": "cancelled"}})
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db).perform(current, "generate_otp", execute)
    assert journal(db).receipt(current, "generate_otp").state == "intent"


def test_corrected_otp_revision_is_new_scope_but_old_revision_cannot_execute(db):
    db.jobs.update_one({}, {"$set": {"state": "ready_verify_otp", "otp_ciphertext": OTP}})
    old = scope(db)
    journal(db).perform(old, "submit_otp", lambda: None)
    db.jobs.update_one({}, {"$set": {"otp_ciphertext": "synthetic-encrypted-corrected-code"}})
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db).perform(old, "submit_otp", lambda: calls.append("old"))
    result = journal(db).perform(scope(db), "submit_otp", lambda: calls.append("new"))
    assert result.state == "transport_acked" and calls == ["new"]
    assert db.intents.count_documents({}) == 2
    assert OTP not in json.dumps(list(db.intents.find()), default=str)


@pytest.mark.parametrize("phase,action", [("request", "generate_otp"), ("verify", "submit_otp")])
def test_fresh_resend_revision_invalidates_old_scope_and_allows_new_one_shot_input(db, phase, action):
    if phase == "verify":
        db.jobs.update_one({}, {"$set": {"state": "ready_verify_otp", "otp_ciphertext": OTP}})
    old = scope(db)
    journal(db).perform(old, action, lambda: None)
    # Current handlers increment this count without changing otp_generation.
    db.jobs.update_one({}, {"$set": {"otp_expiry_requeues": 1}})
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db).perform(old, action, lambda: calls.append("stale request"))
    fresh = scope(db)
    assert journal(db).perform(fresh, action, lambda: calls.append("fresh request")).state == "transport_acked"
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(fresh, action, lambda: calls.append("duplicate"))
    assert calls == ["fresh request"] and db.intents.count_documents({}) == 2


def test_resend_revision_changed_during_reservation_stops_before_input(db):
    old = scope(db)
    store = Intents(db.intents, after_insert=lambda: db.jobs.update_one({}, {"$set": {"otp_expiry_requeues": 1}}))
    calls = []
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db, store).perform(old, "generate_otp", lambda: calls.append("input"))
    assert calls == [] and db.intents.find_one()["state"] == "intent"


def test_missing_and_explicit_zero_resend_revision_preserve_existing_one_shot_identity(db):
    original = scope(db)
    journal(db).perform(original, "generate_otp", lambda: None)
    db.jobs.update_one({}, {"$set": {"otp_expiry_requeues": 0}})
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(scope(db), "generate_otp", lambda: pytest.fail("legacy zero must not replay"))
    assert journal(db).receipt(original, "generate_otp").state == "transport_acked"


def test_old_unversioned_intent_holds_an_ambiguous_positive_resend_revision(db):
    journal(db).perform(scope(db), "generate_otp", lambda: None)
    # Legacy intent documents cannot tell which resend counter they represented.
    db.intents.update_one({}, {"$unset": {"scope_schema": "", "otp_expiry_requeues": ""}})
    db.jobs.update_one({}, {"$set": {"otp_expiry_requeues": 1}})
    with pytest.raises(api().TvJournalError, match="^tv_input_already_reserved$"):
        journal(db).perform(scope(db), "generate_otp", lambda: pytest.fail("ambiguous legacy must not replay"))
    assert db.intents.count_documents({}) == 1


@pytest.mark.parametrize("counter", [None, True, False, -1, "1", 1.0, 0.0])
def test_invalid_changed_counter_cannot_pass_an_old_scope_guard(db, counter):
    current = scope(db)
    db.jobs.update_one({}, {"$set": {"otp_expiry_requeues": counter}})
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_lost$"):
        journal(db).require_owned(current)


@pytest.mark.parametrize("counter", [None, True, -1, "1", 1.0])
def test_malformed_resend_revision_is_not_a_qualified_scope(db, counter):
    job = db.jobs.find_one()
    job["otp_expiry_requeues"] = counter
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_invalid$"):
        api().TvActionScope.from_job(job)


def test_cross_phase_actions_are_rejected_before_reservation(db):
    with pytest.raises(api().TvJournalError, match="^tv_input_action_invalid$"):
        journal(db).perform(scope(db), "submit_otp", lambda: pytest.fail("wrong phase"))
    assert db.intents.count_documents({}) == 0


@pytest.mark.parametrize("patch", [{"number_backend": "adb"}, {"otp_generation": True},
    {"device_fencing_token": 0}, {"mobile_ciphertext": "9000100004"}, {"state": "delivered"}])
def test_malformed_or_non_tv_snapshot_is_not_an_input_scope(db, patch):
    job = db.jobs.find_one()
    job.update(patch)
    with pytest.raises(api().TvJournalError, match="^tv_input_scope_invalid$"):
        api().TvActionScope.from_job(job)


def test_representations_and_restart_receipt_have_no_ciphertexts(db):
    current = scope(db)
    assert MOBILE not in repr(current)
    assert journal(db).receipt(current, "generate_otp") is None
    result = journal(db).perform(current, "generate_otp", lambda: None)
    assert MOBILE not in repr(result) and "ciphertext" not in repr(result)
    assert journal(db).receipt(current, "generate_otp").state == "transport_acked"
