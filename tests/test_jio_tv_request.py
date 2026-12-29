"""Synthetic causal Generate flow through the real entry/scene/journal stack."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
import json

from pymongo.errors import AutoReconnect
import pytest

from tests.test_jio_tv_input_journal import db, scope, NOW, MOBILE, Intents
from tests.test_jio_tv_number_entry import Editor, OLD, TARGET
from tests.test_jio_tv_observer import scene
from workers.jio_tv_input_journal import TvInputJournal


def api():
    return import_module("workers.jio_tv_request")


class RequestDevice(Editor):
    def __init__(self):
        super().__init__()
        self.page, self.focus, self.otp_digits = "number", "keypad", ""
        self.keys, self.loading_reads = [], 0
        self.after_key = lambda: None
        self.ack, self.fail_key, self.freeze = None, None, False
        self.transform = lambda value: value
        self.database = None

    def observe(self, *, after):
        if self.page == "loading":
            self.image, self.words = scene("number", "generate", digits=self.entry, loading=True)
        elif self.page == "otp":
            self.image, self.words = scene("otp", "input", digits=self.otp_digits)
        else:
            focus = "generate" if self.focus == "generate" else f"keypad:{self.cursor}"
            self.image, self.words = scene("number", focus, digits=self.entry)
        value = asyncio.run(self.scene_reader.observe(after=after))
        self.reads.append(value)
        if self.page == "loading":
            self.loading_reads -= 1
            if self.loading_reads == 0:
                self.page = "otp"
        return self.transform(value)

    def remote(self, key):
        # Wrong reservation/order is observable at the actual input boundary.
        assert self.database.intents.find_one({"action": "generate_otp", "state": "intent"})
        assert key in {"DOWN", "OK"}
        self.keys.append(key)
        if not self.freeze:
            if key == "DOWN":
                assert self.page == "number" and self.focus == "keypad"
                self.focus = "generate"
            else:
                assert self.page == "number" and self.focus == "generate"
                self.page = "loading" if self.loading_reads else "otp"
        self.now += .05
        self.after_key()
        if self.fail_key == key:
            raise TimeoutError("private provider error " + TARGET)
        return self.ack

    def prepared(self, database):
        self.database = database
        self.make(database).replace(after=99.0, registered_mobile=OLD)
        return self

    def gate(self, database, store=None):
        return TvInputJournal(database.jobs, database.leases,
            database.intents if store is None else store,
            clock=lambda: NOW + timedelta(seconds=self.now - 100))

    def requester(self, database, *, store=None, **overrides):
        options = dict(journal=self.gate(database, store), scope=scope(database),
            decrypt_mobile=lambda cipher: TARGET if cipher == MOBILE else None,
            observe=self.observe, remote=self.remote, guard=lambda: self.guard_external(),
            source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
            context="attempt", clock=lambda: self.now,
            utc_clock=lambda: NOW + timedelta(seconds=self.now - 100))
        options.update(overrides)
        return api().TvOtpRequester(**options)


def test_generate_has_one_durable_intent_two_observed_keys_and_separate_provider_receipt(db):
    device = RequestDevice().prepared(db)
    initial = db.jobs.find_one()
    result = device.requester(db).request(after=device.now)
    assert device.keys == ["DOWN", "OK"]
    assert result.state == "otp_sent"
    record = db.intents.find_one({"action": "generate_otp"})
    assert record["state"] == "transport_acked" and record["provider_outcome"] == "otp_sent"
    assert device.gate(db).receipt(scope(db), "generate_otp").state == "transport_acked"
    assert device.gate(db).otp_request_receipt(scope(db)).state == "otp_sent"
    assert db.jobs.find_one() == initial  # not verified/paid/completed/customer-prompted
    raw = json.dumps(list(db.intents.find()), default=str)
    assert TARGET not in raw and MOBILE not in raw and TARGET not in repr(result)


def test_loading_is_read_only_and_acceptance_needs_a_later_empty_otp_page(db):
    device = RequestDevice().prepared(db)
    device.loading_reads = 2
    result = device.requester(db).request(after=device.now)
    assert result.state == "otp_sent" and device.keys == ["DOWN", "OK"]
    assert [value.editor.outcome for value in device.reads[-3:]] == ["loading", "loading", "otp_sent"]


def test_bounded_loading_holds_without_resending_or_returning_a_provider_receipt(db):
    device = RequestDevice().prepared(db)
    device.loading_reads = 20
    with pytest.raises(RuntimeError):
        device.requester(db, max_reads=2).request(after=device.now)
    assert device.keys == ["DOWN", "OK"]
    assert device.gate(db).otp_request_receipt(scope(db)) is None
    assert db.intents.find_one({"action": "generate_otp"})["state"] == "intent"


@pytest.mark.parametrize("missing", ["clear_mobile", "enter_mobile"])
def test_generate_needs_this_exact_scopes_completed_entry_receipts(db, missing):
    device = RequestDevice().prepared(db)
    db.intents.delete_one({"action": missing})
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == [] and db.intents.count_documents({"action": "generate_otp"}) == 0


@pytest.mark.parametrize("patch", [
    {"entry_digits": None}, {"entry_digits": ""}, {"entry_digits": "9000100023"},
    {"focus": "keypad:9"}, {"outcome": "same_number"}, {"tv_keyboard": None},
])
def test_wrong_target_focus_or_unqualified_entry_stops_before_generate_intent(db, patch):
    device = RequestDevice().prepared(db)
    device.transform = lambda value: replace(value, editor=replace(value.editor, **patch))
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == [] and db.intents.count_documents({"action": "generate_otp"}) == 0


def test_existing_sent_banner_is_not_adopted_as_a_new_request(db):
    device = RequestDevice().prepared(db)
    device.page = "otp"
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == [] and device.gate(db).otp_request_receipt(scope(db)) is None


def test_unchanged_focus_after_down_never_presses_ok(db):
    device = RequestDevice().prepared(db)
    device.freeze = True
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == ["DOWN"]


@pytest.mark.parametrize("patch", [
    {"entry_digits": "654321"}, {"entry_digits": None}, {"focus": "submit"},
    {"outcome": "otp_rejected"}, {"outcome": "unknown"}, {"tv_keyboard": None},
])
def test_post_ok_requires_a_fresh_empty_accepted_input_not_generic_ack(db, patch):
    device = RequestDevice().prepared(db)
    def changed(value):
        return replace(value, editor=replace(value.editor, **patch)) if len(device.keys) == 2 else value
    device.transform = changed
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == ["DOWN", "OK"]
    assert device.gate(db).otp_request_receipt(scope(db)) is None


@pytest.mark.parametrize("change", ["cancel", "counter", "mobile", "device_owner"])
def test_revocation_after_down_cannot_send_generate_ok(db, change):
    device = RequestDevice().prepared(db)
    def revoke():
        if change == "device_owner":
            db.leases.update_one({}, {"$set": {"owner": "other-worker"}})
        else:
            patch = {"cancel": {"customer_cancel_refund_pending": True}, "counter": {"otp_expiry_requeues": 1},
                     "mobile": {"mobile_ciphertext": "synthetic-replacement-mobile"}}[change]
            db.jobs.update_one({}, {"$set": patch})
    device.after_key = revoke
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == ["DOWN"]


@pytest.mark.parametrize("at", ["DOWN", "OK"])
def test_lost_key_ack_cannot_replay_with_new_instance_after_restart(db, at):
    device = RequestDevice().prepared(db)
    device.fail_key = at
    with pytest.raises(RuntimeError) as raised:
        device.requester(db).request(after=device.now)
    assert TARGET not in str(raised.value)
    before = list(device.keys)
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == before and device.gate(db).otp_request_receipt(scope(db)) is None


@pytest.mark.parametrize("patch", [{"source_uuid": "wrong-source"}, {"context": "other-order"},
    {"sequence": 0}, {"started_at": 99.0}])
def test_wrong_or_stale_scene_never_gets_the_first_key(db, patch):
    device = RequestDevice().prepared(db)
    device.transform = lambda value: replace(value, **patch)
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == []


class ProviderWrite(Intents):
    def __init__(self, raw, effect):
        super().__init__(raw)
        self.effect = effect

    def update_one(self, query, update):
        result = self.raw.update_one(query, update)
        if "provider_outcome" in update.get("$set", {}):
            self.effect()
        return result


@pytest.mark.parametrize("effect", ["lost_ack", "cancel", "stale"])
def test_durable_provider_write_uncertainty_never_returns_customer_prompt_permission(db, effect):
    device = RequestDevice().prepared(db)
    def interrupt():
        if effect == "lost_ack":
            raise AutoReconnect("private " + TARGET)
        if effect == "cancel":
            db.jobs.update_one({}, {"$set": {"state": "cancelled"}})
        else:
            device.now += 2.1
    with pytest.raises(RuntimeError):
        device.requester(db, store=ProviderWrite(db.intents, interrupt)).request(after=device.now)
    assert device.keys == ["DOWN", "OK"]
    # A factual receipt may have committed; that never permits another request.
    before = list(device.keys)
    with pytest.raises(RuntimeError):
        device.requester(db).request(after=device.now)
    assert device.keys == before


@pytest.mark.parametrize("max_reads", [0, True, 33, "8"])
def test_invalid_poll_budget_cannot_create_an_input_controller(db, max_reads):
    device = RequestDevice().prepared(db)
    with pytest.raises(RuntimeError):
        device.requester(db, max_reads=max_reads)
    assert device.keys == []


def test_cancelled_remote_preserves_the_intent_and_single_use_hold(db):
    device = RequestDevice().prepared(db)
    def cancel():
        raise asyncio.CancelledError
    device.after_key = cancel
    request = device.requester(db)
    with pytest.raises(asyncio.CancelledError):
        request.request(after=device.now)
    with pytest.raises(RuntimeError):
        request.request(after=device.now)
    assert device.keys == ["DOWN"] and device.gate(db).otp_request_receipt(scope(db)) is None


def test_reentrant_request_cannot_add_a_second_generate(db):
    device = RequestDevice().prepared(db)
    request = device.requester(db)
    def reenter():
        with pytest.raises(RuntimeError, match="^tv_request_busy$"):
            request.request(after=device.now)
    device.after_key = reenter
    assert request.request(after=device.now).state == "otp_sent"
    assert device.keys == ["DOWN", "OK"]


@pytest.mark.parametrize("state", ["missing", "intent", "transport_acked"])
def test_provider_acceptance_requires_the_acknowledged_generate_not_only_earlier_typing(db, state):
    device = RequestDevice().prepared(db)
    gate, current = device.gate(db), scope(db)
    if state != "missing":
        gate.perform(current, "generate_otp", lambda: True)
        if state == "intent":
            db.intents.update_one({"action": "generate_otp"}, {"$set": {"state": "intent"}})
    assert gate.otp_request_receipt(current) is None
    if state == "transport_acked":
        assert gate.confirm_otp_request(current,
            observed_at=NOW + timedelta(seconds=device.now - 100),
            before_confirm=lambda: gate.require_owned(current)).state == "otp_sent"
        assert gate.otp_request_receipt(current).state == "otp_sent"
    else:
        with pytest.raises(RuntimeError):
            gate.confirm_otp_request(current,
                observed_at=NOW + timedelta(seconds=device.now - 100),
                before_confirm=lambda: gate.require_owned(current))
    assert device.keys == []


def test_provider_receipt_is_read_only_and_does_not_reprice_or_advance_a_job(db):
    device = RequestDevice().prepared(db)
    gate, current = device.gate(db), scope(db)
    gate.perform(current, "generate_otp", lambda: True)
    gate.confirm_otp_request(current,
        observed_at=NOW + timedelta(seconds=device.now - 100),
        before_confirm=lambda: gate.require_owned(current))
    before = list(db.intents.find())
    db.jobs.update_one({}, {"$set": {"state": "awaiting_customer_otp"}})
    assert gate.otp_request_receipt(current).state == "otp_sent"
    assert list(db.intents.find()) == before and device.keys == []


def delay_confirmation_ownership_read(monkeypatch, device, request, database, effect):
    """Delay the real backing read inside confirmation, not the receipt write.

    The method wrapper marks the boundary only; all actual journal validation,
    Mongo reads/CAS and controller behavior still execute unchanged.
    """
    confirming, delayed = [False], [False]
    original_confirm = request._journal.confirm_otp_request
    original_read = database.leases.find_one

    def mark_confirm(*args, **kwargs):
        confirming[0] = True
        return original_confirm(*args, **kwargs)

    def lease_read(*args, **kwargs):
        result = original_read(*args, **kwargs)
        if confirming[0] and not delayed[0]:
            delayed[0] = True
            effect()
        return result

    monkeypatch.setattr(request._journal, "confirm_otp_request", mark_confirm)
    monkeypatch.setattr(database.leases, "find_one", lease_read)


@pytest.mark.parametrize("change", ["stale", "cancel", "device_owner"])
def test_slow_final_ownership_read_cannot_persist_stale_or_revoked_acceptance(db, monkeypatch, change):
    device = RequestDevice().prepared(db)
    request = device.requester(db)

    def invalidate():
        if change == "stale":
            device.now += 2.1  # leases remain valid; the accepted picture does not
        elif change == "cancel":
            db.jobs.update_one({}, {"$set": {"customer_cancel_refund_pending": True}})
        else:
            db.leases.update_one({}, {"$set": {"owner": "other-worker"}})

    delay_confirmation_ownership_read(monkeypatch, device, request, db, invalidate)
    with pytest.raises(RuntimeError):
        request.request(after=device.now)
    assert device.keys == ["DOWN", "OK"]
    assert device.gate(db).otp_request_receipt(scope(db)) is None
    assert "provider_outcome" not in db.intents.find_one({"action": "generate_otp"})


def test_provider_receipt_keeps_observation_time_separate_from_recording_time(db, monkeypatch):
    device = RequestDevice().prepared(db)
    request = device.requester(db)
    delay_confirmation_ownership_read(monkeypatch, device, request, db,
                                     lambda: setattr(device, "now", device.now + .25))
    assert request.request(after=device.now).state == "otp_sent"
    record = db.intents.find_one({"action": "generate_otp"})
    observed = NOW + timedelta(seconds=device.reads[-1].observed_at - 100)
    assert record["provider_observed_at"] == observed
    assert record["provider_recorded_at"] >= observed + timedelta(seconds=.25)
