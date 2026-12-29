"""Offline number replacement through real journal, transport and screen parsers."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
import json
import re

import pytest

from tests.test_jio_tv_input import Device as Phone, POINTS
from tests.test_jio_tv_input_journal import db, scope, MOBILE, NOW
from tests.test_jio_tv_observer import scene
from tests.test_jio_tv_scene import Source
from workers.jio_tv_input import TvKeyTransport
from workers.jio_tv_input_journal import TvInputJournal


OLD = "9000100004"
TARGET = "9000100022"


def api():
    return import_module("workers.jio_tv_number_entry")


class KeypadPhone(Phone):
    def __init__(self, source):
        super().__init__()
        self.source = source
        self.batches = []
        self.miss_delete = False
        self.after_batch = lambda: None

    def shell(self, *args, timeout):
        if args[:4] != ("toybox", "timeout", "-s", "KILL"):
            return super().shell(*args, timeout=timeout)
        self.executions += 1
        self.before_execute()
        if self.fail:
            raise TimeoutError("private-device-error")
        taps = re.findall(r"Tap\((\d+),(\d+),35\)", self.script)
        keys = []
        missed = False
        for x, y in taps:
            point = int(x), int(y)
            if point == POINTS["RIGHT"]:
                self.source.cursor += 1
                keys.append("RIGHT")
            elif point == POINTS["LEFT"]:
                self.source.cursor -= 1
                keys.append("LEFT")
            else:
                assert point == POINTS["OK"]
                keys.append("OK")
                if self.source.cursor == 0:
                    if self.miss_delete and not missed:
                        missed = True
                    else:
                        self.source.entry = self.source.entry[:-1]
                else:
                    self.source.entry += str(self.source.cursor) if self.source.cursor != 10 else "0"
            assert 0 <= self.source.cursor <= 10
        self.batches.append(tuple(keys))
        self.source.now += .045 * len(taps)
        self.after_batch()
        return self.result if self.result is not None else (
            f"Events injected: {len(taps)*4}\n"
            ":Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n// Monkey finished")


class Editor(Source):
    def __init__(self):
        super().__init__()
        self.entry, self.cursor = OLD, 0
        self.reads = []
        self.mutate = lambda value: value
        self.phone_device = KeypadPhone(self)
        self.scene_reader = self.observer()
        self.guard_external = lambda: None

    def observe(self, *, after):
        self.image, self.words = scene("number", f"keypad:{self.cursor}", digits=self.entry)
        value = asyncio.run(self.scene_reader.observe(after=after))
        self.reads.append(value)
        return self.mutate(value)

    def make(self, database, *, decrypt=None):
        current = scope(database)
        gate = TvInputJournal(database.jobs, database.leases, database.intents,
            clock=lambda: NOW + timedelta(seconds=self.now - 100))
        transport = TvKeyTransport(self.phone_device, guard=lambda: gate.require_owned(current),
            clock=lambda: self.now, sleep=lambda seconds: setattr(self, "now", self.now + seconds))
        def decode(cipher):
            assert cipher == MOBILE
            return TARGET
        return api().TvNumberEntry(journal=gate, scope=current, decrypt_mobile=decrypt or decode,
            transport=transport, points=POINTS, observe=self.observe, guard=lambda: self.guard_external(),
            source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
            context="attempt", clock=lambda: self.now)


def test_real_composition_clears_known_number_observes_empty_then_types_exact_bound_target(db):
    source = Editor()
    initial_job = db.jobs.find_one()
    effects = []
    def before_execute():
        effects.append((source.entry, db.intents.find_one({"state": "intent"})["action"]))
    source.phone_device.before_execute = before_execute
    result = source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert effects == [(OLD, "clear_mobile"), ("", "enter_mobile")]
    assert source.phone_device.batches == [
        ("OK",) * 10,
        ("RIGHT",) * 9 + ("OK",) + ("LEFT", "OK") * 8 + ("RIGHT",) * 9 + ("OK",),
    ]  # hand-derived9..1 then0, no cursor reset/wrap
    assert result.editor.entry_digits == TARGET and result.editor.focus == "keypad:10"
    assert [value.editor.entry_digits for value in source.reads] == [OLD, "", "", TARGET]
    assert source.phone_device.executions == 2
    assert sorted(row["action"] for row in db.intents.find({"state": "transport_acked"})) == ["clear_mobile", "enter_mobile"]
    assert db.jobs.find_one() == initial_job  # no provider/order completion
    assert TARGET not in repr(result) and OLD not in repr(result)
    assert MOBILE not in json.dumps(list(db.intents.find()), default=str)
    assert not source.phone_device.local_path.exists()


@pytest.mark.parametrize("target", [None, "", "12345", "1234567890", "987654321O", "+919000100022", "９８７６５４３２１０"])
def test_scope_target_must_decrypt_to_an_exact_indian_mobile_before_any_intent_or_input(db, target):
    source = Editor()
    with pytest.raises(RuntimeError):
        source.make(db, decrypt=lambda cipher: target).replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


def test_decryption_failure_does_not_expose_private_payload_or_reserve_input(db):
    source = Editor()
    def failed(cipher):
        raise RuntimeError("private-payload-" + cipher)
    with pytest.raises(RuntimeError) as raised:
        source.make(db, decrypt=failed).replace(after=99.0, registered_mobile=OLD)
    assert "private-payload" not in str(raised.value) and MOBILE not in str(raised.value)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


def test_already_registered_target_is_not_treated_as_a_provider_success_or_retyped(db):
    source = Editor()
    source.entry = TARGET
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=TARGET)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


@pytest.mark.parametrize("entry,cursor", [("", 0), ("9000100005", 0), (OLD, 1)])
def test_initial_field_must_match_previously_verified_profile_at_delete(db, entry, cursor):
    source = Editor()
    source.entry, source.cursor = entry, cursor
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 0 and db.intents.count_documents({}) == 0


def test_a_missed_delete_never_types_over_a_nonempty_number(db):
    source = Editor()
    source.phone_device.miss_delete = True
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.entry == "7" and source.phone_device.executions == 1
    assert db.intents.count_documents({}) == 1 and db.intents.find_one()["state"] == "intent"


@pytest.mark.parametrize("patch", [{"entry_digits": None}, {"entry_digits": ""},
    {"entry_digits": "9000100023"}, {"focus": "keypad:9"}, {"tv_keyboard": None},
    {"outcome": "same_number"}])
def test_final_number_must_match_exact_target_and_cursor_not_just_transport_ack(db, patch):
    source = Editor()
    def mutate(value):
        if source.phone_device.executions == 2:
            return replace(value, editor=replace(value.editor, **patch))
        return value
    source.mutate = mutate
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 2
    assert db.intents.find_one({"action": "clear_mobile"})["state"] == "transport_acked"
    assert db.intents.find_one({"action": "enter_mobile"})["state"] == "intent"


def test_upload_delay_expiring_the_source_evidence_stops_before_any_physical_key(db):
    source = Editor()
    source.phone_device.after_push = lambda: setattr(source, "now", source.now + 2.1)
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.entry == OLD and source.phone_device.executions == 0
    assert db.intents.find_one()["state"] == "intent"


@pytest.mark.parametrize("change", ["cancel", "mobile_revision", "counter", "device_owner"])
def test_external_guard_ownership_change_after_upload_stops_before_dispatch(db, change):
    source = Editor()
    armed = [False]
    source.phone_device.after_push = lambda: armed.__setitem__(0, True)
    def external():
        if not armed[0]:
            return
        if change == "device_owner":
            db.leases.update_one({}, {"$set": {"owner": "other-worker"}})
        else:
            patch = {"cancel": {"customer_cancel_refund_pending": True},
                     "mobile_revision": {"mobile_ciphertext": "synthetic-other-encrypted-mobile"},
                     "counter": {"otp_expiry_requeues": 1}}[change]
            db.jobs.update_one({}, {"$set": patch})
    source.guard_external = external
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 0 and source.entry == OLD
    assert db.intents.find_one()["state"] == "intent"


def test_external_guard_delay_expiring_leases_after_upload_stops_before_dispatch(db):
    source = Editor()
    armed = [False]
    db.jobs.update_one({}, {"$set": {"lease_until": NOW + timedelta(seconds=.3)}})
    db.leases.update_one({}, {"$set": {"lease_until": NOW + timedelta(seconds=.3)}})
    source.phone_device.after_push = lambda: armed.__setitem__(0, True)
    def external():
        if armed[0]:
            source.now += .4  # frame still fresh, but both leases are now expired
    source.guard_external = external
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 0 and source.entry == OLD
    assert db.intents.find_one()["state"] == "intent"


@pytest.mark.parametrize("change", ["cancel", "mobile_revision", "device_owner"])
def test_external_guard_change_at_final_return_never_returns_a_cancelled_or_unowned_result(db, change):
    source = Editor()
    def external():
        if db.intents.count_documents({"state": "transport_acked"}) != 2:
            return
        if change == "device_owner":
            db.leases.update_one({}, {"$set": {"owner": "other-worker"}})
        elif change == "cancel":
            db.jobs.update_one({}, {"$set": {"customer_cancel_refund_pending": True}})
        else:
            db.jobs.update_one({}, {"$set": {"mobile_ciphertext": "synthetic-other-encrypted-mobile"}})
    source.guard_external = external
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 2
    assert db.intents.count_documents({"state": "transport_acked"}) == 2


@pytest.mark.parametrize("patch", [{"customer_cancel_refund_pending": True},
    {"mobile_ciphertext": "synthetic-other-encrypted-mobile"}, {"otp_expiry_requeues": 1},
    {"lease_owner": "other-worker"}, {"lease_until": NOW}])
def test_scope_change_after_clearing_prevents_typing_new_number(db, patch):
    source = Editor()
    source.phone_device.after_batch = lambda: db.jobs.update_one({}, {"$set": patch})
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 1 and source.entry == ""
    assert db.intents.count_documents({}) == 1 and db.intents.find_one()["state"] == "intent"


def test_uncertain_clear_ack_is_not_retried_or_followed_by_typing(db):
    source = Editor()
    source.phone_device.result = "Events injected: 4\n// Monkey finished"
    entry = source.make(db)
    with pytest.raises(RuntimeError):
        entry.replace(after=99.0, registered_mobile=OLD)
    with pytest.raises(api().TvNumberEntryError, match="^tv_number_entry_held$"):
        entry.replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 1 and db.intents.find_one()["state"] == "intent"


def test_new_instance_cannot_replay_even_if_someone_restores_old_screen(db):
    source = Editor()
    source.make(db).replace(after=99.0, registered_mobile=OLD)
    source.entry, source.cursor = OLD, 0
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=source.now, registered_mobile=OLD)
    assert source.phone_device.executions == 2 and db.intents.count_documents({}) == 2


def test_reentrant_call_is_busy_and_cannot_interleave_a_second_clear(db):
    source = Editor()
    entry = source.make(db)
    def reenter():
        with pytest.raises(api().TvNumberEntryError, match="^tv_number_entry_busy$"):
            entry.replace(after=99.0, registered_mobile=OLD)
    source.phone_device.before_execute = reenter
    entry.replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 2


def test_cancellation_during_input_keeps_intent_and_instance_held(db):
    source = Editor()
    def cancel():
        raise asyncio.CancelledError()
    source.phone_device.before_execute = cancel
    entry = source.make(db)
    with pytest.raises(asyncio.CancelledError):
        entry.replace(after=99.0, registered_mobile=OLD)
    with pytest.raises(api().TvNumberEntryError, match="^tv_number_entry_held$"):
        entry.replace(after=99.0, registered_mobile=OLD)
    assert source.phone_device.executions == 1 and db.intents.find_one()["state"] == "intent"
