"""Synthetic OTP replacement; no live accounts, codes, device or provider calls."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
from io import BytesIO
import json

from PIL import Image, ImageDraw, ImageFont
import pytest

from tests.test_jio_tv_input import POINTS
from tests.test_jio_tv_input_journal import db, scope, NOW, OTP
from tests.test_jio_tv_number_entry import Editor
from tests.test_jio_tv_observer import scene
from workers.jio_tv_input import TvKeyTransport
from workers.jio_tv_input_journal import TvInputJournal


CODE = "654320"
OLD_CODE = "123456"


def api():
    return import_module("workers.jio_tv_otp_entry")


class OtpEditor(Editor):
    def __init__(self):
        super().__init__()
        self.entry, self.outcome = OLD_CODE, "otp_sent"
        self.bad_clear = False

    def observe(self, *, after):
        toast = {"otp_rejected": "Authentication failed", "otp_expired": "OTP has expired"}.get(self.outcome)
        self.image, self.words = scene("otp", f"keypad:{self.cursor}", digits=self.entry,
                                      toast=toast, loading=self.outcome == "loading")
        # The tiny default PIL font joins some adjacent digits in its natural
        # kerning (e.g. a trailing zero). Use explicit separated TV-like glyphs;
        # never weaken the real parser's independent completeness/ambiguity gate.
        with Image.open(BytesIO(self.image)) as original:
            picture = original.convert("RGB")
            draw = ImageDraw.Draw(picture)
            draw.rectangle((333, 270, 880, 338), fill=(51, 57, 66))
            for index, digit in enumerate(self.entry):
                draw.text((358 + index * 12, 295), digit,
                          font=ImageFont.load_default(size=12), fill="white")
            output = BytesIO()
            picture.save(output, "PNG")
            self.image = output.getvalue()
            picture.close()
        value = asyncio.run(self.scene_reader.observe(after=after))
        self.reads.append(value)
        return self.mutate(value)

    def gate(self, database):
        return TvInputJournal(database.jobs, database.leases, database.intents,
            clock=lambda: NOW + timedelta(seconds=self.now - 100))

    def prepared(self, database, *, accepted=True):
        # Real journal methods create the preceding synthetic request receipt.
        # Physical causal Generate has its own real-stack tests in Task14.
        gate, current = self.gate(database), scope(database)
        gate.perform(current, "generate_otp", lambda: True)
        if accepted:
            gate.confirm_otp_request(current, observed_at=NOW,
                                     before_confirm=lambda: gate.require_owned(current))
        database.jobs.update_one({}, {"$set": {"state": "ready_verify_otp",
            "otp_generation": 3, "otp_ciphertext": OTP, "otp_request_confirmed": True}})
        return self

    def make(self, database, *, decrypt=None):
        gate, current = self.gate(database), scope(database)
        transport = TvKeyTransport(self.phone_device,
            guard=lambda: gate.require_owned(current, confirmed_otp=True),
            clock=lambda: self.now, sleep=lambda seconds: setattr(self, "now", self.now + seconds))
        def decode(cipher):
            assert cipher == OTP or cipher == "synthetic-new-encrypted-code"
            return CODE
        return api().TvOtpEntry(journal=gate, scope=current, decrypt_otp=decrypt or decode,
            transport=transport, points=POINTS, observe=self.observe, guard=lambda: self.guard_external(),
            source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
            context="attempt", clock=lambda: self.now)


def test_exact_accepted_request_generation_bridges_to_owned_verify_and_replaces_observed_code(db):
    source = OtpEditor().prepared(db)
    before = db.jobs.find_one()
    pending = []
    source.phone_device.before_execute = lambda: pending.append(db.intents.find_one({"state": "intent"})["action"])
    result = source.make(db).replace(after=99.0)
    assert pending == ["clear_otp", "enter_otp"]
    assert source.phone_device.batches == [
        ("OK",) * 6,
        ("RIGHT",) * 6 + ("OK",) + ("LEFT", "OK") * 4 + ("RIGHT",) * 8 + ("OK",),
    ]  # hand-derived6->5->4->3->2->0, no cursor reset/wrap
    assert [value.editor.entry_digits for value in source.reads] == [OLD_CODE, "", "", CODE]
    assert result.editor.entry_digits == CODE and result.editor.focus == "keypad:10"
    assert db.jobs.find_one() == before  # no Submit/provider success/job transition
    assert CODE not in repr(result) and CODE not in json.dumps(list(db.intents.find()), default=str)
    assert not source.phone_device.local_path.exists()


def test_initially_empty_field_is_reobserved_without_a_delete_batch(db):
    source = OtpEditor().prepared(db)
    source.entry = ""
    source.make(db).replace(after=99.0)
    assert len(source.phone_device.batches) == 1
    assert [value.editor.entry_digits for value in source.reads] == ["", "", "", CODE]
    assert source.gate(db).receipt(scope(db), "clear_otp").state == "transport_acked"


@pytest.mark.parametrize("patch", [
    {"otp_request_confirmed": False}, {"otp_request_confirmed": 1}, {"otp_generation": 2},
    {"otp_generation": 4}, {"otp_generation": 0}, {"otp_expiry_requeues": 1},
    {"mobile_ciphertext": "synthetic-other-mobile-cipher"}, {"cycle_number": 1},
])
def test_wrong_or_unconfirmed_request_revision_cannot_authorize_any_otp_input(db, patch):
    source = OtpEditor().prepared(db)
    db.jobs.update_one({}, {"$set": patch})
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0
    assert db.intents.count_documents({"action": {"$in": ["clear_otp", "enter_otp"]}}) == 0


def test_transport_ack_or_visible_old_banner_without_provider_acceptance_is_not_a_challenge(db):
    source = OtpEditor().prepared(db, accepted=False)
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0


@pytest.mark.parametrize("code", [None, "", "12345", "1234567", "12 3456", "１２３４５６", 123456])
def test_only_exact_six_ascii_digits_can_be_decrypted_from_current_verify_scope(db, code):
    source = OtpEditor().prepared(db)
    with pytest.raises(RuntimeError) as raised:
        source.make(db, decrypt=lambda cipher: code).replace(after=99.0)
    assert OTP not in str(raised.value) and source.phone_device.executions == 0


@pytest.mark.parametrize("outcome", ["otp_expired", "loading"])
def test_expired_or_loading_otp_screen_never_clears_or_types(db, outcome):
    source = OtpEditor().prepared(db)
    source.outcome = outcome
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0


@pytest.mark.parametrize("patch", [
    {"entry_digits": None}, {"entry_digits": "12345"}, {"focus": "submit"},
    {"outcome": "unknown"}, {"tv_keyboard": None},
])
def test_unknown_partial_or_wrong_focus_field_is_not_a_safe_replacement_start(db, patch):
    source = OtpEditor().prepared(db)
    source.mutate = lambda value: replace(value, editor=replace(value.editor, **patch))
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0


def test_failed_delete_does_not_type_over_old_code_or_request_a_resend(db):
    source = OtpEditor().prepared(db)
    source.phone_device.miss_delete = True
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.batches == [("OK",) * 6]
    assert source.entry == "1"
    assert db.intents.count_documents({"action": "enter_otp"}) == 0


@pytest.mark.parametrize("change", ["cancel", "otp", "confirmed", "device", "stale"])
def test_revocation_during_transport_preparation_stops_before_dispatch(db, change):
    source = OtpEditor().prepared(db)
    def revoke():
        if change == "stale":
            source.now += 2.1
        elif change == "device":
            db.leases.update_one({}, {"$set": {"owner": "other-worker"}})
        else:
            patch = {"cancel": {"customer_cancel_refund_pending": True},
                     "otp": {"otp_ciphertext": "synthetic-other-otp-cipher"},
                     "confirmed": {"otp_request_confirmed": False}}[change]
            db.jobs.update_one({}, {"$set": patch})
    source.phone_device.after_push = revoke
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0


def test_rejected_code_correction_changes_only_verify_payload_not_accepted_challenge(db):
    source = OtpEditor().prepared(db)
    source.outcome = "otp_rejected"
    source.make(db).replace(after=99.0)
    db.jobs.update_one({}, {"$set": {"otp_ciphertext": "synthetic-new-encrypted-code"}})
    source.cursor = 0  # separately qualified navigation to Delete, not a blind Back
    source.make(db).replace(after=source.now)
    assert db.jobs.find_one()["otp_generation"] == 3
    assert db.intents.count_documents({"action": "generate_otp"}) == 1
    assert db.intents.count_documents({"action": "enter_otp"}) == 2
    assert db.intents.count_documents({"action": {"$in": ["resend_otp", "submit_otp"]}}) == 0


def test_lost_clear_ack_holds_same_payload_after_restart_without_replay(db):
    source = OtpEditor().prepared(db)
    source.phone_device.result = "unknown ACK"
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    executed = source.phone_device.executions
    source.phone_device.result = None
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=source.now)
    assert source.phone_device.executions == executed == 1


def test_reentrant_or_cancelled_attempt_never_replays_typing(db):
    source = OtpEditor().prepared(db)
    entry = source.make(db)
    def cancel():
        with pytest.raises(RuntimeError):
            entry.replace(after=source.now)
        raise asyncio.CancelledError
    source.phone_device.after_batch = cancel
    with pytest.raises(asyncio.CancelledError):
        entry.replace(after=99.0)
    with pytest.raises(RuntimeError):
        entry.replace(after=source.now)
    assert source.phone_device.executions == 1


def test_actual_causal_generate_receipt_is_consumed_after_real_generation_transition(db):
    from tests.test_jio_tv_request import RequestDevice
    request_source = RequestDevice().prepared(db)
    assert request_source.requester(db).request(after=request_source.now).state == "otp_sent"
    db.jobs.update_one({}, {"$set": {"state": "ready_verify_otp", "otp_generation": 3,
        "otp_ciphertext": OTP, "otp_request_confirmed": True}})
    source = OtpEditor()
    source.now = request_source.now
    result = source.make(db).replace(after=source.now)
    assert result.editor.entry_digits == CODE
    assert request_source.keys == ["DOWN", "OK"]
    assert db.intents.count_documents({"action": "generate_otp"}) == 1


def test_another_jobs_confirmation_cannot_be_adopted(db):
    source = OtpEditor().prepared(db)
    other = db.jobs.find_one()
    db.jobs.delete_one({"_id": other["_id"]})
    other["_id"] = "other-synthetic-job"
    db.jobs.insert_one(other)
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0


@pytest.mark.parametrize("layer", ["source", "phone_ime"])
def test_real_paired_reader_rejects_wrong_source_or_open_phone_keyboard(db, layer):
    source = OtpEditor().prepared(db)
    if layer == "source":
        source.capture_mutation = lambda frame: replace(frame, source_uuid="replaced-source")
    else:
        source.phone_mutation = lambda sample: replace(sample, keyboard=True)
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0


@pytest.mark.parametrize("change", ["cancel", "confirmed", "stale", "false_guard"])
def test_external_guard_cannot_carry_old_ownership_or_picture_into_clear(db, change):
    source = OtpEditor().prepared(db)
    def guard():
        if change == "false_guard":
            return False
        if change == "stale":
            source.now += 2.1
        else:
            field = "customer_cancel_refund_pending" if change == "cancel" else "otp_request_confirmed"
            db.jobs.update_one({}, {"$set": {field: change == "cancel"}})
    source.guard_external = guard
    with pytest.raises(RuntimeError):
        source.make(db).replace(after=99.0)
    assert source.phone_device.executions == 0


def test_receipt_age_alone_does_not_invent_expiry_or_force_another_request(db):
    source = OtpEditor().prepared(db)
    source.now += 360
    for collection in (db.jobs, db.leases):
        collection.update_one({}, {"$set": {"lease_until": NOW + timedelta(hours=1)}})
    result = source.make(db).replace(after=source.now)
    assert result.editor.entry_digits == CODE
    assert db.intents.count_documents({"action": "generate_otp"}) == 1
    assert db.intents.count_documents({"action": "resend_otp"}) == 0
