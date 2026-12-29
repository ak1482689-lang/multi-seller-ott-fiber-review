"""Synthetic Submit/result/Profile through real entry, scene parser and journal."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
from io import BytesIO
import json

from PIL import Image, ImageDraw, ImageFont
import mongomock
from pymongo.errors import AutoReconnect
import pytest

from tests.test_jio_tv_input_journal import db, scope, NOW, MOBILE, OTP
from tests.test_jio_tv_otp_entry import OtpEditor, CODE
from tests.test_jio_tv_number_entry import TARGET, OLD
from tests.test_jio_tv_observer import scene
from tests.test_jio_tv_location import scene as native_scene
from tests.test_jio_tv_request import ProviderWrite
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_observer import TvWord, parse_tv_screen


def api():
    return import_module("workers.jio_tv_verify")


def success_scene(*, outline=True, extra=False):
    picture = Image.new("RGB", (1280, 720), (27, 27, 27))
    draw = ImageDraw.Draw(picture)
    draw.rectangle((651, 363, 790, 411), fill=(0, 104, 255))
    if outline:
        draw.rectangle((640, 354, 799, 419), outline=(39, 80, 170), width=3)
    if extra:
        draw.rectangle((500, 550, 780, 610), outline=(39, 80, 170), width=3)
    output = BytesIO()
    picture.save(output, "PNG")
    picture.close()
    return output.getvalue(), [TvWord("Update registered mobile number", 185, 60, 480, 30),
        TvWord("Registered mobile number updated successfully", 444, 268, 500, 22)]


def test_success_requires_the_single_demonstrated_outline_not_blue_fill_or_extra_focus():
    image, words = success_scene()
    readout = parse_tv_screen(image, words)
    assert (readout.page, readout.focus, readout.outcome, readout.tv_keyboard) == (
        "success", "confirm", "updated", False)
    for options in ({"outline": False}, {"extra": True}):
        image, words = success_scene(**options)
        assert parse_tv_screen(image, words).focus == "unknown"


class VerifyDevice(OtpEditor):
    def __init__(self):
        super().__init__()
        self.page, self.focus = "otp", "keypad"
        self.result, self.profile = "success", TARGET
        self.keys, self.loading_reads, self.stale_reads = [], 0, 0
        self.after_key, self.prepare_key = lambda: None, lambda: None
        self.fail_at, self.ack, self.freeze = None, None, False
        self.success_outline, self.success_extra = True, False

    def observe(self, *, after):
        if self.page == "otp" and self.focus == "keypad":
            value = super().observe(after=after)
        else:
            if self.page == "profile":
                self.image, self.words = native_scene("profile", number="+91" + self.profile)
            elif self.page == "success":
                self.image, self.words = success_scene(outline=self.success_outline, extra=self.success_extra)
            else:
                toast = {"otp_rejected": "Authentication failed", "otp_expired": "OTP has expired"}.get(self.outcome)
                self.image, self.words = scene("otp", "submit", digits=self.entry,
                    toast=toast, loading=self.page == "loading")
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
            value = self.mutate(value)
        if self.page == "loading":
            self.loading_reads -= 1
            if self.loading_reads == 0:
                self._result()
        if self.stale_reads:
            self.stale_reads -= 1
            if self.stale_reads == 0:
                self.outcome = "otp_sent"
        return value

    def _result(self):
        self.page = "success" if self.result == "success" else "otp"
        self.outcome = self.result if self.page == "otp" else "updated"

    def remote(self, key, *, before_dispatch):
        self.prepare_key()
        before_dispatch()
        assert self.database.intents.find_one({"action": "submit_otp", "state": "intent"})
        self.keys.append(key)
        if not self.freeze:
            if key == "DOWN":
                assert self.page == "otp" and self.focus == "keypad"
                self.focus = "submit"
            elif self.page == "success":
                assert key == "OK"
                self.page = "profile"
            else:
                assert self.page == "otp" and self.focus == "submit" and key == "OK"
                if self.loading_reads:
                    self.page = "loading"
                else:
                    self._result()
        self.now += .05
        self.after_key()
        if self.fail_at == len(self.keys):
            raise TimeoutError("private " + CODE + TARGET)
        return self.ack

    def ready(self, database):
        self.database = database
        self.prepared(database)
        self.make(database).replace(after=99.0)
        return self

    def verifier(self, database, *, store=None, **overrides):
        gate = TvInputJournal(database.jobs, database.leases,
            database.intents if store is None else store,
            clock=lambda: NOW + timedelta(seconds=self.now - 100))
        options = dict(journal=gate, scope=scope(database), decrypt_otp=lambda cipher: CODE if cipher == OTP else None,
            decrypt_mobile=lambda cipher: TARGET if cipher == MOBILE else None,
            observe=self.observe, remote=self.remote, guard=lambda: self.guard_external(),
            source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
            context="attempt", clock=lambda: self.now,
            utc_clock=lambda: NOW + timedelta(seconds=self.now - 100))
        options.update(overrides)
        return api().TvOtpVerifier(**options)


def test_submit_has_one_intent_and_requires_exact_profile_before_verified_receipt(db):
    device = VerifyDevice().ready(db)
    before = db.jobs.find_one()
    receipt = device.verifier(db).verify(after=device.now)
    assert device.keys == ["DOWN", "OK", "OK"]
    assert receipt.state == "number_verified"
    row = db.intents.find_one({"action": "submit_otp"})
    assert row["state"] == "transport_acked" and row["provider_outcome"] == "number_verified"
    assert device.gate(db).otp_submit_receipt(scope(db)).state == "number_verified"
    assert db.jobs.find_one() == before
    raw = json.dumps(list(db.intents.find()), default=str) + repr(receipt)
    assert all(private not in raw for private in (CODE, TARGET, MOBILE, OTP))


@pytest.mark.parametrize("outcome", ["otp_rejected", "otp_expired"])
def test_explicit_fresh_rejection_and_expiry_are_distinct_without_resend_or_confirmation(db, outcome):
    device = VerifyDevice().ready(db)
    device.result, device.loading_reads = outcome, 2
    assert device.verifier(db).verify(after=device.now).state == outcome
    assert device.keys == ["DOWN", "OK"]
    assert db.intents.count_documents({"action": "resend_otp"}) == 0


def test_persistent_old_rejection_never_causes_a_new_submit_or_fresh_rejection_result(db):
    device = VerifyDevice().ready(db)
    device.outcome = "otp_rejected"
    with pytest.raises(RuntimeError):
        device.verifier(db, max_reads=2).verify(after=device.now)
    assert device.keys == [] and db.intents.count_documents({"action": "submit_otp"}) == 0


def test_old_rejection_must_clear_before_causal_down_then_new_rejection_can_be_reported(db):
    device = VerifyDevice().ready(db)
    device.outcome, device.stale_reads, device.result = "otp_rejected", 2, "otp_rejected"
    assert device.verifier(db).verify(after=device.now).state == "otp_rejected"
    assert device.keys == ["DOWN", "OK"]


@pytest.mark.parametrize("missing", ["clear_otp", "enter_otp", "generate_otp"])
def test_submit_requires_exact_entry_receipts_and_accepted_challenge(db, missing):
    device = VerifyDevice().ready(db)
    db.intents.delete_one({"action": missing})
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == []


@pytest.mark.parametrize("patch", [{"entry_digits": "123456"}, {"focus": "submit"},
    {"outcome": "otp_expired"}, {"tv_keyboard": None}, {"entry_digits": None}])
def test_unqualified_initial_code_focus_or_expired_state_cannot_submit(db, patch):
    device = VerifyDevice().ready(db)
    device.mutate = lambda value: replace(value, editor=replace(value.editor, **patch))
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == []


@pytest.mark.parametrize("initial", ["success", "profile"])
def test_old_success_or_profile_cannot_be_adopted_as_this_submit(db, initial):
    device = VerifyDevice().ready(db)
    device.page = initial
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == []


@pytest.mark.parametrize("profile", [OLD, "9000100023"])
def test_success_popup_without_the_exact_profile_number_never_verifies(db, profile):
    device = VerifyDevice().ready(db)
    device.profile = profile
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == ["DOWN", "OK", "OK"]
    assert device.gate(db).otp_submit_receipt(scope(db)) is None


@pytest.mark.parametrize("options", [{"success_outline": False}, {"success_extra": True}])
def test_unknown_or_competing_success_focus_never_sends_dismiss_ok(db, options):
    device = VerifyDevice().ready(db)
    for key, value in options.items():
        setattr(device, key, value)
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == ["DOWN", "OK"]


@pytest.mark.parametrize("change", ["cancel", "confirmed", "otp", "lease", "stale"])
def test_preparation_revocation_cannot_carry_an_old_scope_or_picture_into_dispatch(db, change):
    device = VerifyDevice().ready(db)
    def invalidate():
        if change == "stale":
            device.now += 2.1
        elif change == "lease":
            db.leases.update_one({}, {"$set": {"owner": "other-worker"}})
        else:
            patch = {"cancel": {"customer_cancel_refund_pending": True},
                "confirmed": {"otp_request_confirmed": False}, "otp": {"otp_ciphertext": "other-code"}}[change]
            db.jobs.update_one({}, {"$set": patch})
    device.prepare_key = invalidate
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == []


@pytest.mark.parametrize("boundary", [1, 2, 3])
def test_lost_ack_holds_across_restart_without_repeating_submit_or_dismiss(db, boundary):
    device = VerifyDevice().ready(db)
    device.fail_at = boundary
    with pytest.raises(RuntimeError) as raised:
        device.verifier(db).verify(after=device.now)
    assert CODE not in str(raised.value) and TARGET not in str(raised.value)
    keys = list(device.keys)
    device.page, device.focus, device.outcome = "otp", "keypad", "otp_sent"
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == keys and len(keys) == boundary


def test_loading_exhaustion_does_not_retry_submit(db):
    device = VerifyDevice().ready(db)
    device.loading_reads = 20
    with pytest.raises(RuntimeError):
        device.verifier(db, max_reads=2).verify(after=device.now)
    assert device.keys == ["DOWN", "OK"]


@pytest.mark.parametrize("change", ["source", "phone", "stale", "cancel"])
def test_scene_or_scope_change_after_down_stops_before_submit_ok(db, change):
    device = VerifyDevice().ready(db)
    def mutate(value):
        if not device.keys:
            return value
        if change == "source":
            return replace(value, source_uuid="other-source")
        if change == "phone":
            return replace(value, phone=replace(value.phone, keyboard=True))
        if change == "stale":
            device.now += 2.1
        else:
            db.jobs.update_one({}, {"$set": {"customer_cancelled_at": NOW}})
        return value
    device.mutate = mutate
    with pytest.raises(RuntimeError):
        device.verifier(db).verify(after=device.now)
    assert device.keys == ["DOWN"]


@pytest.mark.parametrize("effect", ["lost_ack", "cancel", "stale"])
def test_provider_write_uncertainty_cannot_return_success_or_replay(db, effect):
    device = VerifyDevice().ready(db)
    def interrupt():
        if effect == "lost_ack":
            raise AutoReconnect("private " + CODE)
        if effect == "cancel":
            db.jobs.update_one({}, {"$set": {"state": "cancelled"}})
        else:
            device.now += 2.1
    with pytest.raises(RuntimeError):
        device.verifier(db, store=ProviderWrite(db.intents, interrupt)).verify(after=device.now)
    assert device.keys == ["DOWN", "OK", "OK"]


@pytest.mark.parametrize("effect", ["stale", "cancel", "delay"])
def test_final_ownership_io_is_followed_by_current_scope_and_scene_check(db, monkeypatch, effect):
    device = VerifyDevice().ready(db)
    verifier = device.verifier(db)
    confirming, delayed = [False], [False]
    confirm, lease_read = verifier._journal.confirm_otp_submit, db.leases.find_one
    def mark(*args, **kwargs):
        confirming[0] = True
        return confirm(*args, **kwargs)
    def read(*args, **kwargs):
        result = lease_read(*args, **kwargs)
        if confirming[0] and not delayed[0]:
            delayed[0] = True
            if effect == "cancel":
                db.jobs.update_one({}, {"$set": {"customer_cancel_refund_pending": True}})
            else:
                device.now += 2.1 if effect == "stale" else .25
        return result
    monkeypatch.setattr(verifier._journal, "confirm_otp_submit", mark)
    monkeypatch.setattr(db.leases, "find_one", read)
    if effect == "delay":
        assert verifier.verify(after=device.now).state == "number_verified"
        row = db.intents.find_one({"action": "submit_otp"})
        observed = NOW + timedelta(seconds=device.reads[-1].observed_at - 100)
        assert row["provider_observed_at"] == observed
        assert row["provider_recorded_at"] >= observed + timedelta(seconds=.25)
    else:
        with pytest.raises(RuntimeError):
            verifier.verify(after=device.now)
        assert "provider_outcome" not in db.intents.find_one({"action": "submit_otp"})


def test_cancelled_and_reentrant_controller_cannot_interleave_or_replay(db):
    device = VerifyDevice().ready(db)
    verifier = device.verifier(db)
    def cancel():
        with pytest.raises(RuntimeError, match="^tv_verify_busy$"):
            verifier.verify(after=device.now)
        raise asyncio.CancelledError
    device.after_key = cancel
    with pytest.raises(asyncio.CancelledError):
        verifier.verify(after=device.now)
    with pytest.raises(RuntimeError, match="^tv_verify_held$"):
        verifier.verify(after=device.now)
    assert device.keys == ["DOWN"]


@pytest.mark.parametrize("aware", [False, True])
def test_bson_datetime_decoding_preserves_factual_receipt_without_replaying_input(db, aware):
    database = mongomock.MongoClient(tz_aware=aware).db
    database.jobs.insert_one(db.jobs.find_one())
    database.leases.insert_one(db.leases.find_one())
    device = VerifyDevice().ready(database)
    assert device.verifier(database).verify(after=device.now).state == "number_verified"
    saved = database.intents.find_one({"action": "submit_otp"})
    assert (saved["provider_observed_at"].tzinfo is not None) is aware
    assert device.gate(database).otp_submit_receipt(scope(database)).state == "number_verified"
    assert device.keys == ["DOWN", "OK", "OK"]
