"""Synthetic verified Profile -> Settings -> Apps, never a physical action."""
import asyncio
from dataclasses import replace
from importlib import import_module

import pytest

from tests.test_jio_tv_input_journal import db, scope, NOW
from tests.test_jio_tv_location import scene as native_scene
from tests.test_jio_tv_number_entry import OLD, TARGET
from tests.test_jio_tv_verify import VerifyDevice


def api():
    return import_module("workers.jio_tv_apps_return")


class ReturnDevice(VerifyDevice):
    def __init__(self):
        super().__init__()
        self.middle = "profile_tile"
        self.aha_selected = True

    def observe(self, *, after):
        if self.page in {"profile_tile", "settings", "apps", "home"}:
            self.image, self.words = native_scene(self.page, aha_selected=self.aha_selected)
            value = asyncio.run(self.scene_reader.observe(after=after))
            self.reads.append(value)
            return self.mutate(value)
        return super().observe(after=after)

    def remote(self, key, *, before_dispatch):
        if key != "BACK":
            return super().remote(key, before_dispatch=before_dispatch)
        self.prepare_key()
        before_dispatch()
        assert self.database.intents.find_one({"action": "return_apps", "state": "intent"})
        self.keys.append(key)
        if not self.freeze:
            assert self.page in {"profile", "settings", "profile_tile"}
            self.page = self.middle if self.page == "profile" else "apps"
        self.now += .05
        self.after_key()
        if self.fail_at == len(self.keys):
            raise TimeoutError("private " + TARGET)
        return self.ack

    def seeded(self, database):
        self.database = database
        self.prepared(database)
        gate, current = self.gate(database), scope(database)
        # Seed trusted upstream result with actual journal methods. Submit's
        # complete physical-port chain is separately exercised in one case below.
        gate.perform(current, "submit_otp", lambda: True)
        gate.confirm_otp_submit(current, outcome="number_verified", observed_at=NOW,
            before_confirm=lambda: gate.require_owned(current, confirmed_otp=True))
        self.page = "profile"
        return self

    def returner(self, database):
        return api().TvAppsReturn(journal=self.gate(database), scope=scope(database),
            decrypt_mobile=lambda cipher: TARGET, observe=self.observe, remote=self.remote,
            guard=lambda: self.guard_external(), source_session="obs-session", source_uuid="source-uuid",
            phone_session="phone-session", context="attempt", clock=lambda: self.now)


@pytest.mark.parametrize("middle", ["profile_tile", "settings"])
def test_verified_target_returns_via_two_observed_back_keys_to_fresh_aha(db, middle):
    device = ReturnDevice().seeded(db)
    device.middle = middle
    before = db.jobs.find_one()
    result = device.returner(db).restore(after=device.now)
    assert device.keys == ["BACK", "BACK"]
    assert (result.native.page, result.native.focus, result.native.aha_ready) == (
        "applications_list", "aha", True)
    assert result.source_uuid == "source-uuid" and result.context == "attempt"
    assert result.started_at > device.reads[-2].observed_at
    assert device.gate(db).receipt(scope(db), "return_apps").state == "transport_acked"
    assert db.jobs.find_one() == before and TARGET not in repr(result)


def test_actual_submit_profile_readback_connects_to_return_without_repeating_submit(db):
    device = ReturnDevice().ready(db)
    assert device.verifier(db).verify(after=device.now).state == "number_verified"
    assert device.returner(db).restore(after=device.now).native.aha_ready
    assert device.keys == ["DOWN", "OK", "OK", "BACK", "BACK"]
    assert db.intents.count_documents({"action": "submit_otp"}) == 1


@pytest.mark.parametrize("outcome", [None, "otp_rejected", "otp_expired"])
def test_missing_or_nonverified_submit_receipt_cannot_leave_profile(db, outcome):
    device = ReturnDevice().seeded(db)
    if outcome is None:
        db.intents.update_one({"action": "submit_otp"}, {"$unset": {"provider_outcome": ""}})
    else:
        db.intents.update_one({"action": "submit_otp"}, {"$set": {"provider_outcome": outcome}})
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == [] and db.intents.count_documents({"action": "return_apps"}) == 0


@pytest.mark.parametrize("page", ["apps", "settings", "success", "home"])
def test_old_apps_or_other_page_cannot_replace_causal_profile_start(db, page):
    device = ReturnDevice().seeded(db)
    device.page = page
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == []


def test_different_current_profile_number_cannot_leave_before_exact_target_confirmation(db):
    device = ReturnDevice().seeded(db)
    device.profile = OLD
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == []


@pytest.mark.parametrize("failure", ["frozen", "wrong_middle", "wrong_aha"])
def test_unexpected_back_result_never_blindly_continues_or_establishes_aha(db, failure):
    device = ReturnDevice().seeded(db)
    device.freeze = failure == "frozen"
    device.middle = "home" if failure == "wrong_middle" else "profile_tile"
    device.aha_selected = failure != "wrong_aha"
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == (["BACK", "BACK"] if failure == "wrong_aha" else ["BACK"])


@pytest.mark.parametrize("boundary", [1, 2])
def test_uncertain_back_ack_never_replays_after_new_instance_or_owner(db, boundary):
    device = ReturnDevice().seeded(db)
    device.fail_at = boundary
    with pytest.raises(RuntimeError) as raised:
        device.returner(db).restore(after=device.now)
    assert TARGET not in str(raised.value)
    keys = list(device.keys)
    device.page = "profile"
    db.jobs.update_one({}, {"$set": {"lease_owner": "new-owner", "device_fencing_token": 8}})
    db.leases.update_one({}, {"$set": {"owner": "new-owner", "fencing_token": 8}})
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == keys and len(keys) == boundary


@pytest.mark.parametrize("change", ["cancel", "revision", "counter", "confirmed", "owner", "stale"])
def test_preparation_scope_or_freshness_loss_stops_before_first_back(db, change):
    device = ReturnDevice().seeded(db)
    def invalidate():
        if change == "stale":
            device.now += 2.1
        elif change == "owner":
            db.leases.update_one({}, {"$set": {"owner": "other-worker"}})
        else:
            patch = {"cancel": {"customer_cancel_refund_pending": True},
                "revision": {"mobile_ciphertext": "another-cipher"},
                "counter": {"otp_expiry_requeues": 1}, "confirmed": {"otp_request_confirmed": False}}[change]
            db.jobs.update_one({}, {"$set": patch})
    device.prepare_key = invalidate
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == []


@pytest.mark.parametrize("change", ["source", "phone_ime", "stale", "cancel"])
def test_changed_intermediate_scene_or_scope_never_sends_second_back(db, change):
    device = ReturnDevice().seeded(db)
    def mutate(value):
        if not device.keys:
            return value
        if change == "source":
            return replace(value, source_uuid="wrong-source")
        if change == "phone_ime":
            return replace(value, phone=replace(value.phone, keyboard=True))
        if change == "stale":
            device.now += 2.1
        else:
            db.jobs.update_one({}, {"$set": {"customer_cancelled_at": NOW}})
        return value
    device.mutate = mutate
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == ["BACK"]


def test_final_external_guard_cannot_return_cancelled_aha_after_transport_ack(db):
    device = ReturnDevice().seeded(db)
    def guard():
        if db.intents.count_documents({"action": "return_apps", "state": "transport_acked"}):
            db.jobs.update_one({}, {"$set": {"customer_cancel_refund_pending": True}})
    device.guard_external = guard
    with pytest.raises(RuntimeError):
        device.returner(db).restore(after=device.now)
    assert device.keys == ["BACK", "BACK"]


def test_reentrant_cancellation_holds_without_duplicate_back(db):
    device = ReturnDevice().seeded(db)
    controller = device.returner(db)
    def cancel():
        with pytest.raises(RuntimeError, match="^tv_apps_return_busy$"):
            controller.restore(after=device.now)
        raise asyncio.CancelledError
    device.after_key = cancel
    with pytest.raises(asyncio.CancelledError):
        controller.restore(after=device.now)
    with pytest.raises(RuntimeError, match="^tv_apps_return_held$"):
        controller.restore(after=device.now)
    assert device.keys == ["BACK"]
