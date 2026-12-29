"""Real local-controller composition on synthetic hierarchy/screens only."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
import json

from pymongo.errors import AutoReconnect
import pytest

from tests.test_jio_tv_input import POINTS
from tests.test_jio_tv_input_journal import db, scope, NOW, MOBILE
from tests.test_jio_tv_location import scene as native_scene
from tests.test_jio_tv_number_entry import OLD, TARGET
from tests.test_jio_tv_phone import hierarchy
from tests.test_jio_tv_request import RequestDevice
from workers.jio_tv_input import TvKeyTransport
from workers.jio_tv_input_journal import TvActionScope, TvJournalError
from workers.jio_tv_phone import PhoneLauncher, PhoneSample, parse_launcher_ui


class FlowDevice(RequestDevice):
    def __init__(self, database):
        super().__init__()
        self.database, self.page, self.phone_page = database, "apps", "remote"
        self.taps, self.launch_frozen = [], False
        self.after_tap = lambda: None

    def observe_phone(self):
        self.now += .01
        self.phone_sequence += 1
        view = parse_launcher_ui(hierarchy(self.phone_page), phone_size=(720, 1600), ime_visible=False)
        return PhoneSample("phone-session", "attempt", self.phone_sequence, self.now, view)

    def tap_phone(self, bounds):
        assert self.database.intents.find_one({"action": "launch_myjio", "state": "intent"})
        view = parse_launcher_ui(hierarchy(self.phone_page), phone_size=(720, 1600), ime_visible=False)
        action = next(name for name, point in view.controls if point == bounds)
        self.taps.append(action)
        if action == "apps":
            self.phone_page = "apps"
        elif action == "jio_apps":
            self.phone_page = "jio_apps"
        elif action == "myjio":
            if not self.launch_frozen:
                self.page = "home"
        else:
            assert action == "upper_back"
            self.phone_page = "apps" if self.phone_page == "jio_apps" else "remote"
        self.now += .05
        self.after_tap()
        return True

    def observe(self, *, after):
        if self.page not in {"apps", "home", "settings", "profile_tile", "profile"}:
            return super().observe(after=after)
        self.image, self.words = native_scene(self.page)
        value = asyncio.run(self.scene_reader.observe(after=after))
        self.reads.append(value)
        return self.transform(value)

    def remote(self, key):
        if self.page not in {"home", "settings", "profile_tile", "profile"}:
            return super().remote(key)
        assert self.database.intents.find_one({"action": "open_number_editor", "state": "intent"})
        transitions = {("home", "RIGHT"): "settings", ("settings", "DOWN"): "profile_tile",
            ("profile_tile", "OK"): "profile", ("profile", "OK"): "number"}
        assert (self.page, key) in transitions
        self.keys.append(key)
        self.page = transitions[self.page, key]
        self.now += .05
        self.after_key()
        return True


@pytest.fixture
def env(db):
    db.jobs.update_one({}, {"$set": {"tv_qualification_id": "qualification-A", "audit": [],
        "attempts": {"request_otp": 0}, "prompt_generation": 2,
        "customer_input_remaining_seconds": 120}})
    device = FlowDevice(db)
    return db, device, device.gate(db), scope(db)


def api():
    return import_module("workers.jio_tv_request_flow")


def make(env, **overrides):
    _, device, gate, _ = env
    values = dict(observe_phone=device.observe_phone, observe_scene=device.observe,
        tap_phone=device.tap_phone, remote=device.remote,
        transport=TvKeyTransport(device.phone_device, guard=lambda: device.guard_external(),
            clock=lambda: device.now, sleep=lambda seconds: setattr(device, "now", device.now + seconds)),
        points=POINTS, decrypt_mobile=lambda cipher: TARGET if cipher == MOBILE else None,
        guard=lambda: device.guard_external(), clock=lambda: device.now,
        utc_clock=lambda: NOW + timedelta(seconds=device.now - 100),
        sleep=lambda seconds: setattr(device, "now", device.now + seconds),
        source_session="obs-session", source_uuid="source-uuid", phone_session="phone-session",
        context="attempt", qualification_id="qualification-A")
    values.update(overrides)
    return api().TvRequestFlow(gate, ports=api().TvRequestPorts(**values))


def test_qualification_is_owned_but_never_changes_the_one_shot_action_identity(env):
    db, _, gate, current = env
    assert dict(current._bindings).get("tv_qualification_id") == "qualification-A"
    gate.perform(current, "launch_myjio", lambda: True)
    db.jobs.update_one({}, {"$set": {"tv_qualification_id": "qualification-B"}})
    replacement = scope(db)
    assert replacement._revision == current._revision
    with pytest.raises(TvJournalError, match="^tv_input_scope_lost$"):
        gate.require_owned(current)
    with pytest.raises(TvJournalError, match="^tv_input_already_reserved$"):
        gate.perform(replacement, "launch_myjio", lambda: pytest.fail("replayed launch"))


@pytest.mark.parametrize("qualification", [[], True, 1, ""])
def test_malformed_optional_qualification_never_constructs_an_input_scope(env, qualification):
    db, _, _, _ = env
    job = {**db.jobs.find_one(), "tv_qualification_id": qualification}
    with pytest.raises(TvJournalError):
        TvActionScope.from_job(job)


def test_real_composition_reaches_one_existing_awaiting_job_without_prompt_or_replay(env):
    db, device, _, current = env
    before = db.jobs.find_one()
    assert make(env).run(current).state == "applied"
    job = db.jobs.find_one()
    assert device.taps == ["apps", "jio_apps", "myjio", "upper_back", "upper_back"]
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK", "DOWN", "OK"]
    assert len(device.phone_device.batches) == 2 and device.entry == TARGET
    assert job["state"] == "awaiting_customer_otp" and job["otp_generation"] == 3
    assert job["attempts"] == {"request_otp": 1} and job["prompt_generation"] == before["prompt_generation"]
    assert len(job["audit"]) == 1 and db.jobs.count_documents({}) == 1
    assert db.intents.count_documents({}) == 5 and "lease_owner" not in job
    counts = len(device.taps), len(device.keys), device.phone_device.executions
    assert make(env).run(current).state == "already_applied"
    assert counts == (len(device.taps), len(device.keys), device.phone_device.executions)
    assert db.jobs.find_one() == job
    encoded = json.dumps(list(db.intents.find()), default=str)
    assert TARGET not in encoded and OLD not in encoded and MOBILE not in encoded


@pytest.mark.parametrize("patch", [
    {"tv_qualification_id": None}, {"tv_qualification_id": "qualification-B"},
    {"number_backend": "adb"}, {"customer_cancel_refund_pending": True},
    {"customer_action_deadline_at": NOW}, {"customer_action_deadline_at": "private-invalid"},
    {"customer_input_remaining_seconds": 0}, {"customer_input_remaining_seconds": True},
    {"myjio_verified_at": NOW}, {"customer_actions_closed_at": NOW},
    {"otp_request_confirmed": True}, {"tv_apps_checkpoint": {"schema": 1}},
    {"otp_expiry_requeues": 1},
])
def test_ineligible_job_never_starts_phone_or_tv_input(env, patch):
    db, device, _, current = env
    db.jobs.update_one({}, {"$set": patch})
    before = db.jobs.find_one()
    with pytest.raises(api().TvRequestFlowError):
        make(env).run(current)
    assert device.taps == device.keys == [] and device.phone_device.executions == 0
    assert db.jobs.find_one() == before and db.intents.count_documents({}) == 0


@pytest.mark.parametrize("change", ["qualification", "cancel", "mobile", "counter"])
def test_change_after_first_phone_tap_stops_before_a_second_tap(env, change):
    db, device, _, current = env
    patch = {"qualification": {"tv_qualification_id": "qualification-B"},
        "cancel": {"customer_cancel_refund_pending": True},
        "mobile": {"mobile_ciphertext": "synthetic-replacement-encrypted-mobile"},
        "counter": {"otp_expiry_requeues": 1}}[change]
    device.after_tap = lambda: db.jobs.update_one({}, {"$set": patch})
    with pytest.raises(api().TvRequestFlowError):
        make(env).run(current)
    assert device.taps == ["apps"] and device.keys == []
    assert db.intents.find_one()["state"] == "intent"


def test_mutable_global_mode_never_reroutes_a_bound_tv_job(env):
    db, device, _, current = env
    device.after_tap = lambda: db.controls.update_one({}, {"$set": {"requested_mode": "adb"}}, upsert=True)
    assert make(env).run(current).state == "applied"
    assert db.jobs.find_one()["number_backend"] == "tv" and len(device.keys) == 6


def test_expired_budget_after_number_clear_never_types_or_generates(env):
    db, device, _, current = env
    device.phone_device.after_batch = lambda: db.jobs.update_one({}, {
        "$set": {"customer_action_deadline_at": NOW}})
    with pytest.raises(api().TvRequestFlowError):
        make(env).run(current)
    assert len(device.phone_device.batches) == 1 and device.entry == ""
    assert device.keys == ["RIGHT", "DOWN", "OK", "OK"]
    assert db.intents.count_documents({"action": "generate_otp"}) == 0


def test_frozen_launch_never_blindly_relaunches_or_navigates_after_restart(env):
    db, device, _, current = env
    device.launch_frozen = True
    with pytest.raises(api().TvRequestFlowError):
        make(env).run(current)
    before = list(device.taps)
    assert before == ["apps", "jio_apps", "myjio"] and device.keys == []
    with pytest.raises(api().TvRequestFlowError, match="^tv_request_flow_recovery_required$"):
        make(env).run(current)
    assert device.taps == before


@pytest.mark.parametrize("action", ["launch_myjio", "open_number_editor", "clear_mobile", "enter_mobile", "generate_otp", "resend_otp"])
def test_partial_prior_action_holds_instead_of_reconstructing_a_new_attempt(env, action):
    db, device, gate, current = env
    gate.perform(current, action, lambda: True)
    with pytest.raises(api().TvRequestFlowError, match="^tv_request_flow_recovery_required$"):
        make(env).run(current)
    assert device.taps == device.keys == [] and device.phone_device.executions == 0
    assert db.intents.count_documents({}) == 1


def test_lost_handoff_ack_recovers_without_another_generate_or_generation_increment(env, monkeypatch):
    db, device, _, current = env
    flow = make(env)
    write = flow._committer._jobs.find_one_and_update
    def lose_ack(*args, **kwargs):
        write(*args, **kwargs)
        raise AutoReconnect("private " + MOBILE)
    monkeypatch.setattr(flow._committer._jobs, "find_one_and_update", lose_ack)
    with pytest.raises(api().TvRequestFlowError) as error:
        flow.run(current)
    assert MOBILE not in str(error.value)
    job, keys, taps = db.jobs.find_one(), list(device.keys), list(device.taps)
    assert job["state"] == "awaiting_customer_otp" and len(job["audit"]) == 1
    assert make(env).run(current).state == "already_applied"
    assert db.jobs.find_one() == job and device.keys == keys and device.taps == taps


def test_qualification_change_at_existing_handoff_cas_never_advances_the_old_scope(env, monkeypatch):
    db, _, _, current = env
    flow = make(env)
    write = flow._committer._jobs.find_one_and_update
    def change(query, update, **kwargs):
        db.jobs.update_one({}, {"$set": {"tv_qualification_id": "qualification-B"}})
        return write(query, update, **kwargs)
    monkeypatch.setattr(flow._committer._jobs, "find_one_and_update", change)
    with pytest.raises(api().TvRequestFlowError):
        flow.run(current)
    assert db.jobs.find_one()["state"] == "ready_request_otp"
    assert db.jobs.find_one()["otp_generation"] == 2


def test_cancel_during_last_external_callback_stops_real_launcher_tap(env):
    db, device, gate, current = env
    calls = []
    def guard():
        calls.append(True)
        if len(calls) == 2:
            db.jobs.update_one({}, {"$set": {"customer_cancel_refund_pending": True}})
        return True
    flow = make(env, guard=guard)
    flow._scope = current  # exercise this exact guard at a real controller boundary
    launcher = PhoneLauncher(observe_phone=device.observe_phone, observe_tv=lambda: None,
        tap=device.tap_phone, prepare_launch=lambda: True, guard=flow._owned,
        phone_session="phone-session", tv_session="obs-session", context="attempt",
        clock=lambda: device.now, sleep=lambda _: None)
    sample = device.observe_phone()
    with pytest.raises(TvJournalError):
        gate.perform(current, "launch_myjio", lambda: launcher._tap(sample, "apps"))
    assert device.taps == [] and db.jobs.find_one()["customer_cancel_refund_pending"] is True


def test_missing_budget_and_deadline_never_start_a_new_request(env):
    db, device, _, current = env
    db.jobs.update_one({}, {"$unset": {"customer_input_remaining_seconds": ""}})
    before = db.jobs.find_one()
    with pytest.raises(api().TvRequestFlowError):
        make(env).run(current)
    assert device.taps == device.keys == [] and db.jobs.find_one() == before


@pytest.mark.parametrize("remaining", [True, -1, 901, "120", None])
def test_future_deadline_does_not_admit_metadata_the_handoff_would_reject(env, remaining):
    db, device, _, current = env
    db.jobs.update_one({}, {"$set": {"customer_action_deadline_at": NOW + timedelta(seconds=60),
        "customer_input_remaining_seconds": remaining}})
    before = db.jobs.find_one()
    with pytest.raises(api().TvRequestFlowError):
        make(env).run(current)
    assert device.taps == device.keys == [] and db.jobs.find_one() == before


@pytest.mark.parametrize("remaining", [0, "missing"])
def test_valid_saved_deadline_remains_authoritative_without_rebasing_or_shortening(env, remaining):
    db, _, _, current = env
    deadline = NOW + timedelta(seconds=60)
    update = {"$set": {"customer_action_deadline_at": deadline}}
    if remaining == "missing":
        update["$unset"] = {"customer_input_remaining_seconds": ""}
    else:
        update["$set"]["customer_input_remaining_seconds"] = remaining
    db.jobs.update_one({}, update)
    assert make(env).run(current).state == "applied"
    assert db.jobs.find_one()["customer_action_deadline_at"] == deadline
