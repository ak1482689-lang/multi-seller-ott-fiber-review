"""Qualified synthetic scenes only: not native Resend/liveness acceptance."""
from dataclasses import replace
from datetime import timedelta
from importlib import import_module
import json

import pytest

from tests.test_jio_tv_request_lineage import Journey, NOW, MOBILE
from workers.jio_tv_input_journal import TvActionScope
from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_scene import PhoneEvidence, TvScene


def api():
    return import_module("workers.jio_tv_resend")


class Device:
    """Hand-defined paired state machine, no screen parser/actual input."""
    def __init__(self, journey):
        self.j = journey
        self.now, self.sequence = 100.0, 0
        self.focus, self.phone, self.tv = "submit", False, False
        self.stage, self.sent = "old", False
        self.keys, self.reads = [], []
        self.availability, self.new_availability = True, False
        self.old_banner, self.loading_only, self.skip_loading = False, False, False
        self.ack, self.callback_mode = None, "once"
        self.prepare, self.after_key, self.guard = lambda: None, lambda: None, lambda: None
        self.transform = lambda scene: scene
        self.j.gate._clock = self.utc

    def utc(self):
        return NOW + timedelta(seconds=2 + self.now - 100)

    def observe(self, *, after):
        self.now = max(self.now, after) + .01
        self.sequence += 1
        start = self.now
        editor = TvReadout(page="otp", focus=self.focus, outcome="otp_sent",
            entry_digits="123456", tv_keyboard=self.tv,
            resend_enabled=self.availability)
        if self.stage == "loading" and not self.skip_loading:
            editor = TvReadout(outcome="loading")
            if not self.loading_only:
                self.stage = "new"
        elif self.sent and not self.old_banner:
            editor = TvReadout(page="otp", focus="input", outcome="otp_sent",
                entry_digits="", tv_keyboard=False, resend_enabled=self.new_availability)
        before = PhoneEvidence("phone-session", "attempt", self.sequence * 2,
            start, start + .01, True, True, self.phone)
        phone = PhoneEvidence("phone-session", "attempt", self.sequence * 2 + 1,
            start + .04, start + .05, True, True, self.phone)
        self.now = start + .06
        scene = TvScene("obs-session", "source-uuid", "attempt", self.sequence,
            start + .02, start + .03, self.now, phone, before, TvLocation(), editor)
        scene = self.transform(scene)
        self.reads.append(scene)
        return scene

    def move(self, key, before_dispatch):
        self.prepare()
        if self.callback_mode != "absent":
            before_dispatch()
        if self.callback_mode == "twice":
            before_dispatch()
        row = self.j.db.intents.find_one({"action": "resend_otp"})
        assert row["state"] == "intent"
        assert row["parent_request"] == self.parent.to_metadata()
        self.keys.append(key)
        if key == "PHONE:BACK":
            assert self.phone
            self.phone = False
        elif key == "BACK":
            assert not self.phone and self.tv
            self.tv = False
        elif key == "UP":
            assert self.focus == "submit"
            self.focus, self.phone, self.tv = "input", True, True
        elif key == "RIGHT":
            assert self.focus == "input" and not self.phone and not self.tv
            self.focus = "resend"
        else:
            assert key == "OK" and self.focus == "resend"
            self.sent = True
            self.stage = "old" if self.old_banner else "loading"
        self.now += .05
        self.after_key()
        if self.ack == "lost":
            raise TimeoutError("synthetic-private-transport")
        return self.ack


@pytest.fixture
def env():
    j = Journey()
    parent = j.reference(j.initial, "generate_otp")
    deadline = NOW + timedelta(seconds=120)
    j.db.jobs.update_one({}, {"$set": {"state": "ready_request_otp",
        "otp_generation": 3, "otp_expiry_requeues": 1, "user_id": 123,
        "tv_otp_request_intent_id": parent.intent_id,
        "tv_otp_requested_at": NOW - timedelta(seconds=1),
        "tv_otp_request_recorded_at": NOW,
        "tv_otp_request_qualification_id": "qualification-A",
        "customer_action_deadline_at": deadline,
        "attempts": {"request_otp": 1}, "audit": [],
        "tv_resend_authorization": {"schema": 1, "parent_request": parent.to_metadata(),
            "otp_generation": 3, "otp_expiry_requeues": 1,
            "requested_at": NOW + timedelta(seconds=2),
            "customer_action_deadline_at": deadline}},
        "$unset": {"otp_request_confirmed": ""}})
    device = Device(j)
    device.parent = parent
    return j, device, j.scope()


def make(env):
    j, device, _ = env
    ports = api().TvResendPorts(observe_scene=device.observe,
        remote=lambda key, *, before_dispatch: device.move(key, before_dispatch),
        phone_back=lambda *, before_dispatch: device.move("PHONE:BACK", before_dispatch),
        guard=lambda: device.guard(), clock=lambda: device.now, utc_clock=device.utc,
        source_session="obs-session", source_uuid="source-uuid",
        phone_session="phone-session", context="attempt")
    return api().TvResendFlow(j.gate, ports=ports)


def test_layered_resend_is_journaled_once_and_handed_to_existing_job(env):
    j, d, current = env
    before = j.db.jobs.find_one()["customer_action_deadline_at"]
    result = make(env).run(current, after=99)
    assert result.state == "applied"
    assert d.keys == ["UP", "PHONE:BACK", "BACK", "RIGHT", "OK"]
    row = j.db.jobs.find_one()
    assert row["otp_generation"] == 4 and row["otp_expiry_requeues"] == 1
    assert row["attempts"]["request_otp"] == 2
    assert row["state"] == "awaiting_customer_otp" and row["otp_request_confirmed"] is True
    assert row["customer_action_deadline_at"] == before
    assert row["tv_otp_request_ref"]["action"] == "resend_otp"
    assert j.db.jobs.count_documents({}) == 1
    assert j.db.intents.find_one({"action": "resend_otp"})["provider_outcome"] == "otp_sent"


@pytest.mark.parametrize("availability", [None, False, 1, "enabled"])
def test_unqualified_availability_never_presses_resend(env, availability):
    j, d, current = env
    d.availability = availability
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=99)
    assert "OK" not in d.keys
    assert "provider_outcome" not in j.db.intents.find_one({"action": "resend_otp"})


@pytest.mark.parametrize("mode", ["old_banner", "skip_loading", "loading_only"])
def test_old_banner_or_missing_new_causal_transition_never_confirms(env, mode):
    j, d, current = env
    setattr(d, mode, True)
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=99)
    assert d.keys.count("OK") == 1
    assert len(d.reads) <= 14
    assert "provider_outcome" not in j.db.intents.find_one({"action": "resend_otp"})
    assert j.db.jobs.find_one()["otp_generation"] == 3
    keys = list(d.keys)
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=d.now)
    assert d.keys == keys


@pytest.mark.parametrize("enabled", [None, True, 0, "disabled"])
def test_new_page_requires_qualified_new_cooldown(env, enabled):
    j, d, current = env
    d.new_availability = enabled
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=99)
    assert d.keys.count("OK") == 1
    assert "provider_outcome" not in j.db.intents.find_one({"action": "resend_otp"})


@pytest.mark.parametrize("mode", ["cancel", "consent", "parent", "age", "deny"])
def test_preparation_race_blocks_first_input(env, mode):
    j, d, current = env
    def prepare():
        if mode == "age":
            d.now += 2.01
        elif mode == "deny":
            d.guard = lambda: False
        else:
            patch = {"cancel": {"customer_cancelled_at": d.utc()},
                "consent": {"tv_resend_authorization": None},
                "parent": {"tv_otp_request_intent_id": "f" * 64}}[mode]
            j.db.jobs.update_one({}, {"$set": patch})
    d.prepare = prepare
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=99)
    assert d.keys == []


def test_stale_phone_before_cannot_be_relabeled_by_fresh_tv_capture(env):
    _, d, current = env
    d.transform = lambda scene: replace(scene, phone_before=replace(scene.phone_before,
        started_at=98.0, captured_at=98.01))
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=99)
    assert d.keys == []


@pytest.mark.parametrize("mode", ["absent", "twice", "lost_ack", "false_ack"])
def test_uncertain_port_cannot_produce_accepted_receipt_or_replay(env, mode):
    j, d, current = env
    if mode == "lost_ack":
        d.ack = "lost"
    elif mode == "false_ack":
        d.ack = False
    else:
        d.callback_mode = mode
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=99)
    keys = list(d.keys)
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=d.now)
    assert d.keys == keys
    assert "provider_outcome" not in j.db.intents.find_one({"action": "resend_otp"})


def test_factual_repeat_after_handoff_never_navigates_or_increments_again(env):
    j, d, current = env
    assert make(env).run(current, after=99).state == "applied"
    keys, snapshot = list(d.keys), j.db.jobs.find_one()
    assert make(env).run(current, after=d.now).state == "already_applied"
    assert d.keys == keys and j.db.jobs.find_one() == snapshot


def test_no_original_consent_never_reserves_or_inputs(env):
    j, d, current = env
    j.db.jobs.update_one({}, {"$unset": {"tv_resend_authorization": ""}})
    with pytest.raises(api().TvResendError):
        make(env).run(current, after=99)
    assert d.keys == [] and j.db.intents.count_documents({"action": "resend_otp"}) == 0


def test_new_evidence_does_not_log_digits_ciphertext_or_ports(env):
    j, d, current = env
    flow = make(env)
    assert flow.run(current, after=99).state == "applied"
    public = repr(flow) + json.dumps(list(j.db.intents.find()), default=str)
    for secret in (MOBILE, "123456", "synthetic-private-transport"):
        assert secret not in public


def test_new_optional_availability_is_unknown_by_default():
    assert TvReadout().resend_enabled is None
