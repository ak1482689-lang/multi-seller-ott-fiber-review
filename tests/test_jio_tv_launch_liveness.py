"""Causal launch proof, never a claim that screenshots alone prove live video."""
from dataclasses import replace

import pytest

from tests.test_jio_tv_launcher import Rig, api


class CaptureRig(Rig):
    def __init__(self, *, initial="applications_list", pending=0):
        super().__init__()
        self.tv_page = initial
        self.pending = pending
        self.launch_observations = 0
        self.corrupt_pending = lambda value: value
        self.revoke_on_pending = False

    def observe_tv(self):
        sample = super().observe_tv()
        if "myjio" in self.events and self.launch_observations < self.pending:
            self.launch_observations += 1
            if self.revoke_on_pending:
                self.revoked = True
            return self.corrupt_pending(replace(sample, page="applications_list", focus="aha"))
        return replace(sample, focus="aha") if sample.page == "applications_list" else sample


def phone_actions(rig):
    return [event for event in rig.events if event in {"apps", "jio_apps", "myjio", "upper_back"}]


def test_launch_requires_apps_baseline_before_any_phone_input_then_observed_home():
    rig = CaptureRig()
    assert rig.launcher().launch().view.page == "remote"
    assert rig.events == ["tv-observe", "apps", "jio_apps", "persist-launch-intent", "myjio",
                          ("wait", 2), "tv-observe", "upper_back", "upper_back", "tv-observe"]


@pytest.mark.parametrize("initial", ["myjio_home", "loading", "other", "unknown"])
def test_new_timestamps_on_old_or_unknown_initial_picture_do_not_authorize_taps(initial):
    rig = CaptureRig(initial=initial)
    launcher = rig.launcher()
    with pytest.raises(api().PhoneLaunchError):
        launcher.launch()
    assert rig.events == ["tv-observe"]
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_held"):
        launcher.launch()
    assert phone_actions(rig) == []


@pytest.mark.parametrize("pending", [1, 2])
def test_delayed_capture_gets_read_only_observations_without_another_myjio_tap(pending):
    rig = CaptureRig(pending=pending)
    assert rig.launcher().launch().view.page == "remote"
    assert phone_actions(rig) == ["apps", "jio_apps", "myjio", "upper_back", "upper_back"]
    assert rig.launch_observations == pending
    assert rig.events.count(("wait", .2)) == pending
    assert rig.events.count("tv-observe") == pending + 3


def test_unchanged_apps_has_finite_observation_budget_and_never_replays_launch_or_back():
    rig = CaptureRig(pending=100)
    launcher = rig.launcher()
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_transition_unconfirmed"):
        launcher.launch()
    assert rig.launch_observations == 3
    assert rig.events.count("tv-observe") == 4  # baseline plus three reads
    assert rig.events.count(("wait", .2)) == 2
    assert phone_actions(rig) == ["apps", "jio_apps", "myjio"]
    before = list(rig.events)
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_held"):
        launcher.launch()
    assert rig.events == before


@pytest.mark.parametrize("damage", ["source", "context", "stale", "repeated_sequence",
    "wrong_focus", "unknown_page", "future", "malformed_timestamp"])
def test_pending_read_cannot_retry_through_invalid_source_or_ambiguous_ui(damage):
    rig = CaptureRig(pending=100)
    def corrupt(value):
        fields = {
            "source": {"source_session": "replacement-source"},
            "context": {"context": "another-customer"},
            "stale": {"captured_at": value.captured_at - 3},
            "repeated_sequence": {"sequence": 1},
            "wrong_focus": {"focus": "unknown"},
            "unknown_page": {"page": "unknown"},
            "future": {"captured_at": value.captured_at + 1},
            "malformed_timestamp": {"captured_at": float("nan")},
        }
        return replace(value, **fields[damage])
    rig.corrupt_pending = corrupt
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert rig.launch_observations == 1
    assert phone_actions(rig) == ["apps", "jio_apps", "myjio"]
    assert ("wait", .2) not in rig.events


def test_revoked_scope_after_a_pending_read_stops_before_any_next_read_or_back():
    rig = CaptureRig(pending=100)
    rig.revoke_on_pending = True
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert rig.launch_observations == 1
    assert phone_actions(rig) == ["apps", "jio_apps", "myjio"]


def test_scope_revoked_during_read_only_settle_stops_without_more_observation_or_input():
    rig = CaptureRig(pending=100)
    original = rig.sleep
    def sleep(seconds):
        original(seconds)
        if seconds == .2:
            rig.revoked = True
    rig.sleep = sleep
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert rig.launch_observations == 1
    assert phone_actions(rig) == ["apps", "jio_apps", "myjio"]


@pytest.mark.parametrize("delay", ["phone_read", "last_guard"])
def test_baseline_must_still_be_fresh_at_first_input_after_intervening_work(delay):
    rig = CaptureRig()
    original_phone, original_guard = rig.observe_phone, rig.guard
    post_phone_guards = 0
    def phone():
        if rig.phone_seq == 0:
            rig.now += 3 if delay == "phone_read" else 1.5
        return original_phone()
    def guard():
        nonlocal post_phone_guards
        if rig.phone_seq == 1:
            post_phone_guards += 1
            if delay == "last_guard" and post_phone_guards == 2:
                rig.now += 1
        original_guard()
    rig.observe_phone, rig.guard = phone, guard
    launcher = rig.launcher()
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_stale"):
        launcher.launch()
    assert phone_actions(rig) == []
    before = list(rig.events)
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_held"):
        launcher.launch()
    assert rig.events == before
