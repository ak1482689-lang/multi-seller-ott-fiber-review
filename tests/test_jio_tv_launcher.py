"""Guarded launcher behavior with an evolving external phone/TV fake."""
from dataclasses import replace
from importlib import import_module

import pytest

from tests.test_jio_tv_phone import hierarchy, shifted_apps_hierarchy


def api():
    return import_module("workers.jio_tv_phone")


class Rig:
    def __init__(self):
        self.now = 10.0
        self.phone_seq = self.tv_seq = 0
        self.page, self.tv_page = "remote", "applications_list"
        self.events = []
        self.phone_patch = self.tv_patch = lambda sample: sample
        self.revoked = False
        self.uncertain_launch = False
        self.short_back = False
        self.prepare_hook = lambda: None

    def clock(self):
        return self.now

    def guard(self):
        if self.revoked:
            raise RuntimeError("private-order-detail")

    def observe_phone(self):
        self.now += 0.1
        self.phone_seq += 1
        view = api().parse_launcher_ui(hierarchy(self.page), phone_size=(720, 1600), ime_visible=False)
        return self.phone_patch(api().PhoneSample("phone-session", "order-context", self.phone_seq, self.now, view))

    def observe_tv(self):
        self.now += 0.1
        self.tv_seq += 1
        self.events.append("tv-observe")
        return self.tv_patch(api().TvHomeSample("tv-session", "order-context", self.tv_seq,
            self.now, self.tv_page, "aha" if self.tv_page == "applications_list" else "home"))

    def tap(self, bounds):
        views = api().parse_launcher_ui(hierarchy(self.page), phone_size=(720, 1600), ime_visible=False)
        action = next(name for name, rect in views.controls if rect == bounds)
        self.events.append(action)
        if action == "apps":
            self.page = "apps"
        elif action == "jio_apps":
            self.page = "jio_apps"
        elif action == "myjio":
            self.tv_page = "myjio_home"
            if self.uncertain_launch:
                raise TimeoutError("private-device-detail")
        elif action == "upper_back":
            self.page = "apps" if self.page == "jio_apps" and not self.short_back else "remote"

    def prepare(self):
        self.events.append("persist-launch-intent")
        self.prepare_hook()

    def sleep(self, seconds):
        self.events.append(("wait", seconds))
        self.now += seconds

    def launcher(self):
        return api().PhoneLauncher(observe_phone=self.observe_phone, observe_tv=self.observe_tv,
            tap=self.tap, prepare_launch=self.prepare, guard=self.guard, clock=self.clock,
            sleep=self.sleep, phone_session="phone-session", tv_session="tv-session", context="order-context")


def test_guarded_launcher_opens_myjio_once_and_returns_with_two_phone_upper_backs():
    rig = Rig()
    result = rig.launcher().launch()
    assert result.view.page == "remote" and rig.tv_page == "myjio_home"
    assert rig.events == ["tv-observe", "apps", "jio_apps", "persist-launch-intent", "myjio", ("wait", 2),
                          "tv-observe", "upper_back", "upper_back", "tv-observe"]


def test_launcher_uses_observed_shifted_arrow_without_adding_or_replaying_taps():
    rig = Rig()
    original_tap = rig.tap
    def observe():
        rig.now += .1
        rig.phone_seq += 1
        root = shifted_apps_hierarchy() if rig.page == "apps" else hierarchy(rig.page)
        view = api().parse_launcher_ui(root, phone_size=(720, 1600), ime_visible=False)
        return rig.phone_patch(api().PhoneSample("phone-session", "order-context", rig.phone_seq, rig.now, view))
    def tap(bounds):
        if rig.page == "apps":
            if bounds == (598, 463, 694, 559):
                rig.events.append("jio_apps")
                rig.page = "jio_apps"
                return
            assert bounds == (48, 111, 96, 159)  # only other actual control is upper Back
        return original_tap(bounds)
    rig.observe_phone, rig.tap = observe, tap
    assert rig.launcher().launch().view.page == "remote"
    assert rig.events == ["tv-observe", "apps", "jio_apps", "persist-launch-intent", "myjio", ("wait", 2),
        "tv-observe", "upper_back", "upper_back", "tv-observe"]


@pytest.mark.parametrize("patch", [lambda s: replace(s, source_session="other-phone"),
    lambda s: replace(s, context="other-order"), lambda s: replace(s, captured_at=s.captured_at-4),
    lambda s: replace(s, captured_at=s.captured_at+1), lambda s: replace(s, sequence=True)])
def test_unowned_or_stale_phone_observation_cannot_authorize_any_tap(patch):
    rig = Rig()
    rig.phone_patch = patch
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert rig.events == ["tv-observe"]


def test_revoked_preparation_cannot_launch_myjio_or_reuse_the_same_attempt():
    rig = Rig()
    rig.prepare_hook = lambda: setattr(rig, "revoked", True)
    launcher = rig.launcher()
    with pytest.raises(api().PhoneLaunchError):
        launcher.launch()
    assert rig.events == ["tv-observe", "apps", "jio_apps", "persist-launch-intent"]
    rig.revoked = False
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_held"):
        launcher.launch()
    assert "myjio" not in rig.events


def test_lost_myjio_tap_ack_never_replays_or_sends_any_back():
    rig = Rig()
    rig.uncertain_launch = True
    launcher = rig.launcher()
    with pytest.raises(api().PhoneLaunchError) as error:
        launcher.launch()
    assert "private" not in str(error.value)
    assert rig.events == ["tv-observe", "apps", "jio_apps", "persist-launch-intent", "myjio"]
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_held"):
        launcher.launch()
    assert rig.events.count("myjio") == 1


@pytest.mark.parametrize("patch", [lambda s: replace(s, source_session="other-tv"),
    lambda s: replace(s, context="other-order"), lambda s: replace(s, page="loading"),
    lambda s: replace(s, focus="settings"), lambda s: replace(s, captured_at=s.captured_at-3)])
def test_home_must_be_fresh_scoped_and_confirmed_before_phone_back(patch):
    rig = Rig()
    rig.tv_patch = lambda sample: patch(sample) if "myjio" in rig.events else sample
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert "upper_back" not in rig.events


def test_unexpected_first_back_destination_never_causes_an_extra_back_from_remote():
    rig = Rig()
    rig.short_back = True
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert rig.events.count("upper_back") == 1


def test_early_wait_return_cannot_claim_the_required_two_second_myjio_settle():
    rig = Rig()
    rig.sleep = lambda seconds: rig.events.append(("wait", seconds))
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert rig.events.count("tv-observe") == 1 and "upper_back" not in rig.events


def test_delayed_preparation_invalidates_the_old_phone_control_before_tapping():
    rig = Rig()
    rig.prepare_hook = lambda: setattr(rig, "now", rig.now + 3)
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert "myjio" not in rig.events and "upper_back" not in rig.events


@pytest.mark.parametrize("patch", [lambda s: replace(s, sequence=1),
                                   lambda s: replace(s, captured_at=10.1)])
def test_repeated_phone_frame_does_not_advance_to_the_next_launcher_step(patch):
    rig = Rig()
    rig.phone_patch = patch
    with pytest.raises(api().PhoneLaunchError):
        rig.launcher().launch()
    assert rig.events == ["tv-observe", "apps"]


@pytest.mark.parametrize("receipt", [False, 1, "unconfirmed"])
def test_failed_or_unknown_preparation_receipt_cannot_launch_myjio(receipt):
    rig = Rig()
    rig.prepare = lambda: receipt
    launcher = rig.launcher()
    with pytest.raises(api().PhoneLaunchError):
        launcher.launch()
    assert rig.events == ["tv-observe", "apps", "jio_apps"]
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_held"):
        launcher.launch()


@pytest.mark.parametrize("receipt", [False, 1, "unconfirmed"])
def test_uncertain_myjio_tap_receipt_stops_before_any_back_or_retry(receipt):
    rig = Rig()
    original = rig.tap
    def uncertain(bounds):
        original(bounds)
        return receipt if bounds == (239, 815, 311, 847) else None
    rig.tap = uncertain
    launcher = rig.launcher()
    with pytest.raises(api().PhoneLaunchError):
        launcher.launch()
    assert rig.events == ["tv-observe", "apps", "jio_apps", "persist-launch-intent", "myjio"]
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_held"):
        launcher.launch()
    assert rig.events.count("myjio") == 1


def test_slow_final_tv_read_cannot_return_an_already_stale_remote_success():
    rig = Rig()
    original = rig.observe_tv
    def slow_final():
        if rig.tv_seq == 2:
            rig.now += 3
        return original()
    rig.observe_tv = slow_final
    with pytest.raises(api().PhoneLaunchError, match="tv_launch_stale"):
        rig.launcher().launch()
    assert rig.events.count("upper_back") == 2
