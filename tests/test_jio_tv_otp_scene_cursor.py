"""Offline cursor opt-in: paired phone layers never replace scene ownership."""
from dataclasses import replace

import pytest

from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigationError, TvSceneCursor
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_scene import PhoneEvidence, TvScene


def paired_scene(*, keyboard=False):
    """Complete hand-timed evidence, not renewed capture/recognizer output."""
    return TvScene(
        source_session="obs-session", source_uuid="source-uuid", context="attempt",
        sequence=1, started_at=100.1, captured_at=100.2, observed_at=100.5,
        phone_before=PhoneEvidence("phone-session", "attempt", 1, 100.01, 100.02,
                                   True, True, keyboard),
        phone=PhoneEvidence("phone-session", "attempt", 2, 100.3, 100.4,
                            True, True, keyboard),
        native=TvLocation(),
        editor=TvReadout("otp", "submit", "unknown", "654321", True),
    )


class SceneFeed:
    """Synthetic evidence/clock boundary; the production cursor stays real."""

    def __init__(self, value):
        self.value = value
        self.now = 100.5
        self.watermarks = []
        self.guard_calls = 0
        self.guard_result = None
        self.second_guard_delay = 0

    def observe(self, *, after):
        self.watermarks.append(after)
        return self.value

    def guard(self):
        self.guard_calls += 1
        if self.guard_calls == 2:
            self.now += self.second_guard_delay
        return self.guard_result

    def cursor(self, **options):
        return TvSceneCursor(observe=self.observe, guard=self.guard,
            source_session="obs-session", source_uuid="source-uuid",
            phone_session="phone-session", context="attempt", clock=lambda: self.now,
            **options)


def test_default_cursor_still_accepts_only_a_closed_phone_keyboard():
    value = paired_scene()
    feed = SceneFeed(value)
    assert feed.cursor()._read(99.0) is value
    assert feed.watermarks == [99.0]


def test_default_cursor_does_not_adopt_a_known_open_phone_keyboard():
    feed = SceneFeed(paired_scene(keyboard=True))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_unowned$"):
        feed.cursor()._read(99.0)


@pytest.mark.parametrize("keyboard", [False, True])
def test_explicit_optin_returns_the_original_scene_for_equal_boolean_phone_layers(keyboard):
    value = paired_scene(keyboard=keyboard)
    feed = SceneFeed(value)
    assert feed.cursor(allow_phone_keyboard=True)._read(99.0) is value
    assert feed.watermarks == [99.0]


def test_explicit_false_option_keeps_open_phone_keyboard_rejected():
    feed = SceneFeed(paired_scene(keyboard=True))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_unowned$"):
        feed.cursor(allow_phone_keyboard=False)._read(99.0)


@pytest.mark.parametrize("option", [None, 0, 1, "true", [], {}])
def test_only_literal_boolean_option_can_change_the_keyboard_policy(option):
    feed = SceneFeed(paired_scene())
    with pytest.raises(TvNumberNavigationError, match="^tv_number_config_invalid$"):
        feed.cursor(allow_phone_keyboard=option)
    assert feed.watermarks == []


@pytest.mark.parametrize("before,following", [
    (None, None), (1, 1), (0, 0), ("true", "true"),
    (True, False), (False, True), (None, True), (True, None), (1, True), (True, 1),
])
def test_optin_rejects_unknown_nonboolean_or_changed_phone_keyboard_layers(before, following):
    value = paired_scene(keyboard=True)
    value = replace(value, phone_before=replace(value.phone_before, keyboard=before),
                    phone=replace(value.phone, keyboard=following))
    feed = SceneFeed(value)
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_unowned$"):
        feed.cursor(allow_phone_keyboard=True)._read(99.0)


@pytest.mark.parametrize("mutation", [
    {"source_session": "other-obs"}, {"source_uuid": "other-source"},
    {"context": "other-attempt"}, {"sequence": True}, {"sequence": 0},
    {"native": None}, {"editor": None}, {"phone": None}, {"phone_before": None},
])
def test_optin_keeps_original_tv_source_context_type_and_sequence_checks(mutation):
    feed = SceneFeed(replace(paired_scene(keyboard=True), **mutation))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_unowned$"):
        feed.cursor(allow_phone_keyboard=True)._read(99.0)


@pytest.mark.parametrize("sample", ["phone_before", "phone"])
@pytest.mark.parametrize("mutation", [
    {"source_session": "other-phone"}, {"context": "other-attempt"},
    {"sequence": True}, {"sequence": 0}, {"unlocked": False}, {"foreground": None},
])
def test_optin_keeps_both_phone_samples_owned_unlocked_foreground_and_sequenced(sample, mutation):
    value = paired_scene(keyboard=True)
    feed = SceneFeed(replace(value, **{sample: replace(getattr(value, sample), **mutation)}))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_unowned$"):
        feed.cursor(allow_phone_keyboard=True)._read(99.0)


@pytest.mark.parametrize("sample,mutation", [
    ("phone_before", {"started_at": 100.03}),
    ("phone_before", {"captured_at": 100.1}),
    ("phone_before", {"started_at": 98.0}),
    ("phone_before", {"started_at": float("nan")}),
    ("phone", {"started_at": 100.2}),
    ("phone", {"captured_at": 100.6}),
    ("phone", {"started_at": 100.41}),
    ("phone", {"captured_at": float("inf")}),
])
def test_optin_keeps_original_phone_acquisition_order_recency_and_future_checks(sample, mutation):
    value = paired_scene(keyboard=True)
    feed = SceneFeed(replace(value, **{sample: replace(getattr(value, sample), **mutation)}))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_stale$"):
        feed.cursor(allow_phone_keyboard=True)._read(99.0)


@pytest.mark.parametrize("mutation", [
    {"started_at": 100.21}, {"captured_at": 100.3}, {"observed_at": 100.6},
    {"observed_at": 100.39}, {"started_at": float("nan")},
    {"captured_at": float("inf")},
])
def test_optin_keeps_original_tv_acquisition_order_and_future_checks(mutation):
    feed = SceneFeed(replace(paired_scene(keyboard=True), **mutation))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_stale$"):
        feed.cursor(allow_phone_keyboard=True)._read(99.0)


def test_optin_still_requires_capture_start_after_the_completed_action_watermark():
    feed = SceneFeed(paired_scene(keyboard=True))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_stale$"):
        feed.cursor(allow_phone_keyboard=True)._read(100.1)
    assert feed.watermarks == [100.1]


@pytest.mark.parametrize("replay", ["tv_sequence", "phone_sequence", "tv_capture", "phone_capture"])
def test_optin_cannot_join_replayed_evidence_to_a_new_observation(replay):
    original = paired_scene(keyboard=True)
    feed = SceneFeed(original)
    cursor = feed.cursor(allow_phone_keyboard=True)
    assert cursor._read(99.0) is original
    following = replace(original, sequence=2, started_at=100.7, captured_at=100.8,
        observed_at=101.1,
        phone_before=replace(original.phone_before, sequence=3, started_at=100.6, captured_at=100.65),
        phone=replace(original.phone, sequence=4, started_at=100.9, captured_at=101.0))
    expected = "tv_number_scene_unowned"
    if replay == "tv_sequence":
        following = replace(following, sequence=1)
    elif replay == "phone_sequence":
        following = replace(following, phone_before=replace(following.phone_before, sequence=2))
    elif replay == "tv_capture":
        # Internally ordered, but original TV start does not follow the prior capture.
        following = replace(following, started_at=100.2, captured_at=100.25,
            phone_before=replace(following.phone_before, started_at=100.1, captured_at=100.15))
        expected = "tv_number_scene_stale"
    else:
        following = replace(following,
            phone_before=replace(following.phone_before, started_at=100.4, captured_at=100.6))
        expected = "tv_number_scene_stale"
    feed.value, feed.now = following, 101.1
    with pytest.raises(TvNumberNavigationError, match=f"^{expected}$"):
        cursor._read(100.0)


@pytest.mark.parametrize("decision", [False, 0, 1, "owned"])
def test_optin_does_not_turn_negative_or_nonliteral_ownership_into_permission(decision):
    feed = SceneFeed(paired_scene(keyboard=True))
    feed.guard_result = decision
    with pytest.raises(TvNumberNavigationError, match="^tv_number_unowned$"):
        feed.cursor(allow_phone_keyboard=True)._read(99.0)
    assert feed.watermarks == []


def test_optin_checks_original_scene_age_after_a_delayed_ownership_callback():
    feed = SceneFeed(paired_scene(keyboard=True))
    feed.second_guard_delay = 2.1
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_stale$"):
        feed.cursor(allow_phone_keyboard=True)._read(99.0)


def test_optin_recent_recheck_cannot_refresh_original_scene_after_input_preparation():
    original = paired_scene(keyboard=True)
    feed = SceneFeed(original)
    cursor = feed.cursor(allow_phone_keyboard=True)
    retained = cursor._read(99.0)
    feed.now += 2.1
    with pytest.raises(TvNumberNavigationError, match="^tv_number_scene_stale$"):
        cursor._recent(retained)
    assert retained is original
    assert (retained.phone_before.started_at, retained.started_at, retained.observed_at) == (
        100.01, 100.1, 100.5)


@pytest.mark.parametrize("max_age", [0, 2.01, True, None])
def test_optin_does_not_allow_a_looser_or_nonfinite_age_policy(max_age):
    feed = SceneFeed(paired_scene(keyboard=True))
    with pytest.raises(TvNumberNavigationError, match="^tv_number_config_invalid$"):
        feed.cursor(allow_phone_keyboard=True, max_age=max_age)
