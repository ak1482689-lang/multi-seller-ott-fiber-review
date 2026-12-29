"""Uniform two-second App Info waits; unchanged exit controls, offline only."""

from unittest.mock import Mock, call

import pytest

from tests.test_jio_checkpoint_speed import APP_ROWS, worker_at_list
from workers import jio_experimental_speed as experimental
from workers.jio_stb_worker import JIOHOME_PACKAGE, WorkerError


class ProgrammedClock:
    """Count programmed waits independently of ADB/TV wall-time overhead."""

    def __init__(self):
        self.now = 100.0
        self.events = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.events.append(("sleep", seconds))
        self.now += seconds

    def key(self, key, *, expected_package, delay_ms):
        assert expected_package == JIOHOME_PACKAGE
        self.events.append(("key", key, delay_ms))
        if key.startswith("WAIT:"):
            self.now += float(key.split(":", 1)[1])
        else:
            self.now += delay_ms / 1000

    def native_key(self, key, pause_ms):
        self.events.append(("native", key, pause_ms))
        self.now += (experimental.TV_PRELAUNCH_TAP_MS + pause_ms) / 1000


def original_postlaunch_events(target, clear_data, post_clear_enabled, delay_ms):
    """Literal expected sequences prevent changed production constants passing."""
    expected_keys = {
        "jiohotstar": ["WAIT:12", "OK", "WAIT:5", "OK", "WAIT:5", "BACK", "BACK"],
        "hoichoi": ["WAIT:10", "BACK", "UP", "OK", "BACK"],
        "sonyliv": ["WAIT:10", "BACK", "BACK", "OK"],
        "zee5": ["WAIT:10", "OK", "DOWN", "DOWN", "OK", "WAIT:5", "BACK", "UP", "OK", "BACK"],
    }[target]
    events = [("key", key, delay_ms) for key in expected_keys]
    if target == "jiohotstar" and clear_data and post_clear_enabled:
        events.extend([
            ("key", "DOWN", delay_ms),
            ("key", "OK", delay_ms),
            ("sleep", 0.75),
            ("key", "UP", delay_ms),
            ("key", "OK", delay_ms),
            ("sleep", (3000 - 4 * delay_ms - 750) / 1000),
        ])
    if target in {"jiohotstar", "sonyliv"}:
        events.append(("key", "BACK", delay_ms))
    return events


@pytest.mark.parametrize("target", APP_ROWS)
@pytest.mark.parametrize("mode", ["native", "unsupported_native", "flag_off"])
@pytest.mark.parametrize("clear_data", [False, True])
@pytest.mark.parametrize("post_clear_enabled", [False, True])
@pytest.mark.parametrize("delay_ms", [50, 62, 125])
def test_all_apps_and_routes_wait_two_seconds_at_info_before_unchanged_launch_exit(
    monkeypatch, target, mode, clear_data, post_clear_enabled, delay_ms,
):
    worker = worker_at_list(tv_delay=delay_ms)
    worker.config.experimental_fast_mode = mode != "flag_off"
    worker.config.stb_hotstar_post_clear_enabled = post_clear_enabled
    clock = ProgrammedClock()
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    worker.device.remote_key.side_effect = clock.key
    guard = Mock()

    def native_run(device, *, clear_before, open_app, before_input):
        assert device is worker.device
        assert before_input is guard
        assert open_app is True
        if mode == "unsupported_native":
            return False
        for key, pause_ms in experimental.tv_prelaunch_steps(clear_before, open_app):
            clock.native_key(key, pause_ms)
        return True

    batch = Mock(side_effect=native_run)
    monkeypatch.setattr(experimental, "run_tv_prelaunch", batch)
    activation_times = []

    def activation():
        activation_times.append(clock.monotonic())
        clock.events.append(("activation",))

    worker.clear_and_open_app(
        target, clear_data=clear_data, open_app=True,
        before_sensitive_step=guard, on_activation_step=activation,
    )

    clear_before = clear_data and not (target == "jiohotstar" and post_clear_enabled)
    duration = (4.0 if clear_before else 2.120) if mode == "native" else (4.0 if clear_before else 2 + 3 * delay_ms / 1000)
    assert activation_times == [pytest.approx(100 + duration)]
    assert clock.events.count(("activation",)) == 1
    split = clock.events.index(("activation",))
    before, after = clock.events[:split], clock.events[split + 1:]
    clear_before = clear_data and not (target == "jiohotstar" and post_clear_enabled)
    expected_prelaunch = ["OK"] + (["DOWN", "OK", "UP", "OK"] if clear_before else []) + ["UP", "OK"]
    if mode == "native":
        assert [event[1] for event in before] == expected_prelaunch
        assert all(event[0] == "native" for event in before)
        assert before[-1] == ("native", "OK", 10)
    else:
        assert [event[1] for event in before if event[0] == "key"] == expected_prelaunch
        # App Info render wait is never postponed until after Open/activation.
        assert before[-1] == ("key", "OK", delay_ms)
        assert sum(event[1] for event in before if event[0] == "sleep") + len(expected_prelaunch) * delay_ms / 1000 == pytest.approx(duration)

    assert after == original_postlaunch_events(target, clear_data, post_clear_enabled, delay_ms)
    assert all(event[1] not in {"HOME", "LEFT", "RIGHT"} for event in before)
    assert worker.device.remote_repeat.call_args_list == [
        call("UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=10),
        call("DOWN", APP_ROWS[target], expected_package=JIOHOME_PACKAGE, delay_ms=10),
    ]
    worker._ensure_jio_remote_ready.assert_called_once_with()
    assert guard.call_count >= 2
    if mode == "flag_off":
        batch.assert_not_called()
    else:
        batch.assert_called_once_with(
            worker.device, clear_before=clear_before, open_app=True, before_input=guard,
        )


@pytest.mark.parametrize("clear_before", [False, True])
@pytest.mark.parametrize("open_app", [False, True])
def test_every_native_pattern_has_exact_budget_without_adding_exit_or_launch_waits(clear_before, open_app):
    steps = experimental.tv_prelaunch_steps(clear_before, open_app)
    keys = [key for key, _ in steps]
    assert sum(experimental.TV_PRELAUNCH_TAP_MS + pause for _, pause in steps) == 2035 + 1880 * int(clear_before) + 85 * int(open_app)
    assert keys == ["OK"] + (["DOWN", "OK", "UP", "OK"] if clear_before else []) + (["UP", "OK"] if open_app else [])
    assert steps[0][1] == 2000
    assert all(pause >= 0 for _, pause in steps)
    if clear_before:
        assert steps[2][1] == 750
        assert steps[4][1] == 980
    if open_app:
        assert steps[-1] == ("OK", 10)
    script = experimental.tv_prelaunch_script([(100, 200)] * len(steps), steps)
    assert script.count("Tap(100,200,35)") == len(steps)
    assert "BACK" not in script
    assert "HOME" not in script
    assert "UserWait(12000)" not in script
    assert "UserWait(30000)" not in script


@pytest.mark.parametrize("clear_before", [False, True])
@pytest.mark.parametrize("open_app", [False, True])
@pytest.mark.parametrize("delay_ms", [50, 62, 125])
def test_baseline_budget_counts_controls_and_preserves_transition_minimums(clear_before, open_app, delay_ms):
    info, confirmation, cleared = experimental.baseline_tv_prelaunch_waits(clear_before, open_app, delay_ms)
    count = 1 + 4 * int(clear_before) + 2 * int(open_app)
    assert sum((info, confirmation, cleared)) + count * delay_ms / 1000 == pytest.approx(4 if clear_before else 2 + count * delay_ms / 1000)
    assert info == 2
    assert confirmation >= (0.75 if clear_before else 0)
    assert cleared >= 0


@pytest.mark.parametrize("mode", ["unsupported_native", "flag_off"])
@pytest.mark.parametrize("target", APP_ROWS)
@pytest.mark.parametrize("clear_data", [False, True])
def test_unusable_high_delay_is_rejected_before_app_info_or_destructive_input(monkeypatch, mode, target, clear_data):
    worker = worker_at_list(tv_delay=801)
    worker.config.experimental_fast_mode = mode != "flag_off"
    clock = ProgrammedClock()
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    batch = Mock(return_value=False)
    monkeypatch.setattr(experimental, "run_tv_prelaunch", batch)
    notification = Mock()

    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_app(target, clear_data=clear_data, open_app=True, on_activation_step=notification)

    assert error.value.code == "invalid_remote_sequence"
    worker.device.remote_key.assert_not_called()
    notification.assert_not_called()
    assert clock.events == []


@pytest.mark.parametrize("target", APP_ROWS)
@pytest.mark.parametrize("clear_data", [False, True])
def test_uncertain_native_run_never_replays_fallback_or_sends_activation(monkeypatch, target, clear_data):
    worker = worker_at_list()
    worker.config.experimental_fast_mode = True
    worker.config.stb_hotstar_post_clear_enabled = True
    clock = ProgrammedClock()
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    batch = Mock(side_effect=WorkerError("tv_prelaunch_uncertain", "Synthetic interrupted native execution"))
    monkeypatch.setattr(experimental, "run_tv_prelaunch", batch)
    baseline = Mock(wraps=experimental.baseline_tv_prelaunch_waits)
    monkeypatch.setattr(experimental, "baseline_tv_prelaunch_waits", baseline)
    notification = Mock()

    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_app(target, clear_data=clear_data, open_app=True, on_activation_step=notification)

    assert error.value.code == "tv_prelaunch_uncertain"
    worker.device.remote_key.assert_not_called()
    notification.assert_not_called()
    baseline.assert_not_called()
    assert clock.events == []


@pytest.mark.parametrize("bad_delay", [True, None, 0, -1, 49, 62.0, "62", 801])
def test_invalid_baseline_delay_is_fail_closed(bad_delay):
    with pytest.raises(WorkerError) as error:
        experimental.baseline_tv_prelaunch_waits(True, True, bad_delay)
    assert error.value.code == "invalid_remote_sequence"


@pytest.mark.parametrize("delay_ms", [50, 62, 125, 375])
def test_optional_hotstar_post_clear_budget_counts_keys_and_reserves_confirmation(delay_ms):
    confirmation, cleared = experimental.hotstar_post_clear_waits(delay_ms)
    assert confirmation == 0.75
    assert cleared >= 0.75
    assert confirmation + cleared + 4 * delay_ms / 1000 == pytest.approx(3)


@pytest.mark.parametrize("bad_delay", [True, None, 0, -1, 49, 62.0, "62", 376])
def test_invalid_hotstar_post_clear_delay_is_fail_closed(bad_delay):
    with pytest.raises(WorkerError) as error:
        experimental.hotstar_post_clear_waits(bad_delay)
    assert error.value.code == "invalid_remote_sequence"


def test_hotstar_post_clear_bad_budget_stops_before_native_app_selection(monkeypatch):
    worker = worker_at_list(tv_delay=376)
    worker.config.experimental_fast_mode = True
    worker.config.stb_hotstar_post_clear_enabled = True
    batch = Mock()
    monkeypatch.setattr(experimental, "run_tv_prelaunch", batch)
    notification = Mock()
    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_app(
            "jiohotstar", clear_data=True, open_app=True, on_activation_step=notification,
        )
    assert error.value.code == "invalid_remote_sequence"
    batch.assert_not_called()
    worker.device.remote_key.assert_not_called()
    notification.assert_not_called()


@pytest.mark.parametrize(("clear_before", "open_app", "valid_delay", "invalid_delay"), [
    (True, True, 178, 179),
    (True, False, 250, 251),
    (False, True, 666, 667),
    (False, False, 2000, 2001),
])
def test_larger_key_delays_cannot_spend_reserved_transition_budget(clear_before, open_app, valid_delay, invalid_delay):
    waits = experimental.baseline_tv_prelaunch_waits(clear_before, open_app, valid_delay)
    count = 1 + 4 * int(clear_before) + 2 * int(open_app)
    assert sum(waits) + count * valid_delay / 1000 == pytest.approx(4 if clear_before else 2 + count * valid_delay / 1000)
    assert waits[0] == 2
    assert min(waits) >= 0
    with pytest.raises(WorkerError):
        experimental.baseline_tv_prelaunch_waits(clear_before, open_app, invalid_delay)
