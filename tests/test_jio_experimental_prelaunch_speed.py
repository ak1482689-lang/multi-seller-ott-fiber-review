"""Experimental input budgets and fences; all device operations are mocked."""
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from tests.test_jio_checkpoint_speed import APP_ROWS, worker_at_list
from workers import jio_experimental_speed as experimental
from workers.jio_stb_worker import (
    BOUNDED_UI_RECOVERY_ERRORS,
    INFRASTRUCTURE_RECOVERY_ERRORS,
    JIOHOME_PACKAGE,
    MYJIO_PACKAGE,
    RETRYABLE_STB_ERRORS,
    RETRYABLE_VERIFY_ERRORS,
    AdbDevice,
    WorkerConfig,
    WorkerError,
)


def fake_device(*, support=True):
    device = AdbDevice(SimpleNamespace())
    device._remote_script_support_ready = support
    device.screen_size = Mock(return_value=(1080, 2400))
    device._require_remote_context = Mock()
    device.require_foreground = Mock()
    device.scripts = []

    def push(*args, **_kwargs):
        assert args[0] == "push"
        device.scripts.append(Path(args[1]).read_text(encoding="ascii"))
        return ""

    def shell(*args, **_kwargs):
        if args[:3] == ("command", "-v", "monkey"):
            return "/system/bin/monkey"
        if args[:3] == ("toybox", "timeout", "--help"):
            return "usage: timeout [-s SIGNAL] DURATION COMMAND"
        if args[:2] == ("toybox", "timeout"):
            count = re.search(r"(?m)^count= (\d+)$", device.scripts[-1]).group(1)
            return f"Events injected: {count}\n:Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n// Monkey finished"
        return ""

    device.run = Mock(side_effect=push)
    device.shell = Mock(side_effect=shell)
    return device


def invoke(kind, device, guard=None):
    if kind == "tv":
        return experimental.run_tv_prelaunch(device, True, True, before_input=guard)
    return experimental.run_fast_clear(device, [(100 + index * 100, 400) for index in range(6)],
                                       MYJIO_PACKAGE, before_input=guard)


def native_calls(device):
    return [item for item in device.shell.call_args_list if item.args[:2] == ("toybox", "timeout")
            and "monkey" in item.args]


@pytest.mark.parametrize(("clear_before", "open_app", "expected"), [
    (False, False, (("OK", 2000),)),
    (False, True, (("OK", 2000), ("UP", 5), ("OK", 10))),
    (True, False, (("OK", 2000), ("DOWN", 5), ("OK", 750), ("UP", 5), ("OK", 980))),
    (True, True, (("OK", 2000), ("DOWN", 5), ("OK", 750), ("UP", 5), ("OK", 980), ("UP", 5), ("OK", 10))),
])
def test_only_prelaunch_controls_are_generated(clear_before, open_app, expected):
    steps = experimental.tv_prelaunch_steps(clear_before, open_app)
    assert steps == expected
    assert steps[0] == ("OK", 2000)
    assert not {"BACK", "HOME", "WAIT:12", "WAIT:30"} & {key for key, _ in steps}


def test_full_prelaunch_script_adds_two_second_info_wait_without_postlaunch_control():
    steps = experimental.tv_prelaunch_steps(True, True)
    script = experimental.tv_prelaunch_script([(100, 200)] * len(steps), steps)
    assert "count= 28" in script
    assert script.count("Tap(100,200,35)") == 7
    assert sum(int(item) for item in re.findall(r"UserWait\((\d+)\)", script)) == 3755
    assert 7 * 35 + 3755 == 4000
    assert not any(item in script for item in ("BACK", "HOME", "WAIT:12", "WAIT:30", "input text"))


@pytest.mark.parametrize("steps", [
    (), (("BACK", 70),), (("HOME", 70),), (("WAIT:12", 70),), (("OK", 71),),
    (("OK", 1000), ("DOWN", 5)), (("OK", 1000), ("UP", 5), ("OK", 10), ("BACK", 5)),
])
def test_arbitrary_or_postlaunch_step_patterns_are_rejected(steps):
    with pytest.raises(WorkerError):
        experimental.tv_prelaunch_script([(100, 200)] * len(steps), steps)


@pytest.mark.parametrize("points", [[], [(True, 20)], [(20, -1)], [(5001, 20)], [(1, 2, 3)], [None]])
def test_invalid_tv_coordinates_are_rejected(points):
    with pytest.raises(WorkerError):
        experimental.tv_prelaunch_script(points, experimental.tv_prelaunch_steps(False, False))


@pytest.mark.parametrize("options", [(0, True), (True, 1), (None, False), ("true", True)])
def test_nonboolean_prelaunch_options_are_rejected(options):
    with pytest.raises(WorkerError):
        experimental.tv_prelaunch_steps(*options)


@pytest.mark.parametrize("kind", ["tv", "clear"])
def test_successful_native_run_has_before_push_before_launch_and_after_guards(kind):
    device = fake_device()
    events = []
    guard = Mock(side_effect=lambda: events.append("guard"))
    push = device.run.side_effect
    device.run.side_effect = lambda *args, **kwargs: (events.append("push"), push(*args, **kwargs))[1]
    shell = device.shell.side_effect
    device.shell.side_effect = lambda *args, **kwargs: (
        events.append("launch" if "monkey" in args and "-f" in args else "cleanup"),
        shell(*args, **kwargs),
    )[1]
    assert invoke(kind, device, guard) is True
    assert events == ["guard", "push", "guard", "launch", "guard", "cleanup"]
    expected_package = JIOHOME_PACKAGE if kind == "tv" else MYJIO_PACKAGE
    context = device._require_remote_context if kind == "tv" else device.require_foreground
    assert context.call_args_list == [call(expected_package)] * 3
    assert len(native_calls(device)) == 1
    command = native_calls(device)[0]
    assert command.args[:5] == ("toybox", "timeout", "-s", "KILL", "8" if kind == "tv" else "5")
    assert command.kwargs["timeout"] == (13 if kind == "tv" else 10)
    assert command.args[6:8] == ("-p", expected_package)


def test_tv_coordinates_scale_from_the_verified_reference_remote():
    device = fake_device()
    device.screen_size.return_value = (540, 1200)
    assert experimental.run_tv_prelaunch(device, False, True) is True
    assert "Tap(270,948,35)" in device.scripts[0]
    assert "Tap(270,830,35)" in device.scripts[0]


@pytest.mark.parametrize("kind", ["tv", "clear"])
@pytest.mark.parametrize("support", [False, None])
def test_unsupported_native_runner_returns_false_before_any_push_or_input(kind, support):
    device = fake_device(support=support)
    if support is None:
        device.shell.return_value = "not supported"
        device.shell.side_effect = None
    assert invoke(kind, device) is False
    device.run.assert_not_called()
    assert not native_calls(device)


@pytest.mark.parametrize("kind", ["tv", "clear"])
def test_native_runner_support_is_checked_once_and_cached(kind):
    device = fake_device(support=None)
    assert invoke(kind, device) is True
    assert invoke(kind, device) is True
    assert device._remote_script_support_ready is True
    assert sum(item.args[:3] == ("command", "-v", "monkey") for item in device.shell.call_args_list) == 1


@pytest.mark.parametrize("kind", ["tv", "clear"])
@pytest.mark.parametrize("lost_before", [1, 2])
def test_job_fence_loss_before_push_or_launch_does_not_fallback_or_execute(kind, lost_before):
    device = fake_device()
    error = WorkerError("job_no_longer_owned", "Synthetic cancellation")
    guard = Mock(side_effect=([None] * (lost_before - 1)) + [error])
    with pytest.raises(WorkerError) as caught:
        invoke(kind, device, guard)
    assert caught.value is error
    assert not native_calls(device)
    assert device.run.call_count == lost_before - 1


@pytest.mark.parametrize("kind", ["tv", "clear"])
def test_foreground_loss_before_native_launch_is_not_silently_downgraded(kind):
    device = fake_device()
    context = device._require_remote_context if kind == "tv" else device.require_foreground
    context.side_effect = WorkerError("myjio_foreground_interrupted", "Synthetic unrelated foreground")
    with pytest.raises(WorkerError) as caught:
        invoke(kind, device)
    assert caught.value.code == "myjio_foreground_interrupted"
    assert not native_calls(device)
    device.run.assert_not_called()


@pytest.mark.parametrize("kind", ["tv", "clear"])
def test_push_failure_allows_baseline_only_before_execution(kind):
    device = fake_device()
    device.run.side_effect = WorkerError("adb_timeout", "Synthetic transfer timeout")
    assert invoke(kind, device) is False
    assert not native_calls(device)


@pytest.mark.parametrize("kind", ["tv", "clear"])
@pytest.mark.parametrize("result", [
    "Events injected: 4\n// Monkey finished",
    "Events injected: 28\n:Dropped: keys=1 pointers=0 trackballs=0 flips=0 rotations=0\n// Monkey finished",
    "** Error: injection failed",
    "",
])
def test_partial_native_execution_never_returns_false_or_replays(kind, result):
    device = fake_device()
    shell = device.shell.side_effect
    device.shell.side_effect = lambda *args, **kwargs: result if "monkey" in args and "-f" in args else shell(*args, **kwargs)
    with pytest.raises(WorkerError) as caught:
        invoke(kind, device)
    assert caught.value.code == ("tv_prelaunch_uncertain" if kind == "tv" else "experimental_input_uncertain")
    assert len(native_calls(device)) == 1
    assert device.run.call_count == 1


@pytest.mark.parametrize("kind", ["tv", "clear"])
@pytest.mark.parametrize("failure", [WorkerError("adb_timeout", "private=654321"), OSError("private=654321"), ValueError("private=654321")])
def test_early_native_failure_retains_fence_for_device_bound_and_sanitizes_exception(monkeypatch, kind, failure):
    device = fake_device()
    shell = device.shell.side_effect

    def fail_native(*args, **kwargs):
        if "monkey" in args and "-f" in args:
            raise failure
        return shell(*args, **kwargs)

    device.shell.side_effect = fail_native
    clock = SimpleNamespace(monotonic=Mock(side_effect=[100.0, 101.0]), sleep=Mock())
    monkeypatch.setattr(experimental, "time", clock)
    with pytest.raises(WorkerError) as caught:
        invoke(kind, device)
    assert caught.value.code == ("tv_prelaunch_uncertain" if kind == "tv" else "experimental_input_uncertain")
    assert "654321" not in str(caught.value)
    clock.sleep.assert_called_once_with(9.0 if kind == "tv" else 6.0)
    assert len(native_calls(device)) == 1


@pytest.mark.parametrize("kind", ["tv", "clear"])
def test_guard_loss_after_native_run_is_uncertain_and_never_baseline_fallback(kind):
    device = fake_device()
    guard = Mock(side_effect=[None, None, WorkerError("lease_lost", "Synthetic changed lease")])
    with pytest.raises(WorkerError) as caught:
        invoke(kind, device, guard)
    assert caught.value.code == ("tv_prelaunch_uncertain" if kind == "tv" else "experimental_input_uncertain")
    assert len(native_calls(device)) == 1


def test_fast_clear_script_uses_real_ctrl_meta_and_contains_no_secret_typing():
    device = fake_device()
    assert invoke("clear", device) is True
    script = device.scripts[0]
    assert "count= 48" in script
    assert script.count("UserWait(5)") == 6
    assert script.count("DispatchKey(0,0,0,29,0,4096,0,0)") == 6
    assert script.count("DispatchKey(0,0,1,29,0,4096,0,0)") == 6
    assert script.count("DispatchKey(0,0,0,67,0,0,0,0)") == 6
    assert script.count("DispatchKey(0,0,1,67,0,0,0,0)") == 6
    assert sum(map(int, re.findall(r"UserWait\((\d+)\)", script))) + 6 * 35 == 240
    assert not any(item in script for item in ("input text", "654321", "9000100016"))
    device._require_remote_context.assert_not_called()


@pytest.mark.parametrize("centers", [[], [(True, 2)], [(5001, 2)], [(1, -1)], [(1, 2, 3)], [None], [(1, 2)] * 7])
def test_fast_clear_rejects_unsafe_coordinates_before_any_device_command(centers):
    device = fake_device()
    with pytest.raises(WorkerError):
        experimental.run_fast_clear(device, centers, MYJIO_PACKAGE)
    device.run.assert_not_called()
    device.shell.assert_not_called()


def test_fast_clear_cannot_target_an_unrelated_package():
    device = fake_device()
    with pytest.raises(WorkerError):
        experimental.run_fast_clear(device, [(1, 2)], "com.example.bank")
    device.run.assert_not_called()
    device.shell.assert_not_called()


@pytest.mark.parametrize("code", ["tv_prelaunch_uncertain", "experimental_input_uncertain"])
def test_uncertain_experimental_input_is_not_in_automatic_retry_sets(code):
    assert code not in RETRYABLE_STB_ERRORS
    assert code not in RETRYABLE_VERIFY_ERRORS
    assert code not in INFRASTRUCTURE_RECOVERY_ERRORS
    assert code not in BOUNDED_UI_RECOVERY_ERRORS


def test_file_launched_worker_uses_its_existing_error_class(monkeypatch):
    class MainWorkerError(WorkerError):
        pass

    monkeypatch.setitem(experimental.sys.modules, "__main__", SimpleNamespace(
        __file__="C:/synthetic/workers/jio_stb_worker.py", WorkerError=MainWorkerError,
    ))
    with pytest.raises(MainWorkerError):
        experimental.tv_prelaunch_steps("true", False)


@pytest.mark.parametrize("target", APP_ROWS)
@pytest.mark.parametrize("enabled", [False, True])
def test_experiment_is_only_prelaunch_and_preserves_each_apps_waits_and_exit_keys(monkeypatch, target, enabled):
    worker = worker_at_list()
    worker.config.experimental_fast_mode = enabled
    batch = Mock(return_value=True)
    monkeypatch.setattr(experimental, "run_tv_prelaunch", batch)
    clock = SimpleNamespace(monotonic=Mock(return_value=100), sleep=Mock())
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    guard = Mock()
    events = []
    worker.device.remote_key.side_effect = lambda key, **kwargs: events.append((key, kwargs["delay_ms"]))

    worker.clear_and_open_app(target, clear_data=True, open_app=True, before_sensitive_step=guard,
                              on_activation_step=lambda: events.append(("ACTIVATION", None)))

    expected_postlaunch = {
        "jiohotstar": [("WAIT:12", 62), ("OK", 62), ("WAIT:5", 62), ("OK", 62), ("WAIT:5", 62),
                       ("BACK", 62), ("BACK", 62), ("BACK", 62)],
        "hoichoi": [("WAIT:10", 62), ("BACK", 62), ("UP", 62), ("OK", 62), ("BACK", 62)],
        "sonyliv": [("WAIT:10", 62), ("BACK", 62), ("BACK", 62), ("OK", 62), ("BACK", 62)],
        "zee5": [("WAIT:10", 62), ("OK", 62), ("DOWN", 62), ("DOWN", 62), ("OK", 62),
                 ("WAIT:5", 62), ("BACK", 62), ("UP", 62), ("OK", 62), ("BACK", 62)],
    }[target]
    baseline = [(key, 62) for key in ("OK", "DOWN", "OK", "UP", "OK", "UP", "OK")]
    assert events == ([] if enabled else baseline) + [("ACTIVATION", None)] + expected_postlaunch
    assert clock.sleep.call_args_list == ([] if enabled else [call(2.0), call(0.75), call(0.816)])
    assert worker.device.remote_repeat.call_args_list == [
        call("UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=10),
        call("DOWN", APP_ROWS[target], expected_package=JIOHOME_PACKAGE, delay_ms=10),
    ]
    if enabled:
        batch.assert_called_once_with(worker.device, clear_before=True, open_app=True, before_input=guard)
    else:
        batch.assert_not_called()


def test_optional_hotstar_post_clear_uses_three_second_budget_after_unchanged_exit(monkeypatch):
    worker = worker_at_list()
    worker.config.experimental_fast_mode = True
    worker.config.stb_hotstar_post_clear_enabled = True
    batch = Mock(return_value=True)
    monkeypatch.setattr(experimental, "run_tv_prelaunch", batch)
    clock = SimpleNamespace(monotonic=Mock(return_value=100), sleep=Mock())
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    worker.clear_and_open_app("jiohotstar", clear_data=True, open_app=True)
    batch.assert_called_once_with(worker.device, clear_before=False, open_app=True, before_input=None)
    assert [item.args[0] for item in worker.device.remote_key.call_args_list] == [
        "WAIT:12", "OK", "WAIT:5", "OK", "WAIT:5", "BACK", "BACK", "DOWN", "OK", "UP", "OK", "BACK",
    ]
    assert all(item.kwargs["delay_ms"] == 62 for item in worker.device.remote_key.call_args_list)
    assert clock.sleep.call_args_list == [call(0.75), call(2.002)]


def test_main_worker_uses_baseline_prelaunch_only_when_native_execution_never_started(monkeypatch):
    worker = worker_at_list()
    worker.config.experimental_fast_mode = True
    monkeypatch.setattr(experimental, "run_tv_prelaunch", Mock(return_value=False))
    clock = SimpleNamespace(monotonic=Mock(return_value=100), sleep=Mock())
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    worker.clear_and_open_app("zee5", clear_data=True, open_app=True)
    assert [item.args[0] for item in worker.device.remote_key.call_args_list][:7] == [
        "OK", "DOWN", "OK", "UP", "OK", "UP", "OK",
    ]
    assert clock.sleep.call_args_list == [call(2.0), call(0.75), call(0.816)]


def test_main_worker_stops_without_baseline_replay_or_postlaunch_steps_on_uncertain_batch(monkeypatch):
    worker = worker_at_list()
    worker.config.experimental_fast_mode = True
    monkeypatch.setattr(experimental, "run_tv_prelaunch", Mock(side_effect=WorkerError(
        "tv_prelaunch_uncertain", "Synthetic interrupted native run",
    )))
    clock = SimpleNamespace(monotonic=Mock(return_value=100), sleep=Mock())
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    notice = Mock()
    with pytest.raises(WorkerError) as caught:
        worker.clear_and_open_app("zee5", clear_data=True, open_app=True,
                                  on_activation_step=notice)
    assert caught.value.code == "tv_prelaunch_uncertain"
    worker.device.remote_key.assert_not_called()
    clock.sleep.assert_not_called()
    notice.assert_not_called()


def test_unset_experimental_flag_keeps_worker_configuration_off(monkeypatch):
    from cryptography.fernet import Fernet

    monkeypatch.setenv("MONGO_URI", "mongodb://synthetic.invalid")
    monkeypatch.setenv("MONGO_DB_NAME", "synthetic")
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("JIO_PHONE_SERIAL", "SYNTHETIC-SERIAL")
    monkeypatch.delenv("JIO_EXPERIMENTAL_FAST_MODE", raising=False)
    assert WorkerConfig.from_env().experimental_fast_mode is False
