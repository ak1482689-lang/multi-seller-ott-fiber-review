"""Bounded Generate readiness capture: synthetic output only, no live ADB."""

import re
from types import SimpleNamespace
from unittest.mock import Mock
from xml.etree.ElementTree import SubElement, tostring

import pytest

from tests.test_jio_mobile_replacement_safety import NEW_NUMBER, editor
from workers.jio_stb_worker import (
    GENERATE_OTP_CAPTURE_DEVICE_SECONDS,
    GENERATE_OTP_CAPTURE_HOST_SECONDS,
    MYJIO_PACKAGE,
    AdbDevice,
    JioWorker,
    WorkerError,
)


def foreground(package):
    return f"mCurrentFocus=Window{{synthetic u0 {package}/.MainActivity}}"


def output_for(command, root=None, *, before=MYJIO_PACKAGE, after=MYJIO_PACKAGE):
    token = re.search(r"JIO_CAPTURE_[0-9a-f]+", command).group()
    xml = tostring(root if root is not None else editor(NEW_NUMBER), encoding="unicode")
    return (
        f"\n{token}_BEFORE\n{foreground(before)}\n{token}_UI\n{xml}"
        f"\n{token}_AFTER\n{foreground(after)}\n{token}_END\n"
    )


def capture_device(response=None):
    device = object.__new__(AdbDevice)
    device.run = Mock(side_effect=response or (lambda _shell, command, **_: output_for(command)))
    device.shell = Mock()
    device.dump_ui = Mock(return_value=editor(NEW_NUMBER))
    return device


def test_complete_capture_has_one_bounded_call_and_no_secret_or_input_script(caplog):
    device = capture_device()
    with caplog.at_level("INFO", logger="jio_stb_worker"):
        root = device.dump_generate_ui()

    assert JioWorker._mobile_edit_digits(JioWorker._mobile_edit_node(root)) == NEW_NUMBER
    device.run.assert_called_once()
    args, options = device.run.call_args
    assert args[0] == "shell"
    assert f"toybox timeout -s KILL {GENERATE_OTP_CAPTURE_DEVICE_SECONDS} sh -c" in args[1]
    assert options == {"timeout": GENERATE_OTP_CAPTURE_HOST_SECONDS, "check": False}
    assert args[1].count("dumpsys window windows") == 2
    assert "uiautomator dump" in args[1]
    assert "--compressed" not in args[1]  # Full tree keeps provider-error evidence.
    assert not any(secret in args[1] for secret in (NEW_NUMBER, "input tap", "input text", "keyevent"))
    device.shell.assert_not_called()
    device.dump_ui.assert_not_called()
    assert "mode=batch elapsed=" in caplog.text
    assert NEW_NUMBER not in caplog.text


def test_repeated_captures_have_unique_paths_and_markers():
    device = capture_device()
    device.dump_generate_ui()
    device.dump_generate_ui()
    commands = [call.args[1] for call in device.run.call_args_list]
    assert re.search(r"/data/local/tmp/jio_generate_[0-9a-f]+\.xml", commands[0]).group() != re.search(
        r"/data/local/tmp/jio_generate_[0-9a-f]+\.xml", commands[1],
    ).group()
    assert re.search(r"JIO_CAPTURE_[0-9a-f]+", commands[0]).group() != re.search(
        r"JIO_CAPTURE_[0-9a-f]+", commands[1],
    ).group()
    assert device.run.call_count == 2
    device.dump_ui.assert_not_called()


@pytest.mark.parametrize("changed_side", ["before", "after"])
def test_explicit_foreground_change_never_falls_back_or_returns_ui(changed_side):
    device = capture_device(lambda _shell, command, **_: output_for(
        command, **{changed_side: "com.example.unrelated"},
    ))
    with pytest.raises(WorkerError) as error:
        device.dump_generate_ui()
    assert error.value.code == "myjio_foreground_interrupted"
    device.dump_ui.assert_not_called()
    device.shell.assert_not_called()


@pytest.mark.parametrize("invalid_xml", ["", "<broken>", "<node />"])
def test_invalid_or_empty_ui_cannot_reuse_a_previous_tree(invalid_xml):
    def response(_shell, command, **_):
        output = output_for(command)
        return re.sub(r"<hierarchy>.*?</hierarchy>", invalid_xml, output)

    device = capture_device(response)
    with pytest.raises(WorkerError) as error:
        device.dump_generate_ui()
    assert error.value.code == "ui_dump_invalid"
    device.dump_ui.assert_not_called()


def test_interrupted_capture_is_bounded_and_cleaned_without_baseline_or_input():
    device = capture_device(lambda _shell, command, **_: output_for(command).rsplit("_END", 1)[0])
    with pytest.raises(WorkerError) as error:
        device.dump_generate_ui()
    assert error.value.code == "adb_timeout"
    device.dump_ui.assert_not_called()
    device.shell.assert_called_once()
    assert device.shell.call_args.args[:2] == ("rm", "-f")
    assert re.fullmatch(r"/data/local/tmp/jio_generate_[0-9a-f]+\.xml", device.shell.call_args.args[2])
    assert device.shell.call_args.kwargs == {"timeout": 3}


def test_host_timeout_never_authorizes_baseline_or_input():
    device = capture_device(Mock(side_effect=WorkerError("adb_timeout", "Synthetic host timeout")))
    with pytest.raises(WorkerError) as error:
        device.dump_generate_ui()
    assert error.value.code == "adb_timeout"
    device.dump_ui.assert_not_called()
    device.shell.assert_called_once()


def test_unsupported_batch_falls_back_to_fresh_capture_and_is_not_retried():
    device = capture_device(lambda *_args, **_kwargs: "")
    assert device.dump_generate_ui().tag == "hierarchy"
    assert device.dump_generate_ui().tag == "hierarchy"
    device.run.assert_called_once()
    assert device.dump_ui.call_count == 2
    device.dump_ui.assert_called_with(expected_package=MYJIO_PACKAGE)


def test_unrecognized_foreground_uses_existing_activity_fallback_not_xml_inference():
    def response(_shell, command, **_):
        return output_for(command).replace(foreground(MYJIO_PACKAGE), "no focus field")

    device = capture_device(response)
    assert device.dump_generate_ui().tag == "hierarchy"
    device.dump_ui.assert_called_once_with(expected_package=MYJIO_PACKAGE)
    assert device._generate_capture_supported is False


@pytest.mark.parametrize("not_ready", [
    "incomplete", "disabled", "missing_enabled", "missing_bounds", "zero_bounds",
    "malformed_bounds", "negative_bounds", "inverted_bounds",
])
def test_fast_capture_still_requires_full_number_and_explicit_enabled_button(monkeypatch, not_ready):
    root = editor(NEW_NUMBER[:-1] if not_ready == "incomplete" else NEW_NUMBER)
    button = next(node for node in root.iter("node") if node.attrib.get("text") == "Generate OTP")
    if not_ready == "disabled":
        button.set("enabled", "false")
    elif not_ready == "missing_enabled":
        del button.attrib["enabled"]
    elif not_ready == "missing_bounds":
        del button.attrib["bounds"]
    elif not_ready == "zero_bounds":
        button.set("bounds", "[0,0][0,0]")
    elif not_ready == "malformed_bounds":
        button.set("bounds", "100 1100 980 1300")
    elif not_ready == "negative_bounds":
        button.set("bounds", "[-100,1100][980,1300]")
    elif not_ready == "inverted_bounds":
        button.set("bounds", "[980,1300][100,1100]")
    device = capture_device(lambda _shell, command, **_: output_for(command, root))
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    worker.device = device
    worker._recover_myjio_network_screen = lambda value: value
    sleeps = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleeps)

    with pytest.raises(WorkerError) as error:
        worker._wait_for_generate_otp(NEW_NUMBER, timeout=0)

    assert error.value.code == "mobile_input_not_ready"
    device.run.assert_called_once()
    device.dump_ui.assert_not_called()
    sleeps.assert_not_called()


def test_disabled_then_enabled_button_uses_one_fresh_capture_per_retry(monkeypatch):
    disabled = editor(NEW_NUMBER)
    next(node for node in disabled.iter("node") if node.attrib.get("text") == "Generate OTP").set(
        "enabled", "false",
    )
    roots = iter([disabled, editor(NEW_NUMBER)])
    device = capture_device(lambda _shell, command, **_: output_for(command, next(roots)))
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=True)
    worker.device = device
    worker._recover_myjio_network_screen = lambda root: root
    sleeps = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleeps)

    _, button = worker._wait_for_generate_otp(NEW_NUMBER)

    assert button.attrib["enabled"] == "true"
    assert device.run.call_count == 2
    device.dump_ui.assert_not_called()
    sleeps.assert_called_once_with(0.010)


def test_full_tree_keeps_visible_provider_limit_and_blocks_generate():
    root = editor(NEW_NUMBER)
    SubElement(root, "node", text="Maximum OTP limit reached")
    device = capture_device(lambda _shell, command, **_: output_for(command, root))
    worker = object.__new__(JioWorker)
    worker.device = device
    worker._recover_myjio_network_screen = lambda value: value
    with pytest.raises(WorkerError) as error:
        worker._wait_for_generate_otp(NEW_NUMBER, timeout=0)
    assert error.value.code == "provider_otp_limit"
    device.run.assert_called_once()
    device.dump_ui.assert_not_called()
