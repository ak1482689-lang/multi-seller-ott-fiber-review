"""The real OBS protocol adapter against a finite synthetic wire, no live I/O."""
import base64
import hashlib
import importlib
from io import BytesIO
import json

from PIL import Image
import pytest


def api():
    return importlib.import_module("workers.jio_tv_obs")


def config(tmp_path, **changes):
    data = {"server_enabled": True, "auth_required": True, "server_port": 4455,
            "server_password": "synthetic-only-password"}
    data.update(changes)
    path = tmp_path / "obs-config.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def image_data():
    output = BytesIO()
    Image.new("RGB", (1280, 720), (20, 21, 22)).save(output, format="PNG")
    return "data:image/png;base64," + base64.b64encode(output.getvalue()).decode()


class Wire:
    def __init__(self):
        self.sent = []
        self.closed = False
        self.pending = None
        self.phase = 0
        self.inputs = [{"inputName": "Video Capture Device", "inputUuid": "source-one",
                        "inputKind": "dshow_input", "unversionedInputKind": "dshow_input"}]
        self.hook = lambda response, count: response
        self.timeout = False
        self.requests = 0

    def send(self, text):
        message = json.loads(text)
        self.sent.append(message)
        self.pending = message

    def recv(self, timeout):
        assert 0 < timeout <= 3
        if self.timeout:
            raise TimeoutError("private diagnostic content")
        if self.phase == 0:
            self.phase = 1
            message = {"op": 0, "d": {"rpcVersion": 1, "authentication": {
                "salt": "test-salt", "challenge": "test-challenge"}}}
        elif self.phase == 1:
            self.phase = 2
            assert self.pending["op"] == 1
            secret = base64.b64encode(hashlib.sha256(b"synthetic-only-passwordtest-salt").digest()).decode()
            answer = base64.b64encode(hashlib.sha256((secret + "test-challenge").encode()).digest()).decode()
            assert self.pending["d"] == {"rpcVersion": 1, "eventSubscriptions": 0, "authentication": answer}
            message = {"op": 2, "d": {"negotiatedRpcVersion": 1}}
        else:
            request = self.pending["d"]
            name = request["requestType"]
            self.requests += 1
            if name == "GetInputList":
                response = {"inputs": self.inputs}
            elif name == "GetSourceActive":
                assert request["requestData"] == {"sourceUuid": "source-one"}
                response = {"videoActive": True, "videoShowing": True}
            elif name == "GetSourceScreenshot":
                assert request["requestData"] == {"sourceUuid": "source-one", "imageFormat": "png",
                                                  "imageWidth": 1280, "imageHeight": 720}
                response = {"imageData": image_data()}
            else:
                raise AssertionError("Unexpected/mutating OBS request")
            message = {"op": 7, "d": {"requestType": name, "requestId": request["requestId"],
                        "requestStatus": {"result": True, "code": 100}, "responseData": response}}
        return json.dumps(self.hook(message, self.requests))

    def close(self):
        self.closed = True


class Connector:
    def __init__(self, wire):
        self.wire = wire
        self.options = []

    def __call__(self, url, **options):
        self.options.append((url, options))
        return self.wire


def client(tmp_path, wire=None):
    module = api()
    wire = wire or Wire()
    connector = Connector(wire)
    capture = module.ObsCapture(module.ObsSettings.from_config(config(tmp_path)),
                                "Video Capture Device", connector=connector)
    return module, capture, wire, connector


def test_handshake_and_capture_pin_source_uuid_and_issue_only_read_requests(tmp_path):
    module, capture, wire, connector = client(tmp_path)
    with capture:
        first = capture.capture()
        second = capture.capture()
        assert first.sequence == 1 and second.sequence == 2
        assert first.session == second.session
        assert first.source_uuid == "source-one"
        assert first.started_at <= first.captured_at <= second.started_at <= second.captured_at
        assert first.png.startswith(b"\x89PNG\r\n\x1a\n")
        assert (first.width, first.height) == (1280, 720)
        assert "png=" not in repr(first) and "source-one" not in repr(first)
        assert "synthetic-only-password" not in repr(capture)
        assert "synthetic-only-password" not in repr(capture.settings)
    assert wire.closed
    assert len(connector.options) == 1
    url, options = connector.options[0]
    assert url == "ws://127.0.0.1:4455"
    assert options["proxy"] is None and options["compression"] is None
    assert options["open_timeout"] <= 3 and options["close_timeout"] <= 1
    assert options["max_size"] <= 8 * 1024 * 1024
    assert options["logger"].propagate is False
    assert [message["d"]["requestType"] for message in wire.sent if message["op"] == 6] == [
        "GetInputList", "GetInputList", "GetSourceActive", "GetSourceScreenshot", "GetInputList", "GetSourceActive",
        "GetInputList", "GetSourceActive", "GetSourceScreenshot", "GetInputList", "GetSourceActive",
    ]


@pytest.mark.parametrize("changes", [
    {"server_enabled": False}, {"server_enabled": 1}, {"auth_required": False},
    {"auth_required": "true"}, {"server_port": True}, {"server_port": "4455"},
    {"server_port": 0}, {"server_port": 65536}, {"server_password": ""},
    {"server_password": None},
])
def test_unsafe_config_is_rejected_without_echoing_password(tmp_path, changes):
    module = api()
    with pytest.raises(module.ObsCaptureError) as failure:
        module.ObsSettings.from_config(config(tmp_path, **changes))
    assert "synthetic-only-password" not in str(failure.value)


def test_local_endpoint_cannot_be_replaced_by_host_url_or_userinfo(tmp_path):
    module = api()
    settings = module.ObsSettings.from_config(config(tmp_path, server_host="https://other-host.invalid"))
    wire = Wire()
    connector = Connector(wire)
    with module.ObsCapture(settings, "Video Capture Device", connector=connector):
        pass
    assert connector.options[0][0] == "ws://127.0.0.1:4455"


@pytest.mark.parametrize("kind", ["window_capture", "browser_source", "ffmpeg_source"])
def test_non_capture_source_cannot_be_accepted_as_the_stb(tmp_path, kind):
    module, capture, wire, connector = client(tmp_path)
    wire.inputs[0]["inputKind"] = kind
    with pytest.raises(module.ObsCaptureError) as failure:
        with capture:
            pass
    assert failure.value.code == "obs_source_unqualified"
    assert wire.closed


def test_duplicate_source_name_does_not_pick_arbitrary_first_match(tmp_path):
    module, capture, wire, _ = client(tmp_path)
    wire.inputs.append(dict(wire.inputs[0], inputUuid="other-source"))
    with pytest.raises(module.ObsCaptureError, match="obs_source_unqualified"):
        with capture:
            pass
    assert wire.closed


@pytest.mark.parametrize("mutate,code", [
    (lambda m: {"op": 0, "d": {"rpcVersion": 1}}, "obs_auth_required"),
    (lambda m: {"op": 0, "d": {"rpcVersion": False, "authentication": {}}}, "obs_protocol_invalid"),
    (lambda m: {"op": 0, "d": {"rpcVersion": 0, "authentication": {}}}, "obs_protocol_invalid"),
    (lambda m: {"op": 0, "d": {"rpcVersion": 1, "authentication": {"salt": [], "challenge": "x"}}}, "obs_protocol_invalid"),
    (lambda m: {"op": 0, "d": []}, "obs_protocol_invalid"),
    (lambda m: [], "obs_protocol_invalid"),
])
def test_invalid_or_unauthenticated_hello_closes_before_any_request(tmp_path, mutate, code):
    module, capture, wire, _ = client(tmp_path)
    wire.hook = lambda m, count: mutate(m) if m.get("op") == 0 else m
    with pytest.raises(module.ObsCaptureError) as failure:
        with capture:
            pass
    assert failure.value.code == code
    assert wire.sent == [] and wire.closed


@pytest.mark.parametrize("mutation", ["id", "type", "failure", "shape", "result-bool", "code-bool"])
def test_bad_correlation_or_response_never_returns_frame_and_closes(tmp_path, mutation):
    module, capture, wire, _ = client(tmp_path)
    with capture:
        def hook(message, count):
            data = message["d"]
            if mutation == "id": data["requestId"] = "old-reply"
            elif mutation == "type": data["requestType"] = "SetInputSettings"
            elif mutation == "failure": data["requestStatus"] = {"result": False, "code": 600, "comment": "private detail"}
            elif mutation == "shape": data["responseData"] = []
            elif mutation == "result-bool": data["requestStatus"]["result"] = 1
            elif mutation == "code-bool": data["requestStatus"]["code"] = True
            return message
        wire.hook = hook
        with pytest.raises(module.ObsCaptureError) as failure:
            capture.capture()
        assert "private" not in str(failure.value)
        assert wire.closed


def test_source_replacement_between_screenshot_and_result_is_not_accepted(tmp_path):
    module, capture, wire, _ = client(tmp_path)
    with capture:
        def hook(message, count):
            if message["d"]["requestType"] == "GetSourceScreenshot":
                wire.inputs[0]["inputUuid"] = "replaced-source"
            return message
        wire.hook = hook
        with pytest.raises(module.ObsCaptureError, match="obs_source_changed"):
            capture.capture()
        assert wire.closed


@pytest.mark.parametrize("value", [False, 1, None])
def test_inactive_or_unknown_source_state_rejects_capture_before_screenshot(tmp_path, value):
    module, capture, wire, _ = client(tmp_path)
    with capture:
        def hook(message, count):
            if message["d"]["requestType"] == "GetSourceActive":
                message["d"]["responseData"]["videoActive"] = value
            return message
        wire.hook = hook
        with pytest.raises(module.ObsCaptureError, match="obs_source_inactive"):
            capture.capture()
        assert not any(m["d"].get("requestType") == "GetSourceScreenshot" for m in wire.sent)


@pytest.mark.parametrize("payload", [None, [], "", "data:image/jpeg;base64,YWJj", "data:image/png;base64,@@@", "data:image/png;base64,YWJj"])
def test_bad_image_payload_is_rejected_without_raw_content_in_error(tmp_path, payload):
    module, capture, wire, _ = client(tmp_path)
    with capture:
        def hook(message, count):
            if message["d"]["requestType"] == "GetSourceScreenshot":
                message["d"]["responseData"]["imageData"] = payload
            return message
        wire.hook = hook
        with pytest.raises(module.ObsCaptureError, match="obs_image_invalid"):
            capture.capture()
        assert wire.closed


def test_timeout_closes_and_does_not_reconnect_or_repeat_screenshot(tmp_path):
    module, capture, wire, connector = client(tmp_path)
    with capture:
        wire.timeout = True
        with pytest.raises(module.ObsCaptureError) as failure:
            capture.capture()
        assert failure.value.code == "obs_transport_unavailable"
        assert "private" not in str(failure.value)
        with pytest.raises(module.ObsCaptureError, match="obs_not_connected"):
            capture.capture()
        assert len(connector.options) == 1
        assert wire.closed


def test_transport_debug_logger_cannot_emit_secret_frames_even_when_root_debug(tmp_path, caplog):
    import logging
    module, capture, wire, connector = client(tmp_path)
    with caplog.at_level(logging.DEBUG):
        with capture:
            _, options = connector.options[0]
            options["logger"].debug("private password and screenshot contents")
    assert "private password" not in caplog.text


@pytest.mark.parametrize("size", [(32, 32), (1920, 1080), (1281, 720), (1280, 721)])
def test_unqualified_image_dimensions_never_escape_as_an_observation(tmp_path, size):
    module, capture, wire, _ = client(tmp_path)
    output = BytesIO()
    Image.new("RGB", size).save(output, "PNG")
    value = "data:image/png;base64," + base64.b64encode(output.getvalue()).decode()
    with capture:
        def hook(message, count):
            if message["d"]["requestType"] == "GetSourceScreenshot":
                message["d"]["responseData"]["imageData"] = value
            return message
        wire.hook = hook
        with pytest.raises(module.ObsCaptureError, match="obs_image_invalid"):
            capture.capture()
        assert wire.closed


def test_oversized_or_unreadable_config_never_opens_a_connection(tmp_path):
    module = api()
    path = tmp_path / "config"
    path.write_bytes(b"x" * 65537)
    with pytest.raises(module.ObsCaptureError, match="obs_config_invalid"):
        module.ObsSettings.from_config(path)
    path.write_bytes(b"not-json")
    with pytest.raises(module.ObsCaptureError, match="obs_config_unavailable"):
        module.ObsSettings.from_config(path)


def test_oversized_image_is_bounded_before_base64_decode(tmp_path):
    module, capture, wire, _ = client(tmp_path)
    with capture:
        def hook(message, count):
            if message["d"]["requestType"] == "GetSourceScreenshot":
                message["d"]["responseData"]["imageData"] = "data:image/png;base64," + "A" * (6 * 1024 * 1024)
            return message
        wire.hook = hook
        with pytest.raises(module.ObsCaptureError, match="obs_image_invalid"):
            capture.capture()
