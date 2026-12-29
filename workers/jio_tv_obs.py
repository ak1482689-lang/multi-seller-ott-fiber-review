"""Authenticated, loopback-only, read-only OBS v5 source frames.

A new screenshot request is NOT proof that a capture card is producing live
video. The qualified TV observer must additionally check signal, expected UI,
source identity and post-action changes before authorizing device input.
No source settings, screenshots or credentials are written to disk/logs here.
"""
import asyncio
import base64
import hashlib
import json
import logging
import math
import threading
import time
import uuid
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path

from workers.jio_tv_observer import _await_owned


class ObsCaptureError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _qualified_png_quality(value):
    # None preserves the old wire exactly. Only the separately measured
    # lossless PNG setting is exposed; no arbitrary format/size/quality input.
    return value is None or (type(value) is int and value == 80)


@dataclass(frozen=True)
class ObsSettings:
    port: int
    password: str = field(repr=False)

    def __post_init__(self):
        if (type(self.port) is not int or not 1 <= self.port <= 65535
                or not isinstance(self.password, str) or not 1 <= len(self.password) <= 1024):
            raise ObsCaptureError("obs_config_invalid")

    @classmethod
    def from_config(cls, path: Path) -> "ObsSettings":
        try:
            with Path(path).open("rb") as source:
                raw = source.read(65537)
            if len(raw) > 65536:
                raise ObsCaptureError("obs_config_invalid")
            value = json.loads(raw.decode("utf-8-sig"))
        except ObsCaptureError:
            raise
        except Exception:
            raise ObsCaptureError("obs_config_unavailable") from None
        if not isinstance(value, dict):
            raise ObsCaptureError("obs_config_invalid")
        if value.get("server_enabled") is not True:
            raise ObsCaptureError("obs_server_disabled")
        if value.get("auth_required") is not True:
            raise ObsCaptureError("obs_auth_required")
        return cls(value.get("server_port"), value.get("server_password"))


@dataclass(frozen=True)
class ObsFrame:
    session: str = field(repr=False)
    sequence: int
    started_at: float
    captured_at: float
    source_uuid: str = field(repr=False)
    png: bytes = field(repr=False)
    width: int
    height: int


@dataclass(frozen=True)
class ObsSourceRoute:
    studio_mode: bool
    program: str
    preview: str

    @property
    def disposition(self) -> str:
        if not self.studio_mode:
            return "studio_mode_off"
        if "nested_unverified" in (self.program, self.preview):
            return "nested_route_unverified"
        if self.preview == "enabled_direct" and self.program != "enabled_direct":
            return "preview_only"
        if self.program == "enabled_direct" and self.preview != "enabled_direct":
            return "program_only"
        if self.program == self.preview == "enabled_direct":
            return "both_direct"
        return "neither_direct"


def _connect(url, **options):
    try:
        from websockets.sync.client import connect
    except ImportError:
        raise ObsCaptureError("obs_dependency_missing") from None
    return connect(url, **options)


class ObsCapture:
    """One bounded authenticated connection; any uncertain result closes it.

    Source UUID and capture kind are pinned at connect, rechecked around every
    screenshot. A replaced source needs explicit requalification; this class
    never silently repins/reconnects during capture. RPCs are read-only.
    """
    _READS = frozenset({
        "GetInputList", "GetSourceActive", "GetSourceScreenshot",
        "GetStudioModeEnabled", "GetSceneList", "GetSceneItemList",
    })
    _MAX_MESSAGE = 8 * 1024 * 1024

    def __init__(self, settings: ObsSettings, source_name: str, *, connector=_connect, clock=time.monotonic,
                 batch_capture=False, png_compression_quality=None, frame_response_seconds=2):
        if (not isinstance(settings, ObsSettings) or not isinstance(source_name, str)
                or not 1 <= len(source_name) <= 256 or not callable(clock) or type(batch_capture) is not bool
                or not _qualified_png_quality(png_compression_quality)
                or type(frame_response_seconds) is not int or frame_response_seconds not in {2, 5, 20}
                or (frame_response_seconds != 2 and batch_capture is not True)):
            raise ObsCaptureError("obs_config_invalid")
        self.settings = settings
        self._source_name = source_name
        self._connector = connector
        self._clock = clock
        self._batch_capture = batch_capture
        self._png_compression_quality = png_compression_quality
        self._frame_response_seconds = frame_response_seconds
        self._last_clock = -math.inf
        self._wire = None
        self._session = ""
        self._source_uuid = ""
        self._sequence = 0
        self._request_sequence = 0
        self._lock = threading.Lock()
        self._async_lock = threading.Lock()
        self._async_held = False
        # Never let the transport's DEBUG frame logging emit passwords/PNGs.
        self._wire_logger = logging.Logger("jio_obs_private_transport")
        self._wire_logger.propagate = False
        self._wire_logger.disabled = True

    def __enter__(self):
        with self._lock:
            if self._wire is not None:
                raise ObsCaptureError("obs_already_connected")
            try:
                self._wire = self._connector(
                    f"ws://127.0.0.1:{self.settings.port}", proxy=None,
                    compression=None, open_timeout=2, close_timeout=1,
                    ping_interval=None, max_size=self._MAX_MESSAGE, max_queue=4,
                    logger=self._wire_logger,
                )
                hello = self._receive()
                data = hello["d"]
                if hello["op"] != 0 or type(data.get("rpcVersion")) is not int or data["rpcVersion"] < 1:
                    raise ObsCaptureError("obs_protocol_invalid")
                auth = data.get("authentication")
                if auth is None:
                    raise ObsCaptureError("obs_auth_required")
                if (not isinstance(auth, dict) or any(
                        not isinstance(auth.get(key), str) or not 1 <= len(auth[key]) <= 1024
                        for key in ("salt", "challenge"))):
                    raise ObsCaptureError("obs_protocol_invalid")
                secret = base64.b64encode(hashlib.sha256(
                    (self.settings.password + auth["salt"]).encode("utf-8")).digest()).decode("ascii")
                answer = base64.b64encode(hashlib.sha256(
                    (secret + auth["challenge"]).encode("utf-8")).digest()).decode("ascii")
                self._send({"op": 1, "d": {"rpcVersion": 1, "eventSubscriptions": 0,
                                             "authentication": answer}})
                identified = self._receive()
                if (identified["op"] != 2 or type(identified["d"].get("negotiatedRpcVersion")) is not int
                        or identified["d"]["negotiatedRpcVersion"] != 1):
                    raise ObsCaptureError("obs_protocol_invalid")
                self._session = uuid.uuid4().hex
                self._source_uuid = self._source()["inputUuid"]
                self._sequence = 0
                return self
            except ObsCaptureError:
                self._close()
                raise
            except Exception:
                self._close()
                raise ObsCaptureError("obs_transport_unavailable") from None

    def __exit__(self, exc_type, exc_value, traceback):
        with self._lock:
            self._close()

    def _close(self):
        wire, self._wire = self._wire, None
        if wire is not None:
            try:
                wire.close()
            except Exception:
                pass

    def _send(self, message):
        self._wire.send(json.dumps(message, separators=(",", ":")))

    def _receive(self, *, timeout=2):
        raw = self._wire.recv(timeout=timeout)
        if not isinstance(raw, str) or len(raw) > self._MAX_MESSAGE:
            raise ObsCaptureError("obs_protocol_invalid")
        try:
            value = json.loads(raw)
        except Exception:
            raise ObsCaptureError("obs_protocol_invalid") from None
        if (not isinstance(value, dict) or type(value.get("op")) is not int
                or not isinstance(value.get("d"), dict)):
            raise ObsCaptureError("obs_protocol_invalid")
        return value

    def _request(self, kind: str, parameters=None):
        if kind not in self._READS:
            raise ObsCaptureError("obs_read_only")
        self._request_sequence += 1
        request_id = f"{self._session}:{self._request_sequence}"
        self._send({"op": 6, "d": {"requestType": kind, "requestId": request_id,
                                     "requestData": parameters or {}}})
        response = self._receive()
        data = response["d"]
        if (response["op"] != 7 or data.get("requestType") != kind
                or data.get("requestId") != request_id):
            raise ObsCaptureError("obs_protocol_invalid")
        status = data.get("requestStatus")
        if (not isinstance(status, dict) or status.get("result") is not True
                or type(status.get("code")) is not int or status["code"] != 100):
            raise ObsCaptureError("obs_request_failed")
        if not isinstance(data.get("responseData"), dict):
            raise ObsCaptureError("obs_protocol_invalid")
        return data["responseData"]

    def _source(self):
        return self._selected_source(self._request("GetInputList"))

    def _selected_source(self, response):
        inputs = response.get("inputs")
        if not isinstance(inputs, list) or any(not isinstance(item, dict) for item in inputs):
            raise ObsCaptureError("obs_source_unqualified")
        selected = [item for item in inputs if item.get("inputName") == self._source_name]
        if (len(selected) != 1 or selected[0].get("inputKind") != "dshow_input"
                or not isinstance(selected[0].get("inputUuid"), str) or not selected[0]["inputUuid"]):
            raise ObsCaptureError("obs_source_unqualified")
        return selected[0]

    def _source_ready(self):
        if self._source()["inputUuid"] != self._source_uuid:
            raise ObsCaptureError("obs_source_changed")
        active = self._request("GetSourceActive", {"sourceUuid": self._source_uuid})
        if active.get("videoActive") is not True or active.get("videoShowing") is not True:
            raise ObsCaptureError("obs_source_inactive")

    @staticmethod
    def _uuid(value):
        return isinstance(value, str) and 1 <= len(value) <= 128 and value.isascii() and value.isprintable()

    def _scene_pair(self):
        studio = self._request("GetStudioModeEnabled").get("studioModeEnabled")
        if type(studio) is not bool:
            raise ObsCaptureError("obs_route_unqualified")
        scenes = self._request("GetSceneList")
        program = scenes.get("currentProgramSceneUuid")
        preview = scenes.get("currentPreviewSceneUuid")
        if not self._uuid(program) or (studio and not self._uuid(preview)) or (not studio and preview is not None):
            raise ObsCaptureError("obs_route_unqualified")
        return studio, program, preview

    def _direct_route(self, scene_uuid):
        items = self._request("GetSceneItemList", {"sceneUuid": scene_uuid}).get("sceneItems")
        if type(items) is not list or len(items) > 256:
            raise ObsCaptureError("obs_route_unqualified")
        hidden = nested = direct = False
        signature = []
        for item in items:
            if not isinstance(item, dict) or not self._uuid(item.get("sourceUuid")):
                raise ObsCaptureError("obs_route_unqualified")
            enabled = item.get("sceneItemEnabled")
            if type(enabled) is not bool:
                raise ObsCaptureError("obs_route_unqualified")
            kind, group = item.get("sourceType"), item.get("isGroup")
            if (kind not in ("OBS_SOURCE_TYPE_INPUT", "OBS_SOURCE_TYPE_SCENE")
                    or (group is not None and type(group) is not bool)):
                raise ObsCaptureError("obs_route_unqualified")
            signature.append((item["sourceUuid"], enabled, kind, group))
            if item["sourceUuid"] == self._source_uuid:
                direct |= enabled
                hidden |= not enabled
                continue
            if enabled:
                # An enabled group/nested scene may contain the capture
                # source. Never claim it is absent from that path.
                nested |= group is True or kind == "OBS_SOURCE_TYPE_SCENE"
        if direct:
            route = "enabled_direct"
        elif nested:
            route = "nested_unverified"
        else:
            route = "disabled_direct" if hidden else "absent_direct"
        return route, tuple(signature)

    def inspect_source_route(self) -> ObsSourceRoute:
        """Two matching metadata reads, not atomic state or input clearance.

        Scene identity alone is insufficient: items may change while the same
        Program/Preview scene stays selected. Keep the private item signatures
        local and refuse a changed route; never reconnect/retry or export IDs.
        This still cannot attest live video, layout, or a future scene state.
        """
        with self._lock:
            if self._wire is None:
                raise ObsCaptureError("obs_not_connected")
            try:
                if self._source()["inputUuid"] != self._source_uuid:
                    raise ObsCaptureError("obs_source_changed")
                studio, program, preview = self._scene_pair()
                program_route, program_items = self._direct_route(program)
                if preview is None:
                    preview_route, preview_items = "not_applicable", ()
                else:
                    preview_route, preview_items = ((program_route, program_items)
                        if preview == program else self._direct_route(preview))
                if self._scene_pair() != (studio, program, preview):
                    raise ObsCaptureError("obs_route_changed")
                if self._direct_route(program) != (program_route, program_items):
                    raise ObsCaptureError("obs_route_changed")
                if (preview is not None and preview != program
                        and self._direct_route(preview) != (preview_route, preview_items)):
                    raise ObsCaptureError("obs_route_changed")
                if self._scene_pair() != (studio, program, preview):
                    raise ObsCaptureError("obs_route_changed")
                if self._source()["inputUuid"] != self._source_uuid:
                    raise ObsCaptureError("obs_source_changed")
                return ObsSourceRoute(studio, program_route, preview_route)
            except ObsCaptureError:
                self._close()
                raise
            except Exception:
                self._close()
                raise ObsCaptureError("obs_transport_unavailable") from None

    @staticmethod
    def _png(value):
        prefix = "data:image/png;base64,"
        if not isinstance(value, str) or not value.startswith(prefix) or len(value) > 6 * 1024 * 1024:
            raise ObsCaptureError("obs_image_invalid")
        try:
            from PIL import Image
            png = base64.b64decode(value[len(prefix):], validate=True)
            if not png.startswith(b"\x89PNG\r\n\x1a\n"):
                raise ValueError
            with Image.open(BytesIO(png)) as picture:
                width, height = picture.size
                if (picture.format != "PNG" or not 640 <= width <= 1280
                        or not 360 <= height <= 720):
                    raise ValueError
                picture.verify()
            with Image.open(BytesIO(png)) as picture:
                picture.load()
            return png, width, height
        except ImportError:
            raise ObsCaptureError("obs_dependency_missing") from None
        except Exception:
            raise ObsCaptureError("obs_image_invalid") from None

    def capture(self) -> ObsFrame:
        with self._lock:
            if self._wire is None:
                raise ObsCaptureError("obs_not_connected")
            try:
                started = self._capture_time()
                if self._batch_capture:
                    result = self._capture_read_batch()
                    png, width, height = self._png(result.get("imageData"))
                else:
                    self._source_ready()
                    result = self._request("GetSourceScreenshot", self._screenshot_parameters({
                        "sourceUuid": self._source_uuid, "imageFormat": "png",
                        "imageWidth": 1280, "imageHeight": 720,
                    }))
                    png, width, height = self._png(result.get("imageData"))
                    self._source_ready()
                self._sequence += 1
                return ObsFrame(self._session, self._sequence, started, self._capture_time(),
                                self._source_uuid, png, width, height)
            except ObsCaptureError:
                self._close()
                raise
            except Exception:
                self._close()
                raise ObsCaptureError("obs_transport_unavailable") from None

    def _screenshot_parameters(self, parameters):
        if self._png_compression_quality is not None:
            parameters["imageCompressionQuality"] = self._png_compression_quality
        return parameters

    def _capture_read_batch(self):
        """Opt-in SerialRealtime reads, same ordered source checks around PNG.

        No mutating request, parallel execution, cached identity, reconnection
        or unbatched fallback. See obs-websocket protocol RequestBatch8/9.
        """
        active = {"sourceUuid": self._source_uuid}
        requests = [("GetInputList", {}), ("GetSourceActive", active),
            ("GetSourceScreenshot", self._screenshot_parameters(
                {**active, "imageFormat": "png", "imageWidth": 1280, "imageHeight": 720})),
            ("GetInputList", {}), ("GetSourceActive", active)]
        if any(kind not in self._READS for kind, _ in requests):
            raise ObsCaptureError("obs_read_only")
        self._request_sequence += 1
        request_id = f"{self._session}:batch:{self._request_sequence}"
        self._send({"op": 8, "d": {"requestId": request_id, "haltOnFailure": True, "executionType": 0,
            "requests": [{"requestType": kind, "requestData": data} for kind, data in requests]}})
        try:
            response = self._receive(timeout=self._frame_response_seconds)
        except TimeoutError:
            # The bounded read failed, not a TV key. Never reconnect or replay
            # a screenshot/physical action within this failed source session.
            raise ObsCaptureError("obs_frame_timeout") from None
        data = response["d"]
        results = data.get("results")
        if (response["op"] != 9 or data.get("requestId") != request_id
                or type(results) is not list or len(results) != len(requests)):
            raise ObsCaptureError("obs_protocol_invalid")
        values = []
        for result, (kind, _) in zip(results, requests):
            if type(result) is not dict or result.get("requestType") != kind:
                raise ObsCaptureError("obs_protocol_invalid")
            status = result.get("requestStatus")
            if (type(status) is not dict or status.get("result") is not True
                    or type(status.get("code")) is not int or status["code"] != 100):
                raise ObsCaptureError("obs_request_failed")
            if type(result.get("responseData")) is not dict:
                raise ObsCaptureError("obs_protocol_invalid")
            values.append(result["responseData"])
        for source, activity in ((values[0], values[1]), (values[3], values[4])):
            if self._selected_source(source)["inputUuid"] != self._source_uuid:
                raise ObsCaptureError("obs_source_changed")
            if activity.get("videoActive") is not True or activity.get("videoShowing") is not True:
                raise ObsCaptureError("obs_source_inactive")
        return values[2]

    def _capture_time(self):
        """Explicit common clock for native pairing; no timestamp rebasing."""
        value = self._clock()
        if type(value) not in (int, float) or not math.isfinite(value) or value < self._last_clock:
            raise ObsCaptureError("obs_clock_unqualified")
        self._last_clock = value
        return value

    async def capture_async(self) -> ObsFrame:
        """Adapt the existing read without blocking the scene's event loop.

        Native reads retain their original timestamps and connection owner.
        Cancellation drains that finite read before relinquishing this slot;
        it cannot stop a thread or establish source liveness. A failed/cancelled
        async owner stays held, never silently reconnecting or retrying.
        """
        if not self._async_lock.acquire(blocking=False):
            raise ObsCaptureError("obs_async_busy")
        try:
            if self._async_held:
                raise ObsCaptureError("obs_async_held")
            try:
                return await _await_owned(asyncio.to_thread(self.capture))
            except asyncio.CancelledError:
                self._async_held = True
                raise asyncio.CancelledError() from None
            except Exception:  # noqa: BLE001 -- private native errors must never cross the async port.
                self._async_held = True
                raise ObsCaptureError("obs_async_unavailable") from None
        finally:
            self._async_lock.release()
