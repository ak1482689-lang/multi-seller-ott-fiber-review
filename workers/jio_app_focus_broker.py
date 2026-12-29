"""Owned Python313 read-only OBS/OCR child; no default caller or device input.

The parent must place this waiting process in its kill-on-close Job Object
before sending init. Only fixed small protocol messages leave stdout. Raw
images, OCR words and OBS credentials stay in this exact child/OCR pipe scope.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import sys
import time


class BrokerHeld(RuntimeError):
    pass


STARTUP_STAGES = frozenset({"request_validation", "code_validation", "clock",
    "native_imports", "ocr_prewarm", "obs_config", "obs_connect", "source_identity",
    "source_route", "decoder_init", "ready_reply"})
STARTUP_KINDS = frozenset({"refused", "timeout", "unavailable", "cancelled"})


def startup_failure_kind(error):
    """No message/traceback/class-name serialization; only fixed categories."""
    if not isinstance(error, Exception):
        return "cancelled"
    code = getattr(error, "code", None)
    if isinstance(error, TimeoutError) or code == "tv_ocr_timeout":
        return "timeout"
    if isinstance(error, (ImportError, OSError)) or code in {
            "tv_ocr_dependency_missing", "tv_ocr_language_unavailable", "tv_ocr_unavailable",
            "obs_config_unavailable", "obs_dependency_missing", "obs_transport_unavailable"}:
        return "unavailable"
    return "refused"


class StartupHeld(BrokerHeld):
    def __init__(self, stage, kind):
        if stage not in STARTUP_STAGES or kind not in STARTUP_KINDS:
            raise BrokerHeld()
        self.stage, self.kind = stage, kind
        super().__init__()


def startup_hold_packet(nonce, stage, kind):
    if not _token(nonce) or stage not in STARTUP_STAGES or kind not in STARTUP_KINDS:
        raise BrokerHeld()
    return {"v": 1, "op": "held", "phase": "startup", "nonce": nonce, "stage": stage, "kind": kind}


def _finite(value):
    return type(value) in {float, int} and math.isfinite(value)


def _token(value):
    return type(value) is str and len(value) == 32 and all(c in "0123456789abcdef" for c in value)


def _digest(value):
    return type(value) is str and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


class FocusBrokerEngine:
    """Pure request/correlation layer for synthetic tests and native runtime."""
    def __init__(self, *, qualification_id, source_uuid, source_session, capture, decode, clock=time.monotonic):
        self.qualification_id, self.source_uuid, self.source_session = qualification_id, source_uuid, source_session
        self._capture, self._decode, self._clock = capture, decode, clock
        self._held, self._sequence, self._nonces = False, 0, set()

    def observe(self, request):
        from workers.jio_app_focus import valid_row_labels, valid_screen_view
        try:
            now = self._clock()
            if (self._held or type(request) is not dict
                    or set(request) != {"v", "op", "nonce", "scope_digest", "after", "deadline", "source_session"}
                    or type(request["v"]) is not int or request["v"] != 1 or request["op"] != "observe"
                    or not _token(request["nonce"]) or request["nonce"] in self._nonces or len(self._nonces) >= 256
                    or not _digest(request["scope_digest"]) or request["source_session"] != self.source_session
                    or not all(_finite(t) for t in (now, request["after"], request["deadline"]))
                    or not request["after"] <= now < request["deadline"]
                    or request["deadline"] - now > 2):
                raise BrokerHeld()
            self._nonces.add(request["nonce"])
            frame = self._capture()
            if (frame.session != self.source_session or frame.source_uuid != self.source_uuid
                    or type(frame.sequence) is not int or frame.sequence <= self._sequence
                    or type(frame.width) is not int or type(frame.height) is not int
                    or (frame.width, frame.height) != (1280, 720) or type(frame.png) is not bytes
                    or not all(_finite(t) for t in (frame.started_at, frame.captured_at))
                    or not request["after"] < now <= frame.started_at <= frame.captured_at <= self._clock()
                    or self._clock() >= request["deadline"]):
                raise BrokerHeld()
            identity = (frame.session, frame.source_uuid, frame.sequence, frame.started_at,
                        frame.captured_at, frame.width, frame.height, hashlib.sha256(frame.png).hexdigest())
            view = self._decode(frame=frame, qualification_id=self.qualification_id, deadline=request["deadline"])
            finished = self._clock()
            if (not _finite(finished) or not frame.captured_at <= finished < request["deadline"]
                    or finished - frame.started_at > 2
                    or (view.source_session, view.source_uuid, view.sequence, view.frame_started_at,
                        view.frame_captured_at, view.width, view.height, view.frame_sha256) != identity
                    or view.qualification_id != self.qualification_id
                    or not valid_screen_view(view.page, view.focus, view.focused_label, view.row_labels)
                    or type(view.label_confirmed) is not bool
                    or view.label_confirmed is not True
                    or not valid_row_labels(view.row_labels, view.focused_label)
                    or (view.page == 'applications_list' and not view.row_labels and view.focused_label not in {"Aha", "SonyLIV", "Shemaroo Astro", "Sun NXT"})
                    or hashlib.sha256(frame.png).hexdigest() != identity[-1]):
                raise BrokerHeld()
            self._sequence = frame.sequence
            reply = {"v": 1, "op": "readout", "nonce": request["nonce"],
                "source_session": self.source_session, "source_uuid": self.source_uuid,
                "scope_digest": request["scope_digest"], "sequence": frame.sequence,
                "started_at": frame.started_at, "captured_at": frame.captured_at,
                "observed_at": finished, "page": view.page, "focus": view.focus, "label": view.focused_label}
            if view.row_labels:
                reply['row_labels'] = list(view.row_labels)
            return reply
        except BaseException:
            self._held = True
            raise BrokerHeld() from None


class NativeReadOnlyRuntime:
    """Separate finite warm OCR plus one admitted source connection, no retries."""
    def __init__(self, binding):
        self.binding = binding
        self.loop = self.reader = self.capture = None
        self._source_entered = False

    def _native_ports(self):
        import asyncio
        # Hash/path admission was completed before these native module imports.
        import workers
        workers.__path__ = [str(Path(self.binding.candidate_checkout) / "workers"),
                            str(Path(self.binding.native_checkout) / "workers")]
        sys.path.insert(0, self.binding.dependency_dir)
        from workers.jio_tv_obs import ObsCapture, ObsSettings
        from workers.jio_tv_observer import TvWord
        from workers.jio_tv_ocr_process import WarmLocalOcrProcess
        from workers.jio_app_focus_decode import AppsFocusedRowDecoder, FocusOcrBatch
        # Resolve the imported modules themselves, not only their public class
        # attributes. No preloaded alias/candidate shadow may impersonate one
        # of the separately pinned native files.
        native_root = Path(self.binding.native_checkout).resolve(strict=True)
        for name in ("jio_tv_obs", "jio_tv_observer", "jio_tv_ocr_process", "jio_tv_keypad"):
            loaded = sys.modules.get("workers." + name)
            expected = native_root / "workers" / (name + ".py")
            if loaded is None or Path(loaded.__file__).resolve(strict=True) != expected.resolve(strict=True):
                raise BrokerHeld()
        return asyncio, ObsCapture, ObsSettings, TvWord, WarmLocalOcrProcess, AppsFocusedRowDecoder, FocusOcrBatch

    def __enter__(self):
        stage = "native_imports"
        try:
            asyncio, ObsCapture, ObsSettings, TvWord, WarmLocalOcrProcess, AppsFocusedRowDecoder, FocusOcrBatch = self._native_ports()
            stage = "ocr_prewarm"
            self.loop = asyncio.new_event_loop()
            self.reader = WarmLocalOcrProcess(timeout=8, dependency_dir=Path(self.binding.dependency_dir))
            self.loop.run_until_complete(self.reader.__aenter__())
            stage = "obs_config"
            self.capture = ObsCapture(ObsSettings.from_config(Path(self.binding.obs_config_path)), self.binding.source_name)
            stage = "obs_connect"
            self.capture.__enter__()
            self._source_entered = True
            stage = "source_identity"
            if self.capture._source_uuid != self.binding.source_uuid:
                raise BrokerHeld()
            stage = "source_route"
            self._require_route()

            def recognize(*, frame, deadline):
                began = time.monotonic()
                if began >= deadline:
                    raise BrokerHeld()
                words = self.loop.run_until_complete(asyncio.wait_for(
                    self.reader.recognize(frame.png), timeout=deadline - began))
                return FocusOcrBatch(hashlib.sha256(frame.png).hexdigest(), tuple(words), began, time.monotonic())

            stage = "decoder_init"
            self.decoder = AppsFocusedRowDecoder(recognize=recognize, word_type=TvWord, clock=time.monotonic, include_rows=True, include_navigation=True)
            self.engine = FocusBrokerEngine(qualification_id=self.binding.qualification_id,
                source_uuid=self.binding.source_uuid, source_session=self.capture._session,
                capture=self._capture_frame, decode=self.decoder.decode)
            return self
        except BaseException as error:
            hold = StartupHeld(stage, startup_failure_kind(error))
            try:
                self.close()
            except BaseException:
                # Parent's exact-owned Job drain remains the final resource
                # proof. Cleanup cannot replace the original startup stage.
                pass
            raise hold from None

    def _require_route(self):
        route = self.capture.inspect_source_route()
        if (route.program != "enabled_direct" or route.preview not in {"enabled_direct", "not_applicable"}
                or self.capture._source_uuid != self.binding.source_uuid):
            raise BrokerHeld()
        self.capture._source_ready()
        return route

    def _capture_frame(self):
        route = self._require_route()
        frame = self.capture.capture()
        if self._require_route() != route:
            raise BrokerHeld()
        return frame

    def close(self):
        try:
            if self._source_entered:
                self._source_entered = False
                self.capture.__exit__(None, None, None)
        finally:
            if self.reader is not None and self.loop is not None:
                try:
                    self.loop.run_until_complete(self.reader.__aexit__(None, None, None))
                finally:
                    self.reader = None
                    self.loop.close()
                    self.loop = None

    def __exit__(self, *_):
        self.close()


def main():
    # Import only our pure protocol/client code before init. No native capture
    # or warm OCR can start before the parent's owned Job assignment.
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from workers.jio_app_focus_broker_client import (FocusBrokerBinding, validate_binding_paths,
                                                    read_message, encode)
    source, sink = sys.stdin.buffer, sys.stdout.buffer
    runtime = None
    nonce = None
    stage = "request_validation"
    startup = True
    try:
        request = read_message(source)
        if _token(request.get("nonce")):
            nonce = request["nonce"]
        if (os.name != "nt" or sys.version_info[:2] != (3, 13)
                or set(request) != {"v", "op", "nonce", "binding"}
                or type(request["v"]) is not int or request["v"] != 1
                or request["op"] != "init" or not _token(request["nonce"])
                or type(request["binding"]) is not dict):
            raise BrokerHeld()
        values = dict(request["binding"])
        values["source_sha256"] = tuple(tuple(row) for row in values["source_sha256"])
        stage = "code_validation"
        binding = FocusBrokerBinding(**values)
        validate_binding_paths(binding)
        stage = "clock"
        info = time.get_clock_info("monotonic")
        if (not info.monotonic or info.adjustable or info.resolution > .001
                or info.implementation != "QueryPerformanceCounter()"):
            raise BrokerHeld()
        runtime = NativeReadOnlyRuntime(binding).__enter__()
        stage = "ready_reply"
        sink.write(encode({"v": 1, "op": "ready", "nonce": request["nonce"],
            "source_session": runtime.capture._session, "source_uuid": binding.source_uuid,
            "child_clock": time.monotonic(), "clock_kind": "windows_qpc_shared",
            "clock_resolution": info.resolution, "clock_implementation": info.implementation}))
        sink.flush()
        startup = False
        for _ in range(256):
            readout = runtime.engine.observe(read_message(source))
            sink.write(encode(readout))
            sink.flush()
    except BaseException as error:
        # Do not forward raw exceptions/tracebacks/paths, image or OCR content.
        try:
            if startup and nonce is not None:
                failure_stage = error.stage if type(error) is StartupHeld else stage
                failure_kind = error.kind if type(error) is StartupHeld else startup_failure_kind(error)
                packet = startup_hold_packet(nonce, failure_stage, failure_kind)
            else:
                packet = {"v": 1, "op": "held"}
            sink.write(encode(packet))
            sink.flush()
        except BaseException:
            pass
        return 2
    finally:
        if runtime is not None:
            runtime.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
