"""Local OBS-frame -> focused-label interface. No OBS connection or decoder.

An admitted caller supplies the existing finite ObsCapture.capture method and
its exact frozen ObsFrame type. The qualified decoder must read the ORIGINAL
TV frame, not phone XML, a cached image or an app-name/offset guess. Missing
ports fail closed; constructing this interface does not qualify either port.
"""
from dataclasses import dataclass, field, fields, is_dataclass
import hashlib
import threading

from workers.jio_app_focus import AppFocusError, AppFocusReadout, AppFocusScope, _finite, _name, valid_row_labels, valid_screen_view


@dataclass(frozen=True)
class ObsFocusedView:
    qualification_id: str = field(repr=False)
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    sequence: int
    frame_sha256: str = field(repr=False)
    frame_started_at: float
    frame_captured_at: float
    width: int
    height: int
    page: str
    focus: str
    focused_label: str = field(repr=False)
    label_confirmed: bool
    row_labels: tuple = field(default=(), repr=False)


class ObsAppFocusAdapter:
    """One owned read lane; a failed/uncertain read remains held, no retry.

    decode(frame=original_frame, qualification_id=..., deadline=...) must be a
    separately qualified bounded decoder. The existing OBS transport has
    finite per-RPC timeouts, NOT an established <=2s whole-scene latency. This
    interface rejects any late return; it neither extends that freshness gate
    nor creates an unowned timeout/capture thread. A real native deadline and
    measured final-guard latency remain source-admission requirements.
    """
    _FRAME_FIELDS = frozenset({"session", "sequence", "started_at", "captured_at",
                               "source_uuid", "png", "width", "height"})

    def __init__(self, *, scope, capture, frame_type, decode, expected_size, guard, clock):
        try:
            if (type(scope) is not AppFocusScope or not callable(capture) or not callable(decode)
                    or not callable(guard) or not callable(clock) or not isinstance(frame_type, type)
                    or not is_dataclass(frame_type) or not frame_type.__dataclass_params__.frozen
                    or {value.name for value in fields(frame_type)} != self._FRAME_FIELDS
                    or type(expected_size) is not tuple or len(expected_size) != 2
                    or any(type(value) is not int for value in expected_size)
                    or not 640 <= expected_size[0] <= 1280 or not 360 <= expected_size[1] <= 720):
                raise ValueError
            scope.require_valid()
        except Exception:
            raise AppFocusError() from None
        self._scope, self._capture, self._frame_type, self._decode = scope, capture, frame_type, decode
        self._expected_size, self._guard, self._clock = expected_size, guard, clock
        self._sequence, self._held, self._lock = 0, False, threading.Lock()

    def _owned(self):
        result = self._guard()
        if result is not None and result is not True:
            raise AppFocusError()

    @staticmethod
    def _frame_identity(frame):
        return (frame.session, frame.source_uuid, frame.sequence, frame.started_at,
                frame.captured_at, frame.width, frame.height, hashlib.sha256(frame.png).hexdigest())

    def observe(self, *, scope, after, timeout):
        if not self._lock.acquire(blocking=False):
            raise AppFocusError()
        try:
            if self._held:
                raise AppFocusError()
            if (type(scope) is not AppFocusScope or scope != self._scope or not _finite(after)
                    or not _finite(timeout) or not 0 < timeout <= 2):
                raise AppFocusError()
            scope.require_valid()
            self._owned()
            started = self._clock()
            if not _finite(started) or after > started:
                raise AppFocusError()
            frame = self._capture()
            self._owned()
            captured_now = self._clock()
            if (type(frame) is not self._frame_type or type(frame.session) is not str
                    or frame.session != scope.source_session or type(frame.source_uuid) is not str
                    or frame.source_uuid != scope.source_uuid
                    or type(frame.sequence) is not int or frame.sequence <= self._sequence
                    or not _finite(frame.started_at) or not _finite(frame.captured_at)
                    or not _finite(captured_now)
                    or not after < frame.started_at <= frame.captured_at <= captured_now
                    or frame.started_at < started or captured_now - started > timeout
                    or type(frame.width) is not int or type(frame.height) is not int
                    or (frame.width, frame.height) != self._expected_size
                    or type(frame.png) is not bytes or not 8 < len(frame.png) <= 6 * 1024 * 1024
                    or not frame.png.startswith(b"\x89PNG\r\n\x1a\n")):
                raise AppFocusError()
            identity = self._frame_identity(frame)
            view = self._decode(frame=frame, qualification_id=scope.qualification_id,
                                deadline=started + timeout)
            self._owned()
            now = self._clock()
            # Capture start and image identity are never refreshed/replaced by
            # OCR completion or the final ownership/database read.
            if (type(view) is not ObsFocusedView or not _finite(now)
                    or not captured_now <= now or now - started > timeout
                    or now - frame.started_at > timeout
                    or self._frame_identity(frame) != identity
                    or (view.source_session, view.source_uuid, view.sequence,
                        view.frame_started_at, view.frame_captured_at, view.width,
                        view.height, view.frame_sha256) != identity
                    or type(view.qualification_id) is not str
                    or view.qualification_id != scope.qualification_id
                    or any(type(value) is not str for value in (
                        view.source_session, view.source_uuid, view.frame_sha256))
                    or type(view.sequence) is not int or type(view.width) is not int
                    or type(view.height) is not int or not _finite(view.frame_started_at)
                    or not _finite(view.frame_captured_at)
                    or not valid_screen_view(view.page, view.focus, view.focused_label, view.row_labels)
                    or type(view.label_confirmed) is not bool or view.label_confirmed is not True
                    or not _name(view.focused_label)
                    or not valid_row_labels(view.row_labels, view.focused_label)):
                raise AppFocusError()
            self._sequence = frame.sequence
            return AppFocusReadout(scope, "stb_screen", view.page, view.focus,
                view.focused_label, True, frame.sequence, frame.started_at, frame.captured_at, now, view.row_labels)
        except BaseException as error:
            # Source/decoder cancellation or unknown outcome cannot silently
            # repin/reconnect this admitted source or start a second read.
            self._held = True
            if not isinstance(error, Exception):
                raise
            raise AppFocusError() from None
        finally:
            self._lock.release()
