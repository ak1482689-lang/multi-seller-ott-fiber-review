"""Private paired TV/phone observation, not proof of liveness or permission.

Capture and local OCR ports must own bounded, cancellation-safe I/O. This reader
never performs input, creates challenges, reconnects or retries. Original image
acquisition times survive OCR/phone latency; fresh completion is not fresh video.
An actual controller still needs qualified STB identity, current challenge/job
ownership and expected post-action visual transitions before pressing any key.
"""
import asyncio
from dataclasses import dataclass, field
import math
import time
from types import CoroutineType

from workers.jio_tv_obs import ObsFrame
from workers.jio_tv_location import TvLocation, _parse_tv_location
from workers.jio_tv_observer import TvReadout, _parse_frame, _parse_tv_screen, _await_owned
from workers.jio_tv_freshness import seal_freshness,freshness_limit,configured_age,AGE_UNSET


class TvSceneError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class PhoneEvidence:
    source_session: str = field(repr=False)
    context: str = field(repr=False)
    sequence: int
    started_at: float
    captured_at: float
    unlocked: bool
    foreground: bool
    keyboard: bool | None


@dataclass(frozen=True)
class PhoneVisualEvidence:
    """Original IMAGE endpoint, distinct from later post-facts; no PNG payload."""
    source_session:str=field(repr=False)
    context:str=field(repr=False)
    sequence:int
    started_at:float
    captured_at:float
    admitted_at:float


@dataclass(frozen=True)
class TvScene:
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    context: str = field(repr=False)
    sequence: int
    started_at: float
    captured_at: float
    observed_at: float
    phone: PhoneEvidence
    phone_before: PhoneEvidence
    native: TvLocation
    editor: TvReadout
    phone_visual:PhoneVisualEvidence|None=None
    freshness_policy:object=field(default=None,repr=False)

    @property
    def phone_keyboard(self):
        return self.phone.keyboard


def _finite(value):
    return type(value) in {int, float} and math.isfinite(value)


class TvSceneObserver:
    """One serialized observation stream pinned to qualified source/context.

    Caller supplies the completed action's monotonic watermark to every read.
    Sequence/timestamp/session mismatches or failed reads permanently hold this
    instance. Create a new one only through explicit requalification/recovery,
    never as a hidden retry around a failed provider/device operation.
    """

    def __init__(self, *, capture, recognize, phone, guard, source_session,
                 source_uuid, phone_session, context, clock=time.monotonic, max_age=AGE_UNSET,
                 overlap_readback=False, decode_app_frame=None, app_qualification_id=None,freshness_policy=None):
        try:
            self._freshness_policy=freshness_policy;self._freshness_seal=seal_freshness(freshness_policy,
                qualification_id=app_qualification_id)
            max_age=configured_age(freshness_policy,self._freshness_seal,max_age)
        except Exception:raise TvSceneError('tv_scene_config_invalid')from None
        if (any(not callable(port) for port in (capture, recognize, phone, guard, clock))
                or any(not isinstance(value, str) or not 1 <= len(value) <= 160
                       for value in (source_session, source_uuid, phone_session, context))
                or not _finite(max_age)
                or type(overlap_readback) is not bool
                or (decode_app_frame is not None and (not callable(decode_app_frame)
                    or type(app_qualification_id) is not str or not 1 <= len(app_qualification_id) <= 160))
                or (decode_app_frame is None and app_qualification_id is not None)):
            raise TvSceneError("tv_scene_config_invalid")
        self._capture, self._recognize, self._phone, self._guard = capture, recognize, phone, guard
        self._source_session, self._source_uuid = source_session, source_uuid
        self._phone_session, self._context = phone_session, context
        self._clock, self._max_age = clock, max_age
        self._overlap_readback = overlap_readback
        self._decode_app_frame, self._app_qualification_id = decode_app_frame, app_qualification_id
        self._last_app_observation = None
        self._busy = self._held = False
        self._last_frame = self._last_phone = (0, -math.inf)
        self._after = -math.inf

    def _now(self):
        freshness_limit(self._freshness_policy,self._freshness_seal)
        now = self._clock()
        if not _finite(now):
            raise TvSceneError("tv_scene_stale")
        return now

    def _recent(self, start, end, after):
        now = self._now()
        if (not _finite(start) or not _finite(end) or not after < start <= end <= now
                or now - start > configured_age(self._freshness_policy,self._freshness_seal,self._max_age)):
            raise TvSceneError("tv_scene_stale")

    async def _authorize(self):
        result = await self._guard()
        if result is not None and result is not True:
            raise TvSceneError("tv_scene_unowned")

    async def _read_phone(self, after):
        await self._authorize()
        sample = await self._phone()
        await self._authorize()
        if (not isinstance(sample, PhoneEvidence) or sample.source_session != self._phone_session
                or sample.context != self._context or type(sample.sequence) is not int
                or sample.sequence <= self._last_phone[0]
                or sample.unlocked is not True or sample.foreground is not True
                or type(sample.keyboard) is not bool):
            raise TvSceneError("tv_scene_phone_unowned")
        self._recent(sample.started_at, sample.captured_at, max(after, self._last_phone[1]))
        self._last_phone = sample.sequence, sample.captured_at
        return sample

    def _check_frame(self, frame, after):
        if (not isinstance(frame, ObsFrame) or frame.session != self._source_session
                or frame.source_uuid != self._source_uuid or type(frame.sequence) is not int
                or frame.sequence <= self._last_frame[0]
                or (frame.width, frame.height) != (1280, 720)
                or not isinstance(frame.png, bytes) or not 8 <= len(frame.png) <= 6 * 1024 * 1024):
            raise TvSceneError("tv_scene_frame_unowned")
        self._recent(frame.started_at, frame.captured_at, max(after, self._last_frame[1]))

    def _derive_frame(self, frame, words):
        # One original decoded frame/immutable OCR association, never another
        # capture or a relabelled clock. No result is committed here.
        with _parse_frame(frame.png) as pixels:
            native = _parse_tv_location(pixels, words)
            editor = _parse_tv_screen(pixels, words)
            app_view = None
            if self._decode_app_frame is not None:
                from workers.jio_tv_app_observation import TvAppFrameReadout
                app = self._decode_app_frame(pixels, tuple(words))
                if isinstance(app, CoroutineType):
                    app.close()
                    raise TvSceneError('tv_scene_app_unqualified')
                if app is not None:
                    if type(app) is not TvAppFrameReadout:
                        raise TvSceneError('tv_scene_app_unqualified')
                    app.require_valid(self._app_qualification_id)
                    if native != app.native or editor not in (TvReadout(), app.editor):
                        # An app decoder cannot erase a known editor, loading
                        # outcome or visible keyboard by returning neutral data.
                        raise TvSceneError('tv_scene_app_conflict')
                    native, editor, app_view = app.native, app.editor, app.view
        return native, editor, app_view

    async def _derive_and_readback(self, frame, frame_after):
        """Opt-in overlap: final phone endpoint follows ALL pixel derivation.

        Neither producer may outlive a failed/cancelled observation. This does
        not move a capture timestamp or permit input while either is running.
        """
        async def recognize():
            words = await self._recognize(frame.png)
            await self._authorize()
            self._check_frame(frame, frame_after)
            derived = self._derive_frame(frame, words)
            return derived, self._now()
        tasks = (asyncio.create_task(recognize()),
                 asyncio.create_task(self._read_phone(frame.captured_at)))
        try:
            (derived, recognized_at), following = await asyncio.gather(*tasks)
            if recognized_at > following.captured_at:
                raise TvSceneError("tv_scene_readback_unordered")
            return derived, recognized_at, following
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await _await_owned(asyncio.gather(*tasks, return_exceptions=True))

    async def observe(self, *, after, wait_only_unknown=False):
        if type(wait_only_unknown)is not bool:raise TvSceneError('tv_scene_unknown')
        if self._held:
            raise TvSceneError("tv_scene_held")
        if self._busy:
            raise TvSceneError("tv_scene_busy")
        if not _finite(after) or after < self._after or after > self._now():
            raise TvSceneError("tv_scene_stale")
        self._busy = True
        self._last_app_observation = None
        self._after = after
        try:
            before = await self._read_phone(after)
            await self._authorize()
            self._recent(before.started_at, before.captured_at, after)
            frame = await self._capture()
            await self._authorize()
            self._check_frame(frame, max(after, before.captured_at))
            if self._overlap_readback:
                derived, recognized_at, following = await self._derive_and_readback(
                    frame, max(after, before.captured_at))
            else:
                words = await self._recognize(frame.png)
            await self._authorize()
            self._check_frame(frame, max(after, before.captured_at))
            if not self._overlap_readback:
                derived = self._derive_frame(frame, words)
            native, editor, app_view = derived
            if (app_view is None and native.page == "unknown" and editor.page == "unknown"
                    and editor != TvReadout(outcome="loading") and not wait_only_unknown):
                raise TvSceneError("tv_scene_unknown")
            if not self._overlap_readback:
                recognized_at = self._now()
                following = await self._read_phone(recognized_at)
            if before.keyboard is not following.keyboard:
                raise TvSceneError("tv_scene_phone_changed")
            await self._authorize()
            self._recent(before.started_at, before.captured_at, after)
            self._check_frame(frame, max(after, before.captured_at))
            self._recent(following.started_at, following.captured_at,
                frame.captured_at if self._overlap_readback else recognized_at)
            observed_at = self._now()
            self._last_frame = frame.sequence, frame.captured_at
            value = TvScene(frame.session, frame.source_uuid, self._context, frame.sequence,
                            frame.started_at, frame.captured_at, observed_at, following, before, native, editor,
                            freshness_policy=self._freshness_policy)
            if app_view is not None:
                self._last_app_observation = (value, app_view)
            return value
        except asyncio.CancelledError:
            self._held = True
            raise
        except TvSceneError:
            self._held = True
            raise
        except Exception:
            self._held = True
            raise TvSceneError("tv_scene_unavailable") from None
        finally:
            self._busy = False

    @property
    def last_app_observation(self):
        # Saved association only, never a new sample or an input authorization.
        if self._held or self._busy:
            raise TvSceneError('tv_scene_held')
        return self._last_app_observation
