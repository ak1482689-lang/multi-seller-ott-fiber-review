"""Private capture/recognition pairing with real parsers and synthetic sources."""
import asyncio
from dataclasses import replace
from importlib import import_module

import pytest

from workers.jio_tv_obs import ObsFrame
from tests.test_jio_tv_observer import scene
from tests.test_jio_tv_location import scene as native_scene


def api():
    return import_module("workers.jio_tv_scene")


class Source:
    def __init__(self):
        self.now = 100.0
        self.tv_sequence = self.phone_sequence = 0
        self.image, self.words = scene("otp", "keypad:0", digits="654321")
        self.capture_mutation = lambda frame: frame
        self.phone_mutation = lambda sample: sample
        self.ocr_delay = self.phone_delay = self.guard_delay = 0
        self.guard_result = None
        self.calls = []
        self.hang = None

    async def guard(self):
        self.calls.append("guard")
        self.now += self.guard_delay
        return self.guard_result

    async def phone(self):
        self.calls.append("phone")
        start = self.now + .01
        self.now = start + .01 + self.phone_delay
        self.phone_sequence += 1
        return self.phone_mutation(api().PhoneEvidence("phone-session", "attempt", self.phone_sequence,
            start, self.now, True, True, False))

    async def capture(self):
        self.calls.append("capture")
        start = self.now + .01
        self.now = start + .01
        self.tv_sequence += 1
        return self.capture_mutation(ObsFrame("obs-session", self.tv_sequence, start, self.now,
                                              "source-uuid", self.image, 1280, 720))

    async def recognize(self, image):
        assert image is self.image  # consume this exact capture, not another frame
        self.calls.append("recognize")
        if self.hang is not None:
            await self.hang.wait()
        self.now += self.ocr_delay
        return self.words

    def observer(self):
        return api().TvSceneObserver(capture=self.capture, recognize=self.recognize,
            phone=self.phone, guard=self.guard, source_session="obs-session", source_uuid="source-uuid",
            phone_session="phone-session", context="attempt", clock=lambda: self.now)


@pytest.mark.asyncio
async def test_scene_keeps_capture_time_and_private_digits_from_the_exact_source_frame():
    source = Source()
    source.ocr_delay = .4
    result = await source.observer().observe(after=99.0)
    assert result.editor.page == "otp" and result.editor.focus == "keypad:0"
    assert result.editor.entry_digits == "654321"
    assert result.native.page == "unknown" and result.phone_keyboard is False
    assert result.started_at < result.captured_at < result.observed_at
    assert result.observed_at - result.captured_at >= .4
    assert (result.source_session, result.source_uuid, result.context, result.sequence) == ("obs-session", "source-uuid", "attempt", 1)
    assert "654321" not in repr(result) and "attempt" not in repr(result)
    assert not hasattr(result, "png") and not hasattr(result, "words")


@pytest.mark.asyncio
async def test_native_readback_uses_the_same_source_contract_without_guessing_an_editor():
    source = Source()
    source.image, source.words = native_scene("profile")
    result = await source.observer().observe(after=99.0)
    assert result.native.page == "myjio_profile" and result.native.registered_mobile == "9000100004"
    assert result.editor.page == "unknown" and "9000100004" not in repr(result)


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", [
    {"session": "old-source"}, {"source_uuid": "replaced-source"}, {"sequence": 0}, {"sequence": True},
    {"started_at": 98.0}, {"captured_at": 101.0}, {"started_at": 101.0},
    {"captured_at": float("nan")}, {"width": 640},
])
async def test_wrong_or_intermediate_frame_is_rejected_before_ocr(mutation):
    source = Source()
    source.capture_mutation = lambda frame: replace(frame, **mutation)
    with pytest.raises(api().TvSceneError):
        await source.observer().observe(after=99.0)
    assert "recognize" not in source.calls


@pytest.mark.asyncio
@pytest.mark.parametrize("port", ["ocr_delay", "phone_delay", "guard_delay"])
async def test_slow_ports_cannot_refresh_an_old_frame_by_relabelling_completion_time(port):
    source = Source()
    setattr(source, port, 2.1)
    with pytest.raises(api().TvSceneError):
        await source.observer().observe(after=99.0)


@pytest.mark.asyncio
async def test_asymmetric_first_phone_delay_cannot_expire_while_frame_and_following_phone_remain_fresh():
    source = Source()
    source.phone_delay = 1.5
    source.ocr_delay = 1.0
    phone = source.phone
    async def first_phone_slow():
        value = await phone()
        source.phone_delay = 0
        return value
    source.phone = first_phone_slow
    observer = source.observer()
    with pytest.raises(api().TvSceneError, match="^tv_scene_stale$"):
        await observer.observe(after=99.0)
    assert source.now - 100.01 > 2  # hand-derived first evidence START
    with pytest.raises(api().TvSceneError, match="^tv_scene_held$"):
        await observer.observe(after=99.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", [
    {"source_session": "other-phone"}, {"context": "other-attempt"}, {"sequence": True},
    {"unlocked": False}, {"foreground": False}, {"keyboard": None}, {"keyboard": 0},
    {"started_at": 98.0}, {"captured_at": 101.0},
])
async def test_unknown_or_unowned_phone_evidence_never_authorizes_a_scene(mutation):
    source = Source()
    source.phone_mutation = lambda evidence: replace(evidence, **mutation)
    with pytest.raises(api().TvSceneError):
        await source.observer().observe(after=99.0)


@pytest.mark.asyncio
async def test_phone_keyboard_transition_during_capture_is_not_a_paired_scene():
    source = Source()
    source.phone_mutation = lambda evidence: replace(evidence, keyboard=evidence.sequence > 1)
    with pytest.raises(api().TvSceneError, match="^tv_scene_phone_changed$"):
        await source.observer().observe(after=99.0)


@pytest.mark.asyncio
async def test_visible_phone_keyboard_is_not_confused_with_the_tv_keyboard():
    source = Source()
    source.phone_mutation = lambda evidence: replace(evidence, keyboard=True)
    result = await source.observer().observe(after=99.0)
    assert result.phone_keyboard is True and result.editor.tv_keyboard is False


@pytest.mark.asyncio
async def test_replayed_frame_or_phone_sequence_is_rejected_and_observer_held():
    source = Source()
    observer = source.observer()
    await observer.observe(after=99.0)
    source.capture_mutation = lambda frame: replace(frame, sequence=1)
    with pytest.raises(api().TvSceneError):
        await observer.observe(after=99.0)
    with pytest.raises(api().TvSceneError, match="^tv_scene_held$"):
        await observer.observe(after=99.0)


@pytest.mark.asyncio
async def test_replayed_phone_evidence_cannot_be_joined_to_a_new_frame():
    source = Source()
    source.phone_mutation = lambda evidence: replace(evidence, sequence=1)
    with pytest.raises(api().TvSceneError):
        await source.observer().observe(after=99.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("decision", [False, 0, 1, "ok"])
async def test_unconfirmed_guard_stops_source_observation(decision):
    source = Source()
    source.guard_result = decision
    with pytest.raises(api().TvSceneError):
        await source.observer().observe(after=99.0)
    assert "capture" not in source.calls


@pytest.mark.asyncio
async def test_unknown_page_cannot_be_claimed_as_a_usable_scene():
    source = Source()
    source.words = []
    with pytest.raises(api().TvSceneError, match="^tv_scene_unknown$"):
        await source.observer().observe(after=99.0)


@pytest.mark.asyncio
async def test_explicit_loading_can_be_polled_without_becoming_an_input_ready_page():
    source = Source()
    source.image, source.words = scene("number", "generate", digits="9000100004", loading=True)
    result = await source.observer().observe(after=99.0)
    assert result.editor.page == "unknown" and result.editor.focus == "unknown"
    assert result.editor.outcome == "loading" and result.editor.entry_digits is None
    assert result.editor.tv_keyboard is None


@pytest.mark.asyncio
async def test_private_capture_error_is_sanitized_and_not_replayed():
    source = Source()
    async def capture():
        source.calls.append("capture")
        raise RuntimeError("private frame OTP 654321")
    source.capture = capture
    observer = source.observer()
    with pytest.raises(api().TvSceneError, match="^tv_scene_unavailable$") as error:
        await observer.observe(after=99.0)
    assert "654321" not in repr(error.value)
    with pytest.raises(api().TvSceneError, match="^tv_scene_held$"):
        await observer.observe(after=99.0)
    assert source.calls.count("capture") == 1


@pytest.mark.asyncio
async def test_concurrent_read_and_cancellation_cannot_replay_capture():
    source = Source()
    source.hang = asyncio.Event()
    observer = source.observer()
    task = asyncio.create_task(observer.observe(after=99.0))
    while "recognize" not in source.calls:
        await asyncio.sleep(0)
    with pytest.raises(api().TvSceneError, match="^tv_scene_busy$"):
        await observer.observe(after=99.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(api().TvSceneError, match="^tv_scene_held$"):
        await observer.observe(after=99.0)
    assert source.calls.count("capture") == 1
