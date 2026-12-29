"""Synthetic OBS wire -> owned async capture -> actual paired scene parsers."""

import base64
from importlib import import_module

import pytest

from tests.test_jio_tv_location import scene as native_scene
from tests.test_jio_tv_obs import Wire, client
from tests.test_jio_tv_observer import scene as editor_scene


class SceneClock:
    def __init__(self):
        self.now = 100.0
        self.acquisition_times = []

    def monotonic(self):
        # Only OBS uses this ticking clock. Scene validation reads now without
        # advancing it, and asyncio/its executor retain their real clocks.
        self.now += 0.01
        self.acquisition_times.append(self.now)
        return self.now


class SceneWire(Wire):
    def __init__(self, rig):
        super().__init__()
        self.rig = rig
        self.hook = self.fixture_reply

    def fixture_reply(self, message, count):
        if message["d"].get("requestType") == "GetSourceScreenshot":
            self.rig.events.append("capture")
            self.rig.clock.now += self.rig.capture_delay
            message["d"]["responseData"]["imageData"] = (
                "data:image/png;base64," + base64.b64encode(self.rig.png).decode("ascii")
            )
        return message


class AdapterRig:
    def __init__(self, tmp_path, monkeypatch, *, fixture="profile"):
        self.scene_api = import_module("workers.jio_tv_scene")
        self.clock = SceneClock()
        self.png, self.words = native_scene("profile") if fixture == "profile" else editor_scene("otp", "keypad:0", digits="654321")
        self.events = []
        self.phone_samples = []
        self.capture_delay = self.recognize_delay = self.following_phone_delay = 0
        self.wire = SceneWire(self)
        self.obs_api, self.source, _wire, self.connector = client(tmp_path, self.wire)
        monkeypatch.setattr(self.obs_api, "time", self.clock)

    async def guard(self):
        return True

    async def phone(self):
        self.events.append("phone")
        start = self.clock.now + 0.01
        self.clock.now = start + 0.01
        if self.phone_samples:
            self.clock.now += self.following_phone_delay
        sample = self.scene_api.PhoneEvidence(
            "qualified-phone", "synthetic-attempt", len(self.phone_samples) + 1,
            start, self.clock.now, True, True, False,
        )
        self.phone_samples.append(sample)
        return sample

    async def recognize(self, png):
        # These words qualify only the exact PNG supplied through the wire.
        assert png == self.png
        self.events.append("recognize")
        self.clock.now += self.recognize_delay
        return self.words

    def observer(self, *, wrong=None):
        session, uuid = self.source._session, self.source._source_uuid
        return self.scene_api.TvSceneObserver(
            capture=self.source.capture_async, recognize=self.recognize,
            phone=self.phone, guard=self.guard,
            source_session=session + "-other" if wrong == "session" else session,
            source_uuid=uuid + "-other" if wrong == "uuid" else uuid,
            phone_session="qualified-phone", context="synthetic-attempt",
            clock=lambda: self.clock.now,
        )

    def requests(self):
        return [message["d"]["requestType"] for message in self.wire.sent if message["op"] == 6]


@pytest.mark.asyncio
@pytest.mark.parametrize("fixture", ["profile", "editor"])
async def test_owned_obs_read_composes_with_real_parsers_and_preserves_original_frame_metadata(tmp_path, monkeypatch, fixture):
    # Catches rewrapping acquisition times/source identity as OCR completion,
    # feeding a different PNG to recognition, or discarding either phone read.
    rig = AdapterRig(tmp_path, monkeypatch, fixture=fixture)
    rig.recognize_delay = 0.4
    with rig.source:
        expected_session, expected_uuid = rig.source._session, rig.source._source_uuid
        result = await rig.observer().observe(after=99.0)

        assert (result.source_session, result.source_uuid, result.sequence) == (expected_session, expected_uuid, 1)
        assert (result.started_at, result.captured_at) == tuple(rig.clock.acquisition_times)
        assert result.observed_at > result.captured_at + 0.4
        assert result.phone_before is rig.phone_samples[0]
        assert result.phone is rig.phone_samples[1]
        assert 99.0 < result.phone_before.started_at <= result.phone_before.captured_at < result.started_at <= result.captured_at
        assert result.captured_at < result.phone.started_at <= result.phone.captured_at == result.observed_at
        assert result.observed_at - result.phone_before.started_at <= 2.0
        assert result.phone_keyboard is False
        if fixture == "profile":
            assert (result.native.page, result.native.focus, result.native.registered_mobile) == ("myjio_profile", "registered_mobile", "9000100004")
            assert result.editor.page == "unknown"
        else:
            assert (result.editor.page, result.editor.focus, result.editor.entry_digits) == ("otp", "keypad:0", "654321")
            assert result.native.page == "unknown"
        assert rig.events == ["phone", "capture", "recognize", "phone"]
        assert rig.requests() == [
            "GetInputList", "GetInputList", "GetSourceActive", "GetSourceScreenshot", "GetInputList", "GetSourceActive",
        ]
        assert len(rig.connector.options) == 1
        assert "9000100004" not in repr(result) and "654321" not in repr(result)
        assert not hasattr(result, "png") and not hasattr(result, "words")
    assert rig.wire.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("wrong", ["session", "uuid"])
async def test_actual_async_frame_with_wrong_qualified_source_is_held_before_ocr_without_retry(tmp_path, monkeypatch, wrong):
    # Catches accepting a real but differently qualified OBS session/source,
    # or retrying capture when the paired observer is already held.
    rig = AdapterRig(tmp_path, monkeypatch)
    with rig.source:
        observer = rig.observer(wrong=wrong)
        with pytest.raises(rig.scene_api.TvSceneError, match="^tv_scene_frame_unowned$"):
            await observer.observe(after=99.0)
        assert rig.events == ["phone", "capture"]
        sent = list(rig.wire.sent)
        with pytest.raises(rig.scene_api.TvSceneError, match="^tv_scene_held$"):
            await observer.observe(after=99.0)
        assert rig.wire.sent == sent
        assert rig.events == ["phone", "capture"]
        assert len(rig.connector.options) == 1
    assert rig.wire.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("delay, expected_events", [
    ("capture_delay", ["phone", "capture"]),
    ("recognize_delay", ["phone", "capture", "recognize"]),
    ("following_phone_delay", ["phone", "capture", "recognize", "phone"]),
])
async def test_delayed_capture_ocr_or_phone_cannot_relabel_old_evidence_as_a_fresh_scene(tmp_path, monkeypatch, delay, expected_events):
    # Catches resetting timestamps at async/OCR completion or weakening the
    # two-second acquisition-age bound at any side of the real OBS adapter.
    rig = AdapterRig(tmp_path, monkeypatch)
    setattr(rig, delay, 2.1)
    with rig.source:
        observer = rig.observer()
        with pytest.raises(rig.scene_api.TvSceneError, match="^tv_scene_stale$"):
            await observer.observe(after=99.0)
        assert rig.events == expected_events
        assert len(rig.clock.acquisition_times) == 2
        assert rig.requests().count("GetSourceScreenshot") == 1
        sent = list(rig.wire.sent)
        with pytest.raises(rig.scene_api.TvSceneError, match="^tv_scene_held$"):
            await observer.observe(after=99.0)
        assert rig.wire.sent == sent
        assert rig.events == expected_events
        assert len(rig.connector.options) == 1
    assert rig.wire.closed
