"""Real scene pairing with SYNTHETIC qualified phone ports, never native proof."""
import asyncio
from importlib import import_module

import pytest

from tests.test_jio_tv_scene import Source
from workers.jio_tv_scene import TvSceneError, TvSceneObserver


BOOT = "ad136820-4321-4aa5-8a61-123456789abc"
OTHER_BOOT = "be246831-4321-4aa5-8a61-123456789abc"
PACKAGE = "com.jio.home"


def api():
    # Missing implementation must fail collected test bodies, not collection.
    return import_module("workers.jio_tv_phone_evidence")


class QualifiedSource(Source):
    """Port prerequisites are explicit synthetic facts, not decoded ADB fields.

    Inherited capture/recognize feed the real TV image/OCR parsers. Every guard
    and acquisition advances the same monotonic clock; no scene or timestamp is
    replaced to make the new reader satisfy the consumer's strict ordering.
    """

    def __init__(self):
        super().__init__()
        self.answers = {"boot": [BOOT], "unlocked": [True],
            "foreground": [PACKAGE], "keyboard": [False]}
        self.counts = dict.fromkeys(self.answers, 0)
        self.port_calls, self.port_intervals, self.frames = [], [], []
        self.live_session, self.live_context = "phone-session", "attempt"
        self.first_keyboard_delay = 0
        self.final_reader_guard_delay = self.final_scene_guard_delay = 0
        self.reader_guard_delayed = self.scene_guard_delayed = False
        self.after_capture = lambda: None

    async def _acquire(self, name):
        started = self.now
        self.counts[name] += 1
        self.port_calls.append(name)
        self.now += .01
        if name == "keyboard" and self.counts[name] == 1:
            self.now += self.first_keyboard_delay
        self.port_intervals.append((name, started, self.now))
        values = self.answers[name]
        return values[min(self.counts[name] - 1, len(values) - 1)]

    async def boot(self):
        return await self._acquire("boot")

    async def unlocked(self):
        return await self._acquire("unlocked")

    async def foreground(self):
        return await self._acquire("foreground")

    async def keyboard(self):
        return await self._acquire("keyboard")

    async def phone_guard(self):
        self.now += .001
        if (self.live_session, self.live_context) != ("phone-session", "attempt"):
            raise PermissionError("synthetic private phone session changed")
        if (self.counts["boot"] == 2 and self.port_calls[-1] == "boot"
                and not self.reader_guard_delayed):
            self.now += self.final_reader_guard_delay
            self.reader_guard_delayed = True

    async def guard(self):
        self.calls.append("guard")
        self.now += .001
        if self.counts["boot"] == 4 and not self.scene_guard_delayed:
            self.now += self.final_scene_guard_delay
            self.scene_guard_delayed = True

    async def capture(self):
        frame = await super().capture()
        self.frames.append(frame)
        self.after_capture()
        return frame

    def reader(self, **overrides):
        module = api()
        options = dict(ports=module.TvPhoneEvidencePorts(boot=self.boot,
            unlocked=self.unlocked, foreground=self.foreground, keyboard=self.keyboard),
            guard=self.phone_guard, source_session="phone-session", context="attempt",
            boot_id=BOOT, clock=lambda: self.now)
        options.update(overrides)
        return module.TvPhoneEvidenceReader(**options)

    def paired(self, reader):
        return TvSceneObserver(capture=self.capture, recognize=self.recognize,
            phone=reader.read, guard=self.guard, source_session="obs-session",
            source_uuid="source-uuid", phone_session="phone-session", context="attempt",
            clock=lambda: self.now)


@pytest.mark.asyncio
@pytest.mark.parametrize("keyboard", [False, True])
async def test_real_scene_accepts_exact_closed_or_same_open_phone_pair(keyboard):
    source = QualifiedSource()
    source.answers["keyboard"] = [keyboard]
    result = await source.paired(source.reader()).observe(after=99.0)

    assert (result.editor.page, result.editor.focus, result.editor.entry_digits) == (
        "otp", "keypad:0", "654321")
    assert result.phone_before.keyboard is result.phone.keyboard is keyboard
    assert result.editor.tv_keyboard is False  # phone IME never becomes TV IME
    assert result.phone_before.unlocked is result.phone.unlocked is True
    assert result.phone_before.foreground is result.phone.foreground is True
    assert (result.phone_before.source_session, result.phone.source_session) == (
        "phone-session", "phone-session")
    assert (result.phone_before.context, result.phone.context) == ("attempt", "attempt")
    assert (result.phone_before.sequence, result.phone.sequence) == (1, 2)
    assert (99.0 < result.phone_before.started_at <= result.phone_before.captured_at
        < result.started_at <= result.captured_at < result.phone.started_at
        <= result.phone.captured_at <= result.observed_at <= source.now)
    for private in (BOOT, "phone-session", "attempt", "654321"):
        assert private not in repr(result)


@pytest.mark.asyncio
async def test_second_real_scene_uses_later_phone_acquisition_intervals_not_cached_samples():
    source = QualifiedSource()
    observer = source.paired(source.reader())
    first = await observer.observe(after=99.0)
    following = await observer.observe(after=first.observed_at)
    assert (following.phone_before.sequence, following.phone.sequence) == (3, 4)
    assert first.phone.captured_at < following.phone_before.started_at
    assert first.captured_at < following.started_at


@pytest.mark.asyncio
@pytest.mark.parametrize("keyboards", [[False, True], [True, False]])
async def test_keyboard_change_across_real_capture_holds_the_scene(keyboards):
    source = QualifiedSource()
    source.answers["keyboard"] = keyboards
    observer = source.paired(source.reader())
    with pytest.raises(TvSceneError, match="^tv_scene_phone_changed$"):
        await observer.observe(after=99.0)
    assert len(source.frames) == 1
    calls = list(source.port_calls)
    with pytest.raises(TvSceneError, match="^tv_scene_held$"):
        await observer.observe(after=99.0)
    assert source.port_calls == calls


@pytest.mark.asyncio
@pytest.mark.parametrize("keyboards,captures", [([None], 0), ([False, None], 1)])
async def test_unknown_phone_keyboard_never_authorizes_a_real_scene(keyboards, captures):
    source = QualifiedSource()
    source.answers["keyboard"] = keyboards
    observer = source.paired(source.reader())
    with pytest.raises(TvSceneError):
        await observer.observe(after=99.0)
    assert len(source.frames) == captures


@pytest.mark.asyncio
@pytest.mark.parametrize("port,values", [
    ("boot", [BOOT, OTHER_BOOT]),
    ("foreground", [PACKAGE, "com.synthetic.foreign"]),
    ("unlocked", [True, False]),
])
async def test_phone_identity_or_ownership_change_during_read_prevents_tv_capture(port, values):
    source = QualifiedSource()
    source.answers[port] = values
    with pytest.raises(TvSceneError):
        await source.paired(source.reader()).observe(after=99.0)
    assert source.frames == []


@pytest.mark.asyncio
@pytest.mark.parametrize("port,values", [
    ("boot", [BOOT, BOOT, OTHER_BOOT]),
    ("foreground", [PACKAGE, PACKAGE, "com.synthetic.foreign"]),
    ("unlocked", [True, True, False]),
])
async def test_phone_ownership_change_after_capture_cannot_complete_paired_scene(port, values):
    source = QualifiedSource()
    source.answers[port] = values
    with pytest.raises(TvSceneError):
        await source.paired(source.reader()).observe(after=99.0)
    assert len(source.frames) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [("source_session", "other-phone-session"),
    ("context", "other-attempt")])
async def test_valid_reader_cannot_join_scene_with_different_session_or_context(field, value):
    source = QualifiedSource()
    reader = source.reader(**{field: value})
    with pytest.raises(TvSceneError, match="^tv_scene_phone_unowned$"):
        await source.paired(reader).observe(after=99.0)
    assert source.frames == []


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["live_session", "live_context"])
async def test_qualified_guard_revocation_after_capture_prevents_old_session_evidence(field):
    source = QualifiedSource()
    source.after_capture = lambda: setattr(source, field, "other-context")
    with pytest.raises(TvSceneError) as error:
        await source.paired(source.reader()).observe(after=99.0)
    assert "synthetic private phone session" not in str(error.value)
    assert len(source.frames) == 1


@pytest.mark.asyncio
async def test_first_phone_start_expires_despite_fresh_frame_and_final_phone_completion():
    source = QualifiedSource()
    source.first_keyboard_delay, source.ocr_delay = 1.2, .9
    observer = source.paired(source.reader())
    with pytest.raises(TvSceneError):
        await observer.observe(after=99.0)
    assert source.counts["keyboard"] == 2  # both real reader samples completed
    assert source.now - source.port_intervals[0][1] > 2
    assert source.now - source.frames[0].started_at < 2
    assert source.now - source.port_intervals[-1][2] < .1


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["reader", "scene"])
async def test_post_acquisition_guard_delay_cannot_refresh_original_phone_times(stage):
    source = QualifiedSource()
    if stage == "reader":
        source.final_reader_guard_delay = 2.1
    else:
        source.final_scene_guard_delay = 2.1
    with pytest.raises(TvSceneError):
        await source.paired(source.reader()).observe(after=99.0)
    assert source.now - source.port_intervals[0][1] > 2
    assert len(source.frames) == (0 if stage == "reader" else 1)


@pytest.mark.asyncio
async def test_private_phone_cancellation_stays_sanitized_through_real_scene_composition():
    source = QualifiedSource()
    private = "synthetic-private-cancellation-payload"

    async def cancelled_keyboard():
        raise asyncio.CancelledError(private)

    source.keyboard = cancelled_keyboard
    observer = source.paired(source.reader())
    with pytest.raises(asyncio.CancelledError) as raised:
        await observer.observe(after=99.0)
    assert raised.value.args == ()
    assert private not in str(raised.value) + repr(raised.value)
    assert raised.value.__cause__ is None and raised.value.__suppress_context__ is True
    assert source.frames == []
    calls = list(source.port_calls)
    with pytest.raises(TvSceneError, match="^tv_scene_held$"):
        await observer.observe(after=99.0)
    assert source.port_calls == calls
