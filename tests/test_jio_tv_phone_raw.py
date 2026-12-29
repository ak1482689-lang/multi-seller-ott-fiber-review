"""Raw native acquisition over synthetic subprocess bytes, never a real device."""

import asyncio
import math
from dataclasses import FrozenInstanceError
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import patch

import pytest

BOOT = "8a6e5111-2689-4d97-bcc2-7c5aa7b3045a"
OTHER_BOOT = "4fb2927c-b858-47f5-8285-7a3b8144db60"
PRIVATE = "synthetic-private-observation"
FOREGROUND = b"  mCurrentFocus=Window{abc u0 com.jio.home/.RemoteActivity}\n"
READS = (
    ("boot_before", ("cat", "/proc/sys/kernel/random/boot_id")),
    ("policy_before", ("dumpsys", "window", "policy")),
    ("foreground_before", ("dumpsys", "window", "windows")),
    ("ime", ("dumpsys", "input_method")),
    ("foreground_after", ("dumpsys", "window", "windows")),
    ("policy_after", ("dumpsys", "window", "policy")),
    ("boot_after", ("cat", "/proc/sys/kernel/random/boot_id")),
)


def worker_api():
    with patch("dotenv.load_dotenv", return_value=False):
        return import_module("workers.jio_stb_worker")


def api():
    return import_module("workers.jio_tv_phone_raw")


class Process:
    """External process stand-in; collector/parser/StreamReader remain real."""

    def __init__(self, source, payload):
        self.source, self.returncode = source, None
        self.stdout = asyncio.StreamReader(limit=4096)
        self.stdout.feed_data(payload)
        self.stdout.feed_eof()
        self.killed = False

    async def wait(self):
        if self.returncode is None:
            self.source.now += .01
            self.returncode = -9 if self.killed else 0
        return self.returncode

    def kill(self):
        self.killed = True


class Source:
    def __init__(self, monkeypatch):
        self.now, self.calls, self.processes = 100.0, [], []
        self.guard_count = 0
        self.guard_values, self.guard_delays = {}, {}
        self.block_at, self.entered, self.release = None, asyncio.Event(), asyncio.Event()
        self.payloads = [BOOT.encode(), b"unknown-lock-token=true\n", FOREGROUND,
                         b"mInputShown=true\n", FOREGROUND, b"showing=false\n", BOOT.encode()]
        self.on_spawn = None
        self.config = SimpleNamespace(adb_path="synthetic-adb", phone_serial="private-serial",
                                      device_id="private-device")
        self.device = worker_api().AdbDevice(self.config)
        monkeypatch.setattr(asyncio, "create_subprocess_exec", self.spawn)

    async def spawn(self, *argv, **options):
        self.calls.append((argv, options))
        index = len(self.calls)
        self.now += .02
        if self.on_spawn:
            self.on_spawn(index)
        if self.block_at == index:
            self.entered.set()
            await self.release.wait()
        payload = self.payloads[(index - 1) % 7]
        process = Process(self, payload)
        self.processes.append(process)
        return process

    async def guard(self):
        self.guard_count += 1
        self.now += self.guard_delays.get(self.guard_count, .01)
        value = self.guard_values.get(self.guard_count, True)
        if isinstance(value, BaseException):
            raise value
        return value

    async def capture(self, **overrides):
        options = {"guard": self.guard, "source_session": "private-source-session",
                   "context": "private-context", "expected_boot_id": BOOT, "clock": lambda: self.now}
        options.update(overrides)
        return await self.device.capture_tv_phone_raw(**options)


async def blocked_capture(source, **options):
    """Observe early failures too; a missing API must not orphan a test task."""
    task = asyncio.create_task(source.capture(**options))
    entered = asyncio.create_task(source.entered.wait())
    try:
        async with asyncio.timeout(1):
            done, _ = await asyncio.wait({task, entered}, return_when=asyncio.FIRST_COMPLETED)
            if task in done:
                await task
                pytest.fail("capture completed instead of holding the configured spawn")
            await entered
        return task
    except BaseException:
        source.release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    finally:
        entered.cancel()
        await asyncio.gather(entered, return_exceptions=True)


@pytest.mark.asyncio
async def test_fixed_read_only_acquisition_preserves_original_times_and_unknowns(monkeypatch):
    source = Source(monkeypatch)
    sample = await source.capture()
    assert sample.sequence == 1
    assert sample.started_at == 100.0 and sample.captured_at == pytest.approx(100.34)
    assert source.now == pytest.approx(100.35)
    assert sample.boot_id == BOOT and sample.phone_serial == "private-serial"
    assert sample.device_id == "private-device" and sample.context == "private-context"
    assert isinstance(sample.reads, tuple) and len(sample.reads) == 7
    for index, ((name, tail), read) in enumerate(zip(READS, sample.reads, strict=True)):
        assert read.name == name and read.raw == source.payloads[index]
        assert read.started_at == pytest.approx(100.01 + index * .05)
        assert read.captured_at == pytest.approx(100.04 + index * .05)
        argv, options = source.calls[index]
        assert argv == ("synthetic-adb", "-s", "private-serial", "shell", "toybox",
                        "timeout", "-s", "KILL", "1", *tail)
        assert options["stdin"] == asyncio.subprocess.DEVNULL
        assert options["stderr"] == asyncio.subprocess.DEVNULL
        assert options["stdout"] == asyncio.subprocess.PIPE and options["limit"] == 4096
    # A show request, unknown lock fields and a false showing token are raw
    # observations, not affirmative native readiness/actual keyboard facts.
    assert not hasattr(sample, "unlocked") and not hasattr(sample, "keyboard")
    assert all(process.returncode == 0 and not process.killed for process in source.processes)
    again = await source.capture()
    assert again.sequence == 2 and again.started_at > sample.captured_at


@pytest.mark.asyncio
async def test_snapshot_and_read_payload_are_immutable_and_hidden_from_repr(monkeypatch):
    source = Source(monkeypatch)
    source.payloads[3] = PRIVATE.encode()
    sample = await source.capture()
    with pytest.raises(FrozenInstanceError):
        sample.sequence = 99
    with pytest.raises(FrozenInstanceError):
        sample.reads[3].raw = b"changed"
    rendered = repr(sample) + repr(sample.reads)
    for secret in (PRIVATE, BOOT, "private-source-session", "private-context", "private-serial", "private-device"):
        assert secret not in rendered


@pytest.mark.asyncio
@pytest.mark.parametrize("index,payload", [
    (0, OTHER_BOOT.encode()), (6, OTHER_BOOT.encode()), (0, b"malformed-uuid"),
    (6, b""), (2, b"background com.jio.home\n"),
    (4, b"mCurrentFocus=Window{abc u0 other.package/.Activity}\n"),
    (2, b"\xff"),
])
async def test_changed_unknown_or_invalid_endpoint_holds_without_retry(monkeypatch, index, payload):
    source = Source(monkeypatch)
    source.payloads[index] = payload
    with pytest.raises(api().TvPhoneRawError):
        await source.capture()
    assert len(source.calls) == index + 1
    before = len(source.calls)
    with pytest.raises(api().TvPhoneRawError, match="^tv_phone_raw_held$"):
        await source.capture()
    assert len(source.calls) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, False, 0, 1, "true", RuntimeError(PRIVATE)])
async def test_guard_requires_literal_true_and_sanitizes_private_failures(monkeypatch, value):
    source = Source(monkeypatch)
    source.guard_values[2] = value
    with pytest.raises(api().TvPhoneRawError) as raised:
        await source.capture()
    assert PRIVATE not in str(raised.value) and len(source.calls) == 1
    assert source.processes[0].returncode == 0


@pytest.mark.asyncio
async def test_initial_false_guard_starts_no_process(monkeypatch):
    source = Source(monkeypatch)
    source.guard_values[1] = False
    with pytest.raises(api().TvPhoneRawError):
        await source.capture()
    assert not source.calls


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["post_guard_age", "read_age", "backwards", "nonfinite"])
async def test_age_and_clock_reject_without_retimestamping(monkeypatch, kind):
    source = Source(monkeypatch)
    if kind == "post_guard_age":
        source.guard_delays[14] = 2.1
    else:
        def alter(index):
            if index == 3:
                source.now = {"read_age": 103.0, "backwards": 99.0, "nonfinite": math.nan}[kind]
        source.on_spawn = alter
    with pytest.raises(api().TvPhoneRawError):
        await source.capture()
    assert len(source.calls) <= 7


@pytest.mark.asyncio
async def test_last_guard_never_relabels_capture_end(monkeypatch):
    source = Source(monkeypatch)
    source.guard_delays[14] = .5
    sample = await source.capture()
    assert sample.captured_at == pytest.approx(100.34)
    assert sample.reads[-1].captured_at == sample.captured_at
    assert source.now == pytest.approx(100.84)


@pytest.mark.asyncio
@pytest.mark.parametrize("name,value", [
    ("timeout", 0), ("timeout", 2.01), ("timeout", True), ("timeout", math.inf),
    ("source_session", ""), ("context", None), ("expected_boot_id", "bad-private-uuid"),
    ("guard", None), ("clock", None),
])
async def test_invalid_config_refuses_before_external_read(monkeypatch, name, value):
    source = Source(monkeypatch)
    with pytest.raises(api().TvPhoneRawError) as raised:
        await source.capture(**{name: value})
    assert not source.calls and "bad-private-uuid" not in str(raised.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["phone_serial", "device_id", "adb_path"])
async def test_config_mutation_mid_read_holds_before_next_command(monkeypatch, field):
    source = Source(monkeypatch)
    source.on_spawn = lambda index: setattr(source.config, field, "changed") if index == 2 else None
    with pytest.raises(api().TvPhoneRawError):
        await source.capture()
    assert len(source.calls) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", [{"context": "another-context"},
                                         {"source_session": "another-session"},
                                         {"expected_boot_id": OTHER_BOOT}])
async def test_retained_scope_never_silently_requalifies(monkeypatch, changed):
    source = Source(monkeypatch)
    await source.capture()
    with pytest.raises(api().TvPhoneRawError):
        await source.capture(**changed)
    assert len(source.calls) == 7


@pytest.mark.asyncio
@pytest.mark.parametrize("aggregate", [False, True])
async def test_per_read_and_total_byte_excess_hold_without_further_reads(monkeypatch, aggregate):
    source = Source(monkeypatch)
    if aggregate:
        for index in (1, 2, 3, 4, 5):
            prefix = FOREGROUND if index in (2, 4) else b"unknown-token=true\n"
            source.payloads[index] = prefix + b"x" * (65536 - len(prefix))
    else:
        source.payloads[1] = b"x" * 65537
    with pytest.raises(api().TvPhoneRawError):
        await source.capture()
    assert len(source.calls) == (5 if aggregate else 2)
    assert source.processes[-1].killed and source.processes[-1].returncode == -9


@pytest.mark.asyncio
async def test_busy_competitor_does_not_poison_active_owned_read(monkeypatch):
    source = Source(monkeypatch)
    source.block_at = 1
    task = await blocked_capture(source)
    try:
        with pytest.raises(api().TvPhoneRawError, match="^tv_phone_raw_busy$"):
            await source.capture()
    finally:
        source.release.set()
    sample = await asyncio.wait_for(task, 1)
    assert sample.sequence == 1 and len(source.calls) == 7


@pytest.mark.asyncio
async def test_cancelled_spawn_is_owned_until_reaped_then_instance_stays_held(monkeypatch):
    source = Source(monkeypatch)
    source.block_at = 1
    task = await blocked_capture(source)
    task.cancel(PRIVATE)
    await asyncio.sleep(0)
    assert not task.done()
    task.cancel(PRIVATE)
    source.release.set()
    with pytest.raises(asyncio.CancelledError) as raised:
        await asyncio.wait_for(task, 1)
    assert PRIVATE not in str(raised.value)
    assert len(source.calls) == 1 and source.processes[0].returncode == -9
    with pytest.raises(api().TvPhoneRawError, match="^tv_phone_raw_held$"):
        await source.capture()


@pytest.mark.asyncio
async def test_total_timeout_owns_late_spawn_before_releasing_busy(monkeypatch):
    source = Source(monkeypatch)
    source.block_at = 1
    task = await blocked_capture(source, timeout=.05)
    # Event-loop timeout, not a synthetic monotonic timestamp, interrupts read.
    await asyncio.sleep(.08)
    assert not task.done()
    source.release.set()
    with pytest.raises(api().TvPhoneRawError, match="^tv_phone_raw_unavailable$"):
        await asyncio.wait_for(task, 1)
    assert source.processes[0].killed and source.processes[0].returncode == -9


@pytest.mark.asyncio
async def test_foreign_public_error_subclass_cannot_bypass_helper_privacy_boundary(monkeypatch):
    source = Source(monkeypatch)

    class ForeignError(api().TvPhoneRawError):
        def __init__(self):
            super().__init__(PRIVATE)

        def __str__(self):
            return PRIVATE

    def fail(_index):
        raise ForeignError()

    source.on_spawn = fail
    with pytest.raises(api().TvPhoneRawError) as caught:
        await api()._read_command(("synthetic-adb",), max_bytes=16)
    assert caught.value.code == "tv_phone_raw_command_failed"
    assert PRIVATE not in str(caught.value) and caught.value.__cause__ is None
