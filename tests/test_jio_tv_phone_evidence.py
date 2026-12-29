"""Synthetic typed read-only ports; never qualification of actual phone dumps."""
import asyncio
from dataclasses import FrozenInstanceError, replace
from importlib import import_module
import math

import pytest

from workers.jio_tv_scene import PhoneEvidence


BOOT = "8a6e5111-2689-4d97-bcc2-7c5aa7b3045a"
OTHER_BOOT = "4fb2927c-b858-47f5-8285-7a3b8144db60"
SESSION = "synthetic-private-phone-session"
CONTEXT = "synthetic-private-order-context"
PRIVATE = "synthetic-private-raw-dump"
ORDER = ["boot", "unlocked", "foreground", "keyboard", "foreground", "unlocked", "boot"]


def api():
    return import_module("workers.jio_tv_phone_evidence")


class Source:
    """External read-only values evolve independently of collector decisions."""

    def __init__(self):
        self.now, self.calls = 100.0, []
        self.counts = {name: 0 for name in ("boot", "unlocked", "foreground", "keyboard")}
        self.values = {"boot": [BOOT, BOOT], "unlocked": [True, True],
            "foreground": ["com.jio.home", "com.jio.home"], "keyboard": [False]}
        self.guard_count = 0
        self.guard_values, self.guard_delays, self.port_delays = {}, {}, {}
        self.duration = .01
        self.block_at = None
        self.entered, self.release = asyncio.Event(), asyncio.Event()

    async def guard(self):
        self.guard_count += 1
        self.calls.append("guard")
        self.now += self.guard_delays.get(self.guard_count, self.duration)
        value = self.guard_values.get(self.guard_count)
        if isinstance(value, BaseException):
            raise value
        return value

    async def port(self, name):
        self.calls.append(name)
        self.counts[name] += 1
        count = self.counts[name]
        self.now += self.port_delays.get((name, count), self.duration)
        if self.block_at == (name, count):
            self.entered.set()
            await self.release.wait()
        values = self.values[name]
        value = values[min(count - 1, len(values) - 1)]
        if isinstance(value, BaseException):
            raise value
        return value

    async def boot(self):
        return await self.port("boot")

    async def unlocked(self):
        return await self.port("unlocked")

    async def foreground(self):
        return await self.port("foreground")

    async def keyboard(self):
        return await self.port("keyboard")

    def ports(self):
        return api().TvPhoneEvidencePorts(self.boot, self.unlocked, self.foreground, self.keyboard)

    def reader(self, **overrides):
        options = dict(ports=self.ports(), guard=self.guard, source_session=SESSION,
            context=CONTEXT, boot_id=BOOT, clock=lambda: self.now)
        options.update(overrides)
        return api().TvPhoneEvidenceReader(**options)

    @property
    def acquisitions(self):
        return [name for name in self.calls if name != "guard"]


@pytest.mark.asyncio
@pytest.mark.parametrize("keyboard", [False, True])
async def test_collects_guarded_endpoints_with_original_interval_and_success_sequence(keyboard):
    source = Source()
    source.values["keyboard"] = [keyboard]
    reader = source.reader()
    first = await reader.read()
    assert isinstance(first, PhoneEvidence)
    assert (first.source_session, first.context, first.sequence) == (SESSION, CONTEXT, 1)
    assert (first.unlocked, first.foreground, first.keyboard) == (True, True, keyboard)
    assert source.acquisitions == ORDER
    assert source.calls == [part for name in ORDER for part in ("guard", name, "guard")]
    assert first.started_at == pytest.approx(100.01)
    assert first.captured_at == pytest.approx(100.20)
    assert source.now == pytest.approx(100.21)
    second = await reader.read()
    assert second.sequence == 2 and second.started_at > first.captured_at
    assert second.started_at == pytest.approx(100.22)
    assert second.captured_at == pytest.approx(100.41)


@pytest.mark.asyncio
async def test_final_guard_does_not_relabel_original_capture_end():
    source = Source()
    source.guard_delays[14] = .4
    result = await source.reader().read()
    assert result.started_at == pytest.approx(100.01)
    assert result.captured_at == pytest.approx(100.20)
    assert source.now == pytest.approx(100.60)


@pytest.mark.asyncio
async def test_slow_initial_authorization_finishes_before_acquisition_start():
    source = Source()
    source.guard_delays[1] = 3.0
    result = await source.reader().read()
    assert result.started_at == pytest.approx(103.0)
    assert result.captured_at == pytest.approx(103.19)


@pytest.mark.asyncio
@pytest.mark.parametrize("target,values", [
    ("boot", [OTHER_BOOT, BOOT]), ("boot", [BOOT, OTHER_BOOT]),
    ("boot", [None, BOOT]), ("boot", [BOOT, "not-a-private-uuid"]),
    ("boot", [True, BOOT]),
    ("foreground", ["other.package", "com.jio.home"]),
    ("foreground", ["com.jio.home", "other.package"]),
    ("foreground", ["com.jio.home ", "com.jio.home"]),
    ("foreground", ["com.jio.home", " com.jio.home"]),
    ("foreground", [None, "com.jio.home"]),
    ("foreground", [True, "com.jio.home"]),
    ("unlocked", [False, True]), ("unlocked", [True, False]),
    ("unlocked", [None, True]), ("unlocked", [True, None]),
    ("unlocked", [1, True]), ("unlocked", [True, 1]),
    ("unlocked", [0, True]), ("unlocked", ["true", True]),
])
async def test_changed_or_unqualified_endpoint_holds_without_any_retry(target, values):
    source = Source()
    source.values[target] = values
    reader = source.reader()
    with pytest.raises(api().TvPhoneEvidenceError):
        await reader.read()
    calls = list(source.calls)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()
    assert source.calls == calls


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, 0, 1, "false", {}, object()])
async def test_unknown_or_nonliteral_keyboard_never_becomes_false(value):
    source = Source()
    source.values["keyboard"] = [value]
    with pytest.raises(api().TvPhoneEvidenceError):
        await source.reader().read()


@pytest.mark.asyncio
async def test_uuid_string_format_is_canonicalized_without_weakening_identity():
    source = Source()
    source.values["boot"] = [BOOT.upper(), "{" + BOOT + "}"]
    result = await source.reader(boot_id=BOOT.replace("-", "")).read()
    assert result.foreground is True and result.sequence == 1


@pytest.mark.parametrize("name,value", [
    ("ports", None), ("guard", None), ("clock", None),
    ("source_session", ""), ("source_session", "x" * 161), ("source_session", None),
    ("context", ""), ("context", "x" * 161), ("context", 1),
    ("boot_id", None), ("boot_id", ""), ("boot_id", True), ("boot_id", "private-not-uuid"),
    ("max_age", 0), ("max_age", -1), ("max_age", 2.001),
    ("max_age", math.inf), ("max_age", math.nan), ("max_age", True),
])
def test_invalid_configuration_is_rejected_before_any_port(name, value):
    source = Source()
    with pytest.raises(api().TvPhoneEvidenceError) as raised:
        source.reader(**{name: value})
    assert source.calls == []
    assert all(secret not in str(raised.value) for secret in (SESSION, CONTEXT, BOOT, "private-not-uuid"))


@pytest.mark.parametrize("name", ["boot", "unlocked", "foreground", "keyboard"])
def test_noncallable_port_is_rejected_before_any_acquisition(name):
    source = Source()
    ports = replace(source.ports(), **{name: None})
    with pytest.raises(api().TvPhoneEvidenceError):
        source.reader(ports=ports)
    assert source.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["boot", "unlocked", "foreground", "keyboard", "guard"])
async def test_sync_value_instead_of_awaitable_is_sanitized_and_holds(name):
    source = Source()
    if name == "guard":
        reader = source.reader(guard=lambda: True)
    else:
        ports = replace(source.ports(), **{name: lambda: PRIVATE})
        reader = source.reader(ports=ports)
    with pytest.raises(api().TvPhoneEvidenceError) as raised:
        await reader.read()
    assert PRIVATE not in str(raised.value)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()


@pytest.mark.asyncio
@pytest.mark.parametrize("at", range(1, 15))
async def test_guard_denial_at_each_io_boundary_stops_following_acquisitions(at):
    source = Source()
    source.guard_values[at] = False
    reader = source.reader()
    with pytest.raises(api().TvPhoneEvidenceError):
        await reader.read()
    assert source.guard_count == at
    assert source.acquisitions == ORDER[:at // 2]
    calls = list(source.calls)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()
    assert source.calls == calls


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [False, 0, 1, "ok", object()])
async def test_guard_accepts_only_none_or_literal_true(value):
    source = Source()
    source.guard_values[2] = value
    with pytest.raises(api().TvPhoneEvidenceError):
        await source.reader().read()
    assert source.acquisitions == ["boot"]


@pytest.mark.asyncio
async def test_literal_true_guards_are_accepted():
    source = Source()
    source.guard_values = {index: True for index in range(1, 15)}
    assert (await source.reader().read()).sequence == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("slow", ["port", "final_guard"])
async def test_slow_io_or_final_guard_cannot_refresh_original_start(slow):
    source = Source()
    if slow == "port":
        source.port_delays["keyboard", 1] = 2.1
    else:
        source.guard_delays[14] = 2.1
    reader = source.reader()
    with pytest.raises(api().TvPhoneEvidenceError):
        await reader.read()
    calls = list(source.calls)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()
    assert source.calls == calls


@pytest.mark.asyncio
async def test_custom_max_age_is_enforced_and_exact_two_second_boundary_is_allowed():
    source = Source()
    source.duration = 0
    source.port_delays["keyboard", 1] = 2.0
    result = await source.reader().read()
    assert (result.started_at, result.captured_at) == (100.0, 102.0)
    source = Source()
    source.port_delays["keyboard", 1] = .6
    with pytest.raises(api().TvPhoneEvidenceError):
        await source.reader(max_age=.5).read()


@pytest.mark.asyncio
@pytest.mark.parametrize("moments", [
    [math.nan, 101.0, 101.0], [math.inf, 101.0, 101.0], [True, 101.0, 101.0],
    [100.0, math.nan, 101.0], [100.0, math.inf, 101.0], [100.0, True, 101.0],
    [100.0, 101.0, math.nan], [100.0, 101.0, math.inf], [100.0, 101.0, True],
    [100.0, 99.0, 101.0], [100.0, 101.0, 100.5],
])
async def test_nonfinite_boolean_or_rolled_back_interval_times_hold(moments):
    source = Source()
    scripted = iter(moments)
    reader = source.reader(clock=lambda: next(scripted))
    with pytest.raises(api().TvPhoneEvidenceError):
        await reader.read()


@pytest.mark.asyncio
@pytest.mark.parametrize("offset", [-.01, 0])
async def test_next_interval_start_must_strictly_follow_previous_capture(offset):
    source = Source()
    clock = [lambda: source.now]
    reader = source.reader(clock=lambda: clock[0]())
    result = await reader.read()
    clock[0] = lambda: result.captured_at + offset
    calls = list(source.acquisitions)
    with pytest.raises(api().TvPhoneEvidenceError):
        await reader.read()
    assert source.acquisitions == calls


@pytest.mark.asyncio
@pytest.mark.parametrize("target,index", [("boot", 0), ("unlocked", 0), ("foreground", 0),
    ("keyboard", 0), ("foreground", 1), ("unlocked", 1), ("boot", 1)])
async def test_foreign_port_errors_are_private_and_failure_cannot_retry(target, index):
    source = Source()
    source.values[target][index] = TimeoutError(PRIVATE + SESSION + BOOT)
    reader = source.reader()
    with pytest.raises(api().TvPhoneEvidenceError) as raised:
        await reader.read()
    assert all(secret not in str(raised.value) + repr(raised.value) for secret in (PRIVATE, SESSION, BOOT))
    calls = list(source.calls)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()
    assert source.calls == calls


@pytest.mark.asyncio
async def test_busy_rejection_does_not_hold_or_corrupt_the_active_read():
    source = Source()
    source.block_at = ("keyboard", 1)
    reader = source.reader()
    active = asyncio.create_task(reader.read())
    await source.entered.wait()
    try:
        with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_busy$"):
            await reader.read()
    finally:
        source.release.set()
    first = await active
    assert first.sequence == 1 and source.acquisitions == ORDER
    second = await reader.read()
    assert second.sequence == 2


@pytest.mark.asyncio
async def test_cancelled_acquisition_propagates_cancellation_and_permanently_holds():
    source = Source()
    source.block_at = ("keyboard", 1)
    reader = source.reader()
    active = asyncio.create_task(reader.read())
    await source.entered.wait()
    active.cancel()
    with pytest.raises(asyncio.CancelledError):
        await active
    calls = list(source.calls)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()
    assert source.calls == calls


@pytest.mark.asyncio
async def test_cancelled_guard_holds_and_foreign_guard_error_is_sanitized():
    for failure in (asyncio.CancelledError(), OSError(PRIVATE)):
        source = Source()
        source.guard_values[2] = failure
        reader = source.reader()
        expected = asyncio.CancelledError if isinstance(failure, asyncio.CancelledError) else api().TvPhoneEvidenceError
        with pytest.raises(expected) as raised:
            await reader.read()
        assert PRIVATE not in str(raised.value)
        with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
            await reader.read()


@pytest.mark.asyncio
async def test_private_configuration_and_ports_never_appear_in_public_repr():
    source = Source()
    ports, reader = source.ports(), source.reader()
    sample = await reader.read()
    representations = repr(ports) + repr(reader) + repr(sample)
    assert all(secret not in representations for secret in (BOOT, SESSION, CONTEXT, "Source"))
    with pytest.raises(FrozenInstanceError):
        ports.keyboard = source.keyboard


@pytest.mark.asyncio
async def test_clock_rollback_after_prior_final_guard_holds_before_another_acquisition():
    source = Source()
    source.guard_delays[14] = 1.7
    reader = source.reader()
    first = await reader.read()
    previous_completion = source.now
    source.now = first.captured_at + .01
    assert first.captured_at < source.now < previous_completion
    calls = list(source.acquisitions)
    with pytest.raises(api().TvPhoneEvidenceError):
        await reader.read()
    assert source.acquisitions == calls
    calls = list(source.calls)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()
    assert source.calls == calls


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", ["port", "guard"])
async def test_private_cancellation_payload_is_sanitized_while_cancellation_still_propagates(boundary):
    source = Source()
    failure = asyncio.CancelledError(PRIVATE + SESSION)
    if boundary == "port":
        source.values["keyboard"] = [failure]
    else:
        source.guard_values[2] = failure
    reader = source.reader()
    with pytest.raises(asyncio.CancelledError) as raised:
        await reader.read()
    assert raised.value.args == ()
    assert all(value not in str(raised.value) + repr(raised.value) for value in (PRIVATE, SESSION))
    assert raised.value.__cause__ is None and raised.value.__suppress_context__ is True
    calls = list(source.calls)
    with pytest.raises(api().TvPhoneEvidenceError, match="^tv_phone_evidence_held$"):
        await reader.read()
    assert source.calls == calls
