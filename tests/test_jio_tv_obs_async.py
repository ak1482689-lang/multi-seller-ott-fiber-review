"""Real synchronous OBS protocol reads owned by the asynchronous scene adapter."""
import asyncio
import threading

import pytest

from tests.test_jio_tv_obs import client
from workers.jio_tv_obs import ObsCaptureError


@pytest.mark.asyncio
async def test_async_capture_moves_native_read_off_loop_and_preserves_exact_frame(tmp_path):
    _api, capture, wire, _connector = client(tmp_path)
    caller = threading.get_ident()
    threads, frames = [], []
    native = capture.capture

    def observed_capture():
        threads.append(threading.get_ident())
        result = native()
        frames.append(result)
        return result

    capture.capture = observed_capture
    with capture:
        first = await capture.capture_async()
        second = await capture.capture_async()

    assert first is frames[0] and second is frames[1]
    assert threads and all(value != caller for value in threads)
    assert (first.sequence, second.sequence) == (1, 2)
    assert first.session == second.session and first.source_uuid == second.source_uuid == "source-one"
    assert first.started_at <= first.captured_at <= second.started_at <= second.captured_at
    assert first.png.startswith(b"\x89PNG\r\n\x1a\n") and wire.closed


def blocked_read(wire, *, fail=False):
    entered, release = threading.Event(), threading.Event()
    blocked = False

    def hook(message, _count):
        nonlocal blocked
        if message["d"].get("requestType") == "GetSourceScreenshot" and not blocked:
            blocked = True
            entered.set()
            assert release.wait(3), "Test must release its owned native read"
            if fail:
                raise RuntimeError("synthetic-private-frame-details")
        return message

    wire.hook = hook
    return entered, release


async def joined(task, release):
    release.set()
    if task is not None:
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_busy_async_read_does_not_queue_or_hold_the_active_capture(tmp_path):
    _api, capture, wire, _connector = client(tmp_path)
    entered, release = blocked_read(wire)
    task = None
    with capture:
        try:
            task = asyncio.create_task(capture.capture_async())
            assert await asyncio.wait_for(asyncio.to_thread(entered.wait, 2), 3)
            with pytest.raises(ObsCaptureError, match="^obs_async_busy$"):
                await capture.capture_async()
            assert capture._sequence == 0
            release.set()
            assert (await task).sequence == 1
            assert (await capture.capture_async()).sequence == 2
        finally:
            await joined(task, release)


@pytest.mark.asyncio
@pytest.mark.parametrize("native_failure", [False, True])
async def test_cancel_drains_even_after_repeated_cancel_then_holds_without_replay(tmp_path, native_failure):
    _api, capture, wire, connector = client(tmp_path)
    entered, release = blocked_read(wire, fail=native_failure)
    task = None
    with capture:
        try:
            task = asyncio.create_task(capture.capture_async())
            assert await asyncio.wait_for(asyncio.to_thread(entered.wait, 2), 3)
            task.cancel("synthetic-private-cancel-reason")
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()  # native thread still owns its read
            with pytest.raises(ObsCaptureError, match="^obs_async_busy$"):
                await capture.capture_async()
            release.set()
            with pytest.raises(asyncio.CancelledError) as caught:
                await task
            assert str(caught.value) == ""
            count = wire.requests
            with pytest.raises(ObsCaptureError, match="^obs_async_held$"):
                await capture.capture_async()
            assert wire.requests == count and len(connector.options) == 1
            assert capture._sequence == (0 if native_failure else 1)
        finally:
            await joined(task, release)


@pytest.mark.asyncio
async def test_async_source_replacement_closes_original_wire_and_does_not_reconnect(tmp_path):
    _api, capture, wire, connector = client(tmp_path)
    with capture:
        wire.inputs[0]["inputUuid"] = "different-source"
        with pytest.raises(ObsCaptureError, match="^obs_async_unavailable$"):
            await capture.capture_async()
        count = wire.requests
        with pytest.raises(ObsCaptureError, match="^obs_async_held$"):
            await capture.capture_async()
        assert wire.requests == count and wire.closed
    assert len(connector.options) == 1


@pytest.mark.asyncio
async def test_native_private_error_is_sanitized_and_held(tmp_path):
    _api, capture, wire, _connector = client(tmp_path)
    with capture:
        def private_failure(_message, _count):
            raise ValueError("synthetic-private-frame-details")

        wire.hook = private_failure
        with pytest.raises(ObsCaptureError) as caught:
            await capture.capture_async()
        assert caught.value.code == "obs_async_unavailable"
        assert "synthetic-private" not in str(caught.value)
        assert caught.value.__suppress_context__ is True
        with pytest.raises(ObsCaptureError, match="^obs_async_held$"):
            await capture.capture_async()
        assert wire.closed


@pytest.mark.asyncio
async def test_async_capture_without_connected_scope_does_not_open_a_connection(tmp_path):
    _api, capture, wire, connector = client(tmp_path)

    with pytest.raises(ObsCaptureError, match="^obs_async_unavailable$"):
        await capture.capture_async()
    with pytest.raises(ObsCaptureError, match="^obs_async_held$"):
        await capture.capture_async()

    assert connector.options == [] and wire.sent == []


def test_existing_synchronous_source_path_is_unchanged(tmp_path):
    _api, capture, wire, connector = client(tmp_path)
    with capture:
        result = capture.capture()
        assert result.sequence == 1
    assert wire.closed and len(connector.options) == 1
