"""Bound the real pipe/process boundary without invoking OCR on private media."""
import asyncio
from importlib import import_module
from io import BytesIO
import json
from pathlib import Path
import struct
import sys

from PIL import Image
import pytest

from workers.jio_tv_observer import TvObservationError


def api():
    return import_module("workers.jio_tv_ocr_process")


def png():
    output = BytesIO()
    Image.new("RGB", (1280, 720), (27, 27, 27)).save(output, "PNG")
    return output.getvalue()


@pytest.fixture
def child(tmp_path):
    # Real subprocesses are the external boundary. All words are synthetic.
    script = tmp_path / "synthetic_ocr.py"
    script.write_text('''
import json, os, struct, sys, time
mode = sys.argv[1]
if mode == "flood_before_read":
    sys.stdout.buffer.write(struct.pack("!I", 2**31) + b"x" * (4 * 1024 * 1024))
    sys.stdout.buffer.flush()
    time.sleep(60)
size = struct.unpack("!I", sys.stdin.buffer.read(4))[0]
image = sys.stdin.buffer.read(size)
if not image.startswith(b"\\x89PNG\\r\\n\\x1a\\n"):
    raise SystemExit(9)
if mode == "hang":
    time.sleep(60)
if mode == "eof":
    raise SystemExit(7)
if mode == "oversized":
    sys.stdout.buffer.write(struct.pack("!I", 2**31))
    sys.stdout.buffer.flush()
    time.sleep(60)
if mode == "partial":
    sys.stdout.buffer.write(struct.pack("!I", 1000) + b"{")
    sys.stdout.buffer.flush()
    time.sleep(60)
value = {"version": 1, "words": [["654321", 12, 30, 72, 20]]}
if mode == "unknown_error":
    value = {"version": 1, "error": "private-account-654321"}
elif mode == "known_error":
    value = {"version": 1, "error": "tv_ocr_dependency_missing"}
elif mode == "bad_geometry":
    value["words"][0][1] = -1
elif mode == "nonfinite":
    value["words"][0][2] = float("nan")
elif mode == "duplicate":
    value = None
elif mode == "many":
    value["words"] *= 1025
elif mode == "extra":
    value["private"] = "654321"
elif mode == "wrong_version":
    value["version"] = True
elif mode == "long_word":
    value["words"][0][0] = "6" * 2049
elif mode == "bool_coord":
    value["words"][0][1] = True
data = (b'{"version":1,"version":1,"words":[]}' if mode == "duplicate"
        else json.dumps(value).encode())
sys.stderr.write("secret 654321 must never be forwarded")
sys.stdout.buffer.write(struct.pack("!I", len(data)) + data)
if mode == "trailing":
    sys.stdout.buffer.write(b"private-extra")
sys.stdout.buffer.flush()
if mode == "after_result_hang":
    time.sleep(60)
if mode == "bad_exit":
    raise SystemExit(4)
''', encoding="utf-8")
    return script


def launcher(child, mode, processes):
    async def spawn(*args, **kwargs):
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-I", "-u", str(child), mode, **kwargs)
        processes.append(process)
        return process
    return spawn


@pytest.fixture
def warm_child(tmp_path):
    script = tmp_path / "synthetic_warm_ocr.py"
    script.write_text('''
import json, struct, sys, time
mode = sys.argv[1]
source, sink = sys.stdin.buffer, sys.stdout.buffer
if mode == "startup_hang":
    time.sleep(60)
sink.write(b"TV-OCR-2")
sink.flush()
for index in range(256):
    nonce = source.read(16)
    if not nonce:
        break
    size = struct.unpack("!I", source.read(4))[0]
    if len(source.read(size)) != size:
        raise SystemExit(3)
    response = json.dumps({"version": 1, "words": [[str(index), 12, 30, 72, 20]]}).encode()
    if mode == "wrong_nonce":
        nonce = bytes(16)
    sink.write(nonce + struct.pack("!I", len(response)))
    if mode == "partial":
        sink.flush()
        time.sleep(60)
    sink.write(response)
    sink.flush()
''', encoding="utf-8")
    return script


@pytest.mark.asyncio
async def test_warm_child_serves_two_bound_frames_and_reaps_on_exit(warm_child):
    processes = []
    reader = api().WarmLocalOcrProcess(timeout=5, process_factory=launcher(warm_child, "good", processes))
    frame = png()
    with pytest.raises(TvObservationError, match="^tv_ocr_not_started$"):
        await reader.recognize(frame)
    async with reader:
        assert [word.text for word in await reader.recognize(frame)] == ["0"]
        assert [word.text for word in await reader.recognize(frame)] == ["1"]
        assert len(processes) == 1 and processes[0].returncode is None
    assert processes[0].returncode is not None
    with pytest.raises(TvObservationError, match="^tv_ocr_held$"):
        await reader.recognize(frame)


@pytest.mark.asyncio
@pytest.mark.parametrize(("mode", "code"), [
    ("wrong_nonce", "tv_ocr_process_failed"),
    ("partial", "tv_ocr_timeout"),
    ("startup_hang", "tv_ocr_timeout"),
])
async def test_warm_child_failure_holds_without_retry(warm_child, mode, code):
    processes = []
    reader = api().WarmLocalOcrProcess(timeout=.8, process_factory=launcher(warm_child, mode, processes))
    with pytest.raises(TvObservationError, match=f"^{code}$"):
        async with reader:
            await reader.recognize(png())
    assert len(processes) == 1 and processes[0].returncode is not None
    with pytest.raises(TvObservationError, match="^tv_ocr_held$"):
        async with reader:
            pytest.fail("held OCR reader relaunched")


@pytest.mark.asyncio
async def test_warm_close_cancels_owned_exchange_before_draining_pipe(warm_child, monkeypatch):
    processes = []
    reader = api().WarmLocalOcrProcess(timeout=5, process_factory=launcher(warm_child, "partial", processes))
    await reader.__aenter__()
    entered = asyncio.Event()
    stream = processes[0].stdout
    original_read = stream.readexactly

    async def record_payload_read(n):
        if n > 16:
            entered.set()
        return await original_read(n)

    monkeypatch.setattr(stream, "readexactly", record_payload_read)
    exchange = asyncio.create_task(reader.recognize(png()))
    try:
        await asyncio.wait_for(entered.wait(), 3)
        with pytest.raises(TvObservationError, match="^tv_ocr_busy$"):
            await reader.recognize(png())
        await asyncio.wait_for(asyncio.gather(reader.__aexit__(), reader.__aexit__()), 3)
        with pytest.raises(asyncio.CancelledError):
            await exchange
        assert processes[0].returncode is not None
    finally:
        await reader.__aexit__()
        await asyncio.gather(exchange, return_exceptions=True)


@pytest.mark.asyncio
async def test_real_child_private_result_is_validated_and_reaped(child):
    processes = []
    reader = api().LocalOcrProcess(timeout=5, process_factory=launcher(child, "good", processes))
    words = await reader.recognize(png())
    assert len(words) == 1
    assert (words[0].text, words[0].x, words[0].y, words[0].width, words[0].height) == ("654321", 12, 30, 72, 20)
    assert processes[0].returncode == 0
    assert "654321" not in repr(words) and "654321" not in repr(reader)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["hang", "partial", "after_result_hang"])
async def test_timeout_kills_and_reaps_even_partial_or_already_returned_result(child, mode):
    processes = []
    reader = api().LocalOcrProcess(timeout=.4, process_factory=launcher(child, mode, processes))
    with pytest.raises(TvObservationError, match="^tv_ocr_timeout$"):
        await reader.recognize(png())
    assert len(processes) == 1 and processes[0].returncode is not None
    with pytest.raises(TvObservationError, match="^tv_ocr_held$"):
        await reader.recognize(png())
    assert len(processes) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["oversized", "eof", "unknown_error", "bad_geometry", "nonfinite",
                                  "duplicate", "many", "extra", "wrong_version", "long_word",
                                  "bool_coord", "trailing", "bad_exit"])
async def test_invalid_child_output_is_sanitized_and_never_authorizes_readback(child, mode):
    processes = []
    reader = api().LocalOcrProcess(timeout=5, process_factory=launcher(child, mode, processes))
    with pytest.raises(TvObservationError) as error:
        await reader.recognize(png())
    assert str(error.value) == "tv_ocr_process_failed"
    assert "654321" not in repr(error.value)
    assert processes[0].returncode is not None


@pytest.mark.asyncio
async def test_only_allowlisted_child_error_code_survives(child):
    processes = []
    reader = api().LocalOcrProcess(timeout=5, process_factory=launcher(child, "known_error", processes))
    with pytest.raises(TvObservationError, match="^tv_ocr_dependency_missing$"):
        await reader.recognize(png())
    assert processes[0].returncode is not None


@pytest.mark.asyncio
async def test_killed_child_with_backpressured_stdout_cannot_deadlock_reap(child):
    processes = []
    async def spawn(*args, **kwargs):
        process = await launcher(child, "flood_before_read", processes)(*args, **kwargs)
        await asyncio.sleep(.25)  # allow the real pipe reader to pause first
        return process
    reader = api().LocalOcrProcess(timeout=.5, process_factory=spawn)
    task = asyncio.create_task(reader.recognize(png()))
    done, _ = await asyncio.wait({task}, timeout=2)
    try:
        assert task in done, "killed OCR child must be drained and reaped without a stuck wait"
        with pytest.raises(TvObservationError, match="^tv_ocr_(process_failed|timeout)$"):
            await task
        assert processes[0].returncode is not None
    finally:
        if not task.done():
            # Repair the external fake boundary after the RED assertion so a
            # known pipe deadlock cannot strand the test runner itself.
            while await processes[0].stdout.read(65536):
                pass
            try:
                await task
            except TvObservationError:
                pass


@pytest.mark.asyncio
async def test_cancellation_reaps_native_owner_before_returning(child):
    processes = []
    reader = api().LocalOcrProcess(timeout=5, process_factory=launcher(child, "hang", processes))
    task = asyncio.create_task(reader.recognize(png()))
    while not processes:
        await asyncio.sleep(.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert processes[0].returncode is not None
    with pytest.raises(TvObservationError, match="^tv_ocr_held$"):
        await reader.recognize(png())


@pytest.mark.asyncio
async def test_cancellation_while_launch_finishes_cannot_orphan_the_child(child):
    processes = []
    launched, release = asyncio.Event(), asyncio.Event()
    async def spawn(*args, **kwargs):
        process = await launcher(child, "hang", processes)(*args, **kwargs)
        launched.set()
        await release.wait()
        return process
    reader = api().LocalOcrProcess(timeout=5, process_factory=spawn)
    task = asyncio.create_task(reader.recognize(png()))
    await asyncio.wait_for(launched.wait(), 5)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done() and processes[0].returncode is None
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert processes[0].returncode is not None
    with pytest.raises(TvObservationError, match="^tv_ocr_held$"):
        await reader.recognize(png())


@pytest.mark.asyncio
async def test_cancellation_during_final_reap_holds_even_a_valid_completed_read(child):
    processes = []
    final_reap, release = asyncio.Event(), asyncio.Event()
    class Process:
        def __init__(self, process):
            self.process = process
            self.waits = 0
        def __getattr__(self, name):
            return getattr(self.process, name)
        async def wait(self):
            self.waits += 1
            if self.waits == 2:
                final_reap.set()
                await release.wait()
            return await self.process.wait()
    async def spawn(*args, **kwargs):
        return Process(await launcher(child, "good", processes)(*args, **kwargs))
    reader = api().LocalOcrProcess(timeout=5, process_factory=spawn)
    task = asyncio.create_task(reader.recognize(png()))
    await asyncio.wait_for(final_reap.wait(), 5)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()  # cleanup must survive repeated caller cancellation
    await asyncio.sleep(0)
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert processes[0].returncode == 0
    with pytest.raises(TvObservationError, match="^tv_ocr_held$"):
        await reader.recognize(png())
    assert len(processes) == 1


@pytest.mark.asyncio
async def test_concurrent_call_cannot_start_a_second_process(child):
    processes = []
    reader = api().LocalOcrProcess(timeout=5, process_factory=launcher(child, "hang", processes))
    task = asyncio.create_task(reader.recognize(png()))
    while not processes:
        await asyncio.sleep(.01)
    try:
        with pytest.raises(TvObservationError, match="^tv_ocr_busy$"):
            await reader.recognize(png())
        assert len(processes) == 1
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_invalid_png_is_rejected_before_process_launch():
    async def forbidden(*args, **kwargs):
        pytest.fail("invalid input must not reach subprocess")
    reader = api().LocalOcrProcess(process_factory=forbidden)
    with pytest.raises(TvObservationError, match="^tv_image_invalid$"):
        await reader.recognize(b"private invalid image")


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), True, 31, "5"])
def test_invalid_deadline_is_rejected(timeout):
    with pytest.raises(TvObservationError, match="^tv_ocr_config_invalid$"):
        api().LocalOcrProcess(timeout=timeout)


def test_nonexistent_dependency_directory_is_not_silently_ignored(tmp_path):
    with pytest.raises(TvObservationError, match="^tv_ocr_config_invalid$"):
        api().LocalOcrProcess(dependency_dir=tmp_path / "missing")


@pytest.mark.asyncio
async def test_real_entrypoint_rejects_bad_request_without_traceback_or_private_echo():
    module = api()
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-u", str(Path(module.__file__)),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    output, error = await asyncio.wait_for(process.communicate(struct.pack("!I", 7) + b"private"), 5)
    size = struct.unpack("!I", output[:4])[0]
    assert len(output) == 4 + size
    assert json.loads(output[4:]) == {"version": 1, "error": "tv_image_invalid"}
    assert process.returncode == 0 and error == b""


@pytest.mark.asyncio
async def test_optional_dependencies_cannot_shadow_the_pinned_worker_package(tmp_path):
    module = api()
    extras = tmp_path / "extras"
    (extras / "workers").mkdir(parents=True)
    (extras / "workers/__init__.py").write_text('raise RuntimeError("shadow-private")', encoding="utf-8")
    # Force an ordinary dependency-missing result independently of this host's
    # WinRT installation; do not call the native recognizer in this test.
    (extras / "winrt").mkdir()
    (extras / "winrt/__init__.py").write_text('raise ImportError("synthetic missing WinRT")', encoding="utf-8")
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-u", str(Path(module.__file__)), str(extras),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    image = png()
    output, error = await asyncio.wait_for(process.communicate(struct.pack("!I", len(image)) + image), 5)
    assert process.returncode == 0 and error == b""
    assert json.loads(output[4:]) == {"version": 1, "error": "tv_ocr_dependency_missing"}
