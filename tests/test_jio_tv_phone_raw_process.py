"""Raw-read subprocess ownership using local Python children, never ADB."""
import asyncio
import subprocess
import sys
from importlib import import_module

import pytest

COMMAND = ("synthetic-adb-never-executed", "synthetic-private-serial")


def api():
    return import_module("workers.jio_tv_phone_raw")


def _child_executable():
    # These children use only builtins/stdlib. Windows venv's redirector keeps
    # duplicated stdout writers open, defeating the EOF-before-exit fixture.
    if sys.platform == "win32":
        return getattr(sys, "_base_executable", None) or sys.executable
    return sys.executable


def test_windows_child_interpreter_avoids_redirector_but_keeps_safe_fallback(monkeypatch):
    # The builtin-only child must own its stdout handle directly, not through
    # a Windows venv redirector that retains another writer until child exit.
    with monkeypatch.context() as patcher:
        patcher.setattr(sys, "platform", "win32")
        patcher.setattr(sys, "executable", "synthetic-venv-python.exe")
        patcher.setattr(sys, "_base_executable", "synthetic-base-python.exe", raising=False)
        assert _child_executable() == "synthetic-base-python.exe"
        patcher.setattr(sys, "_base_executable", None)
        assert _child_executable() == "synthetic-venv-python.exe"
        patcher.delattr(sys, "_base_executable")
        assert _child_executable() == "synthetic-venv-python.exe"
        patcher.setattr(sys, "platform", "linux")
        patcher.setattr(sys, "_base_executable", "unrelated-base-python", raising=False)
        assert _child_executable() == "synthetic-venv-python.exe"


class Pipe:
    def __init__(self, stream, harness):
        self.stream, self.harness = stream, harness

    async def read(self, size=-1):
        self.harness.read_sizes.append(size)
        assert type(size) is int and 0 < size <= 4096, "raw read/discard must request bounded chunks"
        if self.harness.read_error:
            self.harness.read_error = False
            raise OSError("synthetic-private-read-error")
        value = await self.stream.read(size)
        if value:
            self.harness.output.set()
        return value


class Process:
    def __init__(self, native, harness):
        self.native, self.harness = native, harness
        self.stdout = Pipe(native.stdout, harness)
        self.stdin, self.stderr = native.stdin, native.stderr

    @property
    def returncode(self):
        return self.native.returncode

    def kill(self):
        self.harness.killed.set()
        self.native.kill()

    async def wait(self):
        self.harness.waiting.set()
        await self.harness.release_wait.wait()
        return await self.native.wait()


class Children:
    """Intercept only spawn; retain real pipes, exit, cancellation and reaping."""
    def __init__(self, monkeypatch, script, *, delayed_spawn=False, delayed_wait=False, read_error=False):
        module = api()
        native_spawn = asyncio.create_subprocess_exec
        self.processes, self.options, self.read_sizes = [], [], []
        self.spawned, self.output = asyncio.Event(), asyncio.Event()
        self.killed, self.waiting = asyncio.Event(), asyncio.Event()
        self.release_spawn, self.release_wait = asyncio.Event(), asyncio.Event()
        self.read_error = read_error
        if not delayed_spawn:
            self.release_spawn.set()
        if not delayed_wait:
            self.release_wait.set()

        async def spawn(*command, **options):
            assert command == COMMAND  # no real adb executable or arbitrary target
            self.options.append(options)
            native = await native_spawn(_child_executable(), "-I", "-u", "-c", script, **options)
            process = Process(native, self)
            self.processes.append(process)
            self.spawned.set()
            await self.release_spawn.wait()
            return process

        monkeypatch.setattr(module.asyncio, "create_subprocess_exec", spawn)

    async def cleanup(self, task=None):
        self.release_spawn.set()
        self.release_wait.set()
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for process in self.processes:
            if process.native.returncode is None:
                process.native.kill()
            if process.native.stdout is not None:
                while await process.native.stdout.read(4096):
                    pass
            await process.native.wait()


def output_script(size, *, code=0, wait=False, close_stdout=False):
    # Child's stdin is DEVNULL, so reading EOF cannot await user input.
    return ("import os,sys,threading\n"
            "assert sys.stdin.buffer.read() == b''\n"
            "sys.stderr.write('synthetic-private-stderr')\n"
            f"sys.stdout.buffer.write(b'x' * {size})\n"
            "sys.stdout.buffer.flush()\n"
            + ("os.close(1)\n" if close_stdout else "")
            + ("threading.Event().wait(10)\n" if wait else "")
            + f"raise SystemExit({code})\n")


@pytest.mark.asyncio
@pytest.mark.parametrize("size,maximum", [(0, 16), (13, 16), (4096, 4096), (65536, 65536)])
async def test_clean_eof_and_zero_exit_return_only_bounded_original_bytes(monkeypatch, size, maximum):
    # Catches lossy/truncated reads, treating StreamReader.limit as the retained
    # byte cap, or returning before EOF and successful process exit.
    children = Children(monkeypatch, output_script(size))
    try:
        result = await api()._read_command(COMMAND, max_bytes=maximum)
        assert result == b"x" * size and type(result) is bytes
        assert len(children.processes) == 1 and children.processes[0].returncode == 0
        options = children.options[0]
        assert options["stdin"] == options["stderr"] == asyncio.subprocess.DEVNULL
        assert options["stdout"] == asyncio.subprocess.PIPE and options["limit"] == 4096
        assert options["creationflags"] == getattr(subprocess, "CREATE_NO_WINDOW", 0)
        assert children.processes[0].stdin is None and children.processes[0].stderr is None
        assert children.read_sizes and all(0 < size <= 4096 for size in children.read_sizes)
    finally:
        await children.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("maximum", [16, 4096, 65536])
async def test_one_byte_over_limit_is_killed_and_reaped_without_partial_success(monkeypatch, maximum):
    # Catches accepting/truncating an overlong native response or using an
    # unbounded read/communicate while draining a killed child.
    children = Children(monkeypatch, output_script(maximum + 1, wait=True))
    try:
        with pytest.raises(api().TvPhoneRawError) as caught:
            await api()._read_command(COMMAND, max_bytes=maximum)
        assert caught.value.code == "tv_phone_raw_output_limit"
        assert "synthetic-private" not in str(caught.value) and caught.value.__cause__ is None
        assert children.killed.is_set() and children.processes[0].returncode is not None
        assert children.read_sizes and max(children.read_sizes) <= 4096
    finally:
        await children.cleanup()


@pytest.mark.asyncio
async def test_nonzero_exit_never_returns_output_or_private_stderr(monkeypatch, capsys):
    children = Children(monkeypatch, output_script(13, code=7))
    try:
        with pytest.raises(api().TvPhoneRawError) as caught:
            await api()._read_command(COMMAND, max_bytes=16)
        assert caught.value.code == "tv_phone_raw_command_failed"
        assert "synthetic-private" not in str(caught.value) and caught.value.__cause__ is None
        assert children.processes[0].returncode == 7
        captured = capsys.readouterr()
        assert "synthetic-private" not in captured.out + captured.err
    finally:
        await children.cleanup()


@pytest.mark.asyncio
async def test_eof_without_exit_still_times_out_and_reaps_before_return(monkeypatch):
    # Closing stdout is not confirmation that the native command has ended.
    children = Children(monkeypatch, output_script(13, wait=True, close_stdout=True))
    task = asyncio.create_task(api()._read_command(COMMAND, max_bytes=16))
    try:
        async with asyncio.timeout(3):
            await children.waiting.wait()
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(.05):
                await task
        assert children.killed.is_set() and children.processes[0].returncode is not None
    finally:
        await children.cleanup(task)


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["spawn", "read"])
async def test_cancellation_owns_spawn_and_read_until_child_is_reaped(monkeypatch, where):
    # Catches losing a child when cancellation races process creation or while
    # waiting for further stdout, and leaking a private cancellation payload.
    children = Children(monkeypatch, output_script(13, wait=True), delayed_spawn=where == "spawn")
    task = asyncio.create_task(api()._read_command(COMMAND, max_bytes=16))
    try:
        async with asyncio.timeout(3):
            await (children.spawned.wait() if where == "spawn" else children.output.wait())
        task.cancel("synthetic-private-cancel")
        await asyncio.sleep(0)
        if where == "spawn":
            assert not task.done()  # the tracked spawn still owns the child
            children.release_spawn.set()
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert str(caught.value) == ""
        assert children.killed.is_set() and children.processes[0].returncode is not None
    finally:
        await children.cleanup(task)


@pytest.mark.asyncio
async def test_repeated_cancel_cannot_release_ownership_during_reap(monkeypatch):
    # Catches an unshielded cleanup wait that returns repeated cancellation
    # before the one owned child has been fully waited/reaped.
    children = Children(monkeypatch, output_script(13, wait=True), delayed_wait=True)
    task = asyncio.create_task(api()._read_command(COMMAND, max_bytes=16))
    try:
        async with asyncio.timeout(3):
            await children.output.wait()
        task.cancel("synthetic-private-first-cancel")
        async with asyncio.timeout(3):
            await children.waiting.wait()
        assert children.killed.is_set() and not task.done()
        task.cancel("synthetic-private-second-cancel")
        await asyncio.sleep(0)
        assert not task.done()
        children.release_wait.set()
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert str(caught.value) == "" and children.processes[0].returncode is not None
    finally:
        await children.cleanup(task)


@pytest.mark.asyncio
async def test_native_read_error_is_sanitized_and_reaps_actual_child(monkeypatch):
    children = Children(monkeypatch, output_script(13, wait=True), read_error=True)
    try:
        with pytest.raises(api().TvPhoneRawError) as caught:
            await api()._read_command(COMMAND, max_bytes=16)
        assert caught.value.code == "tv_phone_raw_command_failed"
        assert "synthetic-private" not in str(caught.value) and caught.value.__cause__ is None
        assert children.killed.is_set() and children.processes[0].returncode is not None
    finally:
        await children.cleanup()
