"""Private, finite local OCR process boundary; no device or provider input.

The native recognizer owns its bitmap until completion. A stuck recognizer is
therefore killed/reaped as a whole child, not cancelled in the order worker.
OS process creation/reaping is not a hard-real-time guarantee. No retry/cloud
fallback, raw stderr forwarding, frame files or OCR-text logging is permitted.
"""
import asyncio
import json
import math
import os
from pathlib import Path
import struct
import subprocess
import sys
import uuid

# `-I` deliberately ignores cwd/PYTHONPATH. The child loads this exact checkout,
# not another installed package named workers, and an explicit local extras dir.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    _extra = sys.argv[2:] if sys.argv[1:2] == ["--warm"] else sys.argv[1:]
    if len(_extra) == 1:
        sys.path.insert(1, _extra[0])

from workers.jio_tv_observer import TvObservationError, TvWord, _await_owned, _picture


_MAX_PNG = 6 * 1024 * 1024
_MAX_RESULT = 256 * 1024
_WARM_READY = b"TV-OCR-2"
_WARM_MAX_FRAMES = 256
# The scheduled worker is windowless on Windows, but the separately pinned
# OCR interpreter may be python.exe. Do not let either OCR path open a console.
_OCR_CREATION_FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)
_ERRORS = frozenset({"tv_image_invalid", "tv_image_unqualified", "tv_ocr_dependency_missing",
                     "tv_ocr_language_unavailable", "tv_ocr_unavailable"})


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def _decode(payload):
    """Reject malformed/partial/extra private data rather than reinterpret it."""
    value = json.loads(payload.decode("utf-8"), object_pairs_hook=_pairs)
    if not isinstance(value, dict) or type(value.get("version")) is not int or value["version"] != 1:
        raise ValueError
    if set(value) == {"version", "error"}:
        if value["error"] in _ERRORS:
            raise TvObservationError(value["error"])
        raise ValueError
    if set(value) != {"version", "words"} or not isinstance(value["words"], list) or len(value["words"]) > 1024:
        raise ValueError
    words = []
    for item in value["words"]:
        if (not isinstance(item, list) or len(item) != 5 or not isinstance(item[0], str)
                or not 1 <= len(item[0]) <= 2048
                or any(type(v) not in {int, float} or not math.isfinite(v) for v in item[1:])):
            raise ValueError
        text, x, y, width, height = item
        if x < 0 or y < 0 or width <= 0 or height <= 0 or x + width > 1280 or y + height > 720:
            raise ValueError
        words.append(TvWord(text, x, y, width, height))
    return words


class LocalOcrProcess:
    """One private child per request; a failed instance is held, never replayed.

    An optional absolute, existing `python_executable` is a trusted local OCR
    sidecar choice, not a customer-supplied command or automatic fallback. This
    lets a worker use separately installed native OCR wheels without replacing
    its own interpreter. The caller must qualify that interpreter/dependency
    pair; accepting a path does not establish compatibility or device readiness.
    `process_factory` is the subprocess boundary for offline tests, not a shell
    command supplied by customers. Only one request per instance can be in flight.
    A successful result needs complete bounded output AND a clean child exit.
    """

    def __init__(self, *, timeout=5.0, dependency_dir=None, python_executable=None,
                 process_factory=asyncio.create_subprocess_exec):
        if type(timeout) not in {int, float} or not math.isfinite(timeout) or not .05 <= timeout <= 30:
            raise TvObservationError("tv_ocr_config_invalid")
        try:
            interpreter = sys.executable
            if python_executable is not None:
                candidate = Path(python_executable)
                # Reject UNC/device paths before any filesystem probe. This
                # is a trusted local sidecar path, never a network command.
                if not candidate.is_absolute() or candidate.drive.startswith("\\\\"):
                    raise ValueError
                candidate = candidate.resolve(strict=True)
                if not candidate.is_file():
                    raise ValueError
                interpreter = str(candidate)
            dependency = Path(dependency_dir).resolve(strict=True) if dependency_dir is not None else None
            if dependency is not None and not dependency.is_dir():
                raise ValueError
        except Exception:  # invalid private runtime paths must not escape in errors
            raise TvObservationError("tv_ocr_config_invalid") from None
        if not callable(process_factory):
            raise TvObservationError("tv_ocr_config_invalid")
        self._timeout = float(timeout)
        self._dependency = dependency
        self._python_executable = interpreter
        self._spawn = process_factory
        self._busy = False
        self._held = False

    async def recognize(self, png: bytes) -> list[TvWord]:
        if self._held:
            raise TvObservationError("tv_ocr_held")
        if self._busy:
            raise TvObservationError("tv_ocr_busy")
        with _picture(png):
            pass  # validate bounds/layout before starting another process
        self._busy = True
        process = None
        launch = None
        try:
            args = [self._python_executable, "-I", "-u", str(Path(__file__).resolve())]
            if self._dependency is not None:
                args.append(str(self._dependency))
            # No bot/provider tokens, Python overrides or user environment are
            # required for Windows OCR. Retain only OS/runtime temp locations.
            environment = {key: value for key, value in os.environ.items()
                           if key.upper() in {"SYSTEMROOT", "WINDIR", "TEMP", "TMP"}}
            async with asyncio.timeout(self._timeout):
                launch = asyncio.create_task(self._spawn(
                    *args, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL, env=environment, limit=_MAX_RESULT + 4,
                    creationflags=_OCR_CREATION_FLAGS))
                # Preserve ownership if caller cancellation races process creation.
                process = await asyncio.shield(launch)
                process.stdin.write(struct.pack("!I", len(png)) + png)
                await process.stdin.drain()
                process.stdin.close()
                header = await process.stdout.readexactly(4)
                size = struct.unpack("!I", header)[0]
                if not 1 <= size <= _MAX_RESULT:
                    raise ValueError
                payload = await process.stdout.readexactly(size)
                if await process.stdout.read(1) != b"" or await process.wait() != 0:
                    raise ValueError
                return _decode(payload)
        except asyncio.CancelledError:
            self._held = True
            raise
        except TimeoutError:
            self._held = True
            raise TvObservationError("tv_ocr_timeout") from None
        except TvObservationError:
            self._held = True
            raise
        except Exception:
            self._held = True
            raise TvObservationError("tv_ocr_process_failed") from None
        finally:
            async def reap():
                owned = process
                if owned is None and launch is not None:
                    try:
                        owned = await launch
                    except Exception:
                        return
                if owned is not None:
                    if owned.returncode is None:
                        try:
                            owned.kill()
                        except ProcessLookupError:
                            pass
                    # wait() can remain pending on an exited process when a full
                    # stdout buffer has paused its transport. Discard bounded
                    # chunks after kill; never accumulate/log the private bytes.
                    if owned.stdout is not None:
                        while await owned.stdout.read(65536):
                            pass
                    await owned.wait()
                    if owned.stdin is not None:
                        owned.stdin.close()
            try:
                # Repeated caller cancellation must not abandon a native owner.
                await _await_owned(reap())
            except BaseException:
                self._held = True
                raise
            finally:
                self._busy = False


class WarmLocalOcrProcess(LocalOcrProcess):
    """Opt-in private stream. Open before capture; one bound response per frame.

    Only a single caller may use the stream. A timeout, cancelled or malformed
    exchange kills and reaps the child. No retry, fallback, or refreshed capture
    timestamps; the scene's independent end-to-end deadline still applies.
    """

    def __init__(self, *, startup_timeout=None, **kwargs):
        super().__init__(**kwargs)
        if startup_timeout is not None and (type(startup_timeout) not in {int,float}
                or not math.isfinite(startup_timeout) or not .05<=startup_timeout<=90):
            raise TvObservationError("tv_ocr_config_invalid")
        self._startup_timeout=self._timeout if startup_timeout is None else float(startup_timeout)
        self._process = self._launch = None
        self._exchange = self._cleanup = None
        self._entered = False
        self._frames = 0

    async def _close_child(self):
        exchange = self._exchange
        if exchange is not None:
            exchange.cancel()
            await asyncio.gather(exchange, return_exceptions=True)
        owned = self._process
        if owned is None and self._launch is not None:
            try:
                owned = await self._launch
            except Exception:
                return
        if owned is None:
            return
        if owned.stdin is not None:
            owned.stdin.close()
        if owned.returncode is None:
            try:
                owned.kill()
            except ProcessLookupError:
                pass
        if owned.stdout is not None:
            while await owned.stdout.read(65536):
                pass
        await owned.wait()
        self._process = self._launch = None

    async def _open_child(self, args, environment):
        self._launch = asyncio.create_task(self._spawn(
            *args, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, env=environment, limit=_MAX_RESULT + 20,
            creationflags=_OCR_CREATION_FLAGS))
        self._process = await asyncio.shield(self._launch)
        if await self._process.stdout.readexactly(len(_WARM_READY)) != _WARM_READY:
            raise ValueError

    async def _read_response(self, process, png):
        nonce = uuid.uuid4().bytes
        process.stdin.write(nonce + struct.pack("!I", len(png)) + png)
        await process.stdin.drain()
        if await process.stdout.readexactly(16) != nonce:
            raise ValueError
        size = struct.unpack("!I", await process.stdout.readexactly(4))[0]
        if not 1 <= size <= _MAX_RESULT:
            raise ValueError
        return _decode(await process.stdout.readexactly(size))

    async def __aenter__(self):
        if self._entered or self._held:
            raise TvObservationError("tv_ocr_held")
        self._entered = True
        self._busy = True
        try:
            args = [self._python_executable, "-I", "-u", str(Path(__file__).resolve()), "--warm"]
            if self._dependency is not None:
                args.append(str(self._dependency))
            environment = {key: value for key, value in os.environ.items()
                           if key.upper() in {"SYSTEMROOT", "WINDIR", "TEMP", "TMP"}}
            async with asyncio.timeout(self._startup_timeout):
                self._exchange = asyncio.create_task(self._open_child(args, environment))
                await self._exchange
                if self._held:
                    raise ValueError
            return self
        except asyncio.CancelledError:
            await self._hold()
            raise
        except TimeoutError:
            await self._hold()
            raise TvObservationError("tv_ocr_timeout") from None
        except Exception:
            await self._hold()
            raise TvObservationError("tv_ocr_process_failed") from None
        finally:
            self._exchange = None
            self._busy = False

    async def _hold(self):
        self._held = True
        if self._cleanup is None:
            self._cleanup = asyncio.create_task(self._close_child())
        await _await_owned(self._cleanup)

    async def __aexit__(self, *_):
        await self._hold()

    async def recognize(self, png: bytes) -> list[TvWord]:
        if self._held or self._frames >= _WARM_MAX_FRAMES:
            raise TvObservationError("tv_ocr_held")
        if self._busy:
            raise TvObservationError("tv_ocr_busy")
        process = self._process
        if process is None:
            raise TvObservationError("tv_ocr_not_started")
        with _picture(png):
            pass
        self._busy = True
        self._frames += 1
        try:
            async with asyncio.timeout(self._timeout):
                self._exchange = asyncio.create_task(self._read_response(process, png))
                result = await self._exchange
                if self._held or (process.returncode not in (None, 0)
                                  or (process.returncode == 0 and self._frames < _WARM_MAX_FRAMES)):
                    raise ValueError
                return result
        except asyncio.CancelledError:
            await self._hold()
            raise
        except TimeoutError:
            await self._hold()
            raise TvObservationError("tv_ocr_timeout") from None
        except TvObservationError:
            await self._hold()
            raise
        except Exception:
            await self._hold()
            raise TvObservationError("tv_ocr_process_failed") from None
        finally:
            self._exchange = None
            self._busy = False


def _payload(words):
    value = {"version": 1, "words": [[word.text, word.x, word.y, word.width, word.height] for word in words]}
    payload = json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    if len(payload) > _MAX_RESULT:
        raise ValueError
    _decode(payload)
    return payload


def _error_payload(error):
    code = getattr(error, "code", None)
    return json.dumps({"version": 1, "error": code if isinstance(code, str) and code in _ERRORS
                       else "tv_ocr_unavailable"}).encode("utf-8")


def _warm_child():
    from workers.jio_tv_observer import recognize_png

    source, sink = sys.stdin.buffer, sys.stdout.buffer
    # Do startup/import work before the parent's first screen capture.
    from io import BytesIO
    from PIL import Image
    import winrt.windows.media.ocr  # noqa: F401
    import winrt.windows.globalization  # noqa: F401
    import winrt.windows.graphics.imaging  # noqa: F401
    import winrt.windows.storage.streams  # noqa: F401
    import winrt.windows.foundation.collections  # noqa: F401
    with asyncio.Runner() as runner:
        with Image.new("RGB", (1280, 720)) as blank, BytesIO() as buffer:
            blank.save(buffer, format="PNG")
            runner.run(recognize_png(buffer.getvalue()))
        sink.write(_WARM_READY)
        sink.flush()
        for _ in range(_WARM_MAX_FRAMES):
            nonce = source.read(16)
            if not nonce:
                return
            header = source.read(4)
            if len(nonce) != 16 or len(header) != 4:
                return
            size = struct.unpack("!I", header)[0]
            if not 8 <= size <= _MAX_PNG:
                return
            data = source.read(size)
            if len(data) != size:
                return
            try:
                payload = _payload(runner.run(recognize_png(data)))
            except Exception as error:
                payload = _error_payload(error)
                sink.write(nonce + struct.pack("!I", len(payload)) + payload)
                sink.flush()
                return
            sink.write(nonce + struct.pack("!I", len(payload)) + payload)
            sink.flush()
            del data, payload


def _child():
    """One bounded binary request, one sanitized response, then process exit."""
    try:
        source = sys.stdin.buffer
        header = source.read(4)
        if len(header) != 4:
            raise TvObservationError("tv_image_invalid")
        size = struct.unpack("!I", header)[0]
        if not 8 <= size <= _MAX_PNG:
            raise TvObservationError("tv_image_invalid")
        data = source.read(size)
        if len(data) != size or source.read(1):
            raise TvObservationError("tv_image_invalid")
        with _picture(data):
            pass
        from workers.jio_tv_observer import recognize_png
        payload = _payload(asyncio.run(recognize_png(data)))
    except BaseException as error:
        payload = _error_payload(error)
    sys.stdout.buffer.write(struct.pack("!I", len(payload)) + payload)
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    if sys.argv[1:2] == ["--warm"]:
        _warm_child()
    else:
        _child()
