"""Private raw ADB read values and finite child ownership, not readiness facts.

No decoder here can affirm unlocked/IME visibility. Retained output is bounded;
StreamReader backpressure is not an exact OS/RSS cap. OS spawn/reaping is not a
hard-real-time operation. A host kill never resets the persistent ADB server or
proves remote-shell completion; callers use fixed, timed, read-only commands.
"""

import asyncio
import subprocess
from dataclasses import dataclass, field

from workers.jio_tv_observer import _await_owned


class TvPhoneRawError(RuntimeError):
    def __init__(self, code):
        if type(code) is not str or code not in {
            "tv_phone_raw_busy", "tv_phone_raw_held", "tv_phone_raw_unavailable",
            "tv_phone_raw_command_failed", "tv_phone_raw_output_limit",
            "tv_phone_ime_fields_missing", "tv_phone_ime_fields_invalid", "tv_phone_ime_fields_ambiguous",
        }:
            code = "tv_phone_raw_command_failed"
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class TvPhoneRawRead:
    name: str
    started_at: float
    captured_at: float
    raw: bytes = field(repr=False)


@dataclass(frozen=True, slots=True)
class TvPhoneRawCapture:
    source_session: str = field(repr=False)
    context: str = field(repr=False)
    device_id: str = field(repr=False)
    phone_serial: str = field(repr=False)
    boot_id: str = field(repr=False)
    sequence: int
    started_at: float
    captured_at: float
    reads: tuple[TvPhoneRawRead, ...] = field(repr=False)


class _BoundedRawBytes:
    def __init__(self, maximum):
        if type(maximum) is not int or not 1 <= maximum <= 65536:
            raise TvPhoneRawError("tv_phone_raw_command_failed")
        self.maximum, self.data = maximum, bytearray()

    def feed(self, chunk):
        if len(self.data) + len(chunk) > self.maximum:
            raise TvPhoneRawError("tv_phone_raw_output_limit")
        self.data.extend(chunk)

    def finish(self):
        return bytes(self.data)


async def _read_command(command, *, max_bytes):
    """Original <=64KiB raw-byte API; no representation or bound change."""
    return await _collect_command(command, _BoundedRawBytes(max_bytes))


async def _collect_command(command, collector):
    """One bounded byte response, complete EOF/exit, and owned cleanup on failure.

    This private boundary is called only with fixed read argv by AdbDevice. The
    aggregate deadline belongs to that caller, not a fresh timeout per command.
    There is one pipe reader; cleanup starts only after its read has unwound.
    """
    process = launch = None
    try:
        if not callable(getattr(collector, "feed", None)) or not callable(getattr(collector, "finish", None)):
            raise ValueError
        launch = asyncio.create_task(asyncio.create_subprocess_exec(
            *command, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, limit=4096,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        ))
        process = await asyncio.shield(launch)
        while chunk := await process.stdout.read(4096):
            collector.feed(chunk)
        if await process.wait() != 0:
            raise TvPhoneRawError("tv_phone_raw_command_failed")
        return collector.finish()
    except asyncio.CancelledError:
        raise asyncio.CancelledError() from None
    except TvPhoneRawError as error:
        raise TvPhoneRawError(error.code) from None
    except Exception:  # noqa: BLE001 -- raw native/adapter errors never cross the privacy boundary.
        raise TvPhoneRawError("tv_phone_raw_command_failed") from None
    finally:
        async def reap():
            owned = process
            if owned is None and launch is not None:
                try:
                    owned = await launch
                except Exception:  # noqa: BLE001 -- failed spawn has no child; original error is sanitized above.
                    return
            if owned is not None:
                if owned.returncode is None:
                    try:
                        owned.kill()
                    except ProcessLookupError:
                        pass
                # Drain after kill before wait: paused stdout can otherwise keep
                # Process.wait pending. Discard bounded chunks, never accumulate.
                if owned.stdout is not None:
                    while await owned.stdout.read(4096):
                        pass
                await owned.wait()
        try:
            await _await_owned(reap())
        except asyncio.CancelledError:
            raise asyncio.CancelledError() from None
        except Exception:  # noqa: BLE001 -- cleanup failure cannot expose native private text.
            raise TvPhoneRawError("tv_phone_raw_command_failed") from None
