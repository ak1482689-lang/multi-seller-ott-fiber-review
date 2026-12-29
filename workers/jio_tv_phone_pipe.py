"""Opt-in bounded pipe reader for Windows full-frame ADB observations.

The blocking pipe is drained on an owned thread, not the event-loop pipe.
Collectors still enforce their original byte/format limits. The caller owns
the original acquisition deadline and fixed native timeout; this is not a
retry, a readiness check, or an input executor.
"""
import asyncio
import subprocess
import threading

from workers.jio_tv_observer import _await_owned
from workers.jio_tv_phone_raw import TvPhoneRawError


class _OwnedPipe:
    def __init__(self):
        self.lock = threading.Lock()
        self.cancelled = False
        self.process = None

    def cancel(self):
        with self.lock:
            self.cancelled = True
            if self.process is not None and self.process.poll() is None:
                try:
                    self.process.kill()
                except ProcessLookupError:
                    pass


def _capture(command, collector, owned):
    process = None
    try:
        with owned.lock:
            if owned.cancelled:
                raise TvPhoneRawError("tv_phone_raw_command_failed")
        process = subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, bufsize=0,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        with owned.lock:
            owned.process = process
            if owned.cancelled and process.poll() is None:
                process.kill()
        while chunk := process.stdout.read(4096):
            collector.feed(chunk)
        if process.wait() != 0:
            raise TvPhoneRawError("tv_phone_raw_command_failed")
        return collector.finish()
    except TvPhoneRawError as error:
        raise TvPhoneRawError(error.code) from None
    except Exception:
        raise TvPhoneRawError("tv_phone_raw_command_failed") from None
    finally:
        if process is not None:
            # A cancelled coroutine cannot abandon this thread or its child.
            # Kill before draining so an output-limit rejection cannot leave
            # the writer blocked on a full pipe. No output is accumulated here.
            try:
                if process.poll() is None:
                    try:
                        process.kill()
                    except ProcessLookupError:
                        pass
                if process.stdout is not None:
                    while process.stdout.read(4096):
                        pass
                process.wait()
            except Exception:
                raise TvPhoneRawError("tv_phone_raw_command_failed") from None
            finally:
                if process.stdout is not None:
                    try:
                        process.stdout.close()
                    except Exception:
                        raise TvPhoneRawError("tv_phone_raw_command_failed") from None


async def collect_pipe_command(command, collector):
    """Exactly one fixed read command; finish/reap even on repeated cancel.

    This optional transport does not change the existing collector/worker
    default. In particular there is no automatic second capture after a failed
    observation. The original acquisition start must be retained by callers.
    """
    if (not isinstance(command, tuple) or not command
            or any(type(arg) is not str or not arg or "\0" in arg for arg in command)
            or any(not callable(getattr(collector, name, None)) for name in ("feed", "finish"))):
        raise TvPhoneRawError("tv_phone_raw_command_failed")
    owned = _OwnedPipe()
    operation = asyncio.create_task(asyncio.to_thread(_capture, command, collector, owned))
    try:
        return await asyncio.shield(operation)
    except asyncio.CancelledError:
        try:
            owned.cancel()
        except Exception:
            # Cleanup still owns and drains the operation; a native kill
            # exception must not replace cancellation or leak the command.
            pass
        finally:
            try:
                await _await_owned(operation)
            except (Exception, asyncio.CancelledError):
                pass
        raise asyncio.CancelledError() from None
    except TvPhoneRawError as error:
        raise TvPhoneRawError(error.code) from None
    except Exception:
        raise TvPhoneRawError("tv_phone_raw_command_failed") from None
