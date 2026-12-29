"""One synchronous owner for retained, finite async TV observation ports.

No observation resource is opened, reset or closed here. The outer caller owns
those resources and its fence, and must close this owner before releasing them.
Draining waits for owned work; it cannot impose a hard deadline on native I/O.
"""

import asyncio
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone

from workers.jio_tv_observer import _await_owned


class TvAsyncOwnerError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, eq=False)
class TvAsyncDrainReceipt:
    """Identity-only proof retained after this owner's successful close."""

    closed_at: datetime = field(repr=False)


@dataclass
class _Outcome:
    value: object = field(default=None, repr=False)
    error: BaseException | None = field(default=None, repr=False)


def _prefer_error(original, following):
    if original is None or (isinstance(original, Exception) and not isinstance(following, Exception)):
        return following
    return original


class TvAsyncOwner:
    """Retain one Runner on the creating thread; failed reads never retry.

    Preflight refusals do not invoke the port or disturb an active call. Once a
    port has started, any failure or detached task permanently holds this owner.
    """

    def __init__(self, *, finalize=None):
        if finalize is not None and not callable(finalize):
            raise TvAsyncOwnerError("tv_async_owner_config_invalid")
        self._finalize = finalize
        self._finalized = False
        self._finalize_confirmed = False
        self._thread = threading.current_thread()
        self._runner = asyncio.Runner()
        self._loop = self._runner.get_loop()
        self._closed = self._held = self._busy = False
        self._closing_drained = False
        self._drain_receipt: TvAsyncDrainReceipt | None = None

    @property
    def drain_receipt(self) -> TvAsyncDrainReceipt | None:
        return self._drain_receipt

    def owns_drain(self, receipt) -> bool:
        """Check retained proof without running or closing any async work."""
        return (type(receipt) is TvAsyncDrainReceipt
                and receipt is self._drain_receipt
                and self._closed is True and self._busy is False
                and threading.current_thread() is self._thread)

    def _preflight(self, *, closing=False):
        if threading.current_thread() is not self._thread:
            raise TvAsyncOwnerError("tv_async_owner_thread")
        if self._closed:
            if closing:
                return False
            raise TvAsyncOwnerError("tv_async_owner_closed")
        if self._busy:
            raise TvAsyncOwnerError("tv_async_owner_busy")
        if self._held and not closing:
            raise TvAsyncOwnerError("tv_async_owner_held")
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise TvAsyncOwnerError("tv_async_owner_loop")
        return True

    def __enter__(self):
        self._preflight()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    @staticmethod
    async def _port(function, args, kwargs):
        # Task stepping rethrows KeyboardInterrupt/SystemExit immediately.
        # Carry them as data until synchronous call() has completed its drain.
        try:
            return _Outcome(value=await function(*args, **kwargs))
        except BaseException as error:  # noqa: BLE001 - carry control exceptions until owned work drains
            return _Outcome(error=error)

    async def _invoke(self, function, args, kwargs):
        try:
            return await _await_owned(self._port(function, args, kwargs))
        except BaseException as error:  # noqa: BLE001 - cancellation must become a terminal owned outcome
            return _Outcome(error=error)

    async def _cancel_children(self):
        current = asyncio.current_task()
        while pending := asyncio.all_tasks(self._loop) - {current}:
            for task in pending:
                task.cancel()
            await _await_owned(asyncio.gather(*pending, return_exceptions=True))

    async def _finish(self, *, closing):
        await self._cancel_children()
        if closing and self._finalize is None:
            await self._loop.shutdown_asyncgens()
            await self._cancel_children()
        # Cancelling a raw to_thread task does not stop its native operation.
        # This path is terminal (held or closing), so joining its executor is
        # safe and prevents native work outliving the outer resource/fence.
        await self._loop.shutdown_default_executor()
        await self._cancel_children()
        if closing and self._finalize is not None and not self._finalized:
            # Retained source resources close AFTER original native work has
            # drained, on this same loop. Cleanup must not need a new default
            # executor. A failed finalizer never issues a successful receipt
            # and is never retried by a second close().
            self._finalized = True
            outcome = await self._port(self._finalize, (), {})
            pending = bool(asyncio.all_tasks(self._loop)-{asyncio.current_task()})
            await self._cancel_children()
            if outcome.error is not None:
                if not isinstance(outcome.error, Exception):
                    raise outcome.error
                raise TvAsyncOwnerError("tv_async_owner_finalize_failed")
            if pending or (outcome.value is not None and outcome.value is not True):
                raise TvAsyncOwnerError("tv_async_owner_finalize_failed")
            self._finalize_confirmed = True
        if closing and self._finalize is not None and not self._finalize_confirmed:
            raise TvAsyncOwnerError("tv_async_owner_finalize_failed")
        if closing and self._finalize is not None:
            await self._loop.shutdown_asyncgens()
            await self._cancel_children()

    def _drain(self, *, closing=False):
        task = self._loop.create_task(self._finish(closing=closing))
        interruption = None
        # Use the retained loop without creating another Runner main task.
        # A repeated synchronous interrupt cannot detach the one drain task.
        while not task.done():
            try:
                self._loop.run_until_complete(asyncio.shield(task))
            except BaseException as error:  # noqa: BLE001 - repeated interrupts cannot abandon this drain
                interruption = _prefer_error(interruption, error)
        try:
            task.result()
        except BaseException as error:  # noqa: BLE001 - propagate only after the drain task has ended
            interruption = _prefer_error(interruption, error)
        else:
            if closing:
                self._closing_drained = True
        return interruption

    @staticmethod
    def _raise(error, *, code="tv_async_owner_unavailable"):
        if isinstance(error, Exception):
            held = TvAsyncOwnerError(code)
            # The retained runner deliberately returns exceptions as data,
            # so Python's implicit exception context cannot preserve a scene
            # failure here. Carry ONLY its validated fixed-label diagnostic;
            # never attach the original exception, message or native payload.
            fields = BaseException.__dict__['__dict__'].__get__(error)
            if fields.get('tv_verify_diagnostic') is not None:
                from workers.jio_tv_verify import verify_failure
                diagnostic = verify_failure(error)
                if diagnostic.reason != 'unavailable':
                    held.tv_verify_diagnostic = diagnostic
            raise held from None
        raise error from None

    def call(self, async_callable, *args, **kwargs):
        self._preflight()
        self._busy = True
        try:
            try:
                outcome = self._runner.run(self._invoke(async_callable, args, kwargs))
            except BaseException as error:  # noqa: BLE001 - a synchronous interrupt still requires draining
                outcome = _Outcome(error=error)
            pending = bool(asyncio.all_tasks(self._loop))
            if outcome.error is not None or pending:
                self._held = True
                code = "tv_async_owner_unavailable"
                if outcome.error is None:
                    code = "tv_async_owner_pending"
                    outcome.error = TvAsyncOwnerError("tv_async_owner_pending")
                drained = self._drain()
                if drained is not None:
                    outcome.error = _prefer_error(outcome.error, drained)
                self._raise(outcome.error, code=code)
            return outcome.value
        finally:
            self._busy = False

    def close(self) -> TvAsyncDrainReceipt | None:
        if not self._preflight(closing=True):
            return self._drain_receipt
        self._busy = True
        self._closing_drained = False
        error = None
        try:
            error = self._drain(closing=True)
            self._runner.close()
            self._closed = True
            if self._closing_drained:
                self._drain_receipt = TvAsyncDrainReceipt(closed_at=datetime.now(timezone.utc))
        except BaseException as following:  # noqa: BLE001 - retain control exceptions through close cleanup
            error = _prefer_error(error, following)
        finally:
            self._busy = False
        if error is not None:
            self._held = True
            self._raise(error)
        return self._drain_receipt
