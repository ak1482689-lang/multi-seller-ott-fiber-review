"""A synchronous caller retains one owned async loop; all I/O is synthetic."""

import asyncio
import subprocess
import sys
import threading
from importlib import import_module

import pytest


def api():
    return import_module("workers.jio_tv_async_owner")


class NativeFence:
    """Finite native work with an independent early-return detector."""

    def __init__(self):
        self.started = threading.Event()
        self.release = threading.Event()
        self.trigger = threading.Event()
        self.call_done = threading.Event()
        self.finished = threading.Event()
        self.returned_early = None
        self.helper = threading.Thread(target=self._release_after_check)

    def native(self):
        self.started.set()
        try:
            assert self.release.wait(3), "finite synthetic release was not delivered"
            return "native-result"
        finally:
            self.finished.set()

    def _release_after_check(self):
        if self.trigger.wait(3):
            self.returned_early = self.call_done.wait(0.05)
        self.release.set()

    def finish(self):
        self.call_done.set()
        self.release.set()
        self.helper.join(3)
        assert not self.helper.is_alive()


def test_repeated_reads_keep_one_loop_and_return_original_results_without_resetting_source():
    # Catches per-call asyncio.run loops, copied/retimestamped return values,
    # argument loss, or executing the async port on a background owner thread.
    module = api()
    loops, returned, sequence = [], [], []
    owner_thread = threading.get_ident()

    async def read(label, *, captured_at):
        assert threading.get_ident() == owner_thread
        loops.append(asyncio.get_running_loop())
        sequence.append(len(sequence) + 1)
        frame = {"session": "retained-source", "sequence": sequence[-1], "label": label, "captured_at": captured_at}
        returned.append(frame)
        await asyncio.to_thread(lambda: None)
        return frame

    with module.TvAsyncOwner() as owner:
        first = owner.call(read, "first", captured_at=101.25)
        second = owner.call(read, "second", captured_at=102.5)
        assert first is returned[0] and second is returned[1]
        assert first == {"session": "retained-source", "sequence": 1, "label": "first", "captured_at": 101.25}
        assert second == {"session": "retained-source", "sequence": 2, "label": "second", "captured_at": 102.5}
        assert loops[0] is loops[1] and not loops[0].is_closed()
    assert loops[0].is_closed()


@pytest.mark.parametrize("where", ["factory", "await", "owner-error"])
def test_private_failure_is_sanitized_and_holds_owner_without_reinvoking_port(where):
    # Catches a leaked factory/async exception or retrying a failed source.
    module = api()
    effects = []

    async def failed():
        effects.append("await")
        raise RuntimeError("private-source-frame-proof")

    def factory():
        effects.append("factory")
        if where == "factory":
            raise ValueError("private-source-frame-proof")
        if where == "owner-error":
            raise module.TvAsyncOwnerError("private-source-frame-proof")
        return failed()

    with module.TvAsyncOwner() as owner:
        with pytest.raises(module.TvAsyncOwnerError) as caught:
            owner.call(factory)
        assert caught.value.code == "tv_async_owner_unavailable"
        assert "private" not in str(caught.value)
        original = list(effects)
        with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_held$"):
            owner.call(factory)
        assert effects == original == (["factory", "await"] if where == "await" else ["factory"])


def test_cancellation_drains_owned_native_work_before_propagating_and_holding():
    # Catches returning cancellation before an owned native read has finished.
    module = api()
    from workers.jio_tv_observer import _await_owned
    fence = NativeFence()

    async def read():
        native = asyncio.create_task(_await_owned(asyncio.to_thread(fence.native)))
        while not fence.started.is_set():
            await asyncio.sleep(0)
        fence.trigger.set()
        current = asyncio.current_task()
        current.cancel("synthetic-cancel")
        asyncio.get_running_loop().call_soon(current.cancel, "repeated-cancel")
        await _await_owned(native)

    with module.TvAsyncOwner() as owner:
        fence.helper.start()
        try:
            with pytest.raises(asyncio.CancelledError):
                owner.call(read)
            fence.call_done.set()
            assert fence.finished.is_set()
            assert fence.returned_early is False
            with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_held$"):
                owner.call(read)
        finally:
            fence.finish()


def test_pending_async_child_is_cancelled_and_drained_before_rejecting_success():
    # Catches silently detaching a child when the port reports success.
    module = api()
    effects = []

    async def read():
        started = asyncio.Event()

        async def child():
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                effects.append("child-drained")

        asyncio.create_task(child())
        await started.wait()
        return "must-not-be-success"

    with module.TvAsyncOwner() as owner:
        with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_pending$"):
            owner.call(read)
        assert effects == ["child-drained"]
        with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_held$"):
            owner.call(read)
        assert effects == ["child-drained"]


def test_pending_raw_thread_child_cannot_outlive_failed_call_or_outer_fence():
    # Catches cancelling to_thread's task but releasing while its thread runs.
    module = api()
    fence = NativeFence()

    async def read():
        asyncio.create_task(asyncio.to_thread(fence.native))
        while not fence.started.is_set():
            await asyncio.sleep(0)
        fence.trigger.set()
        return "detached-native-result"

    with module.TvAsyncOwner() as owner:
        fence.helper.start()
        try:
            with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_pending$"):
                owner.call(read)
            fence.call_done.set()
            assert fence.finished.is_set()
            assert fence.returned_early is False
        finally:
            fence.finish()


def test_foreign_thread_refuses_call_and_close_before_constructing_coroutine():
    # Catches migrating the retained loop or closing it from a foreign thread.
    module = api()
    effects, errors = [], []

    async def read():
        return "same-owner"

    def factory():
        effects.append("factory")
        return read()

    with module.TvAsyncOwner() as owner:
        def foreign():
            for operation in (lambda: owner.call(factory), owner.close):
                try:
                    operation()
                except module.TvAsyncOwnerError as error:
                    errors.append(error.code)

        thread = threading.Thread(target=foreign)
        thread.start()
        thread.join(3)
        assert not thread.is_alive()
        assert errors == ["tv_async_owner_thread", "tv_async_owner_thread"]
        assert effects == []
        assert owner.call(factory) == "same-owner"
        assert effects == ["factory"]


def test_running_foreign_loop_refuses_factory_and_close_without_harming_that_loop():
    # Catches constructing an unawaited coroutine before Runner's loop check,
    # or attempting to run/close the owner's loop inside an unrelated loop.
    module = api()
    effects = []

    async def read():
        return "allowed-later"

    def factory():
        effects.append("factory")
        return read()

    with module.TvAsyncOwner() as owner:
        async def foreign():
            loop = asyncio.get_running_loop()
            for operation in (lambda: owner.call(factory), owner.close):
                with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_loop$"):
                    operation()
            assert asyncio.get_running_loop() is loop and not loop.is_closed()
            assert effects == []

        asyncio.run(foreign())
        assert owner.call(factory) == "allowed-later"


def test_overlapping_call_and_close_are_refused_before_nested_factory_runs():
    # Catches reentrancy or closing the Runner while its port still owns work.
    module = api()
    effects = []

    async def nested():
        effects.append("nested")

    def factory():
        effects.append("factory")
        return nested()

    with module.TvAsyncOwner() as owner:
        async def read():
            for operation in (lambda: owner.call(factory), owner.close):
                with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_busy$"):
                    operation()
            await asyncio.sleep(0)
            return "outer-finished"

        assert owner.call(read) == "outer-finished"
        assert effects == []


def test_close_is_idempotent_and_closed_call_never_constructs_another_coroutine():
    # Catches reopening/resetting the loop after close or invoking a dead port.
    module = api()
    effects = []

    async def read():
        return asyncio.get_running_loop()

    def factory():
        effects.append("factory")
        return read()

    owner = module.TvAsyncOwner()
    loop = owner.call(factory)
    owner.close()
    owner.close()
    assert loop.is_closed()
    with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_closed$"):
        owner.call(factory)
    assert effects == ["factory"]


def test_keyboard_interrupt_is_preserved_only_after_child_drain_in_isolated_process():
    # A regression must not inject KeyboardInterrupt into pytest's own loop.
    api()
    program = """
import asyncio
from workers.jio_tv_async_owner import TvAsyncOwner, TvAsyncOwnerError
events = []
async def read():
    started = asyncio.Event()
    async def child():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            events.append('child-drained')
    asyncio.create_task(child())
    await started.wait()
    raise KeyboardInterrupt('synthetic-control')
with TvAsyncOwner() as owner:
    try:
        owner.call(read)
    except KeyboardInterrupt:
        events.append('interrupt')
    else:
        raise AssertionError('interrupt swallowed')
    assert events == ['child-drained', 'interrupt'], events
    try:
        owner.call(read)
    except TvAsyncOwnerError as error:
        assert error.code == 'tv_async_owner_held'
    else:
        raise AssertionError('owner retried after interrupt')
print('owned-interrupt-drained')
"""
    completed = subprocess.run([sys.executable, "-c", program], capture_output=True, text=True, timeout=8, check=False)
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "owned-interrupt-drained"
