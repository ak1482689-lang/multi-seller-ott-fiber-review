"""A retained identity receipt proves closing drain, never a completed read."""

import asyncio
import threading
from dataclasses import FrozenInstanceError
from datetime import datetime, timezone
from importlib import import_module

import pytest


def api():
    return import_module("workers.jio_tv_async_owner")


class ControlInterrupt(BaseException):
    """A control exception safe to exercise inside pytest's own process."""


def test_close_retains_one_immutable_utc_receipt_and_repeated_close_returns_it():
    # Catches minting early, replacing proof on repeated close, mutable/value
    # proof, local/naive time, or exposing the receipt timestamp in repr.
    module = api()
    owner = module.TvAsyncOwner()
    before = datetime.now(timezone.utc)
    try:
        assert owner.drain_receipt is None
        assert owner.owns_drain(None) is False
        receipt = owner.close()
        after = datetime.now(timezone.utc)
        assert type(receipt) is module.TvAsyncDrainReceipt
        assert owner.drain_receipt is receipt
        assert owner.close() is receipt
        assert owner.owns_drain(receipt) is True
        assert receipt.closed_at.tzinfo is timezone.utc
        assert before <= receipt.closed_at <= after
        with pytest.raises(FrozenInstanceError):
            receipt.closed_at = before
        with pytest.raises(AttributeError):
            owner.drain_receipt = receipt
        copied_value = module.TvAsyncDrainReceipt(closed_at=receipt.closed_at)
        assert copied_value is not receipt and copied_value != receipt
        assert repr(receipt) == "TvAsyncDrainReceipt()"
    finally:
        owner.close()


@pytest.mark.parametrize("outcome", ["success", "error", "cancelled", "child"])
def test_a_finished_call_even_with_its_own_drain_does_not_mint_close_proof(outcome):
    # Catches treating read completion, error, cancellation, or child drain as
    # authority to release a caller's outer fence before closing the Runner.
    module = api()
    effects = []

    async def read():
        if outcome == "error":
            raise RuntimeError("private-port-payload")
        if outcome == "cancelled":
            raise asyncio.CancelledError
        if outcome == "child":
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
        return "read-result"

    owner = module.TvAsyncOwner()
    try:
        assert owner.drain_receipt is None
        if outcome == "success":
            assert owner.call(read) == "read-result"
        elif outcome == "cancelled":
            with pytest.raises(asyncio.CancelledError):
                owner.call(read)
        else:
            with pytest.raises(module.TvAsyncOwnerError):
                owner.call(read)
        assert owner.drain_receipt is None
        forged = module.TvAsyncDrainReceipt(closed_at=datetime.now(timezone.utc))
        assert owner.owns_drain(forged) is False
        assert effects == (["child-drained"] if outcome == "child" else [])
        receipt = owner.close()
        assert owner.owns_drain(receipt) is True
    finally:
        owner.close()


def test_close_waits_for_raw_finite_thread_work_before_minting_receipt():
    # Catches equating cancellation of to_thread's asyncio task with completion
    # of its native work, or publishing proof while that work remains live.
    module = api()
    owner = module.TvAsyncOwner()
    started, release, finished = (threading.Event() for _ in range(3))
    close_started, close_done = threading.Event(), threading.Event()
    observations = []

    def native():
        started.set()
        try:
            assert release.wait(3), "finite synthetic native release missing"
        finally:
            finished.set()

    async def start_native():
        asyncio.create_task(asyncio.to_thread(native))
        while not started.is_set():
            await asyncio.sleep(0)

    def release_after_independent_check():
        try:
            assert close_started.wait(3)
            observations.append((close_done.wait(0.05), owner.drain_receipt))
        finally:
            release.set()

    helper = threading.Thread(target=release_after_independent_check)
    try:
        assert owner.drain_receipt is None
        # call() intentionally rejects detached work. Seed a retained-loop
        # child directly to test close's distinct terminal drain boundary.
        owner._loop.run_until_complete(start_native())
        helper.start()
        close_started.set()
        receipt = owner.close()
        close_done.set()
        assert finished.is_set()
        assert observations == [(False, None)]
        assert owner.owns_drain(receipt) is True
    finally:
        release.set()
        if helper.ident is not None:
            helper.join(3)
            assert not helper.is_alive()
        owner.close()


def test_close_drains_async_child_finalization_before_returning_its_receipt():
    # Catches minting a close receipt after cancel() but before an async child's
    # cancellation cleanup finishes on the retained owner loop.
    module = api()
    owner = module.TvAsyncOwner()
    effects = []

    async def start_child():
        started = asyncio.Event()

        async def child():
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                effects.append(("child-drained", owner.drain_receipt))

        asyncio.create_task(child())
        await started.wait()

    try:
        assert owner.drain_receipt is None
        owner._loop.run_until_complete(start_child())
        receipt = owner.close()
        assert effects == [("child-drained", None)]
        assert owner.owns_drain(receipt) is True
    finally:
        owner.close()


@pytest.mark.parametrize("failure_type", [RuntimeError, asyncio.CancelledError, ControlInterrupt])
def test_failed_closing_finish_never_mints_proof_even_if_runner_closes(monkeypatch, failure_type):
    # Catches using the _closed flag alone or a finished/failed _finish Task as
    # drain proof; a successful task.result() is required for this close.
    module = api()
    owner = module.TvAsyncOwner()

    async def failed_finish(*, closing):
        assert closing is True
        raise failure_type("private-close-payload")

    try:
        assert owner.drain_receipt is None
        monkeypatch.setattr(owner, "_finish", failed_finish)
        expected = module.TvAsyncOwnerError if failure_type is RuntimeError else failure_type
        with pytest.raises(expected):
            owner.close()
        assert owner._loop.is_closed()
        assert owner.drain_receipt is None
        assert owner.close() is None
        forged = module.TvAsyncDrainReceipt(closed_at=datetime.now(timezone.utc))
        assert owner.owns_drain(forged) is False
    finally:
        if not owner._loop.is_closed():
            owner._runner.close()


@pytest.mark.parametrize("close_before_error", [False, True])
def test_runner_close_failure_never_mints_receipt(monkeypatch, close_before_error):
    # Catches accepting a successful closing drain (or a closed loop) without
    # the successful return of Runner.close itself.
    module = api()
    owner = module.TvAsyncOwner()
    real_close = owner._runner.close

    def failed_close():
        if close_before_error:
            real_close()
        raise RuntimeError("private-runner-payload")

    try:
        assert owner.drain_receipt is None
        monkeypatch.setattr(owner._runner, "close", failed_close)
        with pytest.raises(module.TvAsyncOwnerError, match="^tv_async_owner_unavailable$"):
            owner.close()
        assert owner.drain_receipt is None
        forged = module.TvAsyncDrainReceipt(closed_at=datetime.now(timezone.utc))
        assert owner.owns_drain(forged) is False
    finally:
        real_close()


def test_retried_close_does_not_reuse_drain_success_from_a_failed_runner_close(monkeypatch):
    # Catches stale successful-drain state from an earlier failed close being
    # reused after this close's own _finish task fails.
    module = api()
    owner = module.TvAsyncOwner()
    real_close = owner._runner.close

    def failed_close():
        raise RuntimeError("private-first-close-payload")

    async def failed_finish(*, closing):
        raise RuntimeError("private-second-drain-payload")

    try:
        assert owner.drain_receipt is None
        monkeypatch.setattr(owner._runner, "close", failed_close)
        with pytest.raises(module.TvAsyncOwnerError):
            owner.close()
        assert owner.drain_receipt is None
        monkeypatch.setattr(owner._runner, "close", real_close)
        monkeypatch.setattr(owner, "_finish", failed_finish)
        with pytest.raises(module.TvAsyncOwnerError):
            owner.close()
        assert owner._loop.is_closed()
        assert owner.drain_receipt is None
        assert owner.close() is None
    finally:
        real_close()


def test_synchronous_control_interrupt_is_rethrown_after_retaining_successful_close_proof(monkeypatch):
    # Catches discarding actual successful closing proof merely because a
    # synchronous control interrupt must be rethrown after the owned drain.
    module = api()
    owner = module.TvAsyncOwner()
    real_run = owner._loop.run_until_complete
    interruption = ControlInterrupt("private-control-payload")
    interrupted = False

    def interrupt_once(awaitable):
        nonlocal interrupted
        if not interrupted:
            interrupted = True
            raise interruption
        return real_run(awaitable)

    try:
        assert owner.drain_receipt is None
        monkeypatch.setattr(owner._loop, "run_until_complete", interrupt_once)
        with pytest.raises(ControlInterrupt) as caught:
            owner.close()
        assert caught.value is interruption
        assert owner._loop.is_closed()
        receipt = owner.drain_receipt
        assert type(receipt) is module.TvAsyncDrainReceipt
        assert owner.owns_drain(receipt) is True
        assert owner.close() is receipt
    finally:
        owner.close()


def test_synchronous_control_interrupt_cannot_create_proof_when_runner_close_fails(monkeypatch):
    # Catches minting on an interrupted-but-drained task before Runner.close
    # has also succeeded; the earlier control exception still wins afterward.
    module = api()
    owner = module.TvAsyncOwner()
    real_run, real_close = owner._loop.run_until_complete, owner._runner.close
    interruption = ControlInterrupt("private-control-payload")
    interrupted = False

    def interrupt_once(awaitable):
        nonlocal interrupted
        if not interrupted:
            interrupted = True
            raise interruption
        return real_run(awaitable)

    def failed_close():
        raise RuntimeError("private-runner-payload")

    try:
        assert owner.drain_receipt is None
        monkeypatch.setattr(owner._loop, "run_until_complete", interrupt_once)
        monkeypatch.setattr(owner._runner, "close", failed_close)
        with pytest.raises(ControlInterrupt) as caught:
            owner.close()
        assert caught.value is interruption
        assert owner.drain_receipt is None
    finally:
        real_close()


def test_owns_drain_refuses_none_forged_foreign_and_equal_looking_receipts_without_io(monkeypatch):
    # Catches equality-based proof, None-as-None ownership, or touching Runner/
    # event-loop I/O while checking the retained identity capability.
    module = api()
    owner, foreign = module.TvAsyncOwner(), module.TvAsyncOwner()
    try:
        assert owner.drain_receipt is None
        receipt, foreign_receipt = owner.close(), foreign.close()

        class EqualLooking(module.TvAsyncDrainReceipt):
            def __eq__(self, other):
                raise AssertionError("receipt equality must not be consulted")

        class Arbitrary:
            def __eq__(self, other):
                raise AssertionError("untrusted equality must not be consulted")

        def forbidden(*args, **kwargs):
            raise AssertionError("ownership check must perform no Runner/loop I/O")

        monkeypatch.setattr(owner._runner, "close", forbidden)
        monkeypatch.setattr(owner._runner, "run", forbidden)
        monkeypatch.setattr(owner._loop, "run_until_complete", forbidden)
        for invalid in (None, object(), Arbitrary(), foreign_receipt,
                        module.TvAsyncDrainReceipt(closed_at=receipt.closed_at),
                        EqualLooking(closed_at=receipt.closed_at)):
            assert owner.owns_drain(invalid) is False
        assert owner.owns_drain(receipt) is True
        assert foreign.owns_drain(receipt) is False
    finally:
        # Both real Runners have already closed before the no-I/O trap is set.
        if not owner._loop.is_closed():
            owner.close()
        if not foreign._loop.is_closed():
            foreign.close()


def test_owns_drain_requires_original_thread_and_nonbusy_closed_owner():
    # Catches transferring a genuine receipt's authority to a foreign thread,
    # treating a transient busy owner as released, or ignoring closed state.
    module = api()
    owner = module.TvAsyncOwner()
    checked = []
    try:
        assert owner.drain_receipt is None
        receipt = owner.close()
        foreign = threading.Thread(target=lambda: checked.append(owner.owns_drain(receipt)))
        foreign.start()
        foreign.join(3)
        assert not foreign.is_alive()
        assert checked == [False]
        assert owner.owns_drain(receipt) is True
        owner._busy = True
        assert owner.owns_drain(receipt) is False
        owner._busy = False
        owner._closed = False
        assert owner.owns_drain(receipt) is False
        owner._closed = True
        assert owner.owns_drain(receipt) is True
    finally:
        owner._busy = False
        if owner._loop.is_closed():
            owner._closed = True
        owner.close()
