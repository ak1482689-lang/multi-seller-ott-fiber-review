"""Exercise real scheduler logging without a device, database or Telegram call."""
import logging
from datetime import datetime, timedelta, timezone

import pytest
from apscheduler.executors.base import run_coroutine_job
from apscheduler.schedulers.asyncio import AsyncIOScheduler

LOGGER = "apscheduler.executors.default"


async def run_job(name, callback, *, late=False):
    import main  # noqa: F401 -- apply the entrypoint's real logging policy

    scheduler = AsyncIOScheduler()
    job = scheduler.add_job(callback, "interval", seconds=5, name=name,
                            misfire_grace_time=1)
    when = datetime.now(timezone.utc) - timedelta(seconds=60 if late else 0)
    await run_coroutine_job(job, "synthetic", [when], LOGGER)


async def succeeds():
    return None


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["jio_automation_reconcile", "jio_owner_login_reconcile"])
async def test_successful_jio_reconcile_has_no_routine_scheduler_chatter(caplog, name):
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await run_job(name, succeeds)

    assert not [r for r in caplog.records if r.name == LOGGER]


@pytest.mark.asyncio
async def test_other_job_success_messages_remain_visible(caplog):
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await run_job("synthetic_payment_check", succeeds)

    messages = [r.getMessage() for r in caplog.records if r.name == LOGGER]
    assert any("Running job" in message for message in messages)
    assert any("executed successfully" in message for message in messages)


@pytest.mark.asyncio
async def test_jio_job_failure_remains_visible_with_exception(caplog):
    async def fails():
        raise RuntimeError("synthetic reconciliation failure")

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await run_job("jio_automation_reconcile", fails)

    errors = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert errors[0].exc_info[0] is RuntimeError
    assert "raised an exception" in errors[0].getMessage()


@pytest.mark.asyncio
async def test_missed_jio_run_warning_remains_visible(caplog):
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await run_job("jio_owner_login_reconcile", succeeds, late=True)

    warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "was missed" in warnings[0].getMessage()
