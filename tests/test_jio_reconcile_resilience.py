from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pymongo.errors import AutoReconnect

from handlers import jio_automation
from utils import jobs


@pytest.mark.asyncio
async def test_jio_reconcile_retries_transient_mongo_cancellation(monkeypatch):
    reconcile = AsyncMock(
        side_effect=[AutoReconnect("operation cancelled"), None]
    )
    sleep = AsyncMock()
    monkeypatch.setattr(
        jio_automation,
        "reconcile_jio_automation_jobs",
        reconcile,
    )
    monkeypatch.setattr(jobs.asyncio, "sleep", sleep)

    context = SimpleNamespace()
    await jobs.reconcile_jio_automation(context)

    assert reconcile.await_count == 2
    sleep.assert_awaited_once_with(jobs.JIO_RECONCILE_DB_RETRY_DELAYS[0])


@pytest.mark.asyncio
async def test_jio_reconcile_reports_persistent_mongo_outage(monkeypatch):
    reconcile = AsyncMock(side_effect=AutoReconnect("database unavailable"))
    sleep = AsyncMock()
    monkeypatch.setattr(
        jio_automation,
        "reconcile_jio_automation_jobs",
        reconcile,
    )
    monkeypatch.setattr(jobs.asyncio, "sleep", sleep)

    with pytest.raises(AutoReconnect, match="database unavailable"):
        await jobs.reconcile_jio_automation(SimpleNamespace())

    assert reconcile.await_count == len(jobs.JIO_RECONCILE_DB_RETRY_DELAYS) + 1
    assert sleep.await_count == len(jobs.JIO_RECONCILE_DB_RETRY_DELAYS)


@pytest.mark.asyncio
async def test_jio_reconcile_does_not_hide_programming_errors(monkeypatch):
    reconcile = AsyncMock(side_effect=RuntimeError("bad state"))
    sleep = AsyncMock()
    monkeypatch.setattr(
        jio_automation,
        "reconcile_jio_automation_jobs",
        reconcile,
    )
    monkeypatch.setattr(jobs.asyncio, "sleep", sleep)

    with pytest.raises(RuntimeError, match="bad state"):
        await jobs.reconcile_jio_automation(SimpleNamespace())

    reconcile.assert_awaited_once()
    sleep.assert_not_awaited()
