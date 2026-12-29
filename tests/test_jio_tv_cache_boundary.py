"""Shared legacy cache invalidation before actual synthetic TV operations."""
import xml.etree.ElementTree as ET
from datetime import timedelta
from importlib import import_module

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_cleanup_caller import caller, runtime_for
from tests.test_jio_tv_idle_cleanup import env as _cleanup_env
from tests.test_jio_tv_input_journal import NOW, db  # noqa: F401
from tests.test_jio_tv_request_flow import env as _request_env
from tests.test_jio_tv_request_flow import make as request_make
from tests.test_jio_tv_runtime import (
    clock_worker,
    forbidden,
    make_runtime,
    worker,
    worker_api,
)

cleanup_env, request_env = _cleanup_env, _request_env


def setup_operation(request, monkeypatch, phase, factory=None):
    env = request.getfixturevalue("request_env" if phase == "request" else "cleanup_env")
    database, source, *_ = env
    runtime = make_runtime(env) if phase == "request" else runtime_for(env)
    factory = factory or (lambda *args: runtime)
    if phase == "request":
        value = worker(database, factory, global_mode="web")
        clock_worker(monkeypatch, request_make(env)._ports)
        operation = lambda: value.process_job(database.jobs.find_one())
    else:
        value = caller(env, monkeypatch, factory, mode="adb")
        operation = value._prepare_tv_idle_cleanup_if_idle
    return database, source, runtime, value, operation


def seed_legacy_cache(database, value):
    value.tv_checkpoints = database.tv_checkpoints
    value.tv_checkpoints.insert_one({"_id": "device-A", "state": "applications_list_top",
                                     "position_schema": 2, "persistent_ready": True,
                                     "phone_boot_id": "synthetic-previous-boot",
                                     "ready_until": NOW + timedelta(days=1)})
    value.config.app_list_ready_ttl_seconds = 0
    value.device.boot_id = lambda: "synthetic-previous-boot"
    value._app_list_ready_until_monotonic = float("inf")
    value._durable_app_list_loaded = False
    value._myjio_mobile_entry_ready = True
    root = ET.Element("hierarchy")
    value._prepared_mobile_entry_root = root
    value._recent_myjio_root = (100.0, root)


def memory(value):
    return (value._app_list_ready_until_monotonic, value._durable_app_list_loaded,
            value._myjio_mobile_entry_ready, value._prepared_mobile_entry_root, value._recent_myjio_root)


@pytest.mark.parametrize("phase", ["request", "cleanup"])
def test_actual_tv_input_cannot_reuse_legacy_apps_or_phone_editor_cache(request, monkeypatch, phase):
    # Catches moving the shared TV or blanking a TV editor while a later legacy
    # Phone job could still consume the old Apps/Phone warm-state assumptions.
    env = request.getfixturevalue("request_env" if phase == "request" else "cleanup_env")
    source = env[1]
    observed = []

    def before_input():
        if not observed:
            observed.append((memory(value), value.tv_checkpoints.find_one()["state"]))

    if phase == "request":
        original = source.tap_phone

        def tap_phone(bounds):
            before_input()
            return original(bounds)

        monkeypatch.setattr(source, "tap_phone", tap_phone)
    else:
        source.phone_device.before_execute = before_input
    database, source, runtime, value, operation = setup_operation(request, monkeypatch, phase)
    seed_legacy_cache(database, value)
    try:
        operation()
        assert observed == [((0.0, True, False, None, None), "not_ready")]
        assert memory(value) == (0.0, True, False, None, None)
        assert value.tv_checkpoints.find_one()["state"] == "not_ready"
        # Read the actual old cache implementation: a forced reload must not
        # reconstruct permanent readiness from the durable pre-TV marker.
        assert value._application_list_ready(force_reload=True) is False
        assert database.intents.count_documents({"state": "intent"}) == 0
        assert source.phone_device.executions > 0
    finally:
        runtime.close()


@pytest.mark.parametrize("phase", ["request", "cleanup"])
@pytest.mark.parametrize("applied", [False, True])
def test_uncertain_legacy_checkpoint_invalidation_holds_before_any_tv_input(
        request, monkeypatch, phase, applied):
    # Catches treating an unacknowledged invalidation as permission to move the
    # TV, including a write that applied before its response was lost.
    database, source, runtime, value, operation = setup_operation(request, monkeypatch, phase)
    seed_legacy_cache(database, value)
    original = value.tv_checkpoints.update_one
    attempts = []

    def uncertain(*args, **kwargs):
        attempts.append("invalidation")
        if applied:
            original(*args, **kwargs)
        raise AutoReconnect("synthetic-private-checkpoint-ack")

    monkeypatch.setattr(value.tv_checkpoints, "update_one", uncertain)
    before = database.jobs.find_one()
    with pytest.raises(worker_api().WorkerError) as caught:
        operation()
    assert attempts == ["invalidation"]
    assert caught.value.__cause__ is None and "synthetic-private" not in str(caught.value)
    assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
    assert source.phone_device.executions == 0 and source.reads == []
    if phase == "request":
        assert source.taps == source.keys == []
    assert value.tv_checkpoints.find_one()["state"] == ("not_ready" if applied else "applications_list_top")
    with pytest.raises(import_module("workers.jio_tv_async_owner").TvAsyncOwnerError):
        runtime.owner.call(lambda: None)


@pytest.mark.parametrize("phase", ["request", "cleanup"])
@pytest.mark.parametrize("refusal", ["absent-factory", "dry-run", "unsupported"])
def test_refused_tv_operation_never_invalidates_legacy_cache(request, monkeypatch, phase, refusal):
    # Catches erasing another backend's readiness before trusted runtime/scope
    # validation, even though no TV operation can be admitted.
    database, source, runtime, value, operation = setup_operation(request, monkeypatch, phase, factory=forbidden)
    seed_legacy_cache(database, value)
    if refusal == "absent-factory":
        value._tv_runtime_factory = None
    elif refusal == "dry-run":
        value.config.dry_run = True
    elif phase == "request":
        database.jobs.update_one({}, {"$set": {"state": "ready_stb"}})
    else:
        database.jobs.update_one({}, {"$set": {"number_backend": "web"}})
    before, checkpoint, cached = database.jobs.find_one(), value.tv_checkpoints.find_one(), memory(value)
    try:
        if phase == "request" and refusal != "dry-run":
            with pytest.raises(worker_api().WorkerError):
                operation()
        else:
            operation()
        assert database.jobs.find_one() == before and database.intents.count_documents({}) == 0
        assert value.tv_checkpoints.find_one() == checkpoint and memory(value) == cached
        assert source.phone_device.executions == 0 and source.reads == []
    finally:
        runtime.close()
