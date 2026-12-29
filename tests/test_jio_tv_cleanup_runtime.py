"""Terminal metadata runtime over real cleanup/scene/journal synthetic fixtures."""
# ruff: noqa: F811 -- pytest fixture imports are consumed by named arguments.
from copy import deepcopy
from dataclasses import replace
from importlib import import_module

import pytest
from pymongo.errors import AutoReconnect

from tests.test_jio_tv_idle_cleanup import env as cleanup_env  # noqa: F401
from tests.test_jio_tv_idle_cleanup import make as cleanup_make
from tests.test_jio_tv_input_journal import (
    NOW,
    db,  # noqa: F401
)
from tests.test_jio_tv_request_flow import env as request_env  # noqa: F401
from tests.test_jio_tv_request_flow import make as request_make
from workers.jio_tv_async_owner import TvAsyncOwner, TvAsyncOwnerError
from workers.jio_tv_runtime import TvJobRuntime, TvRuntimeError


def runtime(env, **options):
    values = {"owner": TvAsyncOwner(), "qualification_id": "cleanup-Q",
              "cleanup_ports": cleanup_make(env)._ports}
    values.update(options)
    return TvJobRuntime(env[2], **values)


def clean(value, job):
    return value.run_cleanup(job, owner="cleanup-worker", fencing_token=11)


def test_terminal_cleanup_without_active_payload_or_job_lease_commits_once(cleanup_env):
    database, source, _ = cleanup_env
    database.jobs.update_one({}, {"$unset": {"mobile_ciphertext": "", "otp_ciphertext": ""}})
    source.entry = "765"
    before = database.jobs.find_one()
    with runtime(cleanup_env) as value:
        receipt = clean(value, deepcopy(before))
    assert receipt.state == "applied" and source.entry == "" and source.cursor == 0
    assert source.phone_device.batches == [("LEFT",) * 4 + ("OK",) * 3]
    row = database.jobs.find_one()
    assert row.pop("otp_idle_cleanup_pending") is False
    assert row.pop("otp_idle_cleanup_done_at") >= NOW
    expected = {key: item for key, item in before.items() if key != "otp_idle_cleanup_pending"}
    assert row == expected
    assert database.intents.count_documents({}) == 1
    assert database.intents.find_one()["provider_outcome"] == "number_blank"
    with pytest.raises(TvAsyncOwnerError, match="^tv_async_owner_closed$"):
        value.owner.call(lambda: None)


@pytest.mark.parametrize("state", ["cancelled", "manual_review", "awaiting_customer_resend"])
def test_terminal_state_is_not_rewritten_as_active_to_cleanup(cleanup_env, state):
    database, source, _ = cleanup_env
    database.jobs.update_one({}, {"$set": {"state": state}})
    with runtime(cleanup_env) as value:
        assert clean(value, database.jobs.find_one()).state == "applied"
    assert database.jobs.find_one()["state"] == state and source.entry == ""


def test_factual_new_runtime_after_lost_marker_ack_never_repeats_delete(cleanup_env, monkeypatch):
    database, source, _ = cleanup_env
    value = runtime(cleanup_env)
    collection = value._flows["cleanup"]._jobs
    write = collection.find_one_and_update
    def lost(*args, **kwargs):
        write(*args, **kwargs)
        raise AutoReconnect("synthetic-private-marker")
    monkeypatch.setattr(collection, "find_one_and_update", lost)
    old = database.jobs.find_one()
    with value, pytest.raises(TvRuntimeError, match="^tv_runtime_held$"):
        clean(value, old)
    after, batches = database.jobs.find_one(), list(source.phone_device.batches)
    assert after["otp_idle_cleanup_pending"] is False
    with runtime(cleanup_env) as recovered:
        assert clean(recovered, after).state == "already_applied"
    assert database.jobs.find_one() == after and source.phone_device.batches == batches
    assert database.intents.count_documents({}) == 1


@pytest.mark.parametrize("changes", [
    {"state": "ready_request_otp"}, {"state": "ready_stb"},
    {"number_backend": "adb"}, {"tv_qualification_id": "foreign-Q"},
    {"otp_generation": True}, {"otp_idle_cleanup_pending": None},
])
def test_wrong_scope_holds_without_request_or_cleanup_input(cleanup_env, changes):
    database, source, _ = cleanup_env
    database.jobs.update_one({}, {"$set": changes})
    before = database.jobs.find_one()
    with runtime(cleanup_env) as value, pytest.raises(TvRuntimeError):
        clean(value, before)
    assert database.jobs.find_one() == before
    assert source.phone_device.executions == 0 and database.intents.count_documents({}) == 0


@pytest.mark.parametrize("owner,token", [("foreign", 11), ("cleanup-worker", 12),
                                       (None, 11), ("cleanup-worker", True)])
def test_terminal_scope_uses_independent_current_execution_fence(cleanup_env, owner, token):
    database, source, _ = cleanup_env
    with runtime(cleanup_env) as value, pytest.raises(TvRuntimeError):
        value.run_cleanup(database.jobs.find_one(), owner=owner, fencing_token=token)
    assert source.phone_device.executions == 0 and database.intents.count_documents({}) == 0


def test_failed_cleanup_owner_cannot_be_reused_for_request_or_second_cleanup(cleanup_env):
    database, source, _ = cleanup_env
    ports = replace(cleanup_make(cleanup_env)._ports, guard=lambda: False)
    before = database.jobs.find_one()
    with runtime(cleanup_env, cleanup_ports=ports) as value:
        with pytest.raises(TvRuntimeError):
            clean(value, before)
        with pytest.raises(TvRuntimeError, match="^tv_runtime_held$"):
            clean(value, before)
        with pytest.raises(TvRuntimeError, match="^tv_runtime_held$"):
            value.run(before)
    assert database.jobs.find_one() == before and source.phone_device.executions == 0


def test_cleanup_ports_require_original_qualification_not_only_same_class(cleanup_env):
    ports = replace(cleanup_make(cleanup_env)._ports, qualification_id="foreign")
    owner = TvAsyncOwner()
    try:
        with pytest.raises(TvRuntimeError, match="^tv_runtime_config_invalid$"):
            runtime(cleanup_env, owner=owner, cleanup_ports=ports)
    finally:
        owner.close()


def test_actual_scene_observer_reuses_retained_owner_for_cleanup_and_blank_verification(cleanup_env, monkeypatch):
    database, source, _ = cleanup_env
    value, loops = runtime(cleanup_env), []
    async def owned(coroutine):
        import asyncio
        loops.append(asyncio.get_running_loop())
        return await coroutine
    class AsyncBoundary:
        @staticmethod
        def run(coroutine):
            return value.owner.call(owned, coroutine)
    monkeypatch.setattr(import_module("tests.test_jio_tv_number_entry"), "asyncio", AsyncBoundary)
    with value:
        assert clean(value, database.jobs.find_one()).state == "applied"
    assert len(loops) >= 2 and all(loop is loops[0] for loop in loops)
    assert loops[0].is_closed() and source.phone_device.executions == 1


def test_request_only_runtime_cannot_be_substituted_for_terminal_cleanup(cleanup_env, request_env):
    database, source, journal = cleanup_env
    request = replace(request_make(request_env)._ports, qualification_id="cleanup-Q")
    with (TvJobRuntime(journal, owner=TvAsyncOwner(), qualification_id="cleanup-Q",
                       request_ports=request) as value,
          pytest.raises(TvRuntimeError, match="^tv_runtime_phase_unavailable$")):
        clean(value, database.jobs.find_one())
    assert source.phone_device.executions == 0 and database.intents.count_documents({}) == 0


@pytest.mark.parametrize("name", ["source_session", "source_uuid", "phone_session", "context"])
def test_cross_phase_identity_mismatch_does_not_enable_cleanup(cleanup_env, request_env, name):
    request = replace(request_make(request_env)._ports, qualification_id="cleanup-Q")
    cleanup = replace(cleanup_make(cleanup_env)._ports, **{name: "foreign-synthetic"})
    owner = TvAsyncOwner()
    try:
        with pytest.raises(TvRuntimeError, match="^tv_runtime_config_invalid$"):
            runtime(cleanup_env, owner=owner, request_ports=request, cleanup_ports=cleanup)
    finally:
        owner.close()
    assert cleanup_env[0].intents.count_documents({}) == 0


@pytest.mark.parametrize("busy", [False, True])
def test_actual_claim_reserves_terminal_lane_then_only_idle_cleanup_can_run(cleanup_env, monkeypatch, busy):
    from tests.test_jio_tv_cleanup_caller import caller, runtime_for
    from tests.test_jio_tv_runtime import forbidden, worker_api
    database, source, _ = cleanup_env
    if busy:
        database.jobs.insert_one({"_id": "other-order", "state": "ready_request_otp",
                                  "number_backend": "adb"})
    before = list(database.jobs.find())
    value = caller(cleanup_env, monkeypatch, lambda *args: runtime_for(cleanup_env))
    value.owner_login_tick = lambda: False
    value.refresh_number_backend = lambda: None
    value.heartbeat = lambda *args, **kwargs: None  # preclaim health is still legacy
    value._expire_unconfirmed_otp_requests = forbidden
    if busy:
        with pytest.raises(worker_api().WorkerError):
            value.run_once()  # actual claim_job/acquire_device_lease, not stubbed queue
        assert list(database.jobs.find()) == before and source.phone_device.executions == 0
    else:
        assert value.run_once() is False
        assert database.jobs.find_one()["otp_idle_cleanup_pending"] is False
        assert source.entry == "" and source.phone_device.executions == 1
    assert value._unavailable_number_lane is True
    assert "owner" not in database.leases.find_one() and value._device_fencing_token is None
