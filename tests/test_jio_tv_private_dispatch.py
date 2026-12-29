"""Synthetic qualification only: exact private job, same physical lease."""

from datetime import timedelta
from hashlib import sha256

import pytest

from tests.test_jio_tv_input_journal import NOW, OTP, db  # noqa: F401
from tests.test_jio_tv_request_flow import env as flow_env  # noqa: F401
from tests.test_jio_tv_runtime import make_runtime
from tests.test_jio_tv_apps_return import ReturnDevice
from workers.jio_tv_location import TvLocation
from workers.jio_tv_private_dispatch import (
    DEVICE_LEASES, OWNER_LOGINS, PRIVATE_INTENTS, PRIVATE_JOBS, PRODUCTION_JOBS,
    TvPrivateDispatcher, TvPrivateDispatchError,
)


@pytest.fixture
def private(flow_env):
    database, device, _, _ = flow_env
    row = database.jobs.find_one()
    row.pop("lease_owner")
    row.pop("lease_until")
    row.update(tv_private_case_id="case-A", target_app="sonyliv", clear_app_data=False, open_app=True)
    jobs, leases = database[PRIVATE_JOBS], database[DEVICE_LEASES]
    jobs.insert_one(row)
    leases.insert_one({**database.leases.find_one(), "lease_until": NOW + timedelta(seconds=300)})
    from workers.jio_tv_input_journal import TvInputJournal

    journal = TvInputJournal(jobs, leases, database[PRIVATE_INTENTS],
                            clock=lambda: NOW + timedelta(seconds=device.now - 100))
    # Synthetic ports use this test database's isolated journal only.
    device.database = type("PrivateFixture", (), {"intents": database[PRIVATE_INTENTS]})
    built = []

    def build(job, guard):
        built.append(job["_id"])
        return make_runtime((database, device, journal, None), private_guard=guard)

    options = dict(live_jobs=database[PRODUCTION_JOBS], owner_logins=database[OWNER_LOGINS],
                   job_id=row["_id"], case_id="case-A", device_id="device-A", owner="worker-A", token=7,
                   qualification_id="qualification-A", target_app="sonyliv", clear_app_data=False, open_app=True,
                   mobile_revision=sha256(("tv-mobile-v1:" + row["mobile_ciphertext"]).encode()).hexdigest(),
                   reserved_through=NOW + timedelta(seconds=280), guard=lambda: True,
                   build_runtime=build, clock=journal._clock)
    return database, device, journal, options, built


def test_claims_exact_test_job_and_waits_without_releasing_shared_lease(private):
    database, device, journal, options, built = private
    lease = journal._leases.find_one()
    runner = TvPrivateDispatcher(journal, **options)
    assert runner.run_next() == "advanced"
    row = journal._jobs.find_one()
    assert row["state"] == "awaiting_customer_otp" and row["otp_generation"] == 3
    assert journal._intents.count_documents({"action": "generate_otp"}) == 1
    assert runner.run_next() == "waiting"
    assert built == [row["_id"]] and len(device.taps) == 5
    assert journal._leases.find_one() == lease
    assert database[PRODUCTION_JOBS].count_documents({}) == 0


def test_same_private_order_advances_through_activation_with_original_shared_lease(private, monkeypatch):
    from dataclasses import replace
    from datetime import datetime

    from tests.test_jio_tv_activation_flow import ports_for
    from tests.test_jio_tv_activation_proof_dispatch import ProofDispatchRig
    from tests.test_jio_tv_runtime import worker_api
    from workers import jio_tv_async_owner
    from workers.jio_tv_activation_intent import TvActivationScope
    from workers.jio_tv_runtime import TvJobRuntime

    database, device, journal, options, built = private
    verify = ReturnDevice()
    verify.database = device.database
    verify.mutate = lambda value: replace(value, editor=replace(value.editor, tv_keyboard=False)) \
        if value.native != TvLocation() else value
    request_builder = options["build_runtime"]
    rigs = []

    def build(job, guard):
        if job["state"] == "ready_request_otp":
            return request_builder(job, guard)
        if job["state"] == "ready_stb":
            scope = TvActivationScope.from_job(journal, job)
            rig = ProofDispatchRig(worker_api(), scope)
            rig.now = verify.now
            journal._clock = lambda: NOW + timedelta(seconds=rig.now - 100)
            monkeypatch.setattr(worker_api(), "time", rig)

            class RigDateTime(datetime):
                @classmethod
                def now(cls, tz=None):
                    return journal._now()

            monkeypatch.setattr(jio_tv_async_owner, "datetime", RigDateTime)
            owner = jio_tv_async_owner.TvAsyncOwner()
            rigs.append((rig, owner))
            built.append(job["_id"])
            return TvJobRuntime(journal, owner=owner, qualification_id=job["tv_qualification_id"],
                activation_ports=ports_for((database, journal, job, scope, rig, owner)), private_guard=guard)
        verify.now = device.now + 2
        journal._clock = lambda: NOW + timedelta(seconds=verify.now - 100)
        built.append(job["_id"])
        return make_runtime((database, verify, journal, None, None), phase="verify", private_guard=guard)

    options.update(build_runtime=build, clock=lambda: journal._clock())
    runner = TvPrivateDispatcher(journal, **options)
    assert runner.run_next() == "advanced"
    assert runner.run_next() == "waiting"
    received = NOW + timedelta(seconds=device.now - 99)
    journal._jobs.update_one({}, {"$set": {"state": "ready_verify_otp", "otp_ciphertext": OTP,
        "otp_received_at": received, "customer_actions_closed_at": received,
        "customer_actions_closed_reason": "otp_accepted", "attempts.verify_otp": 0}})
    before = journal._leases.find_one()
    assert runner.run_next() == "advanced"
    row = journal._jobs.find_one()
    assert row["state"] == "ready_stb" and "otp_ciphertext" not in row
    assert row["tv_private_dispatch"]["state"] == "ready_verify_otp"
    assert row["tv_apps_checkpoint"]["activation_binding"]["clear_app_data"] is False
    assert journal._intents.count_documents({"action": "submit_otp"}) == 1
    assert runner.run_next() == "advanced"
    final = journal._jobs.find_one()
    rig, owner = rigs[0]
    assert final["state"] == "completed" and final["tv_cleanup_state"] == "completed"
    assert journal._intents.count_documents({"action": "activate_app", "state": "completed"}) == 1
    assert owner.owns_drain(owner.drain_receipt)
    assert [proof[1] for proof in rig.proofs] == ["navigate_rows", "navigate_rows", "select_target", "open"]
    assert journal._leases.find_one() == before and built == [row["_id"]] * 3


@pytest.mark.parametrize("blocker", ["production", "cleanup", "recovery", "owner", "token", "deadline",
                                     "case", "app", "job", "uncertain", "nonboolean", "claimed",
                                     "different-target", "clear-changed", "open-changed", "otp-window"])
def test_blockers_prevent_claim_and_never_invoke_native_builder(private, blocker):
    database, device, journal, options, built = private
    if blocker == "production":
        options["live_jobs"].insert_one({"state": "ready_request_otp", "number_backend": "adb"})
    elif blocker == "cleanup":
        options["live_jobs"].insert_one({"state": "cancelled", "otp_request_confirmed": True})
    elif blocker == "recovery":
        options["owner_logins"].insert_one({"_id": "default", "device_id": "device-A",
                                             "source": "ott_owner_bot", "command_state": "running"})
    elif blocker in {"owner", "token", "deadline"}:
        journal._leases.update_one({}, {"$set": {
            "owner": {"owner": "old-worker"}, "token": {"fencing_token": 8},
            "deadline": {"lease_until": NOW + timedelta(seconds=54)},
        }[blocker]})
    elif blocker in {"case", "app", "job"}:
        options[{"case": "case_id", "app": "target_app", "job": "job_id"}[blocker]] = {
            "case": "different", "app": "zee5", "job": "not-authorized",
        }[blocker]
    elif blocker == "uncertain":
        journal._intents.insert_one({"job_id": "other-test", "device_id": "device-A", "state": "intent"})
    elif blocker == "claimed":
        journal._jobs.update_one({}, {"$set": {"lease_owner": "other"}})
    elif blocker in {"different-target", "clear-changed", "open-changed"}:
        journal._jobs.update_one({}, {"$set": {"different-target": {"mobile_ciphertext": "new-ciphertext-nope"},
            "clear-changed": {"clear_app_data": True}, "open-changed": {"open_app": False}}[blocker]})
    elif blocker == "otp-window":
        journal._jobs.update_one({}, {"$set": {"customer_input_remaining_seconds": 300}})
    else:
        options["guard"] = lambda: 1
    before = journal._jobs.find_one()
    with pytest.raises(TvPrivateDispatchError, match="^tv_private_held$"):
        TvPrivateDispatcher(journal, **options).run_next()
    assert journal._jobs.find_one() == before and not built and not device.taps
    assert database[PRODUCTION_JOBS].count_documents({}) == int(blocker in {"production", "cleanup"})


def test_does_not_use_normal_queue_even_if_a_tv_row_exists_there(private):
    _, _, journal, options, _ = private
    from workers.jio_tv_input_journal import TvInputJournal

    with pytest.raises(TvPrivateDispatchError, match="^tv_private_config_invalid$"):
        TvPrivateDispatcher(TvInputJournal(options["live_jobs"], journal._leases, journal._intents),
                            **options)


def test_production_job_appearing_mid_phase_holds_private_runner_without_fallback(private):
    _, device, journal, options, built = private
    device.after_tap = lambda: options["live_jobs"].insert_one({"state": "ready_request_otp"})
    runner = TvPrivateDispatcher(journal, **options)
    for _ in range(2):
        with pytest.raises(TvPrivateDispatchError, match="^tv_private_held$"):
            runner.run_next()
    assert device.taps == ["apps"] and not device.keys
    assert len(built) == 1 and journal._leases.find_one()["owner"] == "worker-A"
    assert journal._intents.find_one()["state"] == "intent"
    assert journal._jobs.find_one()["state"] == "ready_request_otp"


def test_runtime_builder_cannot_skip_guard_wiring(private):
    database, device, journal, options, _ = private
    options["build_runtime"] = lambda *_: make_runtime((database, device, journal, None))
    with pytest.raises(TvPrivateDispatchError, match="^tv_private_held$"):
        TvPrivateDispatcher(journal, **options).run_next()
    assert not device.taps and journal._intents.count_documents({}) == 0


@pytest.mark.parametrize("state", ["awaiting_customer_otp", "ready_verify_otp"])
def test_new_fencing_token_cannot_take_over_waiting_or_ready_otp(private, state):
    _, device, journal, options, built = private
    assert TvPrivateDispatcher(journal, **options).run_next() == "advanced"
    journal._jobs.update_one({}, {"$set": {"state": state, "otp_ciphertext": OTP}})
    journal._leases.update_one({}, {"$set": {"owner": "new-worker", "fencing_token": 8}})
    row = journal._jobs.find_one()
    with pytest.raises(TvPrivateDispatchError, match="^tv_private_held$"):
        TvPrivateDispatcher(journal, **{**options, "owner": "new-worker", "token": 8}).run_next()
    assert journal._jobs.find_one() == row and len(built) == 1 and len(device.taps) == 5


def test_original_runtime_guard_cannot_hide_late_production_job(private):
    from tests.test_jio_tv_request_flow import make

    database, device, journal, options, _ = private

    def external_guard():
        options["live_jobs"].insert_one({"state": "ready_request_otp"})
        return True

    env = database, device, journal, None
    options["build_runtime"] = lambda _, guard: make_runtime(env, private_guard=guard,
        request_ports=make(env, guard=external_guard)._ports)
    with pytest.raises(TvPrivateDispatchError, match="^tv_private_held$"):
        TvPrivateDispatcher(journal, **options).run_next()
    assert not device.taps and not device.keys and journal._intents.count_documents({}) == 0
