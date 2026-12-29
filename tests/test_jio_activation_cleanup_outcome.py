"""Offline activation/cleanup boundaries: no MongoDB, ADB or device actions."""

from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

from mongomock.filtering import filter_applies

import pytest
from pymongo.errors import PyMongoError

from workers.jio_stb_worker import JioWorker, WorkerError


class MemoryJobs:
    """One synthetic order with fenced Mongo-like reads and writes."""

    def __init__(self, job):
        self.document = deepcopy(job)
        self.operations = []
        self.activation_write_error = None
        self.completion_write_error = None

    def find_one(self, query, _projection):
        self.operations.append(("read", deepcopy(query)))
        return {"_id": self.document["_id"]} if self._matches(query) else None

    def _matches(self, query):
        return filter_applies(query, self.document)

    def update_one(self, query, update):
        self.operations.append(("write", deepcopy(query), deepcopy(update)))
        if "tv_activation_step_at" in update.get("$set", {}) and self.activation_write_error:
            raise self.activation_write_error
        if update.get("$set", {}).get("state") == "completed" and self.completion_write_error:
            raise self.completion_write_error
        if not self._matches(query):
            return SimpleNamespace(matched_count=0)
        for key, value in update.get("$set", {}).items():
            if "." in key:
                parent, child = key.split(".", 1)
                self.document.setdefault(parent, {})[child] = value
            else:
                self.document[key] = value
        for key in update.get("$unset", {}):
            self.document.pop(key, None)
        for key, value in update.get("$push", {}).items():
            self.document.setdefault(key, []).append(value)
        return SimpleNamespace(matched_count=1)


class MemoryCheckpoint:
    def __init__(self):
        self.document = {"state": "applications_list_top"}
        self.update_one = Mock(side_effect=self._update)

    def _update(self, _query, update):
        self.document.update(update["$set"])


def synthetic_worker(*, activation_checkpoint=False, token=41):
    job = {
        "_id": "SYNTHETIC-JIO-ORDER",
        "state": "ready_stb",
        "lease_owner": "synthetic-worker",
        "lease_until": datetime.now(timezone.utc),
        "device_fencing_token": token,
        "target_app": "jiohotstar",
        "clear_app_data": True,
        "open_app": True,
        "mobile_ciphertext": "synthetic-encrypted-mobile",
        "otp_ciphertext": "synthetic-encrypted-otp",
        "attempts": {"stb": 1},
    }
    if token is None:
        job.pop("device_fencing_token")
    if activation_checkpoint:
        job["tv_activation_step_at"] = datetime.now(timezone.utc)
        job["tv_cleanup_state"] = "in_progress"
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="synthetic-worker", device_id="synthetic-device",
    )
    worker.jobs = MemoryJobs(job)
    worker.tv_checkpoints = MemoryCheckpoint()
    worker._app_list_ready_until_monotonic = float("inf")
    worker._durable_app_list_loaded = False
    worker._myjio_mobile_entry_ready = True
    worker.heartbeat = Mock()
    worker.clear_and_open_app = Mock()
    worker.prepare_post_completion_standby = Mock()
    worker.fail_job = Mock()
    worker.device = SimpleNamespace(recover_transport=Mock())
    return worker, job


def completion_writes(worker):
    return [operation for operation in worker.jobs.operations if operation[0] == "write"
            and operation[2].get("$set", {}).get("state") == "completed"]


def assert_fulfilled_with_cleanup_attention(worker, code):
    document = worker.jobs.document
    assert document["state"] == "completed"
    assert document["tv_cleanup_state"] == "needs_attention"
    assert document["tv_cleanup_failure_code"] == code
    assert isinstance(document["tv_activation_step_at"], datetime)
    assert document["attempts"]["stb"] == 2
    assert "failure_code" not in document
    assert "mobile_ciphertext" not in document
    assert "otp_ciphertext" not in document
    assert "lease_owner" not in document
    assert "lease_until" not in document
    assert worker._myjio_mobile_entry_ready is False
    assert worker._app_list_ready_until_monotonic == 0
    assert worker.tv_checkpoints.document["state"] == "not_ready"
    worker.fail_job.assert_not_called()
    worker.prepare_post_completion_standby.assert_not_called()


def test_activation_checkpoint_stays_nonterminal_and_leased_until_cleanup_returns():
    worker, job = synthetic_worker()
    events = []

    def clear_open_cleanup(_target, **kwargs):
        kwargs["before_sensitive_step"]()
        kwargs["on_activation_step"]()
        document = worker.jobs.document
        assert document["state"] == "ready_stb"
        assert document["tv_cleanup_state"] == "in_progress"
        assert document["lease_owner"] == "synthetic-worker"
        assert "lease_until" in document
        assert not completion_writes(worker)
        events.append("activation")
        kwargs["before_sensitive_step"]()
        events.append("cleanup-returned")

    worker.clear_and_open_app.side_effect = clear_open_cleanup
    worker.prepare_post_completion_standby.side_effect = lambda: events.append("standby")

    worker.process_job(job)

    assert events == ["activation", "cleanup-returned", "standby"]
    assert worker.jobs.document["state"] == "completed"
    assert worker.jobs.document["tv_cleanup_state"] == "completed"
    assert "tv_cleanup_failure_code" not in worker.jobs.document
    for operation in worker.jobs.operations:
        assert operation[1]["device_fencing_token"] == 41
    worker.fail_job.assert_not_called()


def test_standby_failure_cannot_undo_completed_activation_and_cleanup():
    worker, job = synthetic_worker()
    worker.clear_and_open_app.side_effect = lambda *_args, **kwargs: kwargs["on_activation_step"]()
    worker.prepare_post_completion_standby.side_effect = WorkerError(
        "myjio_foreground_interrupted", "Synthetic standby-only failure",
    )

    worker.process_job(job)

    assert worker.jobs.document["state"] == "completed"
    assert worker.jobs.document["tv_cleanup_state"] == "completed"
    assert "tv_cleanup_failure_code" not in worker.jobs.document
    assert worker._myjio_mobile_entry_ready is False
    worker.fail_job.assert_not_called()


@pytest.mark.parametrize("code", ["adb_timeout", "remote_not_ready", "remote_rows_uncertain"])
def test_worker_error_after_durable_activation_preserves_delivery_without_replay(code):
    worker, job = synthetic_worker()

    def activate_then_fail(_target, **kwargs):
        kwargs["on_activation_step"]()
        raise WorkerError(code, "Synthetic cleanup failure")

    worker.clear_and_open_app.side_effect = activate_then_fail

    worker.process_job(job)

    assert_fulfilled_with_cleanup_attention(worker, code)
    worker.clear_and_open_app.assert_called_once()
    assert completion_writes(worker)[0][1]["device_fencing_token"] == 41


def test_unexpected_error_after_durable_activation_preserves_delivery():
    worker, job = synthetic_worker()

    def activate_then_fail(_target, **kwargs):
        kwargs["on_activation_step"]()
        raise RuntimeError("Synthetic cleanup exception")

    worker.clear_and_open_app.side_effect = activate_then_fail

    worker.process_job(job)

    assert_fulfilled_with_cleanup_attention(worker, "unexpected_stb_error")


def test_error_before_activation_still_uses_existing_failure_path():
    worker, job = synthetic_worker()
    failure = WorkerError("remote_rows_uncertain", "Synthetic navigation failure")
    worker.clear_and_open_app.side_effect = failure

    worker.process_job(job)

    worker.fail_job.assert_called_once_with(job, "stb", failure)
    assert worker.jobs.document["state"] == "ready_stb"
    assert "tv_activation_step_at" not in worker.jobs.document
    assert not completion_writes(worker)
    worker.prepare_post_completion_standby.assert_not_called()


def test_failed_activation_checkpoint_write_cannot_claim_durable_success():
    worker, job = synthetic_worker()
    worker.jobs.activation_write_error = PyMongoError("Synthetic checkpoint outage")
    failure = WorkerError("adb_timeout", "Synthetic cleanup failure")

    def activate_then_fail(_target, **kwargs):
        kwargs["on_activation_step"]()
        raise failure

    worker.clear_and_open_app.side_effect = activate_then_fail

    worker.process_job(job)

    worker.fail_job.assert_called_once_with(job, "stb", failure)
    assert "tv_activation_step_at" not in worker.jobs.document
    assert not completion_writes(worker)


def test_restarted_worker_finishes_checkpointed_activation_without_any_tv_replay():
    worker, job = synthetic_worker(activation_checkpoint=True)
    job["recovery_state"] = "paused_infrastructure"

    worker.process_job(job)

    assert_fulfilled_with_cleanup_attention(worker, "tv_cleanup_interrupted")
    worker.clear_and_open_app.assert_not_called()
    worker.device.recover_transport.assert_not_called()
    assert all("tv_activation_step_at" not in operation[2].get("$set", {})
               for operation in worker.jobs.operations if operation[0] == "write")


@pytest.mark.parametrize("invalid_checkpoint", [True, "2026-10-07T00:00:00Z", 1, None])
def test_only_a_datetime_can_skip_activation_after_restart(invalid_checkpoint):
    worker, job = synthetic_worker()
    job["tv_activation_step_at"] = invalid_checkpoint
    worker.jobs.document["tv_activation_step_at"] = invalid_checkpoint
    failure = WorkerError("remote_not_ready", "Synthetic pre-activation failure")
    worker.clear_and_open_app.side_effect = failure

    worker.process_job(job)

    worker.clear_and_open_app.assert_called_once()
    worker.fail_job.assert_called_once_with(job, "stb", failure)
    assert not completion_writes(worker)


def test_completion_database_outage_retains_checkpoint_for_non_destructive_restart():
    worker, job = synthetic_worker()
    worker.jobs.completion_write_error = PyMongoError("Synthetic completion outage")

    def activate_then_fail(_target, **kwargs):
        kwargs["on_activation_step"]()
        raise WorkerError("adb_timeout", "Synthetic cleanup failure")

    worker.clear_and_open_app.side_effect = activate_then_fail

    with pytest.raises(PyMongoError):
        worker.process_job(job)

    assert worker.jobs.document["state"] == "ready_stb"
    assert isinstance(worker.jobs.document["tv_activation_step_at"], datetime)
    assert worker.jobs.document["lease_owner"] == "synthetic-worker"
    worker.fail_job.assert_not_called()
    worker.clear_and_open_app.reset_mock()
    worker.jobs.completion_write_error = None

    worker.process_job(deepcopy(worker.jobs.document))

    assert_fulfilled_with_cleanup_attention(worker, "tv_cleanup_interrupted")
    worker.clear_and_open_app.assert_not_called()


def test_checkpoint_invalidation_outage_cannot_release_ready_job_for_unsafe_next_setup():
    worker, job = synthetic_worker(activation_checkpoint=True)
    worker.tv_checkpoints.update_one.side_effect = PyMongoError("Synthetic invalidation outage")

    with pytest.raises(WorkerError) as caught:
        worker.process_job(job)

    assert caught.value.code == "tv_checkpoint_unavailable"
    assert worker.jobs.document["state"] == "ready_stb"
    assert "lease_owner" in worker.jobs.document
    assert not completion_writes(worker)
    assert worker._myjio_mobile_entry_ready is False
    assert worker._app_list_ready_until_monotonic == 0
    worker.clear_and_open_app.assert_not_called()
    worker.fail_job.assert_not_called()


def test_cancellation_after_activation_is_never_overridden_by_cleanup_success():
    worker, job = synthetic_worker()

    def activate_then_cancel(_target, **kwargs):
        kwargs["on_activation_step"]()
        worker.jobs.document["state"] = "cancelled"
        kwargs["before_sensitive_step"]()

    worker.clear_and_open_app.side_effect = activate_then_cancel

    worker.process_job(job)

    assert worker.jobs.document["state"] == "cancelled"
    assert not completion_writes(worker)
    worker.fail_job.assert_not_called()
    worker.prepare_post_completion_standby.assert_not_called()


def test_checkpoint_no_longer_owned_never_becomes_local_durable_success():
    worker, job = synthetic_worker()

    def lose_fence_before_checkpoint(_target, **kwargs):
        worker.jobs.document["device_fencing_token"] = 42
        kwargs["on_activation_step"]()

    worker.clear_and_open_app.side_effect = lose_fence_before_checkpoint

    worker.process_job(job)

    assert worker.jobs.document["state"] == "ready_stb"
    assert "tv_activation_step_at" not in worker.jobs.document
    assert not completion_writes(worker)
    worker.fail_job.assert_not_called()


@pytest.mark.parametrize("checkpointed", [False, True])
def test_completion_cannot_overwrite_a_changed_device_fence(checkpointed):
    worker, job = synthetic_worker(activation_checkpoint=checkpointed)
    if checkpointed:
        worker.jobs.document["device_fencing_token"] = 42
    else:
        worker.clear_and_open_app.side_effect = lambda *_args, **_kwargs: worker.jobs.document.update(
            device_fencing_token=42,
        )

    worker.process_job(job)

    assert worker.jobs.document["state"] == "ready_stb"
    assert worker.jobs.document["device_fencing_token"] == 42
    worker.prepare_post_completion_standby.assert_not_called()
    worker.fail_job.assert_not_called()
    if not checkpointed:
        assert completion_writes(worker)[0][1]["device_fencing_token"] == 41


def test_legacy_job_without_device_token_keeps_existing_completion_selector():
    worker, job = synthetic_worker(token=None)

    worker.process_job(job)

    assert worker.jobs.document["state"] == "completed"
    assert "device_fencing_token" not in completion_writes(worker)[0][1]


def test_reused_monthly_job_cycle_is_fenced_before_old_worker_can_finish():
    worker, job = synthetic_worker()
    job.update(job_kind="monthly_activation", cycle_number=2)
    worker.jobs.document.update(job_kind="monthly_activation", cycle_number=2)

    def activate_then_advance_cycle(_target, **kwargs):
        kwargs["on_activation_step"]()
        worker.jobs.document["cycle_number"] = 3
        raise WorkerError("adb_timeout", "Synthetic old-cycle cleanup failure")

    worker.clear_and_open_app.side_effect = activate_then_advance_cycle

    worker.process_job(job)

    assert worker.jobs.document["state"] == "ready_stb"
    assert worker.jobs.document["cycle_number"] == 3
    assert not completion_writes(worker)
    worker.fail_job.assert_not_called()
    worker.prepare_post_completion_standby.assert_not_called()
    for operation in worker.jobs.operations:
        assert operation[1]["cycle_number"] == 2
        assert operation[1]["job_kind"] == "monthly_activation"


def test_device_lease_is_released_after_cleanup_failure_is_durably_finalized():
    worker, job = synthetic_worker()
    worker.claim_job = Mock(return_value=job)

    def activate_then_fail(_target, **kwargs):
        kwargs["on_activation_step"]()
        assert worker.jobs.document["state"] == "ready_stb"
        worker.release_device_lease.assert_not_called()
        raise WorkerError("adb_timeout", "Synthetic cleanup failure")

    def release():
        assert worker.jobs.document["state"] == "completed"
        assert worker.jobs.document["tv_cleanup_state"] == "needs_attention"

    worker.clear_and_open_app.side_effect = activate_then_fail
    worker.release_device_lease = Mock(side_effect=release)

    assert worker.run_once() is True

    worker.release_device_lease.assert_called_once_with()
