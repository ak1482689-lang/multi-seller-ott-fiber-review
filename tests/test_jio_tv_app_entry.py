"""Qualified TV entry reuses the actual app/ADB chain, never legacy preparation."""

import asyncio
from importlib import import_module
from unittest.mock import patch

import pytest

from tests.test_jio_tv_app_action_gate import AppRig


class LegacyCheckpoint:
    def __init__(self, rig):
        self.rig = rig
        self.document = {"state": "applications_list_top"}

    def find_one(self, *args, **kwargs):
        pytest.fail("TV entry must not consult the legacy readiness checkpoint")

    def update_one(self, query, update, **kwargs):
        assert query == {"_id": "synthetic-device"}
        assert update["$set"]["state"] == "not_ready"
        self.document.update(update["$set"])
        self.rig.events.append(("invalidate",))
        self.rig.now += 0.23


class TvEntryRig(AppRig):
    def __init__(self, api):
        super().__init__(api)
        self.entries = []
        self.entry_receipt = True
        self.entry_error = self.row_error = None
        self.ownership_count = 0
        self.cancel_at_ownership = None
        self.worker._myjio_mobile_entry_ready = True
        self.worker._prepared_mobile_entry_root = object()
        self.worker._recent_myjio_root = object()
        self.worker.tv_checkpoints = LegacyCheckpoint(self)
        self.worker.config.app_down_count = self.forbid_legacy
        self.worker._application_list_ready = self.forbid_legacy
        self.worker._move_application_list_to_top = self.forbid_legacy
        self.worker._ensure_jio_remote_ready = self.forbid_legacy
        self.worker.device.require_unlocked = self.forbid_legacy
        self.worker.config.experimental_fast_mode = True

    @staticmethod
    def forbid_legacy(*args, **kwargs):
        pytest.fail("TV entry used legacy preparation, configuration, or readiness")

    def shell(self, *args, timeout=30):
        assert args[:2] == ("input", "tap"), "TV entry must not prepare or probe the device"
        return super().shell(*args, timeout=timeout)

    def ownership(self):
        self.ownership_count += 1
        super().ownership()
        if self.ownership_count == self.cancel_at_ownership:
            raise asyncio.CancelledError()

    def entry(self, *, target_app, down_count, after):
        assert self.worker._myjio_mobile_entry_ready is False
        assert self.worker._prepared_mobile_entry_root is None
        assert self.worker._recent_myjio_root is None
        assert self.worker._app_list_ready_until_monotonic == 0.0
        assert self.worker.tv_checkpoints.document["state"] == "not_ready"
        self.entries.append((target_app, down_count, after))
        self.events.append(("entry",))
        self.now += 0.29
        if self.entry_error is not None:
            raise self.entry_error
        return self.entry_receipt

    def rows(self, key, count, *, expected_package, delay_ms, before_dispatch=None):
        assert (expected_package, delay_ms) == ("com.jio.home", 10)
        assert key == "DOWN" and count in {4, 6, 18, 22}
        assert self.worker._app_list_ready_until_monotonic == 0.0
        assert callable(before_dispatch) and before_dispatch() is True
        self.events.append(("rows", key, count))
        self.now += 0.3
        self.movement_end = self.now
        if self.row_error is not None:
            raise self.row_error

    def run(self, target="sonyliv", *, clear=True, opened=True, **changes):
        options = {"clear_data": clear, "open_app": opened,
            "before_sensitive_step": self.ownership, "before_app_action": self.gate,
            "on_activation_step": self.activate, "before_tv_navigation": self.entry}
        options.update(changes)
        self.worker.clear_and_open_app(target, **options)


@pytest.fixture
def rig(monkeypatch):
    with patch("dotenv.load_dotenv", return_value=False):
        api = import_module("workers.jio_stb_worker")
    value = TvEntryRig(api)
    monkeypatch.setattr(api, "time", value)
    return value


@pytest.mark.parametrize("target, rows, tail, waits", [
    ("hoichoi", 4, ["BACK", "UP", "OK", "BACK"], [2.0, 0.75, 0.816, 10.0]),
    ("jiohotstar", 6, ["OK", "OK", "BACK", "BACK", "BACK"], [2.0, 0.75, 0.816, 12.0, 5.0, 5.0]),
    ("sonyliv", 18, ["BACK", "BACK", "OK", "BACK"], [2.0, 0.75, 0.816, 10.0]),
    ("zee5", 22, ["OK", "DOWN", "DOWN", "OK", "BACK", "UP", "OK", "BACK"], [2.0, 0.75, 0.816, 10.0, 5.0]),
])
def test_tv_entry_consumes_old_caches_and_uses_exact_tv_rows_before_existing_gated_app_flow(rig, target, rows, tail, waits):
    # Catches legacy startup/cache/config use, wrong backend offsets, a renewed
    # entry watermark, missing fences, or replacing the accepted app/tap flow.
    rig.run(target)

    assert rig.entries == [(target, rows, 100.0)]
    assert rig.events[:6] == [
        ("ownership", 100.0), ("invalidate",), ("entry",),
        ("ownership", pytest.approx(100.71)),
        ("ownership", pytest.approx(100.9)), ("rows", "DOWN", rows),
    ]
    assert [event for event in rig.events if event[0] == "rows"] == [("rows", "DOWN", rows)]
    assert rig.dispatch_trace() == [
        "gate:select_target", "OK", "DOWN", "gate:clear_data", "OK",
        "UP", "gate:confirm_clear", "OK", "UP", "gate:open", "OK", "activation", *tail,
    ]
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == waits
    assert [gate[:2] for gate in rig.gates] == [
        (target, "select_target"), (target, "clear_data"), (target, "confirm_clear"), (target, "open"),
    ]
    for gate in rig.gates:
        assert gate[2] == gate[3] < gate[4]
    for index, event in enumerate(rig.events):
        if event[0] == "gate":
            assert rig.events[index - 2:index] == [("size",), ("foreground", "com.jio.home")]
            assert rig.events[index + 1][0] == "ownership"
            assert rig.events[index + 2] == ("key", "OK")


@pytest.mark.parametrize("changes", [
    {"before_tv_navigation": False}, {"before_app_action": None},
    {"before_sensitive_step": None}, {"on_activation_step": None},
    {"clear_data": 1}, {"open_app": "true"},
])
def test_tv_entry_invalid_hooks_or_nonboolean_flags_fail_before_cache_or_device_effects(rig, changes):
    # Catches truthiness validation or mutating caches before prerequisites.
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(**changes)

    assert caught.value.code == "app_action_unverified"
    assert rig.events == []
    assert rig.entries == []
    assert rig.worker.tv_checkpoints.document == {"state": "applications_list_top"}
    assert rig.worker._myjio_mobile_entry_ready is True


@pytest.mark.parametrize("receipt", [False, None, 1, "yes"])
def test_tv_entry_requires_literal_true_before_any_row_or_sensitive_ok(rig, receipt):
    # Catches accepting a favorable truthy receipt or falling back to legacy.
    rig.entry_receipt = receipt
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert rig.entries == [("sonyliv", 18, 100.0)]
    assert [event[0] for event in rig.events] == ["ownership", "invalidate", "entry"]
    assert rig.inputs() == [] and rig.gates == []


def test_private_tv_entry_error_is_sanitized_without_any_navigation_or_activation(rig):
    # Catches exposing private scope/source callback details or continuing input.
    rig.entry_error = RuntimeError("private-job-source-proof")
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert "private" not in str(caught.value)
    assert [event[0] for event in rig.events] == ["ownership", "invalidate", "entry"]
    assert rig.inputs() == [] and rig.gates == []


def test_tv_entry_refused_ownership_receipt_stops_before_invalidating_or_moving(rig):
    # Catches treating an explicit owner denial like the normal None receipt.
    def denied():
        rig.ownership()
        return False

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(before_sensitive_step=denied)

    assert caught.value.code == "app_action_unverified"
    assert [event[0] for event in rig.events] == ["ownership"]
    assert rig.entries == [] and rig.inputs() == [] and rig.gates == []
    assert rig.worker.tv_checkpoints.document == {"state": "applications_list_top"}
    assert rig.worker._myjio_mobile_entry_ready is True


@pytest.mark.parametrize("receipt", [False, 1])
def test_successful_tv_entry_cannot_bypass_last_moment_open_gate(rig, receipt):
    # Catches treating entry proof as permission for later sensitive actions.
    original = rig.gate

    def gate(*, target_app, action, after):
        rig.receipt = receipt if action == "open" else True
        return original(target_app=target_app, action=action, after=after)

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(before_app_action=gate)

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP"]
    assert rig.events[-1] == ("gate", "open")
    assert ("activation",) not in rig.events


@pytest.mark.parametrize("failure", ["uncertain", "cancelled"])
def test_tv_row_uncertainty_or_cancellation_never_selects_app_or_falls_back(rig, failure):
    # Catches retrying a possibly executed row batch, legacy setup, or a later OK.
    rig.row_error = (rig.api.WorkerError("remote_rows_uncertain", "synthetic incomplete rows")
        if failure == "uncertain" else asyncio.CancelledError())
    expected = rig.api.WorkerError if failure == "uncertain" else asyncio.CancelledError

    with pytest.raises(expected) as caught:
        rig.run()

    if failure == "uncertain":
        assert caught.value.code == "remote_rows_uncertain"
    assert [event for event in rig.events if event[0] == "rows"] == [("rows", "DOWN", 18)]
    assert len(rig.entries) == 1
    assert rig.inputs() == [] and rig.gates == []
    assert ("activation",) not in rig.events


@pytest.mark.parametrize("policy, code", [
    ("disabled", "stb_clear_not_enabled"), ("unacknowledged", "stb_profile_not_acknowledged"),
])
def test_tv_entry_preserves_existing_clear_enable_and_profile_policy_before_effects(rig, policy, code):
    # Catches bypassing established destructive-clear policy on the new route.
    if policy == "disabled":
        rig.worker.config.stb_clear_data_enabled = False
    else:
        rig.worker.config.live_profile_ack = "unqualified"
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == code
    assert rig.events == []


def test_tv_entry_without_open_does_not_require_or_emit_an_activation_callback(rig):
    # Catches inventing Open/activation merely because TV entry was authorized.
    rig.run(clear=False, opened=False, on_activation_step=None)

    assert rig.entries == [("sonyliv", 18, 100.0)]
    assert rig.dispatch_trace() == ["gate:select_target", "OK"]
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == [2.0]


def test_scope_cancellation_after_entry_stops_before_target_row_movement(rig):
    # Catches carrying the entry callback's earlier ownership across slow proof.
    rig.cancel_at_ownership = 2
    with pytest.raises(asyncio.CancelledError):
        rig.run()

    assert len(rig.entries) == 1
    assert [event[0] for event in rig.events] == ["ownership", "invalidate", "entry", "ownership"]
    assert rig.inputs() == [] and rig.gates == []
