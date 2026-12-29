"""Current TV ownership survives preparation only at the real tap boundary."""

import asyncio
from importlib import import_module
from unittest.mock import patch

import pytest

from tests.test_jio_tv_app_entry import TvEntryRig


class NavigationDispatchRig(TvEntryRig):
    """Only external preparation/time/transport effects are synthetic."""

    def __init__(self, api):
        super().__init__(api)
        self.owner_live = True
        self.owner_receipt = None
        self.owner_denial = False
        self.revoke_on = None
        self.revoke_during_rows = False
        self.revoke_action = None
        self.revoke_wait = None

    def revoke(self, boundary):
        self.owner_live = False
        self.events.append(("revoked", boundary))

    def ownership(self):
        super().ownership()
        if self.owner_live:
            return self.owner_receipt
        if isinstance(self.owner_denial, BaseException):
            raise self.owner_denial
        return self.owner_denial

    def screen_size(self):
        size = super().screen_size()
        if self.revoke_on == ("size", len(self.inputs()) + 1):
            self.revoke("size")
        return size

    def foreground(self, package):
        super().foreground(package)
        if self.revoke_on == ("foreground", len(self.inputs()) + 1):
            self.revoke("foreground")

    def rows(self, key, count, *, expected_package, delay_ms, before_dispatch=None):
        # This is the finite external row port. The transport suite covers its
        # real native script; here preparation may lose ownership before launch.
        self.events.append(("row-prepare",))
        self.now += 0.07
        if self.revoke_during_rows:
            self.revoke("rows")
        super().rows(key, count, expected_package=expected_package, delay_ms=delay_ms,
                     before_dispatch=before_dispatch)

    def gate(self, *, target_app, action, after):
        receipt = super().gate(target_app=target_app, action=action, after=after)
        self.now += 0.31
        if action == self.revoke_action:
            self.revoke("app-proof")
        return receipt

    def sleep(self, seconds):
        super().sleep(seconds)
        if seconds == self.revoke_wait:
            self.revoke("wait")


@pytest.fixture
def rig(monkeypatch):
    # Never load local worker credentials or use a phone/OBS/provider boundary.
    with patch("dotenv.load_dotenv", return_value=False):
        api = import_module("workers.jio_stb_worker")
    value = NavigationDispatchRig(api)
    monkeypatch.setattr(api, "time", value)
    return value


def test_tv_row_owner_is_rechecked_after_slow_preparation_before_any_movement(rig):
    # Catches retaining the pre-entry owner check through a slow row launch.
    rig.revoke_during_rows = True

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert not [event for event in rig.events if event[0] == "rows"]
    assert rig.inputs() == [] and rig.gates == []
    assert rig.events.count(("activation",)) == 0


@pytest.mark.parametrize("boundary,target,postclear,tap_number,prefix,receipts", [
    ("size", "sonyliv", False, 2, ["OK"], 0),
    ("foreground", "sonyliv", False, 4, ["OK", "DOWN", "OK"], 0),
    ("size", "sonyliv", False, 6, ["OK", "DOWN", "OK", "UP", "OK"], 0),
    ("foreground", "sonyliv", False, 10,
     ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK", "BACK", "BACK"], 1),
    ("size", "sonyliv", False, 8,
     ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK"], 1),
    ("foreground", "jiohotstar", True, 8,
     ["OK", "UP", "OK", "OK", "OK", "BACK", "BACK"], 1),
    ("size", "jiohotstar", True, 10,
     ["OK", "UP", "OK", "OK", "OK", "BACK", "BACK", "DOWN", "OK"], 1),
    ("foreground", "sonyliv", False, 11,
     ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK", "BACK", "BACK", "OK"], 1),
], ids=["clear-down", "confirm-up", "open-up", "postopen-ok", "postopen-back",
        "postclear-down", "postclear-up", "final-exit"])
def test_lost_owner_during_key_preparation_blocks_that_input_and_all_later_input(
    rig, boundary, target, postclear, tap_number, prefix, receipts,
):
    # Catches an unguarded movement/cleanup tap, or a fence checked before slow
    # size/foreground work. A delivered Open receipt survives later cleanup HOLD.
    rig.worker.config.stb_hotstar_post_clear_enabled = postclear
    rig.revoke_on = (boundary, tap_number)

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(target)

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == prefix
    assert rig.events.count(("activation",)) == receipts


def test_successful_but_slow_app_proof_cannot_authorize_open_after_owner_revocation(rig):
    # Catches checking ownership only before an app-specific proof that later
    # returns True after its job/device owner has already changed.
    rig.revoke_action = "open"

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP"]
    assert [gate[1] for gate in rig.gates] == ["select_target", "clear_data", "confirm_clear", "open"]
    assert rig.events.count(("activation",)) == 0


@pytest.mark.parametrize("denial", [False, 1, RuntimeError("private-job-owner-context")],
                         ids=["false", "truthy-integer", "private-error"])
def test_final_owner_check_is_strict_and_private_failures_are_sanitized(rig, denial):
    # Catches accepting a truthy owner receipt, exposing its exception, or only
    # discovering the denial after the app-selection input has been emitted.
    rig.owner_denial = denial
    rig.revoke_on = ("foreground", 1)

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert "private" not in str(caught.value)
    if isinstance(denial, Exception):
        assert caught.value.__suppress_context__ is True
    assert rig.inputs() == []
    assert rig.events.count(("activation",)) == 0


def test_owner_cancellation_at_final_dispatch_propagates_without_input_or_receipt(rig):
    # Catches swallowing scope cancellation or allowing a tap before observing it.
    rig.owner_denial = asyncio.CancelledError()
    rig.revoke_on = ("size", 1)

    with pytest.raises(asyncio.CancelledError):
        rig.run()

    assert rig.inputs() == []
    assert rig.events.count(("activation",)) == 0


def test_live_owner_does_not_replace_the_existing_app_specific_open_proof(rig):
    # Catches treating a good owner fence as sufficient permission for Open.
    rig.deny_action = "open"

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP"]
    assert [gate[1] for gate in rig.gates] == ["select_target", "clear_data", "confirm_clear", "open"]
    assert rig.events.count(("activation",)) == 0


@pytest.mark.parametrize("owner_receipt", [None, True], ids=["legacy-none", "literal-true"])
def test_owner_success_contract_preserves_real_keys_app_gates_waits_and_open_receipt(rig, owner_receipt):
    # Catches rejecting the existing None owner contract, attaching an input
    # guard to WAIT (the real remote rejects that), or losing existing app proof.
    rig.owner_receipt = owner_receipt

    rig.run()

    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK", "BACK", "BACK", "OK", "BACK"]
    assert [gate[1] for gate in rig.gates] == ["select_target", "clear_data", "confirm_clear", "open"]
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == [2.0, 0.75, 0.816, 10.0]
    trace = rig.dispatch_trace()
    assert trace[trace.index("activation") - 2:trace.index("activation") + 2] == ["gate:open", "OK", "activation", "BACK"]
    assert rig.events.count(("activation",)) == 1


def test_owner_revoked_during_wait_blocks_next_input_without_undoing_open_receipt(rig):
    # Catches treating a non-input transition wait as permission for the next key.
    rig.revoke_wait = 10.0

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK"]
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == [2.0, 0.75, 0.816, 10.0]
    assert rig.events.count(("activation",)) == 1


def test_owner_revoked_at_open_receipt_stops_before_postopen_wait(rig):
    # Catches skipping the owner check merely because the next step is WAIT.
    def activate_then_revoke():
        rig.activate()
        rig.revoke("activation")

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(on_activation_step=activate_then_revoke)

    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK"]
    assert [seconds for seconds in rig.sleeps if seconds != 0.062] == [2.0, 0.75, 0.816]
    assert rig.events.count(("activation",)) == 1
