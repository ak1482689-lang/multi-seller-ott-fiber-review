"""Fresh app evidence through real finite rows and actual ADB final taps."""

import asyncio
from importlib import import_module
from types import MethodType
from unittest.mock import patch

import pytest

from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest fixture export.
)
from tests.test_jio_tv_navigation_dispatch import NavigationDispatchRig
from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_scene import PhoneEvidence, TvScene


class ProofDispatchRig(NavigationDispatchRig):
    def __init__(self, api, scope):
        super().__init__(api)
        self.scope = scope
        self.proofs = []
        self.view_page, self.view_focus, self.selected = "applications_list", "aha", None
        self.proof_override = None
        self.age_after_proof = None
        self.pending_age = False
        self.row_count = None
        self.worker.device.remote_repeat = MethodType(api.AdbDevice.remote_repeat, self.worker.device)
        self.worker.device._remote_script_support_ready = True
        self.worker.device.soft_keyboard_visible = lambda: False
        self.worker.device.run = self.push

    def push(self, *args, timeout):
        from pathlib import Path

        assert args[0] == "push" and timeout == 15
        self.row_count = Path(args[1]).read_text(encoding="ascii").count("Tap(")
        self.events.append(("upload",))
        self.now += 0.8
        return ""

    def shell(self, *args, timeout=30):
        if args[:2] == ("rm", "-f"):
            self.events.append(("remove",))
            return ""
        if args[:4] == ("toybox", "timeout", "-s", "KILL"):
            assert self.row_count == 18
            self.events.append(("rows", "DOWN", 18))
            self.view_page, self.view_focus, self.selected = "applications_list", "app_row", "sonyliv"
            self.now += 0.3
            self.movement_end = self.now
            return ("Events injected: 72\n"
                    ":Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n"
                    "// Monkey finished")
        result = super().shell(*args, timeout=timeout)
        key = self.inputs()[-1]
        transitions = {
            ("applications_list", "app_row", "OK"): ("app_info", "open"),
            ("app_info", "open", "DOWN"): ("app_info", "clear_data"),
            ("app_info", "clear_data", "OK"): ("clear_data_confirm", "cancel"),
            ("clear_data_confirm", "cancel", "UP"): ("clear_data_confirm", "confirm_clear"),
            ("clear_data_confirm", "confirm_clear", "OK"): ("app_info", "clear_data"),
            ("app_info", "clear_data", "UP"): ("app_info", "open"),
            ("app_info", "open", "UP"): ("app_info", "open"),
            ("app_info", "open", "OK"): ("launched", "unknown"),
        }
        self.view_page, self.view_focus = transitions.get(
            (self.view_page, self.view_focus, key), (self.view_page, self.view_focus))
        return result

    def ownership(self):
        result = super().ownership()
        if self.pending_age:
            self.pending_age = False
            self.now += 3
        return result

    def produce(self, *, target_app, action, after):
        module = import_module("workers.jio_tv_app_proof")
        self.events.append(("proof", action))
        start = self.now
        sequence = len(self.proofs) + 1
        identity = self.scope._metadata["tv_apps_checkpoint"]
        before = PhoneEvidence(identity["phone_session"], identity["context"], sequence * 2 - 1,
                               start + .01, start + .02, True, True, False)
        phone = PhoneEvidence(identity["phone_session"], identity["context"], sequence * 2,
                              start + .05, start + .06, True, True, False)
        native = (TvLocation("applications_list", "aha", aha_ready=True)
                  if self.view_focus == "aha" else TvLocation("applications_list")
                  if self.view_page == "applications_list" else TvLocation())
        scene = TvScene(identity["source_session"], identity["source_uuid"], identity["context"],
                        sequence, start + .03, start + .04, start + .07, phone, before,
                        native, TvReadout(tv_keyboard=False))
        self.now = start + .08
        view = module.TvAppView(identity["qualification_id"], self.view_page, self.view_focus, self.selected)
        proof = module.TvAppDispatchProof.from_scene(self.scope, scene, view, action=action)
        self.proofs.append((target_app, action, after, start))
        if action == self.age_after_proof:
            self.pending_age = True
        if self.proof_override is not None:
            return self.proof_override(proof, action)
        return proof

    def run(self, **changes):
        options = {"before_tv_dispatch": self.produce, **changes}
        super().run(**options)


@pytest.fixture
def rig(monkeypatch, activation_env):
    with patch("dotenv.load_dotenv", return_value=False):
        api = import_module("workers.jio_stb_worker")
    scope = import_module("workers.jio_tv_activation_intent").TvActivationScope.from_job(
        activation_env[2], activation_env[3])
    value = ProofDispatchRig(api, scope)
    monkeypatch.setattr(api, "time", value)
    return value


def test_actual_native_rows_and_each_sensitive_ok_get_fresh_bound_proof_after_preparation(rig):
    # Catches using only the early Apps callback or reusing an old app proof.
    rig.run()
    assert [item[1] for item in rig.proofs] == [
        "navigate_rows", "select_target", "clear_data", "confirm_clear", "open",
    ]
    rows = rig.events.index(("rows", "DOWN", 18))
    upload = rig.events.index(("upload",))
    proof = rig.events.index(("proof", "navigate_rows"))
    assert upload < proof < rows
    assert rig.events[proof + 1][0] == "ownership"
    assert all(after < started for _, _, after, started in rig.proofs)
    assert rig.inputs() == ["OK", "DOWN", "OK", "UP", "OK", "UP", "OK", "BACK", "BACK", "OK", "BACK"]
    assert rig.events.count(("activation",)) == 1


@pytest.mark.parametrize("action,prefix", [
    ("navigate_rows", []), ("select_target", []),
    ("open", ["OK", "DOWN", "OK", "UP", "OK", "UP"]),
])
def test_original_proof_aged_by_final_owner_io_blocks_input_not_relabels_time(rig, action, prefix):
    # Catches checking freshness before a potentially slow last ownership read.
    rig.age_after_proof = action
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()
    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == prefix
    assert rig.events.count(("activation",)) == 0
    if action == "navigate_rows":
        assert ("rows", "DOWN", 18) not in rig.events


@pytest.mark.parametrize("receipt", [False, None, True, 1])
def test_typed_dispatch_hook_does_not_accept_boolean_or_missing_proof(rig, receipt):
    # Catches replacing current qualified evidence with mere truthiness.
    rig.proof_override = lambda proof, action: receipt
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run()
    assert caught.value.code == "app_action_unverified"
    assert not rig.inputs() and ("rows", "DOWN", 18) not in rig.events


def test_wrong_selected_app_is_stopped_before_app_selection_or_clear(rig):
    # Catches treating the row-count ACK as proof that Sony rather than Zee5 was selected.
    produce = rig.produce

    def wrong(*, target_app, action, after):
        if action == "select_target":
            rig.selected = "zee5"
        return produce(target_app=target_app, action=action, after=after)

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(before_tv_dispatch=wrong)
    assert caught.value.code == "app_action_unverified"
    assert rig.inputs() == [] and rig.events.count(("activation",)) == 0


def test_proof_hook_exception_is_private_and_never_falls_back(rig):
    # Catches broad exception fallback or private native proof text disclosure.
    def fail(**kwargs):
        raise RuntimeError("PRIVATE-SOURCE-IDENTITY")

    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(before_tv_dispatch=fail)
    assert caught.value.code == "app_action_unverified"
    assert "PRIVATE" not in str(caught.value)
    assert not rig.inputs() and ("rows", "DOWN", 18) not in rig.events


@pytest.mark.parametrize("problem", ["unsupported", "oversized", "push-failed"])
def test_single_start_proof_never_authorizes_fallback_rows_or_multiple_chunks(rig, problem):
    # Catches using one Apps/Aha observation after relative focus already moved.
    if problem == "unsupported":
        rig.worker.device._remote_script_support_ready = False
    elif problem == "oversized":
        rig.worker.config.row_step_delay_ms = 1000
    else:
        def fail(*args, **kwargs):
            raise rig.api.WorkerError("adb_timeout", "PRIVATE-UPLOAD")
        rig.worker.device.run = fail
    with pytest.raises(rig.api.WorkerError):
        rig.run()
    assert rig.inputs() == [] and ("rows", "DOWN", 18) not in rig.events
    assert rig.events.count(("activation",)) == 0


@pytest.mark.parametrize("changes", [
    {"before_tv_navigation": None}, {"before_tv_dispatch": True},
])
def test_new_hook_requires_explicit_tv_entry_and_callable_producer_before_effects(rig, changes):
    # Catches enabling the new hook on legacy prep, or validating it too late.
    with pytest.raises(rig.api.WorkerError) as caught:
        rig.run(**changes)
    assert caught.value.code == "app_action_unverified"
    assert rig.events == []


def test_cancelled_proof_acquisition_propagates_without_native_launch_or_fallback(rig):
    # Catches swallowing a control cancellation at the prepared native boundary.
    def cancelled(**kwargs):
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        rig.run(before_tv_dispatch=cancelled)
    assert not rig.inputs() and ("rows", "DOWN", 18) not in rig.events
    assert rig.events.count(("activation",)) == 0
