"""Pure app-dispatch evidence from cloned real Apps lineage, always offline."""

from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
from importlib import import_module

import pytest

from tests.test_jio_tv_activation_intent import (
    activation_env as activation_env,  # noqa: PLC0414 -- pytest transitive fixture.
)
from tests.test_jio_tv_activation_intent import (
    binding_template as binding_template,  # noqa: PLC0414 -- pytest transitive fixture.
)
from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_scene import PhoneEvidence, TvScene


def api():
    return import_module("workers.jio_tv_app_proof")


@pytest.fixture
def activation_scope(activation_env):
    _, _, journal, job = activation_env
    return import_module("workers.jio_tv_activation_intent").TvActivationScope.from_job(journal, job)


def paired_scene(*, native=None):
    before = PhoneEvidence("phone-session", "attempt", 1, 101.01, 101.02, True, True, False)
    following = PhoneEvidence("phone-session", "attempt", 2, 101.05, 101.06, True, True, False)
    return TvScene("obs-session", "source-uuid", "attempt", 1, 101.03, 101.04, 101.10,
                   following, before, native or TvLocation(), TvReadout(tv_keyboard=False))


def open_view():
    return api().TvAppView("qualification-A", page="app_info", focus="open", target_app="sonyliv")


def require_proof(scope, *, scene=None, view=None, action="open", target_app="sonyliv",
                  after=101.0, now=101.5):
    proof = api().TvAppDispatchProof.from_scene(
        scope, paired_scene() if scene is None else scene,
        open_view() if view is None else view, action=action)
    return proof.require_current(target_app=target_app, action=action, after=after, now=now)


def changed_scene(scene, field, value):
    if "." not in field:
        return replace(scene, **{field: value})
    parent, child = field.split(".")
    return replace(scene, **{parent: replace(getattr(scene, parent), **{child: value})})


@pytest.mark.parametrize("action,page,focus,target,native", [
    ("navigate_rows", "applications_list", "aha", None,
     TvLocation("applications_list", "aha", aha_ready=True)),
    ("select_target", "applications_list", "app_row", "sonyliv",
     TvLocation("applications_list", "unknown", aha_ready=False)),
    ("clear_data", "app_info", "clear_data", "sonyliv", TvLocation()),
    ("post_clear_data", "app_info", "clear_data", "sonyliv", TvLocation()),
    ("confirm_clear", "clear_data_confirm", "confirm_clear", "sonyliv", TvLocation()),
    ("post_confirm_clear", "clear_data_confirm", "confirm_clear", "sonyliv", TvLocation()),
    ("open", "app_info", "open", "sonyliv", TvLocation()),
])
def test_fresh_separately_qualified_stage_allows_only_its_bound_action(
        activation_scope, action, page, focus, target, native):
    # Catches missing stages or substituting an action expectation for real view data.
    view = api().TvAppView("qualification-A", page=page, focus=focus, target_app=target)
    assert require_proof(activation_scope, scene=paired_scene(native=native),
                         view=view, action=action) is None


def test_fresh_same_app_open_proof_allows_dispatch_without_observation(activation_scope):
    # Initial missing-module RED: a valid independent AppInfo/Open observation.
    assert require_proof(activation_scope) is None


def test_unqualified_default_view_does_not_borrow_known_native_apps_stage(activation_scope):
    # Catches favorable defaults inferred from a native Applications/Aha picture.
    view = api().TvAppView("qualification-A")
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=paired_scene(native=TvLocation(
            "applications_list", "aha", aha_ready=True)), view=view, action="navigate_rows")


@pytest.mark.parametrize("action,view,native", [
    ("open", ("app_info", "clear_data", "sonyliv"), TvLocation()),
    ("clear_data", ("clear_data_confirm", "confirm_clear", "sonyliv"), TvLocation()),
    ("confirm_clear", ("app_info", "clear_data", "sonyliv"), TvLocation()),
    ("navigate_rows", ("applications_list", "aha", "sonyliv"),
     TvLocation("applications_list", "aha", aha_ready=True)),
    ("select_target", ("applications_list", "aha", "sonyliv"),
     TvLocation("applications_list", "unknown", aha_ready=False)),
    ("select_target", ("applications_list", "app_row", "sonyliv"),
     TvLocation("applications_list", "aha", aha_ready=True)),
    ("open", ("app_info", "open", "sonyliv"), TvLocation("myjio_home", "home")),
])
def test_wrong_view_stage_or_contradictory_native_location_holds(
        activation_scope, action, view, native):
    # Catches replacing current stage/focus/target evidence with the expected action.
    page, focus, target = view
    candidate = api().TvAppView("qualification-A", page=page, focus=focus, target_app=target)
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=paired_scene(native=native), view=candidate, action=action)


@pytest.mark.parametrize("target", ["zee5", "SonyLiv", True])
def test_requested_target_cannot_replace_canonical_original_target(activation_scope, target):
    # Catches authorizing another app or coercing a noncanonical target name.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, target_app=target)


def test_view_cannot_select_an_app_other_than_original_scope(activation_scope):
    # Catches trusting a qualified-looking view while ignoring original Apps policy.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, view=replace(open_view(), target_app="zee5"), target_app="zee5")


@pytest.mark.parametrize("action", ["clear_data", "OPEN", True])
def test_open_proof_cannot_be_reused_for_another_action(activation_scope, action):
    # Catches replaying stage evidence under a different action or coercing its type.
    proof = api().TvAppDispatchProof.from_scene(activation_scope, paired_scene(), open_view(), action="open")
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        proof.require_current(target_app="sonyliv", action=action, after=101.0, now=101.5)


@pytest.mark.parametrize("field,value", [
    ("source_session", "another-obs-session"), ("source_uuid", "another-source"),
    ("context", "another-context"), ("phone_before.source_session", "another-phone-session"),
    ("phone.source_session", "another-phone-session"), ("phone_before.context", "another-context"),
    ("phone.context", "another-context"),
])
def test_original_scene_and_both_phone_identities_are_bound(activation_scope, field, value):
    # Catches checking only the latest sample or comparing the scene to itself.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=changed_scene(paired_scene(), field, value))


def test_qualified_view_must_match_original_scope_qualification(activation_scope):
    # Catches borrowing a view from a separately qualified but different source scope.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, view=replace(open_view(), qualification_id="qualification-B"))


@pytest.mark.parametrize("field,value", [
    ("tv_qualification_id", "qualification-B"), ("target_app", "zee5"),
    ("number_backend", "adb"),
])
def test_inconsistent_scope_metadata_cannot_override_original_apps_binding(
        activation_scope, field, value):
    # Catches trusting current scalar policy over the original sealed Apps binding.
    metadata = deepcopy(activation_scope._metadata)
    metadata[field] = value
    candidate = replace(activation_scope, _metadata=metadata)
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(candidate)


@pytest.mark.parametrize("field,value,action,focus", [
    ("clear_app_data", False, "clear_data", "clear_data"),
    ("open_app", False, "open", "open"),
    ("clear_app_data", 1, "clear_data", "clear_data"),
])
def test_original_options_must_explicitly_allow_the_sensitive_action(
        activation_scope, field, value, action, focus):
    # Catches ignoring disabled options or accepting integer truthiness as consent.
    metadata = deepcopy(activation_scope._metadata)
    metadata[field] = value
    metadata["tv_apps_checkpoint"]["activation_binding"][field] = value
    candidate = replace(activation_scope, _metadata=metadata)
    view = api().TvAppView("qualification-A", page="app_info", focus=focus, target_app="sonyliv")
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(candidate, view=view, action=action)


def test_top_level_clear_option_cannot_override_original_sealed_option(activation_scope):
    # Catches trusting a mutable top-level flag over the original Apps policy.
    metadata = deepcopy(activation_scope._metadata)
    metadata["tv_apps_checkpoint"]["activation_binding"]["clear_app_data"] = False
    candidate = replace(activation_scope, _metadata=metadata)
    view = api().TvAppView("qualification-A", page="app_info", focus="clear_data", target_app="sonyliv")
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(candidate, view=view, action="clear_data")


@pytest.mark.parametrize("field,value", [
    ("phone_before.keyboard", None), ("phone.keyboard", True),
    ("phone_before.keyboard", 0), ("phone_before.unlocked", False),
    ("phone.foreground", False), ("phone.unlocked", 1),
])
def test_paired_phone_samples_require_literal_closed_unlocked_foreground_layers(
        activation_scope, field, value):
    # Catches unknown/open keyboards, unlocked/foreground omission, and Boolean coercion.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=changed_scene(paired_scene(), field, value))


@pytest.mark.parametrize("patch", [
    {"tv_keyboard": None}, {"tv_keyboard": True}, {"tv_keyboard": 0},
    {"page": "number", "focus": "keypad:0"}, {"outcome": "loading"},
    {"entry_digits": "9000100004"}, {"resend_enabled": False},
])
def test_tv_readout_is_exact_closed_keyboard_without_an_editor_or_outcome(activation_scope, patch):
    # Catches treating OCR silence, mixed editor evidence, or integer False as closed.
    scene = replace(paired_scene(), editor=TvReadout(**{"tv_keyboard": False, **patch}))
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=scene)


@pytest.mark.parametrize("field,value", [
    ("phone_before.captured_at", 101.0), ("started_at", 101.01),
    ("captured_at", 101.02), ("phone.started_at", 101.03),
    ("phone.captured_at", 101.04), ("observed_at", 101.05),
])
def test_original_sample_acquisition_order_cannot_be_relabelled_as_fresh(
        activation_scope, field, value):
    # Catches accepting overlapping/reversed original phone-before, TV, phone-after times.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=changed_scene(paired_scene(), field, value))


@pytest.mark.parametrize("after,now", [
    (101.01, 101.5), (101.025, 101.5), (101.0, 101.05), (101.0, 103.01001),
])
def test_causal_watermark_future_evidence_and_total_age_are_checked_at_dispatch(
        activation_scope, after, now):
    # Catches checking only TV acquisition, completion age, or the producer's old now.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, after=after, now=now)


def test_total_age_is_measured_from_earliest_phone_acquisition_including_boundary(activation_scope):
    # Catches a strict-less-than boundary and freshness measured only from the TV.
    assert require_proof(activation_scope, now=103.01) is None
    old_before = changed_scene(paired_scene(), "phone_before.started_at", 100.05)
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=old_before, after=100.0, now=102.1)


@pytest.mark.parametrize("field,value", [
    ("started_at", True), ("captured_at", float("nan")),
    ("observed_at", float("inf")), ("phone_before.started_at", "101.01"),
])
def test_original_timestamps_require_finite_numbers_not_coercible_scalars(
        activation_scope, field, value):
    # Catches arithmetic/coercion accepting Boolean, textual, NaN, or infinite timestamps.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=changed_scene(paired_scene(), field, value))


@pytest.mark.parametrize("after,now", [(True, 101.5), (101.0, float("nan")), (101.0, "101.5")])
def test_caller_dispatch_times_are_strict_finite_numbers(activation_scope, after, now):
    # Catches coercing consumer clock values even if original evidence is well typed.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, after=after, now=now)


@pytest.mark.parametrize("field,value", [
    ("sequence", True), ("sequence", 0), ("phone_before.sequence", 1.0),
    ("phone.sequence", 1), ("phone.sequence", True),
])
def test_original_sequence_numbers_are_positive_strict_and_phone_pair_advances(
        activation_scope, field, value):
    # Catches bool/int equality, nonpositive sequences, or duplicate phone samples.
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        require_proof(activation_scope, scene=changed_scene(paired_scene(), field, value))


def test_proof_snapshots_original_scope_metadata_instead_of_following_caller_mutation(activation_scope):
    # Catches keeping references to nested mutable original scope metadata.
    proof = api().TvAppDispatchProof.from_scene(activation_scope, paired_scene(), open_view(), action="open")
    activation_scope._metadata["target_app"] = "zee5"
    activation_scope._metadata["tv_apps_checkpoint"]["source_uuid"] = "another-source"
    assert proof.require_current(target_app="sonyliv", action="open", after=101.0, now=101.5) is None
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$"):
        proof.require_current(target_app="zee5", action="open", after=101.0, now=101.5)


def test_view_is_frozen_and_proof_reprs_hide_original_identity(activation_scope):
    # Catches writable qualified view fields and accidental repr disclosure of lineage.
    view = open_view()
    proof = api().TvAppDispatchProof.from_scene(activation_scope, paired_scene(), view, action="open")
    with pytest.raises(FrozenInstanceError):
        view.focus = "clear_data"
    shown = repr(view) + repr(proof)
    for private in ("qualification-A", "obs-session", "source-uuid", "phone-session",
                    "attempt", "job-synthetic", "device-A", "worker-A"):
        assert private not in shown


def test_malformed_private_data_has_one_fixed_sanitized_error(activation_scope):
    # Catches leaking a malformed source/view in exceptions or exposing parser errors.
    scene = replace(paired_scene(), source_uuid={"PRIVATE-SOURCE": "9000100004"})
    with pytest.raises(api().TvAppProofError, match="^app_action_unverified$") as caught:
        require_proof(activation_scope, scene=scene)
    assert caught.value.code == "app_action_unverified"
    assert "PRIVATE" not in repr(caught.value) and "9000100004" not in repr(caught.value)


def test_pure_proof_never_reads_storage_observes_or_dispatches_input(
        activation_scope, activation_env, monkeypatch):
    # Catches hidden IO/refresh/input in the proof, which can only consume supplied facts.
    database, device, journal, _ = activation_env
    before = ([list(database[name].find()) for name in ("jobs", "leases", "intents")],
              list(device.keys), list(device.reads))

    def forbidden(*args, **kwargs):
        pytest.fail("pure app proof reached an observation, storage, or input boundary")

    with monkeypatch.context() as patch:
        for collection in (journal._jobs, journal._leases, journal._intents):
            for name in ("find_one", "insert_one", "update_one", "find_one_and_update"):
                patch.setattr(collection, name, forbidden)
        patch.setattr(journal, "require_owned", forbidden)
        patch.setattr(import_module("workers.jio_tv_scene").TvSceneObserver, "observe", forbidden)
        patch.setattr(import_module("workers.jio_tv_input").TvKeyTransport, "send", forbidden)
        assert require_proof(activation_scope) is None
    assert ([list(database[name].find()) for name in ("jobs", "leases", "intents")],
            device.keys, device.reads) == before
