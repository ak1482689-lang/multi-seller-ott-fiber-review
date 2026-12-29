"""Pure final-dispatch validation of separately qualified paired app evidence.

No decoder, observation, DB, clock or input port. A trusted producer must obtain
the view from the SAME original scene. This type does not qualify that producer,
prove live video or grant a durable activation reservation/replay permission.
"""

import math
from copy import deepcopy
from dataclasses import dataclass, field

from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_scene import PhoneEvidence, TvScene
from workers.jio_tv_freshness import seal_freshness,freshness_limit,scene_freshness


class TvAppProofError(RuntimeError):
    def __init__(self):
        self.code = "app_action_unverified"
        super().__init__(self.code)


_ACTIONS = {
    "navigate_rows": ("applications_list", "aha"),
    "select_target": ("applications_list", "app_row"),
    "clear_data": ("app_info", "clear_data"),
    "post_clear_data": ("app_info", "clear_data"),
    "confirm_clear": ("clear_data_confirm", "confirm_clear"),
    "post_confirm_clear": ("clear_data_confirm", "confirm_clear"),
    "open": ("app_info", "open"),
}
_APPS = frozenset(("hoichoi", "jiohotstar", "sonyliv", "zee5"))
_IDENTITY = ("qualification_id", "source_session", "source_uuid", "phone_session", "context")


def _name(value):
    return type(value) is str and 1 <= len(value) <= 160


def _finite(value):
    return type(value) in {int, float} and math.isfinite(value)


@dataclass(frozen=True)
class TvAppView:
    qualification_id: str = field(repr=False)
    page: str = "unknown"
    focus: str = "unknown"
    target_app: str | None = None


@dataclass(frozen=True)
class TvOwnerActivationCheckpoint:
    """NEW owner-maintenance binding, not a relabelled OTP/Apps receipt.

    A trusted caller must independently journal the owner's exact request and
    retain fresh physical/job/source guards through the finite native executor.
    This immutable value alone grants no input or production-queue admission.
    """
    identity: dict = field(repr=False)
    request_id: str = field(repr=False)
    device_id: str = field(repr=False)
    owner: str = field(repr=False)
    fence: int = field(repr=False)
    target_app: str
    clear_data: bool = True
    open_app: bool = True

    def require_valid(self):
        if (type(self.identity) is not dict or set(self.identity) != set(_IDENTITY)
                or any(not _name(value) for value in self.identity.values())
                or any(not _name(value) for value in (self.request_id,self.device_id,self.owner))
                or type(self.fence) is not int or self.fence < 1
                or type(self.target_app) is not str or self.target_app not in _APPS
                or type(self.clear_data) is not bool or type(self.open_app) is not bool):
            raise TvAppProofError()


@dataclass(frozen=True)
class TvAppDispatchProof:
    _identity: dict = field(repr=False)
    _target: str = field(repr=False)
    _action: str = field(repr=False)
    _scene: TvScene = field(repr=False)
    _view: TvAppView = field(repr=False)
    _clear_data: bool = field(repr=False)
    _open_app: bool = field(repr=False)
    _freshness_policy:object=field(default=None,repr=False)
    _freshness_seal:object=field(default=None,repr=False)

    @classmethod
    def from_owner_checkpoint(cls, checkpoint, scene, view, *, action, freshness_policy=None):
        """Pure NEW maintenance evidence; never rewrites original Apps history."""
        try:
            if type(checkpoint) is not TvOwnerActivationCheckpoint:
                raise ValueError
            checkpoint.require_valid()
            if type(scene) is not TvScene or type(view) is not TvAppView:
                raise ValueError
            seal=seal_freshness(freshness_policy,qualification_id=checkpoint.identity['qualification_id'])
            if scene.freshness_policy is not freshness_policy:
                raise ValueError
            return cls(deepcopy(checkpoint.identity), checkpoint.target_app, action,
                deepcopy(scene), deepcopy(view), checkpoint.clear_data, checkpoint.open_app,
                freshness_policy, seal)
        except Exception:
            raise TvAppProofError() from None

    @classmethod
    def from_scene(cls, scope, scene, view, *, action,freshness_policy=None):
        try:
            if (not isinstance(scope, TvActivationScope) or type(scope._metadata) is not dict
                    or type(scene) is not TvScene or type(view) is not TvAppView):
                raise TypeError
            metadata = scope._metadata
            fact = metadata["tv_apps_checkpoint"]
            binding = fact.get("activation_binding") if type(fact) is dict else None
            if (type(metadata.get("number_backend")) is not str or metadata["number_backend"] != "tv"
                    or type(metadata.get("state")) is not str or metadata["state"] != "ready_stb"
                    or type(fact) is not dict or any(not _name(fact.get(key)) for key in _IDENTITY)
                    or type(binding) is not dict
                    or type(fact.get("schema")) is not int or fact["schema"] != 2
                    or any(type(binding.get(key)) is not type(metadata.get(key))
                           or binding.get(key) != metadata.get(key)
                           for key in ("target_app", "clear_app_data", "open_app", "number_backend"))
                    or fact["qualification_id"] != metadata["tv_qualification_id"]
                    or type(metadata.get("target_app")) is not str or metadata["target_app"] not in _APPS
                    or any(type(metadata.get(key)) is not bool for key in ("clear_app_data", "open_app"))):
                raise ValueError
            seal=seal_freshness(freshness_policy,qualification_id=fact['qualification_id'])
            if scene.freshness_policy is not freshness_policy:raise ValueError
            return cls({key: deepcopy(fact[key]) for key in _IDENTITY}, metadata["target_app"],
                       action, deepcopy(scene), deepcopy(view), metadata["clear_app_data"], metadata["open_app"],
                       freshness_policy,seal)
        except Exception:  # noqa: BLE001 -- no source/account/private metadata in errors.
            raise TvAppProofError() from None

    def require_current(self, *, target_app, action, after, now):
        """Pure check AFTER last ownership IO, without refreshing any timestamp."""
        try:
            identity, scene, view = self._identity, self._scene, self._view
            limit=freshness_limit(self._freshness_policy,self._freshness_seal,
                qualification_id=identity['qualification_id'])
            if (type(identity) is not dict or set(identity) != set(_IDENTITY)
                    or any(not _name(identity[key]) for key in _IDENTITY)
                    or type(action) is not str or action not in _ACTIONS or action != self._action
                    or type(self._clear_data) is not bool or type(self._open_app) is not bool
                    or (action in {"clear_data", "confirm_clear", "post_clear_data", "post_confirm_clear"}
                        and not self._clear_data)
                    or (action == "open" and not self._open_app)
                    or type(target_app) is not str or target_app not in _APPS or target_app != self._target
                    or type(scene) is not TvScene or type(view) is not TvAppView
                    or not _finite(after) or not _finite(now) or after >= now
                    or view.qualification_id != identity["qualification_id"]
                    or type(view.qualification_id) is not str
                    or type(view.page) is not str or type(view.focus) is not str
                    or (view.page, view.focus) != _ACTIONS[action]
                    or (view.target_app is not None if action == "navigate_rows"
                        else type(view.target_app) is not str or view.target_app != target_app)):
                raise ValueError
            if (scene.source_session != identity["source_session"] or scene.source_uuid != identity["source_uuid"]
                    or scene.context != identity["context"] or type(scene.sequence) is not int or scene.sequence < 1
                    or type(scene.native) is not TvLocation or type(scene.editor) is not TvReadout
                    or scene.editor != TvReadout(tv_keyboard=False)
                    or scene.editor.tv_keyboard is not False or type(scene.native.aha_ready) is not bool):
                raise ValueError
            expected = (TvLocation("applications_list", "aha", aha_ready=True) if action == "navigate_rows"
                        else TvLocation("applications_list") if action == "select_target" else TvLocation())
            if scene.native != expected:
                raise ValueError
            before, phone = scene.phone_before, scene.phone
            if (any(type(sample) is not PhoneEvidence or sample.source_session != identity["phone_session"]
                    or sample.context != identity["context"] or sample.unlocked is not True
                    or sample.foreground is not True or sample.keyboard is not False
                    or type(sample.sequence) is not int or sample.sequence < 1 for sample in (before, phone))
                    or before.sequence >= phone.sequence):
                raise ValueError
            times = (before.started_at, before.captured_at, scene.started_at, scene.captured_at,
                     phone.started_at, phone.captured_at, scene.observed_at)
            if (any(not _finite(value) for value in times)
                    or not after < before.started_at <= before.captured_at < scene.started_at
                        <= scene.captured_at < phone.started_at <= phone.captured_at <= scene.observed_at <= now
                    or scene.freshness_policy is not self._freshness_policy
                    or now - before.started_at > limit):
                raise ValueError
        except Exception:  # noqa: BLE001 -- pure malformed evidence fails privately and closed.
            raise TvAppProofError() from None
