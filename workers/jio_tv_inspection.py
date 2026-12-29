"""Explicit MyJio menu-only inspection; no number editor, OTP or activation.

Trusted composition MUST reserve each stage durably before invoking its body
and retain the same device/source fence until every native operation drains.
This local flow provides neither that authority nor production queue admission.
"""
from collections.abc import Callable
from dataclasses import dataclass, field, fields
import hashlib
import inspect
import math
import re
import threading

from workers.jio_tv_freshness import seal_freshness, freshness_limit, TvFunctionalTaskWindowPolicy
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator, TvSceneCursor, TvNumberNavigationError
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_phone import PhoneLauncher, PhoneSample, TvHomeSample
from workers.jio_tv_scene import TvScene, PhoneVisualEvidence


class TvInspectionError(RuntimeError):
    def __init__(self, code='tv_inspection_held'):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, repr=False)
class TvInspectionPorts:
    observe_scene: Callable
    observe_phone: Callable
    tap_phone: Callable
    remote: Callable
    phone_from_scene: Callable
    guard: Callable
    clock: Callable
    sleep: Callable
    qualification_id: str
    source_session: str
    source_uuid: str
    phone_session: str
    context: str
    freshness_policy: object = None
    prepare_phone_observation: Callable | None = None
    prepare_scene_observation: Callable | None = None
    wait_for_navigation_transition: bool = False
    refresh_launcher_dispatch: bool = False
    phone_input_origin:Callable | None=field(default=None,repr=False)
    observe_wait_scene:Callable | None=field(default=None,repr=False)
    home_wait_seconds: float = 10.0
    remote_path:Callable | None=field(default=None,repr=False)


@dataclass(frozen=True)
class TvInspectionReceipt:
    state: str
    mobile_revision: str = field(repr=False)
    profile: object = field(repr=False)
    apps: object = field(repr=False)


@dataclass(frozen=True)
class TvInspectionNavigationFailure:
    phase: str
    code: str


_IDENTITY = ('qualification_id', 'source_session', 'source_uuid', 'phone_session', 'context')
_STAGES = frozenset(('launch_myjio', 'inspect_profile', 'return_apps'))
_NAVIGATION_CODES = frozenset(('tv_number_config_invalid', 'tv_number_scene_stale',
    'tv_number_unowned', 'tv_number_scene_unowned', 'tv_number_action_uncertain',
    'tv_number_navigation_busy', 'tv_number_navigation_held', 'tv_number_transition_unconfirmed',
    'tv_number_readback_unconfirmed', 'tv_number_editor_unconfirmed'))


class TvProfileInspectionFlow:
    def __init__(self, *, ports, reserve, mobile_ciphertext, decrypt_mobile):
        if (type(ports) is not TvInspectionPorts or not callable(reserve) or not callable(decrypt_mobile)
                or type(mobile_ciphertext) is not str or not 16 <= len(mobile_ciphertext) <= 8192
                or any(not callable(getattr(ports, key)) for key in (
                    'observe_scene', 'observe_phone', 'tap_phone', 'remote', 'phone_from_scene',
                    'guard', 'clock', 'sleep'))
                or any(type(getattr(ports, key)) is not str or not 1 <= len(getattr(ports, key)) <= 160 for key in _IDENTITY)
                or any(type(getattr(ports, key)) is not bool for key in (
                    'wait_for_navigation_transition', 'refresh_launcher_dispatch'))
                or(ports.phone_input_origin is not None and(not callable(ports.phone_input_origin)
                    or not ports.refresh_launcher_dispatch))
                or(ports.observe_wait_scene is not None and(not callable(ports.observe_wait_scene)
                    or not ports.refresh_launcher_dispatch))
                or any(value is not None and not callable(value) for value in (
                    ports.prepare_phone_observation, ports.prepare_scene_observation))
                or type(ports.home_wait_seconds)not in(int,float)or not math.isfinite(ports.home_wait_seconds)
                or not 0<ports.home_wait_seconds<=30):
            raise TvInspectionError('tv_inspection_config_invalid')
        self._ports, self._reserve, self._cipher, self._decrypt = ports, reserve, mobile_ciphertext, decrypt_mobile
        self._ports_seal = tuple((type(getattr(ports, key.name)), getattr(ports, key.name)) for key in fields(ports))
        self._seal = seal_freshness(ports.freshness_policy, qualification_id=ports.qualification_id)
        self._used, self._active_stage = False, None
        self._lock = threading.Lock()
        self._thread = None
        self._failure = None
        self._navigation_failure = None

    @property
    def last_failure(self):
        return self._failure

    @property
    def navigation_failure(self):
        return self._navigation_failure

    def _navigation(self, phase, body):
        try:
            return body()
        except BaseException as error:
            if self._navigation_failure is None:
                # Capture BEFORE the reservation wraps an error. Fixed codes
                # only: never stringify a provider/DB/native exception, scene,
                # mobile, source identity or credential in diagnostics.
                code = error.code if type(error) is TvNumberNavigationError else None
                self._navigation_failure = TvInspectionNavigationFailure(phase,
                    code if type(code) is str and code in _NAVIGATION_CODES else 'unavailable')
            raise

    def _guard(self):
        if self._ports_seal != tuple((type(getattr(self._ports, key.name)), getattr(self._ports, key.name))
                for key in fields(self._ports)):
            raise TvInspectionError()
        freshness_limit(self._ports.freshness_policy, self._seal, qualification_id=self._ports.qualification_id)
        if threading.current_thread() is not self._thread or self._ports.guard() is not True:
            raise TvInspectionError()
        return True

    def _stage(self, name, body):
        if name not in _STAGES or self._active_stage is not None:
            raise TvInspectionError()
        invoked, active, invalid = False, True, False
        result = None
        def once():
            nonlocal invoked, invalid, result
            if not active or invoked or threading.current_thread() is not self._thread:
                invalid = True
                raise TvInspectionError()
            invoked = True
            try:
                self._guard()
                self._active_stage = name
                result = body()
                self._guard()
                return True  # Reservation stores native ACK only, never a provider result.
            except BaseException:
                invalid = True
                raise
            finally:
                self._active_stage = None
        self._guard()
        try:
            approved = self._reserve(name, once)
            if inspect.iscoroutine(approved) and inspect.getcoroutinestate(approved) == inspect.CORO_CREATED:
                approved.close()
            if approved is not True or not invoked or invalid:
                raise TvInspectionError()
            self._guard()
            return result
        finally:
            active = False  # Retained callback/restart cannot invoke another native action.

    def run(self, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvInspectionError('tv_inspection_busy')
        phase = 'entry'
        try:
            if self._used:
                raise TvInspectionError()
            self._used = True
            self._thread = threading.current_thread()
            self._guard()
            if type(after) not in (int, float) or not math.isfinite(after) or after > self._ports.clock():
                raise TvInspectionError()
            target = self._decrypt(self._cipher)
            if type(target) is not str or re.fullmatch('[6-9][0-9]{9}', target) is None:
                raise TvInspectionError('tv_inspection_target_invalid')
            options = {key: getattr(self._ports, key) for key in (
                'source_session', 'source_uuid', 'phone_session', 'context', 'clock', 'freshness_policy')}
            navigation_wait = (25 if type(self._ports.freshness_policy) is TvFunctionalTaskWindowPolicy else 10)
            cursor = TvSceneCursor(observe=self._ports.observe_scene, guard=self._guard, **options)

            def home(scene,*,wait_only=False):
                allowed={TvLocation('applications_list', 'aha', aha_ready=True),
                        TvLocation('myjio_loading'), TvLocation('myjio_home', 'home')}
                if wait_only:allowed.add(TvLocation())
                if (scene.native not in allowed
                        or scene.editor not in {TvReadout(), TvReadout(tv_keyboard=False)}):
                    raise TvInspectionError('tv_inspection_entry_unconfirmed')
                return TvHomeSample(scene.source_session, scene.context, scene.sequence, scene.observed_at,
                    scene.native.page, scene.native.focus, started_at=scene.phone_before.started_at)

            def observe_pair():
                scene = cursor._read(self._ports.clock())
                return home(scene), self._ports.phone_from_scene(scene)

            def prepare_launch():
                self._guard()
                if self._active_stage != 'launch_myjio':
                    raise TvInspectionError()
                return True

            launcher = PhoneLauncher(observe_phone=self._ports.observe_phone,
                observe_tv=lambda: home(cursor._read(self._ports.clock())), tap=self._ports.tap_phone,
                prepare_launch=prepare_launch, guard=self._guard, phone_session=self._ports.phone_session,
                tv_session=self._ports.source_session, context=self._ports.context, clock=self._ports.clock,
                sleep=self._ports.sleep, observe_pair=observe_pair,
                prepare_phone_observation=self._ports.prepare_phone_observation,
                refresh_dispatch=self._ports.refresh_launcher_dispatch, freshness_policy=self._ports.freshness_policy,
                input_origin=self._ports.phone_input_origin,
                home_wait_seconds=self._ports.home_wait_seconds,
                observe_wait_tv=(lambda:home(self._ports.observe_wait_scene(after=self._ports.clock()),wait_only=True))
                    if self._ports.observe_wait_scene is not None else None)
            phase = 'launch_myjio'
            # Existing Home is a NEW no-input checkpoint, never a fake OTP job.
            launcher.launch(reserve=lambda body: self._stage('launch_myjio', body) is not False,
                reserve_existing_home=lambda body: self._stage('launch_myjio', body) is not False,
                reread_existing_home=True)
            def navigation_scene(*,after):
                # Prepare before capture and associate the ORIGINAL one-use
                # paired phone companion for EVERY new menu input, not just
                # for launcher pairs. Native prepared taps cannot borrow the
                # launcher's consumed/older phone sample for Profile/BACK.
                if self._ports.prepare_scene_observation is not None:
                    self._ports.prepare_scene_observation()
                scene=self._ports.observe_scene(after=after)
                sample=self._ports.phone_from_scene(scene)
                if type(scene)is not TvScene or type(sample)is not PhoneSample:
                    raise TvInspectionError('tv_inspection_companion_unconfirmed')
                image=scene.phone_visual if scene.phone_visual is not None else scene.phone
                if scene.phone_visual is not None and (type(image)is not PhoneVisualEvidence
                        or scene.phone.sequence!=image.sequence+1 or sample.captured_at!=image.captured_at
                        or not image.captured_at<=image.admitted_at<scene.phone.started_at):
                    raise TvInspectionError('tv_inspection_companion_unconfirmed')
                if (sample.source_session!=self._ports.phone_session or sample.context!=self._ports.context
                        or image.source_session!=sample.source_session or image.context!=sample.context
                        or type(sample.sequence)is not int or sample.sequence!=image.sequence
                        or sample.started_at!=image.started_at or sample.captured_at>scene.phone.captured_at):
                    raise TvInspectionError('tv_inspection_companion_unconfirmed')
                return scene
            navigator = TvNumberNavigator(observe=navigation_scene, remote=self._ports.remote,
                guard=self._guard, refresh_dispatch=self._ports.prepare_scene_observation is not None,
                wait_for_transition=self._ports.wait_for_navigation_transition,
                transition_timeout_seconds=navigation_wait, **options)
            phase = 'inspect_profile'
            profile = self._stage('inspect_profile', lambda: self._navigation('inspect_profile',
                lambda: navigator.inspect_profile(after=self._ports.clock())))
            matched = profile.native.registered_mobile == target
            phase = 'return_apps'
            # New menu-only cursor: no consumed-OTP scope reconstruction or
            # historical return receipt is lent to these current BACK inputs.
            returning = TvNumberNavigator(observe=navigation_scene, remote=self._ports.remote,
                guard=self._guard, refresh_dispatch=self._ports.prepare_scene_observation is not None,
                wait_for_transition=self._ports.wait_for_navigation_transition,
                transition_timeout_seconds=navigation_wait, **options)
            def back():
                value = returning._read(self._ports.clock())
                if value.native != profile.native:
                    raise TvInspectionError('tv_inspection_profile_changed')
                value = returning._step(value, 'BACK')
                if value.native != TvLocation('myjio_settings', 'profile'):
                    raise TvInspectionError('tv_inspection_return_unconfirmed')
                value = returning._step(value, 'BACK')
                if value.native == TvLocation('myjio_home', 'home'):
                    value = returning._step(value, 'BACK')
                if (value.native != TvLocation('applications_list', 'aha', aha_ready=True)
                        or value.editor not in {TvReadout(), TvReadout(tv_keyboard=False)}):
                    raise TvInspectionError('tv_inspection_return_unconfirmed')
                return value
            apps = self._stage('return_apps', lambda: self._navigation('return_apps', back))
            # An observed DIFFERENT number is not an activation qualification.
            # Still return through the same known menu safely, with no editor
            # entry or attempt to change the number to make history "match".
            return TvInspectionReceipt('matched_and_returned' if matched else 'registered_number_mismatch', hashlib.sha256(
                ('tv-mobile-v1:' + self._cipher).encode()).hexdigest(), profile, apps)
        except BaseException as error:
            if self._failure is None:
                self._failure = phase  # Fixed phase only, no phone/source/native exception text.
            if not isinstance(error,Exception)or type(error)is TvInspectionError:
                raise
            raise TvInspectionError()from None
        finally:
            self._lock.release()
