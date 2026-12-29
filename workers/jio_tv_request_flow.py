"""Qualified initial TV request composition, never live admission or recovery.

All ports are trusted local bounded adapters retaining the exclusive device
lane and native source/keyboard qualification. This component does not establish
those qualifications, read live configuration, enable TV mode or send prompts.
An uncertain/partial attempt holds; fresh construction is not replay permission.
"""
from dataclasses import dataclass, field, replace
from datetime import datetime
import math
import threading
from typing import Callable

from utils.jio_customer_controls import CUSTOMER_INPUT_BUDGET_SECONDS, IRREVERSIBLE_FIELDS
from workers.jio_tv_input import TvKeyTransport, compile_key_batch
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_entry import TvNumberEntry
from workers.jio_tv_number_navigation import TvNumberNavigator, TvSceneCursor, TvNumberNavigationError
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_phone import PhoneLauncher, PhoneSample, TvHomeSample
from workers.jio_tv_request import TvOtpRequester
from workers.jio_tv_request_commit import TvRequestCommitter
from workers.jio_tv_request_handoff import _utc
from workers.jio_tv_scene import TvScene
from workers.jio_tv_freshness import seal_freshness,freshness_limit,TvFunctionalTaskWindowPolicy
from workers.jio_tv_request_guard_read import TvRequestGuardRead


class TvRequestFlowError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvRequestPreparationReceipt:
    """Historical private diagnostic only; never a new input/OTP grant."""
    scene:TvScene=field(repr=False)
    state:str='editor_ready_without_number_or_OTP_input'


@dataclass(frozen=True)
class TvRequestFlowFailure:
    phase:str
    reason:str


@dataclass(frozen=True)
class TvRequestPorts:
    observe_phone: Callable[[], PhoneSample] = field(repr=False)
    observe_scene: Callable[..., TvScene] = field(repr=False)
    tap_phone: Callable = field(repr=False)
    remote: Callable = field(repr=False)
    transport: TvKeyTransport = field(repr=False)
    points: dict = field(repr=False)
    decrypt_mobile: Callable = field(repr=False)
    guard: Callable = field(repr=False)
    clock: Callable[[], float] = field(repr=False)
    utc_clock: Callable[[], datetime] = field(repr=False)
    sleep: Callable = field(repr=False)
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone_session: str = field(repr=False)
    context: str = field(repr=False)
    qualification_id: str = field(repr=False)
    phone_from_scene: Callable[[TvScene],PhoneSample] | None = field(default=None,repr=False)
    prepare_phone_observation: Callable | None = field(default=None,repr=False)
    prepare_scene_observation: Callable | None = field(default=None,repr=False)
    freshness_policy:object=field(default=None,repr=False)
    owned_snapshot:object=field(default=None,repr=False)
    observed_myjio_entry:bool=False
    navigation_headroom_seconds:float=0.0
    wait_for_navigation_transition:bool=False
    home_wait_seconds:float=10.0
    retry_user_active:bool=False
    refresh_launcher_dispatch:bool=False
    restore_phone_remote:bool=False
    verify_first_number_digit:bool=False
    reuse_registered_number:bool=False
    direct_standby_editor:bool=False
    generate_focus_point:tuple[int,int] | None=field(default=None,repr=False)
    remote_path:Callable | None=field(default=None,repr=False)
    phone_input_origin:Callable | None=field(default=None,repr=False)
    observe_wait_scene:Callable | None=field(default=None,repr=False)
    standby_offer:Callable | None=field(default=None,repr=False)
    checkpoint_only_launch:bool=False


_REQUEST_ACTIONS = ("leave_standby_editor", "adopt_standby_editor", "return_same_number_profile", "restore_phone_remote", "launch_myjio", "observe_myjio_home", "observe_myjio_entry", "inspect_registered_mobile", "observe_registered_mobile", "return_registered_apps", "open_number_editor", "return_prepared_apps", "clear_mobile", "enter_mobile",
    "generate_otp", "resend_otp", "restore_changed_number_editor", "observe_number_replacement")


class TvRequestFlow:
    def __init__(self, journal, *, ports):
        if (not isinstance(journal, TvInputJournal) or not isinstance(ports, TvRequestPorts)
                or not isinstance(ports.transport, TvKeyTransport)
                or any(not callable(getattr(ports, name)) for name in (
                    "observe_phone", "observe_scene", "tap_phone", "remote", "decrypt_mobile",
                    "guard", "clock", "utc_clock", "sleep"))
                or(ports.phone_from_scene is not None and not callable(ports.phone_from_scene))
                or(ports.prepare_phone_observation is not None and not callable(ports.prepare_phone_observation))
                or(ports.prepare_scene_observation is not None and (not callable(ports.prepare_scene_observation)
                    or ports.phone_from_scene is None))
                or(ports.remote_path is not None and not callable(ports.remote_path))
                or(ports.standby_offer is not None and(not callable(ports.standby_offer)
                    or ports.prepare_scene_observation is None or ports.owned_snapshot is None))
                or(ports.phone_input_origin is not None and(not callable(ports.phone_input_origin)
                    or not ports.refresh_launcher_dispatch))
                or(ports.observe_wait_scene is not None and(not callable(ports.observe_wait_scene)
                    or not ports.refresh_launcher_dispatch))
                or any(not isinstance(getattr(ports, name), str) or not 1 <= len(getattr(ports, name)) <= 160
                    for name in ("source_session", "source_uuid", "phone_session", "context", "qualification_id"))):
            raise TvRequestFlowError("tv_request_flow_config_invalid")
        if ports.owned_snapshot is not None and(type(ports.owned_snapshot)is not TvRequestGuardRead
                or ports.owned_snapshot._journal is not journal):
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if(type(ports.observed_myjio_entry)is not bool or ports.observed_myjio_entry and(
                ports.owned_snapshot is None or ports.phone_from_scene is None
                or ports.prepare_scene_observation is None)):
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if(type(ports.navigation_headroom_seconds)not in(int,float)
                or not math.isfinite(ports.navigation_headroom_seconds)
                or not 0<=ports.navigation_headroom_seconds<=1
                or(ports.navigation_headroom_seconds>0 and(ports.owned_snapshot is None
                    or ports.prepare_scene_observation is None))):
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if (type(ports.wait_for_navigation_transition)is not bool or type(ports.retry_user_active)is not bool
                or type(ports.reuse_registered_number)is not bool or type(ports.direct_standby_editor)is not bool
                or type(ports.checkpoint_only_launch)is not bool):
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if(type(ports.refresh_launcher_dispatch)is not bool or ports.refresh_launcher_dispatch and(
                ports.prepare_phone_observation is None or ports.phone_from_scene is None
                or ports.prepare_scene_observation is None or ports.owned_snapshot is None)):
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if(type(ports.restore_phone_remote)is not bool or ports.restore_phone_remote and(
                not ports.refresh_launcher_dispatch or ports.observed_myjio_entry)):
            # Existing Settings/Profile entry bypasses the launcher. Do not
            # advertise phone normalization for that different path yet.
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if(type(ports.verify_first_number_digit)is not bool or ports.verify_first_number_digit and(
                ports.prepare_scene_observation is None or ports.phone_from_scene is None
                or ports.owned_snapshot is None)):
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if ports.generate_focus_point is not None:
            try:
                if(not ports.direct_standby_editor or ports.verify_first_number_digit
                        or ports.prepare_scene_observation is None or ports.owned_snapshot is None):raise ValueError
                compile_key_batch(('OK','DOWN'),{**ports.points,'DOWN':ports.generate_focus_point},focus_generate=True)
            except Exception:raise TvRequestFlowError('tv_request_flow_config_invalid')from None
        if(type(ports.home_wait_seconds)not in(int,float)or not math.isfinite(ports.home_wait_seconds)
                or not 0<ports.home_wait_seconds<=30):
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        try:
            compile_key_batch(("OK",), ports.points)
            self._ports = replace(ports, points={key: tuple(value) for key, value in ports.points.items()})
            self._freshness_seal=seal_freshness(ports.freshness_policy,qualification_id=ports.qualification_id)
            self._journal, self._scope, self._lock = journal, None, threading.Lock()
            self._failure=None
            self._requester_failure=None
            self._launcher_failure=None
            self._launcher_freshness_failure=None
            self._navigation_failure=None
            # This guard deliberately does NOT assert the old job state after
            # the committer releases its lease/advances generation.
            self._committer = TvRequestCommitter(journal, guard=self._external, clock=ports.utc_clock)
        except Exception:
            raise TvRequestFlowError("tv_request_flow_config_invalid") from None

    def _now(self):
        value = self._ports.clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvRequestFlowError("tv_request_flow_stale")
        return value

    @property
    def last_failure(self):return self._failure

    @property
    def requester_failure(self):return self._requester_failure

    @property
    def launcher_failure(self):return self._launcher_failure

    @property
    def launcher_freshness_failure(self):return self._launcher_freshness_failure

    @property
    def navigation_failure(self):return self._navigation_failure

    def _external(self):
        freshness_limit(self._ports.freshness_policy,self._freshness_seal,qualification_id=self._ports.qualification_id)
        result = self._ports.guard()
        if result is not None and result is not True:
            raise TvRequestFlowError("tv_request_flow_unowned")

    def _owned(self):
        selected=None
        if self._ports.owned_snapshot is not None:
            self._external()
            selected=self._ports.owned_snapshot.read(self._scope)
        else:
            self._journal.require_owned(self._scope)
            self._external()
            self._journal.require_owned(self._scope)
            self._external()
        # Potentially slow external checks finish BEFORE final job eligibility.
        # The qualified adapter retains its exclusive lane through this IO;
        # controllers additionally recheck scene recency before dispatch. These
        # reads are not a hardware/cross-collection atomic transaction.
        values = dict(self._scope._bindings)
        if selected is None:
            lease = self._journal._leases.find_one({"_id": values["assigned_device_id"],
                "owner": values["lease_owner"], "fencing_token": values["device_fencing_token"]})
            current = self._journal._jobs.find_one({"_id": values["_id"]})
        else:current,lease=selected
        if (current is None or TvActionScope.from_job(current) != self._scope
                or current.get("tv_qualification_id") != self._ports.qualification_id
                or "customer_cancelled_at" in current or current.get("customer_cancel_refund_pending") is True
                or lease is None or type(lease.get("fencing_token")) is not int
                or lease["fencing_token"] != values["device_fencing_token"]):
            raise TvRequestFlowError("tv_request_flow_scope_lost")
        from workers.jio_tv_mobile_change import is_number_replacement
        if dict(self._scope._bindings)["otp_expiry_requeues"] and not is_number_replacement(current):
            raise TvRequestFlowError("tv_request_flow_resend_required")
        if (current.get("otp_request_confirmed") is not None and current["otp_request_confirmed"] is not False
                or current.get("tv_apps_checkpoint") is not None
                or any(current.get(name) is not None for name in IRREVERSIBLE_FIELDS)):
            raise TvRequestFlowError("tv_request_flow_irreversible")
        now = _utc(self._ports.utc_clock())
        if (_utc(current.get("lease_until"), bson=True) <= now
                or _utc(lease.get("lease_until"), bson=True) <= now):
            raise TvRequestFlowError("tv_request_flow_scope_lost")
        deadline = current.get("customer_action_deadline_at")
        remaining = current.get("customer_input_remaining_seconds")
        if ("customer_input_remaining_seconds" in current
                and (type(remaining) is not int or not 0 <= remaining <= CUSTOMER_INPUT_BUDGET_SECONDS)):
            # Same metadata prerequisite as the reused handoff planner, before
            # any input; a saved deadline remains the expiry authority.
            raise TvRequestFlowError("tv_request_flow_customer_window_invalid")
        if deadline is not None:
            if _utc(deadline, bson=True) <= now:
                raise TvRequestFlowError("tv_request_flow_customer_timeout")
        else:
            if type(remaining) is not int or not 0 < remaining <= CUSTOMER_INPUT_BUDGET_SECONDS:
                raise TvRequestFlowError("tv_request_flow_customer_timeout")

    def _input_scene(self, *, after):
        # Explicit initial-request opt-in only. Slow foreground preparation
        # finishes BEFORE a NEW scene; the exact same scene's companion is
        # consumed/noted once, never acquired as a second aging phone read.
        performed=set()
        for attempt in range(3):
            result=self._ports.prepare_scene_observation()
            if result is not True:
                from types import CoroutineType
                if type(result)is CoroutineType:result.close()
                raise TvRequestFlowError('tv_request_flow_scene_preparation_held')
            scene=self._ports.observe_scene(after=after)
            sample=self._ports.phone_from_scene(scene)
            if type(scene)is not TvScene or type(sample)is not PhoneSample:
                raise TvRequestFlowError('tv_request_flow_scene_companion_unconfirmed')
            image=scene.phone_visual if scene.phone_visual is not None else scene.phone
            if scene.phone_visual is not None:
                from workers.jio_tv_scene import PhoneVisualEvidence
                if (type(image)is not PhoneVisualEvidence or scene.phone.sequence!=image.sequence+1
                        or sample.captured_at!=image.captured_at
                        or not image.captured_at<=image.admitted_at<scene.phone.started_at):
                    raise TvRequestFlowError('tv_request_flow_scene_companion_unconfirmed')
            if (sample.source_session!=self._ports.phone_session or sample.context!=self._ports.context
                    or image.source_session!=sample.source_session or image.context!=sample.context
                    or sample.sequence!=image.sequence or sample.started_at!=image.started_at
                    or sample.captured_at>scene.phone.captured_at):
                raise TvRequestFlowError('tv_request_flow_scene_companion_unconfirmed')
            if scene.native.page!='myjio_recharge_notice' or scene.editor!=TvReadout():return scene
            if scene.native.focus=='recharge':step,key='focus_later','DOWN'
            elif scene.native.focus=='later':step,key='confirm_later','OK'
            else:raise TvRequestFlowError('tv_request_flow_recovery_required')
            if step in performed:raise TvRequestFlowError('tv_request_flow_recovery_required')
            # Same approved number checkpoint, one original paired scene and
            # current physical fence. OK is allowed ONLY on independently
            # verified Recharge later, never the recharge/payment control.
            cursor=TvSceneCursor(**self._options())
            cursor._accept(scene,after)
            completed=None
            def dismiss():
                nonlocal completed
                completed=cursor._dispatch(scene,self._ports.remote,key)
                return True
            self._journal.dismiss_recharge_notice(self._scope,dismiss,step=step)
            performed.add(step)
            after=completed  # A NEW post-action frame, never the popup's pixels.
        raise TvRequestFlowError('tv_request_flow_recovery_required')

    def _options(self, *, input_ready=False):
        observe=self._input_scene if input_ready and self._ports.prepare_scene_observation is not None else self._ports.observe_scene
        return dict(observe=observe, guard=self._owned,
            source_session=self._ports.source_session, source_uuid=self._ports.source_uuid,
            phone_session=self._ports.phone_session, context=self._ports.context, clock=self._ports.clock,
            freshness_policy=self._ports.freshness_policy)

    def run(self, scope, *, preparation_only=False):
        if type(preparation_only)is not bool:
            raise TvRequestFlowError('tv_request_flow_config_invalid')
        if preparation_only:
            # A trusted private qualification can stop before changing any
            # number/Generate OTP. This is NOT a customer delivery mode or a
            # restart/resume endpoint; the same durable no-replay intents apply.
            from workers.jio_tv_private_dispatch import PRIVATE_JOBS,PRIVATE_INTENTS
            if (self._journal._jobs.name!=PRIVATE_JOBS or self._journal._intents.name!=PRIVATE_INTENTS
                    or self._journal._jobs.database!=self._journal._leases.database
                    or self._journal._intents.database!=self._journal._leases.database):
                raise TvRequestFlowError('tv_request_flow_private_diagnostic_only')
        if not self._lock.acquire(blocking=False):
            raise TvRequestFlowError("tv_request_flow_busy")
        self._scope = scope
        stage='eligibility'
        try:
            TvInputJournal._action(scope, "generate_otp")
            if dict(scope._bindings).get("tv_qualification_id") != self._ports.qualification_id:
                raise TvRequestFlowError("tv_request_flow_scope_lost")
            self._external()
            evidence = self._journal.otp_request_evidence(scope)
            if evidence is not None:
                return self._committer.commit(scope)  # factual, no physical replay
            current=self._journal._jobs.find_one({'_id':dict(scope._bindings)['_id']})
            if type(current)is dict and current.get('tv_owner_entry_resume')is not None:
                if preparation_only:raise TvRequestFlowError('tv_request_flow_recovery_required')
                stage='owner_observed_entry'
                return self._resume_owner_entry(scope)
            if any(self._journal.receipt(scope, action) is not None for action in _REQUEST_ACTIONS):
                raise TvRequestFlowError("tv_request_flow_recovery_required")
            self._owned()
            current = self._journal._jobs.find_one({'_id': dict(scope._bindings)['_id']})
            if current.get('tv_mobile_change') is not None:
                if preparation_only:
                    raise TvRequestFlowError('tv_request_flow_recovery_required')
                from workers.jio_tv_mobile_change import restore_changed_number_editor
                stage = 'customer_number_change'
                editor = restore_changed_number_editor(self._journal, scope, ports=self._ports,
                    observe=self._input_scene if self._ports.prepare_scene_observation is not None
                    else self._ports.observe_scene, guard=self._owned)
                return self._enter_and_request(scope, editor)
            cursor = TvSceneCursor(**self._options())
            existing_entry=None
            if self._ports.standby_offer is not None:
                from workers.jio_tv_standby import adopt_standby,TvStandbyEditor
                stage='leave_standby_editor'
                existing_entry=adopt_standby(self._journal,scope,self._ports,
                    observe=self._input_scene,guard=self._owned)
                if type(existing_entry)is TvStandbyEditor:
                    if preparation_only:return TvRequestPreparationReceipt(existing_entry.scene)
                    return self._enter_and_request(scope,existing_entry.scene)
                if existing_entry is not None:
                    entry_cursor=TvSceneCursor(**self._options(input_ready=True))
                    def confirm_standby_profile():
                        current=entry_cursor._read(self._now())
                        if TvNumberNavigator.existing_entry(current)!=existing_entry:
                            raise TvRequestFlowError('tv_request_flow_home_unconfirmed')
                        return True
                    self._journal.perform(scope,'observe_myjio_entry',confirm_standby_profile)
            if existing_entry is None and self._ports.observed_myjio_entry:
                entry_cursor=TvSceneCursor(**self._options(input_ready=True))
                initial=entry_cursor._read(self._now())
                if initial.native.page in {'myjio_settings','myjio_profile'}:
                    expected=TvNumberNavigator.existing_entry(initial)
                    def observe_entry():
                        # A separately journaled NO-INPUT fact. Slow journal IO
                        # cannot turn old state into permission: read a new
                        # exact paired state here, then navigation reads again.
                        current=entry_cursor._read(self._now())
                        if TvNumberNavigator.existing_entry(current)!=expected:
                            raise TvRequestFlowError('tv_request_flow_home_unconfirmed')
                        return True
                    receipt=self._journal.perform(scope,'observe_myjio_entry',observe_entry)
                    if receipt.state!='transport_acked':
                        raise TvRequestFlowError('tv_request_flow_recovery_required')
                    existing_entry=expected
                elif initial.native not in {
                        TvLocation(page='applications_list',focus='aha',aha_ready=True),
                        TvLocation(page='myjio_home',focus='home')}:
                    raise TvRequestFlowError('tv_request_flow_home_unconfirmed')

            launched_home=[None]
            def home_sample(scene,*,wait_only=False):
                # Neutral native-page recognition is not a TV-keyboard closure
                # proof. The separately qualified caller/ports retain that gate.
                allowed={
                        TvLocation(page="applications_list", focus="aha", aha_ready=True),
                        # Loading is WAIT-ONLY after an actual launch. An
                        # already open Home needs its exact paired Remote and
                        # a separate durable NO-INPUT readiness checkpoint.
                        TvLocation(page="myjio_loading"),
                        TvLocation(page="myjio_home", focus="home")}
                if wait_only:allowed.add(TvLocation())
                if (scene.native not in allowed
                        or scene.editor not in {TvReadout(), TvReadout(tv_keyboard=False)}):
                    raise TvRequestFlowError("tv_request_flow_home_unconfirmed")
                if scene.native==TvLocation('myjio_home','home'):launched_home[0]=scene
                return TvHomeSample(scene.source_session, scene.context, scene.sequence,
                    scene.observed_at, scene.native.page, scene.native.focus,
                    started_at=scene.phone_before.started_at)

            def observe_home():
                return home_sample(cursor._read(self._now()))

            def observe_wait_home():
                return home_sample(self._ports.observe_wait_scene(after=self._now()),wait_only=True)

            def observe_pair():
                scene=cursor._read(self._now())
                baseline=home_sample(scene)
                return baseline,self._ports.phone_from_scene(scene)

            def prepare_launch():
                self._owned()
                receipt = self._journal.receipt(scope, "launch_myjio")
                if receipt is None or receipt.state != "intent":
                    raise TvRequestFlowError("tv_request_flow_recovery_required")
                # The entire launch is reserved before ANY phone tap. No old
                # global Apps cache is consumed; a job-local marker must be absent.
                return True

            launcher = PhoneLauncher(observe_phone=self._ports.observe_phone, observe_tv=observe_home,
                tap=self._ports.tap_phone, prepare_launch=prepare_launch, guard=self._owned,
                phone_session=self._ports.phone_session, tv_session=self._ports.source_session,
                context=self._ports.context, clock=self._ports.clock, sleep=self._ports.sleep,
                observe_pair=observe_pair if self._ports.phone_from_scene is not None else None,
                prepare_phone_observation=self._ports.prepare_phone_observation,freshness_policy=self._ports.freshness_policy,
                home_wait_seconds=self._ports.home_wait_seconds,
                refresh_dispatch=self._ports.refresh_launcher_dispatch,input_origin=self._ports.phone_input_origin,
                observe_wait_tv=observe_wait_home if self._ports.observe_wait_scene is not None else None,
                checkpoint_only=self._ports.checkpoint_only_launch)
            # Unsupported initial TV/phone pages are read-only rejections, not
            # evidence that a physical launch was attempted. Reserve only after
            # the launcher has qualified both initial views, still BEFORE its
            # first phone tap. An existing/uncertain intent is never removed.
            def reserve_launch(execute):
                receipt = self._journal.perform(scope, "launch_myjio", execute)
                return receipt.state == "transport_acked"
            def reserve_existing_home(observe):
                receipt = self._journal.perform(scope, "observe_myjio_home", observe)
                return receipt.state == "transport_acked"
            def reserve_phone_restore(execute):
                receipt=self._journal.perform(scope,'restore_phone_remote',execute)
                return receipt.state=='transport_acked'
            stage='launch_or_existing_home'
            if existing_entry is None:
                try:
                    launcher.launch(reserve=reserve_launch,
                        reserve_existing_home=reserve_existing_home if self._ports.phone_from_scene is not None else None,
                        reread_existing_home=self._ports.owned_snapshot is not None and self._ports.phone_from_scene is not None,
                        reserve_phone_restore=reserve_phone_restore if self._ports.restore_phone_remote else None)
                finally:
                    self._launcher_failure=launcher.last_failure
                    self._launcher_freshness_failure=launcher.freshness_failure
            navigator = TvNumberNavigator(remote=self._ports.remote,
                remote_path=self._ports.remote_path,
                direct_editor_paths=self._ports.remote_path is not None,
                refresh_dispatch=(self._ports.prepare_scene_observation is not None
                                  and not self._ports.checkpoint_only_launch),
                input_headroom_seconds=(0 if self._ports.checkpoint_only_launch
                                        else self._ports.navigation_headroom_seconds),
                wait_for_transition=self._ports.wait_for_navigation_transition,
                transition_timeout_seconds=(25 if type(self._ports.freshness_policy)is TvFunctionalTaskWindowPolicy else 10),
                **self._options(input_ready=True))
            editor = None

            if self._ports.reuse_registered_number and not preparation_only:
                profile = None
                def inspect_registered():
                    nonlocal profile
                    profile = navigator.inspect_profile(after=self._now(), expected_entry=existing_entry)
                    return True
                stage = 'inspect_registered_number'
                self._journal.perform(scope, 'inspect_registered_mobile', inspect_registered)
                if profile.native.registered_mobile == scope.read_mobile(self._ports.decrypt_mobile):
                    from workers.jio_tv_registered_number import TvRegisteredNumberHandoff
                    return TvRegisteredNumberHandoff(self._journal, ports=self._ports,
                        observe=self._input_scene if self._ports.prepare_scene_observation is not None
                        else self._ports.observe_scene, guard=self._owned).run(scope)
                # Different number: open the editor from this observed Profile.
                # The common activation UI is never changed by this decision.
                existing_entry = profile.native
                navigator = TvNumberNavigator(remote=self._ports.remote,
                    remote_path=self._ports.remote_path,
                    refresh_dispatch=self._ports.prepare_scene_observation is not None,
                    input_headroom_seconds=self._ports.navigation_headroom_seconds,
                    wait_for_transition=self._ports.wait_for_navigation_transition,
                    transition_timeout_seconds=(25 if type(self._ports.freshness_policy)is TvFunctionalTaskWindowPolicy else 10),
                    **self._options(input_ready=True))

            def open_editor():
                nonlocal editor
                try:
                    initial=launched_home[0] if self._ports.checkpoint_only_launch and existing_entry is None else None
                    if self._ports.checkpoint_only_launch and existing_entry is None:
                        if initial is None:raise TvRequestFlowError('tv_request_flow_home_unconfirmed')
                        editor=navigator.open(after=initial.phone_before.started_at,initial_scene=initial)
                    else:editor = navigator.open(after=self._now(),expected_entry=existing_entry)
                except BaseException as error:
                    values=BaseException.__dict__['__dict__'].__get__(error)
                    code=values.get('code')if type(values)is dict else None
                    allowed={'tv_number_transition_unconfirmed','tv_number_readback_unconfirmed',
                        'tv_number_editor_unconfirmed','tv_number_scene_stale','tv_number_scene_unowned',
                        'tv_number_unowned','tv_number_action_uncertain','tv_number_navigation_unavailable'}
                    self._navigation_failure=TvRequestFlowFailure('number_editor_navigation',
                        code if type(error)is TvNumberNavigationError and type(code)is str and code in allowed else'unavailable')
                    raise
                return True

            stage='number_editor_navigation'
            self._journal.perform(scope, "open_number_editor", open_editor)
            if preparation_only:
                self._owned()
                return TvRequestPreparationReceipt(editor)
            stage='number_entry'
            return self._enter_and_request(scope, editor)
        except TvRequestFlowError as error:
            self._failure=TvRequestFlowFailure(stage,error.code if type(error.code)is str and error.code in {
                'tv_request_flow_scope_lost','tv_request_flow_stale','tv_request_flow_recovery_required',
                'tv_request_flow_unowned','tv_request_flow_customer_timeout'}else'unavailable')
            raise
        except TvJournalError as error:
            self._failure=TvRequestFlowFailure(stage,error.code if type(error.code)is str and error.code in {
                'tv_input_scope_lost','tv_input_already_reserved','tv_input_action_uncertain',
                'tv_input_journal_unavailable'}else'unavailable')
            code = "tv_request_flow_scope_lost" if error.code == "tv_input_scope_lost" else "tv_request_flow_held"
            raise TvRequestFlowError(code) from None
        except Exception as error:
            code=BaseException.__dict__['__dict__'].__get__(error).get('code')
            self._failure=TvRequestFlowFailure(stage,code if type(code)is str and code in {'tv_number_scene_stale',
                'tv_number_scene_unowned','tv_launch_stale','tv_launch_page_unknown',
                'tv_launch_pair_unqualified','tv_launch_unowned','tv_launch_uncertain',
                'tv_native_scene_unqualified'}else'unavailable')
            raise TvRequestFlowError("tv_request_flow_held") from None
        finally:
            self._scope = None
            self._lock.release()

    def _enter_and_request(self, scope, editor):
        """Both ordinary and customer-replacement editors use ONE request path."""
        entry = TvNumberEntry(journal=self._journal, scope=scope,
            decrypt_mobile=self._ports.decrypt_mobile, transport=self._ports.transport,
            verify_first_digit=self._ports.verify_first_number_digit,
            allow_same_number=not self._ports.reuse_registered_number,
            generate_focus_point=self._ports.generate_focus_point,
            owned_snapshot=self._ports.owned_snapshot,
            points=self._ports.points, **self._options(input_ready=True))
        entered = entry.replace(after=editor.observed_at, registered_mobile=editor.editor.entry_digits)
        requester = TvOtpRequester(journal=self._journal, scope=scope,
            decrypt_mobile=self._ports.decrypt_mobile, remote=self._ports.remote,
            utc_clock=self._ports.utc_clock,
            wait_for_transition=self._ports.wait_for_navigation_transition,
            owned_snapshot=self._ports.owned_snapshot,
            retry_user_active=self._ports.retry_user_active, sleep=self._ports.sleep,
            refresh_dispatch=self._ports.prepare_scene_observation is not None,
            **self._options(input_ready=True))
        try:
            result=requester.request(after=entered.observed_at,**(
                {'focused_entry':entered}if self._ports.generate_focus_point is not None else{}))
        finally:
            self._requester_failure = requester.last_failure
        if result.state=='same_number':
            from workers.jio_tv_same_number import return_same_number_profile
            return_same_number_profile(self._journal,scope,ports=self._ports,
                observe=self._input_scene if self._ports.prepare_scene_observation is not None else self._ports.observe_scene,
                guard=self._owned)
            from workers.jio_tv_registered_number import TvRegisteredNumberHandoff
            return TvRegisteredNumberHandoff(self._journal,ports=self._ports,
                observe=self._input_scene if self._ports.prepare_scene_observation is not None else self._ports.observe_scene,
                guard=self._owned).run(scope)
        return self._committer.commit(scope)

    def _resume_owner_entry(self,scope):
        """Reuse original Generate/commit only after an owner-approved fresh read.

        No navigation, typing, clearing, old ACK reconstruction or manual OTP
        adoption. A mismatched field/focus holds without any input.
        """
        from workers.jio_tv_request import require_owner_entry_resume
        require_owner_entry_resume(self._journal,scope,self._ports.utc_clock())
        def guard():
            self._owned()
            require_owner_entry_resume(self._journal,scope,self._ports.utc_clock(),inside_request=True)
            return True
        options=self._options(input_ready=True)
        options['guard']=guard
        cursor=TvSceneCursor(**options)
        entered=None
        def observe_existing():
            nonlocal entered
            entered=cursor._read_confirmation(self._now())
            TvOtpRequester._number(entered,scope.read_mobile(self._ports.decrypt_mobile),'generate')
            guard()
            return True
        self._journal.perform(scope,'observe_owner_number_entry',observe_existing)
        requester=TvOtpRequester(journal=self._journal,scope=scope,
            decrypt_mobile=self._ports.decrypt_mobile,remote=self._ports.remote,
            utc_clock=self._ports.utc_clock,wait_for_transition=self._ports.wait_for_navigation_transition,
            owned_snapshot=self._ports.owned_snapshot,retry_user_active=self._ports.retry_user_active,
            sleep=self._ports.sleep,refresh_dispatch=self._ports.prepare_scene_observation is not None,**options)
        try:
            requested=requester.request(after=entered.observed_at,focused_entry=entered,observed_owner_entry=True)
        finally:
            self._requester_failure=requester.last_failure
        if requested.state=='same_number':
            from workers.jio_tv_same_number import return_same_number_profile
            return return_same_number_profile(self._journal,scope,ports=self._ports,
                observe=options['observe'],guard=guard)
        result=self._committer.commit(scope)
        # Keep reconciliation in immutable observation/unknown history; remove
        # only its ephemeral grant once the existing handoff actually applied.
        values=dict(scope._bindings)
        self._journal._jobs.update_one({'_id':values['_id'],'state':'awaiting_customer_otp',
            'otp_generation':values['otp_generation']+1,
            'tv_owner_entry_resume.scope_revision':scope._revision},
            {'$unset':{'tv_owner_entry_resume':''}})
        return result
