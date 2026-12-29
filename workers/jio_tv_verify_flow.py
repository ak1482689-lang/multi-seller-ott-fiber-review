"""Qualified OTP/Delete -> exact Profile -> Apps, never native admission.

Trusted bounded ports retain the exclusive physical lane and ORIGINAL pending
challenge context. Their qualification ID must be revoked on foreign input,
source/session loss or uncertain recovery; a matching string alone proves
nothing. Negative facts use the shared queue policy; optional local keypad
navigation retains paired proof. No native producer, prompt, resend or runtime
wiring is supplied here.
"""
from dataclasses import dataclass, field, replace
from datetime import datetime
import math
import threading
from typing import Callable

from workers.jio_tv_apps_checkpoint import TvAppsCheckpoint
from workers.jio_tv_apps_return import TvAppsReturn
from workers.jio_tv_input import TvKeyTransport, compile_key_batch
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvInputReceipt, NEGATIVE_OTP_OUTCOMES
from workers.jio_tv_otp_entry import TvOtpEntry
from workers.jio_tv_otp_keypad import TvOtpKeypadNavigator, TvOtpKeypadPorts
from workers.jio_tv_otp_outcome import TvOtpOutcomeCommitter
from workers.jio_tv_request_handoff import _utc
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_receipt_freshness import REQUEST_FRESHNESS, policy_matches
from workers.jio_tv_verified_checkpoint import TvVerifiedNumberCheckpoint
from workers.jio_tv_verify import TvOtpVerifier,verify_failure
from workers.jio_tv_freshness import seal_freshness,freshness_limit
from workers.jio_tv_verify_guard_read import TvVerifyGuardRead
from workers.jio_tv_pre_submit_limit import TvPreSubmitLimit
from workers.jio_tv_scene import TvScene
from workers.jio_tv_observer import TvReadout


class TvVerifyFlowError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvVerifyPorts:
    observe_scene: Callable = field(repr=False)
    remote: Callable = field(repr=False)
    transport: TvKeyTransport = field(repr=False)
    points: dict = field(repr=False)
    decrypt_mobile: Callable = field(repr=False)
    decrypt_otp: Callable = field(repr=False)
    guard: Callable = field(repr=False)
    clock: Callable[[], float] = field(repr=False)
    utc_clock: Callable[[], datetime] = field(repr=False)
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone_session: str = field(repr=False)
    context: str = field(repr=False)
    qualification_id: str = field(repr=False)
    keypad_navigation: TvOtpKeypadPorts | None = field(default=None, repr=False)
    freshness_policy:object=field(default=None,repr=False)
    prepare_scene_observation:Callable|None=field(default=None,repr=False)
    phone_from_scene:Callable|None=field(default=None,repr=False)
    owned_snapshot:object=field(default=None,repr=False)
    observe_keypad_scene:Callable|None=field(default=None,repr=False)


_ACTIONS = ("open_otp_keypad", "clear_otp", "enter_otp", "submit_otp", "return_apps")


class TvVerifyFlow:
    def __init__(self, journal, *, ports):
        if (not isinstance(journal, TvInputJournal) or not isinstance(ports, TvVerifyPorts)
                or not isinstance(ports.transport, TvKeyTransport)
                or (ports.keypad_navigation is not None and (
                    not isinstance(ports.keypad_navigation, TvOtpKeypadPorts)
                    or not callable(ports.keypad_navigation.remote)
                    or not callable(ports.keypad_navigation.phone_back)))
                or any(not callable(getattr(ports, name)) for name in (
                    "observe_scene", "remote", "decrypt_mobile", "decrypt_otp", "guard", "clock", "utc_clock"))
                or any(not isinstance(getattr(ports, name), str) or not 1 <= len(getattr(ports, name)) <= 160
                    for name in ("source_session", "source_uuid", "phone_session", "context", "qualification_id"))):
            raise TvVerifyFlowError("tv_verify_flow_config_invalid")
        if((ports.prepare_scene_observation is None)!=(ports.phone_from_scene is None)
                or ports.prepare_scene_observation is not None and not all(callable(value)for value in(
                    ports.prepare_scene_observation,ports.phone_from_scene))):
            raise TvVerifyFlowError('tv_verify_flow_config_invalid')
        if ports.owned_snapshot is not None and(type(ports.owned_snapshot)is not TvVerifyGuardRead
                or ports.owned_snapshot._journal is not journal):
            raise TvVerifyFlowError('tv_verify_flow_config_invalid')
        if ports.observe_keypad_scene is not None and(not callable(ports.observe_keypad_scene)
                or ports.keypad_navigation is None or ports.prepare_scene_observation is None
                or ports.owned_snapshot is None):raise TvVerifyFlowError('tv_verify_flow_config_invalid')
        if ports.keypad_navigation is not None and(
                type(ports.keypad_navigation.refresh_dispatch)is not bool
                or ports.keypad_navigation.refresh_dispatch and(
                    ports.prepare_scene_observation is None or ports.phone_from_scene is None
                    or ports.owned_snapshot is None)):
            raise TvVerifyFlowError('tv_verify_flow_config_invalid')
        try:
            compile_key_batch(("OK",), ports.points)
            self._ports = replace(ports, points={key: tuple(value) for key, value in ports.points.items()})
            self._freshness_seal=seal_freshness(ports.freshness_policy,qualification_id=ports.qualification_id)
            self._journal, self._scope, self._verified, self._lock = journal, None, None, threading.Lock()
            self._request_ref = None
            self._limit_candidate = None
            self._pre_submit_review = False
            self._verified_checkpoint = TvVerifiedNumberCheckpoint(journal,
                guard=self._external, clock=ports.utc_clock)
            self._outcome_committer = TvOtpOutcomeCommitter(journal,
                guard=self._external, clock=ports.utc_clock)
            self._pre_submit_limit = TvPreSubmitLimit(journal,guard=self._external,
                clock=ports.clock,utc_clock=ports.utc_clock,source_session=ports.source_session,
                source_uuid=ports.source_uuid,phone_session=ports.phone_session,context=ports.context,
                qualification_id=ports.qualification_id,freshness_policy=ports.freshness_policy,
                owned_snapshot=ports.owned_snapshot)
            self._apps_checkpoint = TvAppsCheckpoint(journal, observe=ports.observe_scene,
                guard=self._external, source_session=ports.source_session, source_uuid=ports.source_uuid,
                phone_session=ports.phone_session, context=ports.context, qualification_id=ports.qualification_id,
                clock=ports.clock, utc_clock=ports.utc_clock, before_promote=self._owned,freshness_policy=ports.freshness_policy)
        except Exception:
            raise TvVerifyFlowError("tv_verify_flow_config_invalid") from None

    def _now(self):
        value = self._ports.clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvVerifyFlowError("tv_verify_flow_stale")
        return value

    def _external(self):
        freshness_limit(self._ports.freshness_policy,self._freshness_seal,qualification_id=self._ports.qualification_id)
        value = self._ports.guard()
        if value is not None and value is not True:
            raise TvVerifyFlowError("tv_verify_flow_unowned")

    def _request(self):
        values = dict(self._scope._bindings)
        if self._request_ref is not None:
            evidence = self._journal.request_evidence_for(self._scope, reference=self._request_ref)
        else:
            # Legacy factual recovery only. Every NEW input run pins first.
            if values["otp_generation"] < 1:
                raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
            values.update(state="ready_request_otp", otp_generation=values["otp_generation"] - 1)
            values.pop("otp_ciphertext", None)
            evidence = self._journal.otp_request_evidence(TvActionScope.from_job(values))
        if (evidence is None or evidence._device_id != values["assigned_device_id"]
                or evidence._qualification_id != self._ports.qualification_id):
            raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
        return evidence

    def _pin(self, reference):
        current = self._journal._jobs.find_one({"_id": dict(self._scope._bindings)["_id"]})
        if current is None:
            raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
        saved = None
        if "tv_otp_request_ref" in current:
            saved = TvOtpRequestRef.from_metadata(current["tv_otp_request_ref"])
        if reference is not None:
            if not isinstance(reference, TvOtpRequestRef):
                raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
            reference = TvOtpRequestRef.from_metadata(reference.to_metadata())
            if saved is not None and saved != reference:
                raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
        elif saved is not None:
            reference = saved
        else:
            values = dict(self._scope._bindings)
            values.update(state="ready_request_otp", otp_generation=values["otp_generation"] - 1)
            values.pop("otp_ciphertext", None)
            reference = self._journal.request_reference(TvActionScope.from_job(values))
        if reference is None:
            raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
        self._journal.require_otp_challenge(self._scope, request_ref=reference)
        self._request_ref = reference

    def _owned(self):
        selected=None
        if self._ports.owned_snapshot is not None:
            # Exact fresh job/lease/parent snapshot AFTER the external guard;
            # not a cached success or a replacement for final scene checks.
            self._external()
            current,lease,request=self._ports.owned_snapshot.read(self._scope,request_ref=self._request_ref)
            selected=(current,lease)
        else:
            self._journal.require_owned(self._scope, confirmed_otp=True)
            self._external()
            if self._request_ref is not None:
                self._journal.require_otp_challenge(self._scope, request_ref=self._request_ref)
            request = self._request()
            self._external()
        # External/potentially slow context checks finish BEFORE final eligibility.
        # These reads are not atomic with hardware or the other collection; the
        # adapter must retain its qualified exclusive lane throughout the IO.
        values = dict(self._scope._bindings)
        if selected is None:
            lease = self._journal._leases.find_one({"_id": values["assigned_device_id"],
                "owner": values["lease_owner"], "fencing_token": values["device_fencing_token"]})
            current = self._journal._jobs.find_one({"_id": values["_id"]})
        if (current is None or TvActionScope.from_job(current) != self._scope
                or current.get("otp_request_confirmed") is not True
                or current.get("tv_qualification_id") != self._ports.qualification_id
                or current.get("tv_otp_request_qualification_id") != self._ports.qualification_id
                or current.get("tv_otp_request_intent_id") != request._intent_id
                or ("tv_otp_request_ref" in current and
                    TvOtpRequestRef.from_metadata(current["tv_otp_request_ref"]) != self._request_ref)
                or "customer_cancelled_at" in current or current.get("customer_cancel_refund_pending") is True
                or lease is None or type(lease.get("fencing_token")) is not int
                or lease["fencing_token"] != values["device_fencing_token"]
                or any(current.get(name) is not None for name in (
                    "same_mobile_reused_at", "tv_activation_step_at", "activation_delivery_done_at", "tv_apps_checkpoint"))):
            raise TvVerifyFlowError("tv_verify_flow_scope_lost")
        now = _utc(self._ports.utc_clock())
        received = _utc(current.get("otp_received_at"), bson=True)
        deadline = _utc(current.get("customer_action_deadline_at"), bson=True)
        if (not request.recorded_at <= received <= now or received > deadline
                or _utc(current.get("lease_until"), bson=True) <= now
                or _utc(lease.get("lease_until"), bson=True) <= now
                or _utc(current.get("tv_otp_requested_at"), bson=True) != request.observed_at
                or _utc(current.get("tv_otp_request_recorded_at"), bson=True) != request.recorded_at
                or not policy_matches(current, request._freshness_policy,
                    qualification_id=request._qualification_id, field=REQUEST_FRESHNESS)):
            raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
        if any(current.get(name) is not None for name in (
                "myjio_verified_at", "tv_verified_intent_id", "tv_verified_recorded_at")):
            if self._verified is None or not TvVerifiedNumberCheckpoint._recorded(
                    current, self._scope, self._verified):
                raise TvVerifyFlowError("tv_verify_flow_recovery_required")

    def _options(self):
        return dict(observe=self._observe_scene, guard=self._owned,
            source_session=self._ports.source_session, source_uuid=self._ports.source_uuid,
            phone_session=self._ports.phone_session, context=self._ports.context, clock=self._ports.clock,
            request_ref=self._request_ref,freshness_policy=self._ports.freshness_policy)

    def _input_scene(self,*,after,keypad=False):
        from workers.jio_tv_paired_input_observation import observe_prepared_pair
        ports=self._ports
        if keypad and ports.observe_keypad_scene is not None:
            ports=replace(ports,observe_scene=ports.observe_keypad_scene)
        return observe_prepared_pair(ports,after=after)

    def _observe_scene(self,*,after,keypad=False):
        self._limit_candidate=None  # a failed/new read cannot reuse an old candidate
        value=(self._input_scene(after=after,keypad=keypad) if self._ports.prepare_scene_observation is not None
            else self._ports.observe_scene(after=after))
        # A raw candidate is NOT authority. Only the separate review component
        # can validate its original pair/age/identity/current challenge and
        # absence of Submit. Ordinary observations add no extra guard/query.
        self._limit_candidate=((value,after) if self._pre_submit_review and type(value)is TvScene
            and type(value.editor)is TvReadout
            and value.editor.page=="otp"and value.editor.outcome=="otp_attempts_exceeded"else None)
        return value

    def run(self, scope, *, after, request_ref=None):
        if not self._lock.acquire(blocking=False):
            raise TvVerifyFlowError("tv_verify_flow_busy")
        self._scope, self._verified, self._request_ref = scope, None, None
        failure_phase='verify_flow'
        self._limit_candidate=None;self._pre_submit_review=False
        try:
            TvInputJournal._action(scope, "submit_otp")
            if dict(scope._bindings).get("tv_qualification_id") != self._ports.qualification_id:
                raise TvVerifyFlowError("tv_verify_flow_scope_lost")
            self._external()
            held=self._pre_submit_limit.reconcile(scope)
            if held is not None:return held  # observation history is never input authority
            if self._journal.apps_return_evidence(scope) is not None:
                # Exact factual recovery only: NEVER replay entry, Submit or Back.
                snapshot = self._journal._provider_snapshot(scope, "submit_otp")
                if snapshot is None:
                    raise TvVerifyFlowError("tv_verify_flow_recovery_required")
                self._request_ref = snapshot[1]  # Original Submit parent, NOT mutable current pin.
                self._verified = self._journal.verified_number_evidence(scope)
                self._verified_checkpoint.record(scope)
                return self._apps_checkpoint.commit(scope, after=after)
            submitted = self._journal._provider_metadata(scope, "submit_otp")
            if submitted is not None:
                if submitted[4] in NEGATIVE_OTP_OUTCOMES:
                    if self._journal.negative_otp_evidence(scope) is None:
                        raise TvVerifyFlowError("tv_verify_flow_challenge_unconfirmed")
                    self._outcome_committer.commit(scope)
                    return TvInputReceipt(submitted[0], submitted[4])  # never input replay authority
                raise TvVerifyFlowError("tv_verify_flow_recovery_required")
            if any(self._journal.receipt(scope, action) is not None for action in _ACTIONS):
                raise TvVerifyFlowError("tv_verify_flow_recovery_required")
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise TvVerifyFlowError("tv_verify_flow_stale")
            self._pin(request_ref)
            self._owned()
            self._pre_submit_review=True
            entry_after = after
            if self._ports.keypad_navigation is not None:
                failure_phase='open_keypad'
                keypad_options=self._options()
                if self._ports.observe_keypad_scene is not None:
                    keypad_options['observe']=lambda *,after:self._observe_scene(after=after,keypad=True)
                keypad = TvOtpKeypadNavigator(self._journal, scope=scope,
                    ports=self._ports.keypad_navigation,owned_snapshot=self._ports.owned_snapshot,
                    **keypad_options).open(after=after)
                entry_after = keypad.observed_at
            failure_phase='clear_enter_otp'
            entered = TvOtpEntry(journal=self._journal, scope=scope, decrypt_otp=self._ports.decrypt_otp,
                transport=self._ports.transport, points=self._ports.points,
                owned_snapshot=self._ports.owned_snapshot, **self._options()).replace(after=entry_after)
            failure_phase='submit_press'
            result = TvOtpVerifier(journal=self._journal, scope=scope,
                decrypt_otp=self._ports.decrypt_otp, decrypt_mobile=self._ports.decrypt_mobile,
                remote=self._ports.remote, utc_clock=self._ports.utc_clock,
                owned_snapshot=self._ports.owned_snapshot,
                refresh_dispatch=self._ports.prepare_scene_observation is not None,
                **self._options()).verify(after=entered.observed_at)
            self._pre_submit_review=False;self._limit_candidate=None
            if result.state in NEGATIVE_OTP_OUTCOMES:
                self._outcome_committer.commit(scope)
                return result
            self._verified = self._journal.verified_number_evidence(scope)
            failure_phase='verified_checkpoint'
            self._verified_checkpoint.record(scope)
            failure_phase='return_apps'
            returned = TvAppsReturn(journal=self._journal, scope=scope,
                decrypt_mobile=self._ports.decrypt_mobile, remote=self._ports.remote,
                wait_for_transition=self._ports.prepare_scene_observation is not None,
                owned_snapshot=self._ports.owned_snapshot,
                **self._options()).restore(after=self._now())
            self._owned()
            return self._apps_checkpoint.commit(scope, after=returned.observed_at)
        except TvVerifyFlowError as error:
            error.tv_verify_diagnostic=verify_failure(error,failure_phase)
            raise
        except Exception as error:
            diagnostic=verify_failure(error,failure_phase)
            if self._pre_submit_review and self._limit_candidate is not None:
                scene,watermark=self._limit_candidate
                try:
                    return self._pre_submit_limit.commit(scope,reference=self._request_ref,
                        scene=scene,after=watermark)
                except Exception:
                    held=TvVerifyFlowError("tv_verify_flow_held");held.tv_verify_diagnostic=diagnostic
                    raise held from None
            held=TvVerifyFlowError("tv_verify_flow_held");held.tv_verify_diagnostic=diagnostic
            raise held from None
        finally:
            self._scope, self._verified, self._request_ref = None, None, None
            self._limit_candidate=None;self._pre_submit_review=False
            self._lock.release()
