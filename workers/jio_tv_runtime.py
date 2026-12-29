"""Explicitly injected LOCAL TV flow runtime, not native admission/readiness.

The trusted factory retains qualified resources and wires synchronous scene
ports with owner.call(retained_scene.observe, ...). This runtime owns that async
owner's lifetime, not OBS connections, native qualification or queue admission.
Existing controllers alone commit job transitions. Unsupported phases hold.
"""
import math
import threading
from dataclasses import replace

from workers.jio_tv_activation_flow import TvActivationFlow, TvActivationPorts
from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_async_owner import TvAsyncOwner
from workers.jio_tv_idle_cleanup import TvCleanupPorts, TvCleanupScope, TvIdleCleanup
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_request_flow import TvRequestFlow, TvRequestPorts
from workers.jio_tv_resend import TvResendFlow, TvResendPorts
from workers.jio_tv_verify_flow import TvVerifyFlow, TvVerifyPorts
from workers.jio_tv_verify import verify_failure
from workers.jio_tv_apps_checkpoint import TvAppsCheckpointReceipt


class TvRuntimeError(RuntimeError):
    def __init__(self, code):
        if type(code) is not str or code not in {
            "tv_runtime_config_invalid", "tv_runtime_held", "tv_runtime_busy",
            "tv_runtime_scope_lost", "tv_runtime_phase_unavailable", "tv_runtime_stale",
        }:
            code = "tv_runtime_held"
        self.code = code
        super().__init__(code)


class TvJobRuntime:
    def __init__(self, journal, *, owner, qualification_id, request_ports=None,
                 verify_ports=None, resend_ports=None, cleanup_ports=None, activation_ports=None,
                 private_guard=None,continue_after_verify=False,continue_registered_number=False):
        if (not isinstance(journal, TvInputJournal) or not isinstance(owner, TvAsyncOwner)
                or not isinstance(qualification_id, str) or not 1 <= len(qualification_id) <= 160
                or type(continue_after_verify)is not bool
                or type(continue_registered_number)is not bool
                or(continue_registered_number and(type(request_ports)is not TvRequestPorts
                    or not(request_ports.reuse_registered_number is True or request_ports.direct_standby_editor is True)
                    or type(activation_ports)is not TvActivationPorts
                    or request_ports.clock is not activation_ports.clock))
                or(continue_after_verify and(type(verify_ports)is not TvVerifyPorts or type(activation_ports)is not TvActivationPorts
                    or verify_ports.clock is not activation_ports.clock))
                or (private_guard is not None and not callable(private_guard))):
            raise TvRuntimeError("tv_runtime_config_invalid")
        self.owner, self._journal = owner, journal
        self._qualification_id = qualification_id
        self._private_guard = private_guard
        self._continue_after_verify=continue_after_verify
        self._continue_registered_number=continue_registered_number
        self._flows, self._ports = {}, {}
        self._entered = self._closed = self._used = False
        self._failure=None
        self._lock = threading.Lock()
        identities = []
        policies=[]
        try:
            for phase, ports, kind, controller in (
                ("request", request_ports, TvRequestPorts, TvRequestFlow),
                ("verify", verify_ports, TvVerifyPorts, TvVerifyFlow),
                ("resend", resend_ports, TvResendPorts, TvResendFlow),
                ("cleanup", cleanup_ports, TvCleanupPorts, TvIdleCleanup),
                ("activate", activation_ports, TvActivationPorts, TvActivationFlow),
            ):
                if ports is None:
                    continue
                if not isinstance(ports, kind):
                    raise TypeError
                if phase != "resend" and ports.qualification_id != qualification_id:
                    raise ValueError
                if private_guard is not None:
                    original_guard = ports.guard
                    if not callable(original_guard):
                        raise ValueError
                    from workers.jio_tv_shared_private_guard import shares_private

                    def guarded(original=original_guard):
                        decision = original()
                        if decision is not None and decision is not True:
                            return False
                        if private_guard() is not True:
                            return False
                        return decision

                    # Exact opt-in native composition already performs this
                    # private phase/reservation check in the SAME fresh query.
                    # No result is retained or reused by a later callback.
                    if original_guard is not private_guard and not shares_private(original_guard,private_guard):
                        from workers.jio_tv_activation_guard_read import TvActivationNativeGuard
                        if (phase=='activate'and ports.coalesced_ownership_reads is True
                                and type(original_guard)is TvActivationNativeGuard):
                            ports=replace(ports,guard=original_guard.with_private(private_guard))
                        else:
                            ports = replace(ports, guard=guarded)
                identities.append((ports.source_session, ports.source_uuid,
                                   ports.phone_session, ports.context))
                policies.append(ports.freshness_policy)
                self._flows[phase] = (controller(journal, ports=ports, owner=owner)
                                      if phase == "activate" else controller(journal, ports=ports))
                self._ports[phase] = ports
            if(not identities or any(value != identities[0] for value in identities)
                    or any(value is not policies[0]for value in policies)):
                raise ValueError
        except Exception:  # noqa: BLE001 -- never expose port/private configuration errors.
            raise TvRuntimeError("tv_runtime_config_invalid") from None

    def uses(self, jobs, device_leases):
        return self._journal._jobs is jobs and self._journal._leases is device_leases

    @property
    def last_failure(self):return self._failure

    def __enter__(self):
        if self._closed or self._entered:
            raise TvRuntimeError("tv_runtime_held")
        self.owner.__enter__()
        self._entered = True
        return self

    def close(self):
        if not self._closed:
            receipt = self.owner.close()  # drain completes before the device fence is released
            if not self.owner.owns_drain(receipt):
                raise TvRuntimeError("tv_runtime_held")
            self._closed = True

    def __exit__(self, *_):
        self.close()

    def run(self, job):
        return self._run(job)

    def prepare_request(self, job):
        """Private qualification only; stop before number entry/OTP request."""
        return self._run(job,preparation_only=True)

    def _run(self, job, *, preparation_only=False):
        if not self._lock.acquire(blocking=False):
            raise TvRuntimeError("tv_runtime_busy")
        try:
            if self._closed or not self._entered or self._used:
                raise TvRuntimeError("tv_runtime_held")
            self._used = True
            if preparation_only and(self._private_guard is None or type(job)is not dict
                    or job.get('state')!='ready_request_otp'
                    or type(job.get('otp_expiry_requeues',0))is not int
                    or job.get('otp_expiry_requeues',0)!=0):
                raise TvRuntimeError('tv_runtime_phase_unavailable')
            if type(job) is dict and job.get("state") == "ready_stb":
                # Consumed OTP cannot be reconstructed as TvActionScope.
                # Original Apps history is independently validated before the
                # existing activation function receives any input callback.
                scope = TvActivationScope.from_job(self._journal, job)
                if (scope._metadata["tv_qualification_id"] != self._qualification_id
                        or job.get("recovery_state") is not None):
                    raise TvRuntimeError("tv_runtime_scope_lost")
                flow = self._flows.get("activate")
                if flow is None:
                    raise TvRuntimeError("tv_runtime_phase_unavailable")
                return flow.run(scope)
            scope = TvActionScope.from_job(job)
            if (dict(scope._bindings).get("tv_qualification_id") != self._qualification_id
                    or job.get("recovery_state") is not None):
                raise TvRuntimeError("tv_runtime_scope_lost")
            phase = scope.phase
            from workers.jio_tv_mobile_change import is_number_replacement
            if phase == "request" and dict(scope._bindings)["otp_expiry_requeues"] > 0 and not is_number_replacement(job):
                phase = "resend"
            flow, ports = self._flows.get(phase), self._ports.get(phase)
            if flow is None:
                raise TvRuntimeError("tv_runtime_phase_unavailable")
            if phase == "request":
                if preparation_only:
                    from workers.jio_tv_preparation_return import TvPreparationReturn
                    prepared=flow.run(scope,preparation_only=True)
                    return TvPreparationReturn(self._journal,ports=self._ports['request']).restore(scope,prepared)
                result = flow.run(scope)
                if self._continue_registered_number:
                    from workers.jio_tv_registered_number import TvRegisteredNumberReceipt
                    if type(result) is TvRegisteredNumberReceipt and result.state == 'applied':
                        return self._continue_registered_activation(scope)
                return result
            after = ports.clock()
            if type(after) not in {int, float} or not math.isfinite(after):
                raise TvRuntimeError("tv_runtime_stale")
            result=flow.run(scope, after=after)
            if phase=='verify'and self._continue_after_verify:
                return self._continue_verified_activation(scope,result)
            return result
        except TvRuntimeError as error:
            self._failure=verify_failure(error)
            held=TvRuntimeError(error.code);held.tv_verify_diagnostic=self._failure
            raise held from None
        except Exception as error:  # noqa: BLE001 -- private details never leave this boundary.
            self._failure=verify_failure(error)
            held=TvRuntimeError("tv_runtime_held");held.tv_verify_diagnostic=self._failure
            raise held from None
        finally:
            self._lock.release()

    def _continue_verified_activation(self,verify_scope,result):
        """Only THIS run's fresh promotion can use the retained source epoch.

        A saved/already-applied checkpoint cannot authorize a reconstructed
        runtime, re-label a new source with its old ID, or replay verification.
        Activation keeps its own durable reservation, final native proof and
        owner-drain/completion rules; this bridge does not bypass any of them.
        """
        if type(result)is not TvAppsCheckpointReceipt or result.state!='applied':
            return result
        original=dict(verify_scope._bindings)
        current=self._journal._jobs.find_one({'_id':original['_id']})
        if type(current)is not dict or current.get('state')!='ready_stb':
            raise TvRuntimeError('tv_runtime_scope_lost')
        scope=TvActivationScope.from_job(self._journal,current)
        fact=scope._metadata['tv_apps_checkpoint']
        binding=fact['activation_binding']
        ports=self._ports['activate']
        if (binding.get('verify_revision')!=verify_scope._revision
                or any(current.get(key)!=original[key]or type(current.get(key))is not type(original[key])
                    for key in('_id','number_backend','assigned_device_id','lease_owner',
                        'device_fencing_token','otp_generation','cycle_number','job_kind','tv_qualification_id'))
                or any(fact.get(key)!=getattr(ports,key)for key in
                    ('qualification_id','source_session','source_uuid','phone_session','context'))
                or(self._private_guard is not None and self._private_guard()is not True)):
            raise TvRuntimeError('tv_runtime_scope_lost')
        return self._flows['activate'].run(scope)

    def _continue_registered_activation(self, request_scope):
        """Same live request/epoch, exact Profile match, SAME existing activation."""
        original = dict(request_scope._bindings)
        current = self._journal._jobs.find_one({'_id': original['_id']})
        scope = TvActivationScope.from_job(self._journal, current)
        fact = scope._metadata['tv_apps_checkpoint']
        binding = fact['activation_binding']
        ports = self._ports['activate']
        if (request_scope.phase != 'request'
                or binding.get('number_proof') not in {'registered_profile','registered_profile_after_same_number'}
                or(binding.get('number_proof')=='registered_profile_after_same_number'
                    and self._ports['request'].direct_standby_editor is not True)
                or binding.get('verify_revision') != request_scope._revision
                or any(type(current.get(key)) is not type(original[key]) or current.get(key) != original[key]
                    for key in ('_id', 'number_backend', 'assigned_device_id', 'lease_owner',
                        'device_fencing_token', 'otp_generation', 'cycle_number', 'job_kind', 'tv_qualification_id'))
                or any(fact.get(key) != getattr(ports, key) for key in
                    ('qualification_id', 'source_session', 'source_uuid', 'phone_session', 'context'))
                or(self._private_guard is not None and self._private_guard() is not True)):
            raise TvRuntimeError('tv_runtime_scope_lost')
        return self._flows['activate'].run(scope)

    def run_cleanup(self, job, *, owner, fencing_token):
        """One terminal metadata scope; never reinterpret it as an active job."""
        if not self._lock.acquire(blocking=False):
            raise TvRuntimeError("tv_runtime_busy")
        try:
            if self._closed or not self._entered or self._used:
                raise TvRuntimeError("tv_runtime_held")
            self._used = True
            scope = TvCleanupScope.from_job(job, owner=owner, fencing_token=fencing_token)
            if scope._metadata["tv_qualification_id"] != self._qualification_id:
                raise TvRuntimeError("tv_runtime_scope_lost")
            flow, ports = self._flows.get("cleanup"), self._ports.get("cleanup")
            if flow is None:
                raise TvRuntimeError("tv_runtime_phase_unavailable")
            after = ports.clock()
            if type(after) not in {int, float} or not math.isfinite(after):
                raise TvRuntimeError("tv_runtime_stale")
            return flow.run(scope, after=after)
        except TvRuntimeError as error:
            raise TvRuntimeError(error.code) from None
        except Exception as error:  # noqa: BLE001 -- terminal metadata/native errors remain private.
            self._failure=verify_failure(error,phase='cleanup_readback')
            held=TvRuntimeError("tv_runtime_held");held.tv_verify_diagnostic=self._failure
            raise held from None
        finally:
            self._lock.release()
