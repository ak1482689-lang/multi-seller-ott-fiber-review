"""Bind the existing calibrated app routine; no second UI sequence or admission.

The trusted native_call(invoke_once) executor MUST synchronously stop/drain ALL
of its native descendants on every return/control error. native_drain() must
confirm that exact executor, not a heartbeat or the OBS owner's close. Both
ports need separate actual-device qualification; constructing this builder is
not such proof, a default executor, or permission to enable the TV queue.
"""
from copy import deepcopy
import inspect
import math
import threading
from types import MethodType

from workers.jio_tv_activation_flow import TvActivationPorts
from workers.jio_tv_async_owner import TvAsyncOwner, _prefer_error
from workers.jio_tv_native_scene import TvNativeSceneSession


class TvExistingActivationError(RuntimeError):
    def __init__(self):
        self.code = 'tv_existing_activation_held'
        super().__init__(self.code)


_OPTIONS = frozenset({'clear_data', 'open_app', 'before_tv_navigation',
    'before_app_action', 'before_tv_dispatch', 'before_sensitive_step', 'on_activation_step'})
_CALLBACKS = _OPTIONS - {'clear_data', 'open_app'}
_TARGETS = frozenset({'sonyliv', 'hoichoi', 'jiohotstar', 'zee5'})


def _synchronous(value):
    if inspect.iscoroutine(value) and inspect.getcoroutinestate(value) == inspect.CORO_CREATED:
        value.close()
    return value is None or value is True


class TvExistingActivationPortBuilder:
    def __init__(self, *, clock, native_call, native_drain, native_drain_budget_seconds,coalesced_ownership_reads=False):
        if (not all(callable(port) for port in (clock, native_call, native_drain))
                or type(native_drain_budget_seconds) not in (int, float)
                or not math.isfinite(native_drain_budget_seconds)
                or not 0 < native_drain_budget_seconds <= 120 or type(coalesced_ownership_reads)is not bool):
            raise TvExistingActivationError()
        self._clock, self._call, self._drain = clock, native_call, native_drain
        self._budget = native_drain_budget_seconds
        self._coalesced_ownership_reads=coalesced_ownership_reads

    def __call__(self, worker, metadata, identity, observe, guard, owner, *, session,
                 registered_number_request=False):
        try:
            method = worker.clear_and_open_app
            config, device = worker.config, worker.device
            if (type(session) is not TvNativeSceneSession or type(owner) is not TvAsyncOwner
                    or session.identity is not identity or session.clock is not self._clock
                    or not all(callable(port) for port in (observe, guard))
                    or type(method) is not MethodType or method.__self__ is not worker
                    or device.config is not config or type(metadata) is not dict
                    or type(metadata.get('_id')) is not str or not metadata['_id']
                    or type(registered_number_request) is not bool
                    or metadata.get('state') != ('ready_request_otp' if registered_number_request else 'ready_verify_otp')
                    or metadata.get('number_backend') != 'tv'
                    or metadata.get('tv_qualification_id') != identity.qualification_id
                    or metadata.get('assigned_device_id') != config.device_id
                    or metadata.get('lease_owner') != config.worker_id
                    or type(metadata.get('device_fencing_token')) is not int
                    or type(worker._device_fencing_token) is not int
                    or metadata['device_fencing_token'] != worker._device_fencing_token
                    or config.dry_run is not False or metadata.get('target_app') not in _TARGETS
                    or any(type(metadata.get(key)) is not bool for key in ('clear_app_data', 'open_app'))):
                raise ValueError
            owner.__enter__()  # Eligibility only; no source/input operation.
            policy = session.freshness_policy
            clock = self._clock
            identity_values = vars(identity).copy()
            expected = deepcopy({key: metadata[key] for key in
                ('target_app', 'clear_app_data', 'open_app')})
            frozen = (config.adb_path, config.phone_serial, config.device_id,
                config.worker_id, worker._device_fencing_token)
            call_port, drain_port, budget = self._call, self._drain, self._budget
        except Exception:
            raise TvExistingActivationError() from None

        thread = threading.current_thread()
        used = running = held = False
        drained = True  # Before invocation this executor owns no native work.

        def current():
            actual = worker.clear_and_open_app
            if (held or threading.current_thread() is not thread
                    or type(actual) is not MethodType or actual.__self__ is not worker
                    or actual.__func__ is not method.__func__
                    or worker.config is not config or worker.device is not device or device.config is not config
                    or config.dry_run is not False or session.clock is not clock
                    or (config.adb_path, config.phone_serial, config.device_id,
                        config.worker_id, worker._device_fencing_token) != frozen
                    or session.identity is not identity or vars(identity) != identity_values
                    or not session._same_source() or session.freshness_policy is not policy
                    or guard() is not True):
                raise TvExistingActivationError()
            session.freshness_seconds()

        def native_drained():
            # Pure retained executor state: source closure is deliberately not
            # required here, and no old frame/lease decision becomes a grant.
            if threading.current_thread() is not thread:
                raise TvExistingActivationError()
            return not running and drained

        def observe_app(**options):
            current()
            return owner.call(session.observe_app, **options)

        def run_app(target_app, **options):
            nonlocal used, running, held, drained
            if used or running:
                raise TvExistingActivationError()
            current()
            if (type(target_app) is not str or target_app != expected['target_app']
                    or set(options) != _OPTIONS
                    or any(not callable(options[key]) for key in _CALLBACKS)
                    or type(options['clear_data']) is not bool or type(options['open_app']) is not bool
                    or options['clear_data'] is not expected['clear_app_data']
                    or options['open_app'] is not expected['open_app']):
                raise TvExistingActivationError()
            used = running = True
            drained = False
            active, invoked, invalid = True, False, False
            error, result = None, None

            def invoke_once():
                nonlocal invoked, invalid
                try:
                    if not active or invoked or invalid or threading.current_thread() is not thread:
                        raise TvExistingActivationError()
                    current()
                    invoked = True
                    value = method(target_app, **options)  # SAME existing app routine.
                    if not _synchronous(value):
                        raise TvExistingActivationError()
                    return value
                except BaseException:
                    invalid = True
                    raise

            try:
                result = call_port(invoke_once)
                if not _synchronous(result) or not invoked or invalid:
                    raise TvExistingActivationError()
            except BaseException as following:
                error = following
            finally:
                active = False  # A retained/foreign executor cannot invoke later.
                try:
                    confirmation = drain_port()
                    _synchronous(confirmation)  # Close an unstarted coroutine, never await it.
                    if confirmation is not True:
                        raise TvExistingActivationError()
                    drained = True
                except BaseException as following:
                    error = _prefer_error(error, following)
                running = False
            if error is None:
                try:
                    current()
                except BaseException as following:
                    error = following
            if error is not None:
                held = True
                if not isinstance(error, Exception):
                    raise error from None
                raise TvExistingActivationError() from None
            return result

        return TvActivationPorts(run_app=run_app, observe_app=observe_app, guard=guard,
            clock=clock, native_drain_budget_seconds=budget, **identity_values,
            freshness_policy=policy, native_drain_check=native_drained,
            coalesced_ownership_reads=self._coalesced_ownership_reads)
