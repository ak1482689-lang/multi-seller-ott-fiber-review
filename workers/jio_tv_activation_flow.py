"""Injected whole-phase TV activation reuse, never native qualification/admission.

The trusted adapter supplies the existing worker's finite run_app and separately
qualified scene/view observations. run_app MUST return or raise only after ALL
its synchronous native work has stopped/drained, including ambiguous transport
failure and control interruption. A host timeout or the declared budget is NOT
such proof. TvAsyncOwner.close proves only its own retained async work drained;
it cannot stop or certify unrelated synchronous device commands. No production
adapter/factory is qualified by constructing these ports.

run_app returns only None (the existing worker's normal return) or literal True.
Failed/ambiguous returns and async/lazy operations are not phase completion.
Its five callbacks are valid only synchronously on the owning call's thread.

This flow retains original history, owns the async owner's final drain, and
delegates all durable Open/completion writes under that native-adapter contract.
"""

import inspect
import logging
import math
import threading
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field

from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_activation_open import TvActivationOpenCommitter
from workers.jio_tv_app_proof import TvAppDispatchProof, TvAppView
from workers.jio_tv_async_owner import TvAsyncOwner, _prefer_error
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_scene import TvScene
from workers.jio_tv_freshness import seal_freshness,freshness_limit


class TvActivationFlowError(RuntimeError):
    def __init__(self, code="tv_activation_flow_held"):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvActivationFailure:
    phase:str
    reason:str


@dataclass(frozen=True)
class TvActivationPorts:
    run_app: Callable = field(repr=False)
    observe_app: Callable = field(repr=False)
    guard: Callable = field(repr=False)
    clock: Callable = field(repr=False)
    native_drain_budget_seconds: float = field(repr=False)
    qualification_id: str = field(repr=False)
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone_session: str = field(repr=False)
    context: str = field(repr=False)
    freshness_policy:object=field(default=None,repr=False)
    native_drain_check:Callable|None=field(default=None,repr=False)
    coalesced_ownership_reads:bool=False


_IDENTITY = ("qualification_id", "source_session", "source_uuid", "phone_session", "context")
_ROWS = {"hoichoi": 3, "jiohotstar": 5, "sonyliv": 17, "zee5": 22}
_CLEAR = frozenset({"clear_data", "confirm_clear", "post_clear_data", "post_confirm_clear"})
_APP = _CLEAR | {"select_target", "open"}


def _finite(value):
    return type(value) in {int, float} and math.isfinite(value)


def _native_drain_confirmed(check):
    """Optional trusted synchronous executor check, NOT async-owner evidence."""
    if check is None:
        return True  # Preserve the separately qualified legacy port contract.
    result = check()
    if inspect.iscoroutine(result) and inspect.getcoroutinestate(result) == inspect.CORO_CREATED:
        result.close()  # Do not start/await a purported synchronous drain check.
    return result is True


class TvActivationFlow:
    def __init__(self, journal, *, ports, owner):
        if (not isinstance(journal, TvInputJournal) or type(ports) is not TvActivationPorts
                or not isinstance(owner, TvAsyncOwner)
                or any(not callable(getattr(ports, name)) for name in
                       ("run_app", "observe_app", "guard", "clock"))
                or (ports.native_drain_check is not None and not callable(ports.native_drain_check))
                or type(ports.coalesced_ownership_reads)is not bool
                or any(type(getattr(ports, name)) is not str or not 1 <= len(getattr(ports, name)) <= 160
                       for name in _IDENTITY)
                or not _finite(ports.native_drain_budget_seconds)
                or ports.native_drain_budget_seconds <= 0):
            raise TvActivationFlowError("tv_activation_flow_config_invalid")
        self._journal, self._ports, self._owner = journal, ports, owner
        self._native_drain_check = ports.native_drain_check
        self._native_guard=ports.guard
        self._coalesced_ownership_reads=ports.coalesced_ownership_reads
        self._freshness_seal=seal_freshness(ports.freshness_policy,qualification_id=ports.qualification_id)
        self._scope = self._committer = None
        self._opened = self._used = False
        self._lock = threading.Lock()
        self._failure=None

    @property
    def last_failure(self):return self._failure

    def _record_failure(self,phase,error):
        if self._failure is not None:return
        values=BaseException.__dict__['__dict__'].__get__(error)
        code=values.get('code')if type(values)is dict else None
        allowed={'tv_activation_executor_held','tv_existing_activation_held','app_action_unverified',
            'tv_native_scene_unqualified','tv_activation_open_scope_lost','tv_activation_scope_lost',
            'tv_activation_already_reserved','tv_activation_history_invalid','tv_activation_open_held',
            'tv_shared_private_guard_held'}
        self._failure=TvActivationFailure(phase,code if type(code)is str and code in allowed else'unavailable')
        # Runtime cleanup deliberately hides provider exceptions. Keep the
        # FIRST fixed stage in the worker log before this retained object is
        # closed, rather than leaving only the generic tv_runtime_held line.
        public_phase=phase if type(phase)is str and phase in{
            'callback_entry','callback_app','callback_proof','callback_ownership','callback_open_record',
            'enter_owner','bind_scope','ownership_before_app','native_app','native_drain','async_drain','completion'}else'unavailable'
        try:
            logging.getLogger(__name__).warning('jio_tv_activation held phase=%s reason=%s',
                public_phase,self._failure.reason)
        except Exception:pass  # Logging must never hide a native/drain failure.

    def _now(self):
        now = self._ports.clock()
        if not _finite(now):
            raise TvActivationFlowError()
        return now

    def _local(self):
        if self._ports.guard is not self._native_guard:raise TvActivationFlowError()
        if self._ports.coalesced_ownership_reads is not self._coalesced_ownership_reads:raise TvActivationFlowError()
        if self._ports.native_drain_check is not self._native_drain_check:
            raise TvActivationFlowError()
        freshness_limit(self._ports.freshness_policy,self._freshness_seal,qualification_id=self._ports.qualification_id)
        return True

    def _external(self):
        self._local()
        decision = self._ports.guard()
        if decision is not None and decision is not True:
            raise TvActivationFlowError()

    def _owned(self):
        # The committer repeats original history, exact job/device owner and
        # fresh UTC deadlines AFTER the final storage/external-guard IO.
        return self._committer.require_owned(budget_seconds=self._ports.native_drain_budget_seconds)

    def _policy(self, *, target_app, action):
        metadata = self._scope._metadata
        if (type(target_app) is not str or target_app != metadata["target_app"]
                or type(action) is not str or action not in _APP
                or (action in _CLEAR and metadata["clear_app_data"] is not True)
                or (action == "open" and metadata["open_app"] is not True)):
            raise TvActivationFlowError()
        self._owned()
        return True

    def _proof(self, *, target_app, action, after):
        metadata = self._scope._metadata
        if (type(target_app) is not str or target_app != metadata["target_app"]
                or type(action) is not str or action not in (_APP | {"navigate_rows"})
                or not _finite(after) or after > self._now()):
            raise TvActivationFlowError()
        self._owned()
        observed = self._ports.observe_app(target_app=target_app, action=action, after=after)
        if (type(observed) is not tuple or len(observed) != 2
                or type(observed[0]) is not TvScene or type(observed[1]) is not TvAppView):
            raise TvActivationFlowError()
        # Never accept a prebuilt proof or lend the retained mutable scope to
        # an observation callback. The worker checks this proof AFTER its last
        # ownership IO immediately before actual native dispatch.
        return TvAppDispatchProof.from_scene(self._scope, *observed, action=action,
            freshness_policy=self._ports.freshness_policy)

    def _entry(self, *, target_app, down_count, after):
        metadata = self._scope._metadata
        if (type(target_app) is not str or target_app != metadata["target_app"]
                or type(down_count) is not int or down_count != _ROWS[target_app]):
            raise TvActivationFlowError()
        proof = self._proof(target_app=target_app, action="navigate_rows", after=after)
        self._owned()
        proof.require_current(target_app=target_app, action="navigate_rows", after=after, now=self._now())
        return True

    def _app(self, *, target_app, action, after):
        if not _finite(after) or after > self._now():
            raise TvActivationFlowError()
        return self._policy(target_app=target_app, action=action)

    def _record_open(self):
        receipt = self._committer.record_open()
        self._opened = True
        return receipt

    def _bind(self, scope):
        if type(scope) is not TvActivationScope or type(scope._metadata) is not dict:
            raise TvActivationFlowError()
        self._scope = deepcopy(scope)
        metadata = self._scope._metadata
        fact = metadata["tv_apps_checkpoint"]
        if (type(fact) is not dict
                or any(type(fact.get(name)) is not str or fact[name] != getattr(self._ports, name)
                       for name in _IDENTITY)
                or metadata.get("tv_qualification_id") != self._ports.qualification_id
                or metadata.get("target_app") not in _ROWS
                or any(type(metadata.get(name)) is not bool for name in ("clear_app_data", "open_app"))
                or self._owner.drain_receipt is not None):
            raise TvActivationFlowError()
        self._external()
        from workers.jio_tv_activation_guard_read import TvActivationNativeGuard
        guard=(self._native_guard.with_local(self._local)if self._coalesced_ownership_reads
            and type(self._native_guard)is TvActivationNativeGuard else self._external)
        self._committer = TvActivationOpenCommitter(self._journal, guard=guard, owner=self._owner,
            coalesced_ownership_reads=self._coalesced_ownership_reads)
        self._committer.reserve(self._scope)

    def run(self, scope):
        if not self._lock.acquire(blocking=False):
            raise TvActivationFlowError("tv_activation_flow_busy")
        try:
            if self._used:
                raise TvActivationFlowError()
            self._used = True
            error, returned, receipt = None, False, None
            active, invalid = False, False
            open_proved, open_proof_used = False, False
            native_thread = threading.current_thread()

            def guarded(callback, *, factual=False, produces_proof=False,label):
                def invoke(*args, **kwargs):
                    nonlocal invalid, open_proved, open_proof_used
                    try:
                        if (not active or threading.current_thread() is not native_thread
                                or (invalid and not factual) or (factual and not open_proved)):
                            raise TvActivationFlowError()
                        is_open_proof = produces_proof and kwargs.get("action") == "open"
                        if is_open_proof:
                            if open_proof_used:
                                raise TvActivationFlowError()
                            open_proof_used = True
                        if factual:
                            open_proved = False  # Consume before factual storage I/O.
                        result = callback(*args, **kwargs)
                        if is_open_proof:
                            if type(result) is not TvAppDispatchProof:
                                raise TvActivationFlowError()
                            result.require_current(target_app=kwargs["target_app"], action="open",
                                after=kwargs["after"], now=self._now())
                        # A foreign/refused hook can invalidate this run while
                        # storage or scene I/O is in progress. Do not return an
                        # earlier approval/proof after that denial.
                        if (not active or threading.current_thread() is not native_thread
                                or (invalid and not factual)):
                            raise TvActivationFlowError()
                        if is_open_proof:
                            open_proved = True
                        return result
                    except BaseException as error:
                        invalid = True
                        self._record_failure(label,error)
                        raise
                return invoke

            phase='enter_owner'
            try:
                # Refuse wrong-thread/held/busy/closed owners before reserving
                # a phase or invoking any native adapter. Enter is read-only
                # eligibility on the same retained owner, not a new Runner.
                self._owner.__enter__()
                phase='bind_scope'
                self._bind(scope)
                phase='ownership_before_app'
                self._owned()
                metadata = self._scope._metadata
                active = True
                try:
                    phase='native_app'
                    native_result = self._ports.run_app(metadata["target_app"], clear_data=metadata["clear_app_data"],
                        open_app=metadata["open_app"], before_tv_navigation=guarded(self._entry,label='callback_entry'),
                        before_app_action=guarded(self._app,label='callback_app'),
                        before_tv_dispatch=guarded(self._proof, produces_proof=True,label='callback_proof'),
                        before_sensitive_step=guarded(self._owned,label='callback_ownership'),
                        # Same-thread synchronous real Open ACK is a fact, not
                        # input authorization. Preserve it even if other input
                        # callbacks were invalidated; no later key is allowed.
                        on_activation_step=guarded(self._record_open, factual=True,label='callback_open_record'))
                    if native_result is not None and native_result is not True:
                        invalid = True
                        if (inspect.iscoroutine(native_result)
                                and inspect.getcoroutinestate(native_result) == inspect.CORO_CREATED):
                            native_result.close()  # Never execute/auto-await an async native port.
                        raise TvActivationFlowError()
                    if invalid:
                        raise TvActivationFlowError()
                finally:
                    # Close every retained hook BEFORE owner cleanup/metadata
                    # completion, including transport/control exceptions.
                    active = False
                if metadata["open_app"] and not self._opened:
                    raise TvActivationFlowError()
                returned = True
            except BaseException as following:  # noqa: BLE001 -- retained native owner must close first.
                self._record_failure(phase,following)
                error = following
            native_drained = False
            try:
                if (self._ports.native_drain_check is not self._native_drain_check
                        or not _native_drain_confirmed(self._native_drain_check)):
                    raise TvActivationFlowError()
                native_drained = True
            except BaseException as following:
                self._record_failure('native_drain',following)
                error = _prefer_error(error, following)
            try:
                self._owner.close()
            except BaseException as following:  # noqa: BLE001 -- control errors survive factual completion.
                self._record_failure('async_drain',following)
                error = _prefer_error(error, following)
            drain = self._owner.drain_receipt
            if native_drained:
                try:
                    if (self._ports.native_drain_check is not self._native_drain_check
                            or not _native_drain_confirmed(self._native_drain_check)):
                        raise TvActivationFlowError()
                except BaseException as following:
                    self._record_failure('native_drain',following)
                    native_drained = False
                    error = _prefer_error(error, following)
            if not self._owner.owns_drain(drain):
                error = _prefer_error(error, TvActivationFlowError())
            elif native_drained and self._committer is not None and (self._opened or returned):
                try:
                    receipt = self._committer.record_completion(drain=drain,
                        cleanup_state="needs_attention" if error is not None else "completed",
                        failure_code="tv_activation_cleanup_incomplete" if error is not None else None)
                except BaseException as following:  # noqa: BLE001 -- ambiguous writes never retry.
                    self._record_failure('completion',following)
                    error = _prefer_error(error, following)
            if error is not None:
                if not isinstance(error, Exception):
                    raise error from None
                raise TvActivationFlowError() from None
            if receipt is None:
                raise TvActivationFlowError()
            return receipt
        finally:
            self._lock.release()
