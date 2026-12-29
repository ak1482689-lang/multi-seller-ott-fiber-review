"""Explicit bounded READ-only authorization, never an input/ready grant.

Fresh physical ownership before and after one observation. Only intermediate
read callbacks use local identity/expiry checks. No result is admitted after a
failed final read. Controller/input guards keep their original fresh DB reads.
Not an atomic cross-collection snapshot or a lease renewal/recovery mechanism.
"""
from datetime import datetime,timezone
from dataclasses import dataclass
import math
import threading
from workers.jio_tv_freshness import seal_freshness,freshness_limit,TvFunctionalTaskWindowPolicy,TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy


class TvSceneReadBracketError(RuntimeError):
    def __init__(self):
        self.code='tv_scene_read_bracket_held';super().__init__(self.code)


@dataclass(frozen=True)
class TvSceneReadBracketFailure:
    """First fixed diagnostic labels only; not read/input authorization."""
    phase:str
    reason:str


_PHASES=frozenset({'entry','authorize_before','authorize_full_guard','authorize_after_guard',
    'begin_before','begin_full_guard','begin_after_guard','begin_original_expiry','begin_admission',
    'finish_before','finish_full_guard','finish_after_guard'})
_REASONS=frozenset({'monotonic_invalid','monotonic_reversed','utc_invalid','utc_reversed',
    'already_held','thread_changed','ports_changed','binding_changed','local_scope_denied',
    'read_deadline_exceeded','original_lease_expired','post_callback_scope_changed','reentry',
    'foreign_binding','full_guard_denied','nested_begin','original_lease_too_short',
    'finish_without_begin','callback_unavailable'})


def _utc(value):
    if type(value)is not datetime:raise ValueError
    return value.replace(tzinfo=timezone.utc)if value.tzinfo is None else value.astimezone(timezone.utc)


class TvSceneReadBracket:
    """One exact source/binding, creating thread, no nested or failed reuse.

The authority callback is the SAME full physical guard as the retained scene;
local_scope is only its non-I/O identity/source/configuration portion. A
trusted factory supplies the expiry from its last successful fresh guard.
Begin requires a lease longer than the selected2s/default or explicit3s bound.
Intermediates enforce that original monotonic and UTC expiry. Final authority
I/O is included in the same deadline; configuration grants no input authority.
"""
    def __init__(self,*,binding,authority,local_scope,lease_until,clock,utc_clock,freshness_policy=None):
        from workers.jio_tv_native_scene import TvNativeSceneBinding
        if (type(binding)is not TvNativeSceneBinding
                or not all(callable(port)for port in(authority,local_scope,lease_until,clock,utc_clock))):
            raise TvSceneReadBracketError()
        binding.require_valid()
        self.freshness_policy=freshness_policy
        self._freshness_seal=seal_freshness(freshness_policy,qualification_id=binding.qualification_id)
        self.binding,self.authority,self.clock=binding,authority,clock
        self._local,self._expiry,self._utc=local_scope,lease_until,utc_clock
        self._thread=threading.current_thread();self._phone=binding.phone
        self._identity=self._signature()
        self._ports=(binding,authority,local_scope,lease_until,clock,utc_clock)
        self._last_clock=-math.inf;self._last_utc=None
        self._active=self._held=self._busy=False;self._deadline=self._until=None
        self._warming=False;self._warm_deadline=self._warm_until=None
        self._failure=None;self._phase='entry'

    @property
    def last_failure(self):
        return self._failure

    def _record_failure(self,reason):
        if self._failure is not None:return
        phase=self._phase
        self._failure=TvSceneReadBracketFailure(
            phase if type(phase)is str and phase in _PHASES else 'unavailable',
            reason if type(reason)is str and reason in _REASONS else 'unavailable')

    def _reject(self,reason):
        # All callers pass fixed internal literals. Never inspect/log a raw
        # exception, callback value, identity, private source or timestamp.
        self._record_failure(reason)
        raise ValueError

    def _signature(self):
        value=self.binding;phone=value.phone
        fields=(value.qualification_id,value.source_uuid,phone.source_session,phone.context,
            phone.device_id,phone.phone_serial,phone.boot_id)
        return tuple((type(item),item)for item in fields)

    def _now(self):
        value=self.clock()
        if type(value)not in(int,float)or not math.isfinite(value):self._reject('monotonic_invalid')
        if value<self._last_clock:self._reject('monotonic_reversed')
        self._last_clock=value;return value

    def _time(self):
        raw=self._utc()
        if type(raw)is not datetime:self._reject('utc_invalid')
        value=_utc(raw)
        if self._last_utc is not None and value<self._last_utc:self._reject('utc_reversed')
        self._last_utc=value;return value

    def _check(self):
        if self._held:self._reject('already_held')
        if threading.current_thread()is not self._thread:self._reject('thread_changed')
        if any(value is not saved for value,saved in zip(
                (self.binding,self.authority,self._local,self._expiry,self.clock,self._utc),self._ports)):
            self._reject('ports_changed')
        if self.binding.phone is not self._phone or self._signature()!=self._identity:self._reject('binding_changed')
        if self._local(self.binding)is not True:self._reject('local_scope_denied')
        self.binding.require_valid()
        freshness_limit(self.freshness_policy,self._freshness_seal,qualification_id=self.binding.qualification_id)
        now=self._now();utc=self._time()
        if self._active:
            if now>self._deadline:self._reject('read_deadline_exceeded')
            if utc>=self._until:self._reject('original_lease_expired')
        if self._warming:
            if self._active or now>self._warm_deadline:self._reject('read_deadline_exceeded')
            if utc>=self._warm_until:self._reject('original_lease_expired')
        # Callback latency or side effects cannot escape the same local scope.
        if (self._held or self.binding.phone is not self._phone or self._signature()!=self._identity
                or any(value is not saved for value,saved in zip(
                    (self.binding,self.authority,self._local,self._expiry,self.clock,self._utc),self._ports))):
            self._reject('post_callback_scope_changed')
        return now,utc

    def _enter(self):
        if self._busy:self._reject('reentry')
        self._busy=True

    def _fail(self,error):
        self._record_failure('callback_unavailable')
        self.abort()
        if not isinstance(error,Exception):raise error
        raise TvSceneReadBracketError()from None

    def authorize(self,binding):
        try:
            self._enter()
            self._phase='authorize_before'
            if binding is not self.binding:self._reject('foreign_binding')
            self._check()
            if not self._active and not self._warming:
                self._phase='authorize_full_guard'
                if self.authority(binding)is not True:self._reject('full_guard_denied')
                self._phase='authorize_after_guard'
                self._check()
            return True
        except BaseException as error:self._fail(error)
        finally:self._busy=False

    def begin(self):
        try:
            self._enter()
            self._phase='begin_before'
            if self._active or self._warming:self._reject('nested_begin')
            self._check()
            self._phase='begin_full_guard'
            if self.authority(self.binding)is not True:self._reject('full_guard_denied')
            self._phase='begin_after_guard'
            now,utc=self._check();self._phase='begin_original_expiry';until=_utc(self._expiry())
            budget=freshness_limit(self.freshness_policy,self._freshness_seal)
            if type(self.freshness_policy)is TvFunctionalTaskWindowPolicy:
                budget=min(budget,(until-utc).total_seconds())
                if budget<=0:self._reject('original_lease_too_short')
            elif (until-utc).total_seconds()<=budget:self._reject('original_lease_too_short')
            self._until=until;self._deadline=now+budget;self._active=True
            self._phase='begin_admission'
            self._check();return True
        except BaseException as error:self._fail(error)
        finally:self._busy=False

    def begin_phone_warmup(self):
        """Optional finite greeting-only READ bracket; no sample/scene grant.

        The trusted scene producer must not acquire PRE/image/POST samples in
        this stage. It must prove the exact entered phone reader is unconsumed
        before begin_after_phone_warmup(). Default begin() is unchanged.
        """
        try:
            self._enter();self._phase='begin_before'
            if self._active or self._warming:self._reject('nested_begin')
            self._check();self._phase='begin_full_guard'
            if self.authority(self.binding)is not True:self._reject('full_guard_denied')
            self._phase='begin_after_guard';now,utc=self._check()
            self._phase='begin_original_expiry';until=_utc(self._expiry())
            # Greeting-only IO has its own finite watchdog, not a frame TTL.
            # Task-window reads already use an explicit10s host phase budget;
            # keep the full greeting+fresh boundary guard consistent with it.
            # The explicitly qualified5s producer already has a5s greeting
            # watchdog. Do not reject its still-unconsumed greeting at2s.
            # No PRE/image/POST frame exists here; their ORIGINAL5s window
            # starts only AFTER a new full physical guard at the boundary.
            budget=(10 if type(self.freshness_policy)is TvFunctionalTaskWindowPolicy else
                min(10,freshness_limit(self.freshness_policy,self._freshness_seal))
                    if type(self.freshness_policy)is TvFunctionalFreshnessPolicy else
                5 if type(self.freshness_policy)is TvStandbyFreshnessPolicy else 2)
            if (until-utc).total_seconds()<=budget:self._reject('original_lease_too_short')
            self._warm_deadline=now+budget;self._warm_until=until;self._warming=True
            self._phase='begin_admission';self._check();return True
        except BaseException as error:self._fail(error)
        finally:self._busy=False

    def begin_after_phone_warmup(self):
        """End an unconsumed greeting, freshly fence BEFORE any scene sample.

        This starts a new observation, never retimestamps/revives a sample.
        Authority latency still counts against the original warmup deadline;
        the complete PRE/image/POST/drain/final guard keeps its selected sealed
        scene policy and ORIGINAL lease/request deadline. No samples exist yet.
        """
        try:
            self._enter();self._phase='begin_before'
            if self._active or not self._warming:self._reject('nested_begin')
            self._check();original=(self._warm_deadline,self._warm_until)
            self._phase='begin_full_guard'
            if self.authority(self.binding)is not True:self._reject('full_guard_denied')
            self._phase='begin_after_guard';now,utc=self._check()
            if not self._warming or (self._warm_deadline,self._warm_until)!=original:
                self._reject('post_callback_scope_changed')
            self._phase='begin_original_expiry';until=_utc(self._expiry())
            budget=freshness_limit(self.freshness_policy,self._freshness_seal)
            if type(self.freshness_policy)is TvFunctionalTaskWindowPolicy:
                budget=min(budget,(until-utc).total_seconds())
                if budget<=0:self._reject('original_lease_too_short')
            elif (until-utc).total_seconds()<=budget:self._reject('original_lease_too_short')
            self._warming=False;self._warm_deadline=self._warm_until=None
            self._until=until;self._deadline=now+budget;self._active=True
            self._phase='begin_admission';self._check();return True
        except BaseException as error:self._fail(error)
        finally:self._busy=False

    def finish(self):
        try:
            self._enter()
            self._phase='finish_before'
            if not self._active:self._reject('finish_without_begin')
            self._check();deadline,until=self._deadline,self._until
            # Withdraw the intermediate read permission BEFORE final network
            # I/O. A callback/re-entry cannot extend or resurrect this bracket.
            self._active=False
            self._phase='finish_full_guard'
            if self.authority(self.binding)is not True:self._reject('full_guard_denied')
            self._phase='finish_after_guard'
            now,utc=self._check()
            if now>deadline:self._reject('read_deadline_exceeded')
            if utc>=until:self._reject('original_lease_expired')
            self._deadline=self._until=None;return True
        except BaseException as error:self._fail(error)
        finally:self._busy=False

    def abort(self):
        """Terminal local withdrawal only; no DB/native input or cleanup I/O."""
        self._held=True;self._active=False;self._deadline=self._until=None
        self._warming=False;self._warm_deadline=self._warm_until=None
