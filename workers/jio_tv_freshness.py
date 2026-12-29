"""Scoped policies; default2s, qualified3s/5s/20s, or private task-window mode.

Trusted composition only: not an environment flag, order setting, admission,
source/lease proof or timestamp refresh. Native read IO has separate finite
budgets; it never renews the original task, lease or OTP deadline.
"""
from dataclasses import dataclass,field
import math
AGE_UNSET=object()


class TvFreshnessError(RuntimeError):
    def __init__(self):
        self.code='tv_freshness_policy_unqualified';super().__init__(self.code)


@dataclass(frozen=True)
class TvFreshnessPolicy:
    qualification_id:str=field(repr=False)
    seconds:int=3

    def __post_init__(self):self.require_valid()

    def require_valid(self):
        if(type(self.qualification_id)is not str or not 1<=len(self.qualification_id)<=160
                or any(ord(c)<32 for c in self.qualification_id)
                or type(self.seconds)is not int or self.seconds!=3):raise TvFreshnessError()

    def __deepcopy__(self,memo):
        # Immutable configuration identity must survive copying private scene
        # evidence. It is not a copied/cached source or ownership decision.
        self.require_valid();memo[id(self)]=self;return self


@dataclass(frozen=True)
class TvFunctionalFreshnessPolicy:
    """Owner-approved NEW TV flow only;5s default or explicit20s composition.

    This bounds the original whole scene, not the provider OTP/customer
    deadline. Arbitrary ages, environment values and timestamp repair remain
    invalid. Historical5s receipts retain their exact original semantics.
    """
    qualification_id:str=field(repr=False)
    seconds:int=5

    def __post_init__(self):self.require_valid()

    def require_valid(self):
        if(type(self.qualification_id)is not str or not 1<=len(self.qualification_id)<=160
                or any(ord(c)<32 for c in self.qualification_id)
                or type(self.seconds)is not int or self.seconds not in {5,20}):raise TvFreshnessError()

    def __deepcopy__(self,memo):
        self.require_valid();memo[id(self)]=self;return self


@dataclass(frozen=True)
class TvStandbyFreshnessPolicy:
    """Owner-approved20s for the expiring Home/number standby checkpoints.

    Not the order/OTP/activation policy and never a renewed lease or a
    retimestamped sample. Only trusted standby composition selects it.
    """
    qualification_id:str=field(repr=False)
    seconds:int=20

    def __post_init__(self):self.require_valid()

    def require_valid(self):
        if(type(self.qualification_id)is not str or not 1<=len(self.qualification_id)<=160
                or any(ord(c)<32 for c in self.qualification_id)
                or type(self.seconds)is not int or self.seconds!=20):raise TvFreshnessError()

    def __deepcopy__(self,memo):
        self.require_valid();memo[id(self)]=self;return self


@dataclass(frozen=True)
class TvFunctionalTaskWindowPolicy:
    """No separate short frame TTL in an owned PRIVATE functional task.

    900s is the existing maximum private-task envelope, not a claim that an
    old frame is fresh. Source/session/sequence, current job/fence, semantic
    page/number checks and one-use input remain mandatory. Native IO watchdogs
    remain separate finite bounds. Original OTP expiry is unchanged. The read bracket is clamped to the
    ORIGINAL lease/request deadline, never renewed by an observation.
    """
    qualification_id:str=field(repr=False)
    seconds:int=900

    def __post_init__(self):self.require_valid()

    def require_valid(self):
        if(type(self.qualification_id)is not str or not 1<=len(self.qualification_id)<=160
                or any(ord(c)<32 for c in self.qualification_id)
                or type(self.seconds)is not int or self.seconds!=900):raise TvFreshnessError()

    def __deepcopy__(self,memo):
        self.require_valid();memo[id(self)]=self;return self


def seal_freshness(policy,*,qualification_id=None):
    if policy is None:return None
    if type(policy)not in(TvFreshnessPolicy,TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy,TvFunctionalTaskWindowPolicy):raise TvFreshnessError()
    policy.require_valid()
    if qualification_id is not None and policy.qualification_id!=qualification_id:raise TvFreshnessError()
    return(policy,policy.qualification_id,policy.seconds)


def qualified_freshness(policy,qualification_id):
    if policy is not None and type(qualification_id)is not str:raise TvFreshnessError()
    return seal_freshness(policy,qualification_id=qualification_id)


def freshness_limit(policy,seal,*,qualification_id=None):
    if policy is None:
        if seal is not None:raise TvFreshnessError()
        return 2
    current=seal_freshness(policy,qualification_id=qualification_id)
    if(type(seal)is not tuple or len(seal)!=3 or seal[0]is not policy or current[1:]!=seal[1:]):
        raise TvFreshnessError()
    return current[2]


def scene_freshness(scene,policy,seal):
    if scene.freshness_policy is not policy:raise TvFreshnessError()
    return freshness_limit(policy,seal)


def configured_age(policy,seal,requested=AGE_UNSET):
    maximum=freshness_limit(policy,seal)
    if requested is AGE_UNSET:return maximum
    if type(requested)not in(int,float)or not math.isfinite(requested)or not 0<requested<=maximum:
        raise TvFreshnessError()
    return requested
