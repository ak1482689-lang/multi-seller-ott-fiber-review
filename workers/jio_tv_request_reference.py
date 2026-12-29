"""Immutable request coordinates, never acceptance or input authority by themselves.

References contain metadata only. Their consumer must resolve the exact intent
and validate its original accepted evidence against the caller's bound scope.
"""
from dataclasses import dataclass, field
import re


class TvRequestReferenceError(RuntimeError):
    def __init__(self):
        self.code = "tv_request_reference_invalid"
        super().__init__(self.code)


_FIELDS = frozenset({"schema", "intent_id", "action", "otp_generation", "otp_expiry_requeues"})
_ACTIONS = frozenset({"generate_otp", "resend_otp"})


@dataclass(frozen=True)
class TvOtpRequestRef:
    schema: int = field(repr=False)
    intent_id: str = field(repr=False)
    action: str = field(repr=False)
    otp_generation: int = field(repr=False)
    otp_expiry_requeues: int = field(repr=False)

    def __post_init__(self):
        if (type(self.schema) is not int or self.schema != 1
                or type(self.intent_id) is not str
                or re.fullmatch(r"[0-9a-f]{64}", self.intent_id) is None
                or type(self.action) is not str or self.action not in _ACTIONS
                or type(self.otp_generation) is not int or self.otp_generation < 0
                or type(self.otp_expiry_requeues) is not int or self.otp_expiry_requeues < 0):
            raise TvRequestReferenceError()

    def to_metadata(self):
        return {"schema": self.schema, "intent_id": self.intent_id, "action": self.action,
                "otp_generation": self.otp_generation, "otp_expiry_requeues": self.otp_expiry_requeues}

    @classmethod
    def from_metadata(cls, value):
        if type(value) is not dict or set(value) != _FIELDS:
            raise TvRequestReferenceError()
        return cls(**value)
