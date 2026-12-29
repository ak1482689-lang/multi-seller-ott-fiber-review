"""Pure rules for the STB MyJio keypad; no device/provider access.

This is not a ready TV backend. Callers must independently establish fresh
screen/focus evidence and order authorization before executing a plan.
"""
from dataclasses import dataclass, field
import re


@dataclass(frozen=True)
class KeypadPlan:
    keys: tuple[str, ...] = field(repr=False)
    final_position: int
    digit_count: int


def _position(value: int) -> None:
    if type(value) is not int or not 0 <= value <= 10:
        raise ValueError("Invalid TV keypad position")


def _move(start: int, end: int) -> tuple[str, ...]:
    return ("RIGHT",) * (end - start) if end >= start else ("LEFT",) * (start - end)


def plan_digits(value: str, current_position: int = 0) -> KeypadPlan:
    """Use Delete=0, 1..9=1..9, digit zero=10; never wrap or reset per digit."""
    _position(current_position)
    if not isinstance(value, str) or re.fullmatch(r"[0-9]{1,10}", value) is None:
        raise ValueError("Invalid TV keypad digits")
    keys: tuple[str, ...] = ()
    for digit in value:
        target = 10 if digit == "0" else int(digit)
        keys += _move(current_position, target) + ("OK",)
        current_position = target
    return KeypadPlan(keys, current_position, len(value))


def plan_clear(current_position: int, count: int) -> KeypadPlan:
    """Clear only a known observed count; an empty field needs no roundtrip."""
    _position(current_position)
    if type(count) is not int or not 0 <= count <= 10:
        raise ValueError("Invalid TV keypad clear count")
    if count == 0:
        return KeypadPlan((), current_position, 0)
    return KeypadPlan(_move(current_position, 0) + ("OK",) * count, 0, 0)


def classify_outcome(page: str, text: str) -> str:
    """Classify *scoped* TV text, not inferred provider success/OTP expiry.

    The sent banner remains behind OTP results, so terminal outcomes override
    that banner. Conflicting terminal results and wrong-page text are unknown.
    Freshness, toast lifecycle, source identity and exact-number readback are
    separate obligations of the capture/controller integration.
    """
    if page not in {"number", "otp"} or not isinstance(text, str):
        return "unknown"
    normalized = " ".join(text.lower().split())
    if re.search(r"\bloading\b", normalized):
        return "loading"
    if page == "number":
        if re.search(r'\bauthentication failed\b|\botp max attempts exceeded\b|\buser[il]sactive\b',normalized):
            return 'unknown'
        if re.search(r"\bexisting number and new number (?:can not|cannot) be same\b", normalized):
            return "same_number"
        return "unknown"
    outcomes = []
    if re.search(r"\botp max attempts exceeded\b", normalized):
        outcomes.append("otp_attempts_exceeded")
    if re.search(r"\bauthentication failed\b", normalized):
        outcomes.append("otp_rejected")
    if re.search(r"\botp (?:(?:has|is) )?expired\b", normalized):
        outcomes.append("otp_expired")
    if re.search(r"\bregistered mobile number updated successfully\b", normalized):
        outcomes.append("updated")
    if len(outcomes) > 1:
        return "unknown"
    if outcomes:
        return outcomes[0]
    if re.search(r"\botp has been sent successfully\b", normalized):
        return "otp_sent"
    return "unknown"
