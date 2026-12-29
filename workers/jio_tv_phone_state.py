"""Pure explicit passive phone state. No input proof, native factory or I/O.

Only the demonstrated policy/WindowManager schema is recognized. Unknown or
transitioning lock/display/IME state is never interpreted as ready. Result
keeps ORIGINAL sample times and cannot satisfy PhoneEvidence/TvScene types.
Physical schema/transition qualification and live input guards remain external.
"""
from dataclasses import dataclass, field
import math
import re
from uuid import UUID

from workers.jio_tv_ime_window import parse_ime_window
from workers.jio_tv_passive_phone import TvPassivePhoneSnapshot, READS, _exact_foreground
from workers.jio_tv_phone_raw import TvPhoneRawRead


class TvPhoneStateError(RuntimeError):
    def __init__(self):
        self.code = "tv_phone_state_unqualified"
        super().__init__(self.code)


@dataclass(frozen=True, slots=True)
class WindowPolicyState:
    screen_on: bool | None = None
    keyguard_clear: bool | None = None


def parse_window_policy(raw):
    unknown = WindowPolicyState()
    try:
        if type(raw) is not bytes or not 1 <= len(raw) <= 65536:
            return unknown
        text = raw.decode("utf-8")
        if (re.match(r"\A\s*WINDOW MANAGER POLICY STATE[^\r\n]*\r?\n", text) is None
                or len(re.findall(r"\bKeyguardServiceDelegate\b", text)) != 1
                or len(re.findall(r"\bKeyguardStateMonitor\b", text)) != 1):
            return unknown
        values = {}
        expected = {"showing": "true|false", "mIsShowing": "true|false", "inputRestricted": "true|false",
            "screenState": "SCREEN_STATE_ON|SCREEN_STATE_OFF",
            "interactiveState": "INTERACTIVE_STATE_AWAKE|INTERACTIVE_STATE_ASLEEP"}
        for name, pattern in expected.items():
            if len(re.findall(r"\b" + name + "=", text)) != 1:
                return unknown
            found = re.findall(r"\b" + name + "=(" + pattern + r")(?=$|\s)", text)
            if len(found) != 1:
                return unknown
            values[name] = found[0]
        clear = all(values[key] == "false" for key in ("showing", "mIsShowing", "inputRestricted"))
        on = values["screenState"] == "SCREEN_STATE_ON" and values["interactiveState"] == "INTERACTIVE_STATE_AWAKE"
        return WindowPolicyState(on, clear)
    except (TypeError, UnicodeDecodeError):
        return unknown


@dataclass(frozen=True, slots=True)
class PhoneSnapshotBinding:
    source_session: str = field(repr=False)
    context: str = field(repr=False)
    device_id: str = field(repr=False)
    phone_serial: str = field(repr=False)
    boot_id: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class PassivePhoneState:
    binding: PhoneSnapshotBinding = field(repr=False)
    sequence: int
    started_at: float
    captured_at: float
    admitted_at: float
    screen_on: bool
    keyguard_clear: bool
    keyboard_visible: bool
    representation: str = "passive-explicit-state-v1"


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def decode_passive_phone(snapshot, *, binding, after, now):
    """Readiness data only, never equivalent to a qualified input proof.

    Exact identity/order/boot endpoints, fresh ordered acquisitions and both
    policy/foreground endpoints are checked before explicit IME state. Caller
    cannot supply an easier age limit; the original two-second ceiling stays.
    """
    try:
        if (type(snapshot) is not TvPassivePhoneSnapshot or type(binding) is not PhoneSnapshotBinding
                or any(type(value) is not str or not 1 <= len(value) <= 160
                    or any(ord(c) < 32 for c in value) for value in (
                        binding.source_session, binding.context, binding.device_id, binding.phone_serial, binding.boot_id))
                or str(UUID(binding.boot_id)) != binding.boot_id.lower()
                or any(type(getattr(snapshot, key)) is not str or getattr(snapshot, key) != getattr(binding, key)
                    for key in ("source_session", "context", "device_id", "phone_serial", "boot_id"))
                or snapshot.authority_model != "passive-bracketed-v1"
                or type(snapshot.sequence) is not int or snapshot.sequence < 1
                or not all(_finite(value) for value in (after, now, snapshot.started_at,
                    snapshot.captured_at, snapshot.admitted_at))
                or not after < snapshot.started_at <= snapshot.captured_at <= snapshot.admitted_at <= now
                or now - snapshot.started_at > 2
                or type(snapshot.reads) is not tuple or len(snapshot.reads) != 7):
            raise ValueError
        last, total = snapshot.started_at, 0
        for (name, _), row in zip(READS, snapshot.reads):
            if (type(row) is not TvPhoneRawRead or row.name != name or type(row.raw) is not bytes
                    or not 1 <= len(row.raw) <= 65536
                    or not all(_finite(value) for value in (row.started_at, row.captured_at))
                    or not last <= row.started_at <= row.captured_at <= snapshot.captured_at):
                raise ValueError
            last = row.captured_at
            total += len(row.raw)
            if name.startswith("boot_") and row.raw.decode("ascii").strip().lower() != binding.boot_id.lower():
                raise ValueError
            if name.startswith("foreground_"):
                _exact_foreground(row.raw)
        if total > 262144 or last != snapshot.captured_at:
            raise ValueError
        before, following = (parse_window_policy(snapshot.reads[index].raw) for index in (1, 5))
        if before != following or type(before.screen_on) is not bool or type(before.keyguard_clear) is not bool:
            raise ValueError
        ime = parse_ime_window(snapshot.reads[3].raw)
        if ime.visibility not in {"hidden", "shown"}:
            raise ValueError
        return PassivePhoneState(binding, snapshot.sequence, snapshot.started_at, snapshot.captured_at,
            snapshot.admitted_at, before.screen_on, before.keyguard_clear, ime.visibility == "shown")
    except Exception:
        raise TvPhoneStateError() from None
