"""Narrow explicit WindowManager IME state, not device/input qualification.

Never infer hidden from an absent window/field, requested IME flag or a stale
InputMethodService view flag. Only one explicit INPUT_METHOD window and four
agreeing observed fields can describe the supported shown/hidden layout.
The outer factory still owns boot/source/schema qualification, paired fresh
phone/TV evidence, exact scope/fence and an independent final input guard.
"""
from dataclasses import dataclass, field
import hashlib
import re

from workers.jio_tv_phone_raw import _read_command, TvPhoneRawError

_HEADER = re.compile(r"\A[ \t\r\n]*WINDOW MANAGER WINDOWS[^\r\n]*\r?\n")
_WINDOW = re.compile(r"(?m)^[ \t]*Window #\d+ Window\{[^\r\n]*\}:[ \t]*\r?$")
_FIELDS = {"isOnScreen": r"true|false", "isVisible": r"true|false",
    "mHasSurface": r"true|false", "mViewVisibility": r"0x[0-9a-fA-F]{1,8}"}


@dataclass(frozen=True, slots=True)
class ImeWindowState:
    visibility: str
    source_bytes: int
    source_sha256: str = field(repr=False)


def parse_ime_window(raw,*,max_bytes=65536):
    """Pure interpretation. A byte argument alone cannot prove EOF or source."""
    unknown = ImeWindowState("unknown", len(raw) if type(raw) is bytes else 0,
        hashlib.sha256(raw).hexdigest() if type(raw) is bytes else "")
    try:
        if (type(max_bytes) is not int or max_bytes not in (65536,131072)
                or type(raw) is not bytes or not 1 <= len(raw) <= max_bytes):
            return unknown
        text = raw.decode("utf-8")
        if _HEADER.match(text) is None:
            return unknown
        headers = list(_WINDOW.finditer(text))
        if (not 1 <= len(headers) <= 128
                or len(re.findall(r"(?m)^[ \t]*Window #", text)) != len(headers)):
            return unknown
        ime = []
        for index, header in enumerate(headers):
            block = text[header.end():headers[index + 1].start() if index + 1 < len(headers) else len(text)]
            attrs = re.findall(r"(?m)^[ \t]*mAttrs=([^\r\n]*)", block)
            types = [re.findall(r"\bty=([^\s}]+)", value) for value in attrs]
            if any("INPUT_METHOD_DIALOG" in value for value in types):
                return unknown
            if any("INPUT_METHOD" in value for value in types):
                if len(attrs) != 1 or types != [["INPUT_METHOD"]]:
                    return unknown
                ime.append(block)
        if len(ime) != 1:
            return unknown
        values = {}
        for name, pattern in _FIELDS.items():
            matches = re.findall(r"\b" + name + r"(?:\(\))?=(" + pattern + r")(?=$|[ \t\r\n])", ime[0])
            # Count key occurrences too: a second malformed/private value may
            # not be skipped to make the one favorable value look unique.
            if len(matches) != 1 or len(re.findall(r"\b" + name + r"(?:\(\))?=", ime[0])) != 1:
                return unknown
            values[name] = matches[0]
        flags = (values["isOnScreen"], values["isVisible"], values["mHasSurface"],
            int(values["mViewVisibility"], 16))
        state = ("hidden" if flags == ("false", "false", "false", 8)
                 else "shown" if flags == ("true", "true", "true", 0) else "unknown")
        return ImeWindowState(state, len(raw), unknown.source_sha256)
    except (UnicodeDecodeError, TypeError, ValueError):
        return unknown


async def read_ime_window_state(adb_path, phone_serial):
    """Bounded complete read; caller retains ORIGINAL deadline and ownership."""
    if (type(adb_path) is not str or not adb_path or "\0" in adb_path
            or type(phone_serial) is not str or not 1 <= len(phone_serial) <= 160
            or any(ord(char) < 32 for char in phone_serial)):
        raise TvPhoneRawError("tv_phone_raw_command_failed")
    raw = await _read_command((adb_path, "-s", phone_serial, "shell", "toybox", "timeout",
        "-s", "KILL", "1", "dumpsys", "window", "windows"), max_bytes=65536)
    return parse_ime_window(raw)
