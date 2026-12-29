"""Complete bounded IME dump -> derived state tokens. No visibility grant.

The reader scans/discards at most 1MiB, keeps at most 8KiB per line and only
1KiB of whitelisted tokens. Unrelated client/history text is not retained.
EOF AND a successful child exit are required; oversize/malformed/ambiguous
state is never truncated into success. This is NOT a native keyboard decoder:
requested, started and displayed flags can disagree on the actual firmware.
An explicit qualified device/schema/scene consumer is still required.
"""
from dataclasses import dataclass, field
import hashlib
import re

from workers.jio_tv_phone_raw import TvPhoneRawError, _collect_command

_BOOL_FIELDS = frozenset({b"mInputShown", b"mIsInputViewShown", b"mInputStarted", b"mInputViewStarted", b"mShowRequested"})
_FIELDS = _BOOL_FIELDS | {b"mImeWindowVis"}
_REQUIRED = frozenset({b"mInputShown", b"mInputViewStarted"})
_LEADING = re.compile(rb"^[ \t]*([A-Za-z][A-Za-z0-9]*)=")
_TOKEN = re.compile(rb"(?:^|[ \t])([A-Za-z][A-Za-z0-9]*)=([^ \t\r\n]*)")


@dataclass(frozen=True, slots=True)
class ImeStateProjection:
    """Derived tokens, not the original full byte dump or permission proof."""
    source_bytes: int
    fields: tuple = field(repr=False)
    source_sha256: str = field(repr=False)
    representation: str = "derived-ime-state-v1"

    @property
    def field_names(self):
        return tuple(name.decode("ascii") for name, _ in self.fields)

    @property
    def retained_bytes(self):
        return sum(len(name) + len(value) + 2 for name, value in self.fields)


class ImeStateProjector:
    """Streaming projection only. finish() does not itself prove process exit."""
    MAX_SOURCE_BYTES = 1024 * 1024
    MAX_LINE_BYTES = 8192
    MAX_RETAINED_BYTES = 1024

    def __init__(self):
        self._size = 0
        self._digest = hashlib.sha256()
        self._line = bytearray()
        self._discarding = False
        self._values = {}
        self._retained = 0
        self._closed = False

    def _accept_line(self, line):
        leading = _LEADING.match(line)
        if leading is None or leading[1] not in _FIELDS:
            return
        if len(line) - len(line.lstrip(b" \t")) > 64:
            raise TvPhoneRawError("tv_phone_ime_fields_invalid")
        for match in _TOKEN.finditer(line):
            name, value = match[1], match[2]
            if name not in _FIELDS:
                continue
            if name in self._values:
                raise TvPhoneRawError("tv_phone_ime_fields_ambiguous")
            if ((name in _BOOL_FIELDS and value not in (b"true", b"false"))
                    or (name == b"mImeWindowVis" and re.fullmatch(rb"(?:0x[0-9a-fA-F]{1,8}|[0-9]{1,10})", value) is None)):
                raise TvPhoneRawError("tv_phone_ime_fields_invalid")
            self._retained += len(name) + len(value) + 2
            if self._retained > self.MAX_RETAINED_BYTES:
                raise TvPhoneRawError("tv_phone_raw_output_limit")
            self._values[name] = value

    def _append(self, part, *, ended):
        if not self._discarding:
            remaining = self.MAX_LINE_BYTES - len(self._line)
            self._line.extend(part[:remaining])
            if len(part) > remaining:
                prefix = bytes(self._line)
                leading = _LEADING.match(prefix)
                if not prefix.strip(b" \t") or (leading is not None and leading[1] in _FIELDS):
                    raise TvPhoneRawError("tv_phone_raw_output_limit")
                self._line.clear()
                self._discarding = True
        if ended:
            if not self._discarding:
                self._accept_line(bytes(self._line))
            self._line.clear()
            self._discarding = False

    def feed(self, chunk):
        try:
            if self._closed or type(chunk) is not bytes or len(chunk) > 4096:
                raise TvPhoneRawError("tv_phone_ime_fields_invalid")
            self._size += len(chunk)
            if self._size > self.MAX_SOURCE_BYTES:
                raise TvPhoneRawError("tv_phone_raw_output_limit")
            self._digest.update(chunk)
            pieces = chunk.split(b"\n")
            for index, piece in enumerate(pieces):
                self._append(piece, ended=index < len(pieces) - 1)
        except BaseException:
            self._closed = True
            raise

    def finish(self):
        try:
            if self._closed:
                raise TvPhoneRawError("tv_phone_ime_fields_invalid")
            self._append(b"", ended=True)
            if not _REQUIRED <= set(self._values):
                raise TvPhoneRawError("tv_phone_ime_fields_missing")
            return ImeStateProjection(self._size, tuple(self._values.items()), self._digest.hexdigest())
        finally:
            self._closed = True


async def read_ime_state(adb_path, phone_serial):
    """Fixed read argv; outer caller owns fence and ORIGINAL aggregate deadline.

    This function alone never certifies source/boot/foreground, native keyboard
    visibility or input authority. No fallback, larger raw-byte response,
    command string, credentials, reconnect, app action or reset exists here.
    """
    if (type(adb_path) is not str or not adb_path or "\0" in adb_path
            or type(phone_serial) is not str or not 1 <= len(phone_serial) <= 160
            or any(ord(char) < 32 for char in phone_serial)):
        raise TvPhoneRawError("tv_phone_raw_command_failed")
    return await _collect_command((adb_path, "-s", phone_serial, "shell", "toybox",
        "timeout", "-s", "KILL", "1", "dumpsys", "input_method"), ImeStateProjector())
