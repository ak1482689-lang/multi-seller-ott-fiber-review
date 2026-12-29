"""Explicitly admitted, owned Python313 screen producer for a Python311 worker.

No default enablement, discovery, source attestation or physical action. Private
operator binding and current job/device authority must be supplied by the caller.
Only small correlated classification metadata crosses the private child pipes.
"""
from dataclasses import dataclass, field, asdict
import hashlib
import importlib.machinery
import json
import math
import os
from pathlib import Path
import queue
import struct
import subprocess
import threading
import time
import uuid

from workers.jio_app_focus import AppFocusError, AppFocusReadout, AppFocusScope, _finite, _name, valid_row_labels, valid_screen_view


MAX_MESSAGE = 16384
ALLOWED_LABELS = frozenset({"Aha", "SonyLIV", "Shemaroo Astro", "Sun NXT"})
STARTUP_STAGES = frozenset({"request_validation", "code_validation", "clock",
    "native_imports", "ocr_prewarm", "obs_config", "obs_connect", "source_identity",
    "source_route", "decoder_init", "ready_reply"})
STARTUP_KINDS = frozenset({"refused", "timeout", "unavailable", "cancelled"})
SHARED_CLOCK_IMPLEMENTATION = "QueryPerformanceCounter()"


def shared_focus_clock(*, info_provider=time.get_clock_info, counter=time.perf_counter, platform=os.name):
    """Use original Windows QPC ticks, never311 GetTickCount64 or an offset.

    The actual311 perf_counter and313 native monotonic implementations were
    separately inspected. Constructor compatibility is not cross-process proof;
    every native init still brackets its original child tick in this domain.
    Injection ports exist for pure clock-selection tests, not a new authority.
    """
    try:
        info = info_provider("perf_counter")
        if (platform != "nt" or not callable(counter)
                or info.implementation != SHARED_CLOCK_IMPLEMENTATION
                or info.monotonic is not True or info.adjustable is not False
                or not _finite(info.resolution) or not 0 < info.resolution <= .001):
            raise ValueError
        return counter
    except Exception:
        raise AppFocusError() from None


@dataclass(frozen=True)
class StartupHold:
    stage: str
    kind: str


@dataclass(frozen=True)
class ReadDiagnostic:
    """Fixed parent-side stage/duration only; never raw child/mail/UI data."""
    stage: str
    kind: str
    elapsed_ms: float | None


def admitted_startup_hold(reply, nonce):
    """Accept only fixed enums from this exact init request; never raw detail."""
    if (type(reply) is dict and set(reply) == {"v", "op", "phase", "nonce", "stage", "kind"}
            and type(reply["v"]) is int and reply["v"] == 1 and reply["op"] == "held"
            and reply["phase"] == "startup" and type(reply["nonce"]) is str and reply["nonce"] == nonce
            and type(reply["stage"]) is str and reply["stage"] in STARTUP_STAGES
            and type(reply["kind"]) is str and reply["kind"] in STARTUP_KINDS):
        return StartupHold(reply["stage"], reply["kind"])
    return None


def _pairs(values):
    result = {}
    for key, value in values:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def encode(value):
    raw = json.dumps(value, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if not 1 <= len(raw) <= MAX_MESSAGE:
        raise AppFocusError()
    return struct.pack("!I", len(raw)) + raw


def read_message(source):
    header = bytearray()
    while len(header) < 4:
        chunk = source.read(4 - len(header))
        if not chunk:
            raise AppFocusError()
        header.extend(chunk)
    size = struct.unpack("!I", header)[0]
    if not 1 <= size <= MAX_MESSAGE:
        raise AppFocusError()
    raw = bytearray()
    while len(raw) < size:
        chunk = source.read(size - len(raw))
        if not chunk:
            raise AppFocusError()
        raw.extend(chunk)
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs)
    if type(value) is not dict:
        raise AppFocusError()
    return value


def scope_digest(scope):
    scope.require_valid()
    raw = json.dumps(asdict(scope), sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class FocusBrokerBinding:
    qualification_id: str = field(repr=False)
    source_uuid: str = field(repr=False)
    source_name: str = field(repr=False)
    native_checkout: str = field(repr=False)
    candidate_checkout: str = field(repr=False)
    dependency_dir: str = field(repr=False)
    python313: str = field(repr=False)
    obs_config_path: str = field(repr=False)
    source_sha256: tuple = field(repr=False)

    def require_valid(self):
        if (not _name(self.qualification_id) or not _name(self.source_uuid)
                or self.source_name != "Video Capture Device"
                or any(type(value) is not str or not value or "\x00" in value
                       for value in (self.native_checkout, self.candidate_checkout,
                                     self.dependency_dir, self.python313, self.obs_config_path))
                or type(self.source_sha256) is not tuple or not self.source_sha256):
            raise AppFocusError()
        seen = set()
        for pair in self.source_sha256:
            if (type(pair) is not tuple or len(pair) != 2 or type(pair[0]) is not str
                    or pair[0] in seen or type(pair[1]) is not str or len(pair[1]) != 64
                    or any(c not in "0123456789abcdef" for c in pair[1])):
                raise AppFocusError()
            seen.add(pair[0])

    def wire(self):
        self.require_valid()
        return asdict(self)


SOURCE_FILES = frozenset({
    "native:workers/jio_tv_obs.py", "native:workers/jio_tv_observer.py",
    "native:workers/jio_tv_ocr_process.py", "native:workers/jio_tv_keypad.py",
    "native:workers/__init__.py", "candidate:workers/__init__.py",
    "candidate:workers/jio_app_focus.py",
    "candidate:workers/jio_app_focus_obs.py", "candidate:workers/jio_app_focus_decode.py",
    "candidate:workers/jio_app_focus_broker.py", "candidate:workers/jio_app_focus_broker_client.py",
})


def validate_binding_paths(binding):
    """No source/auth read until every explicitly supplied code file is exact."""
    binding.require_valid()
    if {row[0] for row in binding.source_sha256} != SOURCE_FILES:
        raise AppFocusError()
    roots = {"native": Path(binding.native_checkout), "candidate": Path(binding.candidate_checkout)}
    for path in [*roots.values(), Path(binding.dependency_dir), Path(binding.python313), Path(binding.obs_config_path)]:
        if not path.is_absolute() or not path.exists() or path.is_symlink():
            raise AppFocusError()
    for key, expected in binding.source_sha256:
        prefix, relative = key.split(":", 1)
        root = roots[prefix].resolve(strict=True)
        path = root / relative
        if path.is_symlink() or not path.resolve(strict=True).is_relative_to(root):
            raise AppFocusError()
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise AppFocusError()
    # The mixed package path deliberately searches candidate before native.
    # Native-only module names must not resolve to an unadmitted candidate
    # .py/.pyc/extension module or package, even when the pinned native copy
    # remains unchanged. Do not infer safety from one expected .py absence.
    candidate_workers = roots["candidate"] / "workers"
    native_only = {Path(key.split(":", 1)[1]).stem for key in SOURCE_FILES
                   if key.startswith("native:") and not key.endswith("/__init__.py")}
    for name in native_only:
        shadows = [candidate_workers / name, *(candidate_workers / (name + suffix)
                   for suffix in importlib.machinery.all_suffixes())]
        if any(path.exists() or path.is_symlink() for path in shadows):
            raise AppFocusError()


class _WindowsJob:
    """Kill only this owned broker and its OCR child, never process names."""
    def __init__(self, process):
        if os.name != "nt":
            raise AppFocusError()
        import ctypes
        from ctypes import wintypes

        class Limits(ctypes.Structure):
            _fields_ = [("PerProcessUserTimeLimit", ctypes.c_longlong),
                        ("PerJobUserTimeLimit", ctypes.c_longlong), ("LimitFlags", wintypes.DWORD),
                        ("MinimumWorkingSetSize", ctypes.c_size_t), ("MaximumWorkingSetSize", ctypes.c_size_t),
                        ("ActiveProcessLimit", wintypes.DWORD), ("Affinity", ctypes.c_size_t),
                        ("PriorityClass", wintypes.DWORD), ("SchedulingClass", wintypes.DWORD)]

        class IO(ctypes.Structure):
            _fields_ = [(name, ctypes.c_ulonglong) for name in
                        ("ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
                         "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

        class Extended(ctypes.Structure):
            _fields_ = [("BasicLimitInformation", Limits), ("IoInfo", IO),
                        ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t),
                        ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t)]

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        kernel.CreateJobObjectW.restype = wintypes.HANDLE
        kernel.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
        kernel.SetInformationJobObject.restype = wintypes.BOOL
        kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        kernel.AssignProcessToJobObject.restype = wintypes.BOOL
        kernel.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
        kernel.TerminateJobObject.restype = wintypes.BOOL
        kernel.QueryInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p,
                                                     wintypes.DWORD, ctypes.c_void_p]
        kernel.QueryInformationJobObject.restype = wintypes.BOOL
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle.restype = wintypes.BOOL
        self._kernel, self._handle = kernel, kernel.CreateJobObjectW(None, None)
        if not self._handle:
            raise AppFocusError()
        try:
            limits = Extended()
            limits.BasicLimitInformation.LimitFlags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            if (not kernel.SetInformationJobObject(self._handle, 9, ctypes.byref(limits), ctypes.sizeof(limits))
                    or not kernel.AssignProcessToJobObject(self._handle, wintypes.HANDLE(int(process._handle)))):
                raise AppFocusError()
        except BaseException:
            self.close()
            raise

    def terminate(self):
        if self._handle and not self._kernel.TerminateJobObject(self._handle, 1):
            raise AppFocusError()

    def _active_processes(self):
        import ctypes
        from ctypes import wintypes

        class Accounting(ctypes.Structure):
            _fields_ = [(name, ctypes.c_longlong) for name in
                ("TotalUserTime", "TotalKernelTime", "ThisPeriodTotalUserTime", "ThisPeriodTotalKernelTime")]
            _fields_ += [(name, wintypes.DWORD) for name in
                ("TotalPageFaultCount", "TotalProcesses", "ActiveProcesses", "TotalTerminatedProcesses")]

        data = Accounting()
        if (not self._handle or not self._kernel.QueryInformationJobObject(
                self._handle, 1, ctypes.byref(data), ctypes.sizeof(data), None)):
            raise AppFocusError()
        return int(data.ActiveProcesses)

    def wait_empty(self, *, timeout=3, clock=time.monotonic, pause=time.sleep):
        """A kill signal is not proof: query this exact job to zero members."""
        began = clock()
        if not _finite(began) or not _finite(timeout) or not 0 < timeout <= 3:
            raise AppFocusError()
        deadline = began + timeout
        while True:
            count = self._active_processes()
            now = clock()
            if type(count) is not int or count < 0 or not _finite(now) or now < began:
                raise AppFocusError()
            if count == 0 and now <= deadline:
                return
            if now >= deadline:
                raise AppFocusError()
            pause(min(.01, deadline - now))

    def close(self):
        handle, self._handle = self._handle, None
        if handle:
            self._kernel.CloseHandle(handle)


class OwnedPipeTransport:
    """Finite one-exchange-at-a-time child transport; no shell, no reconnect.

    Child blocks for first init bytes before importing/capturing/creating OCR.
    Parent assigns the Job Object BEFORE those bytes, closing spawn/child race.
    Any uncertain exchange closes that job and joins its exact pipe worker.
    """
    def __init__(self, binding, *, spawn=subprocess.Popen, job_factory=_WindowsJob):
        binding.require_valid()
        self._process = self._job = None
        self._closed, self._cleanup_failed, self._thread, self._lock = False, False, None, threading.Lock()
        try:
            validate_binding_paths(binding)
            program = Path(binding.candidate_checkout) / "workers/jio_app_focus_broker.py"
            environment = {k: v for k, v in os.environ.items()
                           if k.upper() in {"SYSTEMROOT", "WINDIR", "TEMP", "TMP"}}
            self._process = spawn([binding.python313, "-I", "-u", str(program)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                env=environment, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0), bufsize=0)
            self._job = job_factory(self._process)
        except BaseException as error:
            self.close()
            if not isinstance(error, Exception):
                raise
            raise AppFocusError() from None

    @property
    def drained(self):
        return self._closed and not self._cleanup_failed

    def exchange(self, request, timeout):
        if not self._lock.acquire(blocking=False):
            raise AppFocusError()
        try:
            if self._closed or not _finite(timeout) or not 0 < timeout <= 15:
                raise AppFocusError()
            payload = encode(request)
            result = queue.Queue(maxsize=1)

            def run():
                try:
                    remaining = memoryview(payload)
                    while remaining:
                        written = self._process.stdin.write(remaining)
                        if type(written) is not int or written <= 0:
                            raise AppFocusError()
                        remaining = remaining[written:]
                    self._process.stdin.flush()
                    result.put((True, read_message(self._process.stdout)))
                except BaseException:
                    result.put((False, None))

            self._thread = threading.Thread(target=run, daemon=True, name="owned-focus-pipe")
            try:
                self._thread.start()
            except BaseException as error:
                self.close()
                if not isinstance(error, Exception):
                    raise
                raise AppFocusError() from None
            try:
                ok, value = result.get(timeout=timeout)
                if not ok:
                    raise AppFocusError()
            except BaseException as error:
                self.close()
                if not isinstance(error, Exception):
                    raise
                raise AppFocusError() from None
            self._thread.join(timeout=1)
            if self._thread.is_alive():
                self.close()
                raise AppFocusError()
            self._thread = None
            return value
        finally:
            self._lock.release()

    def close(self):
        if self._closed:
            if self._cleanup_failed:
                raise AppFocusError()
            return
        self._closed = True
        # An interruption anywhere in cleanup must never turn a later close
        # into a false successful drain acknowledgment.
        self._cleanup_failed = True
        failure = False
        if self._job is not None:
            try:
                self._job.terminate()
                self._job.wait_empty(timeout=3)
            except Exception:
                failure = True
            finally:
                self._job.close()
        elif self._process is not None and self._process.poll() is None:
            # Before job assignment child has received NO init bytes and owns
            # no OCR child. Only this exact just-created process can be killed.
            try:
                self._process.kill()
            except ProcessLookupError:
                pass
        if self._process is not None:
            try:
                self._process.wait(timeout=3)
            except Exception:
                failure = True
        if (self._thread is not None and self._thread is not threading.current_thread()
                and self._thread.ident is not None):
            self._thread.join(timeout=3)
            failure |= self._thread.is_alive()
        if self._process is not None:
            for stream in (self._process.stdin, self._process.stdout):
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:
                        failure = True
        self._cleanup_failed = failure
        if self._cleanup_failed:
            raise AppFocusError()


class OwnedFocusBroker:
    """Classification-only source with authority rechecks and original age."""
    def __init__(self, *, binding, guard, clock=None, transport_factory=OwnedPipeTransport):
        if clock is None:
            clock = shared_focus_clock()
        if type(binding) is not FocusBrokerBinding or not callable(guard) or not callable(clock) or not callable(transport_factory):
            raise AppFocusError()
        if transport_factory is OwnedPipeTransport:
            # Native transport may not silently admit an explicitly supplied
            # coarse311 monotonic clock. Test/custom ports remain injections,
            # not production qualification or a way to attest a clock domain.
            if clock is not time.perf_counter or shared_focus_clock() is not clock:
                raise AppFocusError()
        binding.require_valid()
        self.binding, self._guard, self._clock, self._factory = binding, guard, clock, transport_factory
        self._transport, self._held, self._session, self._sequence = None, False, None, 0
        self._cleanup_failed = False
        self._startup_hold = None
        self._read_diagnostic = None
        self._lock = threading.Lock()

    @property
    def source_session(self):
        if self._held or not self._session:
            raise AppFocusError()
        return self._session

    @property
    def source_uuid(self):
        return self.binding.source_uuid

    @property
    def drained(self):
        return self._held and self._transport is None and not self._cleanup_failed

    @property
    def startup_hold(self):
        """Fixed stage/kind only, or None when no valid child proof arrived."""
        return self._startup_hold

    @property
    def read_diagnostic(self):
        return self._read_diagnostic

    def _owned(self):
        value = self._guard()
        if value is not None and value is not True:
            raise AppFocusError()

    def __enter__(self):
        try:
            if self._held or self._transport is not None:
                raise AppFocusError()
            self._owned()
            self._transport = self._factory(self.binding)
            nonce = uuid.uuid4().hex
            before = self._clock()
            reply = self._transport.exchange({"v": 1, "op": "init", "nonce": nonce,
                "binding": self.binding.wire()}, 15)
            after = self._clock()
            self._owned()
            self._startup_hold = admitted_startup_hold(reply, nonce)
            if self._startup_hold is not None:
                raise AppFocusError()
            if (set(reply) != {"v", "op", "nonce", "source_session", "source_uuid", "child_clock", "clock_kind", "clock_resolution", "clock_implementation"}
                    or reply["v"] != 1 or type(reply["v"]) is not int or reply["op"] != "ready" or reply["nonce"] != nonce
                    or type(reply["source_session"]) is not str or len(reply["source_session"]) != 32
                    or any(c not in "0123456789abcdef" for c in reply["source_session"])
                    or reply["source_uuid"] != self.source_uuid
                    or reply["clock_kind"] != "windows_qpc_shared"
                    or reply["clock_implementation"] != SHARED_CLOCK_IMPLEMENTATION
                    or not _finite(reply["clock_resolution"]) or not 0 < reply["clock_resolution"] <= .001
                    or not all(_finite(x) for x in (before, after, reply["child_clock"]))
                    or not before <= reply["child_clock"] <= after or after - before > 15):
                raise AppFocusError()
            self._session = reply["source_session"]
            return self
        except BaseException as error:
            self.close()
            if not isinstance(error, Exception):
                raise
            raise AppFocusError() from None

    def observe(self, *, scope, after, timeout):
        if not self._lock.acquire(blocking=False):
            raise AppFocusError()
        stage, began = 'request_validation', None
        try:
            if (self._held or self._transport is None or type(scope) is not AppFocusScope
                    or not _finite(after) or not _finite(timeout) or not 0 < timeout <= 2):
                raise AppFocusError()
            scope.require_valid()
            if (scope.qualification_id, scope.source_session, scope.source_uuid) != (
                    self.binding.qualification_id, self.source_session, self.source_uuid):
                raise AppFocusError()
            stage = 'authority_before'
            self._owned()
            began = self._clock()
            if not _finite(began) or after > began:
                raise AppFocusError()
            nonce = uuid.uuid4().hex
            stage = 'wire_exchange'
            reply = self._transport.exchange({"v": 1, "op": "observe", "nonce": nonce,
                "scope_digest": scope_digest(scope), "after": after,
                "deadline": began + timeout, "source_session": self.source_session}, timeout)
            stage = 'authority_after'
            self._owned()
            now = self._clock()
            if (type(reply) is dict and reply == {'v':1,'op':'held'}
                    and type(reply.get('v')) is int):
                # The existing child protocol intentionally has no raw detail.
                # Classify refusal only; this NEVER grants a read or a retry.
                stage = 'native_held'
                raise AppFocusError()
            stage = 'reply_validation'
            expected = {"v", "op", "nonce", "source_session", "source_uuid", "scope_digest",
                        "sequence", "started_at", "captured_at", "observed_at", "page", "focus", "label"}
            rows = ()
            if type(reply) is dict and 'row_labels' in reply:
                if type(reply['row_labels']) is not list or not reply['row_labels']:
                    raise AppFocusError()
                rows = tuple(reply['row_labels'])
                expected.add('row_labels')
            if (set(reply) != expected or type(reply["v"]) is not int or reply["v"] != 1
                    or reply["op"] != "readout" or reply["nonce"] != nonce
                    or reply["source_session"] != self.source_session or reply["source_uuid"] != self.source_uuid
                    or reply["scope_digest"] != scope_digest(scope) or type(reply["sequence"]) is not int
                    or reply["sequence"] <= self._sequence
                    or not valid_screen_view(reply['page'], reply['focus'], reply['label'], rows)
                    or not valid_row_labels(rows, reply['label'])
                    or (reply['page'] == 'applications_list' and not rows and reply["label"] not in ALLOWED_LABELS)
                    or not all(_finite(t) for t in (now, reply["started_at"], reply["captured_at"], reply["observed_at"]))
                    or not after < began <= reply["started_at"] <= reply["captured_at"] <= reply["observed_at"] <= now
                    or now - began > timeout or now - reply["started_at"] > timeout):
                raise AppFocusError()
            self._sequence = reply["sequence"]
            return AppFocusReadout(scope, "stb_screen", reply["page"], reply["focus"], reply["label"], True,
                reply["sequence"], reply["started_at"], reply["captured_at"], reply["observed_at"], rows)
        except BaseException as error:
            elapsed = None
            try:
                end = self._clock()
                if _finite(began) and _finite(end) and 0 <= end - began <= 120:
                    elapsed = round((end - began) * 1000, 1)
            except BaseException:
                pass
            kind = 'cancelled' if not isinstance(error,Exception) else (
                'deadline' if elapsed is not None and _finite(timeout) and elapsed > timeout * 1000 else 'refused')
            self._read_diagnostic = ReadDiagnostic(stage, kind, elapsed)
            self.close()
            if not isinstance(error, Exception):
                raise
            raise AppFocusError() from None
        finally:
            self._lock.release()

    def close(self):
        self._held = True
        if self._cleanup_failed:
            raise AppFocusError()
        transport = self._transport
        if transport is not None:
            try:
                transport.close()
            except BaseException:
                self._cleanup_failed = True
                raise
            self._transport = None

    def __exit__(self, *_):
        self.close()
