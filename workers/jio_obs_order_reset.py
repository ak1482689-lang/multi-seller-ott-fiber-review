"""Order-bound local OBS capture reset, not a phone/TV input authority.

Only the existing DirectShow source's ``activate`` properties button is used.
SetInputSettings(active=False) is NOT equivalent (win-dshow Update ignores it).
No scene visibility, device selection, streaming, recording or security changes.
Provider references:
https://github.com/obsproject/obs-studio/blob/master/plugins/win-dshow/win-dshow.cpp
https://github.com/obsproject/obs-websocket/blob/master/docs/generated/protocol.md
"""
from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
from io import BytesIO
import json
import logging
import os
from pathlib import Path
import subprocess
import threading
import time
from uuid import UUID, uuid4

from pymongo.write_concern import WriteConcern

log = logging.getLogger(__name__)
FIELD = 'obs_capture_preparation'
PURPOSE = 'jio-obs-once-per-order/v1'
_PHASES = frozenset({'configuration','mutex','process','connect','source',
    'deactivate_intent','inactive','activate_intent','active','frame','frame_ready'})
_RESULT_CODES = frozenset({
    'obs_capture_unverified','obs_recovery_timeout','obs_order_revoked',
    'obs_source_changed','obs_source_intervened','obs_rpc_unconfirmed',
    'obs_rpc_timeout','obs_rpc_rejected','obs_source_unqualified',
    'obs_auth_or_protocol_unavailable','obs_deactivate_unconfirmed',
    'obs_activate_unconfirmed','obs_capture_busy','obs_process_identity_unavailable',
    'obs_process_changed','obs_launch_unavailable','obs_startup_timeout',
    'obs_connect_unavailable','obs_frame_unavailable','obs_source_state_unknown',
    'obs_local_configuration_required','obs_private_websocket_configuration_required',
    'obs_windows_required','obs_rpc_not_admitted',
})


def _authorized(guard):
    value=guard()
    if value is not None and value is not True:
        raise ObsOrderError('obs_order_revoked')
    return True


class ObsOrderError(RuntimeError):
    def __init__(self, code='obs_capture_unverified'):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, repr=False)
class ObsOrderOptions:
    executable: Path
    websocket_config: Path
    source_name: str = 'Video Capture Device'

    @classmethod
    def from_environment(cls):
        if os.name != 'nt':
            raise ObsOrderError('obs_windows_required')
        executable = Path(os.getenv('JIO_OBS_EXECUTABLE',
            r'C:\Program Files\obs-studio\bin\64bit\obs64.exe'))
        config = Path(os.getenv('JIO_OBS_WEBSOCKET_CONFIG', str(
            Path(os.environ['APPDATA'])/'obs-studio/plugin_config/obs-websocket/config.json')))
        name = os.getenv('JIO_OBS_CAPTURE_SOURCE', 'Video Capture Device')
        if (not executable.is_absolute() or not config.is_absolute()
                or executable.name.lower() != 'obs64.exe' or executable.is_symlink()
                or not executable.is_file() or config.is_symlink()
                or not 1 <= len(name) <= 256 or any(ord(c) < 32 for c in name)):
            raise ObsOrderError('obs_local_configuration_required')
        return cls(executable, config, name)


@dataclass(frozen=True, repr=False)
class _Connection:
    port: int
    password: str = field(repr=False)


def _connection(path):
    try:
        with path.open('rb') as source:
            raw = source.read(65537)
        value = json.loads(raw.decode('utf-8-sig'))
        if (len(raw) > 65536 or type(value) is not dict
                or value.get('server_enabled') is not True or value.get('auth_required') is not True
                or type(value.get('server_port')) is not int or not 1 <= value['server_port'] <= 65535
                or type(value.get('server_password')) is not str
                or not 1 <= len(value['server_password']) <= 1024):
            raise ValueError
        return _Connection(value['server_port'], value['server_password'])
    except Exception:
        raise ObsOrderError('obs_private_websocket_configuration_required') from None


def _obs_snapshot_pids(kernel):
    """Read OBS PIDs directly from Windows, without tasklist/WMI subprocesses."""
    import ctypes
    from ctypes import wintypes

    class Entry(ctypes.Structure):
        _fields_ = [('dwSize',wintypes.DWORD),('cntUsage',wintypes.DWORD),
            ('th32ProcessID',wintypes.DWORD),('th32DefaultHeapID',ctypes.c_size_t),
            ('th32ModuleID',wintypes.DWORD),('cntThreads',wintypes.DWORD),
            ('th32ParentProcessID',wintypes.DWORD),('pcPriClassBase',wintypes.LONG),
            ('dwFlags',wintypes.DWORD),('szExeFile',wintypes.WCHAR*260)]
    kernel.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD,wintypes.DWORD]
    kernel.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
    for step in (kernel.Process32FirstW,kernel.Process32NextW):
        step.argtypes=[wintypes.HANDLE,ctypes.POINTER(Entry)]
        step.restype=wintypes.BOOL
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]
    kernel.CloseHandle.restype=wintypes.BOOL
    snapshot=kernel.CreateToolhelp32Snapshot(0x00000002,0)
    if not snapshot or snapshot==ctypes.c_void_p(-1).value:
        raise ValueError
    try:
        entry=Entry();entry.dwSize=ctypes.sizeof(Entry)
        if not kernel.Process32FirstW(snapshot,ctypes.byref(entry)):
            raise ValueError
        pids=[]
        for _ in range(65536):
            if entry.szExeFile.casefold()=='obs64.exe':
                pid=int(entry.th32ProcessID)
                if pid<=0 or pids:raise ValueError
                pids.append(pid)
            if not kernel.Process32NextW(snapshot,ctypes.byref(entry)):
                if ctypes.get_last_error()!=18:raise ValueError
                return tuple(pids)
        raise ValueError
    finally:
        kernel.CloseHandle(snapshot)


class WindowsObsProcess:
    """Inspect the exact installed executable; launch once only if absent."""
    def __init__(self, executable, *, clock=time.monotonic, sleep=time.sleep):
        self.path, self.clock, self.sleep = Path(executable), clock, sleep

    def running(self):
        if os.name != 'nt':
            raise ObsOrderError('obs_windows_required')
        try:
            import ctypes
            from ctypes import wintypes
            ids = []
            kernel = ctypes.WinDLL('kernel32', use_last_error=True)
            kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.QueryFullProcessImageNameW.argtypes = [wintypes.HANDLE, wintypes.DWORD,
                wintypes.LPWSTR, ctypes.POINTER(wintypes.DWORD)]
            kernel.GetProcessTimes.argtypes = [wintypes.HANDLE, *([ctypes.POINTER(wintypes.FILETIME)]*4)]
            kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            for pid in _obs_snapshot_pids(kernel):
                handle = kernel.OpenProcess(0x1000, False, pid)
                if not handle:
                    raise ValueError
                try:
                    buffer = ctypes.create_unicode_buffer(32768); size = wintypes.DWORD(len(buffer))
                    times = [wintypes.FILETIME() for _ in range(4)]
                    if (not kernel.QueryFullProcessImageNameW(handle, 0, buffer, ctypes.byref(size))
                            or Path(buffer.value).resolve() != self.path.resolve()
                            or not kernel.GetProcessTimes(handle, *[ctypes.byref(v) for v in times])):
                        raise ValueError
                    birth = times[0].dwLowDateTime | times[0].dwHighDateTime << 32
                    ids.append((pid, birth))
                finally:
                    kernel.CloseHandle(handle)
            if len(ids) > 1:
                raise ValueError
            return tuple(ids)
        except ObsOrderError:
            raise
        except Exception:
            raise ObsOrderError('obs_process_identity_unavailable') from None

    def ensure(self, deadline, guard):
        current = self.running()
        if current:
            return current[0]
        if guard() is not True or self.clock() >= deadline:
            raise ObsOrderError('obs_order_revoked')
        try:
            # No shell, guessed PATH, installer, --multi, stream or record flags.
            subprocess.Popen([str(self.path)], cwd=str(self.path.parent),
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                creationflags=subprocess.CREATE_NO_WINDOW, close_fds=True)
        except Exception:
            raise ObsOrderError('obs_launch_unavailable') from None
        while self.clock() < deadline:
            # Process discovery is read-only. The reset caller must recheck
            # ownership immediately before either capture-button mutation.
            current = self.running()
            if current:
                return current[0]
            self.sleep(.2)
        raise ObsOrderError('obs_startup_timeout')

    def same(self, identity):
        return self.running() == (identity,)


@contextmanager
def _source_mutex(options):
    """Kernel-owned cross-process lock, no expiry takeover or file deletion."""
    if os.name != 'nt':
        raise ObsOrderError('obs_windows_required')
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.CreateMutexW.argtypes = [ctypes.c_void_p, wintypes.BOOL, wintypes.LPCWSTR]
    kernel.CreateMutexW.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.ReleaseMutex.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    name = hashlib.sha256((os.path.normcase(str(options.websocket_config.resolve()))
        +'\0'+options.source_name).encode()).hexdigest()
    handle = kernel.CreateMutexW(None, False, 'Global\\MultiSellerOTT_OBS_'+name)
    owned = False
    try:
        if not handle or kernel.WaitForSingleObject(handle, 0) not in (0, 0x80):
            raise ObsOrderError('obs_capture_busy')
        owned = True
        yield
    finally:
        if owned:
            kernel.ReleaseMutex(handle)
        if handle:
            kernel.CloseHandle(handle)


@dataclass(frozen=True, repr=False)
class _Source:
    uuid: str
    settings_hash: str
    active: bool


class ObsResetSession:
    """Separate closed mutation-capable client; read-only OBS readers unchanged."""
    ALLOWED = frozenset(('GetInputList', 'GetInputSettings', 'GetInputDefaultSettings',
        'PressInputPropertiesButton', 'GetSourceScreenshot'))

    def __init__(self, options, *, connector=None):
        self.options, self.connector, self.wire = options, connector, None
        self.logger = logging.Logger('jio_obs_reset_private_transport')
        self.logger.disabled = True; self.logger.propagate = False

    def __enter__(self):
        settings = _connection(self.options.websocket_config)
        try:
            if self.connector is None:
                from websockets.sync.client import connect
            else:
                connect = self.connector
            self.wire = connect(f'ws://127.0.0.1:{settings.port}', proxy=None,
                open_timeout=1.5, close_timeout=.5, max_size=8*1024*1024, logger=self.logger)
        except Exception:
            raise ObsOrderError('obs_connect_unavailable') from None
        try:
            hello = self._receive()
            auth = hello['d']['authentication']
            if (hello.get('op') != 0 or hello['d'].get('rpcVersion') != 1
                    or any(type(auth.get(k)) is not str or not 1 <= len(auth[k]) <= 1024
                           for k in ('salt', 'challenge'))):
                raise ValueError
            secret = base64.b64encode(hashlib.sha256((settings.password+auth['salt']).encode()).digest()).decode()
            response = base64.b64encode(hashlib.sha256((secret+auth['challenge']).encode()).digest()).decode()
            self.wire.send(json.dumps({'op':1,'d':{'rpcVersion':1,'authentication':response,'eventSubscriptions':0}}))
            identified = self._receive()
            if identified.get('op') != 2 or identified.get('d',{}).get('negotiatedRpcVersion') != 1:
                raise ValueError
            return self
        except Exception:
            self.close()
            raise ObsOrderError('obs_auth_or_protocol_unavailable') from None

    def __exit__(self, *_):
        self.close()

    def close(self):
        wire, self.wire = self.wire, None
        if wire is not None:
            try: wire.close()
            except Exception: pass

    def _receive(self,timeout=1.5):
        raw = self.wire.recv(timeout=timeout)
        if type(raw) is not str or not 1 <= len(raw) <= 8*1024*1024:
            raise ValueError
        return json.loads(raw)

    def _rpc(self, name, data):
        if name not in self.ALLOWED or self.wire is None:
            raise ObsOrderError('obs_rpc_not_admitted')
        reference = uuid4().hex
        try:
            self.wire.send(json.dumps({'op':6,'d':{'requestType':name,'requestId':reference,'requestData':data}}))
            # DirectShow constructs/enumerates its device properties before
            # pressing this button. It can exceed the ordinary read timeout.
            # Wait for this original ACK, never resend the mutation.
            timeout={'PressInputPropertiesButton':8,'GetSourceScreenshot':5}.get(name,1.5)
            value = self._receive(timeout=timeout)
            body = value['d']
            if (value.get('op') != 7 or body.get('requestId') != reference
                    or body.get('requestType') != name
                    or type(body.get('responseData',{})) is not dict):
                raise ValueError
            if body.get('requestStatus',{}).get('result') is False:
                raise ObsOrderError('obs_rpc_rejected')
            if body.get('requestStatus',{}).get('result') is not True:
                raise ValueError
            return body.get('responseData',{})
        except ObsOrderError: raise
        except TimeoutError:
            raise ObsOrderError('obs_rpc_timeout') from None
        except Exception:
            # No exception text, server comment, settings, frame or credentials.
            raise ObsOrderError('obs_rpc_unconfirmed') from None

    def source(self, expected=None):
        rows = self._rpc('GetInputList', {'inputKind':'dshow_input'}).get('inputs')
        if type(rows) is not list or len(rows) > 1024:
            raise ObsOrderError('obs_source_unqualified')
        matches = [r for r in rows if type(r) is dict and r.get('inputName') == self.options.source_name]
        if len(matches) != 1 or matches[0].get('inputKind') != 'dshow_input':
            raise ObsOrderError('obs_source_unqualified')
        identity = matches[0].get('inputUuid')
        try:
            if type(identity) is not str or str(UUID(identity)) != identity:
                raise ValueError
        except Exception:
            raise ObsOrderError('obs_source_unqualified') from None
        value = self._rpc('GetInputSettings', {'inputUuid':identity})
        settings = value.get('inputSettings')
        if value.get('inputKind') != 'dshow_input' or type(settings) is not dict:
            raise ObsOrderError('obs_source_unqualified')
        active = settings.get('active')
        if 'active' not in settings:
            defaults = self._rpc('GetInputDefaultSettings', {'inputKind':'dshow_input'}).get('defaultInputSettings')
            active = defaults.get('active') if type(defaults) is dict else None
        if type(active) is not bool:
            raise ObsOrderError('obs_source_state_unknown')
        other = {k:v for k,v in settings.items() if k != 'active'}
        digest = hashlib.sha256(json.dumps(other,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        result = _Source(identity, digest, active)
        if expected is not None and (result.uuid,result.settings_hash) != (expected.uuid,expected.settings_hash):
            raise ObsOrderError('obs_source_changed')
        return result

    def press(self, source):
        self._rpc('PressInputPropertiesButton', {'inputUuid':source.uuid,'propertyName':'activate'})

    def nonblack_frame(self, source):
        value = self._rpc('GetSourceScreenshot', {'sourceUuid':source.uuid,'imageFormat':'png',
            # Reuse the already-qualified lossless PNG80 reader setting.
            # Resolution, source identity and all decoded-frame checks stay.
            'imageWidth':1280,'imageHeight':720,'imageCompressionQuality':80}).get('imageData')
        try:
            from PIL import Image
            prefix = 'data:image/png;base64,'
            if type(value) is not str or not value.startswith(prefix) or len(value)>8*1024*1024:
                raise ValueError
            raw = base64.b64decode(value[len(prefix):],validate=True)
            with Image.open(BytesIO(raw)) as picture:
                if picture.format != 'PNG' or picture.size != (1280,720):
                    raise ValueError
                with picture.convert('RGB') as rgb:
                    return not all(high<=3 for low,high in rgb.getextrema())
        except Exception:
            raise ObsOrderError('obs_frame_unavailable') from None


def reset_capture(options, guard, *, process=None, session_factory=ObsResetSession,
                  mutex_factory=_source_mutex, clock=time.monotonic, sleep=time.sleep, phase=lambda _:None):
    """One cycle. On cancellation after deactivation, restore this SAME source.

    A lost mutation acknowledgement is never a reason to press a toggle again.
    Cleanup may reconnect/read and activate an observed inactive original source
    once, but never replays a possibly attempted activation or resets another one.
    A successful new PNG is NOT a proof of physical liveness or correct TV page.
    """
    process = process or WindowsObsProcess(options.executable,clock=clock,sleep=sleep)
    deadline = clock()+25
    def within_budget():
        if clock()>=deadline:
            raise ObsOrderError('obs_recovery_timeout')
    def owned():
        within_budget()
        if guard() is not True:
            raise ObsOrderError('obs_order_revoked')
        within_budget()
    phase('mutex')
    with mutex_factory(options):
        phase('process'); owned(); identity = process.ensure(min(deadline,clock()+12),guard)
        source = None; deactivation_attempted = activation_attempted = False
        try:
            # Only connect/read startup can be polled. No mutation is retried.
            while True:
                phase('connect')
                within_budget()
                try:
                    session = session_factory(options).__enter__()
                    break
                except ObsOrderError as error:
                    if error.code != 'obs_connect_unavailable' or clock()+.25>=deadline:
                        raise
                    sleep(.2)
            try:
                phase('source'); source = session.source()
                within_budget()
                if not process.same(identity):
                    raise ObsOrderError('obs_process_changed')
                if source.active:
                    phase('deactivate_intent'); owned()
                    if not process.same(identity) or session.source(source).active is not True:
                        raise ObsOrderError('obs_source_intervened')
                    deactivation_attempted = True
                    session.press(source)
                    if session.source(source).active is not False:
                        raise ObsOrderError('obs_deactivate_unconfirmed')
                phase('inactive')
                if not process.same(identity):
                    raise ObsOrderError('obs_process_changed')
                current = session.source(source)
                if current.active:
                    raise ObsOrderError('obs_source_intervened')
                phase('activate_intent')
                owned()
                if not process.same(identity) or session.source(source).active is not False:
                    raise ObsOrderError('obs_source_intervened')
                activation_attempted = True
                session.press(current)
                if session.source(source).active is not True:
                    raise ObsOrderError('obs_activate_unconfirmed')
                phase('active')
                while True:
                    phase('frame')
                    # These reads grant no phone/TV/order authority. Avoid
                    # repeating several remote DB reads for every PNG poll;
                    # caller input guards still run after the join.
                    within_budget()
                    if not process.same(identity) or session.source(source).active is not True:
                        raise ObsOrderError('obs_source_changed')
                    if session.nonblack_frame(source):
                        if not process.same(identity) or session.source(source).active is not True:
                            raise ObsOrderError('obs_source_changed')
                        within_budget()
                        phase('frame_ready')
                        return 'ready'
                    sleep(.2)  # New read requests only; no extra toggle.
            finally:
                session.close()
        finally:
            if deactivation_attempted and not activation_attempted and source is not None:
                # Restoration is required even after the order loses ownership.
                # Never touch a replaced OBS process/source, and never repeat
                # an activation whose outcome is uncertain.
                try:
                    if process.same(identity):
                        with session_factory(options) as cleanup:
                            current = cleanup.source(source)
                            if current.active is False:
                                activation_attempted = True
                                cleanup.press(current)
                                if cleanup.source(source).active is not True:
                                    raise ObsOrderError()
                except Exception:
                    log.warning('jio_obs_order_reset cleanup=unconfirmed')


class ObsOrderPreparation:
    """Durable one-per-order reservation and an owned, bounded parallel lane."""
    def __init__(self, jobs, *, options=None, runner=reset_capture):
        self.jobs = jobs.with_options(write_concern=WriteConcern(w='majority',j=True))
        self.options, self.runner = options, runner
        self.executor = ThreadPoolExecutor(max_workers=1,thread_name_prefix='jio-obs-prepare')
        self.lock = threading.Lock(); self.active = None

    def start(self, job_id, query, guard):
        with self.lock:
            if type(query) is not dict or query.get('_id') != job_id:
                raise ObsOrderError('obs_order_scope_invalid')
            if self.active is not None:
                prior_id,future = self.active
                if prior_id==job_id:
                    return
                if not future.done():
                    raise ObsOrderError('obs_previous_order_not_drained')
                self.active = None
            _authorized(guard)
            previous = self.jobs.find_one({'_id':job_id},{FIELD:1})
            if previous is None:
                raise ObsOrderError('obs_order_missing')
            if FIELD in previous:
                # Existing ready is consumed by wait(); unknown/held never replays.
                self._require_record(previous.get(FIELD))
                return
            nonce = uuid4().hex
            record = {'purpose':PURPOSE,'nonce':nonce,'state':'intent','at':datetime.now(timezone.utc)}
            result = self.jobs.update_one({'$and':[query,{FIELD:{'$exists':False}}]}, {'$set':{FIELD:record}})
            if result.acknowledged is not True or result.matched_count!=1:
                raise ObsOrderError('obs_reservation_unconfirmed')
            def run():
                last_phase='configuration'
                phase_started=time.perf_counter();phase_durations={}
                def phase(value):
                    # Initial durable intent already fences restart replay.
                    # Never block mandatory reactivation on a progress DB write.
                    nonlocal last_phase,phase_started
                    if type(value) is str and value in _PHASES:
                        moment=time.perf_counter()
                        phase_durations[last_phase]=phase_durations.get(last_phase,0)+round(1000*(moment-phase_started))
                        phase_started=moment
                        last_phase=value
                        log.debug('jio_obs_order_reset phase=%s',value)
                outcome='held';reason='obs_capture_unverified'
                try:
                    options = self.options or ObsOrderOptions.from_environment()
                    if self.runner(options,lambda:_authorized(guard),phase=phase)=='ready':
                        outcome='ready'
                except ObsOrderError as error:
                    # Fixed allowlist only; never retain exception bodies.
                    if type(error.code) is str and error.code in _RESULT_CODES:
                        reason=error.code
                except Exception:
                    pass  # Fixed category only, no private exception/response.
                phase_durations[last_phase]=phase_durations.get(last_phase,0)+round(1000*(time.perf_counter()-phase_started))
                final=self.jobs.update_one({'_id':job_id,FIELD+'.nonce':nonce},
                    {'$set':{FIELD+'.state':outcome,FIELD+'.finished_at':datetime.now(timezone.utc),
                             FIELD+'.result_code':'ready' if outcome=='ready' else reason,
                             FIELD+'.last_phase':last_phase,FIELD+'.phase_durations_ms':phase_durations}})
                if final.acknowledged is not True or final.matched_count!=1:
                    raise ObsOrderError('obs_result_unconfirmed')
                log.info('jio_obs_order_reset state=%s phase=%s reason=%s',
                         outcome,last_phase,'ready' if outcome=='ready' else reason)
                return outcome
            self.active = job_id,self.executor.submit(run)

    @staticmethod
    def _require_record(value):
        if (type(value)is not dict or value.get('purpose')!=PURPOSE or value.get('state')!='ready'
                or type(value.get('nonce'))is not str or len(value['nonce'])!=32
                or any(c not in '0123456789abcdef'for c in value['nonce'])
                or type(value.get('finished_at'))is not datetime):
            raise ObsOrderError()

    def wait(self, job_id):
        active=self.active
        try:
            if active is not None and active[0]==job_id:
                active[1].result(timeout=40)
            row=self.jobs.find_one({'_id':job_id},{FIELD:1})
            value=(row or {}).get(FIELD)
            self._require_record(value)
        except ObsOrderError: raise
        except Exception: raise ObsOrderError('obs_capture_unverified') from None

    def drain(self):
        active=self.active
        if active is not None:
            try: active[1].result(timeout=40)
            except FutureTimeout:
                # Future.result also propagates a completed task's own
                # TimeoutError. That is a drained failure, not a live owner.
                if not active[1].done():
                    raise ObsOrderError('obs_capture_drain_unproved') from None
            except Exception: pass  # Finished failure has no running source owner.
