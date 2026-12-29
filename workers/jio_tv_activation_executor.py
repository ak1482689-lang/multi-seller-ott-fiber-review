"""Explicit finite ADB executor for the SAME existing app routine, default OFF.

Only a closed command vocabulary is admitted. Each device command has one
outer process-group timeout and a nonce/status trailer; local client exit alone
is not a native drain receipt. Lost native completion permanently retains the
barrier, even after killing/waiting the owned local client. No replay/reconnect,
arbitrary shell, number/OTP input, source refresh or queue admission is provided.
"""
import base64
from dataclasses import dataclass, field
import inspect
import logging
import math
from pathlib import Path
import re
import shlex
import subprocess
import threading
import time
from uuid import uuid4

from workers.jio_tv_app_proof import TvAppDispatchProof
from workers.jio_tv_async_owner import _prefer_error
from workers.jio_tv_existing_activation import TvExistingActivationPortBuilder
from workers.jio_tv_freshness import seal_freshness, freshness_limit
from workers.jio_tv_native_scene import TvNativeSceneSession
from workers.jio_tv_prepared_phone_tap import _foreground_steps

# Existing routine measures its phone remote on the OLD 1080x2400 layout.
# The admitted TV reader qualifies the NEW 720x1600 Remote. Translate only
# that exact closed vocabulary; do not rewrite the activation routine/steps.
_OLD_REMOTE_720={(97,265):(120,1232),(360,265):(600,1232),
    (587,265):(600,336),(360,1107):(360,560),(520,1265):(584,784),
    (360,1265):(360,784),(360,1423):(360,1008),(200,1265):(136,784)}


class TvActivationExecutorError(RuntimeError):
    def __init__(self):
        self.code = 'tv_activation_executor_held'
        super().__init__(self.code)


@dataclass(frozen=True)
class TvActivationExecutorFailure:
    """Fixed diagnostic labels/counts only; never an input/drain/retry grant."""
    phase:str
    reason:str
    command_launch_attempts:int
    physical_launch_attempts:int
    command_kind:str='unavailable'
    native_budget_ms:int=0
    elapsed_ms:int=0
    client_exit:int|None=None


@dataclass(frozen=True)
class _Plan:
    body: str = field(repr=False)
    seconds: int
    physical: bool = False
    created: str | None = field(default=None, repr=False)
    removed: str | None = field(default=None, repr=False)
    kind: str='unavailable'


_FILE = re.compile(r'/data/local/tmp/jio_remote_rows_[a-f0-9]{32}\.txt\Z')
_READS = {('wm', 'size'), ('command', '-v', 'monkey'), ('toybox', 'timeout', '--help'),
    ('dumpsys', 'window', 'policy'), ('dumpsys', 'window', 'windows'),
    ('dumpsys', 'window', 'displays'), ('dumpsys', 'activity', 'activities'),
    ('dumpsys', 'input_method')}
_READ_KINDS={('wm','size'):'screen_dimensions',('command','-v','monkey'):'script_support',
    ('toybox','timeout','--help'):'timeout_support',('dumpsys','window','policy'):'phone_lock',
    ('dumpsys','window','windows'):'phone_windows',('dumpsys','window','displays'):'phone_foreground',
    ('dumpsys','activity','activities'):'phone_activities',('dumpsys','input_method'):'phone_keyboard'}


def _script(raw):
    if type(raw) is not bytes or not 1 <= len(raw) <= 32768:
        raise TvActivationExecutorError()
    # The unchanged Windows worker writes its temporary script in text mode.
    # Normalize paired CRLF only; bare CR/control or altered events still fail.
    text = raw.decode('ascii').replace('\r\n','\n')
    head = re.fullmatch(r'type= user\ncount= ([0-9]+)\nspeed= 1\.0\nstart data >>\n(.+)\n', text, re.S)
    if head is None:
        raise TvActivationExecutorError()
    rows = re.findall(r'Tap\(([0-9]+),([0-9]+),35\)\nUserWait\(([0-9]+)\)', head[2])
    canonical = '\n'.join(f'Tap({x},{y},35)\nUserWait({delay})' for x,y,delay in rows)
    if (not 1 <= len(rows) <= 120 or canonical != head[2] or int(head[1]) != len(rows)*4
            or len({(x,y) for x,y,_ in rows}) != 1
            or any(not 0 <= int(v) <= 5000 for row in rows for v in row[:2])
            or any(not 10 <= int(row[2]) <= 1000 for row in rows)
            or sum(35 + int(row[2]) for row in rows) > 8000):
        raise TvActivationExecutorError()
    return text.encode('ascii'), math.ceil(sum(35 + int(row[2]) for row in rows)/1000)+4


class TvActivationExecutor:
    def __init__(self, *, worker, session, guard, clock, max_phase_seconds=120,
                 process_factory=subprocess.Popen):
        from workers.jio_stb_worker import AdbDevice
        device, config = worker.device, worker.config
        if (type(session) is not TvNativeSceneSession or session.clock is not clock
                or type(device) is not AdbDevice or device.config is not config
                or device.run.__func__ is not AdbDevice.run or device.shell.__func__ is not AdbDevice.shell
                or not all(callable(v) for v in (guard, clock, process_factory))
                or type(max_phase_seconds) not in (int,float) or not math.isfinite(max_phase_seconds)
                or not 1 <= max_phase_seconds <= 300
                or type(config.phone_serial) is not str or not config.phone_serial
                or type(config.adb_path) is not str or not config.adb_path
                or session.binding.phone.phone_serial!=config.phone_serial
                or session.binding.phone.device_id!=config.device_id
                or config.dry_run is not False or type(worker._device_fencing_token) is not int
                or getattr(device, '_tv_activation_executor', None) is not None):
            raise TvActivationExecutorError()
        self._worker, self._device, self._config, self._session = worker, device, config, session
        self._guard, self._clock, self._spawn, self._budget = guard, clock, process_factory, max_phase_seconds
        self._thread = threading.current_thread()
        self._frozen = (config.adb_path, config.phone_serial, config.device_id, config.worker_id, worker._device_fencing_token)
        self._identity, self._boot = session.identity, session.binding.phone.boot_id
        self._source_values = vars(self._identity).copy()
        self._policy = session.freshness_policy
        self._policy_seal = seal_freshness(self._policy, qualification_id=self._identity.qualification_id)
        self._used = self._active = self._held = self._busy = self._in_callback = False
        self._native_drained = self._client_drained = True
        self._last_clock = -math.inf
        self._permit = self._proof = None
        self._acknowledged_app_proof=None
        self._acknowledged_dispatch_at=None
        self._files = {}
        self._failure=None
        self._current_failure=None
        self._command_launch_attempts=self._physical_launch_attempts=0
        self._command_diagnostic=None

    @property
    def last_failure(self):return self._failure

    @property
    def current_failure(self):return self._current_failure

    def _record_failure(self,phase,error):
        if self._failure is not None:return
        values=BaseException.__dict__['__dict__'].__get__(error)
        code=values.get('code')if type(values)is dict else None
        allowed={'tv_activation_executor_held','tv_existing_activation_held',
            'app_action_unverified','tv_native_scene_unqualified','tv_activation_open_scope_lost',
            'tv_activation_scope_lost','tv_shared_private_guard_held'}
        diagnostic=self._command_diagnostic or {}
        reason=code if type(code)is str and code in allowed else'unavailable'
        if phase=='native_completion':
            if isinstance(error,subprocess.TimeoutExpired):reason='local_client_timeout'
            elif isinstance(error,OSError):reason='local_client_error'
            elif diagnostic.get('reason')in{'native_deadline','native_trailer_missing',
                    'native_trailer_invalid','native_exit_mismatch','native_command_failed','native_output_invalid'}:
                reason=diagnostic['reason']
        self._failure=TvActivationExecutorFailure(phase,reason,
            self._command_launch_attempts,self._physical_launch_attempts,
            diagnostic.get('kind','unavailable'),diagnostic.get('budget_ms',0),
            max(0,round((time.monotonic()-diagnostic['started'])*1000))if 'started'in diagnostic else 0,
            diagnostic.get('client_exit'))
        public_phase=phase if type(phase)is str and phase in{
            'existing_routine','command_ownership','command_validation','final_dispatch_validation',
            'native_completion','post_native_validation','dispatch_callback'}else'unavailable'
        counts=tuple(value if type(value)is int and 0<=value<=1000000 else -1
            for value in(self._command_launch_attempts,self._physical_launch_attempts))
        try:
            logging.getLogger(__name__).warning(
                'jio_tv_activation_executor held phase=%s reason=%s commands=%d physical=%d '
                'command=%s native_budget_ms=%d elapsed_ms=%d client_exit=%s',
                public_phase,self._failure.reason,*counts,self._failure.command_kind,
                self._failure.native_budget_ms,self._failure.elapsed_ms,self._failure.client_exit)
        except Exception:pass

    def _now(self):
        now = self._clock()
        if type(now) not in (int,float) or not math.isfinite(now) or now < self._last_clock:
            raise TvActivationExecutorError()
        self._last_clock = now
        return now

    def _current(self,*,cleanup_only=False):
        w, d, c, s = self._worker, self._device, self._config, self._session
        reason=None
        if threading.current_thread()is not self._thread:reason='thread'
        elif not self._active or self._held and not cleanup_only:reason='lifecycle'
        elif w.config is not c or w.device is not d or d.config is not c:reason='local_identity'
        elif c.dry_run is not False or type(w._device_fencing_token)is not int:reason='live_config'
        elif(c.adb_path,c.phone_serial,c.device_id,c.worker_id,w._device_fencing_token)!=self._frozen:reason='physical_fence'
        elif getattr(d,'_tv_activation_executor',None)is not self:reason='executor_hook'
        elif ((s._identity if cleanup_only else s.identity) is not self._identity
                or vars(self._identity)!=self._source_values):reason='source_identity'
        elif(s.binding.phone.phone_serial!=c.phone_serial or s.binding.phone.device_id!=c.device_id
                or s.binding.phone.boot_id!=self._boot):reason='phone_binding'
        elif not s._same_source():reason='source_epoch'
        elif s.freshness_policy is not self._policy or s.clock is not self._clock:reason='policy_clock'
        else:
            elapsed=self._now()-self._started
            if elapsed>self._budget and not cleanup_only:
                reason='phase_budget'
                if self._current_failure is None:self._current_failure={'reason':reason,
                    'elapsed_ms':round(elapsed*1000),'budget_ms':round(self._budget*1000)}
        if reason is not None:
            if self._current_failure is None:self._current_failure={'reason':reason}
            raise TvActivationExecutorError()
        s.freshness_seconds()
        freshness_limit(self._policy, self._policy_seal)

    def drained(self):
        if threading.current_thread() is not self._thread:
            raise TvActivationExecutorError()
        return (not self._active and not self._busy and self._native_drained and self._client_drained
                and not self._files and getattr(self._device,'_tv_activation_executor',None) is not self)

    def __call__(self, invoke):
        if self._used or not callable(invoke) or threading.current_thread() is not self._thread:
            raise TvActivationExecutorError()
        self._used = True
        self._started = self._now()
        if getattr(self._device,'_tv_activation_executor',None) is not None:
            raise TvActivationExecutorError()
        self._device._tv_activation_executor = self
        self._active = True
        error, result = None, None
        try:
            self._current()
            if self._guard() is not True:
                raise TvActivationExecutorError()
            result = invoke()
            if inspect.iscoroutine(result) and inspect.getcoroutinestate(result) == inspect.CORO_CREATED:
                result.close()
            if result is not None and result is not True:
                raise TvActivationExecutorError()
        except BaseException as following:
            self._record_failure('existing_routine',following)
            self._held = True
            error = following
        finally:
            self._active = False
            self._permit = self._proof = None
            if getattr(self._device,'_tv_activation_executor',None) is self:
                del self._device._tv_activation_executor
            else:
                self._client_drained = False  # Do not remove another owner's hook.
            if not self.drained():
                error = _prefer_error(error, TvActivationExecutorError())
        if error is not None:
            if not isinstance(error, Exception):
                raise error from None
            raise TvActivationExecutorError() from None
        if self._held:raise TvActivationExecutorError()
        return result

    def dispatch_callback(self, callback):
        try:
            self._current()
            if self._in_callback or self._permit is not None or not callable(callback):
                raise TvActivationExecutorError()
            self._in_callback, self._proof = True, None
            if callback() is not True:
                raise TvActivationExecutorError()
            self._current()
            self._permit = (self._now(), self._proof)
            return True
        except BaseException as error:
            self._record_failure('dispatch_callback',error)
            self._held = True
            raise
        finally:
            self._in_callback = False

    def note_app_proof(self, proof, *, target_app, action, after):
        self._current()
        if not self._in_callback or self._proof is not None or type(proof) is not TvAppDispatchProof:
            self._held = True
            raise TvActivationExecutorError()
        if (proof._identity != self._source_values or proof._freshness_policy is not self._policy):
            self._held = True
            raise TvActivationExecutorError()
        proof.require_current(target_app=target_app, action=action, after=after, now=self._now())
        self._proof = (proof, target_app, action, after)

    def _fresh(self, permit):
        if (type(permit) is not tuple or len(permit) != 2
                or not 0 <= self._now()-permit[0] <= freshness_limit(self._policy,self._policy_seal)):
            raise TvActivationExecutorError()
        if permit[1] is not None:
            proof, target, action, after = permit[1]
            proof.require_current(target_app=target, action=action, after=after, now=self._now())

    def _plan(self, args):
        if any(type(v) is not str or not v or len(v)>1000 or any(ord(c)<32 for c in v) for v in args):
            raise TvActivationExecutorError()
        if args[:1] == ('push',) and len(args) == 3 and _FILE.fullmatch(args[2]):
            if args[2] in self._files:
                raise TvActivationExecutorError()
            path=Path(args[1])
            if not path.is_file() or path.stat().st_size > 32768:
                raise TvActivationExecutorError()
            raw, bound = _script(path.read_bytes())
            raw=self._qualified_remote_script(raw)
            encoded = base64.b64encode(raw).decode('ascii')
            body = 'umask 077; test ! -e '+shlex.quote(args[2])+'; printf %s '+shlex.quote(encoded)
            body += ' | toybox base64 -d > '+shlex.quote(args[2])
            self._files[args[2]] = bound  # Uncertain creation must retain cleanup obligation.
            return _Plan(body, 5, created=args[2],kind='script_upload')
        if args[:1] != ('shell',):
            raise TvActivationExecutorError()
        command = args[1:]
        if command in _READS:
            # Preparation reads have no input authority. Give a busy phone
            # finite headroom, without slowing successful reads or extending
            # any physical dispatch/freshness window.
            return _Plan(shlex.join(command), 5,kind=_READ_KINDS[command])
        if (len(command)==4 and command[:2]==('input','tap')
                and all(re.fullmatch(r'0|[1-9][0-9]{0,3}', v) and int(v)<=5000 for v in command[2:])):
            point=self._qualified_remote_point((int(command[2]),int(command[3])))
            return _Plan(shlex.join(('input','tap',str(point[0]),str(point[1]))), 2, physical=True,kind='remote_tap')
        if (len(command)==3 and command[:2]==('rm','-f') and command[2] in self._files):
            return _Plan(shlex.join(command), 2, removed=command[2],kind='script_cleanup')
        if (len(command)==12 and command[:4]==('toybox','timeout','-s','KILL')
                and command[5:9]==('monkey','-p','com.jio.home','-f')
                and command[10:]==('-v','1') and command[9] in self._files
                and command[4]==str(self._files[command[9]])):
            # Normalize the EXISTING nested timeout into this one outer group.
            return _Plan(shlex.join(command[5:]), self._files[command[9]], physical=True,kind='remote_rows')
        raise TvActivationExecutorError()

    def _qualified_remote_point(self,point):
        from workers.jio_tv_apps_decoder import TvAppsFrameDecoder
        if type(self._session._decode_app_frame)is not TvAppsFrameDecoder:return point
        mapped=_OLD_REMOTE_720.get(point)
        if mapped is None:raise TvActivationExecutorError()
        return mapped

    def _qualified_remote_script(self,raw):
        # _script() has already validated every event, count and finite time.
        # Coordinate translation preserves that SAME sequence and duration.
        def translated(match):
            x,y=self._qualified_remote_point((int(match[1]),int(match[2])))
            return f'Tap({x},{y},35)'
        return re.sub(rb'Tap\(([0-9]+),([0-9]+),35\)',
            lambda match:translated(match).encode('ascii'),raw)

    def run(self, device, *args, timeout=30, check=True):
        process = None
        permit = None
        dispatch_at=None
        phase='command_ownership'
        self._command_diagnostic=None
        try:
            cleanup_only=(args[:3]==('shell','rm','-f')and len(args)==4 and args[3]in self._files)
            if cleanup_only:
                # A refused final callback must not prevent removal of the
                # exact passive script that THIS executor uploaded. This is
                # never input/retry authority or permission during an unknown
                # native process. All identity/source/fence checks still run.
                if not self._native_drained or not self._client_drained:raise TvActivationExecutorError()
                self._permit=self._proof=None
                self._current(cleanup_only=True)
                if self._guard()is not True:raise TvActivationExecutorError()
            else:self._current()
            if self._busy or device is not self._device or type(check) is not bool:
                raise TvActivationExecutorError()
            if type(timeout) not in (int,float) or not math.isfinite(timeout) or not 0<timeout<=30:
                raise TvActivationExecutorError()
            phase='command_validation'
            plan = self._plan(args)
            self._command_diagnostic={'kind':plan.kind,'budget_ms':plan.seconds*1000,'started':time.monotonic()}
            if plan.physical:
                permit, self._permit = self._permit, None  # Consume before native launch.
                self._fresh(permit)
            elif self._permit is not None:
                raise TvActivationExecutorError()  # No preparation after final authorization.
            self._busy = True
            nonce = uuid4().hex
            inner = ['set -e', 'b="$(cat /proc/sys/kernel/random/boot_id)"',
                '[ "$b" = '+shlex.quote(self._boot)+' ]']
            if plan.physical:
                inner += _foreground_steps('dumpsys window displays')[1:]
            inner.append(plan.body)
            outer = 'sh -c '+shlex.quote('; '.join(inner))+'; r=$?; '
            outer += "printf '\\nJIO-ACT-DONE-"+nonce+":%s\\n' \"$r\"; exit \"$r\""
            tail = ('shell','-T','-e','none','toybox timeout -s KILL '+str(plan.seconds)+' sh -c '+shlex.quote(outer))
            phase='final_dispatch_validation'
            self._current(cleanup_only=cleanup_only)
            if plan.physical:
                self._fresh(permit)
                dispatch_at=self._now()
                if permit[1]is not None:
                    proof,target,action,after=permit[1]
                    proof.require_current(target_app=target,action=action,after=after,now=dispatch_at)
            self._native_drained = self._client_drained = False
            self._command_launch_attempts+=1
            if plan.physical:self._physical_launch_attempts+=1
            phase='native_completion'
            process = self._spawn([self._frozen[0],'-s',self._frozen[1],*tail],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                shell=False, creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            stdout, stderr = process.communicate(timeout=min(timeout,plan.seconds+5))
            self._client_drained = type(process.returncode) is int
            self._command_diagnostic['client_exit']=process.returncode if type(process.returncode)is int else None
            if type(stdout) is not bytes or type(stderr) is not bytes or len(stdout)+len(stderr)>2*1024*1024:
                self._command_diagnostic['reason']='native_output_invalid'
                raise TvActivationExecutorError()
            # Windows ADB can emit CRLF even with shell -T. Accept only ONE
            # consistent LF/CRLF framing style, never normalize the payload or
            # repair mixed/bare-CR/truncated markers. Nonce/status/exit guards
            # remain exact; this is not successful device/input qualification.
            ending = re.search(rb'(?<!\r)(?P<eol>\r?\n)JIO-ACT-DONE-'+nonce.encode()
                +rb':(?P<status>0|[1-9][0-9]{0,2})(?P=eol)\Z',stdout)
            if ending is None or stdout.count(b'JIO-ACT-DONE-')!=1:
                self._command_diagnostic['reason']=('native_deadline'if process.returncode in{-9,137}
                    else'native_trailer_missing'if b'JIO-ACT-DONE-'not in stdout else'native_trailer_invalid')
                raise TvActivationExecutorError()
            status = int(ending['status'])
            if status>255 or type(process.returncode) is not int or process.returncode!=status:
                self._command_diagnostic['reason']='native_exit_mismatch'
                raise TvActivationExecutorError()
            self._native_drained = True  # Closed vocabulary, no background/escaped children.
            if plan.removed is not None and status==0:
                self._files.pop(plan.removed)
            if status!=0:
                self._command_diagnostic['reason']='native_command_failed'
                raise TvActivationExecutorError()  # check=False cannot authorize unknown state.
            phase='post_native_validation'
            self._current(cleanup_only=cleanup_only)
            if plan.physical:
                # This ONE command already had fresh final dispatch approval,
                # then an exact successful nonce/status/native-end ACK. Its
                # elapsed execution cannot erase that fact or grant a new
                # input. The consumed permit is NEVER reused by a later key.
                if permit[1]is not None:
                    proof,target,action,after=permit[1]
                    from workers.jio_tv_apps_decoder import TvAppsFrameDecoder
                    if(action in{'clear_data','post_clear_data','confirm_clear','post_confirm_clear'}
                            and type(self._session._decode_app_frame)is TvAppsFrameDecoder):
                        self._acknowledged_app_proof=(proof,target,action,after)
                        self._acknowledged_dispatch_at=dispatch_at
                        try:self._session.note_app_dispatch_ack(proof,target_app=target,action=action,after=after,executor=self)
                        finally:self._acknowledged_app_proof=self._acknowledged_dispatch_at=None
            return stdout[:ending.start()].decode('utf-8',errors='strict').strip()
        except BaseException as error:
            self._record_failure(phase,error)
            self._held = True
            if process is not None and not self._client_drained:
                # Own the exact local child, never taskkill/global ADB reconnect.
                try:
                    if process.poll() is None:
                        process.kill()
                    process.wait(timeout=5)
                    self._client_drained = type(process.returncode) is int
                except BaseException:
                    self._client_drained = False
            if not isinstance(error,Exception):
                raise error from None
            raise TvActivationExecutorError() from None
        finally:
            self._busy = False


class TvBoundedExistingActivationBuilder:
    """Explicit composition only; no default lane, live admission or UI rewrite."""
    def __init__(self, *, clock, process_factory=subprocess.Popen, native_drain_budget_seconds=30,
                 coalesced_ownership_reads=False,max_phase_seconds=120):
        if (not all(callable(v) for v in (clock,process_factory))
                or type(native_drain_budget_seconds) not in (int,float)
                or not math.isfinite(native_drain_budget_seconds)
                or not 1<=native_drain_budget_seconds<=120 or type(coalesced_ownership_reads)is not bool
                or type(max_phase_seconds) not in (int,float) or not math.isfinite(max_phase_seconds)
                or not 1<=max_phase_seconds<=300):
            raise TvActivationExecutorError()
        self._clock, self._spawn, self._budget = clock, process_factory, native_drain_budget_seconds
        self._coalesced_ownership_reads=coalesced_ownership_reads
        self._phase_budget=max_phase_seconds

    def __call__(self,worker,metadata,identity,observe,guard,owner,*,session,registered_number_request=False):
        executor = TvActivationExecutor(worker=worker,session=session,guard=guard,
            clock=self._clock,process_factory=self._spawn,max_phase_seconds=self._phase_budget)
        return TvExistingActivationPortBuilder(clock=self._clock,native_call=executor,
            native_drain=executor.drained,native_drain_budget_seconds=self._budget,
            coalesced_ownership_reads=self._coalesced_ownership_reads)(
                worker,metadata,identity,observe,guard,owner,session=session,
                registered_number_request=registered_number_request)
