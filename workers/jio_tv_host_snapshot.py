"""Explicit private READ-ONLY host reader, never task/device/input authority.

Each request reads a NEW Task Scheduler COM object plus a NEW CIM process
snapshot. Only the service CONNECTION/process is reused; no result is cached.
The fixed program cannot enable/stop/start/edit any task or invoke ADB. Caller
still validates the SAME task definition/arguments, current native fence,
source, deadlines and drain. Reader close proves ONLY its own process drained.
"""
import base64
import json
import math
import os
from pathlib import Path
import queue
import subprocess
import threading
import time
from uuid import uuid4


class TvHostSnapshotError(RuntimeError):
    def __init__(self):
        self.code='tv_host_snapshot_unavailable'
        super().__init__(self.code)


_PROGRAM=r'''
$ErrorActionPreference='Stop';$ProgressPreference='SilentlyContinue';$WarningPreference='SilentlyContinue'
[Console]::InputEncoding=[Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
try {
 $svc=New-Object -ComObject 'Schedule.Service';$svc.Connect()
 $last=0
 while($null-ne($line=[Console]::ReadLine())){
  $c=$line|ConvertFrom-Json
  if((@($c.PSObject.Properties.Name|Sort-Object)-join ',')-ne 'nonce,old_pids,seq'){throw 'shape'}
  if($c.nonce-isnot [string]-or $c.nonce-notmatch '^[a-f0-9]{32}$'){throw 'nonce'}
  if(($c.seq-isnot [int]-and $c.seq-isnot [long])-or $c.seq-ne($last+1)){throw 'sequence'}
  if($c.old_pids-isnot [array]-or $c.old_pids.Count-gt 8){throw 'pids'}
  foreach($p in $c.old_pids){if(($p-isnot [int]-and $p-isnot [long])-or $p-lt 1){throw 'pid'}}
  $last=$c.seq
  $t=$svc.GetFolder('\').GetTask('MultiSellerOTT-JioWorker')
  if($t.Definition.Actions.Count-ne 1){throw 'actions'}
  $state=[int]$t.State;if($state-lt 0-or $state-gt 4){throw 'state'}
  $all=@(Get-CimInstance Win32_Process -Filter "Name='pythonw.exe' OR Name='python.exe' OR Name='adb.exe'" -OperationTimeoutSec 8)
  $family=@($all|Where-Object {$_.Name-ne 'adb.exe'-and $_.CommandLine-and $_.CommandLine.Contains('jio_app_focus_launcher.py')})
  $ids=@($family|ForEach-Object {[int]$_.ProcessId})
  $child=@($family|Where-Object {$ids-contains [int]$_.ParentProcessId})
  $broker=@($all|Where-Object {$_.Name-ne 'adb.exe'-and $_.CommandLine-and $_.CommandLine.Contains('jio_app_focus_broker.py')})
  $watch=@($ids)+@($c.old_pids)
  $adb=@($all|Where-Object {$_.Name-eq 'adb.exe'-and $watch-contains [int]$_.ParentProcessId})
  $states=@('Unknown','Disabled','Queued','Ready','Running')
  $result=@{state=$states[$state];enabled=[bool]$t.Enabled;family_count=$family.Count;broker_count=$broker.Count;
    pids=@($ids);child=if($child.Count-eq 1){[int]$child[0].ProcessId}else{0};native_clients=$adb.Count;
    xml=[string]$t.Xml;arguments=[string]$t.Definition.Actions.Item(1).Arguments}
  [Console]::Out.WriteLine((@{nonce=$c.nonce;seq=$c.seq;snapshot=$result}|ConvertTo-Json -Depth 4 -Compress))
 }
} catch { [Console]::Out.WriteLine('{"held":true}');exit 2 }
'''
_MAX=2*1024*1024
_KEYS=frozenset(('state','enabled','family_count','broker_count','pids','child','native_clients','xml','arguments'))


class TvHostSnapshotReader:
    def __init__(self,*,process_factory=subprocess.Popen,clock=time.monotonic,timeout_seconds=12,
                 maximum_seconds=900,powershell=None):
        if (not all(callable(value)for value in(process_factory,clock))
                or type(timeout_seconds)not in(int,float)or not math.isfinite(timeout_seconds)or not 1<=timeout_seconds<=15
                or type(maximum_seconds)not in(int,float)or not math.isfinite(maximum_seconds)or not 1<=maximum_seconds<=900):
            raise TvHostSnapshotError()
        binary=Path(powershell)if powershell is not None else Path(os.environ.get('SystemRoot',r'C:\Windows'))/'System32/WindowsPowerShell/v1.0/powershell.exe'
        if not binary.is_absolute()or binary.name.lower()!='powershell.exe':raise TvHostSnapshotError()
        self._clock,self._timeout,self._maximum=clock,timeout_seconds,maximum_seconds
        self._thread=threading.current_thread();self._lock=threading.Lock();self._held=self._closed=False
        self._drained=False;self._sequence=0;self._events=queue.Queue(maxsize=3)
        self._overflow=False;self._started=clock()
        if type(self._started)not in(int,float)or not math.isfinite(self._started):raise TvHostSnapshotError()
        self._last_clock=self._started
        encoded=base64.b64encode(_PROGRAM.encode('utf-16-le')).decode('ascii')
        try:
            self._process=process_factory([str(binary),'-NoLogo','-NoProfile','-NonInteractive','-EncodedCommand',encoded],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding='utf-8',
                bufsize=1,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            self._output=threading.Thread(target=self._pump,name='jio-host-read-output',daemon=True)
            self._errors=threading.Thread(target=self._discard_errors,name='jio-host-read-errors',daemon=True)
            self._output.start();self._errors.start()
        except Exception:
            self._held=True
            process=getattr(self,'_process',None)
            if process is not None:
                try:
                    if process.stdin is not None:process.stdin.close()
                    try:process.wait(timeout=3)
                    except subprocess.TimeoutExpired:process.kill();process.wait(timeout=3)
                    for reader in(getattr(self,'_output',None),getattr(self,'_errors',None)):
                        if reader is not None and reader.ident is not None:reader.join(timeout=3)
                    for stream in(process.stdout,process.stderr):
                        if stream is not None:stream.close()
                except Exception:pass  # Never launch a replacement after uncertain construction.
            raise TvHostSnapshotError()from None

    def _put(self,value):
        try:self._events.put_nowait(value)
        except queue.Full:self._overflow=True

    def _pump(self):
        try:
            while True:
                line=self._process.stdout.readline(_MAX+1)
                if not line:self._put(('eof',None));return
                if len(line)>_MAX:self._put(('invalid',None));return
                self._put(('line',line))
        except Exception:self._put(('invalid',None))

    def _discard_errors(self):
        try:
            # Drain bounded chunks, never disclose raw provider/task/CLI text.
            while self._process.stderr.read(4096):pass
        except Exception:pass

    def _current(self):
        now=self._clock()
        if (threading.current_thread()is not self._thread or self._closed or self._held or self._overflow
                or type(now)not in(int,float)or not math.isfinite(now)
                or not self._last_clock<=now<=self._started+self._maximum):
            raise TvHostSnapshotError()
        self._last_clock=now

    def read(self,*,old_pids=()):
        if not self._lock.acquire(blocking=False):raise TvHostSnapshotError()
        try:
            self._current()
            if (type(old_pids)not in(tuple,list)or len(old_pids)>8 or len(set(old_pids))!=len(old_pids)
                    or any(type(pid)is not int or pid<1 for pid in old_pids)
                    or self._process.poll()is not None):
                raise TvHostSnapshotError()
            self._sequence+=1;nonce=uuid4().hex
            request=dict(nonce=nonce,seq=self._sequence,old_pids=list(old_pids))
            self._process.stdin.write(json.dumps(request,separators=(',',':'))+'\n');self._process.stdin.flush()
            kind,line=self._events.get(timeout=self._timeout)
            if kind!='line':raise TvHostSnapshotError()
            result=json.loads(line)
            if (type(result)is not dict or set(result)!={'nonce','seq','snapshot'}
                    or result['nonce']!=nonce or type(result['nonce'])is not str
                    or type(result['seq'])is not int or result['seq']!=self._sequence):raise TvHostSnapshotError()
            value=result['snapshot']
            if (type(value)is not dict or set(value)!=_KEYS or type(value['enabled'])is not bool
                    or type(value['state'])is not str or value['state']not in{'Unknown','Disabled','Queued','Ready','Running'}
                    or any(type(value[key])is not int or value[key]<0 for key in('family_count','broker_count','child','native_clients'))
                    or type(value['pids'])is not list or len(value['pids'])!=value['family_count']
                    or any(type(pid)is not int or pid<1 for pid in value['pids'])
                    or len(set(value['pids']))!=len(value['pids'])
                    or value['child']!=0 and value['child']not in value['pids']
                    or type(value['xml'])is not str or not 100<len(value['xml'])<_MAX
                    or type(value['arguments'])is not str or len(value['arguments'])>65536):
                raise TvHostSnapshotError()
            self._current()
            return value
        except BaseException as error:
            self._held=True
            if not isinstance(error,Exception):raise
            raise TvHostSnapshotError()from None
        finally:self._lock.release()

    @property
    def drained(self):return self._drained

    def close(self):
        if threading.current_thread()is not self._thread:raise TvHostSnapshotError()
        if self._closed:
            if not self._drained:raise TvHostSnapshotError()
            return True
        self._closed=True
        try:
            self._process.stdin.close()
            try:self._process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self._process.kill();self._process.wait(timeout=3)
            self._output.join(timeout=3);self._errors.join(timeout=3)
            if self._process.poll()is None or self._output.is_alive()or self._errors.is_alive():raise ValueError
            for stream in(self._process.stdout,self._process.stderr):stream.close()
            self._drained=True
            return True
        except Exception:
            self._held=True
            raise TvHostSnapshotError()from None
