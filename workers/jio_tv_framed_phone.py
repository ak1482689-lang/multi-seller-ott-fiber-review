"""Explicit one-command native phone facts for a qualified scene factory.

Distinct whole-bracket format, NOT the old seven-child/per-read timestamp
format. No per-command host times are fabricated. This module has no input,
lease acquisition, job mutation, automatic enablement or provider operations.
"""
import asyncio
from dataclasses import dataclass,field
import math
import time
from uuid import UUID,uuid4

from workers.jio_tv_phone_batch import READS,_scope,_tag,validate_native_bracket,native_fact_limit
from workers.jio_tv_phone_state import PhoneSnapshotBinding
from workers.jio_tv_phone_raw import _collect_command
from workers.jio_tv_scene import PhoneEvidence


class TvFramedPhoneError(RuntimeError):
    def __init__(self,code='tv_framed_phone_unqualified'):
        self.code=code;super().__init__(code)


def native_facts_tail(nonce):
    _scope('before',nonce)
    steps=['set -e']
    for role in ('before','after'):
        for name,command in READS[role]:
            steps.append("printf '\\000"+_tag(nonce,name).decode('ascii')+"\\000'")
            steps.append('toybox timeout -s KILL 1 '+' '.join(command))
    steps.append("printf '\\000"+_tag(nonce,'end').decode('ascii')+"\\000'")
    return ('exec-out','toybox','timeout','-s','KILL','2','sh','-c','; '.join(steps))


class NativeFactsBytes:
    def __init__(self,nonce):
        _scope('before',nonce);self._nonce=nonce;self._data=bytearray()
    def feed(self,chunk):
        if type(chunk) is not bytes or len(self._data)+len(chunk)>262144+2048:
            raise TvFramedPhoneError()
        self._data.extend(chunk)
    def finish(self):
        parts=bytes(self._data).split(b'\0')
        names=tuple(name for role in ('before','after') for name,_ in READS[role])
        if (len(parts)!=17 or parts[0]!=b'' or parts[-1]!=b''
                or parts[-2]!=_tag(self._nonce,'end')):raise TvFramedPhoneError()
        rows=[];total=0
        for index,name in enumerate(names):
            tag,raw=parts[index*2+1:index*2+3]
            if tag!=_tag(self._nonce,name) or not 1<=len(raw)<=native_fact_limit(name):raise TvFramedPhoneError()
            total+=len(raw)
            if total>262144:raise TvFramedPhoneError()
            rows.append((name,raw))
        return tuple(rows[:4]),tuple(rows[4:])


@dataclass(frozen=True,slots=True)
class FramedPhoneSnapshot:
    binding:PhoneSnapshotBinding=field(repr=False)
    sequence:int
    started_at:float
    captured_at:float
    admitted_at:float
    before:tuple=field(repr=False)
    following:tuple=field(repr=False)
    authority_model:str='native-whole-framed-v1'


def _finite(value):return type(value) in (int,float) and math.isfinite(value)


def _binding(value):
    if (type(value) is not PhoneSnapshotBinding
            or any(type(v) is not str or not 1<=len(v)<=160 or any(ord(c)<32 for c in v)
                for v in (value.source_session,value.context,value.device_id,value.phone_serial,value.boot_id))
            or str(UUID(value.boot_id))!=value.boot_id):raise ValueError


class TvFramedPhoneReader:
    """Serialized, original<=2s read stream with fresh guards at both ends.

    authority is read authorization, not an input grant. A trusted factory
    independently pins actual schema/device/boot, drains original producers and
    supplies exact ownership/job guards. Any failed read/cancel holds this reader.
    """
    def __init__(self,*,adb_path,binding,authority,local_scope,clock=time.perf_counter):
        try:
            _binding(binding)
            if (type(adb_path) is not str or not adb_path or '\0' in adb_path
                    or not all(callable(v) for v in (authority,local_scope,clock))):raise ValueError
        except Exception:raise TvFramedPhoneError('tv_framed_phone_config_invalid') from None
        self._path,self._binding=adb_path,binding
        self._authority,self._local,self._clock=authority,local_scope,clock
        self._held=self._busy=False;self._sequence=0;self._last_clock=self._last_capture=-math.inf

    def _now(self):
        value=self._clock()
        if not _finite(value) or value<self._last_clock:raise ValueError
        self._last_clock=value;return value

    def _current(self,started):
        if self._local() is not True or not 0<=self._now()-started<=2:raise ValueError

    async def capture(self):
        if self._held:raise TvFramedPhoneError()
        if self._busy:raise TvFramedPhoneError('tv_framed_phone_busy')
        self._busy=True
        try:
            started=self._now()
            if started<=self._last_capture:raise ValueError
            async with asyncio.timeout(2):
                self._current(started)
                if await self._authority() is not True:raise ValueError
                self._current(started);nonce=uuid4().hex
                before,following=await _collect_command((self._path,'-s',self._binding.phone_serial,
                    *native_facts_tail(nonce)),NativeFactsBytes(nonce))
                captured=self._now();self._current(started)
                validate_native_bracket(before,following,self._binding.boot_id)
                if await self._authority() is not True:raise ValueError
                self._current(started);admitted=self._now()
                if admitted-started>2:raise ValueError
            self._sequence+=1;self._last_capture=captured
            return FramedPhoneSnapshot(self._binding,self._sequence,started,captured,admitted,before,following)
        except asyncio.CancelledError:
            self._held=True;raise asyncio.CancelledError() from None
        except Exception:
            self._held=True;raise TvFramedPhoneError() from None
        except BaseException:
            self._held=True;raise
        finally:self._busy=False


class TvFramedPhoneAdapter:
    """Explicit admitted-schema bridge, never a default production factory.

    The caller must use the SAME clock for reader, OBS, scene and controllers.
    Constructor success is not schema qualification or input permission.
    """
    def __init__(self,*,reader,binding,schema_guard,clock=time.perf_counter):
        try:
            _binding(binding)
            if (type(reader) is not TvFramedPhoneReader or reader._binding!=binding or reader._clock is not clock
                    or not callable(schema_guard) or not callable(clock)):raise ValueError
        except Exception:raise TvFramedPhoneError('tv_framed_phone_config_invalid') from None
        self._reader,self._binding,self._schema,self._clock=reader,binding,schema_guard,clock
        self._busy=self._held=False;self._last=0

    async def read(self,*,after):
        if self._busy:raise TvFramedPhoneError('tv_framed_phone_busy')
        if self._held:raise TvFramedPhoneError()
        self._busy=True
        try:
            if not _finite(after) or self._schema() is not True:raise ValueError
            sample=await self._reader.capture()
            if self._schema() is not True:raise ValueError
            now=self._clock()
            if (type(sample) is not FramedPhoneSnapshot or sample.binding!=self._binding
                    or sample.authority_model!='native-whole-framed-v1'
                    or type(sample.sequence) is not int or sample.sequence<=self._last
                    or not all(_finite(v) for v in (now,sample.started_at,sample.captured_at,sample.admitted_at))
                    or not after<sample.started_at<=sample.captured_at<=sample.admitted_at<=now
                    or now-sample.started_at>2):raise ValueError
            validate_native_bracket(sample.before,sample.following,self._binding.boot_id)
            self._last=sample.sequence
            return PhoneEvidence(self._binding.source_session,self._binding.context,sample.sequence,
                sample.started_at,sample.captured_at,True,True,False)
        except asyncio.CancelledError:
            self._held=True;raise asyncio.CancelledError() from None
        except Exception:
            self._held=True;raise TvFramedPhoneError() from None
        except BaseException:
            self._held=True;raise
        finally:self._busy=False
