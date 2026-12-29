"""Explicit before-facts / full-PNG / after-facts producer, DEFAULT UNUSED.

Separating image acquisition permits TV/OCR work to overlap its native wait.
Callers MUST request post-facts only AFTER image and TV derivation complete.
Image timestamps/sequence never become the newer post-facts timestamp. This
producer alone grants no scene, job, source, UI input or production admission.
Every original command keeps its individual 1s watchdog on old Android too.
"""
import asyncio
import base64
from dataclasses import dataclass,field
import inspect
import re
import shlex
from uuid import uuid4
import zlib

from workers.jio_tv_compact_visual import RAW_LIMIT,WIRE_LIMIT,validate_image
from workers.jio_tv_ime_window import parse_ime_window
from workers.jio_tv_passive_phone import _exact_foreground
from workers.jio_tv_phone import PhoneSample,PhoneLauncherView
from workers.jio_tv_phone_png import MAX_IMAGE,MAX_FACTS
from workers.jio_tv_phone_batch import WINDOW_FACT_LIMIT
from workers.jio_tv_phone_state import parse_window_policy
from workers.jio_tv_remote_pixels import parse_remote_pixels
from workers.jio_tv_warm_phone import TvWarmPhonePair,TvWarmPhoneError
from workers.jio_tv_window_bundle import window_sections,WINDOW_BUNDLE_LIMIT
from workers.jio_tv_freshness import seal_freshness,freshness_limit,TvFunctionalTaskWindowPolicy,TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy

READS=((('boot_before',('cat','/proc/sys/kernel/random/boot_id')),
        ('window_before',('dumpsys','window','-a'))),
    (('phone_png',('screencap','-p')),),
    (('window_after',('dumpsys','window','-a')),
        ('boot_after',('cat','/proc/sys/kernel/random/boot_id'))))
FACT_NAMES=(('boot_before','policy_before','foreground_before','ime_before'),
    ('foreground_after','policy_after','boot_after','ime_after'))
GREETING=b'JIO-THREE-PHASE-PHONE-GZIP64-2'


def marker(nonce,name):
    if (type(nonce)is not str or re.fullmatch('[a-f0-9]{32}',nonce)is None
            or name not in {name for phase in READS for name,_ in phase}|{'end','wire_end','result','result_end'}):
        raise TvWarmPhoneError('tv_three_phase_config_invalid')
    return b'\0JIO-THREE-PHASE-2:'+nonce.encode()+b':'+name.encode()+b'\0'


def completion(nonce,status):
    if type(status)is not int or not 0<=status<=255:raise TvWarmPhoneError('tv_three_phase_config_invalid')
    return marker(nonce,'result')+str(status).encode('ascii')+marker(nonce,'result_end')


def native_tail(nonces,*,raw_phone_image=False,binary_raw_phone=False,task_window_waits=False,standby_window_waits=False,functional_window_waits=False):
    if (type(binary_raw_phone)is not bool or type(task_window_waits)is not bool or type(standby_window_waits)is not bool
            or type(functional_window_waits)is not bool
            or sum((task_window_waits,standby_window_waits,functional_window_waits))>1
            or(binary_raw_phone and(raw_phone_image is not True or task_window_waits or standby_window_waits or functional_window_waits))):
        raise TvWarmPhoneError('tv_three_phase_config_invalid')
    if binary_raw_phone:
        from workers.jio_tv_three_phase_binary import native_tail as binary_tail
        return binary_tail(nonces)
    if type(nonces)is not tuple or len(nonces)!=3 or len(set(nonces))!=3 or type(raw_phone_image)is not bool:
        raise TvWarmPhoneError('tv_three_phase_config_invalid')
    for nonce in nonces:marker(nonce,'end')
    reads_by_phase,greeting,prefix=READS,GREETING,'JIO-THREE-PHASE-2:'
    if raw_phone_image:
        from workers.jio_tv_three_phase_raw import READS as raw_reads,GREETING as raw_greeting
        reads_by_phase,greeting,prefix=raw_reads,raw_greeting,'JIO-THREE-PHASE-3:'
    steps=['set -e',"printf '"+greeting.decode()+"\\n'"]
    for nonce,reads in zip(nonces,reads_by_phase):
        steps.extend(('IFS= read -r request','[ "$request" = "'+nonce+'" ]'))
        body=['set -e']
        for name,command in reads:
            # Raw capture has its own explicit finite command budget. It
            # cannot extend the phase2s, original whole-scene age or default
            # PNG-v2 watchdog. A late complete frame still cannot permit input.
            seconds='1.5'if raw_phone_image and name=='phone_raw'else'1'
            if task_window_waits:seconds='5'if name in{'phone_raw','phone_png'}else'4'
            native_command=' '.join(command)
            if raw_phone_image and name.startswith('window_'):
                # `window -a` also embeds LAST ANR's historic display dump.
                # It can exceed the envelope and duplicate foreground headers.
                # Keep the SAME bounded current policy/display/windows schema,
                # phase timestamp and 1s aggregate watchdog; never parse old ANR
                # facts as current readiness or silently enlarge record limits.
                native_command='sh -c '+shlex.quote(
                    'set -e; dumpsys window policy; dumpsys window displays; dumpsys window windows')
            body.extend(("printf '\\000"+prefix+nonce+':'+name+"\\000'",
                'toybox timeout -s KILL '+seconds+' '+native_command))
        body.append("printf '\\000"+prefix+nonce+":end\\000'")
        bounded='toybox timeout -s KILL '+('8'if task_window_waits else'2')+' sh -c '+shlex.quote('; '.join(body))
        # The pipeline's exit status belongs to base64, NOT the producer.
        # Carry the actual finite producer result INSIDE the compressed frame.
        # A nonzero result NEVER supplies/replaces the missing inner end tag.
        framed='( if '+bounded+'; then native_status=0; else native_status=$?; fi; '
        framed+="printf '\\000"+prefix+nonce+":result\\000%d\\000"+prefix+nonce+":result_end\\000' \"$native_status\" )"
        compression='toybox gzip -1 -c'if raw_phone_image else'toybox gzip -c'
        steps.extend((framed+' | '+compression+' | toybox base64',
            "printf '\\000"+prefix+nonce+":wire_end\\000'"))
    # The opt-in20s scene starts AFTER greeting + a NEW full ownership guard.
    # Keep that still-unconsumed native stream alive through its10s warmup,
    # original20s scene and finite drain margin. Individual native reads,
    # host phases, original scene timestamps and all default modes stay strict.
    lifetime=('35'if functional_window_waits else'30'if task_window_waits else'24'if standby_window_waits else'8')
    return ('shell','-T','-e','none','toybox timeout -s KILL '+lifetime+' sh -c '+shlex.quote('; '.join(steps)))


def decode_wire(payload,nonce,phase):
    try:
        if type(phase)is not int or phase not in(0,1,2):raise ValueError
        tag=marker(nonce,'wire_end')
        if type(payload)is not bytes or not 1<=len(payload)<=WIRE_LIMIT or not payload.endswith(tag):raise ValueError
        encoded=payload[:-len(tag)]
        if re.fullmatch(rb'(?:[A-Za-z0-9+/=]{1,76}\r?\n)+',encoded)is None:raise ValueError
        compressed=base64.b64decode(encoded.replace(b'\r\n',b'\n').replace(b'\n',b''),validate=True)
        decoder=zlib.decompressobj(16+zlib.MAX_WBITS)
        raw=decoder.decompress(compressed,RAW_LIMIT+1)
        if len(raw)>RAW_LIMIT or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:raise ValueError
        result,end=marker(nonce,'result'),marker(nonce,'result_end')
        if raw.count(result)!=1 or raw.count(end)!=1 or not raw.endswith(end):raise ValueError
        boundary=raw.index(result);status=raw[boundary+len(result):-len(end)]
        if re.fullmatch(rb'0|[1-9][0-9]{0,2}',status)is None or int(status)>255:raise ValueError
        if status!=b'0':
            error=TvWarmPhoneError('tv_three_phase_native_failed');error.native_status=int(status)
            raise error
        raw=raw[:boundary]
        names=tuple(name for name,_ in READS[phase])+('end',)
        if any(raw.count(marker(nonce,name))!=1 for name in names):raise ValueError
        values={};cursor=0
        for index,name in enumerate(names):
            tag=marker(nonce,name)
            if not raw.startswith(tag,cursor):raise ValueError
            cursor+=len(tag)
            if name=='end':
                if cursor!=len(raw):raise ValueError
                break
            finish=raw.index(marker(nonce,names[index+1]),cursor);value=raw[cursor:finish];cursor=finish
            limit=MAX_IMAGE if name=='phone_png'else WINDOW_BUNDLE_LIMIT if name.startswith('window_')else 65536
            if not 1<=len(value)<=limit or(name!='phone_png'and b'\0'in value):raise ValueError
            values[name]=value
        if phase==1:return (('phone_png',values['phone_png']),)
        suffix='before'if phase==0 else'after'
        sections=window_sections(values.pop('window_'+suffix))
        values.update({name+'_'+suffix:value for name,value in sections.items()})
        rows=tuple((name,values[name])for name in FACT_NAMES[0 if phase==0 else 1])
        if sum(len(value)for _,value in rows)>MAX_FACTS:raise ValueError
        return rows
    except TvWarmPhoneError as error:
        if error.code=='tv_three_phase_native_failed':raise
        raise TvWarmPhoneError('tv_three_phase_wire_invalid')from None
    except Exception:raise TvWarmPhoneError('tv_three_phase_wire_invalid')from None


def facts(rows,phase,boot,allow_keyboard):
    if (type(phase)is not int or phase not in(0,2)or type(allow_keyboard)is not bool
            or type(rows)is not tuple or tuple(name for name,_ in rows)!=FACT_NAMES[0 if phase==0 else 1]):raise ValueError
    values=dict(rows);suffix='before'if phase==0 else'after'
    if values['boot_'+suffix].decode('ascii').strip().lower()!=boot:raise ValueError
    _exact_foreground(values['foreground_'+suffix]);policy=parse_window_policy(values['policy_'+suffix])
    keyboard=parse_ime_window(values['ime_'+suffix],max_bytes=WINDOW_FACT_LIMIT).visibility
    if (policy.screen_on is not True or policy.keyguard_clear is not True
            or keyboard not in{'hidden','shown'}or(keyboard=='shown'and not allow_keyboard)):raise ValueError
    return policy,keyboard=='shown'


@dataclass(frozen=True)
class ThreePhasePhoneSnapshot:
    binding:object=field(repr=False)
    sequence:int
    started_at:float
    captured_at:float
    admitted_at:float
    phase:int
    rows:tuple=field(repr=False)
    representation:str='native-three-phase-phone-v2'
    keyboard:bool|None=None


class TvThreePhasePhone(TvWarmPhonePair):
    def __init__(self,*,decode_gallery=None,allow_phone_keyboard=False,freshness_policy=None,raw_phone_image=False,
                 binary_raw_phone=False,**options):
        if (type(allow_phone_keyboard)is not bool or type(raw_phone_image)is not bool
                or type(binary_raw_phone)is not bool or(binary_raw_phone and not raw_phone_image)
                or(decode_gallery is not None and not callable(decode_gallery))):
            raise TvWarmPhoneError('tv_three_phase_config_invalid')
        options.setdefault('process_factory',asyncio.create_subprocess_exec)
        super().__init__(**options,compressed=True)
        self._freshness_policy=freshness_policy;self._freshness_seal=seal_freshness(freshness_policy)
        self._nonces=tuple(uuid4().hex for _ in range(3))
        self._gallery=decode_gallery;self._keyboard=allow_phone_keyboard
        self._raw_phone_image=raw_phone_image
        self._binary_raw_phone=binary_raw_phone
        self._samples=[None,None,None];self._seals=[None,None,None];self._before_state=None
        self.controls=None;self._controls_seal=None
        self._frozen=(self._path,self._binding,self._binding.source_session,self._binding.context,
            self._binding.device_id,self._binding.phone_serial,self._binding.boot_id,self._raw_phone_image,self._binary_raw_phone)

    def _identity_same(self):
        return (self._raw_phone_image is self._frozen[-2]and self._binary_raw_phone is self._frozen[-1]
            and (self._path,self._binding,self._binding.source_session,self._binding.context,
            self._binding.device_id,self._binding.phone_serial,self._binding.boot_id,self._raw_phone_image,self._binary_raw_phone)==self._frozen)

    async def _guard(self):
        freshness_limit(self._freshness_policy,self._freshness_seal)
        if not self._identity_same():raise ValueError
        await super()._guard()
        if not self._identity_same():raise ValueError

    def _phase_budget(self):
        maximum=freshness_limit(self._freshness_policy,self._freshness_seal)
        return (20 if type(self._freshness_policy)is TvStandbyFreshnessPolicy else
                10 if type(self._freshness_policy)is TvFunctionalTaskWindowPolicy else min(5,maximum))

    def _greeting_budget(self):
        # Match the already admitted greeting-only bracket. No PRE/image/POST
        # sample exists yet; its original freshness window starts only AFTER
        # the new full authority guard. Legacy/unqualified startup stays 3s.
        maximum = freshness_limit(self._freshness_policy,self._freshness_seal)
        return (10 if type(self._freshness_policy)is TvFunctionalTaskWindowPolicy else
            min(10,maximum) if type(self._freshness_policy)is TvFunctionalFreshnessPolicy else
            5 if type(self._freshness_policy)is TvStandbyFreshnessPolicy else 3)

    def _recent(self,start):
        if self._held or self._local()is not True or not 0<=self._now()-start<=self._phase_budget():
            raise ValueError

    def _command_tail(self):
        maximum=freshness_limit(self._freshness_policy,self._freshness_seal)
        return native_tail(self._nonces,raw_phone_image=self._raw_phone_image,
            binary_raw_phone=self._binary_raw_phone,
            task_window_waits=type(self._freshness_policy)is TvFunctionalTaskWindowPolicy,
            standby_window_waits=type(self._freshness_policy)is TvStandbyFreshnessPolicy,
            functional_window_waits=type(self._freshness_policy)is TvFunctionalFreshnessPolicy and maximum==20)
    def _expected_greeting(self):
        if self._binary_raw_phone:
            from workers.jio_tv_three_phase_binary import GREETING as binary_greeting
            return binary_greeting
        if self._raw_phone_image:
            from workers.jio_tv_three_phase_raw import GREETING as raw_greeting
            return raw_greeting
        return GREETING
    def _wire_limit(self):
        if self._raw_phone_image:
            from workers.jio_tv_three_phase_raw import WIRE_LIMIT as raw_limit
            return raw_limit
        return WIRE_LIMIT

    def _phase_marker(self,nonce,name):
        if self._raw_phone_image:
            from workers.jio_tv_three_phase_raw import marker as raw_marker
            return raw_marker(nonce,name)
        return marker(nonce,name)

    def owns_phase(self,sample):
        return (not self._held and not self._busy and self._entered and self._identity_same()
            and self._sealed(sample))

    def _sealed(self,sample):
        if (type(sample)is not ThreePhasePhoneSnapshot or type(sample.phase)is not int
                or sample.phase not in(0,1,2)):return False
        seal=self._seals[sample.phase]
        signature=(sample.sequence,sample.started_at,sample.captured_at,
            sample.admitted_at,sample.phase,sample.representation,sample.keyboard)
        return (seal is not None and sample is seal[0]and sample.rows is seal[1]
            and sample.binding is self._binding and signature==seal[2]
            and tuple(map(type,signature))==seal[3])

    @staticmethod
    def _control_values(sample):
        return (sample.source_session,sample.context,sample.sequence,sample.started_at,sample.captured_at,
            sample.view.page,sample.view.controls,sample.view.phone_keyboard)

    def _controls_same(self,sample):
        seal=self._controls_seal
        return (seal is not None and type(sample)is PhoneSample and sample is self.controls
            and sample is seal[0]and sample.view is seal[1]and sample.view.controls is seal[2]
            and self._control_values(sample)==seal[3]
            and tuple(map(type,self._control_values(sample)))==seal[4])

    def completed_controls_match(self,sample):
        """Archived exact-completion association, NOT live/input authorization.

        A caller still needs its retained source/session, original whole age,
        prepare watermark and fresh exact job/device fence. No phase is revived.
        """
        image=self._samples[1]
        return (self.drained and self._index==3 and self._identity_same()
            and self._process is not None and self._process.returncode==0
            and all(self._sealed(value)for value in self._samples)
            and self._controls_same(sample)and sample.sequence==image.sequence
            and sample.started_at==image.started_at and sample.captured_at==image.captured_at)

    async def capture(self):
        if not self._entered or self._held or self._index>=3 or self._busy:raise TvWarmPhoneError('tv_three_phase_held')
        self._busy=True;self._idle.clear();phase=self._index;reason='tv_three_phase_authority'
        try:
            start=self._now()
            if start<=self._last_capture:raise ValueError
            async with asyncio.timeout(self._phase_budget()):
                await self._guard();self._recent(start)
                if any(not self._sealed(self._samples[index])for index in range(phase)):raise ValueError
                nonce=self._nonces[phase];reason='tv_three_phase_read_failed'
                self._process.stdin.write(nonce.encode()+b'\n');await self._process.stdin.drain()
                if self._binary_raw_phone and phase==1:
                    from workers.jio_tv_three_phase_binary import read_image
                    rows=await read_image(self._process.stdout,nonce)
                else:
                    payload=await self._process.stdout.readuntil(self._phase_marker(nonce,'wire_end'))
                    reason='tv_three_phase_wire_invalid'
                    decoder=decode_wire
                    if self._raw_phone_image:
                        from workers.jio_tv_three_phase_raw import decode_wire as decoder
                    rows=decoder(payload,nonce,phase)
                captured=self._now();reason='tv_three_phase_state_changed'
                if phase in(0,2):
                    state=facts(rows,phase,self._binding.boot_id,self._keyboard)
                    if phase==0:self._before_state=state
                    elif self._before_state!=state:raise ValueError
                else:
                    reason='tv_three_phase_image_invalid';validate_image(dict(rows)['phone_png'])
                if phase==2:
                    reason='tv_three_phase_exit_unproved';self._process.stdin.close()
                    if await self._process.stdout.read(1)!=b''or await self._process.wait()!=0:raise ValueError
                    if not all(self._sealed(self._samples[index])for index in(0,1)):raise ValueError
                    if sum(len(value)for _,value in self._samples[0].rows+rows)>MAX_FACTS:raise ValueError
                    reason='tv_three_phase_controls_unqualified';image=self._samples[1]
                    png=dict(image.rows)['phone_png']
                    view=(PhoneLauncherView('phone_keyboard',(),True)if state[1]
                        else parse_remote_pixels(png,ime_visible=False))
                    if not state[1]and view.page=='unknown'and self._gallery is not None:
                        view=self._gallery(png)
                        if inspect.isawaitable(view):view=await view
                        if view.page not in{'unknown','apps','jio_apps','installed_apps','jiohome_home','remote_reconnect'}:raise ValueError
                        if(view.page=='jiohome_home'and view.controls!=(('open_remote',(32,264,184,431)),)):
                            raise ValueError
                        if(view.page=='remote_reconnect'and view.controls!=(('try_again',(416,1388,650,1462)),)):
                            raise ValueError
                    if type(view)is not PhoneLauncherView or view.phone_keyboard is not state[1]:raise ValueError
                    # The controls belong to IMAGE phase1, NEVER newer facts2.
                    self.controls=PhoneSample(self._binding.source_session,self._binding.context,
                        image.sequence,image.captured_at,view,started_at=image.started_at)
                    signature=self._control_values(self.controls)
                    self._controls_seal=(self.controls,view,view.controls,signature,tuple(map(type,signature)))
                reason='tv_three_phase_deadline';await self._guard();self._recent(start)
                if any(not self._sealed(self._samples[index])for index in range(phase)):raise ValueError
                if phase==2 and not self._controls_same(self.controls):raise ValueError
                if phase==2:
                    # Own phase remains finite (default2s, explicit at most5s).
                    # Cumulative original facts->POST age follows scene policy.
                    budget=freshness_limit(self._freshness_policy,self._freshness_seal)
                    if (self._held or self._local()is not True
                            or not 0<=self._now()-self._samples[0].started_at<=budget):raise ValueError
                sample=ThreePhasePhoneSnapshot(self._binding,self._sequence_start+phase+1,
                    start,captured,self._now(),phase,rows,
                    representation=('native-three-phase-binary-phone-v4'if self._binary_raw_phone else
                        'native-three-phase-raw-phone-v3'if self._raw_phone_image else'native-three-phase-phone-v2'),
                    keyboard=state[1]if phase in(0,2)else None)
                self._samples[phase]=sample
                signature=(sample.sequence,sample.started_at,sample.captured_at,
                    sample.admitted_at,sample.phase,sample.representation,sample.keyboard)
                self._seals[phase]=(sample,rows,signature,tuple(map(type,signature)))
                self._index+=1;self._last_capture=captured
                return sample
        except BaseException as error:
            if type(error)is TvWarmPhoneError and error.code=='tv_three_phase_native_failed':
                reason='tv_three_phase_native_failed'
            self._held=True;self._seals=[None,None,None];self.controls=None;self._controls_seal=None;await self._drain()
            if not isinstance(error,Exception):raise
            failure=TvWarmPhoneError(reason)
            if reason=='tv_three_phase_native_failed':
                status=BaseException.__dict__['__dict__'].__get__(error).get('native_status')
                if type(status)is int and 1<=status<=255:failure.native_status=status
            raise failure from None
        finally:self._busy=False;self._idle.set()
