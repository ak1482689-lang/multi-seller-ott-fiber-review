"""Explicit two-phase native visual protocol for one phone/TV/phone scene.

Before: boot/policy/foreground/IME. After: foreground/policy/boot/IME/full PNG.
This is NOT two old seven-field snapshots. No duplicate endpoints or fake
timestamps are synthesized. The first response is provisional until the exact
second response, PNG, EOF/exit and original whole-scene clock are validated.
One finite child and exactly two nonce requests; no native input/retry/reconnect.
"""
import asyncio
import base64
from dataclasses import dataclass,field
import math
import re
import shlex
import zlib
import inspect

from workers.jio_tv_warm_phone import TvWarmPhonePair,TvWarmPhoneError
from workers.jio_tv_phone_batch import WINDOW_FACT_LIMIT
from workers.jio_tv_ime_window import parse_ime_window
from workers.jio_tv_phone_state import parse_window_policy
from workers.jio_tv_passive_phone import _exact_foreground
from workers.jio_tv_phone import PhoneSample
from workers.jio_tv_remote_pixels import parse_remote_pixels
from workers.jio_tv_scene import PhoneEvidence
from workers.jio_tv_phone_png import MAX_IMAGE,MAX_FACTS
from workers.jio_tv_window_bundle import WINDOW_BUNDLE_LIMIT,window_sections
from workers.jio_tv_freshness import qualified_freshness,freshness_limit,TvFunctionalTaskWindowPolicy
from PIL import Image
from io import BytesIO

BEFORE=(('boot_before',('cat','/proc/sys/kernel/random/boot_id')),
    ('policy_before',('dumpsys','window','policy')),
    ('foreground_before',('dumpsys','window','displays')),
    ('ime_before',('dumpsys','window','windows')))
AFTER=(('foreground_after',('dumpsys','window','displays')),
    ('policy_after',('dumpsys','window','policy')),
    ('boot_after',('cat','/proc/sys/kernel/random/boot_id')),
    ('ime_after',('dumpsys','window','windows')),('phone_png',('screencap','-p')))
BUNDLED_BEFORE=(BEFORE[0],('window_before',('dumpsys','window','-a')))
BUNDLED_AFTER=(('window_after',('dumpsys','window','-a')),AFTER[2],AFTER[-1])
RAW_LIMIT=MAX_IMAGE+MAX_FACTS+4096
# Bound the encoded envelope of an ALREADY capped full PNG+facts, not the old
# facts-only stream. Reserve64KiB gzip/framing overhead and both CRLF bytes per
#76-character base64 line. Image2MiB/raw/facts/command/whole2s limits do NOT grow.
_ENCODED_LIMIT=4*((RAW_LIMIT+65536+2)//3)
WIRE_LIMIT=_ENCODED_LIMIT+2*((_ENCODED_LIMIT+75)//76)+256
_PHASE_ERRORS=frozenset({'tv_compact_phone_authority','tv_compact_phone_read_failed',
    'tv_compact_phone_wire_invalid','tv_compact_phone_state_changed',
    'tv_compact_phone_exit_unproved','tv_compact_phone_facts_over_limit',
    'tv_compact_phone_image_invalid','tv_compact_phone_controls_unqualified',
    'tv_compact_phone_deadline'})


def marker(nonce,name):
    if (type(nonce)is not str or re.fullmatch('[a-f0-9]{32}',nonce)is None
            or name not in {k for k,_ in BEFORE+AFTER+BUNDLED_BEFORE+BUNDLED_AFTER}|{'end','wire_end'}):
        raise TvWarmPhoneError('tv_warm_phone_config_invalid')
    return b'\0JIO-COMPACT-VISUAL-1:'+nonce.encode()+b':'+name.encode()+b'\0'


def native_compact_tail(nonces,*,window_bundle=False,task_window_waits=False):
    if (type(nonces)is not tuple or len(nonces)!=2 or nonces[0]==nonces[1]
            or type(window_bundle)is not bool or type(task_window_waits)is not bool):
        raise TvWarmPhoneError('tv_warm_phone_config_invalid')
    greeting='JIO-COMPACT-BUNDLED-WINDOW-GZIP64-2'if window_bundle else'JIO-COMPACT-VISUAL-GZIP64-1'
    steps=['set -e',"printf '"+greeting+"\\n'"]
    for nonce,reads in zip(nonces,(BUNDLED_BEFORE,BUNDLED_AFTER)if window_bundle else(BEFORE,AFTER)):
        marker(nonce,'end')
        steps.extend(('IFS= read -r request','[ "$request" = "'+nonce+'" ]'))
        body=['set -e']
        for name,command in reads:
            body.append("printf '\\000JIO-COMPACT-VISUAL-1:"+nonce+':'+name+"\\000'")
            seconds=('5'if name=='phone_png'else'4')if task_window_waits else'1'
            body.append('toybox timeout -s KILL '+seconds+' '+' '.join(command))
        body.append("printf '\\000JIO-COMPACT-VISUAL-1:"+nonce+":end\\000'")
        bounded='toybox timeout -s KILL '+('8'if task_window_waits else'2')+' sh -c '+shlex.quote('; '.join(body))
        steps.append(bounded+' | toybox gzip -c | toybox base64')
        steps.append("printf '\\000JIO-COMPACT-VISUAL-1:"+nonce+":wire_end\\000'")
    return ('shell','-T','-e','none','toybox timeout -s KILL '+('30'if task_window_waits else'8')+' sh -c '+shlex.quote('; '.join(steps)))


def decode_wire(payload,nonce,phase,*,window_bundle=False):
    try:
        if type(phase)is not int or phase not in(0,1)or type(window_bundle)is not bool:raise ValueError
        reads=((BUNDLED_BEFORE,BUNDLED_AFTER)if window_bundle else(BEFORE,AFTER))[phase]
        end=marker(nonce,'wire_end')
        if type(payload)is not bytes or not payload.endswith(end)or not 1<=len(payload)<=WIRE_LIMIT:
            raise ValueError
        encoded=payload[:-len(end)]
        if re.fullmatch(rb'(?:[A-Za-z0-9+/=]{1,76}\r?\n)+',encoded)is None:
            raise ValueError
        compressed=base64.b64decode(encoded.replace(b'\r\n',b'\n').replace(b'\n',b''),validate=True)
        decoder=zlib.decompressobj(16+zlib.MAX_WBITS)
        raw=decoder.decompress(compressed,RAW_LIMIT+1)
        if len(raw)>RAW_LIMIT or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
            raise ValueError
        names=tuple(name for name,_ in reads)+('end',)
        if any(raw.count(marker(nonce,name))!=1 for name in names):raise ValueError
        cursor=0;values=[];total=0
        for index,name in enumerate(names):
            tag=marker(nonce,name)
            if not raw.startswith(tag,cursor):raise ValueError
            cursor+=len(tag)
            if name=='end':
                if cursor!=len(raw):raise ValueError
                break
            finish=raw.index(marker(nonce,names[index+1]),cursor)
            value=raw[cursor:finish];cursor=finish
            limit=(MAX_IMAGE if name=='phone_png'else WINDOW_BUNDLE_LIMIT if name.startswith('window_')
                else WINDOW_FACT_LIMIT if name.startswith('ime_')else 65536)
            if not 1<=len(value)<=limit or(name!='phone_png'and b'\0'in value):raise ValueError
            if name!='phone_png':total+=len(value)
            if total>MAX_FACTS:raise ValueError
            values.append((name,value))
        if window_bundle:
            # Extract actual disjoint sections from this ONE native read. This
            # is not a repeated snapshot or manufactured pre/post endpoint.
            selected=dict(values);suffix='before'if phase==0 else'after'
            sections=window_sections(selected.pop('window_'+suffix))
            selected.update({name+'_'+suffix:value for name,value in sections.items()})
            values=tuple((name,selected[name])for name,_ in(BEFORE,AFTER)[phase])
            if sum(len(v)for k,v in values if k!='phone_png')>MAX_FACTS:raise ValueError
        return tuple(values)
    except Exception:
        raise TvWarmPhoneError()from None


def phase_keyboard(rows,phase):
    if type(phase)is not int or phase not in(0,1):raise ValueError
    suffix='before'if phase==0 else'after'
    visibility=parse_ime_window(dict(rows)['ime_'+suffix],max_bytes=WINDOW_FACT_LIMIT).visibility
    if visibility not in {'hidden','shown'}:raise ValueError
    return visibility=='shown'


def validate_phase(rows,phase,boot,*,allow_phone_keyboard=False):
    if type(allow_phone_keyboard)is not bool:raise ValueError
    names=tuple(name for name,_ in (BEFORE,AFTER)[phase])
    if type(rows)is not tuple or tuple(k for k,_ in rows)!=names:raise ValueError
    values=dict(rows);suffix='before'if phase==0 else'after'
    if values['boot_'+suffix].decode('ascii').strip().lower()!=boot:raise ValueError
    _exact_foreground(values['foreground_'+suffix])
    policy=parse_window_policy(values['policy_'+suffix])
    if policy.screen_on is not True or policy.keyguard_clear is not True:raise ValueError
    if phase_keyboard(rows,phase)and not allow_phone_keyboard:raise ValueError
    return policy


def validate_image(png):
    if not png.endswith(b'\0\0\0\0IEND\xaeB`\x82'):raise ValueError
    with Image.open(BytesIO(png))as image:
        if (image.format!='PNG'or image.size!=(720,1600)or image.mode not in {'RGB','RGBA'}
                or getattr(image,'n_frames',1)!=1):raise ValueError
        image.verify()
    with Image.open(BytesIO(png))as image:
        image.load()
        if image.mode=='RGBA':
            with image.getchannel('A')as alpha:
                if alpha.getextrema()!=(255,255):raise ValueError
        with image.convert('L')as gray:
            if len(set(gray.getextrema()))!=2:raise ValueError


@dataclass(frozen=True)
class CompactVisualSnapshot:
    binding:object=field(repr=False)
    sequence:int
    started_at:float
    captured_at:float
    admitted_at:float
    phase:int
    rows:tuple=field(repr=False)
    representation:str='separate-window-reads-v1'


class TvCompactVisualPair(TvWarmPhonePair):
    def __init__(self,*,decode_gallery=None,compressed=True,window_bundle=False,allow_phone_keyboard=False,
                 freshness_policy=None,qualification_id=None,**options):
        if (type(compressed)is not bool or type(window_bundle)is not bool
                or type(allow_phone_keyboard)is not bool
                or(decode_gallery is not None and not callable(decode_gallery))):raise TvWarmPhoneError()
        options.setdefault('process_factory',asyncio.create_subprocess_exec)
        super().__init__(**options,compressed=True)
        self.controls=None;self._before=None;self._decode_gallery=decode_gallery
        self._window_bundle=window_bundle
        self._allow_phone_keyboard=allow_phone_keyboard
        self._validated_phase=None
        self._controls_policy=freshness_policy
        self._controls_qualification=qualification_id
        self._controls_seal=qualified_freshness(freshness_policy,qualification_id)

    def freshness_seconds(self):
        return freshness_limit(self._controls_policy,self._controls_seal,
            qualification_id=self._controls_qualification)

    def _phase_budget(self):
        self.freshness_seconds()  # Reject changed/foreign policy BEFORE command generation.
        return 10 if type(self._controls_policy)is TvFunctionalTaskWindowPolicy else min(5,self.freshness_seconds())

    def _recent(self,start):
        if self._held or self._local()is not True or not 0<=self._now()-start<=self.freshness_seconds():
            raise ValueError

    def owns_validated_phase(self,sample):
        """Exact last immutable phase, not cached readiness or input authority.

        Only capture() records this after complete raw validation and final
        authority. Another value-equal object, changed field/row tuple, old
        phase, pending read, failure or closed reader cannot reuse it.
        """
        saved=self._validated_phase
        if (saved is None or self._held or self._busy or not self._entered
                or type(sample)is not CompactVisualSnapshot or sample is not saved[0]
                or sample.rows is not saved[1] or sample.binding is not self._binding):
            return False
        return ((sample.sequence,sample.started_at,sample.captured_at,sample.admitted_at,
                 sample.phase,sample.representation)==saved[2]
                and sample.phase==self._index-1)

    def _command_tail(self):
        self.freshness_seconds()
        return native_compact_tail(self._nonces,window_bundle=self._window_bundle,
            task_window_waits=type(self._controls_policy)is TvFunctionalTaskWindowPolicy)
    def _expected_greeting(self):
        return b'JIO-COMPACT-BUNDLED-WINDOW-GZIP64-2'if self._window_bundle else b'JIO-COMPACT-VISUAL-GZIP64-1'

    def _wire_limit(self):return WIRE_LIMIT

    async def capture(self):
        if not self._entered or self._held or self._index>=2 or self._busy:raise TvWarmPhoneError()
        self._validated_phase=None
        self._busy=True;self._idle.clear()
        phase='tv_compact_phone_authority'
        try:
            start=self._now()
            if start<=self._last_capture:raise ValueError
            # The explicit standalone control policy must not fall back to a
            # hidden2s host/read TTL after a qualified TV scene. IO remains
            # finite. Only explicit private task-window mode also qualifies
            # longer device read watchdogs; all original/default modes match.
            async with asyncio.timeout(self._phase_budget()):
                await self._guard();self._recent(start)
                nonce=self._nonces[self._index]
                phase='tv_compact_phone_read_failed'
                self._process.stdin.write(nonce.encode()+b'\n');await self._process.stdin.drain()
                payload=await self._process.stdout.readuntil(marker(nonce,'wire_end'))
                phase='tv_compact_phone_wire_invalid'
                rows=decode_wire(payload,nonce,self._index,window_bundle=self._window_bundle)
                phase='tv_compact_phone_state_changed'
                policy=validate_phase(rows,self._index,self._binding.boot_id,
                    allow_phone_keyboard=self._allow_phone_keyboard)
                captured=self._now()
                if self._index==0:
                    self._before=(rows,policy)
                else:
                    phase='tv_compact_phone_exit_unproved'
                    self._process.stdin.close()
                    if await self._process.stdout.read(1)!=b''or await self._process.wait()!=0:raise ValueError
                    if (self._before is None or self._before[1]!=policy
                            or phase_keyboard(self._before[0],0)is not phase_keyboard(rows,1)):raise ValueError
                    phase='tv_compact_phone_facts_over_limit'
                    if sum(len(v)for k,v in self._before[0]+rows if k!='phone_png')>MAX_FACTS:raise ValueError
                    phase='tv_compact_phone_image_invalid'
                    png=dict(rows)['phone_png'];validate_image(png)
                    phase='tv_compact_phone_controls_unqualified'
                    from workers.jio_tv_phone import PhoneLauncherView
                    keyboard=phase_keyboard(rows,1)
                    # Explicit native IME evidence is not Remote/layout proof.
                    # Keep controls empty; only the separately guarded Android
                    # Back port may act on this observation.
                    view=(PhoneLauncherView('phone_keyboard',(),True)if keyboard
                        else parse_remote_pixels(png,ime_visible=False))
                    if not keyboard and view.page=='unknown'and self._decode_gallery is not None:
                        view=self._decode_gallery(png)
                        if inspect.isawaitable(view):view=await view
                        if view.page not in {'unknown','apps','jio_apps','installed_apps'}:raise ValueError
                    if type(view)is not PhoneLauncherView:raise ValueError
                    self.controls=PhoneSample(self._binding.source_session,self._binding.context,
                        self._sequence_start+2,captured,view,started_at=start)
                phase='tv_compact_phone_deadline'
                await self._guard();self._recent(start)
                admitted=self._now()
                sample=CompactVisualSnapshot(self._binding,self._sequence_start+self._index+1,
                    start,captured,admitted,self._index,rows,
                    'bundled-window-sections-v2'if self._window_bundle else'separate-window-reads-v1')
                self._index+=1;self._last_capture=captured
                self._validated_phase=(sample,rows,(sample.sequence,sample.started_at,sample.captured_at,
                    sample.admitted_at,sample.phase,sample.representation))
                return sample
        except BaseException as error:
            self._validated_phase=None
            self._held=True;await self._drain()
            if isinstance(error,asyncio.CancelledError):raise
            if not isinstance(error,Exception):raise
            raise TvWarmPhoneError(phase)from None
        finally:self._busy=False;self._idle.set()


class TvCompactVisualAdapter:
    def __init__(self,*,reader,binding,schema_guard,clock):
        if (type(reader)is not TvCompactVisualPair or reader._binding!=binding
                or reader._clock is not clock or not callable(schema_guard)):raise TvWarmPhoneError()
        self._reader,self._binding,self._guard,self._clock=reader,binding,schema_guard,clock
        self._last=reader._sequence_start;self._held=self._busy=False

    async def read(self,*,after):
        if self._busy or self._held:raise TvWarmPhoneError()
        self._busy=True
        try:
            if self._held or self._guard()is not True:raise ValueError
            value=await self._reader.capture();now=self._clock()
            if (self._held or type(value)is not CompactVisualSnapshot or value.binding!=self._binding
                    or value.representation!=('bundled-window-sections-v2'if self._reader._window_bundle else'separate-window-reads-v1')
                    or self._guard()is not True or value.sequence<=self._last
                    or not all(type(x)in(int,float)and math.isfinite(x)for x in(after,value.started_at,value.captured_at,value.admitted_at,now))
                    or not after<value.started_at<=value.captured_at<=value.admitted_at<=now
                    or now-value.started_at>self._reader.freshness_seconds()):raise ValueError
            if self._reader.owns_validated_phase(value)is not True:raise ValueError
            self._last=value.sequence
            return PhoneEvidence(self._binding.source_session,self._binding.context,value.sequence,
                value.started_at,value.admitted_at,True,True,phase_keyboard(value.rows,value.phase))
        except BaseException as error:
            self._held=True
            if not isinstance(error,Exception):raise
            if type(error)is TvWarmPhoneError and error.code in _PHASE_ERRORS:
                raise TvWarmPhoneError(error.code)from None
            raise TvWarmPhoneError()from None
        finally:self._busy=False


async def read_bundled_controls(reader, *, after):
    """One standalone phone control sample from a fully owned two-phase pair.

    No TV read/scene is manufactured here. The original first-phase START,
    increasing final sequence and original full-PNG endpoint are preserved;
    the whole qualified age includes both native phases AND child drain.
    Default remains2s; a sealed explicit policy never renews the first start.
    An explicit bundle reader is single-use and remains held after return.
    """
    if (type(reader)is not TvCompactVisualPair or reader._window_bundle is not True
            or reader._entered or reader._held or type(after)not in(float,int)
            or not math.isfinite(after)or after>reader._now()):
        raise TvWarmPhoneError('tv_compact_phone_controls_unqualified')
    async with reader:
        first=await reader.capture()
        if not after<first.started_at:
            raise TvWarmPhoneError('tv_compact_phone_controls_unqualified')
        following=await reader.capture()
        controls=reader.controls
    # __aexit__ deliberately holds the consumed reader. Recheck exact external
    # authority/local identity, NOT reader._guard() which now denies all reuse.
    if (reader.drained is not True or reader._local()is not True
            or await reader._authority()is not True or reader._local()is not True):
        raise TvWarmPhoneError('tv_compact_phone_controls_unqualified')
    now=reader._now()
    if (type(first)is not CompactVisualSnapshot or type(following)is not CompactVisualSnapshot
            or first.phase!=0 or following.phase!=1 or first.binding!=reader._binding
            or following.binding!=reader._binding or first.sequence!=reader._sequence_start+1
            or following.sequence!=reader._sequence_start+2
            or first.representation!=following.representation or following.representation!='bundled-window-sections-v2'
            or type(controls)is not PhoneSample or controls.sequence!=following.sequence
            or controls.source_session!=reader._binding.source_session or controls.context!=reader._binding.context
            or controls.started_at!=following.started_at or controls.captured_at!=following.captured_at
            or not after<first.started_at<=first.captured_at<=first.admitted_at<following.started_at
                <=following.captured_at<=following.admitted_at<=now
            or now-first.started_at>reader.freshness_seconds()):
        raise TvWarmPhoneError('tv_compact_phone_controls_unqualified')
    return PhoneSample(controls.source_session,controls.context,controls.sequence,
        following.admitted_at,controls.view,started_at=first.started_at)
