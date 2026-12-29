"""Explicit raw-image v3 codec; exact observed full phone, never a crop.

Move PNG encoding off the Android phone. Facts keep their native1s watchdog;
raw screenshot has an explicit1.5s watchdog inside the unchanged2s phase.
Original whole-scene age and image timestamps do not grow. Admission is opt-in; the
default PNG-v2 reader never accepts this distinct protocol. This codec is not
source liveness, phone ownership, an input grant, or a fallback after failure.
"""
import base64
import re
import zlib

from workers.jio_tv_phone_batch import RawPhoneImageBytes
from workers.jio_tv_phone_png import MAX_FACTS
from workers.jio_tv_window_bundle import WINDOW_BUNDLE_LIMIT,window_sections
from workers.jio_tv_warm_phone import TvWarmPhoneError

GREETING=b'JIO-THREE-PHASE-RAW-GZIP64-3'
IMAGE_BYTES=4608016
RAW_LIMIT=IMAGE_BYTES+4096
_ENCODED=4*((RAW_LIMIT+65536+2)//3)
WIRE_LIMIT=_ENCODED+2*((_ENCODED+75)//76)+256
READS=((('boot_before',('cat','/proc/sys/kernel/random/boot_id')),
        ('window_before',('dumpsys','window','-a'))),
    (('phone_raw',('screencap',)),),
    (('window_after',('dumpsys','window','-a')),
        ('boot_after',('cat','/proc/sys/kernel/random/boot_id'))))


def marker(nonce,name):
    if (type(nonce)is not str or re.fullmatch('[a-f0-9]{32}',nonce)is None
            or name not in {name for reads in READS for name,_ in reads}
                |{'end','wire_end','result','result_end'}):
        raise TvWarmPhoneError('tv_three_phase_config_invalid')
    return b'\0JIO-THREE-PHASE-3:'+nonce.encode()+b':'+name.encode()+b'\0'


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
        raw=raw[:boundary];names=tuple(name for name,_ in READS[phase])+('end',)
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
            limit=IMAGE_BYTES if name=='phone_raw'else WINDOW_BUNDLE_LIMIT if name.startswith('window_')else 65536
            if not 1<=len(value)<=limit or(name!='phone_raw'and b'\0'in value):raise ValueError
            values[name]=value
        if phase==1:
            collector=RawPhoneImageBytes();collector.feed(values['phone_raw']);png=collector.finish()
            from workers.jio_tv_compact_visual import validate_image
            validate_image(png)
            return (('phone_png',png),)
        suffix='before'if phase==0 else'after'
        sections=window_sections(values.pop('window_'+suffix))
        values.update({name+'_'+suffix:value for name,value in sections.items()})
        from workers.jio_tv_three_phase_phone import FACT_NAMES
        rows=tuple((name,values[name])for name in FACT_NAMES[0 if phase==0 else 1])
        if sum(len(value)for _,value in rows)>MAX_FACTS:raise ValueError
        return rows
    except TvWarmPhoneError as error:
        if error.code=='tv_three_phase_native_failed':raise
        raise TvWarmPhoneError('tv_three_phase_wire_invalid')from None
    except Exception:raise TvWarmPhoneError('tv_three_phase_wire_invalid')from None
