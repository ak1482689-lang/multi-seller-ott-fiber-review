"""Unused explicit v4 full raw image transport, no phone gzip/base64 for image.

Facts retain their original v3 codec. Image is exactly one measured full opaque
720x1600 RGBA/sRGB frame, never a crop/resize. All native, phase, scene, ownership,
nonce, exit and post-fact requirements stay with the original producer.
"""
import re
import shlex
import struct

from workers.jio_tv_phone_batch import RawPhoneImageBytes
from workers.jio_tv_three_phase_raw import IMAGE_BYTES,READS,marker as fact_marker
from workers.jio_tv_warm_phone import TvWarmPhoneError

GREETING=b'JIO-THREE-PHASE-BINARY-RAW-4'


def marker(nonce,name):
    if (type(nonce)is not str or re.fullmatch('[a-f0-9]{32}',nonce)is None
            or name not in {'phone_raw','end','result','result_end','wire_end'}):
        raise TvWarmPhoneError('tv_three_phase_config_invalid')
    return b'\0JIO-THREE-PHASE-BINARY-4:'+nonce.encode()+b':'+name.encode()+b'\0'


def native_tail(nonces):
    if type(nonces)is not tuple or len(nonces)!=3 or len(set(nonces))!=3:
        raise TvWarmPhoneError('tv_three_phase_config_invalid')
    for nonce in nonces:marker(nonce,'end')
    steps=['set -e',"printf '"+GREETING.decode()+"\\n'"]
    for phase,(nonce,reads)in enumerate(zip(nonces,READS)):
        steps.extend(('IFS= read -r request','[ "$request" = "'+nonce+'" ]'))
        prefix='JIO-THREE-PHASE-BINARY-4:'if phase==1 else'JIO-THREE-PHASE-3:'
        body=['set -e']
        for name,command in reads:
            body.extend(("printf '\\000"+prefix+nonce+':'+name+"\\000'",
                'toybox timeout -s KILL '+('1.5'if name=='phone_raw'else'1')+' '+' '.join(command)))
        body.append("printf '\\000"+prefix+nonce+":end\\000'")
        bounded='toybox timeout -s KILL 2 sh -c '+shlex.quote('; '.join(body))
        framed='( if '+bounded+'; then native_status=0; else native_status=$?; fi; '
        framed+="printf '\\000"+prefix+nonce+":result\\000%d\\000"+prefix+nonce+":result_end\\000' \"$native_status\" )"
        # Only facts use gzip/base64. The full raw image is length-framed below.
        steps.append(framed if phase==1 else framed+' | toybox gzip -1 -c | toybox base64')
        steps.append("printf '\\000"+prefix+nonce+":wire_end\\000'")
    return ('shell','-T','-e','none','toybox timeout -s KILL 8 sh -c '+shlex.quote('; '.join(steps)))


async def read_image(stream,nonce):
    """Read exact lengths, then a tiny exact suffix; never scan raw pixels.

    Caller owns the original2s phase watchdog and drain. An incomplete/native-
    failed image cannot be admitted by a later marker or newer post-facts.
    Extra wire data is refused by the next exact phase/EOF boundary.
    """
    try:
        prefix=marker(nonce,'phone_raw')
        if await stream.readexactly(len(prefix))!=prefix:raise ValueError
        header=await stream.readexactly(16)
        if struct.unpack('<IIII',header)!=(720,1600,1,1):raise ValueError
        pixels=await stream.readexactly(IMAGE_BYTES-16)
        beginning=marker(nonce,'end')+marker(nonce,'result')
        if await stream.readexactly(len(beginning))!=beginning:raise ValueError
        # Bounded decimal status, rather than unbounded readuntil on raw input.
        digits=bytearray()
        for _ in range(4):
            value=await stream.readexactly(1)
            if value==b'\0':break
            if not b'0'<=value<=b'9':raise ValueError
            digits.extend(value)
        else:raise ValueError
        if re.fullmatch(rb'0|[1-9][0-9]{0,2}',digits)is None or int(digits)>255:raise ValueError
        suffix=marker(nonce,'result_end')[1:]+marker(nonce,'wire_end')
        if await stream.readexactly(len(suffix))!=suffix:raise ValueError
        if digits!=b'0':
            error=TvWarmPhoneError('tv_three_phase_native_failed');error.native_status=int(digits)
            raise error
        collector=RawPhoneImageBytes();collector.feed(header+pixels);png=collector.finish()
        from workers.jio_tv_compact_visual import validate_image
        validate_image(png)
        return (('phone_png',png),)
    except TvWarmPhoneError as error:
        if error.code=='tv_three_phase_native_failed':raise
        raise TvWarmPhoneError('tv_three_phase_wire_invalid')from None
    except Exception:raise TvWarmPhoneError('tv_three_phase_wire_invalid')from None
