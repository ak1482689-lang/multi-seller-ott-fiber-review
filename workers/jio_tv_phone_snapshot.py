"""One finite read-only PHONE-gallery bracket, not an input authorization.

All seven native facts surround the actual header capture on the device.
OCR runs only after complete response/exit; the ORIGINAL whole acquisition
still includes OCR and final ownership checks. No fabricated per-read times.
"""
from workers.jio_tv_phone_batch import READS,RawPhoneHeaderBytes,_scope,_tag
from workers.jio_tv_phone_return import PhoneReturnError

_IMAGE_BYTES=521296
_MAXIMUM=_IMAGE_BYTES+262144+4096


def native_snapshot_tail(nonce):
    _scope('before',nonce)
    steps=['set -e']
    def tag(name):steps.append("printf '\\000"+_tag(nonce,name).decode('ascii')+"\\000'")
    for name,command in READS['before']:
        tag(name);steps.append('toybox timeout -s KILL 1 '+' '.join(command))
    tag('phone_header')
    steps.append('screencap | head -c 521296')
    for name,command in READS['after']:
        tag(name);steps.append('toybox timeout -s KILL 1 '+' '.join(command))
    tag('end')
    # The ADB client quotes each exec-out argument. Do not quote the script
    # a second time or interpolate any serial/device/customer data into it.
    return ('exec-out','toybox','timeout','-s','KILL','2','sh','-c','; '.join(steps))


class NativeSnapshotBytes:
    """Exact nonce/order/text bounds + fixed-size binary image + exact EOF.

    Binary pixels are NEVER split on text delimiters. This is a separate
    bounded image/native envelope, not an expansion of the raw-text API.
    The returned values still need native-state/source/fence/freshness checks.
    """
    def __init__(self,nonce):
        _scope('before',nonce);self._nonce=nonce;self._data=bytearray()

    def feed(self,chunk):
        if type(chunk) is not bytes or len(self._data)+len(chunk)>_MAXIMUM:
            raise PhoneReturnError('phone_snapshot_output_unqualified')
        self._data.extend(chunk)

    def finish(self):
        raw=bytes(self._data);cursor=0;total=0
        def tag(name):
            nonlocal cursor
            expected=b'\0'+_tag(self._nonce,name)+b'\0'
            if not raw.startswith(expected,cursor):
                raise PhoneReturnError('phone_snapshot_output_unqualified')
            cursor+=len(expected)
        def facts(role):
            nonlocal cursor,total
            values=[]
            for name,_ in READS[role]:
                tag(name)
                end=raw.find(b'\0',cursor)
                if not cursor<end<=cursor+65536:
                    raise PhoneReturnError('phone_snapshot_output_unqualified')
                value=raw[cursor:end];cursor=end;total+=len(value)
                if total>262144:raise PhoneReturnError('phone_snapshot_output_unqualified')
                values.append((name,value))
            return tuple(values)
        before=facts('before');tag('phone_header')
        image=RawPhoneHeaderBytes();image.feed(raw[cursor:cursor+_IMAGE_BYTES])
        png=image.finish();cursor+=_IMAGE_BYTES
        after=facts('after');tag('end')
        if cursor!=len(raw):raise PhoneReturnError('phone_snapshot_output_unqualified')
        return before,png,after
