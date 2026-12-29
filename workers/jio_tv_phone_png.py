"""Opt-in complete phone PNG plus original before/after native facts.

This protocol does not establish control recognition, freshness or job/input
authority. Callers retain the original2s capture deadline and exact scope.
Incomplete output, native failure without the end marker and oversized facts
cannot be represented as a usable frame.
"""
from io import BytesIO
import re
import shlex
import zlib

from PIL import Image

from workers.jio_tv_phone_batch import READS, native_fact_limit
from workers.jio_tv_phone_return import PhoneReturnError

MAX_IMAGE = 2 * 1024 * 1024
MAX_FACTS = 262144
NAMES = tuple(name for name, _ in READS['before']) + ('phone_png',) + tuple(
    name for name, _ in READS['after']) + ('end',)


def marker(nonce, name):
    if type(nonce) is not str or re.fullmatch('[a-f0-9]{32}', nonce) is None or name not in NAMES:
        raise PhoneReturnError('phone_full_png_config_invalid')
    return b'\0JIO-FULL-PHONE-1:' + nonce.encode() + b':' + name.encode() + b'\0'


def native_png_frame_tail(nonce):
    marker(nonce, 'end')
    steps = ['set -e']
    for name in NAMES:
        steps.append("printf '\\000JIO-FULL-PHONE-1:" + nonce + ':' + name + "\\000'")
        if name == 'end':
            break
        command = ('screencap', '-p') if name == 'phone_png' else dict(
            READS['before'] + READS['after'])[name]
        steps.append('toybox timeout -s KILL 1 ' + ' '.join(command))
    return ('exec-out', 'toybox', 'timeout', '-s', 'KILL', '2', 'sh', '-c', '; '.join(steps))


def native_compressed_png_tail(nonce):
    """Same complete facts/image/markers and bounds, compressed on the wire.

    No partial native result can pass just because the final pipeline gzip
    process exits successfully: the original end marker and every record are
    independently required after exact bounded decompression.
    """
    tail=native_png_frame_tail(nonce)
    script='sh -c '+shlex.quote(tail[-1])+' | toybox gzip -c'
    return (*tail[:-1],script)


class CompressedPhonePngBytes:
    """One exact gzip member, bounded wire and original decoded byte cap."""
    def __init__(self,nonce):
        self.original=PhonePngFrameBytes(nonce)
        self._decoder=zlib.decompressobj(16+zlib.MAX_WBITS)
        self._wire=0;self._closed=False

    def feed(self,chunk):
        try:
            if self._closed or type(chunk)is not bytes:
                raise ValueError
            self._wire+=len(chunk)
            if self._wire>MAX_IMAGE+MAX_FACTS+8192:
                raise ValueError
            room=MAX_IMAGE+MAX_FACTS+4096-len(self.original.data)
            raw=self._decoder.decompress(chunk,room+1)
            self.original.feed(raw)
            if self._decoder.unused_data or self._decoder.unconsumed_tail:
                raise ValueError
        except Exception:
            self._closed=True
            raise PhoneReturnError('phone_full_png_unqualified')from None

    def finish(self):
        try:
            if self._closed or not self._decoder.eof or self._decoder.unused_data or self._decoder.unconsumed_tail:
                raise ValueError
            return self.original.finish()
        except Exception:
            raise PhoneReturnError('phone_full_png_unqualified')from None
        finally:self._closed=True


class PhonePngFrameBytes:
    def __init__(self, nonce):
        marker(nonce, 'end')
        self.nonce = nonce
        self.data = bytearray()

    def feed(self, chunk):
        if type(chunk) is not bytes or len(self.data) + len(chunk) > MAX_IMAGE + MAX_FACTS + 4096:
            raise PhoneReturnError('phone_full_png_unqualified')
        self.data.extend(chunk)

    def finish(self):
        try:
            data, cursor, values = bytes(self.data), 0, {}
            if any(data.count(marker(self.nonce, name)) != 1 for name in NAMES):
                raise ValueError
            for index, name in enumerate(NAMES):
                tag = marker(self.nonce, name)
                if not data.startswith(tag, cursor):
                    raise ValueError
                cursor += len(tag)
                if name == 'end':
                    if cursor != len(data):
                        raise ValueError
                    break
                end = data.index(marker(self.nonce, NAMES[index + 1]), cursor)
                raw = data[cursor:end]
                limit = MAX_IMAGE if name == 'phone_png' else native_fact_limit(name)
                if not 1 <= len(raw) <= limit or (name != 'phone_png' and b'\0' in raw):
                    raise ValueError
                values[name], cursor = raw, end
            png = values.pop('phone_png')
            if sum(map(len, values.values())) > MAX_FACTS:
                raise ValueError
            if (not png.startswith(b'\x89PNG\r\n\x1a\n')
                    or not png.endswith(b'\0\0\0\0IEND\xaeB`\x82')):
                raise ValueError
            with Image.open(BytesIO(png)) as picture:
                if (picture.format != 'PNG' or picture.size != (720, 1600)
                        or picture.mode not in {'RGB', 'RGBA'} or getattr(picture, 'n_frames', 1) != 1):
                    raise ValueError
                picture.verify()
            with Image.open(BytesIO(png)) as picture:
                picture.load()
                if picture.mode == 'RGBA':
                    with picture.getchannel('A') as alpha:
                        if alpha.getextrema() != (255, 255):
                            raise ValueError
                with picture.convert('L') as gray:
                    low, high = gray.getextrema()
                    if low == high:
                        raise ValueError
            return (tuple((name, values[name]) for name, _ in READS['before']), png,
                tuple((name, values[name]) for name, _ in READS['after']))
        except Exception:
            raise PhoneReturnError('phone_full_png_unqualified') from None
