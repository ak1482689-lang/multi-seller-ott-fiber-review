"""Explicit PHONE-gallery recovery; never Android/TV Back or input authority.

Native producer/fence/foreground/IME qualification belongs to the caller.
This controller only taps the demonstrated upper-left PHONE gallery arrow,
at most twice. Unknown pages require read-only remote verification, not a tap.
No TV navigation, number entry, OTP or order operation exists in this module.
"""
from dataclasses import dataclass,field
from io import BytesIO
import math
import time

from workers.jio_tv_observer import TvWord
from workers.jio_tv_phone import PhoneLauncherView


class PhoneReturnError(RuntimeError):
    def __init__(self,code='phone_return_held'):
        self.code=code
        super().__init__(code)


class PhonePngBytes:
    """Separate bounded image collector; never expands the 64KiB text API."""
    def __init__(self):self._data=bytearray()
    def feed(self,chunk):
        if type(chunk) is not bytes or len(self._data)+len(chunk)>6*1024*1024:
            raise PhoneReturnError('phone_return_image_unqualified')
        self._data.extend(chunk)
    def finish(self):
        raw=bytes(self._data)
        if not raw.startswith(b'\x89PNG\r\n\x1a\n'):
            raise PhoneReturnError('phone_return_image_unqualified')
        return raw


def phone_header_canvas(png):
    """Explicit PHONE-only OCR canvas; no scaling or TV-layout admission."""
    from PIL import Image
    try:
        if type(png) is not bytes or not 8<=len(png)<=6*1024*1024:raise ValueError
        with Image.open(BytesIO(png)) as source:
            if source.format!='PNG' or source.size not in {(720,1600),(720,181)}:raise ValueError
            with Image.new('RGB',(1280,720),'white') as canvas:
                # Keep ONLY the public title at ORIGINAL phone coordinates.
                # The chevron can be mistaken for text and skew Windows OCR;
                # validate its untouched pixels separately in the parser.
                with source.crop((110,90,425,180)).convert('RGB') as header:
                    canvas.paste(header,(110,90))
                with BytesIO() as output:
                    canvas.save(output,'PNG');return output.getvalue()
    except (ValueError,TypeError,OSError):
        raise PhoneReturnError('phone_return_image_unqualified') from None


def parse_phone_gallery(png,words):
    """Only exact720x1600 public header/arrow; not a native readiness claim."""
    return _parse_gallery_pixels(png,words,(720,1600))


def parse_phone_gallery_header(png,words):
    """Explicit top181 PHONE rows, never a fabricated complete screenshot."""
    return _parse_gallery_pixels(png,words,(720,181))


def _parse_gallery_pixels(png,words,size):
    unknown=PhoneLauncherView()
    try:
        from PIL import Image
        if type(png) is not bytes or not 8<=len(png)<=6*1024*1024:return unknown
        if not isinstance(words,(tuple,list)) or len(words)>1024:return unknown
        for word in words:
            if (type(word) is not TvWord or type(word.text) is not str or len(word.text)>2048
                    or any(type(v) not in (int,float) or not math.isfinite(v) for v in (word.x,word.y,word.width,word.height))
                    or word.x<0 or word.y<0 or word.width<=0 or word.height<=0
                    or word.x+word.width>1280 or word.y+word.height>720):return unknown
        title=' '.join(w.text.casefold() for w in words if 110<=w.x and 90<=w.y
            and w.x+w.width<=425 and w.y+w.height<=180)
        title=' '.join(title.split())
        if title not in {'apps','jio apps'}:return unknown
        with Image.open(BytesIO(png)) as source:
            if source.format!='PNG' or source.size!=size:return unknown
            with source.convert('RGB') as picture:
                if any(min(picture.getpixel(p))<245 for p in [(110,95),(400,95),(650,95),(110,180),(400,180),(650,180)]):return unknown
                dark=[(x,y) for y in range(111,159) for x in range(48,96)
                    if max(picture.getpixel((x,y)))<80]
                if not 80<=len(dark)<=220 or len({y for x,y in dark})<26:return unknown
                left,top,right,bottom=min(x for x,y in dark),min(y for x,y in dark),max(x for x,y in dark),max(y for x,y in dark)
                if not (60<=left<=67 and 116<=top<=124 and 77<=right<=83 and 146<=bottom<=154):return unknown
        return PhoneLauncherView('jio_apps' if title=='jio apps' else 'apps',(('upper_back',(48,111,96,159)),),None)
    except (ValueError,TypeError,OSError,IndexError):return unknown


@dataclass(frozen=True)
class PhoneGalleryObservation:
    source_session:str=field(repr=False)
    context:str=field(repr=False)
    sequence:int
    started_at:float
    observed_at:float
    view:PhoneLauncherView
    image_hash:str=field(repr=False)


class PhoneGalleryReturn:
    def __init__(self,*,observe,tap,verify_remote,guard,record,source_session,context,clock=time.perf_counter):
        if (any(not callable(p) for p in (observe,tap,verify_remote,guard,record,clock))
                or any(type(v) is not str or not 1<=len(v)<=160 for v in (source_session,context))):
            raise PhoneReturnError('phone_return_config_invalid')
        self._observe,self._tap,self._verify_remote=observe,tap,verify_remote
        self._guard,self._record,self._clock=guard,record,clock
        self._source,self._context=source_session,context
        self._used=self._busy=False;self._last=0

    def _owned(self):
        if self._guard() is not True:raise PhoneReturnError('phone_return_unowned')

    def _recent(self,value):
        now=self._clock()
        if (any(type(x) not in (int,float) or not math.isfinite(x) for x in (now,value.started_at,value.observed_at))
                or not value.started_at<=value.observed_at<=now or now-value.started_at>2):
            raise PhoneReturnError('phone_return_stale')

    async def _read(self,after):
        self._owned();value=await self._observe(after=after);self._owned()
        if (type(value) is not PhoneGalleryObservation or value.source_session!=self._source
                or value.context!=self._context or type(value.sequence) is not int or value.sequence<=self._last
                or type(value.view) is not PhoneLauncherView
                or type(value.image_hash) is not str or len(value.image_hash)!=64
                or any(c not in '0123456789abcdef' for c in value.image_hash)):
            raise PhoneReturnError('phone_return_observation_unqualified')
        self._recent(value)
        if value.started_at<=after:raise PhoneReturnError('phone_return_stale')
        self._last=value.sequence;return value

    async def restore(self,*,after):
        if self._used or self._busy:raise PhoneReturnError('phone_return_held')
        self._used=self._busy=True
        try:
            if type(after) not in (int,float) or not math.isfinite(after):
                raise PhoneReturnError('phone_return_watermark_invalid')
            value=await self._read(after)
            for step in range(2):
                if value.view.page=='unknown':
                    self._owned()
                    if await self._verify_remote() is True:
                        return 'phone_remote_observed_not_input_clearance'
                    raise PhoneReturnError('phone_return_destination_unconfirmed')
                if value.view.page not in {'jio_apps','apps'} or value.view.controls!=(('upper_back',(48,111,96,159)),):
                    raise PhoneReturnError('phone_return_wrong_control')
                before_page=value.view.page
                self._owned();self._recent(value)
                self._record(step+1,before_page,'intent_before_tap')
                dispatched=False
                def before_dispatch():
                    nonlocal dispatched
                    if dispatched:raise PhoneReturnError('phone_return_duplicate_dispatch')
                    self._owned();self._recent(value);dispatched=True;return True
                ack=await self._tap(value,before_dispatch=before_dispatch)
                if not dispatched or (ack is not None and ack is not True):
                    raise PhoneReturnError('phone_return_action_uncertain')
                self._record(step+1,before_page,'acknowledged')
                completed=self._clock();following=await self._read(completed)
                if following.view.page==before_page or (before_page=='apps' and following.view.page!='unknown'):
                    raise PhoneReturnError('phone_return_no_progress_no_retry')
                value=following
            self._owned()
            if value.view.page=='unknown' and await self._verify_remote() is True:
                return 'phone_remote_observed_not_input_clearance'
            raise PhoneReturnError('phone_return_destination_unconfirmed')
        finally:self._busy=False
