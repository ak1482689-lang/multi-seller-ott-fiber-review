"""Qualified native MyJio/Downloaded Apps locations; no device I/O.

Locations do not establish source liveness, account/challenge ownership or
permission to press a button. Private registered-number readback stays scoped.
"""
from dataclasses import dataclass, field
import math
import re

from workers.jio_tv_observer import TvObservationError, TvWord, _parse_frame, _text


@dataclass(frozen=True)
class TvLocation:
    page: str = "unknown"
    focus: str = "unknown"
    registered_mobile: str | None = field(default=None, repr=False)
    aha_ready: bool = False


def _valid_words(words):
    if not isinstance(words, (list, tuple)) or len(words) > 1024:
        raise TvObservationError("tv_words_invalid")
    for word in words:
        if (not isinstance(word, TvWord) or not isinstance(word.text, str) or len(word.text) > 2048
                or any(type(value) not in (float, int) or not math.isfinite(value)
                       for value in (word.x, word.y, word.width, word.height))
                or word.x < 0 or word.y < 0 or word.width <= 0 or word.height <= 0
                or word.x + word.width > 1280 or word.y + word.height > 720):
            raise TvObservationError("tv_words_invalid")


def _inside_text(words, box):
    return " ".join(_text(words, box).casefold().split())


def _rectangle_matches(rectangle, expected, dy):
    shifted = expected[0], expected[1]+dy, expected[2], expected[3]+dy
    return all(abs(actual-want) <= 6 for actual, want in zip(rectangle, shifted))


def _registered_number(picture, words, dy):
    # Same line as the label, excluding the independent right chevron. The
    # whole numeric field is inspected, not just the OCR word bounding box.
    box = 1014, 124+dy, 1160, 166+dy
    raw = "".join(_text(words, box).split())
    match = re.fullmatch(r"(?:\+91-?)?([6-9][0-9]{9})", raw)
    if match is None:
        return None
    with picture.crop(box) as region:
        pixels = region.tobytes()
        columns = [False] * region.width
        for i in range(0, len(pixels), 3):
            if min(pixels[i:i+3]) > 180:
                columns[(i//3) % region.width] = True
    groups = sum(value and (x == 0 or not columns[x-1]) for x, value in enumerate(columns))
    return match.group(1) if groups == len(raw) else None


def _aha_selected(picture, dy):
    # Require one whole selected-white row, with qualified top/bottom boundaries.
    # Four isolated white samples or a second selected row are not safe points.
    bands = []
    start = None
    for y in range(120 + dy, min(714 + dy, 720)):
        white = all(min(picture.getpixel((x, y))) >= 225 for x in (850, 900, 1000, 1100, 1200))
        if white and start is None:
            start = y
        if not white and start is not None:
            if y - start >= 12:
                bands.append((start, y - 1))
            start = None
    if start is not None:
        bands.append((start, min(713 + dy, 719)))
    return (len(bands) == 1 and abs(bands[0][0] - (140 + dy)) <= 6
            and abs(bands[0][1] - (188 + dy)) <= 6)


def parse_tv_location(png: bytes, words: list[TvWord]) -> TvLocation:
    with _parse_frame(png) as frame:
        return _parse_tv_location(frame, words)


def _myjio_login_splash(picture, words):
    """Exact demonstrated splash is WAIT-ONLY, never focus/input authority.

    Do not infer Home from a logo or use this as source/account qualification.
    No outline scan is needed: even a retained control on a loading overlay
    must never be acted on; the launcher has to obtain a fresh real Home next.
    """
    for point in ((80, 80), (1200, 80), (80, 600), (1200, 600)):
        red, green, blue = picture.getpixel(point)
        if not (15 <= red <= 65 and 50 <= green <= 110 and 130 <= blue <= 195):
            return False
    matches=[]
    # Original demonstrated splash and actual602 are vertically24px apart,
    # like the measured native/editor variants. Still WAIT-ONLY: do not
    # turn a logo/loading page into Home, focus or permission to press keys.
    for dy in(0,24):
        if (_inside_text(words,(520,180+dy,760,335+dy))!='jio'
                or _inside_text(words,(490,420+dy,790,515+dy))!='myjio'
                or _inside_text(words,(550,575+dy,735,640+dy))!='logging you in'):
            continue
        colors=[picture.getpixel((x,y+dy))for x,y in((640,170),(535,270),(745,270),(640,375))]
        if all(red>210 and green<45 and blue<95 for red,green,blue in colors):matches.append(dy)
    return len(matches)==1


def _myjio_recharge_notice(picture, words):
    """Exact observed expiring-plan interstitial; never payment/focus authority."""
    if (_inside_text(words,(210,90,390,140))!='i myjio'
            or _inside_text(words,(210,200,790,345))!=
                'your plan is expiring soon. recharge now to enjoy non-stop entertainment'
            or _inside_text(words,(865,385,1000,420))!='proceed to recharge'
            or _inside_text(words,(885,435,985,470))!='recharge later'):
        return False
    for point in ((180,200),(1090,600)):
        color=picture.getpixel(point)
        if not(40<=min(color)<=max(color)<=70 and max(color)-min(color)<=4):return False
    red,green,blue=picture.getpixel((239,98))
    if not(red>180 and green<50 and blue<80):return False
    return all(15<=value<=45 for value in picture.getpixel((100,680)))


def _recharge_notice_focus(picture):
    """Measured complete pill interiors, only on the exact identified popup."""
    def points(y):
        return tuple((x,y+dy)for x in(828,1040)for dy in(-12,0,12))+((934,y-12),(934,y+12))
    def blue(y):
        return all(65<=r<=115 and 105<=g<=150 and b>=230 and b-r>=120 and b-g>=90
            for r,g,b in (picture.getpixel(p)for p in points(y)))
    def dark(y):
        return all(35<=min(c)<=max(c)<=75 and max(c)-min(c)<=6
            for c in (picture.getpixel(p)for p in points(y)))
    if blue(399)and dark(448):return 'recharge'
    if blue(448)and dark(399):return 'later'
    return 'unknown'


def _parse_tv_location(frame, words):
    picture = frame.picture
    _valid_words(words)
    if any(re.search(r"\bloading\b", word.text.casefold()) for word in words):
        return TvLocation()
    if _myjio_recharge_notice(picture,words):
        # The live DOWN calibration proved the filled pill moves with focus.
        # Both rigid labels and mutually exclusive whole-pill evidence are
        # required. Unknown or competing focus can NEVER authorize OK.
        return TvLocation(page='myjio_recharge_notice',focus=_recharge_notice_focus(picture))
    # Observed STB launcher, NOT MyJio Home. Only idle menu recovery consumes
    # this location. Keep the selected Home badge, independent Jio brand and
    # two public app labels together; an unknown/blank frame is not recovery.
    home_badge=((812,20),(790,44),(835,44),(812,67),
                (796,30),(828,30),(796,59),(828,59))
    jio_blue=((98,28),(85,44),(98,58))
    if (all(min(picture.getpixel(point))>=240 for point in home_badge)
            and all(max(picture.getpixel(point))<=100 for point in ((812,45),(804,50),(820,50)))
            and all(b>150 and b>r+90 and b>g+70
                    for r,g,b in (picture.getpixel(point) for point in jio_blue))
            and 'jiohotstar' in _inside_text(words,(315,520,508,615)).replace(' ','')
            and 'livetv' in _inside_text(words,(560,520,710,590)).replace(' ','')):
        return TvLocation('stb_home','home')
    if _myjio_login_splash(picture, words):
        return TvLocation(page="myjio_loading")
    if any(re.search(r"\bloading\b", word.text.casefold()) for word in words):
        return TvLocation()
    # Actual885: the early Home slide still has the faded blue login pane on
    # its left and the public banner is clipped beyond the right edge. This
    # narrow measured split is WAIT-ONLY, not translated input coordinates.
    # Require all four rigid headers, exactly one translated HOME outline,
    # and independent blue/black sides of the same inferred vertical seam.
    split=[]
    for dy in(0,24):
        search=[w for w in words if w.text.casefold()=='search'and abs(w.y-(53+dy))<=4]
        if len(search)!=1:continue
        dx=search[0].x-54
        if not 480<=dx<=640:continue
        headers=all(len([w for w in words if w.text.casefold()==label
            and abs(w.x-(x+dx))<=8 and abs(w.y-(53+dy))<=4])==1
            for label,x in(('search',54),('home',196),('settings',308),('help',461)))
        if not headers:continue
        rectangles=frame.rectangles()
        if len(rectangles)!=1 or not _rectangle_matches(rectangles[0],(164+dx,36,280+dx,82),dy):continue
        blue=[picture.getpixel((int(x),y))for x in(dx/4,dx/2,dx-16)for y in(80,350,650)]
        black=[picture.getpixel((int(dx+12),y+dy))for y in(32,64)]
        if(all(0<=r<=20 and 20<=g<=40 and 50<=b<=80 for r,g,b in blue)
                and all(max(rgb)<30 for rgb in black)):
            split.append(dy)
    if len(split)==1:return TvLocation(page='myjio_loading')
    # Actual616/757: Home slides in horizontally, so a fixed x+216 snapshot
    # misses other animation positions (757 was x+186). A rigid translation
    # of ALL four headers, the single Home outline, public banner and empty
    # left margin is WAIT-ONLY. Never translate it back into usable controls.
    entering=[]
    for dy in(0,24):
        search=[word for word in words if word.text.casefold()=='search'
            and abs(word.y-(53+dy))<=4]
        if len(search)!=1:continue
        dx=search[0].x-54
        if not 12<=dx<=320:continue
        if all(len([word for word in words if word.text.casefold()==label
                and abs(word.x-(x+dx))<=8 and abs(word.y-(53+dy))<=4])==1
                for label,x in(('search',54),('home',196),('settings',308),('help',461))):
            banner=_inside_text(words,(600+dx,145+dy,min(1200+dx,1280),350+dy))
            rectangles=frame.rectangles()
            if('hello!'in banner and'myjio'in banner and len(rectangles)==1
                    and _rectangle_matches(rectangles[0],(164+dx,36,280+dx,82),dy)
                    and all(max(picture.getpixel((min(80,int(dx/2)),y)))<30 for y in(80,350,650))):
                entering.append(dy)
    if len(entering)==1:return TvLocation(page='myjio_loading')
    apps_offsets = [dy for dy in (0, 24) if _inside_text(words, (450, 20+dy, 830, 90+dy)) == "downloaded apps"]
    if len(apps_offsets) == 1:
        if frame.rectangles():
            return TvLocation()
        dy = apps_offsets[0]
        left = _inside_text(words, (300, 455+dy, 400, 500+dy)) == "aha"
        right = _inside_text(words, (650, 142+dy, 800, 185+dy)) == "aha"
        ready = left and right and _aha_selected(picture, dy)
        return TvLocation("applications_list", "aha" if ready else "unknown", aha_ready=ready)
    header_offsets = []
    for dy in (0, 24):
        if all(len([word for word in words if word.text.casefold() == label
                    and abs(word.x-x) <= 8 and abs(word.y-(53+dy)) <= 4]) == 1
               for label, x in (("search", 54), ("home", 196), ("settings", 308), ("help", 461))):
            header_offsets.append(dy)
    if len(header_offsets) != 1:
        return TvLocation()
    rectangles = frame.rectangles()
    if len(rectangles) != 1:
        return TvLocation()
    dy, rectangle = header_offsets[0], rectangles[0]
    has_tile = "profile" in _inside_text(words, (100, 220+dy, 300, 330+dy)).split()
    has_panel = _inside_text(words, (760, 20+dy, 1000, 85+dy)) == "profile"
    banner = _inside_text(words, (600, 145+dy, 1200, 350+dy))
    home = "hello!" in banner and "myjio" in banner
    if home:
        if not has_tile and not has_panel and _rectangle_matches(rectangle, (164, 36, 280, 82), dy):
            return TvLocation("myjio_home", "home")
        return TvLocation()
    if not has_tile:
        return TvLocation()
    if has_panel:
        label = _inside_text(words, (790, 120+dy, 1000, 170+dy))
        if label == "registered mobile number" and _rectangle_matches(rectangle, (768, 94, 1224, 194), dy):
            return TvLocation("myjio_profile", "registered_mobile", _registered_number(picture, words, dy))
        return TvLocation()
    for focus, expected in (("settings", (294, 36, 412, 82)), ("profile", (54, 126, 330, 392))):
        if _rectangle_matches(rectangle, expected, dy):
            return TvLocation("myjio_settings", focus)
    return TvLocation()
