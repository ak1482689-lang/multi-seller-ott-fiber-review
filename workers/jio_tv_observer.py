"""Local recognition for the demonstrated 1280x720 STB MyJio layout.

Conservative calibration component, not a production backend. A recognized UI
does not establish video liveness, account identity, challenge ownership or job
authorization. Never infer empty input from OCR silence or normal blue button
fill from selection. TV keyboard layouts not demonstrated yet remain UNKNOWN.
"""
from dataclasses import dataclass, field
import asyncio
from contextlib import closing, contextmanager
from io import BytesIO
import math
import re

from workers.jio_tv_keypad import classify_outcome
from workers.jio_tv_outline_runs import rectangles as _outline_mask_rectangles


class TvObservationError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvWord:
    text: str = field(repr=False)
    x: float
    y: float
    width: float
    height: float


@dataclass(frozen=True)
class TvReadout:
    page: str = "unknown"
    focus: str = "unknown"
    outcome: str = "unknown"
    entry_digits: str | None = field(default=None, repr=False)
    tv_keyboard: bool | None = None
    # UNKNOWN until a separately qualified producer observes enabled/cooldown.
    # Existing OCR never manufactures affirmative evidence for this field.
    resend_enabled: bool | None = None


async def _await_owned(operation):
    """Drain native recognition before its bitmap can be freed, even on cancel."""
    task = asyncio.ensure_future(operation)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()  # consume a native error, preserve caller cancellation
        raise


def _picture(png):
    try:
        from PIL import Image
        if not isinstance(png, bytes) or not 8 <= len(png) <= 6 * 1024 * 1024:
            raise ValueError
        with Image.open(BytesIO(png)) as source:
            if source.format != "PNG":
                raise ValueError
            if source.size != (1280, 720):
                raise TvObservationError("tv_image_unqualified")
            source.load()
            return source.convert("RGB")
    except TvObservationError:
        raise
    except Exception:
        raise TvObservationError("tv_image_invalid") from None


def _text(words, box):
    left, top, right, bottom = box
    selected = [word for word in words if left <= word.x and top <= word.y
                and word.x + word.width <= right and word.y + word.height <= bottom]
    # Preserve OCR word order. Sorting every word by exact Y scrambles a line
    # whose characters have slightly different measured heights/baselines.
    return " ".join(word.text for word in selected)


def _blue_pixels(picture):
    """Exact old RGB predicate via lossless C-backed per-channel operations.

    Saturating subtraction is equivalent for these strictly positive
    thresholds. Binary255 masks multiply exactly; no grayscale conversion,
    approximation, resampling, optional dependency or missing-color shortcut.
    """
    return {index for index,value in enumerate(_blue_mask(picture))if value}


def _blue_mask(picture):
    """Same exact predicate as immutable 0/255 bytes; no Python pixel set."""
    from PIL import ImageChops
    red,green,blue=picture.split()
    with (red,green,blue,
          ImageChops.subtract(blue,red)as blue_red,
          ImageChops.subtract(blue,green)as blue_green,
          red.point([255 if value<120 else 0 for value in range(256)])as low_red,
          blue.point([255 if value>120 else 0 for value in range(256)])as high_blue,
          blue_red.point([255 if value>45 else 0 for value in range(256)])as over_red,
          blue_green.point([255 if value>25 else 0 for value in range(256)])as over_green,
          ImageChops.multiply(low_red,high_blue)as first,
          ImageChops.multiply(over_red,over_green)as second,
          ImageChops.multiply(first,second)as selected):
        return selected.tobytes()


def _outline_rectangles(picture):
    """Find blue thin outlines, ignoring the permanently blue action fill."""
    from PIL import Image
    with closing(picture.resize((640, 360), Image.Resampling.NEAREST)) as reduced:
        return _outline_mask_rectangles(_blue_mask(reduced),640,360)


class _TvParseFrame:
    """Derived pixels are shared only by parsers of this exact decoded frame."""

    def __init__(self, picture):
        self.picture = picture
        self._rectangles = None

    def rectangles(self):
        if self._rectangles is None:
            self._rectangles = tuple(_outline_rectangles(self.picture))
        return self._rectangles


@contextmanager
def _parse_frame(png):
    with closing(_picture(png)) as picture:
        yield _TvParseFrame(picture)


def _focus(rectangles, page, dy):
    key_y, first_x, delete_x = (402, 394, 293) if page == "otp" else (350, 420, 320)
    targets = {"keypad:0": (delete_x, key_y, 90, 125)}
    targets.update({f"keypad:{i}": (first_x + (i - 1) * 61.5, key_y, 40, 75) for i in range(1, 11)})
    if page == "otp":
        targets.update({"input": (606, 304, 450, 600), "resend": (995, 304, 130, 190),
                        "submit": (607, 519, 230, 300)})
    else:
        targets.update({"input": (640, 252, 450, 550), "generate": (640, 467, 230, 300)})
    matches = []
    for left, top, right, bottom in rectangles:
        x, y, width, height = (left + right) / 2, (top + bottom) / 2, right - left, bottom - top
        candidates = []
        for label, (want_x, want_y, minimum, maximum) in targets.items():
            if abs(x - want_x) <= 10 and abs(y - (want_y + dy)) <= 10 and minimum <= width <= maximum and height <= 110:
                candidates.append(label)
        if len(candidates) != 1:
            # A foreground dialog/unknown control competes with a retained
            # underlying selection. Do not silently ignore its outline.
            return "unknown"
        matches.extend(candidates)
    return matches[0] if len(matches) == 1 else "unknown"


def _digits(picture, words, page, dy):
    box = (333, 270, 880, 338) if page == "otp" else (400, 218, 880, 286)
    box = box[0], box[1] + dy, box[2], box[3] + dy
    text = "".join(_text(words, box).split())
    left, top, right, bottom = box
    # Require independent visible-glyph completeness, not just a plausible OCR
    # string. Missing digits or touching/ambiguous glyphs must hold. The exact
    # measured empty OTP caret is separately recognized, never OCR-guessed.
    with picture.crop((left + 12, top + 10, right - 12, bottom - 10)) as region:
        pixels = region.tobytes()
        columns = [False] * region.width
        bright=[]
        for i in range(0, len(pixels), 3):
            if min(pixels[i:i + 3]) > 180:
                columns[(i // 3) % region.width] = True
                bright.append(((i//3)%region.width,(i//3)//region.width))
    glyphs = sum(value and (index == 0 or not columns[index - 1])
                 for index, value in enumerate(columns))
    if (page=='otp' and text in{'','I','l','|'}
            and len(bright)==84 and set(bright)=={(x,y)for x in range(18,21)for y in range(10,38)}):
        # Actual650: one solid3x28 caret at field-relative x30..32/y20..47,
        # and no other bright pixel anywhere in the SAME inner field. A
        # missing/partial OCR digit, extra mark, shifted caret or number page
        # cannot use this exception. Original whole-scene authority unchanged.
        return ''
    if not text:
        return "" if glyphs == 0 else None
    limit = 6 if page == "otp" else 10
    return text if (re.fullmatch(r"[0-9]{1," + str(limit) + r"}", text)
                    and glyphs == len(text)) else None


def _layout_offset(words, page):
    labels = [word for word in words if word.text.casefold() == "delete"
              and 250 <= word.x <= 400 and 315 <= word.y <= 420]
    if not labels and page=='otp':
        # Dim disabled Delete is omitted by the local OCR during the actual
        # green sent-toast frame650. All EIGHT central public keys2..9 must
        # independently fit one measured row; this does not infer field
        # contents, focus, enabled/resend state or physical input authority.
        matched=[]
        for offset in(0,-24):
            correct=True
            for digit in range(2,10):
                x=394+(digit-1)*61.5
                candidates=[word for word in words if word.text==str(digit)
                    and abs(word.x+word.width/2-x)<=6
                    and abs(word.y+word.height/2-(402+offset))<=5]
                if len(candidates)!=1:correct=False;break
            if correct:matched.append(offset)
        return matched[0]if len(matched)==1 else None
    if len(labels) != 1:
        return None
    delta = labels[0].y + labels[0].height / 2 - (402 if page == "otp" else 350)
    # Two measured OTP placements, and number editor0/+24 (original recording
    # versus actual553/556 source). Move field/keypad/focus together; do not
    # silently accept arbitrary scaling, crop, scroll position or another UI.
    options = [0, -24] if page == "otp" else [0, 24]
    matched = [offset for offset in options if abs(delta - offset) <= 5]
    return matched[0] if len(matched) == 1 else None


def _keypad_visible(picture, page, dy):
    row, start, delete = (402, 394, 293) if page == "otp" else (350, 420, 320)
    centers = [delete] + [start + (index - 1) * 61.5 for index in range(1, 11)]
    for x in centers:
        for dx, delta_y in ((-12, -12), (12, 12)):
            r, g, b = picture.getpixel((round(x + dx), row + dy + delta_y))
            if not (30 <= r <= 85 and 30 <= g <= 85 and 30 <= b <= 95 and max(r, g, b) - min(r, g, b) <= 30):
                return False
    return True


def parse_tv_screen(png: bytes, words: list[TvWord]) -> TvReadout:
    with _parse_frame(png) as frame:
        return _parse_tv_screen(frame, words)


def _red_error_toast(picture, words, expected):
    # Exact demonstrated lower red toast; arbitrary error text elsewhere is
    # NOT evidence that a request was rejected (and safe to repeat).
    selected = [word for word in words if 450 <= word.x and 570 <= word.y
        and word.x + word.width <= 840 and word.y + word.height <= 715]
    # Owner's actual attachment, read by Windows OCR, spells capital I as
    # lowercase l. Admit ONLY that demonstrated glyph variant, not a general
    # fuzzy error matcher or arbitrary "active"/rate-limit message.
    if ' '.join(word.text for word in selected).strip().casefold() not in expected:
        return False
    left = max(450, int(min(word.x for word in selected)) - 10)
    right = min(840, int(max(word.x + word.width for word in selected)) + 10)
    top = max(570, int(min(word.y for word in selected)) - 6)
    bottom = min(715, int(max(word.y + word.height for word in selected)) + 6)
    with picture.crop((left, top, right, bottom)) as toast:
        data = toast.tobytes()
        pixels = zip(data[0::3], data[1::3], data[2::3])
        return sum(r > 150 and g < 100 and b < 100 and r - g > 80
                   for r, g, b in pixels) >= (len(data) // 3) * .45


def _user_active_toast(picture, words):
    return _red_error_toast(picture, words, {'userisactive', 'userlsactive'})


def _session_missing_toast(picture, words):
    # Only the demonstrated number-page red error, not arbitrary session
    # text or an OTP banner, is a provider session diagnostic. This grants
    # no retry, transport ACK, challenge or authorization to clear a HOLD.
    return _red_error_toast(picture, words, {
        'no sessionid found in server.', 'no sessionid found in server'})


def _parse_tv_screen(frame, words):
    picture = frame.picture
    if not isinstance(words, (list, tuple)) or len(words) > 1024:
        raise TvObservationError("tv_words_invalid")
    for word in words:
        if (not isinstance(word, TvWord) or not isinstance(word.text, str) or len(word.text) > 2048
                or any(type(value) not in {float, int} or not math.isfinite(value)
                       for value in (word.x, word.y, word.width, word.height))
                or word.x < 0 or word.y < 0 or word.width <= 0 or word.height <= 0
                or word.x + word.width > 1280 or word.y + word.height > 720):
            raise TvObservationError("tv_words_invalid")
    title = " ".join(_text(words, (160, 30, 1000, 140)).casefold().split())
    if "update registered mobile number" not in title:
        return TvReadout()
    if any(re.search(r"\bloading\b", word.text.casefold()) for word in words):
        return TvReadout(outcome="loading")
    if "registered mobile number updated successfully" in " ".join(
            _text(words, (350, 210, 1000, 450)).casefold().split()):
        # Single demonstrated dialog control, not its permanently blue fill
        # or a competing retained selection. Still requires caller's source
        # identity/liveness qualification and a causal Submit transition.
        outlines = frame.rectangles()
        # The current live MyJio dialog1068 has the same sole control at +24y.
        # Admit only these measured placements; another/competing outline,
        # arbitrary offset or permanently blue fill never establishes focus.
        focused = (len(outlines) == 1 and any(all(abs(got - want) <= 8
            for got, want in zip(outlines[0], (640, 354 + dy, 800, 420 + dy)))
            for dy in (0, 24)))
        return TvReadout(page="success", focus="confirm" if focused else "unknown",
            outcome="updated", tv_keyboard=False if focused else None)
    submit = "submit" in _text(words, (450, 430, 790, 580)).casefold()
    generate = "generate otp" in " ".join(_text(words, (480, 420, 800, 525)).casefold().split())
    banner = "otp has been sent successfully" in " ".join(_text(words, (350, 145, 950, 240)).casefold().split())
    resend = "resend otp" in " ".join(_text(words, (910, 240, 1100, 350)).casefold().split())
    if submit and banner and not generate:
        page, field_box = "otp", (333, 270, 880, 338)
    elif generate and not submit and not banner and not resend:
        page, field_box = "number", (400, 218, 880, 286)
    else:
        return TvReadout()
    dy = _layout_offset(words, page)
    if dy is None or not _keypad_visible(picture, page, dy):
        return TvReadout()
    field_box = field_box[0], field_box[1] + dy, field_box[2], field_box[3] + dy
    public_words = [word for word in words if not (field_box[0] <= word.x <= field_box[2]
                                                  and field_box[1] <= word.y <= field_box[3])]
    outcome = classify_outcome(page, _text(public_words, (0, 0, 1280, 720)))
    if page == 'number' and outcome == 'unknown' and _user_active_toast(picture, public_words):
        outcome = 'user_active'
    if page == 'number' and outcome == 'unknown' and _session_missing_toast(picture, public_words):
        outcome = 'session_missing'
    if outcome == "loading":
        return TvReadout(page=page, outcome=outcome)
    focus = _focus(frame.rectangles(), page, dy)
    return TvReadout(page, focus, outcome, _digits(picture, words, page, dy),
                     False if focus != "unknown" else None)


async def recognize_png(png: bytes) -> list[TvWord]:
    """Local Windows English OCR, in-memory and with sanitized errors.

    Caller must run this in a bounded local observation service/process; never
    kill a live worker or free a bitmap still owned by an uncertain OCR action.
    No automatic cloud fallback, logging, screenshots or image upload.
    """
    try:
        from winrt.windows.media.ocr import OcrEngine
        from winrt.windows.globalization import Language
        from winrt.windows.graphics.imaging import SoftwareBitmap, BitmapPixelFormat, BitmapAlphaMode
        from winrt.windows.storage.streams import DataWriter
        import winrt.windows.foundation.collections  # required for result.lines
    except ImportError:
        raise TvObservationError("tv_ocr_dependency_missing") from None
    picture = _picture(png)
    writer = bitmap = None
    try:
        engine = OcrEngine.try_create_from_language(Language("en-US"))
        if engine is None:
            raise TvObservationError("tv_ocr_language_unavailable")
        writer = DataWriter()
        with picture.convert("RGBA") as rgba:
            writer.write_bytes(rgba.tobytes("raw", "BGRA"))
        bitmap = SoftwareBitmap.create_copy_with_alpha_from_buffer(
            writer.detach_buffer(), BitmapPixelFormat.BGRA8, 1280, 720, BitmapAlphaMode.IGNORE)
        result = await _await_owned(engine.recognize_async(bitmap))
        from workers.jio_tv_ocr_geometry import original_word_box
        angle = result.text_angle
        words = []
        for line in result.lines:
            for word in line.words:
                rect = word.bounding_rect
                box = original_word_box(rect.x, rect.y, rect.width, rect.height, angle)
                words.append(TvWord(word.text, *box))
        return words
    except TvObservationError:
        raise
    except Exception:
        raise TvObservationError("tv_ocr_unavailable") from None
    finally:
        picture.close()
        if bitmap is not None:
            bitmap.close()
        if writer is not None:
            writer.close()
