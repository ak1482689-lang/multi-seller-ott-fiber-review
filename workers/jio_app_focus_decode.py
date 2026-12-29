"""Conservative decoder for the demonstrated native1280x720 TV layout.

No capture, phone parsing, model download or default OCR process. An admitted
bounded OCR port supplies same-image words. A unique full selected-white row,
its own label, the independent left detail and Downloaded Apps header must
agree. Merely visible Sony text never establishes focus. Unknown layouts hold.
"""
from dataclasses import dataclass, field, fields, is_dataclass
import hashlib
from io import BytesIO
import threading

from PIL import Image

from workers.jio_app_focus import AppFocusError, _finite, _name, valid_row_labels
from workers.jio_app_focus_obs import ObsFocusedView


@dataclass(frozen=True)
class FocusOcrBatch:
    frame_sha256: str = field(repr=False)
    words: tuple = field(repr=False)
    started_at: float
    completed_at: float


def _normalized(text):
    return " ".join(text.casefold().split())


class AppsFocusedRowDecoder:
    # Aha/Sony/Shemaroo spellings have native source-qualified captures. Sun
    # NXT is explicitly shown in the owner's neighboring-row reference; its
    # native positive remains a separate acceptance gate, not claimed here.
    _LABELS = {"aha": "Aha", "sony liv": "SonyLIV", "shemaroo astro": "Shemaroo Astro", "sun nxt": "Sun NXT"}
    # Exact labels/adjacency are shown in the owner's 05-Dec reference views.
    # These spellings are not an installed native-source/layout attestation.
    _ADDITIONAL_LABELS = {'hoichoi': 'Hoichoi', 'jiohotstar': 'JioHotstar', 'jio hotstar': 'JioHotstar',
        'etv win': 'Etv Win', 'jiogames': 'JioGames', 'jio games': 'JioGames',
        'jiojoin': 'JioJoin', 'jio join': 'JioJoin', 'zee5': 'ZEE5', 'zee 5': 'ZEE5',
        'downloaded apps': 'Downloaded Apps', 'system apps': 'System Apps',
        'uninstall apps': 'Uninstall Apps', 'offload apps': 'Offload Apps'}
    # Native 06-Dec diagnostic: the selected white Etv row's joined "tv"
    # glyph reads "w", while the independent left detail reads "etv win".
    # This one exact OCR form is accepted ONLY with that correct detail and
    # opt-in full same-frame rows; never fuzzy text/another app/legacy mode.
    _SELECTED_OCR_COMPAT = {'ew win': ('etv win', 'Etv Win')}

    def __init__(self, *, recognize, word_type, clock, include_rows=False, include_navigation=False):
        try:
            if (type(include_rows) is not bool or type(include_navigation) is not bool or not callable(recognize) or not callable(clock) or not isinstance(word_type, type)
                    or not is_dataclass(word_type) or not word_type.__dataclass_params__.frozen
                    or {item.name for item in fields(word_type)} != {"text", "x", "y", "width", "height"}):
                raise ValueError
        except Exception:
            raise AppFocusError() from None
        self._recognize, self._word_type, self._clock = recognize, word_type, clock
        self._include_rows = include_rows
        self._include_navigation = include_navigation
        self._lock = threading.Lock()

    def _canonical(self, label):
        if label in self._SELECTED_OCR_COMPAT:
            return self._SELECTED_OCR_COMPAT[label][1]
        return self._LABELS.get(label, self._ADDITIONAL_LABELS.get(label, label))

    def _visible_rows(self, words, selected, band, *, menu=False):
        """Extract independently located OCR rows from this exact TV image."""
        import re
        groups = []
        for word in sorted(words, key=lambda item: (item.y + item.height / 2, item.x)):
            if not (650 <= word.x and word.x + word.width <= 1185
                    and (90 if menu else 145) <= word.y and word.y + word.height <= 690):
                continue
            center = word.y + word.height / 2
            if groups and abs(center - groups[-1][0]) <= 12:
                groups[-1][1].append(word)
            else:
                groups.append((center, [word]))
        if any(not 40 <= groups[index][0] - groups[index - 1][0] <= 78
               for index in range(1, len(groups))):
            raise AppFocusError()  # Missing/overlapping OCR rows are not adjacency proof.
        rows, selected_rows = [], 0
        for center, group in groups:
            label = _normalized(' '.join(word.text for word in sorted(group, key=lambda item: item.x)))
            if (not _name(label) or len(label) > 80
                    or re.fullmatch(r'[a-z0-9][a-z0-9 +&.,()\-]*', label) is None):
                raise AppFocusError()
            canonical = self._canonical(label)
            rows.append(canonical)
            if band[0] + 6 <= center <= band[1] - 4:
                if label != selected:
                    raise AppFocusError()
                selected_rows += 1
        result = tuple(rows)
        if selected_rows != 1 or not valid_row_labels(result, self._canonical(selected)):
            raise AppFocusError()
        return result

    @staticmethod
    def _inside(words, box):
        left, top, right, bottom = box
        selected = [word.text for word in words if left <= word.x and top <= word.y
            and word.x + word.width <= right and word.y + word.height <= bottom]
        return _normalized(" ".join(selected))

    def _navigation(self, words, header, png):
        """Only navigation labels leave this decoder; no profile names/OCR."""
        picker = self._inside(words, (350, 5, 950, 105)).replace('\u2019', "'").rstrip('?')
        if picker == "who's watching":
            return 'profile_picker', 'navigation', 'Profile picker', ()
        brand = self._inside(words, (0, 200, 700, 600)).replace(' ', '')
        continuation = self._inside(words, (0, 630, 1280, 720))
        if 'hotstarspecials' in brand and continuation.startswith('continue watching'):
            return 'app_home', 'navigation', 'JioHotstar home', ()
        actions = {_normalized(word.text) for word in words}
        joined = self._inside(words, (620, 130, 1260, 700))
        has_open = 'open' in actions or joined.startswith('open ')
        has_action = any(text in joined for text in ('force stop', 'clear data', 'clear cache', 'uninstall'))
        if header in {'app info', 'jiohotstar', 'jio hotstar', 'sony liv', 'sonyliv', 'hoichoi', 'zee5', 'zee 5'} and has_open and has_action:
            info_label = {'jiohotstar': 'JioHotstar', 'jio hotstar': 'JioHotstar',
                'sony liv': 'SonyLIV', 'sonyliv': 'SonyLIV', 'hoichoi': 'Hoichoi',
                'zee5': 'ZEE5', 'zee 5': 'ZEE5'}.get(header, 'App info')
            return 'app_info', 'navigation', info_label, ()
        # Owner's parent-menu reference is titled Applications, not Apps.
        # Its first selected row sits higher than the Downloaded Apps rows;
        # keep the existing application-selection geometry unchanged.
        if header == 'applications':
            with Image.open(BytesIO(png)) as raw:
                with raw.convert('RGB') as picture:
                    band = self._selected_band(picture, menu=True)
            selected = self._inside(words, (650, band[0]+6, 1185, band[1]-4))
            rows = self._visible_rows(words, selected, band, menu=True)
            canonical = self._canonical(selected)
            expected = ('Downloaded Apps', 'System Apps', 'Uninstall Apps', 'Offload Apps')
            if len(rows) in {3, 4} and rows == expected[:len(rows)]:
                return 'apps_menu', 'menu_row', canonical, rows
        if self._inside(words, (0, 0, 1280, 720)) in {'loading', 'loading...', 'please wait', 'please wait...'}:
            return 'loading', 'navigation', 'Loading', ()
        raise AppFocusError()

    def _words(self, batch, *, digest, started, now):
        if (type(batch) is not FocusOcrBatch or type(batch.frame_sha256) is not str
                or batch.frame_sha256 != digest or type(batch.words) is not tuple
                or not 1 <= len(batch.words) <= 1024 or not _finite(batch.started_at)
                or not _finite(batch.completed_at)
                or not started <= batch.started_at <= batch.completed_at <= now):
            raise AppFocusError()
        for word in batch.words:
            if (type(word) is not self._word_type or type(word.text) is not str
                    or not 1 <= len(word.text) <= 2048
                    or any(ord(char) < 32 for char in word.text)
                    or any(not _finite(value) for value in (word.x, word.y, word.width, word.height))
                    or word.x < 0 or word.y < 0 or word.width <= 0 or word.height <= 0
                    or word.x + word.width > 1280 or word.y + word.height > 720):
                raise AppFocusError()
        return batch.words

    @staticmethod
    def _selected_band(picture, *, menu=False):
        def white(x, y):
            return min(picture.getpixel((x, y))) >= 225

        bands, start = [], None
        # Fixed list-area geometry comes from the three actual full TV frames.
        # Selected Y is DETECTED, not inferred from Sony17/18 or a template row.
        for y in range(80 if menu else 130, 700):
            selected = all(white(x, y) for x in (900, 1000, 1100, 1180))
            if selected and start is None:
                start = y
            elif not selected and start is not None:
                if y - start >= 10:
                    bands.append((start, y - 1))
                start = None
        if start is not None:
            bands.append((start, 699))
        if len(bands) != 1:
            raise AppFocusError()
        top, bottom = bands[0]
        if not ((90 if menu else 150) <= top and bottom <= 690 and 44 <= bottom - top + 1 <= 56):
            raise AppFocusError()
        middle = (top + bottom) // 2
        # Both observed edges must be present; a bright overlay, cropped row,
        # handful of spots or full-frame white cannot impersonate selection.
        for y in (top + 8, middle, bottom - 8):
            if (not all(white(x, y) for x in (645, 900, 1000, 1100, 1180, 1234))
                    or white(638, y) or white(1243, y)):
                raise AppFocusError()
        # Applications has the longer Downloaded Apps menu label. Native
        # parent proof165..212 passed the same edges but its text occupies
        # the app-only x860 interior. Keep that stricter app guard unchanged;
        # only the closed parent menu uses its own right-side whitespace.
        if not all(white(x, y) for y in range(top + 6, bottom - 5)
                   for x in range(930 if menu else 860, 1201, 4)):
            raise AppFocusError()
        return top, bottom

    def decode(self, *, frame, qualification_id, deadline):
        if not self._lock.acquire(blocking=False):
            raise AppFocusError()
        try:
            started = self._clock()
            if (not _finite(started) or not _finite(deadline) or not started < deadline
                    or type(qualification_id) is not str or not 1 <= len(qualification_id) <= 160
                    or type(frame.png) is not bytes or not 8 < len(frame.png) <= 6 * 1024 * 1024
                    or type(frame.width) is not int or type(frame.height) is not int
                    or (frame.width, frame.height) != (1280, 720)):
                raise AppFocusError()
            digest = hashlib.sha256(frame.png).hexdigest()
            with Image.open(BytesIO(frame.png)) as raw:
                if raw.format != "PNG" or raw.size != (1280, 720) or raw.mode not in {"RGB", "RGBA"}:
                    raise AppFocusError()
                if raw.mode == "RGBA":
                    with raw.getchannel("A") as alpha:
                        if alpha.getextrema() != (255, 255):
                            raise AppFocusError()
                with raw.convert("RGB") as picture:
                    band = None if self._include_navigation else self._selected_band(picture)
            if self._clock() >= deadline:
                raise AppFocusError()
            # The supplied port is the existing local bounded OCR process
            # adapter, not a cached image/word file or a cloud fallback.
            batch = self._recognize(frame=frame, deadline=deadline)
            now = self._clock()
            if not _finite(now) or now >= deadline:
                raise AppFocusError()
            words = self._words(batch, digest=digest, started=started, now=now)
            header = self._inside(words, (450, 5 if self._include_navigation else 40, 850, 115))
            if header != 'downloaded apps':
                if not self._include_navigation: raise AppFocusError()
                page, focus, label, rows = self._navigation(words, header, frame.png)
                if hashlib.sha256(frame.png).hexdigest() != digest or self._clock() >= deadline:
                    raise AppFocusError()
                return ObsFocusedView(qualification_id, frame.session, frame.source_uuid,
                    frame.sequence, digest, frame.started_at, frame.captured_at,
                    frame.width, frame.height, page, focus, label, True, rows)
            if band is None:
                with Image.open(BytesIO(frame.png)) as raw:
                    with raw.convert('RGB') as picture:
                        band = self._selected_band(picture)
            top, bottom = band
            selected = self._inside(words, (650, top + 6, 1185, bottom - 4))
            detail = self._inside(words, (260, 475, 430, 530))
            observed_alias = self._SELECTED_OCR_COMPAT.get(selected)
            same_label = (self._include_rows and detail == observed_alias[0]) if observed_alias else selected == detail
            if not same_label or (not self._include_rows and selected not in self._LABELS):
                raise AppFocusError()
            canonical = self._canonical(selected) if self._include_rows else self._LABELS[selected]
            rows = ()
            if self._include_rows:
                try:
                    rows = self._visible_rows(words, selected, band)
                except AppFocusError:
                    # Preserve the already-qualified legacy Sony-only label
                    # proof; never invent rows for new-app direction recovery.
                    if selected not in self._LABELS:
                        raise
            if canonical == "Aha" and not (abs(top - 165) <= 6 and abs(bottom - 213) <= 6):
                raise AppFocusError()
            if hashlib.sha256(frame.png).hexdigest() != digest or self._clock() >= deadline:
                raise AppFocusError()
            return ObsFocusedView(qualification_id, frame.session, frame.source_uuid,
                frame.sequence, digest, frame.started_at, frame.captured_at,
                frame.width, frame.height, "applications_list",
                "aha" if canonical == "Aha" else "app_row", canonical, True, rows)
        except Exception:
            raise AppFocusError() from None
        finally:
            self._lock.release()
