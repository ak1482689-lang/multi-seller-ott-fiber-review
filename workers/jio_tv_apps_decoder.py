"""Pure SAME-frame Downloaded Apps focus recognition, never native admission.

Reuses the original Apps/AppInfo white-row geometry and independent details.
No capture/OCR/clock/device is owned here. A generic Clear Data confirmation
has NO app identity; only a separately ACK-bound caller may supply that context.
"""
from dataclasses import dataclass, field
import re

from workers.jio_tv_app_observation import TvAppFrameReadout
from workers.jio_tv_app_proof import TvAppView
from workers.jio_tv_location import TvLocation, _inside_text, _valid_words, _parse_tv_location
from workers.jio_tv_observer import TvReadout, _TvParseFrame


_LABELS = {'aha':'aha', 'sony liv':'sonyliv', 'sonyliv':'sonyliv',
    'hoichoi':'hoichoi', 'jiohotstar':'jiohotstar', 'jio hotstar':'jiohotstar',
    'zee5':'zee5', 'zee 5':'zee5', 'shemaroo astro':'shemaroo astro',
    'sun nxt':'sun nxt', 'etv win':'etv win', 'jiogames':'jiogames',
    'jio games':'jiogames', 'jiojoin':'jiojoin', 'jio join':'jiojoin'}
_TARGETS = frozenset({'sonyliv','hoichoi','jiohotstar','zee5'})
_INFO_PACKAGES = {'jiohotstar':'in.startv.hotstar','sonyliv':'com.jiotv.sonyliv',
    'hoichoi':'com.hoichoi.mitv','zee5':'com.zee5.aosp'}


@dataclass(frozen=True)
class TvAppsRowView:
    qualification_id: str = field(repr=False)
    selected: str
    rows: tuple[str, ...]
    # This pure layout interpretation has no timestamp/session/permission.
    band: tuple[int, int] = field(repr=False)


class TvAppsFrameDecoder:
    def __init__(self, *, qualification_id):
        if (type(qualification_id) is not str or not 1 <= len(qualification_id) <= 160
                or any(ord(char)<32 for char in qualification_id)):
            raise ValueError('tv_apps_decoder_config_invalid')
        self.qualification_id=qualification_id

    @staticmethod
    def _selected_band(picture):
        def white(x,y):return min(picture.getpixel((x,y)))>=225
        bands=[];start=None
        for y in range(130,700):
            selected=all(white(x,y)for x in(900,1000,1100,1180))
            if selected and start is None:start=y
            elif not selected and start is not None:
                if y-start>=10:bands.append((start,y-1))
                start=None
        if start is not None:bands.append((start,699))
        if len(bands)!=1:raise ValueError
        top,bottom=bands[0]
        if not(135<=top and bottom<=690 and 44<=bottom-top+1<=56):raise ValueError
        for y in(top+8,(top+bottom)//2,bottom-8):
            if (not all(white(x,y)for x in(645,900,1000,1100,1180,1234))
                    or white(638,y)or white(1243,y)):raise ValueError
        if not all(white(x,y)for y in range(top+6,bottom-5)for x in range(860,1201,4)):
            raise ValueError
        return top,bottom

    @staticmethod
    def _rows(words,selected,band):
        groups=[]
        for word in sorted(words,key=lambda v:(v.y+v.height/2,v.x)):
            if not(650<=word.x and word.x+word.width<=1185 and 135<=word.y and word.y+word.height<=690):continue
            center=word.y+word.height/2
            if groups and abs(center-groups[-1][0])<=12:groups[-1][1].append(word)
            else:groups.append((center,[word]))
        if (not 2<=len(groups)<=12 or any(not 40<=groups[i][0]-groups[i-1][0]<=78
                for i in range(1,len(groups)))):raise ValueError
        rows=[];matches=0
        for center,group in groups:
            label=' '.join(' '.join(v.text for v in sorted(group,key=lambda v:v.x)).casefold().split())
            if not 1<=len(label)<=80 or re.fullmatch(r'[a-z0-9][a-z0-9 +&.,()\-]*',label)is None:
                raise ValueError
            canonical=_LABELS.get(label,label)
            rows.append(canonical)
            if band[0]+6<=center<=band[1]-4:
                if canonical!=selected:raise ValueError
                matches+=1
        if matches!=1 or rows.count(selected)!=1 or len(set(rows))!=len(rows):raise ValueError
        return tuple(rows)

    def decode_row(self, frame, words):
        """A saved row view is not fresh evidence or permission to correct it."""
        try:
            if type(frame)is not _TvParseFrame or frame.picture.size!=(1280,720):return None
            _valid_words(words)
            if any(type(v.text)is not str or any(ord(c)<32 for c in v.text)for v in words):return None
            native=_parse_tv_location(frame,words)
            if native.page!='applications_list':return None
            offsets=[dy for dy in(0,24)if _inside_text(words,(450,20+dy,850,90+dy))=='downloaded apps']
            if len(offsets)!=1:return None
            top,bottom=self._selected_band(frame.picture)
            selected=_inside_text(words,(650,top+6,1185,bottom-4))
            detail=_inside_text(words,(250,440+offsets[0],450,540+offsets[0]))
            canonical=_LABELS.get(selected)
            if canonical is None or _LABELS.get(detail)!=canonical:return None
            if canonical=='aha'and (not native.aha_ready or abs(top-(140+offsets[0]))>6
                    or abs(bottom-(188+offsets[0]))>6):return None
            rows=self._rows(words,canonical,(top,bottom))
            return TvAppsRowView(self.qualification_id,canonical,rows,(top,bottom))
        except Exception:
            return None

    def __call__(self, frame, words):
        row=self.decode_row(frame,words)
        if row is None:return self.decode_info(frame,words)
        if row.selected=='aha':
            native=TvLocation('applications_list','aha',aha_ready=True)
            view=TvAppView(self.qualification_id,'applications_list','aha')
        elif row.selected in _TARGETS:
            native=TvLocation('applications_list')
            view=TvAppView(self.qualification_id,'applications_list','app_row',row.selected)
        else:
            return None  # a visible neighboring app is never the purchased target
        result=TvAppFrameReadout(native,TvReadout(tv_keyboard=False),view)
        result.require_valid(self.qualification_id)
        return result

    def decode_info(self,frame,words):
        """Actual menu1334/1335: title + package + full focus + left detail.

        Native acceptance is app-specific, including the independently shown
        package. Unknown/unqualified Apps never inherit another app's identity.
        """
        try:
            if type(frame)is not _TvParseFrame or frame.picture.size!=(1280,720):return None
            _valid_words(words)
            if any(any(ord(c)<32 for c in word.text)for word in words):return None
            target=_LABELS.get(_inside_text(words,(450,30,850,110)))
            if target not in _INFO_PACKAGES:return None
            if(_inside_text(words,(650,545,850,590))!='package name'
                    or _inside_text(words,(1000,545,1220,590))!=_INFO_PACKAGES[target]):return None
            labels=('open','clear data','uninstall','clear cache','application permission')
            for y,label in zip((190,252,315,378,441),labels):
                if _inside_text(words,(650,y-20,1000,y+23))!=label:return None
            picture=frame.picture
            def white(x,y):return min(picture.getpixel((x,y)))>=225
            bands=[];start=None
            for y in range(130,475):
                on=all(white(x,y)for x in(900,1000,1080))
                if on and start is None:start=y
                elif not on and start is not None:
                    if y-start>=10:bands.append((start,y-1))
                    start=None
            if start is not None:bands.append((start,474))
            if len(bands)!=1:return None
            top,bottom=bands[0]
            if not 44<=bottom-top+1<=56:return None
            for y in(top+8,(top+bottom)//2,bottom-8):
                if(not all(white(x,y)for x in(645,900,1000,1080,1234))
                        or white(638,y)or white(1243,y)):return None
            if not all(white(x,y)for y in range(top+6,bottom-5)for x in range(860,1081,4)):return None
            focus=('open'if abs(top-165)<=4 else'clear_data'if abs(top-228)<=4 else None)
            if focus is None:return None
            label=focus.replace('_',' ')
            if(_inside_text(words,(650,top+6,1000,bottom-4))!=label
                    or _inside_text(words,(250,475,450,535))!=label):return None
            result=TvAppFrameReadout(TvLocation(),TvReadout(tv_keyboard=False),
                TvAppView(self.qualification_id,'app_info',focus,target))
            result.require_valid(self.qualification_id);return result
        except Exception:return None

    def decode_confirmation(self,frame,words,*,target_app):
        """Pure dialog pixels. target_app MUST come from a causal native ACK.

        __call__ NEVER labels this generic page. The retained session binds
        it only after its own current verified Clear Data dispatch completed.
        """
        try:
            if type(target_app)is not str or target_app not in _INFO_PACKAGES:return None
            if type(frame)is not _TvParseFrame or frame.picture.size!=(1280,720):return None
            _valid_words(words)
            if(_inside_text(words,(450,30,850,110))!='clear data'
                    or _inside_text(words,(330,250,950,310))!='select clear data to clear all the history from this application'
                    or _inside_text(words,(500,365,780,405))!='clear data'
                    or _inside_text(words,(500,420,780,460))!='cancel'):return None
            picture=frame.picture
            if any(max(picture.getpixel(point))-min(picture.getpixel(point))>4
                    or not 35<=min(picture.getpixel(point))<=50 for point in((40,40),(40,680),(1240,680))):return None
            def selected(top):
                return (all(min(picture.getpixel((x,y)))>=225 for x in(470,490,790,810)
                    for y in range(top+7,top+39,4))and
                    all(max(picture.getpixel((x,y)))<120 for x in(450,830)for y in(top+10,top+30)))
            clear,cancel=selected(360),selected(417)
            if clear==cancel:return None
            focus='confirm_clear'if clear else'cancel'
            # Cancel is meaningful navigation but never an executable app proof.
            if focus=='cancel':return None
            result=TvAppFrameReadout(TvLocation(),TvReadout(tv_keyboard=False),
                TvAppView(self.qualification_id,'clear_data_confirm',focus,target_app))
            result.require_valid(self.qualification_id);return result
        except Exception:return None
