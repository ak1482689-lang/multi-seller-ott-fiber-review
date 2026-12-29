"""Only demonstrated public gallery headers/close and exact MyJio tile.

Apps exposes Back only: its Jio Apps section body is NOT fully calibrated by
the saved header. Do not infer a section arrow/position from the title alone.
Only exact720x1600 original pixels and an explicitly hidden native IME qualify;
this pure classifier is not source freshness, job ownership or input authority.
"""
import base64
from io import BytesIO
import zlib
from PIL import Image

from workers.jio_tv_phone import PhoneLauncherView

_RAW=zlib.decompress(base64.b85decode(
    'c-rliv5tc<42H2pc94?yA=0rYl7m$C8;<wsBV-^?c@7ScwuxBohDx>6>MOtF*p^+Kdw0_px`|&M)?~Hmrm71Lg2sW;8sS;z2b~<~(}3x*m|oXX97zF;tLi}d2*vwt)G?k{&+!F5=!m8IKvI5<9KgU!p~LA~?4`cYKlTRmUmb6r4^`I%JN5EQnUcN@tgz5E!c@}})>43a`lGfzwphI%20D+$N_qar7++WGvjSu#zcl~0+5&x{f2?S0$S^Dk?}2P$_K|1iu-WO7oILaV%rW8~H9qqPPmx37TVe`1ttn{apOw54-#oeQ{7s<`zEA$-`DCBiyW=@se)tp5dz{FgnJ!tEu=sG6%XzMhOU5tt<~_-K#Rrzxe!8sBdH?Ch@}K`jv?WR;rp?@!21F~A+*Z}~q8*jw7h&H@t)#X5j+5qOG*TUmpv1m@*&6=EO8x>*LlrC'))
assert len(_RAW)==2304
_MASKS=tuple(tuple((v>>shift)&3 for v in _RAW[i*768:(i+1)*768]for shift in(0,2,4,6))for i in range(3))
_BACK=('upper_back',(48,111,96,159))
_SHEET_SPECS=(((48,516,500,562),(128,16)),((624,424,672,472),(24,24)))
_SHEET_PACKED=(
    'c$~$L!3w}I2t!+#cLn{Q3VK&q|NmFko>w{;jD?WPGX#78S2;~1<b1`cl~xEigj@0Z4SA$c+6V|+^t~ohwFHFVRiE=9wRAGf6<5c(ub>5XpGuD%e&pZi0&ZWM{{',
    'c${^Ou@L}42m;5z66{BV&kfxETX`iv0|pTg9y9PkgF!)p6T8Ovo@hH$<)OFmWK29av2K?fqmouhiTLX)KMo=)Zv')
_SHEET_MASKS=tuple(tuple((v>>shift)&3 for v in zlib.decompress(base64.b85decode(packed))
    for shift in(0,2,4,6))for packed in _SHEET_PACKED)
assert tuple(map(len,_SHEET_MASKS))==(2048,576)
_SHEET_MYJIO_BOX=(264,1330,452,1432)
_SHEET_MYJIO_SIZE=(64,40)
_SHEET_MYJIO_PACKED='c${0s#DEOeuR`H6G-#pn5AZ?g4_~43To5`ulo!H)7*`M)dKH-;5E>fFjATp*kk5$34+rvjk!%SK4GU#O=0}Ewnj-iPp^>3z{ApRD$o!epmZI>ZmQ6+DqsT9fnzjm!pM_*T&^;*jf%!=81N#Tb{R}Z^{zHTZ%mK*8F(8E>%m#Y~S^@<QbUrK@K<EYr1}<biLl2D4g=P{TDi<TYpr@x*Xz2|ATbD9V'
_SHEET_MYJIO_MASK=tuple((v>>shift)&3 for v in zlib.decompress(base64.b85decode(_SHEET_MYJIO_PACKED))for shift in(0,2,4,6))
assert len(_SHEET_MYJIO_MASK)==2560
_RECENT_SPECS=(((48,516,500,562),(128,16)),((48,707,500,752),(128,16)))
_RECENT_PACKED=(
    'c$~$~!3qQ+2!LUOx+mEC6zE++-~UynW=`&0_Oh&p2tNKY;=j}UoN(VI?B#Yl`Qz*DsI!DuniEQJsXf1;C}a+T(Ygd1<7Y2mPPGr%4#uX*7oFZ27jLKCOWvP!Z70{++Zd&J?qlTda{Yz>crJF;n(P',
    'c$~$KK?;CC2t^&p{RrcI92oZsdH<_4)iNmvqKEv=^P>^};``7HUSD|<5Fl*EO+c?Zq~=UMW}uCvuib&laI9!c)@N_jb$YFldC=p&76HtEJmIh#`|Q7A11^x8q5')
_RECENT_MASKS=tuple(tuple((value>>shift)&3 for value in zlib.decompress(base64.b85decode(packed))
    for shift in(0,2,4,6))for packed in _RECENT_PACKED)
_RECENT_MYJIO_BOX=(48,572,244,678)
_RECENT_MYJIO_PACKED='c${0M#ef8MtXjo|%>S_J6$1)bWd)VshtMma+T*W6=mik%4xypE5I!H6iU|!h1v3sXfvJ$tP>6;G2tO1EQ20~BLYcuVF#ka4w6IV{1m7Vv3T6S6KWkbPDt}oPDnBh1AAjYnWtk}aY15*R>^lH*A37h&eF*nM`Qd1Mp#MdY`2{fNL-_|_#zFb;@P+Z=fI55wCItu=8r}*DFg_ntodU!?2O#m;z`y|!UVxHZ;PDLyE6~#mdU{%gmfipa96S^'
_RECENT_MYJIO_MASK=tuple((value>>shift)&3 for value in zlib.decompress(base64.b85decode(_RECENT_MYJIO_PACKED))for shift in(0,2,4,6))
assert tuple(map(len,_RECENT_MASKS))==(2048,2048)and len(_RECENT_MYJIO_MASK)==2560


def _colors(image,box,size):
    with image.crop(box).resize(size,Image.Resampling.NEAREST)as crop:
        raw=crop.tobytes()
    values=[]
    for i in range(0,len(raw),3):
        r,g,b=raw[i:i+3]
        values.append(2 if r>160 and g<110 and b<130 else 0 if max(r,g,b)<180 else 1)
    return tuple(values)


def parse_gallery_pixels(png,*,ime_visible):
    return _parse_gallery_pixels(png,ime_visible=ime_visible,sheet_launch=False)


def parse_gallery_launch_pixels(png,*,ime_visible):
    """Explicit saved MyJio logo+label mapping; NOT native input admission.

    The unchanged default parser still exposes only sheet-close. A missing or
    changed MyJio tile can never produce a guessed launch control.
    """
    return _parse_gallery_pixels(png,ime_visible=ime_visible,sheet_launch=True)


def _sheet_myjio_colors(image,box=_SHEET_MYJIO_BOX):
    with image.crop(box).resize(_SHEET_MYJIO_SIZE,Image.Resampling.NEAREST)as crop:raw=crop.tobytes()
    values=[]
    for i in range(0,len(raw),3):
        r,g,b=raw[i:i+3]
        values.append(0 if b>r+35 and b>g+15 else 1 if r>150 and r>g+45 and r>b+35
            else 2 if min(r,g,b)>170 else 3)
    return tuple(values)


def _parse_gallery_pixels(png,*,ime_visible,sheet_launch):
    unknown=PhoneLauncherView()
    try:
        if type(png)is not bytes or not 8<=len(png)<=2*1024*1024 or ime_visible is not False:return unknown
        with Image.open(BytesIO(png))as source:
            if (source.format!='PNG'or source.size!=(720,1600)or source.mode not in{'RGB','RGBA'}
                    or getattr(source,'n_frames',1)!=1):return unknown
            source.load()
            if source.mode=='RGBA':
                with source.getchannel('A')as alpha:
                    if alpha.getextrema()!=(255,255):return unknown
            with source.convert('RGB')as image:
                header=_colors(image,(48,105,425,166),(128,24))
                jio=sum(a!=b for a,b in zip(header,_MASKS[0]))<=8
                apps=sum(a!=b for a,b in zip(header,_MASKS[1]))<=8
                # Newer JioHome opens a sheet, NOT the old full-page gallery.
                # Recognize title AND its actual X; never invent a Jio Apps
                # section or expose MyJio/other tiles from this calibration.
                sheet_parts=tuple(sum(a!=b for a,b in zip(_colors(image,box,size),mask))<=limit
                    for(box,size),mask,limit in zip(_SHEET_SPECS,_SHEET_MASKS,(4,2)))
                recent=all(sum(a!=b for a,b in zip(_colors(image,box,size),mask))<=4
                    for(box,size),mask in zip(_RECENT_SPECS,_RECENT_MASKS))and sheet_parts[1]
                # A partial/covered sheet must not expose old gallery controls
                # behind it merely because its other public landmark is lost.
                if(jio or apps)and(any(sheet_parts)or recent):return unknown
                if recent:
                    # Observed587: Recent MyJio tile shifts the Installed Apps
                    # title down. Require BOTH exact public titles and X.
                    if any(min(image.getpixel(point))<245 for point in((360,400),(300,480),(600,530))):return unknown
                    controls=(('close_apps',(624,424,672,472)),)
                    if sheet_launch and sum(a!=b for a,b in zip(_sheet_myjio_colors(image,_RECENT_MYJIO_BOX),_RECENT_MYJIO_MASK))<=8:
                        controls=(('myjio',_RECENT_MYJIO_BOX),)+controls
                    return PhoneLauncherView('installed_apps',controls,False)
                sheet=all(sheet_parts)
                if sheet:
                    if jio or apps or any(min(image.getpixel(point))<245
                            for point in((360,400),(300,480),(600,530))):return unknown
                    controls=(('close_apps',(624,424,672,472)),)
                    if sheet_launch and sum(a!=b for a,b in zip(_sheet_myjio_colors(image),_SHEET_MYJIO_MASK))<=8:
                        controls=(('myjio',_SHEET_MYJIO_BOX),)+controls
                    return PhoneLauncherView('installed_apps',controls,False)
                if jio==apps:return unknown
                if apps:return PhoneLauncherView('apps',(_BACK,),False)
                tile=_colors(image,(220,710,330,855),(48,64))
                if sum(a!=b for a,b in zip(tile,_MASKS[2]))>8:return unknown
                return PhoneLauncherView('jio_apps',(('myjio',(239,815,311,847)),_BACK),False)
    except(ValueError,TypeError,OSError):return unknown
