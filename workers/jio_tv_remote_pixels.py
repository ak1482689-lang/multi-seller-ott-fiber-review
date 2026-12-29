"""Exact demonstrated720x1600 icon-only JioHome Remote, not input authority.

Only public controls below the account header are represented by the masks.
All nine glyphs AND the surrounding controller layout must match. No search,
rescaling of a foreign phone layout, inferred accessibility IDs or guessed tap
is returned. Foreground/boot/lock/current capture guards remain with callers.
"""
import base64
from io import BytesIO
import zlib

from PIL import Image

from workers.jio_tv_phone import PhoneLauncherView

_PUBLIC_MASKS = (
    'c-pm8v1-FG5IvJnFU6T^S}^S|WXupS9lCeO8R{uZhGt5)76NhqA%X@1oixN>;om59&?n>rOx!2QN^59J+9pSyo^`s@JDsiMdDBv9$3$pOL|C((hjX_+UTL=Del}({(FwD#Q{zbaj9D7DSzu#Z)>#%PA>mcZk{LtF_lzI-j(Nl~VQe4~q*++L)jUXU2BPV=Z1d7Bj~I_&!3dGiOr_O^4~4qAT%D<A`FW1qE}I3@qud;GUvqtJ_CK8O+xM~V5DG!2W~rM67U7()1v=s8Zr$b4PZpPy%{Jb*h&R8F`-@c-6;<T{tzz*8ELuhNYO#2>&}$kOOW?)Ly$qm3TLu)^R<(%MKG9=9)Q^ZRdqhE(j%U!J4)mc}KwF`PHCz)w)iq`ClV8WS4=dl@rM07`W3{4<jRW*L>J#-Yp#^<a>t~05-PDQvEROsl#<%tG?x_hdEJ-PiDGd#mo>JPsY^e$2o^-s;Lw@kT0#1Pwpgv!L$6?*ybD(#mZ@|1y?6XFH%PXQyjJr6a?8|*L_Y3m|@L$lx6!)XQQ|1GT9iLP'
)
_MASKS = zlib.decompress(base64.b85decode(_PUBLIC_MASKS))
assert len(_MASKS) == 1664
_CENTERS = (('apps',600,336),('keyboard',120,336),('up',360,560),('left',136,784),
    ('right',584,784),('down',360,1008),('ok',360,784),('back',120,1232),('home',600,1232))
_BODY = tuple((v >> shift) & 3 for v in _MASKS[:512] for shift in (0,2,4,6))
# Only this non-navigation icon changes when TV sound is muted. These exact
# sampled points fall inside its demonstrated (64,1336)-(176,1448) circle.
# All nine navigation glyphs and the rest of the controller body stay required.
_MUTE_SAMPLES = frozenset(row*32+column for row in range(57,63) for column in range(1,7))
_ICONS = tuple(tuple((v >> shift) & 1 for v in _MASKS[512+i*128:640+i*128]
    for shift in range(8)) for i in range(9))


def _icon_box(name, x, y):
    return (x-48,y-32,x+48,y+32) if name == 'ok' else (x-32,y-32,x+32,y+32)


def parse_remote_pixels(png, *, ime_visible):
    unknown = PhoneLauncherView()
    try:
        if type(png) is not bytes or not 8 <= len(png) <= 2*1024*1024 or ime_visible is not False:
            return unknown
        with Image.open(BytesIO(png)) as source:
            if (source.format != 'PNG' or source.size != (720,1600)
                    or source.mode not in {'RGB','RGBA'} or getattr(source,'n_frames',1) != 1):
                return unknown
            source.load()
            if source.mode == 'RGBA':
                with source.getchannel('A') as alpha:
                    if alpha.getextrema() != (255,255):
                        return unknown
            # NEAREST selects original pixels and RGB/L conversion is
            # pointwise. Convert only the exact selected tiles, not two full
            # 720x1600 buffers. Full PNG/opacity checks above stay mandatory;
            # no rescaling of a foreign layout, frame/readiness cache or mask
            # tolerance change is introduced.
            with source.crop((40,250,680,1460)) as region, region.resize((32,64),Image.Resampling.NEAREST) as tile:
                with tile.convert('RGB') as colors:
                    raw = colors.tobytes()
                    if any(max(raw[i:i+3])-min(raw[i:i+3])>8 for i in range(0,len(raw),3)):
                        return unknown
                with tile.convert('L') as body:
                    values = tuple(0 if v<160 else 1 if v<248 else 2 for v in body.tobytes())
                if sum(a!=b for i,(a,b) in enumerate(zip(values,_BODY)) if i not in _MUTE_SAMPLES) > 20:
                    return unknown
            for (name,x,y), expected in zip(_CENTERS,_ICONS):
                with source.crop(_icon_box(name,x,y)) as region, region.resize((32,32),Image.Resampling.NEAREST) as tile:
                    with tile.convert('L') as icon:
                        actual = tuple(v<140 for v in icon.tobytes())
                if sum(a!=b for a,b in zip(actual,expected)) > 6:
                    return unknown
        return PhoneLauncherView('remote', (('apps',(544,280,656,392)),), False)
    except (ValueError,TypeError,OSError,IndexError):
        return unknown


# Public three launch tiles and selected Home navigation ONLY. No account,
# header, notification, recommendation, customer or device text is retained.
_HOME_SPECS=(((16,240,540,465),(96,40)),((32,1368,192,1504),(32,24)))
_HOME_PACKED=(
    'c-rlni;|-t5JjWB-~a!&bD<5BxX}>Bsi_^PF3X@caJb!&n3z%=Hf-3i-(wMnBPEt6_dQ?g{J7`0&d)W`GLSB1tLK+G@7Tl^qMpt#?fK`*k=9SjooeWnb01TP`3Q3{*^teIq<w@b7iG2p+jpKWp4qpp+>|}S=b@pOCG$xOBJgo{KE@~FQxFAVf0R!;8eDOjW$ANAKDbm7Srv>dMtuA(pXz)!Vb0p|=f}|&Hy-tU`Jj{11~gSPAG`ChIuIW%g694)#18YJfCV3Sk6#L2)TrH29OC0M9Ghp;C1peG#U~OUwLs9qYu1eqi3e(_k(+A*L(R*yb|${iTPQPySr`vo=lRgIl7tNS-0xOB_z;jK%7m)oNkRe+rkLisBOj*htV~8kiZcETpLpl9<RA2(B8z#&LKi+Tptx~)lcuKqtelWgBYN{e;U%pppR*7*j_)FB<dgNjTH>Gb^ASD>e{%Jmd3;(izk*Lzk#>_ZH=)2v+EaXJ2xR^tg*L74yL|9?<+FMkeI}nUegU6JC?JA(SV?+pd!gLt1I-8<vn~6;Y)~edE@ld@mxE}DFA|UXCl4dU2+kFJ2oYuhWU`ioI-H*y`Mhzy!AEUuyca}y$7}npUr&g*WZL3*X8l@!i*b2p!i;aZxp9B^ll$lH-!E2hNIxVS8wQ_F&Ig~tXYkp*?P*aHLTjCun0ekAdkddwn*Jv~Ap{x}ot)H<Qp?6eN;#E+8uASO&N;>yF8y*oxTOw+KGsS1-tP#YML)O%5mr9mzZ-aOOWE@O5g*QZ?E^d;W6&ro1=E36aDtjYn|}a#r9+yI+Of@982R~7d_i)QZBU5q>IgyNh!pY2AJT2-Q>P5VMz)#mg)Y@7?h;?!`5;0mNv^tAKT<}jd|W9X{XSn^5oa8cC06?1@|>=GGq~BxmCmo5*71I@RXly)(q8(0`K9yN%lY_!!iML@|0fI^Hf-3i-(ijG{-3ok#q@*N',
    'c-rIV9|c1OFtBq$5Y<iQ;O2#!Obc6(4d>+HgK(KSd8lYUA3r}E7Z0*UG;%*Oms)_ClN%oFw2S3YFx(0R1_n4uYxCLJ*^wDQ5+cRK#6&Ik<6%$^`1trn6U-<;0|2Wvfe!')
_HOME_MASKS=tuple(zlib.decompress(base64.b85decode(value))for value in _HOME_PACKED)
assert tuple(map(len,_HOME_MASKS))==(11520,2304)


def parse_home_remote_tile(png,*,ime_visible):
    """Opt-in exact demonstrated Home -> Remote tile, never TV input proof."""
    unknown=PhoneLauncherView()
    try:
        if type(png)is not bytes or not 8<=len(png)<=2*1024*1024 or ime_visible is not False:return unknown
        with Image.open(BytesIO(png))as image:
            if(image.format!='PNG'or image.size!=(720,1600)or image.mode not in{'RGB','RGBA'}
                    or getattr(image,'n_frames',1)!=1):return unknown
            image.load()
            if image.mode=='RGBA'and image.getchannel('A').getextrema()!=(255,255):return unknown
            for(box,size),expected in zip(_HOME_SPECS,_HOME_MASKS):
                with image.crop(box).resize(size,Image.Resampling.NEAREST)as tile, tile.convert('RGB')as rgb:
                    actual=bytes(value//16 for value in rgb.tobytes())
                if sum(a!=b for a,b in zip(actual,expected))>6:return unknown
        return PhoneLauncherView('jiohome_home',(('open_remote',(32,264,184,431)),),False)
    except (ValueError,TypeError,OSError,IndexError):return unknown


# Exact public Family Room TV connection-lost sheet and disabled controls.
# This opt-in view is NOT a Remote or a TV key grant. No clock/account pixels.
_LOST_SPECS=(((32,1248,688,1496),(164,62)),((64,488,656,1088),(74,75)),((544,280,656,392),(28,28)))
_LOST_MASKS=tuple(zlib.decompress(base64.b85decode(value))for value in (
    "c%1E>jgq4v5QGo&zb5hh-}dIxXYUAXLZTbR^jE1A;sghpL1fkKx_<<*UYe%qdgk^;yaNgSIb1H6xm^%K2qA<JLQG8Cw%6-*s@eW#vq8ejEU_;%E9csCI-LrSPM<yYbCfftWv)YzIoE~N@px>S2I=$pj2wDpIo1>4+t=6EcDv;+GzHRDf~60K1M<<xC=I*z`+ZtMxHU3G@s{2nCN4L8junVBEkn|ID3%%Tc026#6@(is0kuFykg#7N;T?$Tm6lBS6DB6_-i4&ch4kKY<e2C%FrV2yV1Qbfjv<L_>_P+j5>f}eB|&L+IBMY?LxHKdK8S#6!J|V&Uk<hQea6fVH((Pvkgb<5nfS`0b4GQ1jdr{1{%rW!^orcUdtwnyH&8VnxvY_8!V=(zEF{v}@A4%ulWA}1_eSwjqP0Jwd1%gC0P^VYInp`|N2=iBI_p5TUcO`!b?ixk+N;dZWwU$uLpwT$Ao><nFw#0}7O9r*%4%($3IjrR4CEQa<gjAR5}}d$;Hwj*?GPneTiTzv{psF*o^>Fq*F&u_H45W64<p)tMwUD;CG)GPnCmq9EZ^c9_Psm&PgE{<Q*auZ1Vn2U3}P9qCA3Avx3Y+6X}w<JG2AD@c5d&)l-T9fd*)`GbN)mvGn}fi%d1rAhjSZTM^iyuT$o;%t6-Vyr)y-tHUf!piTcjT^C$ByblK3&H4{_W&qcFKKp|PaFtg?c4HVZ)#)21XDO?}09LBO=9uJAuez7;Zk{}iZ7ngool8RP-Lcb)AwDl7#H?bRF9ZU!zgb+dqA%qY@2qDBQ;70D*muj1)!Cw=2hq;)L#s1}`ZQJbACE_*wo&3vW`5sn5EjNPJ;^$&n?9eSfoYnNqrye-POm*ZDXK%VsczKasN^}lnKJ|vK)9Ez+jb8V!t-2wFWj<?MXi2J@q(N(>**N|wW6QxkipaE0+^1v-KH$mcd42Ono8w_o^u*>!>66jk-XGoE_O(M7jmor4n3cFa`&jfWUhB}eC%^q&h-?A-MwiAW<C^8r-fxa4?UT&3{uZf&o?zd6{FY84fqdAo9QKD2x!0sM->!+cwggrZqIULLM=JbMTw8*xSW!328V5HDg`upz0|%$I8LwOGsN%#nq5FNU(*o1YG5F(h{fhGqZwaL$Dft!!OEb*(`~9bBorYxSD{f81)_54#IKO8%?^E(himcW=P-Mw>w!nwb_hdh4<97O&wH|-<@tKT?k*CHD2C}FQf9`&0IpO@Fx&eGqRJ5AmU+N`Zqn2QK+gm}_&BEojh?dY35<OYG92VXWtLC~Gba^F&5JCu1DR?dU++K)xfR$K1JFt4XA#=MUeg*%JQ~v_$AI={",
    "c%1FoF$#b%5Cp&nB*g#!)_@>Etir0OGliY&ElG7Q3jmN*N~yIzJ;fz@wf=0aeYGF}000006SnPfBxf_mro!ho+o`XQQG2go_}uFL>UMpqc>WD<o#u><vNtn$3IG5A006w*Vc-5e+5aN|z#pv64$dq",
    "c%0+s9|fae6wnZGBLPhA@HP|K9IV_y0)|R>j^sER1*2fV0RZ$QhXD"))
_RECONNECT_CONTROL=(('try_again',(416,1388,650,1462)),)


def parse_lost_remote_pixels(png,*,ime_visible,device_label):
    """Only demonstrated same-device Try Again, never generic popup dismissal."""
    unknown=PhoneLauncherView()
    try:
        if (device_label!='Family Room TV' or ime_visible is not False or type(png)is not bytes
                or not 8<=len(png)<=2*1024*1024):return unknown
        with Image.open(BytesIO(png))as image:
            if(image.format!='PNG'or image.size!=(720,1600)or image.mode not in{'RGB','RGBA'}
                    or getattr(image,'n_frames',1)!=1):return unknown
            image.load()
            if image.mode=='RGBA'and image.getchannel('A').getextrema()!=(255,255):return unknown
            for(box,size),expected in zip(_LOST_SPECS,_LOST_MASKS):
                with image.crop(box).resize(size,Image.Resampling.NEAREST).convert('RGB')as tile:
                    actual=bytes(v//16 for v in tile.tobytes())
                if len(actual)!=len(expected)or sum(a!=b for a,b in zip(actual,expected))>6:return unknown
        return PhoneLauncherView('remote_reconnect',_RECONNECT_CONTROL,False)
    except(ValueError,TypeError,OSError,IndexError):return unknown
