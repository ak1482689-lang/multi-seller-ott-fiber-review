"""Restore Windows OCR's deskewed word rectangles to original pixels.

TextAngle describes clockwise rotation about the bitmap center. BoundingRect
belongs to the deskewed image, not necessarily the captured screen:
https://learn.microsoft.com/uwp/api/windows.media.ocr.ocrresult.textangle
https://learn.microsoft.com/uwp/api/windows.media.ocr.ocrword.boundingrect
No image pixels, matching regions, freshness or input authority change here.
"""
import math


def original_word_box(x, y, width, height, angle):
    values=(x,y,width,height)
    if (any(type(v) not in (int,float) or not math.isfinite(v) for v in values)
            or x<0 or y<0 or width<=0 or height<=0
            or x+width>1280 or y+height>720):
        raise ValueError('ocr_geometry_unqualified')
    if angle is None:return values
    if type(angle) not in (int,float) or not math.isfinite(angle) or abs(angle)>15:
        raise ValueError('ocr_geometry_unqualified')
    if angle==0:return values
    theta=math.radians(angle);c=math.cos(theta);s=math.sin(theta)
    points=[(640+c*(u-640)-s*(v-360),360+s*(u-640)+c*(v-360))
            for u,v in ((x,y),(x+width,y),(x,y+height),(x+width,y+height))]
    left,top=min(p[0] for p in points),min(p[1] for p in points)
    right,bottom=max(p[0] for p in points),max(p[1] for p in points)
    if left<0 or top<0 or right>1280 or bottom>720:
        raise ValueError('ocr_geometry_unqualified')
    return left,top,right-left,bottom-top
