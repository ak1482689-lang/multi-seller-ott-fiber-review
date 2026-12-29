"""Exact eight-connected binary outlines using row runs, no image/scene cache.

Only a supplied bounded 0/255 mask is consumed. Connectivity, component limit,
occupancy and all four edge-coverage thresholds match the old pixel flood fill.
This is pixel derivation only, never source freshness or input authorization.
"""
import re

_RUN=re.compile(b'\xff+')
_INVALID=bytes(0 if value in(0,255)else 1 for value in range(256))


def components(mask,width,height):
    if (type(mask)is not bytes or type(width)is not int or type(height)is not int
            or not 1<=width<=640 or not 1<=height<=360 or len(mask)!=width*height
            or mask.translate(_INVALID).count(1)):
        raise ValueError('tv_outline_mask_invalid')
    parents=[];ranks=[];all_runs=[];previous=[]
    def root(index):
        while parents[index]!=index:
            parents[index]=parents[parents[index]];index=parents[index]
        return index
    def join(first,second):
        first,second=root(first),root(second)
        if first==second:return
        if ranks[first]<ranks[second]:first,second=second,first
        parents[second]=first
        if ranks[first]==ranks[second]:ranks[first]+=1
    for y in range(height):
        offset=y*width;current=[];cursor=0
        for match in _RUN.finditer(mask,offset,offset+width):
            left,right=match.start()-offset,match.end()-offset-1
            index=len(parents);parents.append(index);ranks.append(0)
            run=(left,right,y,index);all_runs.append(run);current.append(run)
            while cursor<len(previous)and previous[cursor][1]<left-1:cursor+=1
            neighbor=cursor
            while neighbor<len(previous)and previous[neighbor][0]<=right+1:
                join(index,previous[neighbor][3]);neighbor+=1
        previous=current
    grouped={}
    for left,right,y,index in all_runs:
        component=grouped.setdefault(root(index),[]);component.append((left,right,y))
        if len(grouped)>2048:return None
    return list(grouped.values())


def _covered(intervals):
    total=0;finish=-1
    for left,right in sorted(intervals):
        if right>finish:
            total+=right-max(finish,left-1);finish=right
    return total


def rectangles(mask,width,height):
    groups=components(mask,width,height)
    if groups is None:return []
    result=[]
    for runs in groups:
        left=min(run[0]for run in runs);right=max(run[1]for run in runs)
        top=runs[0][2];bottom=runs[-1][2]
        w,h=right-left+1,bottom-top+1
        pixels=sum(end-start+1 for start,end,_ in runs)
        if w<20 or h<12 or pixels/(w*h)>=.45:continue
        edges=(len({y for start,_,y in runs if start<=left+2})/h,
            len({y for _,end,y in runs if end>=right-2})/h,
            _covered((start,end)for start,end,y in runs if y<=top+2)/w,
            _covered((start,end)for start,end,y in runs if y>=bottom-2)/w)
        if min(edges)>=.7:result.append((left*2,top*2,(right+1)*2,(bottom+1)*2))
    return result
