"""One-shot PHONE menu-to-Remote recovery through separately owned ports.

No device I/O, Android/TV Back, launch, order or OTP implementation lives here.
The caller must supply a current physical fence and a finite/drained native tap
that invokes before_dispatch after preparation, immediately before input.
"""
import math
import threading
import time
from workers.jio_tv_phone import PhoneSample,PhoneLauncherView


class RemoteRestoreError(RuntimeError):
    def __init__(self,code='tv_phone_restore_held'):
        self.code=code;super().__init__(code)


class PhoneRemoteRestore:
    def __init__(self,*,observe,tap,guard,record,source_session,context,clock=time.perf_counter):
        if(any(not callable(p)for p in(observe,tap,guard,record,clock))
                or any(type(v)is not str or not 1<=len(v)<=160 for v in(source_session,context))):
            raise RemoteRestoreError('tv_phone_restore_config')
        self._observe,self._tap,self._guard,self._record,self._clock=observe,tap,guard,record,clock
        self._source,self._context=source_session,context
        self._thread=threading.get_ident();self._used=False;self._lock=threading.Lock()
        self._last_clock=-math.inf;self._sequence=0;self._captured=-math.inf

    def _now(self):
        value=self._clock()
        if type(value)not in(int,float)or not math.isfinite(value)or value<self._last_clock:
            raise RemoteRestoreError('tv_phone_restore_stale')
        self._last_clock=value;return value

    def _current(self):
        if threading.get_ident()!=self._thread or self._guard()is not True:
            raise RemoteRestoreError('tv_phone_restore_scope')

    def _fresh(self,sample,after):
        now=self._now()
        if(any(type(v)not in(int,float)or not math.isfinite(v)
                for v in(sample.started_at,sample.captured_at,after))
                or not after<sample.started_at<=sample.captured_at<=now or now-sample.started_at>2):
            raise RemoteRestoreError('tv_phone_restore_stale')

    def _read(self,after):
        self._current();value=self._observe(after=after);self._current()
        if(type(value)is not PhoneSample or value.source_session!=self._source or value.context!=self._context
                or type(value.sequence)is not int or value.sequence<=self._sequence
                or type(value.view)is not PhoneLauncherView or value.view.phone_keyboard is not False):
            raise RemoteRestoreError('tv_phone_restore_observation')
        self._fresh(value,max(after,self._captured));self._sequence=value.sequence;self._captured=value.captured_at
        return value

    @staticmethod
    def _target(view):
        back=('upper_back',(48,111,96,159));close=('close_apps',(624,424,672,472))
        if view.page=='remote'and view.controls in((('apps',(544,280,656,392)),),
                (('apps',(565,243,638,283)),)):return None
        if view.page=='installed_apps'and view.controls in((close,),
                (('myjio',(264,1330,452,1432)),close),
                (('myjio',(48,572,244,678)),close)):return close
        if view.page=='apps'and view.controls in((back,),
                (('jio_apps',(622,195,670,243)),back),
                (('jio_apps',(598,463,694,559)),back)):return back
        if view.page=='jio_apps'and view.controls in((back,),(('myjio',(239,815,311,847)),back)):return back
        raise RemoteRestoreError('tv_phone_restore_page')

    def _tap_once(self,sample,target,step,after):
        # Invocation-local cells: a retained first-Back callback must never
        # revive when a second Back creates its own dispatch window.
        name,bounds=target
        self._current();self._fresh(sample,after)
        self._checkpoint(step,sample.view.page,name,'intent_before_once_tap')
        active=True;called=False;invalid=False
        def before_dispatch():
            nonlocal called,invalid
            if not active or called or invalid or threading.get_ident()!=self._thread:
                invalid=True;raise RemoteRestoreError('tv_phone_restore_dispatch')
            called=True
            try:self._current();self._fresh(sample,after)
            except BaseException:
                invalid=True;raise
            return True
        try:
            ack=self._tap(bounds,before_dispatch=before_dispatch)
            if invalid or not called or(ack is not None and ack is not True):
                raise RemoteRestoreError('tv_phone_restore_dispatch')
        finally:active=False
        self._checkpoint(step,sample.view.page,name,'acknowledged')

    def _checkpoint(self,*args):
        ack=self._record(*args)
        if ack is not None and ack is not True:raise RemoteRestoreError('tv_phone_restore_checkpoint')

    def restore(self,*,after):
        if threading.get_ident()!=self._thread or not self._lock.acquire(blocking=False):
            raise RemoteRestoreError('tv_phone_restore_scope')
        try:
            if self._used:raise RemoteRestoreError()
            self._used=True
            if type(after)not in(int,float)or not math.isfinite(after)or after>self._now():
                raise RemoteRestoreError('tv_phone_restore_stale')
            sample=self._read(after)
            for step in range(3):
                target=self._target(sample.view)
                if target is None:return sample  # Observation, NOT TV/input clearance.
                if step==2:raise RemoteRestoreError('tv_phone_restore_budget')
                before=sample.view.page
                self._tap_once(sample,target,step+1,after)
                after=self._now();following=self._read(after)
                allowed={'installed_apps':{'remote'},'apps':{'remote'},'jio_apps':{'apps','remote'}}
                if following.view.page not in allowed[before]:
                    raise RemoteRestoreError('tv_phone_restore_no_progress_no_retry')
                sample=following
            raise RemoteRestoreError()
        finally:self._lock.release()
