"""Explicit private-only SAME-callback guard composition, NEVER a read cache.

Every invocation performs a new bounded reservation query. It carries both
private phase/revision checks and physical lease/recovery metadata to the
native factory, which still checks source, marker, expiry and local identity
AFTER that IO. Defaults/custom callables retain separate guard invocations.
"""
from dataclasses import dataclass,field


class TvSharedGuardError(RuntimeError):
    def __init__(self):super().__init__('tv_shared_private_guard_held')


class TvPrivateScopeGuard:
    def __init__(self,dispatcher,phase,revision):
        from workers.jio_tv_private_dispatch import TvPrivateDispatcher
        if(type(dispatcher)is not TvPrivateDispatcher or dispatcher._share_native_guard is not True
                or dispatcher._continuation is None or phase not in {'ready_request_otp','ready_verify_otp','ready_stb'}
                or type(revision)is not str or len(revision)!=64):raise TvSharedGuardError()
        self._dispatcher=dispatcher;self._phase=phase;self._revision=revision
        self._seal=(dispatcher,phase,revision,dispatcher._continuation,dispatcher._continuation.frozen())

    def require_binding(self,journal,binding,continuation):
        d=self._dispatcher
        if(self._seal!=(d,self._phase,self._revision,d._continuation,d._continuation.frozen())
                or d._share_native_guard is not True or d._journal is not journal
                or continuation is not d._continuation
                or(binding.qualification_id,binding.device_id,binding.source_uuid)!=
                   (d._qualification,d._device,continuation.source_uuid)):
            raise TvSharedGuardError()
        return True

    def native_snapshot(self):
        d=self._dispatcher
        if(self._seal!=(d,self._phase,self._revision,d._continuation,d._continuation.frozen())
                or d._share_native_guard is not d._original_share_native_guard or not d._share_native_guard
                or d._coalesced_reads is not True or d._original_coalesced_reads is not True
                or d._continuation is not d._original_continuation
                or d._continuation.frozen()!=d._continuation_frozen):
            raise TvSharedGuardError()
        current,lease,recovery=d._coalesced_reservation(native_details=True)
        if not d._matches(current):raise TvSharedGuardError()
        saved=current.get('tv_private_dispatch')
        if(type(saved)is not dict or saved.get('state')!=self._phase or saved.get('revision')!=self._revision
                or not d._same_reservation(saved.get('reservation'))):raise TvSharedGuardError()
        if self._seal!=(d,self._phase,self._revision,d._continuation,d._continuation.frozen()):
            raise TvSharedGuardError()
        return lease,recovery

    def __call__(self):
        self.native_snapshot()
        return True


@dataclass(frozen=True,repr=False)
class TvSharedNativeGuard:
    native:object=field(repr=False)
    private:object=field(repr=False)
    _seal:object=field(init=False,repr=False,compare=False)

    def __post_init__(self):
        if not callable(self.native)or type(self.private)is not TvPrivateScopeGuard:raise TvSharedGuardError()
        object.__setattr__(self,'_seal',(self.native,self.private))

    def intact(self):
        return self.native is self._seal[0] and self.private is self._seal[1]

    def __call__(self):
        if not self.intact():raise TvSharedGuardError()
        return self.native()


def shares_private(guard,private):
    return(type(guard)is TvSharedNativeGuard and guard.intact()
        and type(private)is TvPrivateScopeGuard and guard.private is private)
