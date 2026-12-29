"""Exact callable binding for one native factory's fresh READ authority.

No cache, receipt lifetime, I/O, input grant or caller-selected fallback. The
same actual guard runs on EVERY call. A trusted read-only handoff can identify
its exact shared guard instead of repeating it around pure association work.
"""
from dataclasses import dataclass,field


@dataclass(frozen=True,repr=False)
class TvNativeReadAuthority:
    binding:object=field(repr=False)
    guard:object=field(repr=False)

    def __post_init__(self):
        from workers.jio_tv_native_scene import TvNativeSceneBinding
        if type(self.binding)is not TvNativeSceneBinding or not callable(self.guard):
            raise ValueError('tv_read_authority_unqualified')
        self.binding.require_valid()

    def __call__(self,expected):
        binding,guard=self.binding,self.guard
        if expected is not binding:raise ValueError('tv_read_authority_unqualified')
        value=guard()
        if self.binding is not binding or self.guard is not guard:
            raise ValueError('tv_read_authority_unqualified')
        return value
