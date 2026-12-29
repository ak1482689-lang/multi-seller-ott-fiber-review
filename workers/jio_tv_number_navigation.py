"""Single-use observed Home-to-number-editor navigation, not a live backend.

The caller must persist the existing `open_number_editor` intent BEFORE calling
open, and provide bounded physical ports retaining the real device fence. Guard
must check the current job/device/scope immediately before every input. This
requires remote(key, before_dispatch=...) to invoke its one-shot callback after
preparation, on the calling thread, immediately before physical dispatch. No
fallback to a remote without that hook is permitted. This
controller never generates an OTP, types, clears data, retries or establishes
source liveness/STB identity. New instances do not replace durable replay guards.
"""
import asyncio
import math
import re
import threading
import time

from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_scene import PhoneEvidence, TvScene
from workers.jio_tv_freshness import seal_freshness,freshness_limit,configured_age,scene_freshness,AGE_UNSET
from workers.jio_tv_freshness import TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy


class TvNumberNavigationError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def _finite(value):
    return type(value) in {int, float} and math.isfinite(value)


class TvSceneCursor:
    """Shared number-control scene validation; no input or recovery permission.

    `observe(after=...)` must obtain a paired scene whose original capture START
    follows the previous input's completed monotonic watermark. No cached focus
    or captured-at relabelling is accepted. Input controllers own single-use/
    held lifecycle and durable reservation; this cursor grants no replay rights.
    Phone keyboards remain closed-only unless explicitly opted into paired,
    equal Boolean layer evidence; that opt-in grants no input authority.
    """

    def __init__(self, *, observe, guard, source_session, source_uuid,
                 phone_session, context, clock=time.monotonic, max_age=AGE_UNSET,
                 allow_phone_keyboard=False,freshness_policy=None,refresh_dispatch=False,input_headroom_seconds=0.0):
        try:
            self._freshness_policy=freshness_policy;self._freshness_seal=seal_freshness(freshness_policy)
            max_age=configured_age(freshness_policy,self._freshness_seal,max_age)
        except Exception:raise TvNumberNavigationError('tv_number_config_invalid')from None
        if (any(not callable(port) for port in (observe, guard, clock))
                or any(not isinstance(value, str) or not 1 <= len(value) <= 160
                       for value in (source_session, source_uuid, phone_session, context))
                or not _finite(max_age)
                or type(allow_phone_keyboard) is not bool or type(refresh_dispatch)is not bool
                or not _finite(input_headroom_seconds)or not 0<=input_headroom_seconds<max_age
                or(input_headroom_seconds>0 and not refresh_dispatch)):
            raise TvNumberNavigationError("tv_number_config_invalid")
        self._observe, self._authorize = observe, guard
        self._source_session, self._source_uuid = source_session, source_uuid
        self._phone_session, self._context = phone_session, context
        self._clock, self._max_age = clock, max_age
        self._allow_phone_keyboard = allow_phone_keyboard
        self._refresh_dispatch = refresh_dispatch
        self._input_headroom=input_headroom_seconds
        self._last_sequence = self._last_phone_sequence = 0
        self._last_capture = self._last_phone_capture = -math.inf

    def _now(self):
        freshness_limit(self._freshness_policy,self._freshness_seal)
        now = self._clock()
        if not _finite(now):
            raise TvNumberNavigationError("tv_number_scene_stale")
        return now

    def _guard(self):
        result = self._authorize()
        if result is not None and result is not True:
            raise TvNumberNavigationError("tv_number_unowned")

    def _recent(self, value):
        scene_freshness(value,self._freshness_policy,self._freshness_seal)
        limit=configured_age(self._freshness_policy,self._freshness_seal,self._max_age)
        now = self._now()
        before, phone = value.phone_before, value.phone
        if (any(not _finite(moment) for moment in (value.started_at, value.captured_at,
                value.observed_at, before.started_at, before.captured_at,
                phone.started_at, phone.captured_at))
                or not before.started_at <= before.captured_at < value.started_at
                <= value.captured_at < phone.started_at
                <= phone.captured_at <= value.observed_at <= now
                or now - before.started_at > limit
                or now - value.started_at > limit
                or now - phone.started_at > limit):
            raise TvNumberNavigationError("tv_number_scene_stale")

    def _read(self, after):
        self._guard()
        value = self._observe(after=after)
        self._guard()
        return self._accept(value,after)

    @staticmethod
    def _confirmation_shape(value):
        records=(value,value.phone_before,value.phone,value.native,value.editor,
                 value.phone_visual,value.freshness_policy)
        return tuple((type(record),tuple((name,type(getattr(record,name)),getattr(record,name))
            for name in getattr(record,'__dataclass_fields__',{})))for record in records)

    def _read_confirmation(self, after):
        """Retain a timely post-ACK observation, NOT permission for another key.

        Ownership IO after acquisition can be slow. Validate the original age
        BEFORE that IO, then require unchanged evidence and fresh ownership.
        Every subsequent physical dispatch still checks its own original age.
        The normal input/navigation reader above remains unchanged.
        """
        self._guard()
        value=self._accept(self._observe(after=after),after)
        shape=self._confirmation_shape(value)
        self._guard()
        if shape!=self._confirmation_shape(value):
            raise TvNumberNavigationError('tv_number_scene_unowned')
        scene_freshness(value,self._freshness_policy,self._freshness_seal)
        if self._now()<value.observed_at:
            raise TvNumberNavigationError('tv_number_scene_stale')
        return value

    def _accept(self,value,after):
        """Validate an original scene, with no timestamp repair or input grant."""
        if (not isinstance(value, TvScene) or value.source_session != self._source_session
                or value.source_uuid != self._source_uuid or value.context != self._context
                or not isinstance(value.phone, PhoneEvidence)
                or not isinstance(value.phone_before, PhoneEvidence)
                or not isinstance(value.native, TvLocation) or not isinstance(value.editor, TvReadout)):
            raise TvNumberNavigationError("tv_number_scene_unowned")
        before, phone = value.phone_before, value.phone
        if (any(sample.source_session != self._phone_session or sample.context != self._context
                or sample.unlocked is not True or sample.foreground is not True
                or type(sample.keyboard) is not bool
                or (not self._allow_phone_keyboard and sample.keyboard is not False)
                or type(sample.sequence) is not int
                for sample in (before, phone))
                or before.keyboard is not phone.keyboard
                or not self._last_phone_sequence < before.sequence < phone.sequence
                or type(value.sequence) is not int or value.sequence <= self._last_sequence):
            raise TvNumberNavigationError("tv_number_scene_unowned")
        self._recent(value)
        if (value.started_at <= max(after, self._last_capture)
                or before.started_at <= self._last_phone_capture):
            raise TvNumberNavigationError("tv_number_scene_stale")
        self._last_sequence, self._last_capture = value.sequence, value.captured_at
        self._last_phone_sequence, self._last_phone_capture = phone.sequence, phone.captured_at
        return value

    @staticmethod
    def _view_signature(scene):
        return tuple((type(getattr(view,name)),getattr(view,name))
            for view,kind in((scene.native,TvLocation),(scene.editor,TvReadout))
            for name in kind.__dataclass_fields__)+(
                (type(scene.phone_before.keyboard),scene.phone_before.keyboard),
                (type(scene.phone.keyboard),scene.phone.keyboard))

    def _dispatch(self, value, remote, key):
        """Seal the selected scene to one synchronous physical boundary.

        Callers perform their initial guard/recency check before entering the
        adapter. Its preparation may be slow: only this final callback can
        authorize input. It cannot be deferred, reused or moved to a thread;
        swallowing a failed callback cannot manufacture an acknowledgement.
        The explicit prepared reread option may replace an expired but
        previously valid scene ONCE with a genuinely new identical-state scene.
        It never changes an old scene's time or replays an attempted key.
        """
        active, called, invalid = True, False, False
        owner_thread = threading.get_ident()
        view_signature=self._view_signature
        original_view=view_signature(value)if self._refresh_dispatch else None

        def before_dispatch():
            nonlocal called, invalid
            if not active or called or invalid or threading.get_ident() != owner_thread:
                invalid = True
                raise TvNumberNavigationError("tv_number_action_uncertain")
            called = True
            try:
                self._guard()
                selected=value
                if self._refresh_dispatch and view_signature(value)!=original_view:
                    raise TvNumberNavigationError('tv_number_transition_unconfirmed')
                now=self._now()
                if (self._refresh_dispatch and now>=value.observed_at
                        and now-value.phone_before.started_at>self._max_age-self._input_headroom):
                    # Slow preparation may age a previously valid scene. Read
                    # ONCE, before any native input, and require the identical
                    # page/focus/field. No old timestamp or failed read is
                    # repaired, and a changed screen cannot inherit this key.
                    selected=self._read(now)
                    if view_signature(selected)!=original_view:
                        raise TvNumberNavigationError('tv_number_transition_unconfirmed')
                    self._guard()
                self._recent(selected)
                # Optional native completion reserve: reject BEFORE a key if
                # even the one genuinely new frame leaves too little room.
                # No larger scene/ACK deadline or repeated acquisition loop.
                if self._now()-selected.phone_before.started_at>self._max_age-self._input_headroom:
                    raise TvNumberNavigationError('tv_number_scene_stale')
                if not active or invalid or threading.get_ident() != owner_thread:
                    raise TvNumberNavigationError("tv_number_action_uncertain")
            except BaseException:
                invalid = True
                raise
            return True

        try:
            acknowledged = remote(key, before_dispatch=before_dispatch)
            if invalid or not called or (acknowledged is not None and acknowledged is not True):
                raise TvNumberNavigationError("tv_number_action_uncertain")
            completed_at = self._now()
            if completed_at < value.observed_at:
                raise TvNumberNavigationError("tv_number_action_uncertain")
            return completed_at
        finally:
            active = False

class TvNumberNavigator(TvSceneCursor):
    """Read four expected native transitions and exact Profile/editor continuity.

    Single-use even on failure; callers journal BEFORE open. The cursor merely
    shares the same private scene-validation rules with number-field entry.
    """

    def __init__(self, *, remote, wait_for_transition=False,transition_timeout_seconds=10,
                 transition_max_reads=4,remote_path=None,direct_editor_paths=False, **scene_options):
        if (not callable(remote)or type(wait_for_transition)is not bool
                or type(transition_timeout_seconds)not in(int,float)or not math.isfinite(transition_timeout_seconds)
                or not 0<transition_timeout_seconds<=30 or type(transition_max_reads)is not int
                or not 1<=transition_max_reads<=8 or(remote_path is not None and not callable(remote_path))
                or type(direct_editor_paths)is not bool):
            raise TvNumberNavigationError("tv_number_config_invalid")
        super().__init__(**scene_options)
        self._remote = remote
        self._remote_path=remote_path
        self._direct_editor_paths=direct_editor_paths
        self._wait_for_transition=wait_for_transition
        self._transition_timeout=transition_timeout_seconds
        self._transition_max_reads=transition_max_reads
        self._lock = threading.Lock()
        self._held = False

    @staticmethod
    def _expect_native(value, page, focus):
        native, editor = value.native, value.editor
        if ((native.page, native.focus) != (page, focus) or native.aha_ready is not False
                or (page != "myjio_profile" and native.registered_mobile is not None)
                or editor != TvReadout()):
            raise TvNumberNavigationError("tv_number_transition_unconfirmed")

    def _step(self, value, key):
        if self._refresh_dispatch:
            # This scene was validated on read and must STILL be fresh before
            # the initial step authorization. A slow current-ownership check
            # may then age it, just like native adapter preparation. Defer
            # that age decision to the existing ONE identical-pair refresh at
            # the final callback. Never revive an already-invalid read or
            # silently inherit a changed field/focus during authorization.
            self._recent(value)
            signature=self._view_signature(value)
            self._guard()
            if self._view_signature(value)!=signature:
                raise TvNumberNavigationError('tv_number_transition_unconfirmed')
        else:
            self._guard()
            self._recent(value)
        try:
            completed_at = self._dispatch(value, self._remote, key)
        except asyncio.CancelledError:
            raise
        except Exception:
            raise TvNumberNavigationError("tv_number_action_uncertain") from None
        following=self._read(completed_at)
        if self._wait_for_transition:
            deadline=completed_at+self._transition_timeout
            qualified_twenty=(type(self._freshness_policy) in {TvFunctionalFreshnessPolicy,TvStandbyFreshnessPolicy}
                and self._max_age==20)
            if not qualified_twenty and self._now()>deadline:
                raise TvNumberNavigationError('tv_number_transition_unconfirmed')
            for _ in range(self._transition_max_reads-1):
                unchanged=(following.native==value.native and following.editor==value.editor)
                loading=(following.native==TvLocation()and following.editor==TvReadout(outcome='loading'))
                # A NEW qualified changed frame is already a transition.
                # This wait budget limits additional unchanged/loading reads,
                # not the independent acquisition/ownership work before it.
                if not(unchanged or loading):return following
                # Wait-only, never another key. Every read rechecks current
                # case/device/source and retains new original capture times.
                if self._now()>=deadline:break
                following=self._read(self._now())
                if self._now()>deadline and (not qualified_twenty or
                        following.native==value.native and following.editor==value.editor
                        or following.native==TvLocation()and following.editor==TvReadout(outcome='loading')):
                    raise TvNumberNavigationError('tv_number_transition_unconfirmed')
            if following.native==value.native and following.editor==value.editor:
                raise TvNumberNavigationError('tv_number_transition_unconfirmed')
        return following

    @classmethod
    def existing_entry(cls,value):
        """Validate only a pre-number native entry; never adopt a keypad/OTP.

        Historical location only, NOT input authority or an old-operation
        retry. The caller must journal a NEW scope before navigation, which
        reads again and requires this exact location before its first key.
        """
        native=value.native
        if type(native)is not TvLocation or(native.page,native.focus)not in{
                ('myjio_home','home'),('myjio_settings','settings'),
                ('myjio_settings','profile'),('myjio_profile','registered_mobile')}:
            raise TvNumberNavigationError('tv_number_transition_unconfirmed')
        cls._expect_native(value,native.page,native.focus)
        if native.page=='myjio_profile'and(type(native.registered_mobile)is not str
                or re.fullmatch(r'[6-9][0-9]{9}',native.registered_mobile)is None):
            raise TvNumberNavigationError('tv_number_readback_unconfirmed')
        return native

    def inspect_profile(self, *, after, expected_entry=None):
        """Read CURRENT registered number without entering its editor.

        This is still physical menu navigation, not an input grant. A trusted
        caller must reserve its NEW inspection and retain the same native
        fence. Historical verification must never be relabelled a fresh read.
        The returned scene retains its original source/times, and this object
        is consumed on success OR failure just like open().
        """
        return self._navigate(after=after, expected_entry=expected_entry, profile_only=True)

    def open(self, *, after, expected_entry=None, initial_scene=None, refresh_expired_home=False):
        return self._navigate(after=after, expected_entry=expected_entry, profile_only=False,
                              initial_scene=initial_scene,refresh_expired_home=refresh_expired_home)

    def _navigate(self, *, after, expected_entry, profile_only, initial_scene=None,refresh_expired_home=False):
        if not self._lock.acquire(blocking=False):
            raise TvNumberNavigationError("tv_number_navigation_busy")
        dispatch_refresh=self._refresh_dispatch
        try:
            if self._held:
                raise TvNumberNavigationError("tv_number_navigation_held")
            if (type(refresh_expired_home)is not bool or refresh_expired_home and
                    (initial_scene is None or profile_only or expected_entry is not None)):
                raise TvNumberNavigationError('tv_number_config_invalid')
            if not _finite(after) or after > self._now():
                raise TvNumberNavigationError("tv_number_scene_stale")
            if initial_scene is None:
                value = self._read(after)
            else:
                # SAME original Home checkpoint, never a synthetic location,
                # retimestamped frame or repeat capture. All source/phone/
                # sequence/age checks and final input guards still apply.
                if profile_only or expected_entry is not None:
                    raise TvNumberNavigationError('tv_number_transition_unconfirmed')
                self._guard()
                try:value=self._accept(initial_scene,after)
                except TvNumberNavigationError as error:
                    if not refresh_expired_home or error.code!='tv_number_scene_stale':raise
                    # Standby may have had to persist its intent after Home
                    # was captured. Requalify ONLY that same approved Home
                    # checkpoint, before calling an input port at all.
                    self._expect_native(initial_scene,'myjio_home','home')
                    view=self._view_signature(initial_scene)
                    value=self._read(self._now())
                    if self._view_signature(value)!=view:
                        raise TvNumberNavigationError('tv_number_transition_unconfirmed')
                    # A discarded pre-reservation frame is not the final
                    # physical-boundary refresh. Slow native preparation may
                    # still use its existing ONE same-state reacquisition.
            if expected_entry is None:
                self._expect_native(value, "myjio_home", "home")
            elif(type(expected_entry)is not TvLocation or self.existing_entry(value)!=expected_entry):
                raise TvNumberNavigationError('tv_number_transition_unconfirmed')
            position=(value.native.page,value.native.focus)
            if self._direct_editor_paths and self._remote_path is not None and not profile_only:
                # Owner-selected normal route: no intermediate Profile read.
                # These menu-only paths end at the editable number field; no
                # Generate/Submit key is included. Customer-number readback
                # before an OTP request remains the request controller's job.
                direct={('myjio_home','home'):('RIGHT','DOWN','OK','OK'),
                    ('myjio_settings','settings'):('DOWN','OK','OK'),
                    ('myjio_settings','profile'):('OK','OK'),
                    ('myjio_profile','registered_mobile'):('OK',)}
                if position not in direct:
                    raise TvNumberNavigationError('tv_number_transition_unconfirmed')
                self._recent(value);self._guard()
                completed=self._dispatch(value,self._remote_path,direct[position])
                final=self._read(completed)
                if self._wait_for_transition and initial_scene is None:
                    deadline=completed+self._transition_timeout
                    for _ in range(self._transition_max_reads-1):
                        if final.editor.page=='number':break
                        if self._now()>=deadline:break
                        loading=final.native==TvLocation()and final.editor==TvReadout(outcome='loading')
                        if not loading and final.native!=value.native:break
                        final=self._read(self._now())
                editor=final.editor
                if(final.native!=TvLocation()or(editor.page,editor.focus,editor.outcome)!=('number','keypad:0','unknown')
                        or editor.tv_keyboard is not False or type(editor.entry_digits)is not str
                        or re.fullmatch('[6-9][0-9]{9}',editor.entry_digits)is None):
                    raise TvNumberNavigationError('tv_number_editor_unconfirmed')
                return final
            paths={('myjio_home','home'):('RIGHT','DOWN','OK'),
                   ('myjio_settings','settings'):('DOWN','OK'),
                   ('myjio_settings','profile'):('OK',)}
            if self._remote_path is not None and position in paths:
                # Same known menu route, one reservation, no intermediate
                # screen reads. Exact Profile/number checkpoint is mandatory
                # before opening its editor or entering customer data.
                self._recent(value);self._guard()
                completed=self._dispatch(value,self._remote_path,paths[position])
                value=self._read(completed)
                if self._wait_for_transition:
                    deadline=completed+self._transition_timeout
                    for _ in range(self._transition_max_reads-1):
                        if(value.native.page,value.native.focus)==('myjio_profile','registered_mobile'):break
                        unchanged=value.native.page in{'myjio_home','myjio_settings'}
                        loading=value.native==TvLocation()and value.editor==TvReadout(outcome='loading')
                        if not(unchanged or loading)or self._now()>=deadline:break
                        value=self._read(self._now())
                self._expect_native(value,'myjio_profile','registered_mobile')
            elif(value.native.page,value.native.focus)==('myjio_home','home'):
                value = self._step(value, "RIGHT")
                self._expect_native(value, "myjio_settings", "settings")
            if(value.native.page,value.native.focus)==('myjio_settings','settings'):
                value = self._step(value, "DOWN")
                self._expect_native(value, "myjio_settings", "profile")
            if(value.native.page,value.native.focus)==('myjio_settings','profile'):
                value = self._step(value, "OK")
            self._expect_native(value, "myjio_profile", "registered_mobile")
            registered = value.native.registered_mobile
            if not isinstance(registered, str) or re.fullmatch(r"[6-9][0-9]{9}", registered) is None:
                raise TvNumberNavigationError("tv_number_readback_unconfirmed")
            if profile_only:
                # NEVER the Profile OK which opens the number editor. Merely
                # looking at a number does not qualify activation or a retry.
                return value
            value = self._step(value, "OK")
            editor = value.editor
            if (value.native != TvLocation()
                    or (editor.page, editor.focus, editor.outcome) != ("number", "keypad:0", "unknown")
                    or editor.tv_keyboard is not False or editor.entry_digits != registered):
                raise TvNumberNavigationError("tv_number_editor_unconfirmed")
            return value
        except asyncio.CancelledError:
            raise
        except TvNumberNavigationError:
            raise
        except Exception:
            raise TvNumberNavigationError("tv_number_navigation_unavailable") from None
        finally:
            self._held = True
            self._refresh_dispatch=dispatch_refresh
            self._lock.release()
