"""Qualified Jio Home launcher controls, not a phone/STB input executor.

Only the demonstrated720x1600 layout and two observed Apps section placements
are qualified. Foreground,
capture freshness, device ownership and action receipts belong to the caller.
Raw hierarchy and unrelated account/customer text never leave this parser.
"""
from dataclasses import dataclass, field
import re
import xml.etree.ElementTree as ET
import math
import threading
from workers.jio_tv_freshness import seal_freshness,freshness_limit
import time


@dataclass(frozen=True)
class PhoneLauncherView:
    page: str = "unknown"
    controls: tuple[tuple[str, tuple[int, int, int, int]], ...] = field(default=(), repr=False)
    phone_keyboard: bool | None = None


def _label(node, value):
    return any(isinstance(node.get(key), str) and node.get(key).strip().casefold() == value
               for key in ("text", "content-desc"))


def _bounds(node):
    if node.get("package") != "com.jio.home" or node.get("enabled") != "true":
        return None
    value = node.get("bounds", "")
    match = re.fullmatch(r"\[([0-9]+),([0-9]+)\]\[([0-9]+),([0-9]+)\]", value) if isinstance(value, str) else None
    if match is None:
        return None
    left, top, right, bottom = map(int, match.groups())
    return (left, top, right, bottom) if 0 <= left < right <= 720 and 0 <= top < bottom <= 1600 else None


def _one(nodes):
    return _bounds(nodes[0]) if len(nodes) == 1 else None


def parse_launcher_ui(root, *, phone_size, ime_visible) -> PhoneLauncherView:
    if (not isinstance(root, ET.Element) or type(phone_size) is not tuple
            or len(phone_size) != 2 or any(type(value) is not int for value in phone_size)
            or phone_size != (720, 1600) or ime_visible is not False):
        return PhoneLauncherView()
    nodes = list(root.iter("node"))
    if len(nodes) > 2048:
        return PhoneLauncherView()
    parents = {child: parent for parent in root.iter() for child in parent}
    def ancestry(node):
        while node is not None:
            yield node
            node = parents.get(node)
    # A launcher control behind a modal is not actionable just because its
    # old accessibility descendant still appears in the same hierarchy.
    for node in nodes:
        kind = node.get("class", "")
        if (isinstance(kind, str) and re.search(r"(?:^|[.$])(?:dialog|alertdialog|popupwindow)$", kind.casefold())
                and all(parent.get("visible-to-user") != "false" for parent in ancestry(node))):
            return PhoneLauncherView()
    nodes = [node for node in nodes if all(parent.get("enabled") != "false"
             and parent.get("visible-to-user") != "false" for parent in ancestry(node))]
    def labeled(value):
        return [node for node in nodes if _label(node, value)]
    def header(value):
        return [node for node in labeled(value) if (bounds := _bounds(node)) is not None
                and 60 <= bounds[1] < bounds[3] <= 200]
    app_headers, jio_headers = header("apps"), header("jio apps")
    dpad = [node for node in nodes if isinstance(node.get("resource-id"), str)
            and node.get("resource-id").rsplit("/", 1)[-1] == "remote_dpad"]
    back = [node for node in nodes if any(_label(node, value) for value in
            ("navigation back", "back", "navigate up")) and (bounds := _bounds(node)) is not None
            and bounds[2] <= 120 and 60 <= bounds[1] < bounds[3] <= 200]
    if dpad:
        apps, pad = _one(labeled("apps")), _one(dpad)
        if (app_headers or jio_headers or apps is None or pad is None
                or not (apps[0] > 360 and 200 <= apps[1] < apps[3] <= 350
                        and pad[1] > 600 and pad[2] - pad[0] > 100)):
            return PhoneLauncherView()
        return PhoneLauncherView("remote", (("apps", apps),), False)
    upper_back = _one(back)
    if upper_back is None or bool(app_headers) == bool(jio_headers):
        return PhoneLauncherView()
    if jio_headers:
        myjio = _one(labeled("myjio") + labeled("my jio"))
        if len(jio_headers) != 1 or myjio is None or myjio[1] <= 200:
            return PhoneLauncherView()
        return PhoneLauncherView("jio_apps", (("myjio", myjio), ("upper_back", upper_back)), False)
    if len(app_headers) != 1:
        return PhoneLauncherView()
    section_nodes = [node for node in labeled("jio apps") if (bounds := _bounds(node)) is not None
                     and any(190 + dy <= bounds[1] < bounds[3] <= 300 + dy for dy in (0, 288))]
    section = _one(section_nodes)
    if section is None:
        return PhoneLauncherView()
    arrows = []
    for node in nodes:
        if node.get("clickable") != "true" or node.get("text", "").strip() or node.get("content-desc", "").strip():
            continue
        bounds = _bounds(node)
        if bounds is None:
            continue
        left, top, right, bottom = bounds
        if (left > max(540, section[2]) and right-left <= 120 and bottom-top <= 120
                and abs((top + bottom - section[1] - section[3]) / 2) < 30):
            arrows.append(node)
    arrow = _one(arrows)
    if arrow is None:
        return PhoneLauncherView()
    return PhoneLauncherView("apps", (("jio_apps", arrow), ("upper_back", upper_back)), False)


class PhoneLaunchError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class PhoneLaunchFailure:
    """Finite diagnosis only, never an input receipt or retry permission."""
    phase: str
    reason: str


@dataclass(frozen=True)
class PhoneLaunchFreshnessFailure:
    """Bounded durations only; no frame, raw clock, account or input grant."""
    reason: str
    sample_age_ms: int | None
    limit_ms: int | None
    post_input: bool | None


_LAUNCH_REASONS = frozenset({
    'tv_launch_stale', 'tv_launch_unowned', 'tv_launch_page_unknown',
    'tv_launch_pair_unqualified', 'tv_launch_control_unknown', 'tv_launch_blocked',
    'tv_launch_phone_prepare_unconfirmed', 'tv_launch_prepare_unconfirmed',
    'tv_launch_tap_unconfirmed', 'tv_launch_transition_unconfirmed',
    'tv_launch_wait_incomplete', 'tv_launch_reservation_invalid',
    'tv_launch_reservation_unconfirmed', 'tv_launch_held', 'tv_launch_uncertain',
    'tv_launch_restore_no_progress', 'tv_phone_restore_page',
    'tv_native_ports_unqualified', 'tv_native_scene_unqualified',
    'tv_prepared_phone_tap_held', 'tv_prepared_phone_tap_ACK_uncertain',
    'tv_prepared_phone_tap_ACK_stale', 'tv_number_scene_stale', 'tv_number_scene_unowned',
    'tv_input_scope_lost', 'tv_input_already_reserved', 'tv_input_action_uncertain', 'tv_input_journal_unavailable',
    'tv_request_flow_scope_lost', 'tv_request_flow_unowned',
})


def _launch_reason(error):
    # Do not call str(error), properties, __getattribute__, or inspect arbitrary
    # payloads. Journal/runtime wrappers retain __context__ even with `from None`.
    seen = set()
    for _ in range(8):
        if not isinstance(error, BaseException) or id(error) in seen:
            break
        seen.add(id(error))
        values = BaseException.__dict__['__dict__'].__get__(error)
        code = values.get('code') if type(values) is dict else None
        if type(code) is str and code in _LAUNCH_REASONS:
            return code
        error = BaseException.__dict__['__context__'].__get__(error)
    return 'unavailable'


@dataclass(frozen=True)
class PhoneSample:
    source_session: str = field(repr=False)
    context: str = field(repr=False)
    sequence: int
    captured_at: float
    view: PhoneLauncherView
    started_at: float = field(kw_only=True)


@dataclass(frozen=True)
class TvHomeSample:
    source_session: str = field(repr=False)
    context: str = field(repr=False)
    sequence: int
    captured_at: float
    page: str
    focus: str
    started_at: float = field(kw_only=True)


class PhoneLauncher:
    """Single-attempt launcher through injected qualified observation ports.

    prepare_launch must persist the current attempt and invalidate the parked
    TV checkpoint; guard must enforce the actual order/device fence. Neither is
    optional. This class does not establish video liveness or restart receipts.
    Preparation/tap ports complete only with None or literal True; all other
    receipts are unconfirmed and hold this single-use attempt. A scoped Apps/Aha
    baseline and subsequent Home transition are required for an actual launch.
    An explicit separate reservation may acknowledge an already open Home and
    its exact paired Remote without any launch/Back input. Bounded rereads of
    unchanged Apps never authorize another tap or an OBS reset.

    Samples retain the ORIGINAL whole acquisition start/end, not the time a
    cached observation was returned. Tap MUST invoke its same-thread one-shot
    before_dispatch callback after preparation, immediately before native input.
    A legacy tap without this hook cannot be used as a fallback.
    """
    def __init__(self, *, observe_phone, observe_tv, tap, prepare_launch, guard,
                 phone_session, tv_session, context, clock=time.monotonic, sleep=time.sleep,
                 observe_pair=None,prepare_phone_observation=None,freshness_policy=None,
                 home_wait_seconds=10.0,refresh_dispatch=False,input_origin=None,observe_wait_tv=None,
                 checkpoint_only=False):
        if (any(not callable(port) for port in (observe_phone, observe_tv, tap, prepare_launch, guard, clock, sleep))
                or(observe_pair is not None and not callable(observe_pair))
                or(prepare_phone_observation is not None and not callable(prepare_phone_observation))
                or type(refresh_dispatch)is not bool
                or type(checkpoint_only)is not bool
                or(input_origin is not None and(not callable(input_origin)or not refresh_dispatch))
                or(observe_wait_tv is not None and(not callable(observe_wait_tv)or not refresh_dispatch))
                or(refresh_dispatch and(observe_pair is None or prepare_phone_observation is None))
                or type(home_wait_seconds)not in(int,float)or not math.isfinite(home_wait_seconds)
                or not 0<home_wait_seconds<=30
                or any(not isinstance(value, str) or not 1 <= len(value) <= 160
                       for value in (phone_session, tv_session, context))):
            raise PhoneLaunchError("tv_launch_invalid")
        self._observe_phone, self._observe_tv, self._tap_phone = observe_phone, observe_tv, tap
        self._prepare, self._guard_port, self._clock, self._sleep = prepare_launch, guard, clock, sleep
        self._phone_session, self._tv_session, self._context_id = phone_session, tv_session, context
        self._observe_pair=observe_pair
        self._prepare_phone_observation=prepare_phone_observation
        self._refresh_dispatch=refresh_dispatch
        self._input_origin=input_origin
        self._observe_wait_tv=observe_wait_tv
        self._checkpoint_only=checkpoint_only
        self._home_phone=None
        self._freshness_policy=freshness_policy;self._freshness_seal=seal_freshness(freshness_policy)
        # Explicit bounded NO-INPUT settling only. It never extends a sample's
        # original freshness, an input grant, OTP expiry or a native ACK limit.
        self._home_wait_seconds=home_wait_seconds
        self._home_wait_seal=(type(home_wait_seconds),home_wait_seconds)
        self._used = False
        self._lock = threading.Lock()
        self._last = {"phone": (0, float("-inf")), "tv": (0, float("-inf"))}
        self._last_clock = -math.inf
        self._after = self._now()
        self._phase = 'initial_readiness'
        self._failure = None
        self._freshness_failure = None

    @property
    def last_failure(self):
        return self._failure

    @property
    def freshness_failure(self):
        return self._freshness_failure

    def _remember_failure(self, error):
        # Retain the ORIGINAL failing step before a durable journal masks it.
        # Re-entry on a consumed launcher cannot replace the first diagnosis.
        if self._failure is None:
            self._failure = PhoneLaunchFailure(self._phase, _launch_reason(error))

    def _now(self):
        if (type(self._home_wait_seconds),self._home_wait_seconds)!=self._home_wait_seal:
            raise PhoneLaunchError('tv_launch_invalid')
        value = self._clock()
        if (type(value) not in (int, float) or not math.isfinite(value)
                or value < self._last_clock):
            raise PhoneLaunchError("tv_launch_stale")
        self._last_clock = value
        return value

    def _guard(self):
        decision = self._guard_port()
        if decision is not None and decision is not True:
            raise PhoneLaunchError("tv_launch_blocked")

    def _fresh(self, sample):
        started, captured = sample.started_at, sample.captured_at
        now = self._now()
        invalid = any(type(value) not in (int, float) or not math.isfinite(value)
                      for value in (started, captured))
        reason, limit = None, None
        if invalid:
            reason = 'invalid_times'
        elif not self._after < started <= captured <= now:
            reason = 'causal_order'
        else:
            limit = freshness_limit(self._freshness_policy,self._freshness_seal)
            if now-started > limit:
                reason = 'age_limit'
        if reason is not None:
            if self._freshness_failure is None:
                self._freshness_failure = PhoneLaunchFreshnessFailure(reason,
                    None if invalid else round(max(0, min(3600000, (now-started)*1000))),
                    None if limit is None else round(limit*1000),
                    None if invalid else started > self._after)
            raise PhoneLaunchError("tv_launch_stale")

    def _read(self, kind, expected_page, *, wait_only=False):
        self._guard()
        if kind=='phone':self._prepare_phone_read()
        observe_tv=self._observe_wait_tv if wait_only and self._observe_wait_tv is not None else self._observe_tv
        sample = self._observe_phone() if kind == "phone" else observe_tv()
        self._guard()
        return self._accept(kind,sample,expected_page)

    def _prepare_phone_read(self):
        # Explicit NO-INPUT preparation BEFORE a new acquisition, never a
        # refresh/rebase of a previously returned sample or failed observation.
        if self._prepare_phone_observation is not None:
            ack=self._prepare_phone_observation()
            if ack is not None and ack is not True:raise PhoneLaunchError('tv_launch_phone_prepare_unconfirmed')
            self._guard()

    def _accept(self,kind,sample,expected_page):
        expected_type = PhoneSample if kind == "phone" else TvHomeSample
        source = self._phone_session if kind == "phone" else self._tv_session
        if (not isinstance(sample, expected_type) or sample.source_session != source
                or sample.context != self._context_id or type(sample.sequence) is not int
                or sample.sequence <= self._last[kind][0]):
            raise PhoneLaunchError("tv_launch_unowned")
        self._fresh(sample)
        if sample.started_at <= self._last[kind][1]:
            raise PhoneLaunchError("tv_launch_stale")
        self._last[kind] = sample.sequence, sample.captured_at
        if kind == "phone":
            pages=expected_page if type(expected_page)is tuple else(expected_page,)
            if (not isinstance(sample.view, PhoneLauncherView) or sample.view.page not in pages
                    or sample.view.phone_keyboard is not False):
                raise PhoneLaunchError("tv_launch_page_unknown")
        elif expected_page is not None and (sample.page, sample.focus) != (
                expected_page, "aha" if expected_page == "applications_list" else "home"):
            raise PhoneLaunchError("tv_launch_page_unknown")
        return sample

    def _read_pair(self,expected_page,*,phone_pages='remote'):
        self._guard()
        self._prepare_phone_read()
        pair=self._observe_pair()
        if self._input_origin is None:self._guard()
        else:
            # Native paired observation already performed its final full
            # authority check. Confirm the retained whole-scene association
            # locally rather than aging it with the SAME storage IO again.
            if type(pair)is not tuple or len(pair)!=2:raise PhoneLaunchError('tv_launch_pair_unqualified')
            origin=self._input_origin(pair[1])
            if(type(origin)not in(int,float)or not math.isfinite(origin)
                    or origin!=pair[0].started_at):raise PhoneLaunchError('tv_launch_pair_unqualified')
        if type(pair)is not tuple or len(pair)!=2:
            raise PhoneLaunchError('tv_launch_pair_unqualified')
        baseline=self._accept('tv',pair[0],expected_page)
        sample=self._accept('phone',pair[1],phone_pages)
        if not baseline.started_at<sample.started_at<=sample.captured_at<=baseline.captured_at:
            raise PhoneLaunchError('tv_launch_pair_unqualified')
        self._fresh(baseline);self._fresh(sample)
        return baseline,sample

    def _wait_for_launched_home(self, launched_at):
        # This is a bounded NO-INPUT settle wait, not a longer-lived scene or
        # a retry of MyJio. Original per-sample two-second freshness still holds.
        deadline = launched_at + self._home_wait_seconds
        max_reads=(1 if self._checkpoint_only else
            48 if self._home_wait_seconds<=10 else math.ceil(self._home_wait_seconds/.2))
        for index in range(max_reads):
            self._guard()
            now = self._now()
            if (type(now) not in (int, float) or not math.isfinite(now)
                    or not launched_at <= now < deadline):
                raise PhoneLaunchError("tv_launch_transition_unconfirmed")
            if self._checkpoint_only and self._observe_pair is not None:
                sample,self._home_phone=self._read_pair(None)
            else:
                sample = self._read("tv", None, wait_only=True)
            now = self._now()
            if (type(now) not in (int, float) or not math.isfinite(now)
                    or not launched_at <= now <= deadline):
                raise PhoneLaunchError("tv_launch_transition_unconfirmed")
            if (sample.page, sample.focus) == ("myjio_home", "home"):
                return sample
            if (sample.page, sample.focus) not in {
                    ("applications_list", "aha"), ("myjio_loading", "unknown")}:
                if(self._observe_wait_tv is None or (sample.page,sample.focus)!=('unknown','unknown')):
                    raise PhoneLaunchError("tv_launch_page_unknown")
            if index < max_reads-1 and now < deadline:
                self._guard()
                delay = min(.2, deadline - now)
                self._sleep(delay)
                self._guard()
                self._after = self._now()
                if (type(self._after) not in (int, float) or not math.isfinite(self._after)
                        or self._after < now + delay):
                    raise PhoneLaunchError("tv_launch_wait_incomplete")
        raise PhoneLaunchError("tv_launch_transition_unconfirmed")

    def _tap(self, sample, name, *, baseline=None):
        def signature(value):
            if type(value)is PhoneSample:
                return(type(value),id(value),value.source_session,value.context,value.sequence,
                    value.started_at,value.captured_at,id(value.view),type(value.view),
                    value.view.page,id(value.view.controls),value.view.controls,value.view.phone_keyboard)
            if type(value)is TvHomeSample:
                return(type(value),id(value),value.source_session,value.context,value.sequence,
                    value.started_at,value.captured_at,value.page,value.focus)
            raise PhoneLaunchError('tv_launch_unowned')
        def view(value):
            return(type(value.view),value.view.page,value.view.controls,value.view.phone_keyboard)
        # Prove the caller's scene is usable BEFORE the first potentially slow
        # guard as well as before adapter preparation. A refused/failed old
        # observation cannot enter this prospective refresh path.
        if self._refresh_dispatch:
            self._fresh(sample)
            if baseline is not None:self._fresh(baseline)
        originals=(signature(sample),None if baseline is None else signature(baseline))if self._refresh_dispatch else None
        expected_view=view(sample)if self._refresh_dispatch else None
        expected_native=(baseline.page,baseline.focus)if self._refresh_dispatch and baseline is not None else None
        refreshed=False

        def prospective_refresh():
            nonlocal sample,baseline,originals,refreshed
            if not self._refresh_dispatch:return
            now=self._now()
            limit=freshness_limit(self._freshness_policy,self._freshness_seal)
            if(signature(sample),None if baseline is None else signature(baseline))!=originals:
                raise PhoneLaunchError('tv_launch_page_unknown')
            oldest=sample.started_at if baseline is None else min(sample.started_at,baseline.started_at)
            if self._input_origin is not None:
                origin=self._input_origin(sample)
                if(type(origin)not in(int,float)or not math.isfinite(origin)
                        or not 0<=origin<=sample.started_at):raise PhoneLaunchError('tv_launch_unowned')
                oldest=min(oldest,origin)
            if now>=sample.captured_at and now-oldest>limit and not refreshed:
                # ONE new view across BOTH slow boundaries, never two retries.
                refreshed=True
                if baseline is not None:
                    next_baseline,next_sample=self._read_pair(expected_native[0],phone_pages=expected_view[1])
                    if(next_baseline.page,next_baseline.focus)!=expected_native:
                        raise PhoneLaunchError('tv_launch_page_unknown')
                    baseline=next_baseline
                else:
                    next_sample=self._read('phone',expected_view[1])
                if view(next_sample)!=expected_view:
                    raise PhoneLaunchError('tv_launch_page_unknown')
                sample=next_sample
                originals=(signature(sample),None if baseline is None else signature(baseline))

                # In exact paired-origin composition _read/_read_pair already
                # ran the full final owner guard. Avoid duplicate storage IO
                # after that acquisition. Default behavior remains unchanged.
                if self._input_origin is None:self._guard()

        # In the explicit prepared composition, acquire the ONE new view at
        # the actual final callback, after adapter/ownership preparation. A
        # phone sample can be young while its paired TV acquisition is older;
        # only that callback's NEW pair can satisfy the adapter's whole age.
        # The default adapter keeps its original early owner check unchanged.
        if self._input_origin is None:
            self._guard()
            prospective_refresh()
        self._fresh(sample)
        matches = [bounds for action, bounds in sample.view.controls if action == name]
        if (len(matches) != 1 or type(matches[0]) is not tuple or len(matches[0]) != 4
                or any(type(value) is not int for value in matches[0])):
            raise PhoneLaunchError("tv_launch_control_unknown")
        left, top, right, bottom = matches[0]
        if not (0 <= left < right <= 720 and 0 <= top < bottom <= 1600):
            raise PhoneLaunchError("tv_launch_control_unknown")
        if baseline is not None:self._fresh(baseline)
        active, called, invalid = True, False, False
        owner_thread = threading.get_ident()

        def before_dispatch():
            nonlocal called, invalid, sample, baseline
            if not active or called or invalid or threading.get_ident() != owner_thread:
                invalid = True
                raise PhoneLaunchError("tv_launch_tap_unconfirmed")
            called = True
            try:
                self._guard()
                prospective_refresh()
                self._fresh(sample)
                if baseline is not None:
                    self._fresh(baseline)
            except BaseException:
                invalid = True
                raise
            return True

        try:
            receipt = self._tap_phone(matches[0], before_dispatch=before_dispatch)
            if invalid or not called or (receipt is not None and receipt is not True):
                raise PhoneLaunchError("tv_launch_tap_unconfirmed")
        finally:
            active = False
        self._after = self._now()
        self._guard()

    def _launch_from_baseline(self, baseline, sample):
        self._phase = 'open_apps'
        self._tap(sample, "apps", baseline=baseline)
        self._phase = 'read_apps'
        sample = self._read("phone", ("apps","installed_apps"))
        sheet=sample.view.page=="installed_apps"
        if not sheet:
            self._phase = 'open_jio_apps'
            self._tap(sample, "jio_apps")
            self._phase = 'read_jio_apps'
            sample = self._read("phone", "jio_apps")
        self._phase = 'prepare_launch'
        self._guard()
        receipt = self._prepare()
        if receipt is not None and receipt is not True:
            raise PhoneLaunchError("tv_launch_prepare_unconfirmed")
        if (self._prepare_phone_observation is not None
                and self._now()-sample.started_at>freshness_limit(self._freshness_policy,self._freshness_seal)):
            # Durable launch-preparation/ownership IO can age the Apps frame.
            # Explicit native composition may acquire ONE genuinely new phone
            # frame after that IO, before any MyJio tap. A changed menu/control
            # set is not permission to repurpose the selected target or retry.
            expected=sample.view
            self._phase = 'refresh_launch_menu'
            sample=self._read('phone',expected.page)
            if sample.view!=expected:
                raise PhoneLaunchError('tv_launch_page_unknown')
        self._phase = 'open_myjio'
        self._tap(sample, "myjio")
        launched_at = self._after
        # Ready-first: never impose a fixed settle on an already observed
        # Home. Only the bounded no-input loading loop may need a wait.
        self._phase = 'wait_myjio_home'
        if not self._checkpoint_only:self._wait_for_launched_home(launched_at)
        if sheet:
            # Some versions retain the sheet after launch, others close it.
            # Observe that destination; never send an extra X/Back from Remote.
            self._phase = 'read_launch_menu'
            sample=self._read("phone",("installed_apps","remote"))
            if sample.view.page=="installed_apps":
                self._phase = 'close_launch_menu'
                self._tap(sample,"close_apps")
        else:
            self._phase = 'return_jio_apps'
            self._tap(self._read("phone", "jio_apps"), "upper_back")
            self._phase = 'return_apps'
            self._tap(self._read("phone", "apps"), "upper_back")
        self._phase = 'final_home_remote'
        if self._checkpoint_only:
            # Phone menu Back/X does not move the TV. Restore the Remote
            # first, then perform the ONE allowed MyJio Home checkpoint.
            self._wait_for_launched_home(launched_at)
            sample=self._home_phone if self._home_phone is not None else self._read('phone','remote')
        elif self._observe_pair is not None:
            _,sample=self._read_pair('myjio_home')
        else:
            sample = self._read("phone", "remote")
            self._read("tv", "myjio_home")
        self._guard()
        self._fresh(sample)
        return sample

    @staticmethod
    def _restore_target(view):
        # Share ONLY the explicit control whitelist, not another controller's
        # observations, freshness, input grants or lifecycle.
        from workers.jio_tv_remote_restore import PhoneRemoteRestore
        return PhoneRemoteRestore._target(view)

    def _restore_initial_remote(self,baseline,sample,reserve):
        """One separately journaled, bounded phone-only menu normalization.

        The TV must stay on the SAME qualified Apps/Aha or MyJio Home throughout.
        Unknown pages, failed reads and uncertain taps are terminal. No Android
        Back, TV input, OTP action, relaunch or second recovery is available.
        """
        expected=None if baseline is None and self._checkpoint_only else(baseline.page,baseline.focus)
        def read_menu(pages):
            if expected is None:return None,self._read('phone',pages)
            return self._read_pair(expected[0],phone_pages=pages)
        def same_tv(value):return value is None if expected is None else(value.page,value.focus)==expected
        self._restore_target(sample.view)  # Refuse unknown controls BEFORE intent.
        expected_phone=(type(sample.view),sample.view.page,sample.view.controls,sample.view.phone_keyboard)
        active=True;started=False;invalid=False;result=None
        owner_thread=threading.get_ident()
        def execute():
            nonlocal started,invalid,result,baseline,sample
            if not active or started or invalid or threading.get_ident()!=owner_thread:
                invalid=True;raise PhoneLaunchError('tv_launch_reservation_invalid')
            started=True
            # Durable reservation can be slow. Obtain a NEW identical paired
            # menu AFTER it, before input; never redate the earlier picture.
            self._phase='restore_phone_remote'
            baseline,sample=read_menu(expected_phone[1])
            if(not same_tv(baseline) or
                    (type(sample.view),sample.view.page,sample.view.controls,sample.view.phone_keyboard)!=expected_phone):
                raise PhoneLaunchError('tv_launch_page_unknown')
            for step in range(2):
                self._phase='restore_phone_remote'
                target=self._restore_target(sample.view)
                if target is None:
                    result=(baseline,sample);return True
                before=sample.view.page
                self._tap(sample,target[0],baseline=baseline)
                baseline,sample=read_menu(('remote','apps','jio_apps','installed_apps'))
                allowed={'installed_apps':{'remote'},'apps':{'remote'},'jio_apps':{'apps','remote'}}
                if(not same_tv(baseline) or sample.view.page not in allowed[before]):
                    raise PhoneLaunchError('tv_launch_restore_no_progress')
            if self._restore_target(sample.view) is not None:
                raise PhoneLaunchError('tv_launch_restore_no_progress')
            result=(baseline,sample);return True
        try:
            receipt=reserve(execute)
        finally:active=False
        if invalid or not started or result is None or(receipt is not None and receipt is not True):
            raise PhoneLaunchError('tv_launch_reservation_unconfirmed')
        return result

    def launch(self, *, reserve=None, reserve_existing_home=None,reread_existing_home=False,
               reserve_phone_restore=None):
        """Read initial readiness BEFORE reserving the physical launch.

        The optional synchronous port must persist the durable intent, invoke
        its supplied operation exactly once on this thread, then acknowledge
        it. It is NOT a retry/recovery hook. Once reservation starts, every
        uncertainty remains held even if no input acknowledgement was received.
        """
        if ((reserve is not None and not callable(reserve))
                or (reserve_existing_home is not None and
                    (not callable(reserve_existing_home) or self._observe_pair is None))
                or type(reread_existing_home)is not bool
                or(reread_existing_home and reserve_existing_home is None)
                or(reserve_phone_restore is not None and
                    (not callable(reserve_phone_restore) or self._observe_pair is None))):
            raise PhoneLaunchError("tv_launch_invalid")
        if not self._lock.acquire(blocking=False):
            raise PhoneLaunchError("tv_launch_busy")
        try:
            if self._used:
                raise PhoneLaunchError("tv_launch_held")
            self._used = True
            self._phase = 'initial_readiness'
            if self._checkpoint_only:
                # Opening a PUBLIC phone app needs fresh phone controls and
                # ownership, not a fabricated/extra TV Apps/Aha observation.
                sample=self._read('phone',('remote','apps','jio_apps','installed_apps')
                    if reserve_phone_restore is not None else'remote')
                if sample.view.page!='remote':
                    _,sample=self._restore_initial_remote(None,sample,reserve_phone_restore)
                active=True;started=False;invalid=False;result=None;owner_thread=threading.get_ident()
                def execute_phone_launch():
                    nonlocal started,invalid,result
                    if not active or started or threading.get_ident()!=owner_thread:
                        invalid=True
                        raise PhoneLaunchError('tv_launch_reservation_invalid')
                    started=True
                    result=self._launch_from_baseline(None,sample)
                    return True
                try:receipt=execute_phone_launch() if reserve is None else reserve(execute_phone_launch)
                finally:active=False
                if invalid or not started or result is None or(receipt is not None and receipt is not True):
                    raise PhoneLaunchError('tv_launch_reservation_unconfirmed')
                return result
            if self._observe_pair is not None:
                baseline,sample=self._read_pair(None if reserve_existing_home is not None else 'applications_list',
                    phone_pages=('remote','apps','jio_apps','installed_apps')if reserve_phone_restore is not None else'remote')
            else:
                baseline = self._read("tv", "applications_list")
                sample = self._read("phone", "remote")
            existing_home=(baseline.page,baseline.focus)==('myjio_home','home')
            if ((baseline.page,baseline.focus)!=('applications_list','aha')
                    and not (existing_home and reserve_existing_home is not None)):
                raise PhoneLaunchError('tv_launch_page_unknown')
            # A paired read already ended with the full owner guard. In the
            # exact native-origin composition, do not repeat storage IO here
            # before any intent exists. Reservation and final tap callbacks
            # still recheck ownership independently before their effects.
            if self._input_origin is None:self._guard()
            self._fresh(baseline)
            self._fresh(sample)
            if reserve_phone_restore is not None and sample.view.page!='remote':
                baseline,sample=self._restore_initial_remote(baseline,sample,reserve_phone_restore)
                self._guard();self._fresh(baseline);self._fresh(sample)
            def selected_pair():
                return(id(baseline),type(baseline),baseline.source_session,baseline.context,
                    baseline.sequence,baseline.started_at,baseline.captured_at,baseline.page,baseline.focus,
                    id(sample),type(sample),sample.source_session,sample.context,sample.sequence,
                    sample.started_at,sample.captured_at,id(sample.view),type(sample.view),
                    sample.view.page,id(sample.view.controls),sample.view.controls,sample.view.phone_keyboard)
            selected=selected_pair()if self._refresh_dispatch else None
            selected_native=(baseline.page,baseline.focus)
            selected_view=(type(sample.view),sample.view.page,sample.view.controls,sample.view.phone_keyboard)
            active, started, invalid, result = True, False, False, None
            owner_thread = threading.get_ident()
            def execute():
                nonlocal started, invalid, result
                if not active or started or invalid or threading.get_ident() != owner_thread:
                    invalid = True
                    raise PhoneLaunchError("tv_launch_reservation_invalid")
                started = True
                try:
                    if existing_home:
                        self._phase = 'existing_home_checkpoint'
                        # An exact paired Home/Remote is a NO-INPUT readiness
                        # checkpoint, not a claimed app-launch transport receipt.
                        # Recheck after the durable reservation's possibly slow IO.
                        self._guard()
                        if(reread_existing_home and self._now()>=baseline.captured_at
                                and self._now()-baseline.started_at>freshness_limit(self._freshness_policy,self._freshness_seal)):
                            # Journal reservation may outlive an initial frame.
                            # This read-only checkpoint may acquire ONE new exact
                            # Home/Remote pair; it is not a repeated launch/key.
                            new_home,new_phone=self._read_pair('myjio_home')
                            self._fresh(new_home);self._fresh(new_phone);result=new_phone
                        else:
                            self._fresh(baseline);self._fresh(sample);result=sample
                    else:
                        current_base,current_phone=baseline,sample
                        if self._refresh_dispatch:
                            # The durable launch reservation itself may age an
                            # initially valid pair BEFORE _tap can begin. This
                            # is still before ANY input, never a retry of an
                            # attempted tap or a timestamp rebase.
                            if selected_pair()!=selected:
                                raise PhoneLaunchError('tv_launch_page_unknown')
                            now=self._now()
                            if now>=baseline.captured_at and now-min(baseline.started_at,sample.started_at)>freshness_limit(self._freshness_policy,self._freshness_seal):
                                self._phase='refresh_reserved_baseline'
                                current_base,current_phone=self._read_pair('applications_list')
                                if((current_base.page,current_base.focus)!=selected_native
                                        or(type(current_phone.view),current_phone.view.page,
                                            current_phone.view.controls,current_phone.view.phone_keyboard)!=selected_view):
                                    raise PhoneLaunchError('tv_launch_page_unknown')
                                self._fresh(current_base);self._fresh(current_phone)
                        result = self._launch_from_baseline(current_base, current_phone)
                except BaseException as error:
                    self._remember_failure(error)
                    raise
                return True
            try:
                reservation=reserve_existing_home if existing_home else reserve
                receipt = execute() if reservation is None else reservation(execute)
            finally:
                active = False  # A retained/deferred operation can never tap.
            if (invalid or not started or result is None
                    or (receipt is not None and receipt is not True)):
                raise PhoneLaunchError("tv_launch_reservation_unconfirmed")
            return result
        except PhoneLaunchError as error:
            self._remember_failure(error)
            raise
        except Exception as error:
            self._remember_failure(error)
            raise PhoneLaunchError("tv_launch_uncertain") from None
        except BaseException as error:
            self._remember_failure(error)
            raise
        finally:
            self._lock.release()
