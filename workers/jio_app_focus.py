"""Fail-closed focused-label navigation; no screen decoder or live adapter.

The injected source must already be privately qualified for the exact STB,
account, phone/source session and current job/device fence. The owner confirmed
the selected app is visible ONLY on the TV/STB. Phone UI/XML/screenshots,
remote-injection ACKs and parked markers are not AppFocusReadout evidence.
"""
from dataclasses import dataclass, field
from functools import wraps
import math
import threading
import time


class AppFocusError(RuntimeError):
    def __init__(self):
        self.code = "app_screen_unverified"
        super().__init__(self.code)


def _name(value):
    return (type(value) is str and 1 <= len(value) <= 160
            and value == value.strip() and not any(ord(char) < 32 for char in value))


def _finite(value):
    return type(value) in {int, float} and math.isfinite(value)


TARGET_LABELS = {'sonyliv': 'SonyLIV', 'hoichoi': 'Hoichoi', 'jiohotstar': 'JioHotstar', 'zee5': 'ZEE5'}


def valid_screen_view(page, focus, label, rows):
    """Closed navigation-only states; none can authorize an app selection."""
    if type(page) is not str or type(focus) is not str or not _name(label):
        return False
    if page == 'applications_list':
        return (focus in {'aha', 'app_row'} and (focus == 'aha') == (label == 'Aha')
                and valid_row_labels(rows, label))
    if page == 'apps_menu':
        return (focus == 'menu_row' and valid_row_labels(rows, label)
                and len(rows) in {3, 4} and rows == (
                    'Downloaded Apps', 'System Apps', 'Uninstall Apps', 'Offload Apps')[:len(rows)])
    if page == 'app_info':
        return rows == () and focus == 'navigation' and label in {'App info', *TARGET_LABELS.values()}
    return rows == () and focus == 'navigation' and (page, label) in {
        ('profile_picker', 'Profile picker'), ('app_home', 'JioHotstar home'),
        ('app_info', 'App info'), ('loading', 'Loading')}


def valid_row_labels(rows, focused):
    """Same-frame visible order only; never a saved app-index/neighbor guess."""
    return (type(rows) is tuple and len(rows) <= 12
            and all(_name(label) for label in rows) and len(set(rows)) == len(rows)
            and (not rows or rows.count(focused) == 1))


def _exclusive(method):
    @wraps(method)
    def guarded(self, *args, **kwargs):
        if not self._phase_lock.acquire(blocking=False):
            raise AppFocusError()
        try:
            return method(self, *args, **kwargs)
        finally:
            self._phase_lock.release()
    return guarded


@dataclass(frozen=True)
class AppFocusScope:
    qualification_id: str = field(repr=False)
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone_session: str = field(repr=False)
    context: str = field(repr=False)
    device_id: str = field(repr=False)
    account_scope: str = field(repr=False)
    job_id: str = field(repr=False)
    lease_owner: str = field(repr=False)
    fencing_token: int = field(repr=False)

    def require_valid(self):
        if (any(not _name(value) for name, value in vars(self).items() if name != "fencing_token")
                or type(self.fencing_token) is not int or self.fencing_token < 1):
            raise AppFocusError()


@dataclass(frozen=True)
class AppFocusReadout:
    scope: AppFocusScope = field(repr=False)
    source_kind: str
    page: str
    focus: str
    focused_label: str = field(repr=False)
    label_confirmed: bool
    sequence: int
    started_at: float
    captured_at: float
    observed_at: float
    row_labels: tuple = field(default=(), repr=False)


class AppFocusNavigator:
    """One-use navigation phase under a separately qualified bounded reader.

    observe(scope=..., after=..., timeout=2.0) must use its native finite read
    deadline; this class rejects overruns but does not spawn unowned threads.
    guard must reread the original job/account authority and exact live device
    lease/fencing token. A constructor or fixture does not qualify a source.
    """
    def __init__(self, *, scope, observe, guard, clock, target_app='sonyliv'):
        if (type(scope) is not AppFocusScope or not callable(observe)
                or not callable(guard) or not callable(clock)):
            raise AppFocusError()
        scope.require_valid()
        if type(target_app) is not str or target_app not in TARGET_LABELS:
            raise AppFocusError()
        self.target_app, self.target_label = target_app, TARGET_LABELS[target_app]
        self._target_identity = (self.target_app, self.target_label)
        self.scope, self._observe, self._guard, self._clock = scope, observe, guard, clock
        self._sequence, self._phase, self._other_label, self._last_read = 0, "new", None, None
        self._correction_key = None
        self._correction_used = False
        self._entry_action = None
        self._phase_lock = threading.Lock()

    def require_target(self, *, target_app):
        self._require_target_current()
        if type(target_app) is not str or target_app != self._target_identity[0]:
            raise AppFocusError()

    def _require_target_current(self):
        # One navigator belongs to one job target for its entire lifetime.
        # Mutable callback metadata cannot rebind a previously verified row.
        if ((self.target_app, self.target_label) != self._target_identity
                or TARGET_LABELS.get(self._target_identity[0]) != self._target_identity[1]):
            raise AppFocusError()

    def _correction_for(self, value):
        if self.target_app == 'sonyliv':
            return {'Shemaroo Astro': 'DOWN', 'Sun NXT': 'UP'}.get(value.focused_label)
        # Only an actually visible adjacent target proves a one-step direction.
        # Another row count or alphabetical ordering is not screen evidence.
        rows = value.row_labels
        if not valid_row_labels(rows, value.focused_label) or self.target_label not in rows:
            return None
        distance = rows.index(self.target_label) - rows.index(value.focused_label)
        return {1: 'DOWN', -1: 'UP'}.get(distance)

    def require_binding(self, *, device_id, lease_owner, fencing_token):
        if (type(device_id) is not str or type(lease_owner) is not str
                or type(fencing_token) is not int
                or (device_id, lease_owner, fencing_token) != (
                    self.scope.device_id, self.scope.lease_owner, self.scope.fencing_token)):
            raise AppFocusError()
        self._owned()

    def _owned(self):
        try:
            self._require_target_current()
            result = self._guard()
            self._require_target_current()
            if result is not None and result is not True:
                raise ValueError
        except Exception:
            raise AppFocusError() from None

    def _read(self, *, after, deadline=None, entry=False):
        try:
            self._owned()
            started = self._clock()
            if not _finite(after) or not _finite(started) or after > started:
                raise ValueError
            timeout = 2.0
            if deadline is not None:
                if not _finite(deadline) or not started < deadline:
                    raise ValueError
                timeout = min(timeout, deadline - started)
            value = self._observe(scope=self.scope, after=after, timeout=timeout)
            self._owned()
            now = self._clock()
            if type(value) is AppFocusReadout and type(value.scope) is AppFocusScope:
                value.scope.require_valid()
            if (type(value) is not AppFocusReadout or type(value.scope) is not AppFocusScope
                    or value.scope != self.scope or not _finite(now)
                    or any(not _finite(t) for t in (value.started_at, value.captured_at, value.observed_at))
                    or not after < value.started_at <= value.captured_at <= value.observed_at <= now
                    or value.started_at < started or now - started > timeout or now - value.started_at > 2
                    or type(value.sequence) is not int or value.sequence <= self._sequence
                    or type(value.source_kind) is not str or value.source_kind != "stb_screen"
                    or (not entry and value.page != "applications_list")
                    or not valid_screen_view(value.page, value.focus, value.focused_label, value.row_labels)
                    or type(value.label_confirmed) is not bool or value.label_confirmed is not True
                    or not _name(value.focused_label)
                    or not valid_row_labels(value.row_labels, value.focused_label)):
                raise ValueError
            self._sequence = value.sequence
            self._last_read = value
            return value
        except Exception:
            raise AppFocusError() from None

    def _entry_decision(self, value, goal):
        if goal not in {'applications_list', 'target_or_top', 'app_info'}:
            raise AppFocusError()
        if value.page == 'app_info' and goal == 'app_info' and value.focused_label == self.target_label:
            return 'ready'
        if value.page == 'app_info' and goal == 'app_info':
            raise AppFocusError()  # Never clear a different/unknown app's data.
        if value.page == 'applications_list':
            if goal == 'app_info':
                raise AppFocusError()  # Never reopen/select an app to repair an exit.
            if goal == 'applications_list':
                return 'ready'
            if value.focused_label == self.target_label:
                return 'target'
            if (value.focus, value.focused_label) == ('aha', 'Aha'):
                return 'top'
            if self.target_label in value.row_labels:
                return 'DOWN' if value.row_labels.index(self.target_label) > value.row_labels.index(value.focused_label) else 'UP'
            return 'UP'  # ONE observed list step toward the actual Aha landmark.
        if value.page in {'profile_picker', 'app_home', 'app_info'}:
            return 'BACK'
        if value.page == 'apps_menu' and goal != 'app_info':
            if value.focused_label == 'Downloaded Apps':
                return 'OK'  # Opens the positively identified menu, not an app.
            return 'DOWN' if value.row_labels.index('Downloaded Apps') > value.row_labels.index(value.focused_label) else 'UP'
        if value.page == 'loading':
            return 'wait'
        raise AppFocusError()

    @_exclusive
    def inspect_entry(self, *, after, goal='target_or_top'):
        if self._phase == 'held':
            raise AppFocusError()
        try:
            value = self._read(after=after, entry=True)
            decision = self._entry_decision(value, goal)
        except Exception:
            self._phase = 'held'
            raise AppFocusError() from None
        signature = (value.page, value.focus, value.focused_label)
        self._entry_action = (decision, goal, signature)
        self._phase = 'entry'
        if decision == 'top': self._phase = 'top'
        elif decision == 'target': self._phase = 'rows_dispatched'
        return decision, signature

    @_exclusive
    def before_entry_key(self, *, key, after, goal='target_or_top'):
        if self._phase != 'entry' or self._entry_action is None or self._entry_action[:2] != (key, goal) or key not in {'UP', 'DOWN', 'BACK', 'OK'}:
            raise AppFocusError()
        value = self._read(after=after, entry=True)
        if (self._entry_decision(value, goal) != key
                or (value.page, value.focus, value.focused_label) != self._entry_action[2]):
            return False  # Cancel a no-longer-needed key BEFORE any device input.
        self._phase = 'entry_dispatched'
        return True

    @_exclusive
    def hold_entry(self):
        """An uncertain/expired navigation intent cannot be replayed."""
        self._phase, self._entry_action = 'held', None

    @_exclusive
    def confirm_top(self, *, after):
        if self._phase != "new":
            raise AppFocusError()
        # Aha is the previously accepted list-top landmark, not an inferred
        # row count or a marker restored from MongoDB.
        value = self._read(after=after)
        if (value.focus, value.focused_label) != ("aha", "Aha"):
            raise AppFocusError()
        self._phase = "top"

    @_exclusive
    def before_initial_down(self, *, after):
        if self._phase != "top":
            raise AppFocusError()
        value = self._read(after=after)
        if (value.focus, value.focused_label) != ("aha", "Aha"):
            raise AppFocusError()
        self._phase = "rows_dispatched"
        return True

    @_exclusive
    def inspect_sony17(self, *, after):
        if self._phase != "rows_dispatched":
            raise AppFocusError()
        inspection_started = self._clock()
        if not _finite(inspection_started):
            raise AppFocusError()
        value = self._read(after=after)
        # A fully VALID unchanged top frame after the one ACKed traversal may
        # precede the capture/display transition. This is NOT a retry of an
        # error, stale/unknown frame or TV input. Only this post-traversal
        # phase may wait once and make one new independently guarded read.
        if (value.focus, value.focused_label) == ("aha", "Aha"):
            deadline = inspection_started + 2.0
            moment = self._clock()
            if not _finite(moment) or moment + 0.25 >= deadline:
                raise AppFocusError()
            time.sleep(0.25)
            after_settle = self._clock()
            if not _finite(after_settle) or not moment <= after_settle < deadline:
                raise AppFocusError()
            value = self._read(after=after_settle, deadline=deadline)
        if value.focus != "app_row":
            raise AppFocusError()
        if value.focused_label == self.target_label:
            self._phase = "target"
            return None
        # Only the two actually demonstrated adjacent app labels establish
        # direction. A generic OTHER label must never authorize another DOWN.
        correction = self._correction_for(value)
        if correction is None:
            self._phase = "held"
            raise AppFocusError()
        self._other_label, self._phase = value.focused_label, "needs_correction"
        self._correction_key = correction
        return correction

    @_exclusive
    def before_correction(self, *, key, after):
        if (self._phase != "needs_correction" or type(key) is not str
                or key not in {"UP", "DOWN"} or key != self._correction_key):
            raise AppFocusError()
        value = self._read(after=after)
        if self._correction_used or value.focus != "app_row":
            raise AppFocusError()
        if value.focused_label == self.target_label:
            # Positive fresh target proof: cancel the planned arrow BEFORE
            # native input, never move away from an already-correct row.
            self._phase = "target"
            return False
        fresh_key = self._correction_for(value)
        if fresh_key is None:
            raise AppFocusError()
        if fresh_key != key:
            self._other_label, self._correction_key = value.focused_label, fresh_key
            return fresh_key  # cancel old direction before native dispatch
        if value.focused_label != self._other_label:
            raise AppFocusError()
        # Consume BEFORE dispatch; uncertain input cannot replay this move.
        self._phase = "correction_dispatched"
        self._correction_used = True
        return True

    @_exclusive
    def confirm_sony_after_correction(self, *, after):
        if self._phase != "correction_dispatched":
            raise AppFocusError()
        inspection_started = self._clock()
        value = self._read(after=after)
        if (value.focus == "app_row" and value.focused_label == self._other_label):
            # One ACKed correction can reach the TV before the capture feed.
            # Reobserve only the same valid old neighbor; NEVER repeat its key.
            deadline = inspection_started + 2.0
            moment = self._clock()
            if not _finite(moment) or moment + 0.25 >= deadline:
                raise AppFocusError()
            time.sleep(0.25)
            after_settle = self._clock()
            if not _finite(after_settle) or not moment <= after_settle < deadline:
                raise AppFocusError()
            value = self._read(after=after_settle, deadline=deadline)
        if (value.focus, value.focused_label) != ("app_row", self.target_label):
            raise AppFocusError()
        self._phase = "target"

    def before_extra_down(self, *, after):
        """Old DOWN-only name cannot dispatch an UP correction by accident."""
        if self._correction_key != "DOWN":
            raise AppFocusError()
        return self.before_correction(key="DOWN", after=after)

    def confirm_sony18(self, *, after):
        """Compatibility name; proof is focused Sony, never an index claim."""
        return self.confirm_sony_after_correction(after=after)

    @_exclusive
    def before_select_sony(self, *, after, allow_correction=False):
        if self._phase != "target":
            raise AppFocusError()
        if type(allow_correction) is not bool:
            raise AppFocusError()
        value = self._read(after=after)
        if (value.focus, value.focused_label) != ("app_row", self.target_label):
            key = self._correction_for(value)
            if (allow_correction and not self._correction_used
                    and value.focus == "app_row" and key is not None):
                self._other_label, self._correction_key = value.focused_label, key
                self._phase = "needs_correction"
                return key  # a PRE-input plan, not permission to select
            raise AppFocusError()
        # SELECT is a single dispatch intent, never an automatic retry.
        self._phase = "select_dispatched"
        return True

    @_exclusive
    def require_dispatch_current(self):
        """Pure final age check AFTER the worker's last ownership/database IO."""
        self._require_target_current()
        value, now = self._last_read, self._clock()
        if (self._phase not in {"rows_dispatched", "correction_dispatched", "select_dispatched", "entry_dispatched"}
                or type(value) is not AppFocusReadout or not _finite(now)
                or not value.observed_at <= now or now - value.started_at > 2):
            raise AppFocusError()
        return True
