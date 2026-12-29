"""Opt-in real legacy-job composition for an owned read-only screen producer.

Nothing loads private configuration, starts a producer or enables this factory
by default. An operator must separately admit the immutable physical binding
and continue to authorize it. The binding is not inferred from buyer identity.

`phone_session` means this runtime's verified LOCAL DEVICE-LEASE ADMISSION,
not an ADB connection/session/boot attestation. Native phone readiness remains
the existing input transport's responsibility; no constructor certifies it.
"""
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import threading
import time
import uuid

from bson import ObjectId

from workers.jio_app_focus import AppFocusError, AppFocusNavigator, AppFocusReadout, AppFocusScope, _name, _finite


class AppFocusDrainUnproved(AppFocusError):
    """Sticky exact-owned cleanup uncertainty; never an ordinary input retry."""

_JOB_PROJECTION = {name: 1 for name in ('_id', 'user_id', 'state', 'lease_owner', 'lease_until',
    'device_fencing_token', 'assigned_device_id', 'number_backend', 'target_app',
    'clear_app_data', 'open_app', 'cycle_number', 'job_kind', 'recovery_state',
    'customer_cancelled_at', 'customer_cancel_refund_pending')}
_OWNER_PROJECTION = {name: 1 for name in ('_id', 'source', 'reserves_device',
    'command_state', 'state', 'expires_at')}


def _utc(value):
    if not isinstance(value, datetime):
        raise AppFocusError()
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _authority_pipeline(job_query, *, device_id, worker_id, token, now):
    """Exact indexed read-only query shape, also usable by source diagnostics."""
    from utils.jio_owner_login import SOURCE
    return [
        {'$match': job_query},
        {'$limit': 1},
        {'$project': _JOB_PROJECTION},
        {'$lookup': {'from': 'jio_owner_login', 'pipeline': [
            {'$match': {'_id': 'default', 'source': SOURCE, 'device_id': device_id}},
            {'$project': _OWNER_PROJECTION}], 'as': '_focus_owner'}},
        {'$lookup': {'from': 'jio_device_leases', 'pipeline': [
            {'$match': {'_id': device_id, 'owner': worker_id,
                'fencing_token': token, 'lease_until': {'$type': 'date', '$gt': now},
                'focus_drain_state': {'$exists': False}}},
            {'$project': {'_id': 1, 'owner': 1, 'fencing_token': 1, 'lease_until': 1}}],
            'as': '_focus_lease'}},
    ]


def _read_authority_snapshot(worker, job, binding, now):
    """One read-only wire roundtrip, not cached or relaxed authority.

    Each lookup remains bound to the same database and exact indexed identity.
    Project on the server: no phone/OTP/session payload enters the snapshot.
    Ordinary aggregation is not claimed to be a transaction-wide snapshot;
    the original final source/config/expiry and frame-age checks still apply.
    An unsupported/slow/failed aggregate holds; there is no fallback/retry.
    """
    collections = ((worker.jobs, 'jio_automation_jobs'),
                   (worker.owner_logins, 'jio_owner_login'),
                   (worker.device_leases, 'jio_device_leases'))
    if (not callable(getattr(worker.jobs, 'aggregate', None))
            or any(collection.name != name or collection.database != worker.db
                   for collection, name in collections)):
        raise AppFocusError()
    token = getattr(worker, '_device_fencing_token', None)
    if type(token) is not int or token != job.get('device_fencing_token'):
        raise AppFocusError()
    pipeline = _authority_pipeline(worker._owned_job_query(job, 'ready_stb'),
        device_id=binding.device_id, worker_id=worker.config.worker_id, token=token, now=now)
    # Output is at most ONE row. A batch capacity of TWO lets the server
    # exhaust the cursor rather than require an extra empty getMore roundtrip.
    rows = list(worker.jobs.aggregate(pipeline, maxTimeMS=1500, batchSize=2))
    if not rows:
        return None, None, None
    if len(rows) != 1 or type(rows[0]) is not dict:
        raise AppFocusError()
    current = dict(rows[0])
    owners, leases = current.pop('_focus_owner'), current.pop('_focus_lease')
    if (type(owners) is not list or len(owners) > 1 or type(leases) is not list
            or len(leases) > 1 or not set(current) <= set(_JOB_PROJECTION)
            or any(type(row) is not dict or not set(row) <= set(_OWNER_PROJECTION) for row in owners)
            or any(type(row) is not dict or not set(row) <= {'_id','owner','fencing_token','lease_until'} for row in leases)):
        raise AppFocusError()
    return current, owners[0] if owners else None, leases[0] if leases else None


def _job_id(value):
    if type(value) is ObjectId:
        return str(value)
    if _name(value):
        return value
    raise AppFocusError()


@dataclass(frozen=True)
class FocusPhysicalBinding:
    qualification_id: str = field(repr=False)
    source_uuid: str = field(repr=False)
    device_id: str = field(repr=False)
    phone_serial_sha256: str = field(repr=False)

    def require_valid(self):
        if (any(not _name(value) for value in (self.qualification_id, self.source_uuid, self.device_id))
                or type(self.phone_serial_sha256) is not str or len(self.phone_serial_sha256) != 64
                or any(char not in '0123456789abcdef' for char in self.phone_serial_sha256)):
            raise AppFocusError()


class FocusJobRuntimeFactory:
    """One producer at a time; uncertain drain stays held across all orders.

    A refused order is never replayed. After its exact producer has PROVED
    drain, a different order may independently qualify fresh screen evidence.

    `authority(binding)` must return True from the caller's separately admitted
    physical association/qualification authority. Merely returning True in a
    fixture, constructing a binding or decrypting a draft is NOT that proof.
    Exact operator and broker bindings are checked before any broker creation.
    """
    def __init__(self, *, physical_binding, broker_binding, authority,
                 broker_factory=None, clock=None, utc_now=lambda: datetime.now(timezone.utc)):
        if clock is None:
            from workers.jio_app_focus_broker_client import shared_focus_clock
            clock=shared_focus_clock()
        if (type(physical_binding) is not FocusPhysicalBinding or not callable(authority)
                or not callable(clock) or not callable(utc_now)
                or (broker_factory is not None and not callable(broker_factory))):
            raise AppFocusError()
        physical_binding.require_valid()
        from workers.jio_app_focus_broker_client import FocusBrokerBinding
        if type(broker_binding) is not FocusBrokerBinding:
            raise AppFocusError()
        broker_binding.require_valid()
        if (getattr(broker_binding, 'qualification_id', None) != physical_binding.qualification_id
                or getattr(broker_binding, 'source_uuid', None) != physical_binding.source_uuid):
            raise AppFocusError()
        self._binding, self._broker_binding = physical_binding, broker_binding
        self._authority, self._make_broker = authority, broker_factory
        self._clock, self._utc_now = clock, utc_now
        self._lock, self._held = threading.Lock(), False
        self._failed_orders = set()

    def __call__(self, worker, job):
        # Capture the real immutable job snapshot, never a fake idle job.
        return FocusJobRuntime(self, worker, deepcopy(job))


class FocusJobRuntime:
    def __init__(self, factory, worker, job):
        if type(factory) is not FocusJobRuntimeFactory or type(job) is not dict:
            raise AppFocusError()
        self._factory, self._worker, self._job = factory, worker, job
        self._broker, self._entered, self._closed, self._owns = None, False, False, False
        self._navigator = None
        self._scope = None
        self._drain_failure = False
        self._identity = self._projection(job)
        cycle,kind=self._identity[9:11]
        if ((cycle is not None and (type(cycle) is not int or cycle<0))
                or (kind is not None and not _name(kind))):
            raise AppFocusError()
        # Stable business order/cycle, NOT the changing claim/fence token.
        self._failure_key=(self._identity[0],cycle,kind)
        self._phone_admission = None
        self._guard_failure = 'none'
        self._guard_completed_at = None
        self._read_status = 'not_run'
        self._read_started_at = self._read_returned_at = None
        self._read_value = None
        self._select_boundary = 'not_run'
        self._select_error = 'none'

    @staticmethod
    def _projection(job):
        user = job.get('user_id')
        token = job.get('device_fencing_token')
        if (type(job) is not dict or not isinstance(user, int) or isinstance(user, bool) or user < 1
                or type(token) is not int or token < 1 or job.get('state') != 'ready_stb'
                or not _name(job.get('lease_owner'))
                or job.get('number_backend') == 'tv'
                or any(job.get(name) is not None for name in ('recovery_state', 'customer_cancelled_at'))
                or job.get('customer_cancel_refund_pending') is True):
            raise AppFocusError()
        return (_job_id(job.get('_id')), int(user), token, job['lease_owner'],
                job.get('assigned_device_id'), job.get('number_backend'),
                job.get('target_app'), job.get('clear_app_data'), job.get('open_app'),
                job.get('cycle_number'), job.get('job_kind'))

    def require_current(self):
        """Fresh actual job, unexpired physical lease and owner/lane authority.

        Called around startup/read/OCR and by navigator after the producer
        returns. The navigator's pure original-frame age check follows this
        final IO; slow DB reads do not refresh timestamps.
        """
        stage = 'binding'
        try:
            factory, worker, job = self._factory, self._worker, self._job
            binding = factory._binding
            binding.require_valid()
            if (self._closed or factory._held or factory._authority(binding) is not True
                    or (self._entered and (self._navigator.scope != self._scope
                        or getattr(self._navigator._guard, '__self__', None) is not self
                        or getattr(self._navigator._guard, '__func__', None) is not FocusJobRuntime.require_current))):
                raise ValueError
            stage = 'config'
            config = worker.config
            serial = getattr(config, 'phone_serial', None)
            if (type(serial) is not str or not serial
                    or hashlib.sha256(serial.encode('utf-8')).hexdigest() != binding.phone_serial_sha256
                    or config.device_id != binding.device_id
                    or config.worker_id != job['lease_owner']
                    or getattr(worker, '_device_fencing_token', None) != job['device_fencing_token']
                    or getattr(worker.device, 'config', None) is not config
                    or job.get('assigned_device_id', binding.device_id) != binding.device_id
                    or not callable(getattr(worker.jobs, 'find_one', None))
                    or not callable(getattr(worker.device_leases, 'find_one', None))
                    or not callable(getattr(worker.owner_logins, 'find_one', None))):
                raise ValueError
            # Check the lane BEFORE the one projected authority read. All
            # three existing DB predicates run server-side in one request,
            # avoiding cumulative network RTT after the original screen frame.
            stage = 'lane'
            worker._require_legacy_tv_lane_clear()
            stage = 'job'
            current, recovery, physical = _read_authority_snapshot(
                worker, job, binding, _utc(factory._utc_now()))
            now = _utc(factory._utc_now())
            if (type(current) is not dict or self._projection(current) != self._identity
                    or _utc(current.get('lease_until')) <= now):
                raise ValueError
            from utils.jio_owner_login import reserves_device
            stage = 'owner'
            if reserves_device(recovery, now=now) or (recovery and recovery.get('command_state') == 'queued'):
                raise ValueError
            # Exact physical lease predicate was the last server-side lookup.
            # Retain the helper's local undrained/fence checks and independently
            # validate its projected result without a duplicate wire query.
            stage = 'physical_lease'
            worker._require_focus_drain_clear()
            if (type(physical) is not dict or physical.get('_id') != binding.device_id
                    or physical.get('owner') != config.worker_id
                    or type(physical.get('fencing_token')) is not int
                    or physical['fencing_token'] != job['device_fencing_token']):
                raise ValueError
            physical_expiry = _utc(physical.get('lease_until'))
            stage = 'source_recheck'
            if factory._authority(binding) is not True:
                raise ValueError
            stage = 'final_expiry'
            final_now = _utc(factory._utc_now())
            if (_utc(current.get('lease_until')) <= final_now or physical_expiry <= final_now
                    or worker.config is not config or worker.device.config is not config
                    or config.device_id != binding.device_id or config.worker_id != job['lease_owner']
                    or hashlib.sha256(config.phone_serial.encode('utf-8')).hexdigest() != binding.phone_serial_sha256
                    or worker._device_fencing_token != job['device_fencing_token']):
                raise ValueError
            self._guard_failure = 'none'
            self._guard_completed_at = factory._clock()
            return True
        except Exception:
            self._guard_failure = stage
            raise AppFocusError() from None

    def _observe(self, **options):
        """Retain only bounded local timing and the last returned typed read.

        This does not retry, refresh timestamps or grant any dispatch. The
        original navigator still performs every existing validation/guard.
        """
        self._read_status = 'pending'
        self._read_value = None
        self._read_started_at = self._factory._clock()
        try:
            value = self._broker.observe(**options)
        except BaseException:
            self._read_status = 'source_refused'
            raise
        self._read_returned_at = self._factory._clock()
        self._read_status = 'source_returned'
        if type(value) is AppFocusReadout:
            self._read_value = value
        return value

    def mark_select_preparation(self):
        self._select_boundary = 'phone_preparation'

    def mark_select_check(self):
        self._select_boundary = 'screen_check'

    def record_select_error(self, error):
        # Never serialize exception text/class, paths, OCR or a provider code.
        code = getattr(error, 'code', None)
        allowed = {'remote_not_ready','phone_locked','phone_not_ready','adb_timeout',
                   'adb_failed','screen_size_unknown','app_action_unverified','app_screen_unverified'}
        self._select_error = code if type(code) is str and code in allowed else 'unknown'

    @property
    def navigator(self):
        if not self._entered or self._closed or type(self._navigator) is not AppFocusNavigator:
            raise AppFocusError()
        self.require_current()
        return self._navigator

    @property
    def clock(self):
        self.require_local_binding()
        return self._factory._clock

    def require_local_binding(self):
        """Pure lifecycle/config check for the private nested broker port.

        Fresh job/owner/physical-lease IO remains in the navigator's before and
        after-read guard and this runtime's before/after-prewarm guard. This
        check NEVER replaces those IO boundaries or certifies new authority.
        """
        worker, binding = self._worker, self._factory._binding
        if (self._closed or self._factory._held
                or worker.config.device_id != binding.device_id
                or worker.config.worker_id != self._identity[3]
                or worker._device_fencing_token != self._identity[2]
                or hashlib.sha256(worker.config.phone_serial.encode()).hexdigest() != binding.phone_serial_sha256
                or worker.device.config is not worker.config):
            raise AppFocusError()
        return True

    def require_final_dispatch_current(self, navigator):
        """PURE original-frame check following the navigator's final IO.

        Only this exact runtime's navigator uses require_current before/after
        every read. No independent caller/scope is admitted by this shortcut.
        """
        self.require_local_binding()
        if (not self._entered or navigator is not self._navigator
                or navigator.scope != self._scope
                or getattr(navigator._guard, '__self__', None) is not self
                or getattr(navigator._guard, '__func__', None) is not FocusJobRuntime.require_current):
            raise AppFocusError()
        return navigator.require_dispatch_current()

    def __enter__(self):
        factory = self._factory
        if self._entered or self._closed or not factory._lock.acquire(blocking=False):
            raise AppFocusError()
        self._owns = True
        try:
            if self._failure_key in factory._failed_orders:
                raise AppFocusError()
            if self._worker.job_still_owned(self._job, 'ready_stb') is not True:
                raise AppFocusError()
            self.require_current()
            # A new lease-admission nonce, NOT an invented native phone session.
            self._phone_admission = 'lease-admission-' + uuid.uuid4().hex
            if factory._make_broker is None:
                from workers.jio_app_focus_broker_client import OwnedFocusBroker
                make = OwnedFocusBroker
            else:
                make = factory._make_broker
            self._broker = make(binding=factory._broker_binding, guard=self.require_local_binding, clock=factory._clock)
            entered = self._broker.__enter__()
            if entered is not self._broker:
                raise AppFocusError()
            self.require_current()
            if (not _name(self._broker.source_session)
                    or self._broker.source_uuid != factory._binding.source_uuid):
                raise AppFocusError()
            scope = AppFocusScope(factory._binding.qualification_id, self._broker.source_session,
                self._broker.source_uuid, self._phone_admission, 'legacy-ready-stb',
                factory._binding.device_id, 'buyer:' + str(self._identity[1]), self._identity[0],
                self._identity[3], self._identity[2])
            self._scope = scope
            self._navigator = AppFocusNavigator(scope=scope, observe=self._observe,
                                               guard=self.require_current, clock=factory._clock,
                                               target_app=self._job.get('target_app'))
            self._entered = True
            return self
        except BaseException as error:
            factory._failed_orders.add(self._failure_key)
            self._close()
            if not isinstance(error, Exception):
                raise
            raise AppFocusError() from None

    def _close(self):
        if self._drain_failure:
            raise AppFocusDrainUnproved()
        drained = False
        try:
            if self._broker is not None:
                self._broker.close()
                if self._broker.drained is not True:
                    raise AppFocusError()
            drained = True
        except BaseException as error:
            self._factory._held = True
            self._drain_failure = True
            # Set local authority hold BEFORE attempting its one durable
            # fence marker. A failed/lost marker ACK never clears this hold.
            self._worker._hold_app_focus_undrained(self)
            if not isinstance(error, Exception):
                raise
            raise AppFocusDrainUnproved() from None
        finally:
            self._closed = True
            if self._owns and drained:
                self._owns = False
                self._factory._lock.release()

    def __exit__(self, exception_type, exception, traceback):
        if exception_type is not None:
            self._factory._failed_orders.add(self._failure_key)
        self._close()
        return False

    def refusal_diagnostic(self):
        """Fixed public enums only; no job/source/customer identity or IO."""
        from workers.jio_app_focus_broker_client import StartupHold, STARTUP_STAGES, STARTUP_KINDS
        phases={'new','top','rows_dispatched','needs_correction','correction_dispatched',
                'target','select_dispatched','held'}
        labels={'Aha','SonyLIV','Shemaroo Astro','Sun NXT'}
        phase=getattr(self._navigator,'_phase',None)
        label=getattr(getattr(self._navigator,'_last_read',None),'focused_label',None)
        hold=getattr(self._broker,'startup_hold',None)
        valid_hold=(type(hold) is StartupHold and type(hold.stage) is str and type(hold.kind) is str
                    and hold.stage in STARTUP_STAGES and hold.kind in STARTUP_KINDS)
        return {'phase':phase if type(phase) is str and phase in phases else 'entry',
                'label':label if type(label) is str and label in labels else 'unavailable',
                'source_stage':hold.stage if valid_hold else 'none',
                'source_kind':hold.kind if valid_hold else 'none',
                'producer_drained':self._closed and not self._drain_failure}

    def final_check_diagnostic(self):
        """Fixed enums/numeric durations only, measured BEFORE cleanup time."""
        from workers.jio_app_focus_broker_client import ReadDiagnostic
        source=getattr(self._broker,'read_diagnostic',None)
        source_stage=source.stage if type(source)is ReadDiagnostic else 'none'
        source_kind=source.kind if type(source)is ReadDiagnostic else 'none'
        source_ms=source.elapsed_ms if type(source)is ReadDiagnostic else None
        if type(source_stage)is not str or source_stage not in {
                'none','request_validation','authority_before','wire_exchange',
                'authority_after','native_held','reply_validation'}:source_stage='unknown'
        if type(source_kind)is not str or source_kind not in {'none','refused','deadline','cancelled'}:source_kind='unknown'
        if not _finite(source_ms)or not 0<=source_ms<=120000:source_ms=None
        guard = self._guard_failure
        guard_allowed={'none','binding','config','job','lane','owner','physical_lease',
                       'source_recheck','final_expiry'}
        guard = guard if type(guard) is str and guard in guard_allowed else 'unknown'
        read = self._read_status
        read = read if type(read) is str and read in {'not_run','pending','source_refused','source_returned'} else 'unknown'
        boundary = self._select_boundary
        boundary = boundary if type(boundary) is str and boundary in {'not_run','phone_preparation','screen_check'} else 'unknown'
        error = self._select_error
        error = error if type(error) is str and error in {'none','unknown','remote_not_ready','phone_locked',
            'phone_not_ready','adb_timeout','adb_failed','screen_size_unknown',
            'app_action_unverified','app_screen_unverified'} else 'unknown'
        value = self._read_value
        def elapsed(start,end):
            if not _finite(start) or not _finite(end) or not 0<=end-start<=120:
                return None
            return round((end-start)*1000,1)
        read_ms=elapsed(self._read_started_at,self._read_returned_at)
        age_ms=elapsed(value.started_at,self._guard_completed_at) if type(value) is AppFocusReadout else None
        cause='unclassified'
        if guard!='none':cause='ownership_or_authority'
        elif boundary=='phone_preparation' and error!='none':cause='phone_preparation'
        elif read=='source_refused':cause='source_read'
        elif type(value) is AppFocusReadout:
            last=getattr(self._navigator,'_last_read',None)
            phase=getattr(self._navigator,'_phase',None)
            if last is not value:
                cause='freshness' if age_ms is not None and age_ms>2000 else 'read_validation'
            elif phase=='target' and (value.focus,value.focused_label)!=('app_row',self._navigator.target_label):
                cause='final_label'
            elif phase=='select_dispatched' and error!='none':cause='dispatch_or_ack'
        return dict(cause=cause,guard=guard,read=read,boundary=boundary,error=error,
                    source_ms=read_ms,frame_age_after_guard_ms=age_ms,
                    reader_stage=source_stage,reader_kind=source_kind,reader_ms=source_ms)
