"""One-roundtrip idle fence for read-only native qualification, NOT input authority.

No configuration, connection, lease, task or native resource is created here.
An outer owner must already hold the exact device fence and keep its original
worker paused. By default this guard refuses ANY pending production/private
job or intent. One explicit audited closed-private-case READ exception may be
provided; it is not an exact-job production runtime guard or input permission.

Every invocation rereads the same original scope. Ordinary Mongo aggregation
is not a transaction-wide snapshot. No cache/fallback/renewal, relaxed frame
age, native readiness or permission to dispatch an input is provided.
"""
from datetime import datetime, timezone
import math
from threading import Lock
import time

from utils.jio_owner_login import SOURCE, INPUT_STATES, reserves_device
from workers.jio_tv_read_handoff import TvReadOnlyHandoff


class TvReadGuardError(RuntimeError):
    def __init__(self, code="tv_idle_read_guard_held"):
        self.code = code
        super().__init__(code)


def _name(value):
    return type(value) is str and 1 <= len(value) <= 160 and not any(ord(c) < 32 for c in value)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _utc(value):
    if not isinstance(value, datetime):
        raise ValueError
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _busy_jobs(now):
    return {"$or": [
        {"state": {"$nin": ["completed", "delivered", "cancelled", "manual_review", "failed"]}},
        {"lease_until": {"$gt": now}}, {"otp_idle_cleanup_pending": True},
        {"state": "cancelled", "otp_request_confirmed": True,
         "otp_idle_cleanup_pending": {"$exists": False}},
    ]}


def idle_read_pipeline(*, device_id, owner, token, now, reviewed_handoff=None):
    """Existing indexed device row plus bounded private projections only."""
    def lookup(name, query, alias, projection=None):
        return {"$lookup": {"from": name, "pipeline": [
            {"$match": query}, {"$limit": 1}, {"$project": projection or {"_id": 1}}], "as": alias}}

    if reviewed_handoff is not None:
        if type(reviewed_handoff)is not TvReadOnlyHandoff:raise ValueError('invalid_read_handoff')
        reviewed_handoff.require_scope(device_id,owner,token)
    intents={"device_id":device_id,"state":"intent"}
    if reviewed_handoff is not None:intents['$nor']=[reviewed_handoff.exclusion()]
    result = [
        {"$match": {"_id": device_id, "owner": owner, "fencing_token": token,
            "lease_until": {"$type": "date", "$gt": now}, "focus_drain_state": {"$exists": False},
            "tv_native_drain_state": {"$exists": False}}},
        {"$limit": 1}, {"$project": {"_id": 1, "owner": 1, "fencing_token": 1, "lease_until": 1}},
        lookup("jio_automation_jobs", _busy_jobs(now), "_active"),
        lookup("jio_owner_login", {"_id": "default", "device_id": device_id, "source": SOURCE}, "_owners",
            {"_id": 0, "source": 1, "state": 1, "command_state": 1, "reserves_device": 1, "expires_at": 1}),
        lookup("jio_tv_private_acceptance_jobs", {"assigned_device_id": device_id,
            **_busy_jobs(now)}, "_private_jobs"),
        lookup("jio_tv_private_acceptance_intents", intents, "_intents"),
    ]
    if reviewed_handoff is not None:
        def whole(name,query,alias,limit):
            return {'$lookup':{'from':name,'pipeline':[{'$match':query},{'$limit':limit}],'as':alias}}
        result.extend((
            whole('jio_tv_private_acceptance_jobs',{'_id':reviewed_handoff.case_id},'_reviewed_case',2),
            whole('jio_tv_private_acceptance_intents',{'job_id':reviewed_handoff.case_id},'_reviewed_history',10),
            whole('jio_tv_private_functional_cleanup',{'_id':reviewed_handoff.case_id+':abandon'},'_reviewed_cleanup',1),
        ))
    return result


class TvIdleReadGuard:
    """Explicit opt-in callback for passive qualification under an owned fence.

    local_scope must require the same live device/owner/token and absence of a
    local drain hold; it must reject a configured production TV journal. Its
    in-memory checks are repeated after I/O. Separate native/input guards are
    still mandatory. Any uncertain read permanently holds this instance.
    """
    def __init__(self, *, leases, jobs, owner_logins, device_id, owner, token,
                 local_scope, deadline, clock=time.monotonic,
                 utc_clock=lambda: datetime.now(timezone.utc),reviewed_handoff=None,handoff_authority=None):
        try:
            if (not all(_name(value) for value in (device_id, owner))
                    or type(token) is not int or token < 1
                    or not all(callable(port) for port in (local_scope, clock, utc_clock))
                    or not _finite(deadline) or not callable(getattr(leases, "aggregate", None))
                    or any(collection.name != name or collection.database != leases.database
                           for collection, name in ((leases, "jio_device_leases"),
                               (jobs, "jio_automation_jobs"), (owner_logins, "jio_owner_login")))):
                raise ValueError
            if reviewed_handoff is not None:
                if type(reviewed_handoff)is not TvReadOnlyHandoff or not callable(handoff_authority):raise ValueError
                reviewed_handoff.require_scope(device_id,owner,token)
            elif handoff_authority is not None:raise ValueError
        except Exception:
            raise TvReadGuardError("tv_idle_read_guard_config_invalid") from None
        self._leases = leases
        self._device, self._owner, self._token = device_id, owner, token
        self._local, self._clock, self._utc_clock = local_scope, clock, utc_clock
        self._deadline = deadline
        self._handoff=reviewed_handoff
        self._handoff_authority=handoff_authority
        self._handoff_identity=(reviewed_handoff,handoff_authority)
        self._handoff_metadata=None if reviewed_handoff is None else reviewed_handoff.frozen_metadata()
        self._last_clock = -math.inf
        self._held = False
        self._lock = Lock()

    def _current(self):
        handoff,authority=self._handoff_identity
        if self._handoff is not handoff or self._handoff_authority is not authority:raise ValueError
        if self._handoff is not None:
            self._handoff.require_scope(self._device,self._owner,self._token)
            # The trusted owner must recheck the exact private handoff report
            # and its revocation state. A dataclass/hash alone is not a grant.
            if(self._handoff.frozen_metadata()!=self._handoff_metadata
                    or self._handoff_authority(self._handoff)is not True):raise ValueError
        value = self._clock()
        if (not _finite(value) or value < self._last_clock or value >= self._deadline
                or self._local() is not True):
            raise ValueError
        following = self._clock()
        if not _finite(following) or not value <= following < self._deadline:
            raise ValueError
        # Local/audit callbacks may be slow or revoke/change composition. Even
        # the FINAL callback must finish with the original immutable binding.
        if(self._handoff is not handoff or self._handoff_authority is not authority
                or handoff is not None and handoff.frozen_metadata()!=self._handoff_metadata):
            raise ValueError
        self._last_clock = following

    def __call__(self):
        if not self._lock.acquire(blocking=False):
            raise TvReadGuardError("tv_idle_read_guard_busy")
        try:
            if self._held:
                raise ValueError
            self._current()
            before = _utc(self._utc_clock())
            rows = list(self._leases.aggregate(idle_read_pipeline(device_id=self._device,
                owner=self._owner, token=self._token, now=before,reviewed_handoff=self._handoff), maxTimeMS=1000, batchSize=2))
            self._current()
            now = _utc(self._utc_clock())
            if now < before or len(rows) != 1:
                raise ValueError
            row = rows[0]
            if self._handoff is not None:
                if type(row)is not dict:raise ValueError
                row=dict(row)
                self._handoff.validate_rows(row.pop('_reviewed_case',None),
                    row.pop('_reviewed_history',None),row.pop('_reviewed_cleanup',None),now=now)
            expected = {"_id", "owner", "fencing_token", "lease_until", "_active", "_owners", "_private_jobs", "_intents"}
            if (type(row) is not dict or set(row) != expected
                    or type(row["_id"]) is not str or row["_id"] != self._device
                    or type(row["owner"]) is not str or row["owner"] != self._owner
                    or not isinstance(row["fencing_token"], int) or isinstance(row["fencing_token"], bool)
                    or row["fencing_token"] != self._token or _utc(row["lease_until"]) <= now
                    or any(type(row[key]) is not list or row[key] for key in ("_active", "_private_jobs", "_intents"))
                    or type(row["_owners"]) is not list or len(row["_owners"]) > 1):
                raise ValueError
            if row["_owners"]:
                owner_row = row["_owners"][0]
                if (type(owner_row) is not dict
                        or not set(owner_row) <= {"source", "state", "command_state", "reserves_device", "expires_at"}
                        or owner_row.get("source") != SOURCE
                        or ("reserves_device" in owner_row and type(owner_row["reserves_device"]) is not bool)
                        or (owner_row.get("state") in INPUT_STATES | {"fiber_link_required"}
                            and not isinstance(owner_row.get("expires_at"), datetime))
                        or owner_row.get("command_state") == "queued"
                        or reserves_device(owner_row, now=now)):
                    raise ValueError
            self._current()
            final = _utc(self._utc_clock())
            if final < now or _utc(row["lease_until"]) <= final:
                raise ValueError
            return True
        except Exception:
            self._held = True
            raise TvReadGuardError() from None
        except BaseException:
            self._held = True
            raise
        finally:
            self._lock.release()
