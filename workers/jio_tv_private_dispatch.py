"""One explicitly reserved TV test job, never a production queue consumer.

The caller owns the existing shared physical fence for the *whole* test,
including the wait for OTP and any recovery/rollback. This dispatcher neither
acquires nor releases that fence, creates orders, nor opens native ports. Its
trusted runtime builder is not a device-qualification or deployment switch.
"""

from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import re
from threading import Lock

from bson import ObjectId
from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from utils.jio_customer_controls import customer_window_fields
from utils.jio_owner_login import SOURCE, reserves_device
from workers.jio_tv_activation_intent import TvActivationScope
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_request_handoff import _snapshot, _utc
from workers.jio_tv_runtime import TvJobRuntime


PRIVATE_JOBS = "jio_tv_private_acceptance_jobs"
PRIVATE_INTENTS = "jio_tv_private_acceptance_intents"
PRODUCTION_JOBS = "jio_automation_jobs"
DEVICE_LEASES = "jio_device_leases"
OWNER_LOGINS = "jio_owner_login"
_ACTIVE = ("preparing", "ready_request_otp", "awaiting_customer_otp", "ready_verify_otp",
           "ready_stb", "awaiting_customer_resend", "otp_retry_hold")
_PHASES = ("ready_request_otp", "ready_verify_otp", "ready_stb")
_CLAIM_FIELDS = ("state", "number_backend", "tv_qualification_id", "tv_private_case_id",
                 "assigned_device_id", "target_app", "job_kind", "cycle_number",
                 "otp_generation", "otp_expiry_requeues", "mobile_ciphertext", "otp_ciphertext",
                 "tv_otp_request_ref", "tv_apps_checkpoint", "recovery_state",
                 "customer_cancelled_at", "customer_cancel_refund_pending", "device_fencing_token",
                 "lease_owner", "lease_until", "tv_private_dispatch", "clear_app_data", "open_app")


class TvPrivateDispatchError(RuntimeError):
    pass


def _name(value):
    return type(value) is str and 1 <= len(value) <= 160


class TvPrivateDispatcher:
    """Advance exactly one pre-provisioned private order by one eligible phase."""

    def __init__(self, journal, *, live_jobs, owner_logins, job_id, case_id, device_id,
                 owner, token, qualification_id, target_app, mobile_revision, reserved_through,
                 clear_app_data, open_app, guard, build_runtime, clock=lambda: datetime.now(timezone.utc),
                 coalesced_reads=False,private_continuation=None,share_native_guard=False):
        try:
            if not isinstance(journal, TvInputJournal):
                raise ValueError
            jobs, leases, intents = journal._jobs, journal._leases, journal._intents
            if (jobs.name != PRIVATE_JOBS or intents.name != PRIVATE_INTENTS
                    or live_jobs.name != PRODUCTION_JOBS or owner_logins.name != OWNER_LOGINS
                    or leases.name != DEVICE_LEASES
                    or any(collection.database != leases.database for collection in
                           (jobs, intents, live_jobs, owner_logins))
                    or not (_name(job_id) or type(job_id) is ObjectId)
                    or not all(_name(name) for name in (case_id, device_id, owner, qualification_id))
                    or type(token) is not int or token < 1
                    or type(target_app) is not str or target_app not in {"hoichoi", "jiohotstar", "sonyliv", "zee5"}
                    or type(mobile_revision) is not str or re.fullmatch(r"[a-f0-9]{64}", mobile_revision) is None
                    or type(clear_app_data) is not bool or type(open_app) is not bool or type(coalesced_reads)is not bool
                    or not all(callable(port) for port in (guard, build_runtime, clock))):
                raise ValueError
            self._through = _utc(reserved_through)
            if self._through.microsecond % 1000:
                raise ValueError  # Mongo stores the exact deadline at millisecond precision.
            self._journal = journal
            self._jobs = jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
            self._live, self._owner_logins, self._leases = live_jobs, owner_logins, leases
            self._owner, self._device, self._token = owner, device_id, token
            self._job_id, self._qualification = job_id, qualification_id
            self._mobile_revision = mobile_revision
            self._reservation = {"owner": owner, "token": token, "through": self._through}
            self._case = {"tv_private_case_id": case_id, "assigned_device_id": device_id,
                          "number_backend": "tv", "tv_qualification_id": qualification_id,
                          "target_app": target_app, "clear_app_data": clear_app_data, "open_app": open_app}
            self._guard, self._build, self._clock = guard, build_runtime, clock
            self._coalesced_reads=self._original_coalesced_reads=coalesced_reads
            if private_continuation is not None:
                from workers.jio_tv_private_continuation import TvPrivateContinuation
                if(type(private_continuation)is not TvPrivateContinuation or coalesced_reads is not True
                        or(private_continuation.case_id,private_continuation.qualification_id,
                            private_continuation.device_id,private_continuation.owner,private_continuation.token,
                            private_continuation.mobile_revision,private_continuation.target_app,
                            private_continuation.clear_app_data,private_continuation.open_app)!=
                           (case_id,qualification_id,device_id,owner,token,mobile_revision,target_app,clear_app_data,open_app)):
                    raise ValueError
            if(type(share_native_guard)is not bool or share_native_guard and
                    (private_continuation is None or coalesced_reads is not True)):raise ValueError
            self._share_native_guard=self._original_share_native_guard=share_native_guard
            self._continuation=self._original_continuation=private_continuation
            self._continuation_frozen=None if private_continuation is None else private_continuation.frozen()
            self._lock, self._held = Lock(), False
        except Exception:
            raise TvPrivateDispatchError("tv_private_config_invalid") from None

    def _require_reservation(self):
        if self._share_native_guard is not self._original_share_native_guard:raise ValueError
        if(self._continuation is not self._original_continuation or self._continuation is not None
                and self._continuation.frozen()!=self._continuation_frozen):raise ValueError
        if self._coalesced_reads is not self._original_coalesced_reads:raise ValueError
        if self._coalesced_reads:return self._coalesced_reservation()
        if self._guard() is not True:
            raise ValueError
        if self._live.find_one({"$or": [
            {"state": {"$in": list(_ACTIVE)}}, {"otp_idle_cleanup_pending": True},
            {"state": "cancelled", "otp_request_confirmed": True,
             "otp_idle_cleanup_pending": {"$exists": False}},
        ]}, {"_id": 1}) is not None:
            raise ValueError
        recovery = self._owner_logins.find_one({"_id": "default", "device_id": self._device,
                                                "source": SOURCE})
        if reserves_device(recovery, now=_utc(self._clock())):
            raise ValueError
        if self._jobs.find_one({"_id": {"$ne": self._job_id}, "$or": [
            {"state": {"$in": list(_ACTIVE)}}, {"otp_idle_cleanup_pending": True},
        ]}, {"_id": 1}) is not None:
            raise ValueError
        if self._journal._intents.find_one({"device_id": self._device, "state": "intent",
                                            "job_id": {"$ne": self._job_id}}, {"_id": 1}) is not None:
            raise ValueError
        row = self._leases.find_one({"_id": self._device})
        now = _utc(self._clock())
        if (type(row) is not dict or row.get("owner") != self._owner
                or type(row.get("fencing_token")) is not int or row["fencing_token"] != self._token
                or not now < self._through <= _utc(row.get("lease_until"), bson=True)):
            raise ValueError
        return True

    def _coalesced_reservation(self,*,native_details=False):
        # Fresh network IO on EVERY call. Do not lend this snapshot to another
        # callback or carry it across a scene/input boundary as authorization.
        from workers.jio_tv_private_guard_read import reservation_pipeline
        if self._guard()is not True:raise ValueError
        started=_utc(self._clock())
        continuation=self._original_continuation
        if(type(native_details)is not bool or native_details and
                (self._share_native_guard is not True or continuation is None)):raise ValueError
        if continuation is not None:
            continuation.authorize(device_id=self._device,owner=self._owner,token=self._token,now=started)
        options={}if continuation is None else{'private_continuation':continuation}
        if native_details:options['native_details']=True
        rows=list(self._leases.aggregate(reservation_pipeline(device_id=self._device,owner=self._owner,
            token=self._token,job_id=self._job_id,active_states=_ACTIVE,owner_source=SOURCE,**options),
            maxTimeMS=1000,batchSize=2))
        if self._guard()is not True:raise ValueError
        now=_utc(self._clock())
        if now<started or len(rows)!=1 or type(rows[0])is not dict:raise ValueError
        row=rows[0]
        if continuation is not None:
            row=continuation.extract(row,now=now)
            finished=_utc(self._clock())
            if finished<now or not continuation.time_valid(finished):raise ValueError
        native_lease={key:row[key]for key in('_id','owner','fencing_token','lease_until')if key in row}
        if native_details:
            for key in('focus_drain_state','tv_native_drain_state'):
                if key in row:native_lease[key]=row.pop(key)
        if(set(row)!={'_id','owner','fencing_token','lease_until','_active','_owners','_other','_intents','_current'}
                or type(row.get('_id'))is not str or row['_id']!=self._device
                or type(row.get('owner'))is not str or row['owner']!=self._owner
                or type(row.get('fencing_token'))is not int or row['fencing_token']!=self._token
                or not now<self._through<=_utc(row.get('lease_until'),bson=True)):
            raise ValueError
        for name in('_active','_owners','_other','_intents','_current'):
            if type(row[name])is not list or len(row[name])>1 or any(type(item)is not dict for item in row[name]):
                raise ValueError
        if row['_active']or row['_other']or row['_intents']:raise ValueError
        if row['_owners']:
            owner=row['_owners'][0]
            if(owner.get('_id')!='default'or type(owner.get('device_id'))is not str
                    or owner['device_id']!=self._device or type(owner.get('source'))is not str
                    or owner['source']!=SOURCE or owner.get('command_state')=='queued'
                    or reserves_device(owner,now=now)):raise ValueError
        current=row['_current'][0]if row['_current']else None
        return (current,native_lease,row['_owners'][0]if row['_owners']else None)if native_details else current

    def _matches(self, row):
        return (type(row) is dict and row.get("_id") == self._job_id
                and all(type(row.get(key)) is type(value) and row[key] == value
                        for key, value in self._case.items())
                and type(row.get("mobile_ciphertext")) is str
                and 16 <= len(row["mobile_ciphertext"]) <= 8192
                and sha256(("tv-mobile-v1:" + row["mobile_ciphertext"]).encode()).hexdigest()
                == self._mobile_revision)

    def _same_reservation(self, saved):
        return (type(saved) is dict and set(saved) == set(self._reservation)
                and type(saved.get("owner")) is str and saved["owner"] == self._owner
                and type(saved.get("token")) is int and saved["token"] == self._token
                and _utc(saved.get("through"), bson=True) == self._through)

    def run_next(self, *, preparation_only=False):
        """Claim only the authorized row; never fall back, retry, or release hardware."""
        if type(preparation_only)is not bool:
            raise TvPrivateDispatchError('tv_private_config_invalid')
        if not self._lock.acquire(blocking=False):
            raise TvPrivateDispatchError("tv_private_busy")
        try:
            if self._held:
                raise ValueError
            self._require_reservation()
            row = self._jobs.find_one({"_id": self._job_id})
            if not self._matches(row):
                raise ValueError
            if (row.get("recovery_state") is not None or "customer_cancelled_at" in row
                    or (row.get("customer_cancel_refund_pending") is not None
                        and row["customer_cancel_refund_pending"] is not False)):
                raise ValueError
            previous = row.get("tv_private_dispatch")
            if "tv_private_dispatch" in row:
                if (type(previous) is not dict or set(previous) != {"state", "revision", "reservation"}
                        or previous.get("state") not in _PHASES
                        or type(previous.get("revision")) is not str
                        or not self._same_reservation(previous.get("reservation"))):
                    raise ValueError
            elif (row.get("state") != "ready_request_otp"
                  or type(row.get("otp_expiry_requeues", 0)) is not int
                  or row.get("otp_expiry_requeues", 0) != 0):
                raise ValueError
            if row.get("state") in {"awaiting_customer_otp", "awaiting_customer_resend"}:
                return "waiting"
            if row.get("state") not in _PHASES:
                raise ValueError
            # A private continuation may authorize read-only inspection of
            # known old history. It does NOT supersede the journal's unique
            # unresolved device lane. Reject before claiming/building native
            # resources, rather than discovering the collision after capture.
            self._journal.require_device_lane_clear(self._device)
            phase = row["state"]
            if preparation_only and(phase!='ready_request_otp' or row.get('otp_expiry_requeues',0)!=0):
                raise ValueError
            if phase == "ready_request_otp":
                now = _utc(self._clock())
                deadline = _utc(customer_window_fields(row, now)["customer_action_deadline_at"], bson=True)
                if not now < deadline < self._through:
                    raise ValueError  # The expected OTP window must not outlast the device reservation.
            # The actual customer OTP handler writes lease_until=None after
            # the request handoff removed its job lease. Accept precisely that
            # empty handoff shape for the original request -> verify revision,
            # not a foreign owner, live lease, new initial request or replay.
            empty_customer_handoff=(phase=='ready_verify_otp'and type(previous)is dict
                and previous.get('state')=='ready_request_otp'
                and 'lease_owner'not in row and row.get('lease_until')is None)
            if any(key in row for key in ("lease_owner", "lease_until"))and not empty_customer_handoff:
                # Verify preserves its job lease on the ready_stb handoff.
                # That exact lease may advance to Activate, never be stolen,
                # recreated from history, or used to retry any earlier phase.
                if (phase != "ready_stb" or type(previous) is not dict
                        or previous.get("state") != "ready_verify_otp"
                        or row.get("lease_owner") != self._owner
                        or type(row.get("device_fencing_token")) is not int
                        or row["device_fencing_token"] != self._token
                        or _utc(row.get("lease_until"), bson=True) != self._through):
                    raise ValueError
            elif phase == "ready_stb":
                raise ValueError
            update = {"lease_owner": self._owner, "device_fencing_token": self._token,
                      "lease_until": self._through}
            proposed = {**row, **update}
            revision = (TvActivationScope.from_job(self._journal, proposed).intent_id
                        if phase == "ready_stb" else TvActionScope.from_job(proposed)._revision)
            marker = {"state": phase, "revision": revision, "reservation": self._reservation}
            if previous is not None and previous["state"] == phase and previous["revision"] == revision:
                raise ValueError
            update["tv_private_dispatch"] = marker
            self._require_reservation()
            claimed = self._jobs.find_one_and_update(
                {"_id": self._job_id, **{name: _snapshot(row, name) for name in _CLAIM_FIELDS}},
                {"$set": update}, return_document=ReturnDocument.AFTER,
            )
            if not self._matches(claimed):
                raise ValueError

            def current_guard():
                selected=self._require_reservation()
                current = selected if self._coalesced_reads else self._jobs.find_one({"_id": self._job_id})
                if not self._matches(current):
                    return False
                saved = current.get("tv_private_dispatch")
                return (type(saved) is dict and saved.get("state") == phase
                        and saved.get("revision") == revision
                        and self._same_reservation(saved.get("reservation")))

            if self._share_native_guard:
                from workers.jio_tv_shared_private_guard import TvPrivateScopeGuard
                current_guard=TvPrivateScopeGuard(self,phase,revision)

            if current_guard() is not True:
                raise ValueError
            runtime = self._build(deepcopy(claimed), current_guard)
            if not isinstance(runtime, TvJobRuntime):
                raise ValueError
            with runtime:
                if (runtime._journal is not self._journal or runtime._qualification_id != self._qualification
                        or runtime._private_guard is not current_guard or current_guard() is not True):
                    raise ValueError
                if preparation_only:runtime.prepare_request(claimed)
                else:runtime.run(claimed)
            return "prepared"if preparation_only else"advanced"
        except TvJournalError as error:
            self._held = True
            reason = ("tv_private_input_reconciliation_required"
                      if error.code == "tv_input_already_reserved" else "tv_private_held")
            raise TvPrivateDispatchError(reason) from None
        except Exception:
            self._held = True
            raise TvPrivateDispatchError("tv_private_held") from None
        except BaseException:
            self._held = True
            raise
        finally:
            self._lock.release()
