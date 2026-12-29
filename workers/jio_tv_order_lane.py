"""Single-device production queue bridge for the explicitly admitted TV runtime.

No private-test collections, customer-number defaults, implicit admission or
legacy fallback. Number controllers and the existing app/delivery controller
continue to own their transitions; this module only claims an exact job.
"""
from copy import deepcopy
from datetime import datetime, timedelta, timezone

from pymongo import ReturnDocument

from utils.jio_number_mode import MODE_DOCUMENT_ID, in_flight_number_filter
from utils.jio_owner_login import SOURCE, reserves_device
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_native_runtime import TvNativeJobFactory
from utils.jio_customer_controls import IRREVERSIBLE_FIELDS
from workers.jio_obs_order_reset import FIELD as OBS_FIELD, PURPOSE as OBS_PURPOSE


class TvOrderLaneError(RuntimeError):
    def __init__(self, code="tv_mode_unqualified"):
        self.code = code
        super().__init__(code)


_ACTIONABLE = ("ready_request_otp", "ready_verify_otp", "ready_stb")


def _snapshot(row, key):
    if key not in row:
        return {"$exists": False}
    value = row[key]
    kinds = {str: "string", int: "int", bool: "bool", datetime: "date"}
    result = {"$eq": deepcopy(value), "$not": {"$type": "array"}}
    if type(value) in kinds:
        result["$type"] = kinds[type(value)]
    return result


class TvOrderLane:
    """Trusted composition, not an order field or environment-mode switch."""
    def __init__(self, *, factory, journal, authority, mode_probe, clock=lambda: datetime.now(timezone.utc)):
        if (type(factory) is not TvNativeJobFactory or type(journal) is not TvInputJournal
                or not callable(authority) or not callable(clock) or not callable(mode_probe)
                or journal._jobs.name != "jio_automation_jobs"
                or journal._leases.name != "jio_device_leases"
                or journal._intents.name != "jio_tv_production_intents"
                or journal._jobs.database != journal._leases.database
                or journal._intents.database != journal._leases.database):
            raise TvOrderLaneError()
        self.factory, self.journal = factory, journal
        self.binding = factory._binding
        self._authority, self._clock = authority, clock
        self._mode_probe = mode_probe

    def require_mode_ready(self, worker):
        self.require_available(worker)
        try:
            if (worker.device.boot_id() != self.binding.boot_id
                    or self._mode_probe(worker, self.binding) is not True):
                raise ValueError
        except Exception:
            raise TvOrderLaneError("tv_screen_unqualified") from None
        self.require_available(worker)
        worker._require_device_input_owned()
        return True

    def prepare_order(self, worker, job):
        self.require_available(worker)
        if job.get("state") != "ready_request_otp":
            return
        query = worker._owned_job_query(job, "ready_request_otp")
        query.update(number_backend="tv", tv_qualification_id=self.binding.qualification_id,
                     mobile_ciphertext=job["mobile_ciphertext"], otp_generation=job["otp_generation"])
        def guard():
            self.require_available(worker)
            worker._require_device_input_owned(job)
            if worker.jobs.find_one(query, {"_id": 1}) is None:
                raise TvOrderLaneError("tv_mode_changed")
            return True
        worker._start_obs_order_preparation(job, query, guard)
        worker._wait_obs_order_preparation(job)
        guard()

    def record_failure(self, worker, job, *, phase='native_runtime',diagnostic=None):
        # A fresh runtime is never an automatic replay of partially dispatched
        # native work, even when a preceding input already has an ACK.
        query = worker._owned_job_query(job, job["state"])
        query.update(number_backend="tv", tv_qualification_id=self.binding.qualification_id)
        state=job['state']
        current=worker.jobs.find_one({'_id':job['_id']})
        if current is not None and current.get('state')!=state:
            # The same retained request/verify run can promote to ready_stb
            # before its common activation fails. Do not let that legitimate
            # phase change hide the HOLD; never match a foreign/terminal job.
            try:
                from workers.jio_tv_activation_binding import read_apps_activation, _same
                from workers.jio_tv_input_journal import TvActionScope
                if(state not in {'ready_request_otp','ready_verify_otp'}or current.get('state')!='ready_stb'
                        or 'customer_cancelled_at'in current or current.get('customer_cancel_refund_pending')is True
                        or current.get('tv_activation_step_at')is not None):return
                evidence=read_apps_activation(self.journal,current)
                original=TvActionScope.from_job(job)
                if(evidence._metadata['activation_binding']['verify_revision']!=original._revision
                        or any(not _same(current.get(name),job.get(name))for name in (
                            'number_backend','assigned_device_id','tv_qualification_id','lease_owner',
                            'device_fencing_token','mobile_ciphertext','otp_generation','cycle_number',
                            'job_kind','target_app','clear_app_data','open_app'))):return
                state='ready_stb'
                query=worker._owned_job_query(job,state)
                query.update({name:_snapshot(current,name)for name in (
                    'number_backend','assigned_device_id','tv_qualification_id','mobile_ciphertext',
                    'otp_generation','otp_expiry_requeues','tv_apps_checkpoint','myjio_verified_at',
                    'tv_verified_intent_id','tv_verified_recorded_at','target_app','clear_app_data','open_app',
                    'customer_cancelled_at','customer_cancel_refund_pending','tv_activation_step_at')})
            except Exception:
                return  # A failed factual read cannot relabel a different phase.
        if phase not in {'job_validation','obs_preparation','native_factory','native_runtime'}:
            phase='native_runtime'
        from workers.jio_tv_verify import TvVerifyFailure,verify_failure
        details={}
        if type(diagnostic)is TvVerifyFailure:
            # Revalidate the fixed-label schema; arbitrary callers cannot
            # persist exception text, digits, OCR or secrets as diagnostics.
            probe=RuntimeError();probe.tv_verify_diagnostic=diagnostic
            if verify_failure(probe)==diagnostic:
                details['tv_failure_diagnostic']={'phase':diagnostic.phase,'reason':diagnostic.reason}
        worker.jobs.update_one(query, {"$set": {"tv_runtime_blocked": True, "tv_failure_phase":phase,
            "failure_code": "tv_runtime_held", "updated_at": self._clock(),**details}, "$push": {"audit": {
                "state": state, "at": self._clock(),
                "note": "TV operation held for factual review; no automatic input replay."}}})

    def retire_cancelled_preinput_hold(self, worker, job):
        """No-input terminal reconciliation, never a retry or a history reset.

        A completed OBS failure before native factory construction cannot have
        dispatched TV input. Require both that phase proof AND an empty durable
        input journal; generic/unknown native holds remain blocked for review.
        """
        if (job.get('state')!='cancelled' or job.get('pre_otp_cancel_confirmed')is not True
                or job.get('tv_runtime_blocked')is not True
                or job.get('tv_failure_phase')!='obs_preparation'
                or job.get('number_backend')!='tv'
                or job.get('assigned_device_id')!=self.binding.device_id
                or job.get('tv_qualification_id')!=self.binding.qualification_id
                or job.get('otp_request_confirmed')not in(None,False)
                or job.get('otp_ciphertext')not in(None,'')
                or job.get('otp_submit_started_at')is not None
                or any(job.get(name)is not None for name in IRREVERSIBLE_FIELDS)):
            return False
        record=job.get(OBS_FIELD)
        attempts=job.get('attempts',{})
        if (type(record)is not dict or record.get('purpose')!=OBS_PURPOSE
                or record.get('state')!='held' or type(record.get('nonce'))is not str
                or len(record['nonce'])!=32 or any(c not in '0123456789abcdef'for c in record['nonce'])
                or not isinstance(record.get('finished_at'),datetime)
                or type(attempts)is not dict
                or any(type(value)is not int or value!=0 for value in attempts.values())):
            return False
        self.require_available(worker)
        worker._require_device_input_owned()
        if self.journal._intents.find_one({'job_id':job['_id']},{'_id':1})is not None:
            return False
        query={name:_snapshot(job,name)for name in (
            '_id','state','number_backend','assigned_device_id','tv_qualification_id',
            'tv_runtime_blocked','tv_failure_phase','pre_otp_cancel_confirmed','attempts',OBS_FIELD)}
        query.update({name:None for name in IRREVERSIBLE_FIELDS})
        query.update(otp_request_confirmed={'$in':[None,False]},otp_ciphertext={'$in':[None,'']},
                     otp_submit_started_at=None,lease_until=None)
        result=worker.jobs.update_one(query,{'$set':{
            'tv_runtime_blocked':False,'otp_idle_cleanup_pending':False,
            'tv_preinput_hold_retired_at':self._clock(),'updated_at':self._clock(),
        },'$push':{'audit':{'state':'cancelled','at':self._clock(),
            'note':'Cancelled OBS-only preparation failed before native input; no replay, journal/history retained.'}}})
        return result.acknowledged is True and result.matched_count==1

    def require_available(self, worker):
        if (worker.config.dry_run is not False
                or worker.jobs is not self.journal._jobs
                or worker.device_leases is not self.journal._leases
                or worker._tv_journal is not self.journal
                or worker._tv_runtime_factory is not self.factory
                or worker.config.device_id != self.binding.device_id
                or self.factory._held or self._authority(self.binding) is not True):
            raise TvOrderLaneError()
        worker._require_focus_drain_clear(persisted=True)
        worker._require_native_tv_drain_clear()
        if worker._tv_lane_pending():
            raise TvOrderLaneError("tv_history_held")
        return True

    def _mode(self, worker):
        row = worker.mode_control.find_one({"_id": MODE_DOCUMENT_ID})
        if type(row) is not dict or row.get("applied_backend") != "tv":
            raise TvOrderLaneError("tv_mode_changed")
        return row

    def claim(self, worker):
        """Oldest *session*, not oldest currently actionable button.

        Waiting for this buyer's OTP/resend owns the only Fiber connection.
        A pending Normal/API switch may finish this exact TV session, but may
        not start an unbound order on the previous mode. All snapshots are
        checked again after the device lease and immediately before claim.
        """
        self.require_available(worker)
        mode = self._mode(worker)
        token = worker.acquire_device_lease()
        if token is None:
            return None
        claimed = None
        cleanup_owned = False
        try:
            self.require_available(worker)
            now = self._clock()
            recovery = worker.owner_logins.find_one({"_id": "default", "source": SOURCE,
                                                     "device_id": worker.config.device_id})
            if reserves_device(recovery, now=now) or (recovery and recovery.get("command_state") == "queued"):
                return None
            # Cleanup/history cannot be ignored merely because its order was
            # cancelled or refunded. Never clear that flag from queue code.
            cleanup = worker.jobs.find_one({"$or": [
                    {"otp_idle_cleanup_pending": True},
                    {"state": "cancelled", "otp_request_confirmed": True,
                     "otp_idle_cleanup_pending": {"$exists": False}},
                    {"tv_runtime_blocked": True},
            ]})
            if cleanup is not None and self.retire_cancelled_preinput_hold(worker,cleanup):
                # One terminal record only per loop; the next claim starts
                # from fresh source/queue guards, not this cancelled order.
                return None
            if cleanup is not None:
                if (cleanup.get('state') == 'awaiting_customer_resend'
                        and cleanup.get('number_backend') == 'tv'
                        and cleanup.get('assigned_device_id') == self.binding.device_id):
                    # Provider-expired OTP is still a LIVE buyer session.
                    # Keep its challenge page for the explicit Resend button.
                    # The hosted 15-minute expiry moves it to manual_review;
                    # only then can native idle cleanup discard that page.
                    worker._unavailable_number_lane = True
                    return None
                if (cleanup.get('state') in {'awaiting_customer_resend','manual_review','cancelled'}
                        and type(cleanup.get('number_backend')) is str and cleanup['number_backend']=='tv'
                        and cleanup.get('assigned_device_id')==self.binding.device_id
                        and cleanup.get('tv_qualification_id')==self.binding.qualification_id
                        and cleanup.get('tv_runtime_blocked') is not True):
                    # Return the OWNED idle fence to run_once's existing native
                    # cleanup branch. Releasing it here made cleanup unreachable.
                    worker._unavailable_number_lane = True
                    cleanup_owned = True
                    return None
                raise TvOrderLaneError("otp_cleanup_pending")
            session = worker.jobs.find_one(in_flight_number_filter(), sort=[("created_at", 1), ("_id", 1)])
            if session is None:
                if mode.get("desired_backend") != "tv":
                    return None
                session = worker.jobs.find_one({"state": "ready_request_otp",
                    "number_backend": {"$exists": False}}, sort=[("created_at", 1), ("_id", 1)])
            if session is None:
                return None
            bound = "number_backend" in session
            if (session.get("state") not in _ACTIONABLE
                    or bound and (session.get("number_backend") != "tv"
                        or session.get("assigned_device_id") != self.binding.device_id
                        or session.get("tv_qualification_id") != self.binding.qualification_id)
                    or session.get("recovery_state") is not None
                    or "customer_cancelled_at" in session
                    or session.get("customer_cancel_refund_pending") is True):
                return None
            # A post-verify orphan cannot be fed back into a new native source
            # epoch. Existing factual recovery owns that case, never Open replay.
            if session["state"] == "ready_stb":
                if worker._recover_tv_activation(session):
                    return None
                raise TvOrderLaneError("tv_activation_recovery_held")
            query = {key: _snapshot(session, key) for key in (
                "_id", "state", "number_backend", "assigned_device_id", "tv_qualification_id",
                "mobile_ciphertext", "otp_ciphertext", "otp_generation", "otp_expiry_requeues",
                "cycle_number", "job_kind", "recovery_state", "customer_action_deadline_at",
            )}
            query.update(customer_cancelled_at={"$exists": False},
                         customer_cancel_refund_pending={"$ne": True}, tv_runtime_blocked={"$ne": True})
            query["$and"] = [{"$or": [{name: {"$exists": False}}, {name: None}, {name: {"$lte": now}}]}
                             for name in ("lease_until", "next_attempt_at")]
            # Slow storage/authority validation must not use a stale mode read.
            self.require_available(worker)
            current_mode = self._mode(worker)
            if (current_mode.get("revision") != mode.get("revision")
                    or not bound and current_mode.get("desired_backend") != "tv"):
                return None
            worker._require_device_input_owned()
            if worker._device_fencing_token != token:
                raise TvOrderLaneError("lease_lost")
            fields = {"lease_owner": worker.config.worker_id,
                      "lease_until": self._clock() + timedelta(seconds=worker.config.lease_seconds),
                      "assigned_device_id": self.binding.device_id, "device_fencing_token": token,
                      "number_backend": "tv", "tv_qualification_id": self.binding.qualification_id,
                      "updated_at": self._clock()}
            claimed = worker.jobs.find_one_and_update(query, {"$set": fields},
                                                      return_document=ReturnDocument.AFTER)
            return claimed
        finally:
            if claimed is None and not cleanup_owned:
                worker.release_device_lease()


def attached_lane(worker):
    lane = getattr(worker, "_tv_order_lane", None)
    if type(lane) is not TvOrderLane:
        raise TvOrderLaneError()
    lane.require_available(worker)
    return lane
