"""Scoped observation-only limit review: never a Submit/provider receipt.

The caller must retain its qualified exclusive physical lane through all IO.
Cross-collection absence checks are not a hardware/database transaction. Any
existing/appearing Submit refuses confirmation; partial input history and the
physical fence are never unlocked, ACKed, replayed or cleaned up here.
"""
from dataclasses import dataclass
from datetime import timedelta
import hashlib
import json
import re
import threading

from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern
from workers.jio_otp_outcome_policy import pre_submit_limit_policy
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor
from workers.jio_tv_otp_outcome import _policy_snapshot
from workers.jio_tv_request_handoff import _utc
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_receipt_freshness import REQUEST_FRESHNESS, policy_matches, policy_snapshot
from workers.jio_tv_verify_guard_read import TvVerifyGuardRead
from workers.jio_tv_freshness import seal_freshness, freshness_limit


class TvPreSubmitLimitError(RuntimeError):
    def __init__(self, code="tv_pre_submit_limit_held"):
        self.code=code
        super().__init__(code)


@dataclass(frozen=True)
class TvPreSubmitLimitReceipt:
    """Review metadata only; deliberately NOT TvInputReceipt/Apps evidence."""
    state: str
    reason: str = "otp_attempts_exceeded"


FIELD="tv_pre_submit_limit"
_KEYS=frozenset(("schema","kind","scope_revision","request_ref","qualification_id",
    "device_id","source_epoch_sha256","observed_at","recorded_at","max_age_seconds"))
_BLOCKED=("myjio_verified_at","tv_verified_intent_id","tv_verified_recorded_at",
    "same_mobile_reused_at","tv_activation_step_at","activation_delivery_done_at","tv_apps_checkpoint",
    "otp_verify_submit_started_at")
_STABLE=("_id","number_backend","assigned_device_id","mobile_ciphertext","cycle_number",
    "job_kind","otp_generation","otp_expiry_requeues","tv_qualification_id")


class TvPreSubmitLimit:
    def __init__(self,journal,*,guard,clock,utc_clock,source_session,source_uuid,
                 phone_session,context,qualification_id,freshness_policy=None,owned_snapshot=None):
        try:
            if (not isinstance(journal,TvInputJournal)
                    or any(not callable(port)for port in(guard,clock,utc_clock))
                    or any(type(value)is not str or not 1<=len(value)<=160 for value in(
                        source_session,source_uuid,phone_session,context,qualification_id))
                    or owned_snapshot is not None and(type(owned_snapshot)is not TvVerifyGuardRead
                        or owned_snapshot._journal is not journal)):
                raise ValueError
            self._seal=seal_freshness(freshness_policy,qualification_id=qualification_id)
            self._jobs=journal._jobs.with_options(write_concern=WriteConcern(w="majority",j=True))
        except Exception:
            raise TvPreSubmitLimitError("tv_pre_submit_limit_config_invalid")from None
        self._journal,self._guard,self._clock,self._utc=journal,guard,clock,utc_clock
        self._policy,self._snapshot=freshness_policy,owned_snapshot
        self._identity=(source_session,source_uuid,phone_session,context)
        self._qualification=qualification_id
        self._epoch=hashlib.sha256(json.dumps(self._identity,separators=(",",":")).encode()).hexdigest()
        self._lock=threading.Lock()

    def _external(self):
        freshness_limit(self._policy,self._seal,qualification_id=self._qualification)
        decision=self._guard()
        if decision is not None and decision is not True:raise TvPreSubmitLimitError()

    def _no_submit(self,scope):
        values=dict(scope._bindings)
        if self._journal.receipt(scope,"submit_otp")is not None:raise TvPreSubmitLimitError()
        # Unknown older revisions and ambiguous legacy lineage are not erased
        # by a different OTP payload/counter/current observation.
        if self._journal._intents.find_one({"job_id":values["_id"],"action":"submit_otp","$or":[
                {"state":"intent"},{"cycle_number":values["cycle_number"],
                    "otp_generation":values["otp_generation"],"scope_schema":{"$ne":2}}]}, {"_id":1})is not None:
            raise TvPreSubmitLimitError()

    def _reference(self,scope,reference):
        if type(scope)is not TvActionScope or scope.phase!="verify" or type(reference)is not TvOtpRequestRef:
            raise TvPreSubmitLimitError()
        ref=TvOtpRequestRef.from_metadata(reference.to_metadata())
        values=dict(scope._bindings)
        if (values["tv_qualification_id"]!=self._qualification
                or values["otp_generation"]!=ref.otp_generation+1
                or values["otp_expiry_requeues"]!=ref.otp_expiry_requeues):
            raise TvPreSubmitLimitError()
        return ref

    def _recorded(self,job,scope,reference):
        try:
            marker=job.get(FIELD);values=dict(scope._bindings)
            now=_utc(self._utc())
            if (type(marker)is not dict or set(marker)!=_KEYS or type(marker["schema"])is not int
                    or marker["schema"]!=1 or marker["kind"]!="observed_limit_not_submit_result"
                    or marker["scope_revision"]!=scope._revision
                    or marker["request_ref"]!=reference.to_metadata()
                    or TvOtpRequestRef.from_metadata(marker["request_ref"])!=reference
                    or marker["qualification_id"]!=self._qualification
                    or marker["device_id"]!=values["assigned_device_id"]
                    or not isinstance(marker["source_epoch_sha256"],str)
                    or re.fullmatch("[0-9a-f]{64}",marker["source_epoch_sha256"])is None
                    or type(marker["max_age_seconds"])not in(int,float)
                    or marker["max_age_seconds"]!=freshness_limit(self._policy,self._seal,
                        qualification_id=self._qualification)
                    or not 0<=(_utc(marker["recorded_at"],bson=True)-_utc(marker["observed_at"],bson=True)).total_seconds()
                        <=marker["max_age_seconds"]
                    or _utc(marker["recorded_at"],bson=True)>now):return False
            for name in _STABLE:
                actual=job.get(name,0 if name=="otp_expiry_requeues"else None)
                if type(actual)is not type(values[name])or actual!=values[name]:return False
            request=self._journal.request_evidence_for(scope,reference=reference)
            return(request is not None and request._qualification_id==self._qualification
                and request._device_id==values["assigned_device_id"]
                and request.recorded_at<=_utc(marker["observed_at"],bson=True))
        except Exception:return False

    def reconcile(self,scope):
        """Exact historical review only; never read the TV or grant new input."""
        try:
            self._external()
            job=self._jobs.find_one({"_id":dict(scope._bindings)["_id"]})
            if not job or FIELD not in job:return None
            self._no_submit(scope)
            marker=job[FIELD]
            ref=self._reference(scope,TvOtpRequestRef.from_metadata(marker["request_ref"]))
            if not self._recorded(job,scope,ref):raise TvPreSubmitLimitError()
            self._external();self._no_submit(scope)
            return TvPreSubmitLimitReceipt("already_reviewed")
        except TvPreSubmitLimitError:raise
        except Exception:raise TvPreSubmitLimitError()from None

    def _active(self,scope,reference,observed):
        self._external()
        if self._snapshot is not None:
            current,lease,request=self._snapshot.read(scope,request_ref=reference)
        else:
            self._journal.require_otp_challenge(scope,request_ref=reference)
            request=self._journal.request_evidence_for(scope,reference=reference)
            values=dict(scope._bindings)
            lease=self._journal._leases.find_one({"_id":values["assigned_device_id"],
                "owner":values["lease_owner"],"fencing_token":values["device_fencing_token"]})
            current=self._jobs.find_one({"_id":values["_id"]})
        self._external();now=_utc(self._utc());values=dict(scope._bindings)
        if (request is None or current is None or lease is None
                or TvActionScope.from_job(current)!=scope or current.get("otp_request_confirmed")is not True
                or "customer_cancelled_at"in current or current.get("customer_cancel_refund_pending")is True
                or any(current.get(name)is not None for name in _BLOCKED)
                or current.get("otp_idle_cleanup_pending")is True or FIELD in current
                or type(lease.get("_id"))is not str or lease["_id"]!=values["assigned_device_id"]
                or type(lease.get("owner"))is not str or lease["owner"]!=values["lease_owner"]
                or type(lease.get("fencing_token"))is not int or lease["fencing_token"]!=values["device_fencing_token"]
                or _utc(lease.get("lease_until"),bson=True)<=now
                or _utc(current.get("lease_until"),bson=True)<=now
                or request._device_id!=values["assigned_device_id"]
                or request._qualification_id!=self._qualification
                or current.get("tv_otp_request_intent_id")!=request._intent_id
                or current.get("tv_otp_request_qualification_id")!=self._qualification
                or _utc(current.get("tv_otp_requested_at"),bson=True)!=request.observed_at
                or _utc(current.get("tv_otp_request_recorded_at"),bson=True)!=request.recorded_at
                or not policy_matches(current,request._freshness_policy,
                    qualification_id=self._qualification,field=REQUEST_FRESHNESS)
                or("tv_otp_request_ref"in current and
                    TvOtpRequestRef.from_metadata(current["tv_otp_request_ref"])!=reference)
                or not request.recorded_at<=_utc(current.get("otp_received_at"),bson=True)<=observed<=now
                or _utc(current["otp_received_at"],bson=True)>
                    _utc(current.get("customer_action_deadline_at"),bson=True)):
            raise TvPreSubmitLimitError()
        attempts=current.get("attempts",{})
        if (type(attempts)is not dict or any(type(name)is not str or not name or "."in name
                or name.startswith("$")or type(value)is not int or value<0 for name,value in attempts.items())):
            raise TvPreSubmitLimitError()
        self._no_submit(scope)
        return current, (_utc(current["lease_until"],bson=True),_utc(lease["lease_until"],bson=True))

    def commit(self,scope,*,reference,scene,after):
        if not self._lock.acquire(blocking=False):raise TvPreSubmitLimitError()
        try:
            reference=self._reference(scope,reference)
            existing=self.reconcile(scope)
            if existing is not None:return existing
            ss,uuid,phone,context=self._identity
            cursor=TvSceneCursor(observe=lambda **kwargs:scene,guard=self._external,
                source_session=ss,source_uuid=uuid,phone_session=phone,context=context,
                clock=self._clock,allow_phone_keyboard=True,freshness_policy=self._policy)
            value=cursor._read(after)
            if (value.native!=TvLocation()or value.editor.page!="otp"
                    or value.editor.outcome!="otp_attempts_exceeded"
                    or value.editor.focus not in {"input","submit","resend",*(f"keypad:{n}"for n in range(11))}
                    or type(value.editor.tv_keyboard)is not bool):raise TvPreSubmitLimitError()
            now=cursor._now();utc=_utc(self._utc())
            observed=utc-timedelta(seconds=now-value.observed_at)
            current,lease_ends=self._active(scope,reference,observed)
            policy=pre_submit_limit_policy(current,now=_utc(self._utc()))
            names={name for name,_ in scope._bindings}|set(policy.unset)|set(_BLOCKED)|{
                FIELD,"customer_cancelled_at","customer_cancel_refund_pending","otp_idle_cleanup_pending",
                "lease_until","otp_request_confirmed","tv_otp_request_intent_id",
                "tv_otp_request_qualification_id","tv_otp_requested_at","tv_otp_request_recorded_at",
                "tv_otp_request_ref","otp_received_at","customer_action_deadline_at","job_expires_at",
                "attempts","failure_code","failure_message","updated_at","tv_otp_outcome"}
            query={name:_policy_snapshot(current,name)for name in names}
            query.update(policy_snapshot(current,qualification_id=self._qualification))
            for name in current.get("attempts",{}):
                query["attempts."+name]=_policy_snapshot(current["attempts"],name)
            if type(current.get("tv_otp_request_ref"))is dict:
                for name in current["tv_otp_request_ref"]:
                    query["tv_otp_request_ref."+name]=_policy_snapshot(current["tv_otp_request_ref"],name)
            marker={"schema":1,"kind":"observed_limit_not_submit_result","scope_revision":scope._revision,
                "request_ref":reference.to_metadata(),"qualification_id":self._qualification,
                "device_id":dict(scope._bindings)["assigned_device_id"],"source_epoch_sha256":self._epoch,
                "observed_at":observed,"max_age_seconds":freshness_limit(self._policy,self._seal,
                    qualification_id=self._qualification)}
            self._external();self._no_submit(scope);cursor._recent(value)
            marker["recorded_at"]=_utc(self._utc())
            if not 0<=(marker["recorded_at"]-observed).total_seconds()<=marker["max_age_seconds"]:
                raise TvPreSubmitLimitError()
            # Query construction, external authorization and absence checks can
            # age a lease too. Validate BOTH original deadlines at the final
            # boundary, not only at the earlier eligibility read.
            if any(expiry<=marker["recorded_at"]for expiry in lease_ends):
                raise TvPreSubmitLimitError()
            query["lease_until"]["$gt"]=marker["recorded_at"]
            update={"$set":{**policy.fields,FIELD:marker},"$unset":policy.unset,
                "$push":{"audit":{"state":"manual_review","note":policy.note,"at":marker["recorded_at"]}}}
            try:saved=self._jobs.find_one_and_update(query,update,return_document=ReturnDocument.AFTER)
            except Exception:raise TvPreSubmitLimitError("tv_pre_submit_limit_write_uncertain")from None
            if saved is None:
                # Definite CAS miss: no automatic retry/repair or new read.
                raise TvPreSubmitLimitError()
            self._external();self._no_submit(scope)
            if not self._recorded(saved,scope,reference):
                raise TvPreSubmitLimitError("tv_pre_submit_limit_write_uncertain")
            return TvPreSubmitLimitReceipt("review_recorded")
        except TvPreSubmitLimitError:raise
        except Exception:raise TvPreSubmitLimitError()from None
        finally:self._lock.release()
