"""One existing-job metadata handoff. No admission, input or notification API."""
from dataclasses import dataclass
from datetime import datetime, timezone

from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_request_handoff import TvHandoffError, plan_request_handoff
from workers.jio_tv_receipt_freshness import REQUEST_FRESHNESS, policy_matches


@dataclass(frozen=True)
class TvHandoffReceipt:
    state: str


class TvRequestCommitter:
    """Caller retains its qualified exclusive device lane throughout this call.

    A job CAS is not a transaction with the physical device/lease collection.
    Returned receipts never permit Generate, activation or a new prompt send.
    No runtime factory or selector imports this optional local component yet.
    """

    def __init__(self, journal, *, guard, clock):
        if not isinstance(journal, TvInputJournal) or not callable(guard) or not callable(clock):
            raise TvHandoffError("tv_handoff_config_invalid")
        self._journal, self._guard, self._clock = journal, guard, clock
        try:
            self._jobs = journal._jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
        except Exception:
            raise TvHandoffError("tv_handoff_unavailable") from None

    def _guarded(self):
        value = self._guard()
        if value is not None and value is not True:
            raise TvHandoffError("tv_handoff_unowned")

    @staticmethod
    def _applied(job, scope, evidence):
        if not isinstance(job, dict) or job.get("tv_otp_request_intent_id") != evidence._intent_id:
            return False
        expected = dict(scope._bindings)
        expected["otp_generation"] += 1
        for name in ("_id", "number_backend", "assigned_device_id", "mobile_ciphertext",
                     "cycle_number", "job_kind", "otp_generation", "otp_expiry_requeues"):
            actual = job.get(name, 0 if name == "otp_expiry_requeues" else None)
            if type(actual) is not type(expected[name]) or actual != expected[name]:
                return False
        if job.get("assigned_device_id") != evidence._device_id:
            return False
        for name, moment in (("tv_otp_requested_at", evidence.observed_at),
                             ("tv_otp_request_recorded_at", evidence.recorded_at)):
            value = job.get(name)
            if not isinstance(value, datetime):
                return False
            value = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
            if value.utcoffset() is None or value != moment:
                return False
        try:
            return policy_matches(job, evidence._freshness_policy,
                qualification_id=evidence._qualification_id, field=REQUEST_FRESHNESS)
        except Exception:
            return False

    def commit(self, scope):
        try:
            TvInputJournal._action(scope, "generate_otp")
            self._guarded()
            evidence = self._journal.otp_request_evidence(scope)
            if evidence is None:
                raise TvHandoffError("tv_handoff_unconfirmed")
            identity = dict(scope._bindings)["_id"]
            current = self._jobs.find_one({"_id": identity})
            if self._applied(current, scope, evidence):
                self._guarded()
                return TvHandoffReceipt("already_applied")
            if current is None or TvActionScope.from_job(current) != scope:
                raise TvHandoffError("tv_handoff_scope_lost")
            self._journal.require_owned(scope)
            self._guarded()
            self._journal.require_owned(scope)
            self._guarded()
            # The planner's timestamp is acquired after the last guard/DB IO,
            # not cached before a potentially slow receipt or ownership read.
            plan = plan_request_handoff(current, evidence, now=self._clock())
            try:
                applied = self._jobs.find_one_and_update(
                    plan.query, plan.update, return_document=ReturnDocument.AFTER)
            except Exception:
                # Even a timeout reported before an ACK can hide an applied
                # write. Never reissue this CAS or any provider input here.
                raise TvHandoffError("tv_handoff_write_uncertain") from None
            if applied is None:
                current = self._jobs.find_one({"_id": identity})
                if not self._applied(current, scope, evidence):
                    raise TvHandoffError("tv_handoff_scope_lost")
                state = "already_applied"
            else:
                if not self._applied(applied, scope, evidence):
                    raise TvHandoffError("tv_handoff_write_uncertain")
                state = "applied"
            self._guarded()
            return TvHandoffReceipt(state)
        except TvHandoffError:
            raise
        except TvJournalError as error:
            code = "tv_handoff_scope_lost" if error.code == "tv_input_scope_lost" else "tv_handoff_unavailable"
            raise TvHandoffError(code) from None
        except Exception:
            raise TvHandoffError("tv_handoff_unavailable") from None
