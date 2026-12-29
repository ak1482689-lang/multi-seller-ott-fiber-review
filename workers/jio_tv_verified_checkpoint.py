"""One existing-job verified-number annotation, NOT an Apps-ready transition."""
from dataclasses import dataclass

from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_request_handoff import _snapshot, _utc


class TvVerifiedCheckpointError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvVerifiedCheckpointReceipt:
    state: str


_MARKERS = ("myjio_verified_at", "tv_verified_intent_id", "tv_verified_recorded_at")
_CLOSURE = ("customer_actions_closed_at", "customer_actions_closed_reason")


class TvVerifiedNumberCheckpoint:
    """Caller retains its qualified exclusive device lane throughout the call.

    A job CAS is not atomic with a physical device/lease collection. Factual
    recovery never permits a replay or activation. The original verify scope
    (including OTP/lease) is deliberately retained for the separate AppsReturn.
    No production factory imports or enables this optional local component.
    """

    def __init__(self, journal, *, guard, clock):
        if not isinstance(journal, TvInputJournal) or not callable(guard) or not callable(clock):
            raise TvVerifiedCheckpointError("tv_verified_config_invalid")
        self._journal, self._guard, self._clock = journal, guard, clock
        try:
            self._jobs = journal._jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
        except Exception:
            raise TvVerifiedCheckpointError("tv_verified_unavailable") from None

    def _guarded(self):
        value = self._guard()
        if value is not None and value is not True:
            raise TvVerifiedCheckpointError("tv_verified_unowned")

    @staticmethod
    def _recorded(job, scope, evidence):
        if not isinstance(job, dict) or job.get("tv_verified_intent_id") != evidence._intent_id:
            return False
        expected = dict(scope._bindings)
        for name in ("_id", "number_backend", "assigned_device_id", "mobile_ciphertext",
                     "cycle_number", "job_kind", "otp_generation", "otp_expiry_requeues"):
            actual = job.get(name, 0 if name == "otp_expiry_requeues" else None)
            if type(actual) is not type(expected[name]) or actual != expected[name]:
                return False
        if job.get("assigned_device_id") != evidence._device_id:
            return False
        # Later completed phases may have removed the OTP. A different extant
        # revision is never accepted as this historical verification.
        if "otp_ciphertext" in job and job["otp_ciphertext"] != expected["otp_ciphertext"]:
            return False
        try:
            return (_utc(job.get("myjio_verified_at"), bson=True) == evidence.observed_at
                and _utc(job.get("tv_verified_recorded_at"), bson=True) == evidence.recorded_at)
        except Exception:
            return False

    @staticmethod
    def _plan(job, scope, evidence, now):
        now = _utc(now)
        if (job.get("otp_request_confirmed") is not True
                or evidence._device_id != job["assigned_device_id"]
                or _utc(job.get("lease_until"), bson=True) <= now
                or evidence.recorded_at > now
                or any(job.get(name) is not None for name in _MARKERS)):
            raise TvVerifiedCheckpointError("tv_verified_scope_lost")
        attempts = job.get("attempts", {})
        if (not isinstance(attempts, dict)
                or any(not isinstance(name, str) or "." in name or name.startswith("$")
                       or type(value) is not int or value < 0 for name, value in attempts.items())):
            raise TvVerifiedCheckpointError("tv_verified_scope_lost")
        closed = job.get("customer_actions_closed_at")
        if closed is not None:
            _utc(closed, bson=True)
        names = {name for name, _ in scope._bindings} | {
            "lease_until", "otp_request_confirmed", "attempts", *_MARKERS, *_CLOSURE,
        }
        query = {name: _snapshot(job, name) for name in names}
        query["otp_request_confirmed"] = {"$exists": True, "$eq": True,
            "$type": "bool", "$not": {"$type": "array"}}
        # Whole-document numeric equality is not a nested scalar type fence.
        query.update({"attempts." + name: _snapshot(attempts, name) for name in attempts})
        query["lease_until"]["$gt"] = now
        query.update(customer_cancelled_at={"$exists": False}, customer_cancel_refund_pending={"$ne": True})
        fields = {"myjio_verified_at": evidence.observed_at,
            "tv_verified_intent_id": evidence._intent_id,
            "tv_verified_recorded_at": evidence.recorded_at, "updated_at": now}
        if closed is None:
            fields.update(customer_actions_closed_at=evidence.observed_at,
                customer_actions_closed_reason="verified_number")
        update = {"$set": fields, "$push": {"audit": {
            "state": "ready_verify_otp", "note": "TV MyJio target number verified; Apps return pending.",
            "at": now}}}
        return query, update

    def record(self, scope):
        try:
            TvInputJournal._action(scope, "submit_otp")
            self._guarded()
            evidence = self._journal.verified_number_evidence(scope)
            if evidence is None:
                raise TvVerifiedCheckpointError("tv_verified_unconfirmed")
            identity = dict(scope._bindings)["_id"]
            current = self._jobs.find_one({"_id": identity})
            if self._recorded(current, scope, evidence):
                self._guarded()
                return TvVerifiedCheckpointReceipt("already_recorded")
            if current is None or TvActionScope.from_job(current) != scope:
                raise TvVerifiedCheckpointError("tv_verified_scope_lost")
            self._journal.require_owned(scope, confirmed_otp=True)
            self._guarded()
            self._journal.require_owned(scope, confirmed_otp=True)
            self._guarded()
            query, update = self._plan(current, scope, evidence, self._clock())
            try:
                saved = self._jobs.find_one_and_update(query, update, return_document=ReturnDocument.AFTER)
            except Exception:
                # A lost ACK can conceal an applied write. Never retry here.
                raise TvVerifiedCheckpointError("tv_verified_write_uncertain") from None
            if saved is None:
                saved = self._jobs.find_one({"_id": identity})
                if not self._recorded(saved, scope, evidence):
                    raise TvVerifiedCheckpointError("tv_verified_scope_lost")
                state = "already_recorded"
            else:
                if not self._recorded(saved, scope, evidence):
                    raise TvVerifiedCheckpointError("tv_verified_write_uncertain")
                state = "recorded"
            self._guarded()
            return TvVerifiedCheckpointReceipt(state)
        except TvVerifiedCheckpointError:
            raise
        except TvJournalError as error:
            code = "tv_verified_scope_lost" if error.code == "tv_input_scope_lost" else "tv_verified_unavailable"
            raise TvVerifiedCheckpointError(code) from None
        except Exception:
            raise TvVerifiedCheckpointError("tv_verified_unavailable") from None
