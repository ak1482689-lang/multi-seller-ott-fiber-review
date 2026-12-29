"""Fresh paired Apps/Aha -> job-local ready_stb fact, not activation authority."""
from dataclasses import dataclass
import math
import threading

from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from workers.jio_tv_activation_binding import build_apps_activation_binding, read_apps_activation
from workers.jio_tv_input_journal import TvActionScope, TvInputJournal, TvJournalError
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor, TvNumberNavigationError
from workers.jio_tv_observer import TvReadout
from workers.jio_tv_request_handoff import _CORRECTION_FIELDS, _snapshot, _utc
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_receipt_freshness import policy_snapshot
from workers.jio_tv_verified_checkpoint import TvVerifiedNumberCheckpoint


class TvAppsCheckpointError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvAppsCheckpointReceipt:
    state: str


class TvAppsCheckpoint:
    """Qualified caller retains its exclusive lane; no live factory/input port.

    qualification_id must already be bound by trusted admission, not invented
    here. It identifies qualification, does not prove it occurred. A persisted
    fact never supplies fresh source/app evidence for a later activation.
    """

    def __init__(self, journal, *, observe, guard, source_session, source_uuid,
                 phone_session, context, qualification_id, clock, utc_clock, before_promote=None,freshness_policy=None):
        if (not isinstance(journal, TvInputJournal) or not callable(guard)
                or not callable(utc_clock) or not isinstance(qualification_id, str)
                or not 1 <= len(qualification_id) <= 160
                or before_promote is not None and not callable(before_promote)):
            raise TvAppsCheckpointError("tv_apps_checkpoint_config_invalid")
        self._journal, self._guard, self._clock, self._utc_clock = journal, guard, clock, utc_clock
        from workers.jio_tv_freshness import qualified_freshness
        qualified_freshness(freshness_policy,qualification_id)
        self._before_promote = before_promote
        self._identity = dict(qualification_id=qualification_id, source_session=source_session,
            source_uuid=source_uuid, phone_session=phone_session, context=context)
        self._scope, self._lock = None, threading.Lock()
        try:
            self._jobs = journal._jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
            self._cursor = TvSceneCursor(observe=observe, guard=self._owned,
                source_session=source_session, source_uuid=source_uuid,
                phone_session=phone_session, context=context, clock=clock,freshness_policy=freshness_policy)
        except Exception:
            raise TvAppsCheckpointError("tv_apps_checkpoint_config_invalid") from None

    def _guarded(self):
        value = self._guard()
        if value is not None and value is not True:
            raise TvAppsCheckpointError("tv_apps_checkpoint_unowned")

    def _owned(self):
        self._journal.require_owned(self._scope, confirmed_otp=True)
        self._guarded()
        self._journal.require_owned(self._scope, confirmed_otp=True)

    def _promotion_guard(self):
        # Separate from the factual guard: already-applied/terminal facts must
        # not need fresh challenge authority or an old job lease.
        if self._before_promote is not None:
            value = self._before_promote()
            if value is not None and value is not True:
                raise TvAppsCheckpointError("tv_apps_checkpoint_unowned")

    def _fact(self, evidence, now, job, scope):
        fact = {"schema": 1, "state": "applications_list_top", **self._identity,
            "verified_intent_id": evidence._verified._intent_id,
            "return_intent_id": evidence._intent_id,
            "return_acknowledged_at": evidence.acknowledged_at, "recorded_at": now}
        reference = None
        if any(key in job for key in ("target_app", "clear_app_data", "open_app")):
            # Initial Generate may not persist a root request_ref. Resolve the
            # ORIGINAL accepted Submit parent while this real verify scope is
            # still retained; never infer it from a later mutable ready_stb job.
            snapshot = self._journal._provider_snapshot(scope, "submit_otp")
            reference = None if snapshot is None else snapshot[1]
        binding = build_apps_activation_binding(job, scope, request_ref=reference)
        if binding is not None:
            fact.update(schema=2, activation_binding=binding)
        return fact

    def _recorded(self, job, scope, evidence):
        if (not TvVerifiedNumberCheckpoint._recorded(job, scope, evidence._verified)
                or job.get("tv_qualification_id") != self._identity["qualification_id"]):
            return False
        fact = job.get("tv_apps_checkpoint")
        if not isinstance(fact, dict):
            return False
        try:
            recorded = _utc(fact.get("recorded_at"), bson=True)
            if not evidence.acknowledged_at <= recorded <= _utc(self._utc_clock()):
                return False
            expected = self._fact(evidence, recorded, job, scope)
            if fact.keys() != expected.keys():
                return False
            if fact["schema"] == 2:
                read_apps_activation(self._journal, job)
            return all(type(fact[name]) is type(want) and fact[name] == want
                if name not in {"recorded_at", "return_acknowledged_at"}
                else _utc(fact[name], bson=True) == want for name, want in expected.items())
        except Exception:
            return False

    def _plan(self, job, scope, evidence, now):
        if (job.get("otp_request_confirmed") is not True
                or job.get("tv_qualification_id") != self._identity["qualification_id"]
                or job.get("tv_apps_checkpoint") is not None
                or _utc(job.get("lease_until"), bson=True) <= now
                or evidence.acknowledged_at > now):
            raise TvAppsCheckpointError("tv_apps_checkpoint_scope_lost")
        attempts = job.get("attempts", {})
        if (not isinstance(attempts, dict)
                or any(not isinstance(name, str) or "." in name or name.startswith("$")
                       or type(value) is not int or value < 0 for name, value in attempts.items())):
            raise TvAppsCheckpointError("tv_apps_checkpoint_scope_lost")
        names = {name for name, _ in scope._bindings} | {
            "lease_until", "otp_request_confirmed", "attempts", "tv_qualification_id",
            "myjio_verified_at", "tv_verified_intent_id", "tv_verified_recorded_at", "tv_apps_checkpoint",
            "customer_actions_closed_at", "customer_actions_closed_reason",
            "tv_otp_request_intent_id", "tv_otp_requested_at", "tv_otp_request_recorded_at",
            "tv_otp_request_qualification_id", "tv_otp_request_ref", "otp_received_at", "customer_action_deadline_at",
            "target_app", "clear_app_data", "open_app",
        }
        query = {name: _snapshot(job, name) for name in names}
        query.update(policy_snapshot(job, qualification_id=self._identity["qualification_id"]))
        if "tv_otp_request_ref" in job:
            reference = TvOtpRequestRef.from_metadata(job["tv_otp_request_ref"])
            values = dict(scope._bindings)
            if (reference.intent_id != job.get("tv_otp_request_intent_id")
                    or reference.otp_generation + 1 != values["otp_generation"]
                    or reference.otp_expiry_requeues != values["otp_expiry_requeues"]):
                raise TvAppsCheckpointError("tv_apps_checkpoint_scope_lost")
            values.update(state="ready_request_otp", otp_generation=reference.otp_generation)
            values.pop("otp_ciphertext", None)
            if TvInputJournal._action(TvActionScope.from_job(values), reference.action) != reference.intent_id:
                raise TvAppsCheckpointError("tv_apps_checkpoint_scope_lost")
            query.update({"tv_otp_request_ref." + name: _snapshot(job["tv_otp_request_ref"], name)
                for name in reference.to_metadata()})
        query["otp_request_confirmed"] = {"$exists": True, "$eq": True,
            "$type": "bool", "$not": {"$type": "array"}}
        query.update({"attempts." + name: _snapshot(attempts, name) for name in set(attempts) | {"verify_otp"}})
        query["lease_until"]["$gt"] = now
        query.update(customer_cancelled_at={"$exists": False}, customer_cancel_refund_pending={"$ne": True})
        fact = self._fact(evidence, now, job, scope)
        if fact["schema"] == 2:
            read_apps_activation(self._journal, {**job, "tv_apps_checkpoint": fact})
        update = {"$set": {"state": "ready_stb", "tv_apps_checkpoint": fact,
            "attempts.verify_otp": attempts.get("verify_otp", 0) + 1, "updated_at": now},
            "$unset": dict.fromkeys(("otp_ciphertext", "otp_verify_submit_started_at",
                "otp_verify_input_completed_at", *_CORRECTION_FIELDS), ""),
            "$push": {"audit": {"state": "ready_stb",
                "note": "TV MyJio verified; fresh Apps/Aha checkpoint recorded.", "at": now}}}
        return query, update

    def commit(self, scope, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvAppsCheckpointError("tv_apps_checkpoint_busy")
        self._scope = scope
        try:
            TvInputJournal._action(scope, "return_apps")
            self._guarded()
            evidence = self._journal.apps_return_evidence(scope)
            if evidence is None:
                raise TvAppsCheckpointError("tv_apps_checkpoint_unconfirmed")
            identity = dict(scope._bindings)["_id"]
            current = self._jobs.find_one({"_id": identity})
            if self._recorded(current, scope, evidence):
                self._guarded()
                return TvAppsCheckpointReceipt("already_applied")
            if (current is None or TvActionScope.from_job(current) != scope
                    or current.get("otp_request_confirmed") is not True
                    or current.get("tv_qualification_id") != self._identity["qualification_id"]
                    or current.get("tv_apps_checkpoint") is not None
                    or not TvVerifiedNumberCheckpoint._recorded(current, scope, evidence._verified)):
                raise TvAppsCheckpointError("tv_apps_checkpoint_scope_lost")
            now = self._clock()
            if (type(after) not in {int, float} or not math.isfinite(after)
                    or type(now) not in {int, float} or not math.isfinite(now) or after > now):
                raise TvAppsCheckpointError("tv_apps_checkpoint_scene_unconfirmed")
            self._promotion_guard()
            self._owned()
            scene = self._cursor._read(after)
            if (scene.native != TvLocation(page="applications_list", focus="aha", aha_ready=True)
                    or scene.editor != TvReadout(tv_keyboard=False)):
                raise TvAppsCheckpointError("tv_apps_checkpoint_scene_unconfirmed")
            self._owned()
            self._guarded()
            self._promotion_guard()
            self._cursor._recent(scene)
            query, update = self._plan(current, scope, evidence, _utc(self._utc_clock()))
            # New factual journal IO in the plan cannot refresh/age the picture
            # and then authorize promotion. Retain the original scene watermark.
            self._cursor._recent(scene)
            try:
                saved = self._jobs.find_one_and_update(query, update, return_document=ReturnDocument.AFTER)
            except Exception:
                raise TvAppsCheckpointError("tv_apps_checkpoint_write_uncertain") from None
            if saved is None:
                saved = self._jobs.find_one({"_id": identity})
                if not self._recorded(saved, scope, evidence):
                    raise TvAppsCheckpointError("tv_apps_checkpoint_scope_lost")
                state = "already_applied"
            else:
                if not self._recorded(saved, scope, evidence):
                    raise TvAppsCheckpointError("tv_apps_checkpoint_write_uncertain")
                state = "applied"
            self._guarded()
            return TvAppsCheckpointReceipt(state)
        except TvAppsCheckpointError:
            raise
        except TvJournalError as error:
            code = "tv_apps_checkpoint_scope_lost" if error.code == "tv_input_scope_lost" else "tv_apps_checkpoint_unavailable"
            raise TvAppsCheckpointError(code) from None
        except TvNumberNavigationError:
            raise TvAppsCheckpointError("tv_apps_checkpoint_scene_unconfirmed") from None
        except Exception:
            raise TvAppsCheckpointError("tv_apps_checkpoint_unavailable") from None
        finally:
            self._scope = None
            self._lock.release()
