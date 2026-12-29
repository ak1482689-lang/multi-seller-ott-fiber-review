"""Explicit customer consent -> one existing-job TV Resend handoff, locally only.

Consent is metadata, never accepted-provider proof. Bounded historical inspection
does not recover erased secrets or authorize device input. Callers retain their
qualified exclusive physical lane; a job CAS is not a device transaction.
"""
import re

from bson import Int64, ObjectId
from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_otp_outcome import _BLOCKED, _policy_snapshot, _valid_marker
from workers.jio_tv_request_commit import TvHandoffReceipt
from workers.jio_tv_request_handoff import (
    TvHandoffError, TvRequestHandoffPlan, _TRANSIENT_FIELDS, _utc,
)
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_receipt_freshness import (
    PROVIDER_FRESHNESS, REQUEST_FRESHNESS, policy_fields, policy_matches,
    receipt_policy, recording_limit,
)


_CONSENT_KEYS = frozenset(("schema", "parent_request", "otp_generation",
    "otp_expiry_requeues", "requested_at", "customer_action_deadline_at"))
_REQUEST_FIELDS = ("tv_otp_request_ref", "tv_otp_request_intent_id", "tv_otp_requested_at",
    "tv_otp_request_recorded_at", "tv_otp_request_qualification_id", REQUEST_FRESHNESS)
_HISTORY_FIELDS = ("tv_otp_outcome", "otp_submit_started_at", "otp_verify_submit_started_at",
    "otp_verify_input_completed_at", "otp_accepted_at", "otp_received_at",
    "customer_actions_closed_at", "customer_actions_closed_reason")
_SNAPSHOT_FIELDS = ("_id", "user_id", "job_source", "state", "number_backend",
    "assigned_device_id", "tv_qualification_id", "mobile_ciphertext", "cycle_number", "job_kind",
    "otp_generation", "otp_expiry_requeues", "otp_request_confirmed", "lease_owner", "lease_until",
    "device_fencing_token", "customer_action_deadline_at", "customer_input_remaining_seconds",
    "customer_cancelled_at", "customer_cancel_refund_pending", "tv_resend_authorization",
    "attempts", *_REQUEST_FIELDS, *_HISTORY_FIELDS, *_BLOCKED)
_PROJECTION = dict.fromkeys(("schema", "scope_schema", "action", "state", "job_id", "cycle_number",
    "otp_generation", "otp_expiry_requeues", "device_id", "qualification_id", "parent_request",
    "provider_outcome", "provider_observed_at", "provider_recorded_at", PROVIDER_FRESHNESS), 1)


def _name(value):
    return type(value) is str and 1 <= len(value) <= 256


def _equal(left, right):
    if type(left) is not type(right):
        return False
    if type(left) is dict:
        return left.keys() == right.keys() and all(_equal(left[key], right[key]) for key in left)
    return left == right


def _attempts(job):
    attempts = job.get("attempts", {})
    if (type(attempts) is not dict or any(not _name(key) or "." in key or key.startswith("$")
            or type(value) is not int or value < 0 for key, value in attempts.items())):
        raise ValueError
    if attempts.get("request_otp", 0) < 1:
        raise ValueError
    return attempts


def _snapshot(job):
    query = {}
    def add(container, name, path):
        query[path] = _policy_snapshot(container, name)
        if type(container.get(name)) is ObjectId:
            query[path]["$type"] = "objectId"
        if type(container.get(name)) is dict:
            for key in container[name]:
                if not _name(key) or "." in key or key.startswith("$"):
                    raise ValueError
                add(container[name], key, path + "." + key)
    for name in _SNAPSHOT_FIELDS:
        add(job, name, name)
    return query


def _parent(job):
    generation = job.get("otp_generation")
    if type(generation) is not int or generation < 1:
        raise ValueError
    if "tv_otp_request_ref" in job:
        parent = TvOtpRequestRef.from_metadata(job["tv_otp_request_ref"])
    else:
        # Released callback jobs have no live lease. Normalize metadata only;
        # the runtime journal MUST recompute this reference against the scope.
        parent = TvOtpRequestRef(1, job.get("tv_otp_request_intent_id"), "generate_otp", generation - 1, 0)
    if (parent.action != "generate_otp" or parent.otp_generation != generation - 1
            or parent.otp_expiry_requeues != 0 or parent.intent_id != job.get("tv_otp_request_intent_id")):
        raise ValueError
    return parent


def _base(job, now):
    if (type(job) is not dict or job.get("number_backend") != "tv"
            or not _name(job.get("assigned_device_id")) or not _name(job.get("tv_qualification_id"))
            or job.get("tv_qualification_id") != job.get("tv_otp_request_qualification_id")
            or type(job.get("mobile_ciphertext")) is not str
            or not 16 <= len(job["mobile_ciphertext"]) <= 8192
            or (job.get("cycle_number") is not None and (
                type(job["cycle_number"]) is not int or job["cycle_number"] < 0))
            or (job.get("job_kind") is not None and not _name(job["job_kind"]))
            or "customer_cancelled_at" in job or job.get("customer_cancel_refund_pending") is True
            or any(job.get(name) is not None for name in _BLOCKED)):
        raise ValueError
    observed = _utc(job.get("tv_otp_requested_at"), bson=True)
    recorded = _utc(job.get("tv_otp_request_recorded_at"), bson=True)
    limit = recording_limit(job, qualification_id=job["tv_qualification_id"], field=REQUEST_FRESHNESS)
    if not 0 <= (recorded - observed).total_seconds() <= limit or recorded > now:
        raise ValueError
    _attempts(job)
    return observed, recorded


def plan_resend_authorization(job, *, user_id, now):
    """EXTRA query and marker only; caller merges into its single existing CAS."""
    try:
        now = _utc(now)
        _, recorded = _base(job, now)
        parent = _parent(job)
        counter = job.get("otp_expiry_requeues", 0)
        deadline = _utc(job.get("customer_action_deadline_at"), bson=True)
        if (type(user_id) is not int or type(job.get("user_id")) not in {int, Int64}
                or job["user_id"] != user_id
                or job.get("job_source") == "reseller_gateway"
                or job.get("state") not in {"awaiting_customer_otp", "awaiting_customer_resend"}
                or job.get("otp_request_confirmed") is not True
                or type(counter) is not int or counter != 0 or "tv_resend_authorization" in job
                or not recorded <= now < deadline):
            raise ValueError
        marker = {"schema": 1, "parent_request": parent.to_metadata(),
            "otp_generation": job["otp_generation"], "otp_expiry_requeues": 1,
            "requested_at": now, "customer_action_deadline_at": deadline}
        return TvRequestHandoffPlan(_snapshot(job), {"$set": {"tv_resend_authorization": marker}})
    except Exception:
        raise TvHandoffError("tv_resend_authorization_invalid") from None


def _consent(job, scope, *, now):
    marker = job.get("tv_resend_authorization")
    values = dict(scope._bindings)
    if (type(marker) is not dict or set(marker) != _CONSENT_KEYS
            or type(marker["schema"]) is not int or marker["schema"] != 1
            or type(marker["otp_generation"]) is not int
            or marker["otp_generation"] != values["otp_generation"]
            or type(marker["otp_expiry_requeues"]) is not int or marker["otp_expiry_requeues"] != 1
            or values["otp_expiry_requeues"] != 1 or scope.phase != "request"):
        raise ValueError
    parent = TvOtpRequestRef.from_metadata(marker["parent_request"])
    if (parent.action != "generate_otp" or parent.otp_expiry_requeues != 0
            or parent.otp_generation + 1 != values["otp_generation"]):
        raise ValueError
    requested = _utc(marker["requested_at"], bson=True)
    deadline = _utc(marker["customer_action_deadline_at"], bson=True)
    if (not requested <= now or requested >= deadline
            or deadline != _utc(job.get("customer_action_deadline_at"), bson=True)):
        raise ValueError
    return parent, requested, deadline


def require_resend_submit_history(journal, scope, *, parent_request, outcome_marker, requested_at):
    """Inspect <=6 original Submit rows plus overflow sentinel, never OTP data."""
    try:
        requested_at = _utc(requested_at, bson=True)
        values = dict(scope._bindings)
        parent = journal._parent_evidence(scope, "resend_otp", parent_request, active=True)
        rows = list(journal._intents.find({"job_id": values["_id"],
            "cycle_number": values["cycle_number"], "otp_generation": values["otp_generation"],
            "action": "submit_otp"}, _PROJECTION, max_time_ms=2000).limit(7))
        if len(rows) > 6:
            raise ValueError
        current = journal._jobs.find_one({"_id": values["_id"]},
            dict.fromkeys(("attempts", *_HISTORY_FIELDS), 1))
        if type(current) is not dict:
            raise ValueError
        attempts = current.get("attempts", {})
        if type(attempts) is not dict:
            raise ValueError
        if not rows:
            if (outcome_marker is not None or "tv_otp_outcome" in current
                    or any(current.get(key) is not None for key in _HISTORY_FIELDS[1:4])
                    or type(attempts.get("verify_otp", 0)) is not int
                    or attempts.get("verify_otp", 0) != 0):
                raise ValueError
            return
        moments = {}
        for row in rows:
            expected = {"schema": 1, "scope_schema": 2, "action": "submit_otp",
                "state": "transport_acked", "job_id": values["_id"], "cycle_number": values["cycle_number"],
                "otp_generation": values["otp_generation"], "otp_expiry_requeues": 0,
                "device_id": parent._device_id, "qualification_id": parent._qualification_id}
            if (any(key not in row or not _equal(row[key], value) for key, value in expected.items())
                    or type(row.get("_id")) is not str or re.fullmatch(r"[0-9a-f]{64}", row["_id"]) is None
                    or TvOtpRequestRef.from_metadata(row.get("parent_request")) != parent_request
                    or row.get("provider_outcome") not in {"otp_rejected", "otp_expired"}):
                raise ValueError
            observed = _utc(row.get("provider_observed_at"), bson=True)
            recorded = _utc(row.get("provider_recorded_at"), bson=True)
            if (not parent.recorded_at < observed <= recorded <= requested_at
                    or (recorded - observed).total_seconds() > recording_limit(
                        row, qualification_id=parent._qualification_id)):
                raise ValueError
            moments[row["_id"]] = (observed, recorded, row["provider_outcome"],
                receipt_policy(row, qualification_id=parent._qualification_id))
        marker = outcome_marker
        if (not _valid_marker(marker, requested_at) or marker["intent_id"] not in moments
                or marker["request_intent_id"] != parent_request.intent_id
                or marker["device_id"] != parent._device_id
                or marker["qualification_id"] != parent._qualification_id):
            raise ValueError
        selected = moments[marker["intent_id"]]
        if (selected[:3] != (_utc(marker["provider_observed_at"], bson=True),
                _utc(marker["provider_recorded_at"], bson=True), marker["outcome"])
                or not policy_matches(marker, selected[3], qualification_id=parent._qualification_id)
                or any(times[1] >= selected[0] for identity, times in moments.items()
                    if identity != marker["intent_id"])):
            raise ValueError
    except Exception:
        raise TvHandoffError("tv_resend_history_unconfirmed") from None


def _require(journal, scope, *, now, allow_elapsed=False):
    journal.require_owned(scope)
    current = journal._jobs.find_one({"_id": dict(scope._bindings)["_id"]})
    if current is None or TvActionScope.from_job(current) != scope:
        raise ValueError
    observed, recorded = _base(current, now)
    parent, requested, deadline = _consent(current, scope, now=now)
    confirmed = current.get("otp_request_confirmed")
    if ((confirmed is not None and confirmed is not False)
            or (not allow_elapsed and deadline <= now) or _parent(current) != parent):
        raise ValueError
    evidence = journal._parent_evidence(scope, "resend_otp", parent, active=True)
    if (evidence.observed_at != observed or evidence.recorded_at != recorded or recorded > requested
            or not policy_matches(current, evidence._freshness_policy,
                qualification_id=evidence._qualification_id, field=REQUEST_FRESHNESS)):
        raise ValueError
    require_resend_submit_history(journal, scope, parent_request=parent,
        outcome_marker=current.get("tv_otp_outcome"), requested_at=requested)
    journal.require_owned(scope)
    latest = journal._jobs.find_one({"_id": dict(scope._bindings)["_id"]})
    fresh_now = journal._now()
    if (_snapshot(latest) != _snapshot(current) or requested > fresh_now
            or (not allow_elapsed and deadline <= fresh_now)):
        raise ValueError
    return current, parent, requested, deadline


def require_resend_authorization(journal, scope, *, now):
    """Live input admission only; explicit consent and bounded history are read-only."""
    try:
        return _require(journal, scope, now=_utc(now))[1]
    except Exception:
        raise TvHandoffError("tv_resend_authorization_invalid") from None


class TvResendCommitter:
    """Factual reconciliation never grants a second input or prompt authority."""

    def __init__(self, journal, *, guard, clock):
        if not isinstance(journal, TvInputJournal) or not callable(guard) or not callable(clock):
            raise TvHandoffError("tv_handoff_config_invalid")
        self._journal, self._guard, self._clock = journal, guard, clock
        try:
            self._jobs = journal._jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
        except Exception:
            raise TvHandoffError("tv_handoff_unavailable") from None

    def _guarded(self):
        result = self._guard()
        if result is not None and result is not True:
            raise TvHandoffError("tv_handoff_unowned")

    def _applied(self, job, scope, evidence, snapshot, now):
        try:
            values = dict(scope._bindings)
            for key in ("_id", "number_backend", "assigned_device_id", "mobile_ciphertext",
                    "cycle_number", "job_kind", "tv_qualification_id", "otp_generation", "otp_expiry_requeues"):
                expected = values[key] + 1 if key == "otp_generation" else values[key]
                # Scope identity already normalizes these optional legacy
                # coordinates to None; don't poison a successful CAS merely
                # because storage preserved their original absence.
                if key not in job:
                    if key in {"cycle_number", "job_kind"} and expected is None:
                        continue
                    return False
                if not _equal(job[key], expected):
                    return False
            parent, requested, _ = _consent(job, scope, now=now)
            if (parent != snapshot[1] or snapshot[2] is None or requested > evidence.observed_at
                    or snapshot[2].recorded_at > requested
                    or snapshot[2]._device_id != evidence._device_id
                    or snapshot[2]._qualification_id != evidence._qualification_id
                    or evidence._device_id != values["assigned_device_id"]
                    or evidence._qualification_id != values["tv_qualification_id"]
                    or job.get("otp_request_confirmed") is not True
                    or job.get("tv_otp_request_intent_id") != evidence._intent_id
                    or TvOtpRequestRef.from_metadata(job.get("tv_otp_request_ref")) !=
                        TvOtpRequestRef(1, evidence._intent_id, "resend_otp", values["otp_generation"], 1)
                    or job.get("tv_otp_request_qualification_id") != evidence._qualification_id
                    or _utc(job.get("tv_otp_requested_at"), bson=True) != evidence.observed_at
                    or _utc(job.get("tv_otp_request_recorded_at"), bson=True) != evidence.recorded_at
                    or not policy_matches(job, evidence._freshness_policy,
                        qualification_id=evidence._qualification_id, field=REQUEST_FRESHNESS)
                    or _attempts(job).get("request_otp", 0) < 2):
                return False
            return True
        except Exception:
            return False

    def commit(self, scope):
        try:
            TvInputJournal._action(scope, "resend_otp")
            self._guarded()
            snapshot = self._journal._provider_snapshot(scope, "resend_otp")
            evidence = self._journal.otp_request_evidence(scope, action="resend_otp")
            if snapshot is None or evidence is None:
                raise TvHandoffError("tv_handoff_unconfirmed")
            current = self._jobs.find_one({"_id": dict(scope._bindings)["_id"]})
            if self._applied(current, scope, evidence, snapshot, _utc(self._clock())):
                self._guarded()
                return TvHandoffReceipt("already_applied")
            current, parent, requested, deadline = _require(self._journal, scope,
                now=_utc(self._clock()), allow_elapsed=True)
            if (parent != snapshot[1] or evidence.observed_at < requested
                    or evidence._device_id != current["assigned_device_id"]
                    or evidence._qualification_id != current["tv_qualification_id"]):
                raise ValueError
            self._guarded()
            self._journal.require_owned(scope)
            self._guarded()
            now = _utc(self._clock())
            if _utc(current["lease_until"], bson=True) <= now:
                raise ValueError
            query = _snapshot(current)
            query["lease_until"]["$gt"] = now
            elapsed = deadline <= now
            state = "manual_review" if elapsed else "awaiting_customer_otp"
            fields = {"state": state, "otp_generation": current["otp_generation"] + 1,
                "attempts.request_otp": _attempts(current)["request_otp"] + 1,
                "otp_request_confirmed": True, "otp_postcheck_pending": False,
                "customer_action_deadline_at": deadline, "tv_otp_request_intent_id": evidence._intent_id,
                "tv_otp_request_ref": TvOtpRequestRef(1, evidence._intent_id, "resend_otp",
                    current["otp_generation"], 1).to_metadata(), "tv_otp_requested_at": evidence.observed_at,
                "tv_otp_request_recorded_at": evidence.recorded_at,
                "tv_otp_request_qualification_id": evidence._qualification_id, "updated_at": now,
                **policy_fields(evidence._freshness_policy,
                    qualification_id=evidence._qualification_id, field=REQUEST_FRESHNESS)}
            unset = dict.fromkeys((*_TRANSIENT_FIELDS, "otp_received_at", "otp_submit_started_at",
                "otp_expires_at", "otp_idle_cleanup_pending", "otp_idle_cleanup_done_at"), "")
            if elapsed:
                fields.update(failure_code="customer_action_timeout", otp_idle_cleanup_pending=True,
                    failure_message="The customer input deadline ended; owner review is required.")
            else:
                fields["otp_expires_at"] = deadline
            for key in fields:
                unset.pop(key, None)
            update = {"$set": fields, "$unset": unset, "$push": {"audit": {"state": state,
                "note": "Confirmed TV customer-requested Resend; original customer deadline retained.", "at": now}}}
            try:
                saved = self._jobs.find_one_and_update(query, update, return_document=ReturnDocument.AFTER)
            except Exception:
                raise TvHandoffError("tv_handoff_write_uncertain") from None
            result = "applied"
            if saved is None:
                saved = self._jobs.find_one({"_id": dict(scope._bindings)["_id"]})
                result = "already_applied"
            if not self._applied(saved, scope, evidence, snapshot, _utc(self._clock())):
                raise TvHandoffError("tv_handoff_scope_lost" if result == "already_applied"
                    else "tv_handoff_write_uncertain")
            self._guarded()
            return TvHandoffReceipt(result)
        except TvHandoffError:
            raise
        except Exception:
            raise TvHandoffError("tv_handoff_unavailable") from None
