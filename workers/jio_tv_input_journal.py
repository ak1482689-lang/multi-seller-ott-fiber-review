"""Durable at-most-once TV input intents; NOT an order or provider backend.

No input runs without an acknowledged intent. Restart receipts never grant
permission to replay. An uncertain device lane stays held until separately
implemented read-only recovery resolves it. Transport ACK is not visual/provider
success. The finite physical adapter must additionally retain its device fence
and recheck `require_owned(scope)` immediately before dispatch/each input step.
No live worker imports or collection creation occur merely by importing this file.
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import re

from bson import ObjectId
from pymongo.errors import DuplicateKeyError
from pymongo.write_concern import WriteConcern

from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_freshness import qualified_freshness, freshness_limit
from workers.jio_tv_receipt_freshness import (
    PROVIDER_FRESHNESS, REQUEST_FRESHNESS, policy_fields, policy_matches,
    receipt_policy, recording_limit,
)


class TvJournalError(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


_REQUEST = frozenset({"focus_recharge_later", "confirm_recharge_later", "dismiss_recharge_notice", "observe_owner_number_entry", "observe_private_number_entry", "leave_standby_editor", "adopt_standby_editor", "return_same_number_profile", "restore_phone_remote", "launch_myjio", "observe_myjio_home", "observe_myjio_entry", "open_number_editor", "return_prepared_apps", "clear_mobile", "enter_mobile",
                      "generate_otp", "resend_otp", "inspect_registered_mobile",
                      "observe_registered_mobile", "return_registered_apps", "restore_changed_number_editor",
                      "observe_number_replacement"})
_VERIFY = frozenset({"open_otp_keypad", "clear_otp", "enter_otp", "submit_otp", "return_apps"})
NEGATIVE_OTP_OUTCOMES = frozenset({"otp_rejected", "otp_expired", "otp_attempts_exceeded"})
_SUBMIT_OUTCOMES = NEGATIVE_OTP_OUTCOMES | {"number_verified"}


def _name(value):
    return isinstance(value, str) and 1 <= len(value) <= 256


def _cipher(value):
    return isinstance(value, str) and 16 <= len(value) <= 8192


def _scope_revisions(job, phase):
    """Derive historical IDs from immutable metadata, NOT an executable scope.

    Callers validate their own metadata projection. In particular a historical
    reader must not invent a live owner/fence just to recover these hashes.
    """
    identity = job['_id']
    immutable = {name: job.get(name) for name in (
        'otp_generation', 'mobile_ciphertext', 'cycle_number', 'job_kind')}
    immutable['identity'] = [type(identity).__name__, str(identity)]
    immutable['phase'] = phase
    if phase == 'verify':
        immutable['otp_ciphertext'] = job['otp_ciphertext']
    legacy = hashlib.sha256(json.dumps(immutable, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    if job.get('otp_expiry_requeues', 0):
        immutable['otp_expiry_requeues'] = job['otp_expiry_requeues']
    revision = hashlib.sha256(json.dumps(immutable, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    return revision, legacy


@dataclass(frozen=True)
class TvActionScope:
    _bindings: tuple = field(repr=False)
    phase: str
    _revision: str = field(repr=False)
    _legacy_revision: str = field(repr=False)

    @classmethod
    def from_job(cls, job):
        if not isinstance(job, dict):
            raise TvJournalError("tv_input_scope_invalid")
        state = job.get("state")
        phase = {"ready_request_otp": "request", "ready_verify_otp": "verify"}.get(state)
        identity = job.get("_id")
        resend = job.get("otp_expiry_requeues", 0)
        if (not isinstance(identity, ObjectId) and not _name(identity)):
            raise TvJournalError("tv_input_scope_invalid")
        if (phase is None or job.get("number_backend") != "tv"
                or not _name(job.get("lease_owner")) or not _name(job.get("assigned_device_id"))
                or type(job.get("device_fencing_token")) is not int or job["device_fencing_token"] <= 0
                or type(job.get("otp_generation")) is not int or job["otp_generation"] < 0
                or type(resend) is not int or resend < 0
                or not _cipher(job.get("mobile_ciphertext"))
                or (phase == "verify" and not _cipher(job.get("otp_ciphertext")))
                or (job.get("cycle_number") is not None and
                    (type(job["cycle_number"]) is not int or job["cycle_number"] < 0))
                or (job.get("job_kind") is not None and not _name(job["job_kind"]))):
            raise TvJournalError("tv_input_scope_invalid")
        if job.get("tv_qualification_id") is not None and not _name(job["tv_qualification_id"]):
            raise TvJournalError("tv_input_scope_invalid")
        names = ["_id", "state", "number_backend", "lease_owner", "assigned_device_id", "device_fencing_token",
                 "otp_generation", "mobile_ciphertext", "cycle_number", "job_kind", "tv_qualification_id"]
        if phase == "verify":
            names.append("otp_ciphertext")
        bindings = tuple((name, job.get(name)) for name in names) + (("otp_expiry_requeues", resend),)
        # Never hash raw six-digit OTPs: these are existing randomized encrypted
        # payloads. Exclude execution owner/device/fence so failover cannot replay.
        # Keep zero/missing identities unchanged; a new positive counter binds a
        # fresh request without invalidating previously persisted zero intents.
        revision, legacy = _scope_revisions(job, phase)
        return cls(bindings, phase, revision, legacy)

    def read_mobile(self, decrypt):
        """Reveal ONLY this immutable scope's target to trusted local control.

        Caller checks current ownership before use; nothing is persisted/logged.
        A mismatched job must never supply an independent plaintext target.
        """
        try:
            if not callable(decrypt):
                raise ValueError
            value = decrypt(dict(self._bindings)["mobile_ciphertext"])
            if not isinstance(value, str) or re.fullmatch(r"[6-9][0-9]{9}", value) is None:
                raise ValueError
            return value
        except Exception:
            raise TvJournalError("tv_input_payload_unavailable") from None

    def read_otp(self, decrypt):
        """Reveal only this VERIFY revision's exact code to trusted local input."""
        try:
            if self.phase != "verify" or not callable(decrypt):
                raise ValueError
            value = decrypt(dict(self._bindings)["otp_ciphertext"])
            if not isinstance(value, str) or re.fullmatch(r"[0-9]{6}", value) is None:
                raise ValueError
            return value
        except Exception:
            raise TvJournalError("tv_input_payload_unavailable") from None


@dataclass(frozen=True)
class TvInputReceipt:
    _intent_id: str = field(repr=False)
    state: str


@dataclass(frozen=True)
class TvOtpRequestEvidence:
    """Historical provider metadata, never fresh-scene or prompt authority."""
    _intent_id: str = field(repr=False)
    observed_at: datetime
    recorded_at: datetime
    _device_id: str = field(repr=False)
    _qualification_id: str | None = field(default=None, repr=False)
    _freshness_policy: object = field(default=None, repr=False)


@dataclass(frozen=True)
class TvNegativeOtpEvidence:
    """Exact historical negative result; not new queue or input authority."""
    _intent_id: str = field(repr=False)
    outcome: str
    observed_at: datetime
    recorded_at: datetime
    _device_id: str = field(repr=False)
    _qualification_id: str | None = field(repr=False)
    _request: TvOtpRequestEvidence = field(repr=False)
    _freshness_policy: object = field(default=None, repr=False)


@dataclass(frozen=True)
class TvVerifiedNumberEvidence:
    """Exact historical Submit/Profile fact, not Apps or activation readiness."""
    _intent_id: str = field(repr=False)
    observed_at: datetime
    recorded_at: datetime
    _device_id: str = field(repr=False)


@dataclass(frozen=True)
class TvAppsReturnEvidence:
    """Historical exact return ACK and verified lineage; no scene freshness."""
    _intent_id: str = field(repr=False)
    acknowledged_at: datetime
    _device_id: str = field(repr=False)
    _verified: TvVerifiedNumberEvidence = field(repr=False)


class TvInputJournal:
    """Metadata-only durable intents, with one unresolved lane per device.

    Call only from qualified/fenced TV control. This gate does NOT validate
    screens, admit orders, decide OTP retries, extend leases or clear uncertain
    lanes. No periodic scanner or automatic recovery/replay exists here.
    """

    def __init__(self, jobs, device_leases, intents, *, clock=lambda: datetime.now(timezone.utc)):
        if not callable(clock):
            raise TvJournalError("tv_input_scope_invalid")
        self._jobs, self._leases, self._clock = jobs, device_leases, clock
        try:
            self._intents = intents.with_options(write_concern=WriteConcern(w="majority", j=True))
            # Enforce the cross-action/device reservation atomically, not with a
            # racy one-time open-intent query. Never TTL/delete uncertain intents.
            name = "tv_one_uncertain_input_per_device"
            inventory = self._intents.index_information()
            # Any TTL on this dedicated journal can erase one-shot history or
            # release an uncertain lane, even if the lane index itself is safe.
            if any("expireAfterSeconds" in item for item in inventory.values()):
                raise ValueError
            existing = inventory.get(name)
            if existing is None:
                self._intents.create_index("device_id", unique=True,
                    partialFilterExpression={"state": "intent"}, name=name)
            elif (existing.get("key") != [("device_id", 1)] or existing.get("unique") is not True
                  or existing.get("partialFilterExpression") != {"state": "intent"}
                  or any(option in existing for option in ("expireAfterSeconds", "collation", "sparse"))):
                raise ValueError
        except Exception:
            raise TvJournalError("tv_input_journal_unavailable") from None

    def _now(self):
        value = self._clock()
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise TvJournalError("tv_input_scope_invalid")
        return value.astimezone(timezone.utc)

    def require_device_lane_clear(self, device_id):
        """Read-only early rejection, NOT an input reservation or permission.

        A new job, owner grant or newer fence cannot clear an old unknown
        effect. The unique device/intent index remains the atomic final gate;
        an empty read must never be cached or used to skip perform().
        """
        if not _name(device_id):
            raise TvJournalError("tv_input_scope_invalid")
        try:
            pending = self._intents.find_one(
                {"device_id": device_id, "state": "intent"}, {"_id": 1}, max_time_ms=1000)
        except Exception:
            raise TvJournalError("tv_input_journal_unavailable") from None
        if pending is not None:
            raise TvJournalError("tv_input_already_reserved")

    @staticmethod
    def _action(scope, action):
        if not isinstance(scope, TvActionScope) or scope.phase not in {"request", "verify"}:
            raise TvJournalError("tv_input_scope_invalid")
        if not isinstance(action, str) or action not in (_REQUEST if scope.phase == "request" else _VERIFY):
            raise TvJournalError("tv_input_action_invalid")
        return hashlib.sha256(("tv-input-v1:" + scope._revision + ":" + action).encode()).hexdigest()

    def require_owned(self, scope, *, confirmed_otp=False):
        """Fresh job/payload/cancellation and device-lease check; never input."""
        if not isinstance(scope, TvActionScope):
            raise TvJournalError("tv_input_scope_invalid")
        try:
            now = self._now()
            query = dict(scope._bindings)
            if query["otp_expiry_requeues"] == 0:
                query["otp_expiry_requeues"] = {"$in": [None, 0]}
            query.update({"lease_until": {"$type": "date", "$gt": now},
                          "customer_cancelled_at": {"$exists": False},
                          "customer_cancel_refund_pending": {"$ne": True}})
            projection = {"_id": 1, "lease_until": 1, "otp_expiry_requeues": 1, "tv_qualification_id": 1}
            if confirmed_otp:
                if scope.phase != "verify":
                    raise TvJournalError("tv_input_scope_invalid")
                query["otp_request_confirmed"] = True
                projection["otp_request_confirmed"] = 1
            job = self._jobs.find_one(query, projection)
            values = dict(scope._bindings)
            lease = self._leases.find_one({"_id": values["assigned_device_id"],
                "owner": values["lease_owner"], "fencing_token": values["device_fencing_token"],
                "lease_until": {"$type": "date", "$gt": now}}, {"_id": 1, "lease_until": 1})
            # A read matching an earlier `now` may return after its lease has
            # already expired. Evaluate both returned deadlines at completion.
            fresh_now = self._now()
        except TvJournalError:
            raise
        except Exception:
            raise TvJournalError("tv_input_journal_unavailable") from None
        if job is None or lease is None:
            raise TvJournalError("tv_input_scope_lost")
        if confirmed_otp and job.get("otp_request_confirmed") is not True:
            raise TvJournalError("tv_input_scope_lost")
        counter = job.get("otp_expiry_requeues", 0)
        if type(counter) is not int or counter != dict(scope._bindings)["otp_expiry_requeues"]:
            raise TvJournalError("tv_input_scope_lost")
        qualification = job.get("tv_qualification_id")
        expected_qualification = dict(scope._bindings)["tv_qualification_id"]
        if type(qualification) is not type(expected_qualification) or qualification != expected_qualification:
            raise TvJournalError("tv_input_scope_lost")
        for record in (job, lease):
            expiry = record.get("lease_until")
            if not isinstance(expiry, datetime):
                raise TvJournalError("tv_input_scope_lost")
            # PyMongo defaults to naive UTC unless tz_aware was configured.
            expiry = expiry.replace(tzinfo=timezone.utc) if expiry.tzinfo is None else expiry.astimezone(timezone.utc)
            if expiry <= fresh_now:
                raise TvJournalError("tv_input_scope_lost")

    def _parent_evidence(self, scope, action, reference, *, active=False,
                         device=None, qualification=None, observed=None):
        """Validate explicit lineage; factual reads never consult current jobs."""
        if not isinstance(reference, TvOtpRequestRef) or action not in {"resend_otp", "submit_otp"}:
            raise ValueError
        # Revalidate primitive metadata even for a caller-supplied instance.
        reference = TvOtpRequestRef.from_metadata(reference.to_metadata())
        values = dict(scope._bindings)
        if values["otp_generation"] != reference.otp_generation + 1:
            raise ValueError
        counter = values["otp_expiry_requeues"]
        if action == "resend_otp":
            if (reference.action != "generate_otp" or reference.otp_expiry_requeues != 0
                    or counter != 1):
                raise ValueError
        elif counter != reference.otp_expiry_requeues:
            raise ValueError
        evidence = self.request_evidence_for(scope, reference=reference)
        if evidence is None:
            if active:
                raise ValueError
            return None
        if active:
            device, qualification = values["assigned_device_id"], values["tv_qualification_id"]
        if (not _name(qualification) or evidence._device_id != device
                or evidence._qualification_id != qualification
                or (observed is not None and evidence.recorded_at > observed)):
            raise ValueError
        return evidence

    def perform(self, scope, action, execute, *, parent_request=None):
        intent_id = self._action(scope, action)
        if not callable(execute):
            raise TvJournalError("tv_input_action_invalid")
        self.require_owned(scope)
        parent = None
        if parent_request is not None:
            try:
                self._parent_evidence(scope, action, parent_request, active=True)
                parent = parent_request.to_metadata()
            except Exception:
                raise TvJournalError("tv_input_challenge_unconfirmed") from None
            # Parent IO is not an ownership snapshot or input permission.
            self.require_owned(scope)
        values = dict(scope._bindings)
        record = {"_id": intent_id, "schema": 1, "job_id": values["_id"],
            "scope_schema": 2, "otp_expiry_requeues": values["otp_expiry_requeues"],
            "device_id": values["assigned_device_id"], "owner": values["lease_owner"],
            "qualification_id": values["tv_qualification_id"],
            "fence": values["device_fencing_token"], "otp_generation": values["otp_generation"],
            "cycle_number": values["cycle_number"], "action": action, "state": "intent",
            "reserved_at": self._now()}
        if parent is not None:
            record["parent_request"] = parent
        try:
            if values["otp_expiry_requeues"]:
                old_id = hashlib.sha256(("tv-input-v1:" + scope._legacy_revision + ":" + action).encode()).hexdigest()
                legacy = self._intents.find_one({"_id": old_id}, {"scope_schema": 1})
                if legacy is not None and legacy.get("scope_schema") != 2:
                    # Old documents did not store which counter they represented.
                    # Their receipt is ambiguous, not permission to replay.
                    raise DuplicateKeyError("ambiguous legacy TV intent")
            result = self._intents.insert_one(record)
            if result.acknowledged is not True:
                raise ValueError
        except DuplicateKeyError:
            raise TvJournalError("tv_input_already_reserved") from None
        except Exception:
            raise TvJournalError("tv_input_journal_unavailable") from None
        # Cancellation/revision/fence change during the insert must stop input.
        self.require_owned(scope)
        try:
            completed = execute()
            if completed is not None and completed is not True:
                raise ValueError
        except Exception:
            raise TvJournalError("tv_input_action_uncertain") from None
        self.require_owned(scope)
        try:
            result = self._intents.update_one({"_id": intent_id, "state": "intent"},
                {"$set": {"state": "transport_acked", "transport_acked_at": self._now()}})
            if result.acknowledged is not True or result.matched_count != 1:
                raise ValueError
        except Exception:
            raise TvJournalError("tv_input_journal_unavailable") from None
        return TvInputReceipt(intent_id, "transport_acked")

    def dismiss_recharge_notice(self, scope, execute, *, step='back'):
        """Reserve one exact popup step inside its owned checkpoint intent.

        The per-device unique uncertain-input index is unchanged. A failed
        child remains reserved with its parent; no restart or new wrapper may
        repeat the step, even if the parent's later field read fails.
        """
        steps={'back':('dismiss_recharge_notice','recharge_notice_recovery'),
               'focus_later':('focus_recharge_later','recharge_later_focus'),
               'confirm_later':('confirm_recharge_later','recharge_later_confirm')}
        if scope.phase!='request' or not callable(execute)or type(step)is not str or step not in steps:
            raise TvJournalError('tv_input_action_invalid')
        action_name,field=steps[step]
        self.require_owned(scope)
        values=dict(scope._bindings)
        pending=list(self._intents.find({'device_id':values['assigned_device_id'],'state':'intent'}).limit(2))
        if not pending:return self.perform(scope,action_name,execute)
        parent=pending[0]
        allowed={'observe_private_number_entry','observe_owner_number_entry','enter_mobile',
                 'clear_mobile','adopt_standby_editor','open_number_editor'}
        # A fresh later-selected frame cannot authorize OK while an earlier
        # popup transport is still uncertain. Different keys share the same
        # physical lane, so every earlier child must have its original ACK.
        uncertain_child=any(name in parent and(type(parent[name])is not dict
            or parent[name].get('schema')!=1 or parent[name].get('state')!='transport_acked')
            for _,name in steps.values())
        action=parent.get('action')
        if (len(pending)!=1 or action not in allowed or parent.get('_id')!=self._action(scope,action)
                or parent.get('job_id')!=values['_id']or parent.get('owner')!=values['lease_owner']
                or parent.get('fence')!=values['device_fencing_token']
                or parent.get('qualification_id')!=values.get('tv_qualification_id')
                or parent.get('schema')!=1 or parent.get('scope_schema')!=2
                or field in parent or uncertain_child):
            raise TvJournalError('tv_input_already_reserved')
        marker={'schema':1,'state':'intent','reserved_at':self._now()}
        selected={**parent,field:{'$exists':False}}
        try:
            result=self._intents.update_one(selected,{'$set':{field:marker}})
            if result.acknowledged is not True or result.matched_count!=1:
                raise TvJournalError('tv_input_already_reserved')
        except TvJournalError:raise
        except Exception:raise TvJournalError('tv_input_journal_unavailable')from None
        self.require_owned(scope)
        try:
            completed=execute()
            if completed is not None and completed is not True:raise ValueError
        except Exception:raise TvJournalError('tv_input_action_uncertain')from None
        self.require_owned(scope)
        try:
            result=self._intents.update_one({**parent,field:marker},
                {'$set':{field:{**marker,'state':'transport_acked',
                    'transport_acked_at':self._now()}}})
            if result.acknowledged is not True or result.matched_count!=1:raise ValueError
        except Exception:raise TvJournalError('tv_input_journal_unavailable')from None
        return True  # Parent stays INTENT until its own independent completion.

    def receipt(self, scope, action):
        intent_id = self._action(scope, action)
        try:
            record = self._intents.find_one({"_id": intent_id}, {"state": 1, "schema": 1})
            if record is None:
                return None
            if record.get("schema") != 1 or record.get("state") not in {"intent", "transport_acked"}:
                raise ValueError
            return TvInputReceipt(intent_id, record["state"])
        except Exception:
            raise TvJournalError("tv_input_journal_unavailable") from None

    @staticmethod
    def _request_action(action):
        if type(action) is not str or action not in {"generate_otp", "resend_otp"}:
            raise TvJournalError("tv_input_action_invalid")
        return action

    def confirm_otp_request(self, scope, *, observed_at, before_confirm, action="generate_otp", freshness_policy=None):
        """Persist a trusted controller's fresh causal acceptance, NEVER input.

        Caller must just have observed the exact-target Generate transition and
        empty accepted OTP page. This is not an externally exposed proof setter
        or an order/number-verification operation. Lost write ACK never grants
        retry; use read-only receipt inspection under the caller's access checks.
        """
        action = self._request_action(action)
        intent_id = self._action(scope, action)
        try:
            qualification=dict(scope._bindings).get('tv_qualification_id')
            seal=qualified_freshness(freshness_policy,qualification)
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None
        if (not callable(before_confirm) or not isinstance(observed_at, datetime)
                or observed_at.tzinfo is None or observed_at.utcoffset() is None):
            raise TvJournalError("tv_input_provider_receipt_unavailable")
        self.require_owned(scope)
        try:
            parent_query = {}
            if action == "resend_otp":
                record = self._intents.find_one({"_id": intent_id})
                if record is None or record.get("state") != "transport_acked":
                    raise ValueError
                self._validate_intent_metadata(scope, action, record)
                reference = TvOtpRequestRef.from_metadata(record.get("parent_request"))
                parent_evidence = self._parent_evidence(scope, action, reference, active=True,
                    observed=observed_at.astimezone(timezone.utc))
                if (record["device_id"] != parent_evidence._device_id
                        or record.get("qualification_id") != parent_evidence._qualification_id):
                    raise ValueError
                parent = reference.to_metadata()
                parent_query = {"parent_request": {"$eq": parent, "$type": "object",
                    "$not": {"$type": "array"}}}
                parent_query.update({"parent_request." + name: {"$eq": value,
                    "$type": "int" if type(value) is int else "string",
                    "$not": {"$type": "array"}}
                    for name, value in parent.items()})
                for name in ("schema", "scope_schema", "action", "state", "job_id", "cycle_number",
                        "otp_generation", "otp_expiry_requeues", "device_id", "qualification_id"):
                    value = record[name]
                    kind = {int: "int", str: "string", type(None): "null",
                        ObjectId: "objectId"}.get(type(value))
                    if kind is None:
                        raise ValueError
                    parent_query[name] = {"$eq": value,
                        "$exists": True, "$not": {"$type": "array"}}
                    # Explicit null + presence + non-array, as in the existing
                    # handoff snapshots; mongomock cannot evaluate $type:null.
                    if value is not None:
                        parent_query[name]["$type"] = kind
            # A backing ownership read may take long enough to stale/revoke the
            # picture. Revalidate current scope AND scene after that IO, directly
            # before the CAS. No further ownership IO may reopen that gap here.
            decision = before_confirm()
            if decision is not None and decision is not True:
                raise ValueError
            recorded_at = self._now()
            age = (recorded_at - observed_at).total_seconds()
            if not 0 <= age <= freshness_limit(freshness_policy,seal,qualification_id=qualification):
                raise ValueError
            result = self._intents.update_one({"_id": intent_id, "schema": 1,
                "action": action, "state": "transport_acked",
                "provider_outcome": {"$exists": False},
                PROVIDER_FRESHNESS: {"$exists": False}, **parent_query}, {"$set": {
                    "provider_outcome": "otp_sent", "provider_observed_at": observed_at,
                    "provider_recorded_at": recorded_at,
                    **policy_fields(freshness_policy, qualification_id=qualification)}})
            if result.acknowledged is not True or result.matched_count != 1:
                raise ValueError
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None
        self.require_owned(scope)
        return TvInputReceipt(intent_id, "otp_sent")

    def otp_request_receipt(self, scope, *, action="generate_otp"):
        """Read factual metadata only; never authority to send/replay/prompt."""
        action = self._request_action(action)
        if action == "resend_otp":
            evidence = self.otp_request_evidence(scope, action=action)
            return None if evidence is None else TvInputReceipt(evidence._intent_id, "otp_sent")
        intent_id = self._action(scope, action)
        try:
            record = self._intents.find_one({"_id": intent_id}, {
                "schema": 1, "state": 1, "provider_outcome": 1, "provider_observed_at": 1})
            if record is None or "provider_outcome" not in record:
                return None
            if (record.get("schema") != 1 or record.get("state") != "transport_acked"
                    or record.get("provider_outcome") != "otp_sent"
                    or not isinstance(record.get("provider_observed_at"), datetime)):
                raise ValueError
            return TvInputReceipt(intent_id, "otp_sent")
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None

    def otp_request_evidence(self, scope, *, action="generate_otp"):
        """Read exact accepted Generate timestamps without input or job changes.

        No current ownership check is implied by this factual inspection. A
        caller wishing to advance a job must separately establish its current
        scope, lease, cancellation and customer-window policy. Old evidence
        stays old; a later read never restarts a customer/provider deadline.
        """
        record = self._provider_metadata(scope, self._request_action(action))
        return None if record is None else TvOtpRequestEvidence(*record[:4], record[5], record[6])

    def request_reference(self, scope, *, action="generate_otp"):
        """Exact accepted metadata coordinates; not current input authority."""
        evidence = self.otp_request_evidence(scope, action=action)
        if evidence is None:
            return None
        values = dict(scope._bindings)
        return TvOtpRequestRef(1, evidence._intent_id, action,
            values["otp_generation"], values["otp_expiry_requeues"])

    def request_evidence_for(self, scope, *, reference):
        """Resolve ONLY explicit original coordinates with bound payload identity."""
        try:
            if not isinstance(scope, TvActionScope) or not isinstance(reference, TvOtpRequestRef):
                raise ValueError
            reference = TvOtpRequestRef.from_metadata(reference.to_metadata())
            values = dict(scope._bindings)
            values.update(state="ready_request_otp", otp_generation=reference.otp_generation,
                otp_expiry_requeues=reference.otp_expiry_requeues)
            values.pop("otp_ciphertext", None)
            request = TvActionScope.from_job(values)
            if self._action(request, reference.action) != reference.intent_id:
                raise ValueError
            return self.otp_request_evidence(request, action=reference.action)
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None

    def _provider_metadata(self, scope, action):
        """Validate original provider metadata; no ownership or historical TTL."""
        snapshot = self._provider_snapshot(scope, action)
        return None if snapshot is None else snapshot[0]

    def _provider_snapshot(self, scope, action):
        """Read outcome and its immutable parent from the SAME intent snapshot."""
        intent_id = self._action(scope, action)
        try:
            record = self._intents.find_one({"_id": intent_id}, {
                "schema": 1, "scope_schema": 1, "action": 1, "state": 1,
                "provider_outcome": 1, "provider_observed_at": 1, "provider_recorded_at": 1,
                "job_id": 1, "device_id": 1, "cycle_number": 1,
                "otp_generation": 1, "otp_expiry_requeues": 1, "qualification_id": 1,
                "parent_request": 1, PROVIDER_FRESHNESS: 1})
            if record is None or "provider_outcome" not in record:
                return None
            self._validate_intent_metadata(scope, action, record)
            if (record.get("state") != "transport_acked"
                    or record.get("provider_outcome") not in {
                        "generate_otp": {"otp_sent"},
                        "resend_otp": {"otp_sent"},
                        "submit_otp": _SUBMIT_OUTCOMES,
                    }[action] or not _name(record.get("device_id"))):
                raise ValueError
            observed = self._metadata_time(record.get("provider_observed_at"))
            recorded = self._metadata_time(record.get("provider_recorded_at"))
            qualification = record.get("qualification_id")
            if qualification is not None and not _name(qualification):
                raise ValueError
            policy = receipt_policy(record, qualification_id=qualification)
            limit = recording_limit(record, qualification_id=qualification)
            if not 0 <= (recorded - observed).total_seconds() <= limit or recorded > self._now():
                raise ValueError
            reference = parent = None
            if "parent_request" in record:
                reference = TvOtpRequestRef.from_metadata(record["parent_request"])
                parent = self._parent_evidence(scope, action, reference,
                    device=record["device_id"], qualification=qualification, observed=observed)
                if parent is None:
                    return None
            elif action == "resend_otp":
                raise ValueError
            metadata = (intent_id, observed, recorded, record["device_id"],
                record["provider_outcome"], qualification, policy)
            return metadata, reference, parent
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None

    @staticmethod
    def _validate_intent_metadata(scope, action, record):
        if (type(record.get("schema")) is not int or record["schema"] != 1
                or type(record.get("scope_schema")) is not int or record["scope_schema"] != 2
                or record.get("action") != action or not _name(record.get("device_id"))):
            raise ValueError
        values = dict(scope._bindings)
        for stored, bound in (("job_id", "_id"), ("cycle_number", "cycle_number"),
                              ("otp_generation", "otp_generation"),
                              ("otp_expiry_requeues", "otp_expiry_requeues")):
            if (stored not in record or type(record[stored]) is not type(values[bound])
                    or record[stored] != values[bound]):
                raise ValueError

    @staticmethod
    def _metadata_time(moment):
        if not isinstance(moment, datetime):
            raise ValueError
        # Default PyMongo BSON decoding uses naive UTC datetimes.
        moment = moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment
        if moment.utcoffset() is None:
            raise ValueError
        return moment.astimezone(timezone.utc)

    def apps_return_evidence(self, scope):
        """Exact historical Apps-return ACK, never fresh Apps/input authority."""
        intent_id = self._action(scope, "return_apps")
        try:
            record = self._intents.find_one({"_id": intent_id}, {
                "schema": 1, "scope_schema": 1, "action": 1, "state": 1,
                "job_id": 1, "device_id": 1, "cycle_number": 1,
                "otp_generation": 1, "otp_expiry_requeues": 1, "transport_acked_at": 1})
            if record is None:
                return None
            self._validate_intent_metadata(scope, "return_apps", record)
            if record.get("state") == "intent":
                return None
            if record.get("state") != "transport_acked":
                raise ValueError
            verified = self.verified_number_evidence(scope)
            if verified is None:
                return None
            acknowledged = self._metadata_time(record.get("transport_acked_at"))
            if (record["device_id"] != verified._device_id
                    or not verified.recorded_at <= acknowledged <= self._now()):
                raise ValueError
            return TvAppsReturnEvidence(intent_id, acknowledged, record["device_id"], verified)
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None

    def verified_number_evidence(self, scope):
        """Read exact verified Submit N linked to accepted request N-1.

        This remains readable after lease expiry/cancellation. It cannot itself
        authorize input, a job transition, Apps readiness or activation.
        """
        snapshot = self._provider_snapshot(scope, "submit_otp")
        if snapshot is None or snapshot[0][4] != "number_verified":
            return None
        record = snapshot[0]
        try:
            values = dict(scope._bindings)
            if values["otp_generation"] < 1:
                raise ValueError
            values.update(state="ready_request_otp", otp_generation=values["otp_generation"] - 1)
            values.pop("otp_ciphertext", None)
            request = (snapshot[2] if snapshot[1] is not None else
                self.otp_request_evidence(TvActionScope.from_job(values)))
            if request is None:
                return None
            if request._device_id != record[3] or request.recorded_at > record[1]:
                raise ValueError
            return TvVerifiedNumberEvidence(*record[:4])
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None

    def negative_otp_evidence(self, scope):
        """Read exact negative Submit N linked to accepted Generate N-1.

        Original device, qualification and timestamps remain historical facts.
        Legacy pairs without a qualification remain readable, never permission
        for a new transition. No current ownership check or mutation is implied.
        """
        snapshot = self._provider_snapshot(scope, "submit_otp")
        if snapshot is None or snapshot[0][4] not in NEGATIVE_OTP_OUTCOMES:
            return None
        record = snapshot[0]
        try:
            values = dict(scope._bindings)
            if values["otp_generation"] < 1:
                raise ValueError
            values.update(state="ready_request_otp", otp_generation=values["otp_generation"] - 1)
            values.pop("otp_ciphertext", None)
            request = (snapshot[2] if snapshot[1] is not None else
                self.otp_request_evidence(TvActionScope.from_job(values)))
            if request is None:
                return None
            if (request._device_id != record[3] or request._qualification_id != record[5]
                    or request.recorded_at > record[1]):
                raise ValueError
            return TvNegativeOtpEvidence(record[0], record[4], record[1], record[2],
                record[3], record[5], request, record[6])
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None

    def require_otp_challenge(self, scope, *, request_ref=None):
        """Bridge current verify N to exactly accepted request N-1, read-only.

        The existing worker increments generation once on request acceptance.
        Corrections change encrypted OTP revision, not the accepted challenge.
        No banner adoption, neighboring-generation search or replay permission.
        """
        if not isinstance(scope, TvActionScope) or scope.phase != "verify":
            raise TvJournalError("tv_input_scope_invalid")
        self.require_owned(scope, confirmed_otp=True)
        values = dict(scope._bindings)
        try:
            if request_ref is None:
                current = self._jobs.find_one({"_id": values["_id"]})
                if current is not None and "tv_otp_request_ref" in current:
                    request_ref = TvOtpRequestRef.from_metadata(current["tv_otp_request_ref"])
                    # An omitted-pin standalone consumer still reserves legacy
                    # parentless Submit. It must never silently admit Resend.
                    if request_ref.action != "generate_otp":
                        raise ValueError
            if request_ref is not None:
                evidence = self._parent_evidence(scope, "submit_otp", request_ref, active=True)
                # Accepted-parent reads may be slow. Refresh ownership BEFORE
                # checking the current accepted pointer; never re-pin on change.
                self.require_owned(scope, confirmed_otp=True)
                current = self._jobs.find_one({"_id": values["_id"]})
                if (current is None or TvActionScope.from_job(current) != scope
                        or current.get("otp_request_confirmed") is not True
                        or "customer_cancelled_at" in current
                        or current.get("customer_cancel_refund_pending") is True
                        or self._metadata_time(current.get("lease_until")) <= self._now()
                        or current.get("tv_otp_request_intent_id") != evidence._intent_id
                        or current.get("tv_otp_request_qualification_id") != evidence._qualification_id
                        or self._metadata_time(current.get("tv_otp_requested_at")) != evidence.observed_at
                        or self._metadata_time(current.get("tv_otp_request_recorded_at")) != evidence.recorded_at
                        or not policy_matches(current, evidence._freshness_policy,
                            qualification_id=evidence._qualification_id, field=REQUEST_FRESHNESS)
                        or ("tv_otp_request_ref" in current and
                            TvOtpRequestRef.from_metadata(current["tv_otp_request_ref"]) != request_ref)):
                    raise ValueError
                return TvInputReceipt(evidence._intent_id, "otp_sent")
        except Exception:
            raise TvJournalError("tv_input_challenge_unconfirmed") from None
        if type(values.get("otp_generation")) is not int or values["otp_generation"] < 1:
            raise TvJournalError("tv_input_challenge_unconfirmed")
        values.update(state="ready_request_otp", otp_generation=values["otp_generation"] - 1)
        values.pop("otp_ciphertext", None)
        previous = TvActionScope.from_job(values)
        receipt = self.otp_request_receipt(previous)
        if receipt is None:
            raise TvJournalError("tv_input_challenge_unconfirmed")
        self.require_owned(scope, confirmed_otp=True)
        return receipt

    def confirm_otp_submit(self, scope, *, outcome, observed_at, before_confirm, freshness_policy=None):
        """Record trusted causal result metadata, not a job transition or replay.

        `number_verified` requires exact target Profile evidence from the local
        verifier. No transport ACK or generic success popup is such evidence.
        """
        intent_id = self._action(scope, "submit_otp")
        qualification = dict(scope._bindings).get("tv_qualification_id")
        try:
            seal = qualified_freshness(freshness_policy, qualification)
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None
        if (outcome not in _SUBMIT_OUTCOMES
                or not callable(before_confirm) or not isinstance(observed_at, datetime)
                or observed_at.tzinfo is None or observed_at.utcoffset() is None):
            raise TvJournalError("tv_input_provider_receipt_unavailable")
        self.require_owned(scope, confirmed_otp=True)
        try:
            decision = before_confirm()
            if decision is not None and decision is not True:
                raise ValueError
            recorded_at = self._now()
            if not 0 <= (recorded_at - observed_at).total_seconds() <= freshness_limit(
                    freshness_policy, seal, qualification_id=qualification):
                raise ValueError
            result = self._intents.update_one({"_id": intent_id, "schema": 1,
                "action": "submit_otp", "state": "transport_acked",
                "provider_outcome": {"$exists": False},
                PROVIDER_FRESHNESS: {"$exists": False}}, {"$set": {
                    "provider_outcome": outcome, "provider_observed_at": observed_at,
                    "provider_recorded_at": recorded_at,
                    **policy_fields(freshness_policy, qualification_id=qualification)}})
            if result.acknowledged is not True or result.matched_count != 1:
                raise ValueError
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None
        self.require_owned(scope, confirmed_otp=True)
        return TvInputReceipt(intent_id, outcome)

    def otp_submit_receipt(self, scope):
        """Read factual metadata, never authorization to send/replay/activate."""
        intent_id = self._action(scope, "submit_otp")
        try:
            record = self._intents.find_one({"_id": intent_id}, {
                "schema": 1, "state": 1, "provider_outcome": 1, "provider_observed_at": 1})
            if record is None or "provider_outcome" not in record:
                return None
            moment = record.get("provider_observed_at")
            if (record.get("schema") != 1 or record.get("state") != "transport_acked"
                    or record.get("provider_outcome") not in _SUBMIT_OUTCOMES
                    or not isinstance(moment, datetime)):
                raise ValueError
            # BSON dates decode as naive UTC by default. This is factual
            # receipt inspection, not a fresh observation or permission to act.
            moment = moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment
            if moment.utcoffset() is None:
                raise ValueError
            return TvInputReceipt(intent_id, record["provider_outcome"])
        except Exception:
            raise TvJournalError("tv_input_provider_receipt_unavailable") from None
