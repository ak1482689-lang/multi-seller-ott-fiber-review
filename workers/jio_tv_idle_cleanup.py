"""Secret-free one-shot cleanup of an already observed terminal warm editor.

No native caller, exit/navigation route, lease acquisition or queue is provided.
The caller retains the qualified exclusive physical lane, including while a
finite uncertain transport drains. Metadata CAS cannot make hardware atomic
with another collection or a newly arriving job.
"""
import asyncio
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
import hashlib
import json
import math
import re
import threading
from typing import Callable

from bson import ObjectId
from pymongo import ReturnDocument
from pymongo.write_concern import WriteConcern

from utils.jio_customer_controls import idle_cleanup_busy_filter
from workers.jio_tv_input import InputReceipt, TvKeyTransport, compile_key_batch
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_keypad import plan_clear
from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvSceneCursor, TvNumberNavigator
from workers.jio_tv_otp_outcome import _BLOCKED, _policy_snapshot, _valid_marker
from workers.jio_tv_request_handoff import _utc
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_resend_handoff import _CONSENT_KEYS
from workers.jio_tv_receipt_freshness import policy_fields, recording_limit


class TvCleanupError(RuntimeError):
    def __init__(self, code="tv_cleanup_held"):
        self.code = code
        super().__init__(code)


_STATES = frozenset(("awaiting_customer_resend", "manual_review", "cancelled"))
_DATE_FIELDS = ("updated_at", "otp_idle_cleanup_done_at", "customer_cancelled_at",
    "customer_action_deadline_at", "otp_expires_at", "tv_otp_requested_at", "tv_otp_request_recorded_at",
    "otp_submit_started_at", "otp_verify_submit_started_at", "otp_verify_input_completed_at",
    "otp_accepted_at", "otp_received_at", "customer_actions_closed_at")
_BOOL_FIELDS = ("otp_idle_cleanup_pending", "otp_request_confirmed", "customer_cancel_refund_pending")
_META_FIELDS = ("_id", "state", "number_backend", "assigned_device_id", "tv_qualification_id",
    "cycle_number", "job_kind", "otp_generation", "otp_expiry_requeues", *_DATE_FIELDS, *_BOOL_FIELDS,
    "customer_actions_closed_reason", "tv_otp_request_intent_id", "tv_otp_request_qualification_id",
    "tv_otp_request_ref", "tv_resend_authorization", "tv_otp_outcome", "attempts", *_BLOCKED)
_RECORD_KEYS = frozenset(("_id", "schema", "scope_schema", "action", "state", "job_id",
    "cycle_number", "job_kind", "otp_generation", "otp_expiry_requeues", "device_id",
    "qualification_id", "owner", "fencing_token", "created_at", "job_snapshot"))
_ACCEPTED_KEYS = frozenset(("provider_outcome", "provider_observed_at", "provider_recorded_at"))
_FRESHNESS = 'cleanup_freshness'


def _name(value, maximum=256):
    return type(value) is str and 1 <= len(value) <= maximum


def _integer(value, minimum=0):
    return type(value) is int and value >= minimum


def _digest(value):
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _metadata(job):
    """Copy only known, independently validated metadata; never raw payloads."""
    if (type(job) is not dict or not (_name(job.get("_id")) or type(job.get("_id")) is ObjectId)
            or job.get("state") not in _STATES or job.get("number_backend") != "tv"
            or not _name(job.get("assigned_device_id")) or not _name(job.get("tv_qualification_id"), 160)
            or not _integer(job.get("otp_generation"))
            or not _integer(job.get("otp_expiry_requeues", 0))
            or (job.get("cycle_number") is not None and not _integer(job["cycle_number"]))
            or (job.get("job_kind") is not None and not _name(job["job_kind"]))
            or any(job.get(key) is not None for key in _BLOCKED)):
        raise ValueError
    for key in _DATE_FIELDS:
        if key in job and job[key] is not None:
            _utc(job[key], bson=True)
    for key in _BOOL_FIELDS:
        if key in job and job[key] is not None and type(job[key]) is not bool:
            raise ValueError
    if (job.get("customer_actions_closed_reason") is not None
            and job["customer_actions_closed_reason"] not in {"otp_accepted", "verified_number"}):
        raise ValueError
    if "tv_otp_request_intent_id" in job and not _digest(job["tv_otp_request_intent_id"]):
        raise ValueError
    if ("tv_otp_request_qualification_id" in job
            and job["tv_otp_request_qualification_id"] != job["tv_qualification_id"]):
        raise ValueError
    if "tv_otp_request_ref" in job:
        reference = TvOtpRequestRef.from_metadata(job["tv_otp_request_ref"])
        if (reference.intent_id != job.get("tv_otp_request_intent_id")
                or reference.otp_generation + 1 != job["otp_generation"]):
            raise ValueError
    if "tv_resend_authorization" in job:
        marker = job["tv_resend_authorization"]
        if (type(marker) is not dict or set(marker) != _CONSENT_KEYS
                or not _integer(marker["schema"]) or marker["schema"] != 1
                or not _integer(marker["otp_generation"])
                or not _integer(marker["otp_expiry_requeues"]) or marker["otp_expiry_requeues"] != 1):
            raise ValueError
        parent = TvOtpRequestRef.from_metadata(marker["parent_request"])
        if (parent.action != "generate_otp" or parent.otp_expiry_requeues != 0
                or parent.otp_generation + 1 != marker["otp_generation"]
                or _utc(marker["requested_at"], bson=True)
                    >= _utc(marker["customer_action_deadline_at"], bson=True)):
            raise ValueError
    if "tv_otp_outcome" in job:
        marker = job["tv_otp_outcome"]
        if (type(marker) is not dict or not _valid_marker(marker, _utc(marker.get("committed_at"), bson=True))
                or marker["device_id"] != job["assigned_device_id"]
                or marker["qualification_id"] != job["tv_qualification_id"]):
            raise ValueError
    if "attempts" in job:
        attempts = job["attempts"]
        if (type(attempts) is not dict or not set(attempts) <= {"request_otp", "verify_otp", "stb"}
                or any(not _integer(value) for value in attempts.values())):
            raise ValueError
    return {key: deepcopy(job[key]) for key in _META_FIELDS if key in job}


def _query(metadata):
    query = {}
    def add(container, name, path):
        query[path] = _policy_snapshot(container, name)
        if type(container.get(name)) is ObjectId:
            query[path]["$type"] = "objectId"
        if type(container.get(name)) is dict:
            for leaf in container[name]:
                add(container[name], leaf, path + "." + leaf)
    for name in _META_FIELDS:
        add(metadata, name, name)
    return query


def _intent_id(metadata):
    def typed(value):
        return [type(value).__name__, str(value) if type(value) is ObjectId else value]
    identity = {key: typed(metadata.get(key, 0 if key == "otp_expiry_requeues" else None))
        for key in ("_id", "cycle_number", "job_kind", "otp_generation", "otp_expiry_requeues")}
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(("tv-cleanup-v1:" + encoded).encode()).hexdigest()


def _pending(metadata):
    return (metadata.get("otp_idle_cleanup_pending") is True
        or (metadata["state"] == "cancelled" and "otp_idle_cleanup_pending" not in metadata
            and metadata.get("otp_request_confirmed") is True))


@dataclass(frozen=True)
class TvCleanupScope:
    _metadata: dict = field(repr=False)
    _owner: str = field(repr=False)
    _fencing_token: int = field(repr=False)

    @classmethod
    def from_job(cls, job, *, owner, fencing_token):
        try:
            metadata = _metadata(job)
            if not _name(owner) or not _integer(fencing_token, 1):
                raise ValueError
            if _pending(metadata):
                if metadata.get("otp_idle_cleanup_done_at") is not None:
                    raise ValueError
            elif not (metadata.get("otp_idle_cleanup_pending") is False
                    and isinstance(metadata.get("otp_idle_cleanup_done_at"), datetime)):
                raise ValueError
            return cls(metadata, owner, fencing_token)
        except Exception:
            raise TvCleanupError("tv_cleanup_scope_invalid") from None


@dataclass(frozen=True)
class TvCleanupPorts:
    transport: TvKeyTransport = field(repr=False)
    points: dict = field(repr=False)
    observe_scene: Callable = field(repr=False)
    guard: Callable = field(repr=False)
    clock: Callable = field(repr=False)
    utc_clock: Callable = field(repr=False)
    source_session: str = field(repr=False)
    source_uuid: str = field(repr=False)
    phone_session: str = field(repr=False)
    context: str = field(repr=False)
    qualification_id: str = field(repr=False)
    freshness_policy:object=field(default=None,repr=False)
    remote:object=field(default=None,repr=False)
    refresh_dispatch:bool=False
    prepare_scene_observation:object=field(default=None,repr=False)
    phone_from_scene:object=field(default=None,repr=False)


@dataclass(frozen=True)
class TvCleanupReceipt:
    state: str


class TvIdleCleanup:
    """One finite local cleanup; durable receipt is never future input authority."""

    def __init__(self, journal, *, ports):
        try:
            if (not isinstance(journal, TvInputJournal) or not isinstance(ports, TvCleanupPorts)
                    or not isinstance(ports.transport, TvKeyTransport)
                    or any(not callable(getattr(ports, key)) for key in ("observe_scene", "guard", "clock", "utc_clock"))
                    or (ports.remote is not None and not callable(ports.remote))
                    or (ports.prepare_scene_observation is None)!=(ports.phone_from_scene is None)
                    or (ports.prepare_scene_observation is not None and
                        (not callable(ports.prepare_scene_observation) or not callable(ports.phone_from_scene)))
                    or type(ports.refresh_dispatch) is not bool
                    or any(not _name(getattr(ports, key), 160) for key in (
                        "source_session", "source_uuid", "phone_session", "context", "qualification_id"))):
                raise ValueError
            compile_key_batch(("OK",), ports.points)
            from workers.jio_tv_freshness import qualified_freshness
            qualified_freshness(ports.freshness_policy,ports.qualification_id)
            self._ports = replace(ports, points={key: tuple(value) for key, value in ports.points.items()})
            self._jobs = journal._jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
            # The existing journal already owns the dedicated majority+j
            # collection and uncertain-device index; do not invent another.
            self._intents = journal._intents
            self._leases, self._scope = journal._leases, None
            self._lock, self._held = threading.Lock(), False
            self._cursor = TvSceneCursor(observe=self._input_scene, guard=self._owned,
                source_session=ports.source_session, source_uuid=ports.source_uuid,
                phone_session=ports.phone_session, context=ports.context, clock=ports.clock,
                freshness_policy=ports.freshness_policy)
            self._index()
        except Exception:
            raise TvCleanupError("tv_cleanup_config_invalid") from None

    def _index(self):
        concern = self._intents.write_concern.document
        if concern.get("w") != "majority" or concern.get("j") is not True:
            raise ValueError
        inventory = self._intents.index_information()
        index = inventory.get("tv_one_uncertain_input_per_device", {})
        if (index.get("key") != [("device_id", 1)] or index.get("unique") is not True
                or index.get("partialFilterExpression") != {"state": "intent"}
                or any("expireAfterSeconds" in value for value in inventory.values())
                or any(key in index for key in ("collation", "sparse"))):
            raise ValueError

    def _now(self):
        value = self._ports.clock()
        if type(value) not in {int, float} or not math.isfinite(value):
            raise TvCleanupError("tv_cleanup_stale")
        return value

    def _external(self):
        value = self._ports.guard()
        if value is not None and value is not True:
            raise TvCleanupError("tv_cleanup_unowned")

    def _input_scene(self,*,after):
        ports=self._ports
        if ports.prepare_scene_observation is not None:
            if ports.prepare_scene_observation() is not True:
                raise TvCleanupError('tv_cleanup_unowned')
        value=ports.observe_scene(after=after)
        if ports.phone_from_scene is not None:ports.phone_from_scene(value)
        return value

    def _owned(self):
        scope = self._scope
        if not _pending(scope._metadata):
            raise TvCleanupError("tv_cleanup_scope_lost")
        for _ in range(2):
            self._external()
            now = _utc(self._ports.utc_clock())
            current = self._jobs.find_one(_query(scope._metadata), {"_id": 1})
            lease = self._leases.find_one({"_id": scope._metadata["assigned_device_id"],
                "owner": scope._owner, "fencing_token": {"$eq": scope._fencing_token, "$type": "int",
                    "$not": {"$type": "array"}}, "lease_until": {"$type": "date", "$gt": now}})
            busy = self._jobs.find_one(idle_cleanup_busy_filter(now), {"_id": 1})
            fresh_now = _utc(self._ports.utc_clock())
            if (current is None or lease is None or busy is not None
                    or type(lease.get("owner")) is not str or lease["owner"] != scope._owner
                    or type(lease.get("fencing_token")) is not int
                    or _utc(lease.get("lease_until"), bson=True) <= fresh_now):
                raise TvCleanupError("tv_cleanup_scope_lost")

    def _read(self, after, *, blank=False):
        value = self._cursor._read(after)
        return self._editor_position(value, after, blank=blank)

    @staticmethod
    def _registered_profile(value):
        if (value.native.page,value.native.focus)!=('myjio_profile','registered_mobile'):
            return False
        # Reuse the original exact Profile parser/validation, not a generic
        # popup OK or a tap ACK relabelled as an editor checkpoint.
        TvNumberNavigator.existing_entry(value)
        return True

    def _open_profile_editor(self,value,after):
        # The existing cleanup read already observed Profile after Back.
        # Hand that SAME paired frame to the existing Profile -> editor
        # navigator; no extra Profile acquisition or Home/app restart.
        first=[value]
        def observe(*,after):
            return first.pop()if first else self._input_scene(after=after)
        p=self._ports
        navigator=TvNumberNavigator(remote=p.remote,observe=observe,guard=self._owned,
            source_session=p.source_session,source_uuid=p.source_uuid,
            phone_session=p.phone_session,context=p.context,clock=p.clock,
            freshness_policy=p.freshness_policy,refresh_dispatch=p.refresh_dispatch)
        return navigator.open(after=after,expected_entry=value.native)

    @staticmethod
    def _editor_position(value, after, *, blank=False):
        editor = value.editor
        match = re.fullmatch(r"keypad:(0|[1-9]|10)", editor.focus) if type(editor.focus) is str else None
        if (value.phone_before.started_at <= after or value.native != TvLocation()
                or editor.page != "number" or editor.outcome not in {"unknown", "session_missing"} or editor.tv_keyboard is not False
                or match is None or type(editor.entry_digits) is not str
                or re.fullmatch(r"[0-9]{0,10}", editor.entry_digits) is None
                or (blank and (editor.entry_digits != "" or editor.focus != "keypad:0"))):
            raise TvCleanupError("tv_cleanup_editor_unconfirmed")
        return value, int(match[1])

    def _record(self, row, scope):
        """Validate original immutable receipt metadata, independent of live lease."""
        if type(row) is not dict or not _RECORD_KEYS <= set(row):
            raise ValueError
        optional = set(row) - _RECORD_KEYS
        if not optional <= {"transport_acked_at", *_ACCEPTED_KEYS, _FRESHNESS}:
            raise ValueError
        snapshot = row["job_snapshot"]
        if type(snapshot) is not dict or not set(snapshot) <= set(_META_FIELDS):
            raise ValueError
        original = TvCleanupScope.from_job(snapshot, owner=row["owner"], fencing_token=row["fencing_token"])
        if not _pending(original._metadata) or _query(original._metadata) != _query(snapshot):
            raise ValueError
        expected = {"_id": _intent_id(original._metadata), "schema": 1, "scope_schema": 3,
            "action": "cleanup_mobile", "job_id": original._metadata["_id"],
            "cycle_number": original._metadata.get("cycle_number"), "job_kind": original._metadata.get("job_kind"),
            "otp_generation": original._metadata["otp_generation"],
            "otp_expiry_requeues": original._metadata.get("otp_expiry_requeues", 0),
            "device_id": original._metadata["assigned_device_id"],
            "qualification_id": original._metadata["tv_qualification_id"]}
        if (any(type(row[key]) is not type(value) or row[key] != value for key, value in expected.items())
                or row["_id"] != _intent_id(scope._metadata)
                or row["device_id"] != scope._metadata["assigned_device_id"]
                or row["qualification_id"] != scope._metadata["tv_qualification_id"]):
            raise ValueError
        now = _utc(self._ports.utc_clock())
        limit = recording_limit(row,qualification_id=row['qualification_id'],field=_FRESHNESS)
        created = _utc(row["created_at"], bson=True)
        if created > now or row["state"] not in {"intent", "transport_acked"}:
            raise ValueError
        if row["state"] == "intent":
            if optional - {_FRESHNESS}:
                raise ValueError
            return original._metadata, None
        acked = _utc(row["transport_acked_at"], bson=True)
        if not created <= acked <= now:
            raise ValueError
        if not optional & _ACCEPTED_KEYS:
            return original._metadata, None
        if not _ACCEPTED_KEYS <= optional or row["provider_outcome"] != "number_blank":
            raise ValueError
        observed = _utc(row["provider_observed_at"], bson=True)
        recorded = _utc(row["provider_recorded_at"], bson=True)
        if not acked <= observed <= recorded <= now or (recorded - observed).total_seconds() > limit:
            raise ValueError
        return original._metadata, recorded

    def _row_query(self, row):
        query = {}
        def add(container, key, path):
            query[path] = _policy_snapshot(container, key)
            if type(container.get(key)) is ObjectId:
                query[path]["$type"] = "objectId"
            if type(container.get(key)) is dict:
                for leaf in container[key]:
                    add(container[key], leaf, path + "." + leaf)
        for key in _RECORD_KEYS | {"transport_acked_at", _FRESHNESS} | _ACCEPTED_KEYS:
            add(row, key, key)
        return query

    def _already(self, original, recorded):
        completed = {**original, "otp_idle_cleanup_pending": False, "otp_idle_cleanup_done_at": recorded}
        return self._jobs.find_one(_query(completed), {"_id": 1}) is not None

    def _ack(self, row):
        self._owned()
        now = _utc(self._ports.utc_clock())
        result = self._intents.update_one(self._row_query(row),
            {"$set": {"state": "transport_acked", "transport_acked_at": now}})
        if result.acknowledged is not True or result.matched_count != 1:
            raise TvCleanupError("tv_cleanup_write_uncertain")
        return {**row, "state": "transport_acked", "transport_acked_at": now}

    def _accept(self, row, blank):
        now, utc = self._now(), _utc(self._ports.utc_clock())
        observed = utc - timedelta(seconds=now - blank.observed_at)
        self._owned()
        self._cursor._recent(blank)
        recorded = _utc(self._ports.utc_clock())
        limit = recording_limit(row,qualification_id=row['qualification_id'],field=_FRESHNESS)
        if not 0 <= (recorded - observed).total_seconds() <= limit:
            raise TvCleanupError("tv_cleanup_stale")
        result = self._intents.update_one(self._row_query(row), {"$set": {
            "provider_outcome": "number_blank", "provider_observed_at": observed, "provider_recorded_at": recorded}})
        if result.acknowledged is not True or result.matched_count != 1:
            raise TvCleanupError("tv_cleanup_write_uncertain")
        return recorded

    def _promote(self, original, recorded, blank):
        self._owned()
        self._cursor._recent(blank)
        try:
            saved = self._jobs.find_one_and_update(_query(original), {"$set": {
                "otp_idle_cleanup_pending": False, "otp_idle_cleanup_done_at": recorded}},
                return_document=ReturnDocument.AFTER)
        except Exception:
            raise TvCleanupError("tv_cleanup_write_uncertain") from None
        if saved is None or not self._already(original, recorded):
            raise TvCleanupError("tv_cleanup_scope_lost")
        self._external()
        return TvCleanupReceipt("applied")

    def run(self, scope, *, after):
        if not self._lock.acquire(blocking=False):
            raise TvCleanupError("tv_cleanup_busy")
        try:
            if self._held:
                raise TvCleanupError("tv_cleanup_held")
            if not isinstance(scope, TvCleanupScope):
                raise ValueError
            # Revalidate even caller-supplied dataclass instances. Never turn a
            # mutable source job or unvalidated retained dictionary into scope.
            validated = TvCleanupScope.from_job(scope._metadata, owner=scope._owner, fencing_token=scope._fencing_token)
            self._scope = validated
            if self._scope._metadata["tv_qualification_id"] != self._ports.qualification_id:
                raise ValueError
            self._external()
            identity = _intent_id(self._scope._metadata)
            row = self._intents.find_one({"_id": identity})
            if row is not None:
                original, recorded = self._record(row, self._scope)
                if recorded is None:
                    if (row['state'] != 'transport_acked'
                            or row['owner'] != self._scope._owner
                            or row['fencing_token'] != self._scope._fencing_token
                            or _query(self._scope._metadata) != _query(original)):
                        raise TvCleanupError("tv_cleanup_attempt_unresolved")
                    # The original finite clear already has a durable ACK;
                    # only its post-ACK read was lost. Under the SAME owner,
                    # fence and terminal revision, obtain one NEW exact blank
                    # proof and commit it. Never send another clear/navigation
                    # key, reconstruct an ACK, or accept an unresolved intent.
                    self._owned()
                    if type(after) not in {int,float} or not math.isfinite(after) or after > self._now():
                        raise ValueError
                    blank, _ = self._read(after, blank=True)
                    recorded = self._accept(row, blank)
                    return self._promote(original, recorded, blank)
                expected_scope = {**original, "otp_idle_cleanup_pending": False,
                    "otp_idle_cleanup_done_at": recorded}
                if (_query(self._scope._metadata) != _query(original)
                        and _query(self._scope._metadata) != _query(expected_scope)):
                    raise ValueError
                if self._already(original, recorded):
                    self._external()
                    return TvCleanupReceipt("already_applied")
                if _query(self._scope._metadata) != _query(original):
                    raise ValueError
                self._owned()
                if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                    raise ValueError
                blank, _ = self._read(after, blank=True)
                return self._promote(original, recorded, blank)
            self._owned()
            if type(after) not in {int, float} or not math.isfinite(after) or after > self._now():
                raise ValueError
            # Validate the actual terminal screen BEFORE reserving any input.
            # A terminal OTP editor returns once with Back. A fully observed
            # number stranded on Generate moves UP once to the keypad. Both
            # inputs are covered by this SAME cleanup intent; never press OK,
            # Submit/Generate/Resend or replay an unresolved cleanup.
            initial = (self._cursor._read_confirmation(after)
                if self._ports.prepare_scene_observation is not None else self._cursor._read(after))
            returning = (initial.native == TvLocation() and initial.editor.page == 'otp'
                and initial.editor.tv_keyboard is False and callable(self._ports.remote))
            leaving_generate = (initial.native == TvLocation()
                and (initial.editor.page, initial.editor.focus) == ('number', 'generate')
                and initial.editor.outcome in {'unknown', 'session_missing'}
                and initial.editor.tv_keyboard is False
                and type(initial.editor.entry_digits) is str
                and re.fullmatch(r'[0-9]{10}', initial.editor.entry_digits) is not None
                and callable(self._ports.remote))
            reopening = callable(self._ports.remote)and self._registered_profile(initial)
            if not returning and not leaving_generate and not reopening:
                # The same fresh paired read above already contains the
                # complete field/focus. A second identical acquisition here
                # added another phone startup without proving anything new.
                # before_dispatch still rechecks freshness/current ownership
                # and, on the qualified refresh path, obtains its own scene.
                initial, position = self._editor_position(initial, after)
                if initial.editor.entry_digits == "" and position != 0:
                    raise TvCleanupError("tv_cleanup_editor_unconfirmed")
            self._index()
            self._owned()
            row = {"_id": identity, "schema": 1, "scope_schema": 3, "action": "cleanup_mobile", "state": "intent",
                "job_id": self._scope._metadata["_id"], "cycle_number": self._scope._metadata.get("cycle_number"),
                "job_kind": self._scope._metadata.get("job_kind"),
                "otp_generation": self._scope._metadata["otp_generation"],
                "otp_expiry_requeues": self._scope._metadata.get("otp_expiry_requeues", 0),
                "device_id": self._scope._metadata["assigned_device_id"],
                "qualification_id": self._scope._metadata["tv_qualification_id"],
                "owner": self._scope._owner, "fencing_token": self._scope._fencing_token,
                "created_at": _utc(self._ports.utc_clock()), "job_snapshot": deepcopy(self._scope._metadata),
                **policy_fields(self._ports.freshness_policy,qualification_id=self._ports.qualification_id,field=_FRESHNESS)}
            result = self._intents.insert_one(row)
            if result.acknowledged is not True:
                raise TvCleanupError("tv_cleanup_write_uncertain")
            self._owned()
            if returning or leaving_generate:
                def before_back():
                    nonlocal initial
                    self._owned()
                    if self._ports.prepare_scene_observation is not None:
                        now=self._now()
                        if now>=initial.observed_at and now-initial.phone_before.started_at>self._cursor._max_age:
                            fresh=self._cursor._read(now)
                            if self._cursor._view_signature(fresh)!=self._cursor._view_signature(initial):
                                raise TvCleanupError('tv_cleanup_editor_unconfirmed')
                            initial=fresh
                    self._cursor._recent(initial)
                    return True
                decision = self._ports.remote('BACK' if returning else 'UP',before_dispatch=before_back)
                if decision is not None and decision is not True:
                    raise TvCleanupError('tv_cleanup_input_uncertain')
                after_return=self._now()
                initial=self._cursor._read(after_return)
                if returning and self._registered_profile(initial):
                    initial=self._open_profile_editor(initial,after_return)
                initial,position=self._editor_position(initial,after_return)
                if initial.editor.entry_digits == '' and position != 0:
                    raise TvCleanupError('tv_cleanup_editor_unconfirmed')
            elif reopening:
                initial=self._open_profile_editor(initial,after)
                initial,position=self._editor_position(initial,after)
            plan = plan_clear(position, len(initial.editor.entry_digits))
            def before_dispatch():
                nonlocal initial
                self._owned()
                if self._ports.refresh_dispatch:
                    fresh, new_position = self._read(self._now())
                    if (fresh.editor.entry_digits != initial.editor.entry_digits or new_position != position):
                        raise TvCleanupError('tv_cleanup_editor_unconfirmed')
                    initial = fresh
                self._cursor._recent(initial)
                return True
            before_dispatch()
            if plan.keys:
                receipt = self._ports.transport.send(plan.keys, self._ports.points, before_dispatch=before_dispatch)
                if (not isinstance(receipt, InputReceipt) or receipt.acknowledged is not True
                        or type(receipt.tap_count) is not int or receipt.tap_count != len(plan.keys)
                        or type(receipt.completed_at) not in {int, float} or not math.isfinite(receipt.completed_at)
                        or not initial.observed_at <= receipt.completed_at <= self._now()):
                    raise TvCleanupError("tv_cleanup_input_uncertain")
            row = self._ack(row)
            # ACK/database work cannot lend its old observation to acceptance.
            blank, _ = self._read(self._now(), blank=True)
            recorded = self._accept(row, blank)
            return self._promote(self._scope._metadata, recorded, blank)
        except asyncio.CancelledError:
            raise
        except TvCleanupError:
            raise
        except Exception:
            raise TvCleanupError("tv_cleanup_held") from None
        finally:
            self._held = True
            self._scope = None
            self._lock.release()
