"""One whole activation reservation, NEVER an executor or input permission.

The exclusive qualified caller still owns native/source proof and must repeat
current fences at actual input, retain uncertain runners and record real Open
before delivery. No runtime imports/enables this local foundation yet.
"""

import hashlib
import json
import threading
from copy import deepcopy
from dataclasses import dataclass, field

from bson import ObjectId
from pymongo.errors import DuplicateKeyError

from workers.jio_tv_activation_binding import _same, read_apps_activation
from workers.jio_tv_input_journal import TvInputJournal
from workers.jio_tv_request_handoff import _utc
from workers.jio_tv_receipt_freshness import REQUEST_FRESHNESS


class TvActivationIntentError(RuntimeError):
    def __init__(self, code="tv_activation_scope_invalid"):
        self.code = code
        super().__init__(code)


_DATES = ("updated_at", "lease_until", "tv_otp_requested_at", "tv_otp_request_recorded_at",
    "myjio_verified_at", "tv_verified_recorded_at", "otp_received_at", "customer_actions_closed_at")
_NAMES = ("_id", "state", "number_backend", "assigned_device_id", "tv_qualification_id",
    "cycle_number", "job_kind", "lease_owner", "device_fencing_token", "otp_generation",
    "otp_expiry_requeues", "target_app", "clear_app_data", "open_app", "attempts",
    "tv_apps_checkpoint", "otp_request_confirmed", "tv_otp_request_intent_id",
    "tv_otp_request_qualification_id", "tv_otp_request_ref", REQUEST_FRESHNESS, "tv_verified_intent_id",
    "customer_actions_closed_reason", "customer_cancel_refund_pending", "otp_idle_cleanup_pending",
    "otp_input_clear_pending", "otp_postcheck_pending", "number_verification_method", *_DATES)
_ABSENT = ("customer_cancelled_at", "customer_cancel_refunded_at", "customer_cancel_refund_retry_at",
    "otp_ciphertext", "otp_correction_ciphertext", "otp_verify_submit_started_at",
    "otp_verify_input_completed_at", "otp_submit_started_at")
_BLOCKED = ("same_mobile_reused_at", "tv_activation_step_at", "activation_delivery_done_at",
    "completed_at", "delivered_at", "recovery_state", "recovery_started_at", "recovery_deadline",
    "otp_idle_cleanup_done_at")
_ROW_KEYS = frozenset(("_id", "schema", "scope_schema", "action", "state", "job_id",
    "cycle_number", "device_id", "qualification_id", "owner", "fencing_token", "created_at", "job_snapshot"))


def _name(value):
    return type(value) is str and 1 <= len(value) <= 256


def _integer(value, minimum=0):
    return type(value) is int and value >= minimum


def _snapshot(journal, job):
    if (type(job) is not dict or job.get("state") != "ready_stb" or type(job.get("state")) is not str
            or not _name(job.get("lease_owner")) or not _integer(job.get("device_fencing_token"), 1)
            or any(name in job for name in _ABSENT)
            or any(job.get(name) is not None for name in _BLOCKED)):
        raise ValueError
    for name in ("customer_cancel_refund_pending", "otp_idle_cleanup_pending",
                 "otp_input_clear_pending", "otp_postcheck_pending"):
        if name in job and job[name] is not False:
            raise ValueError
    if (job.get("customer_actions_closed_reason") is not None
            and job["customer_actions_closed_reason"] not in {"otp_accepted", "verified_number"}):
        raise ValueError
    attempts = job.get("attempts", {})
    if (type(attempts) is not dict or not set(attempts) <= {"request_otp", "verify_otp", "stb"}
            or any(not _integer(value) for value in attempts.values())):
        raise ValueError
    for name in _DATES:
        if name in job:
            _utc(job[name], bson=True)
    if _utc(job.get("lease_until"), bson=True) <= _utc(journal._now()):
        raise ValueError
    evidence = read_apps_activation(journal, job)
    # Permitted null markers still have original presence. Completion compares
    # that presence exactly; dropping it would reject our own unchanged job
    # only after its completion write, leaving the unresolved lane held forever.
    return {**{name: deepcopy(job[name]) for name in (*_NAMES, *_BLOCKED) if name in job},
            "mobile_revision": evidence._metadata["activation_binding"]["mobile_revision"]}


def _comparable(metadata):
    # A renewal or customer-notice timestamp is not activation identity. Keep
    # both ORIGINAL values in history, but never treat a notification's generic
    # updated_at as owner/fence/number/receipt revocation. All semantic fields
    # and the separately checked live lease/deadlines remain mandatory.
    return {key: value for key, value in metadata.items() if key not in {"lease_until", "updated_at"}}


@dataclass(frozen=True)
class TvActivationScope:
    _metadata: dict = field(repr=False)

    @classmethod
    def from_job(cls, journal, job):
        try:
            if not isinstance(journal, TvInputJournal):
                raise TypeError
            return cls(_snapshot(journal, job))
        except Exception:  # noqa: BLE001 -- malformed history/storage must not expose private job data.
            raise TvActivationIntentError() from None

    @property
    def intent_id(self):
        def typed(value):
            return [type(value).__name__, str(value) if type(value) is ObjectId else value]
        identity = {name: typed(self._metadata.get(name)) for name in ("_id", "cycle_number")}
        encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(("tv-activation-v1:" + encoded).encode()).hexdigest()


@dataclass(frozen=True)
class TvActivationReservation:
    state: str
    _intent_id: str = field(repr=False)


class TvActivationIntent:
    def __init__(self, journal, *, guard):
        try:
            if not isinstance(journal, TvInputJournal) or not callable(guard):
                raise TypeError
            self._journal, self._guard = journal, guard
            self._jobs, self._leases, self._intents = journal._jobs, journal._leases, journal._intents
            self._lock, self._held = threading.Lock(), False
            self._index()
        except Exception:  # noqa: BLE001 -- sanitize collection/configuration failures.
            raise TvActivationIntentError("tv_activation_config_invalid") from None

    def _index(self):
        concern = self._intents.write_concern.document
        indexes = self._intents.index_information()
        lane = indexes.get("tv_one_uncertain_input_per_device", {})
        if (concern.get("w") != "majority" or concern.get("j") is not True
                or lane.get("key") != [("device_id", 1)] or lane.get("unique") is not True
                or lane.get("partialFilterExpression") != {"state": "intent"}
                or any(option in lane for option in ("collation", "sparse"))
                or any("expireAfterSeconds" in value for value in indexes.values())):
            raise TvActivationIntentError("tv_activation_config_invalid")

    def _external(self):
        try:
            approved = self._guard()
            if approved is not None and approved is not True:
                raise ValueError
        except Exception:  # noqa: BLE001 -- external owner callback text is private.
            raise TvActivationIntentError("tv_activation_unowned") from None

    def require_owned(self, scope):
        try:
            if not isinstance(scope, TvActivationScope) or type(scope._metadata) is not dict:
                raise ValueError
            # Refreshable does not mean unvalidated: caller-constructed frozen
            # dataclasses may still carry a mutated nested deadline value.
            _utc(scope._metadata.get("lease_until"), bson=True)
            for _ in range(2):
                self._external()
                current = self._jobs.find_one({"_id": scope._metadata["_id"]})
                # This revalidates consumed-OTP history and the real mobile
                # revision, but persists neither ciphertext nor raw payload.
                metadata = _snapshot(self._journal, current)
                if not _same(_comparable(metadata), _comparable(scope._metadata)):
                    raise ValueError
                lease = self._leases.find_one({"_id": metadata["assigned_device_id"]})
                now = _utc(self._journal._now())
                if (type(lease) is not dict
                        or not _same(lease.get("owner"), metadata["lease_owner"])
                        or not _same(lease.get("fencing_token"), metadata["device_fencing_token"])
                        or _utc(lease.get("lease_until"), bson=True) <= now
                        or _utc(metadata["lease_until"], bson=True) <= now):
                    raise ValueError
            return True
        except TvActivationIntentError:
            raise
        except Exception:  # noqa: BLE001 -- all native/storage details stay behind the fixed HOLD code.
            raise TvActivationIntentError("tv_activation_scope_lost") from None

    def read(self, scope):
        """Exact saved reservation only; no live guard, renewal, write or grant."""
        try:
            if not isinstance(scope, TvActivationScope):
                raise TypeError
            row = self._intents.find_one({"_id": scope.intent_id})
            if row is None:
                return None
            expected = {"_id": scope.intent_id, "schema": 1, "scope_schema": 4,
                "action": "activate_app", "state": "intent", "job_id": scope._metadata["_id"],
                "cycle_number": scope._metadata.get("cycle_number"),
                "device_id": scope._metadata["assigned_device_id"],
                "qualification_id": scope._metadata["tv_qualification_id"],
                "owner": scope._metadata["lease_owner"], "fencing_token": scope._metadata["device_fencing_token"]}
            snapshot = row.get("job_snapshot")
            if (type(row) is not dict or set(row) != _ROW_KEYS or type(snapshot) is not dict
                    or not _same(_comparable(snapshot), _comparable(scope._metadata))
                    or any(not _same(row.get(key), value) for key, value in expected.items())
                    or _utc(row.get("created_at"), bson=True) > _utc(self._journal._now())):
                raise ValueError
            _utc(snapshot.get("lease_until"), bson=True)
            return TvActivationReservation("reserved_history", scope.intent_id)
        except Exception:  # noqa: BLE001 -- no persisted private metadata in malformed receipt errors.
            raise TvActivationIntentError("tv_activation_history_invalid") from None

    def reserve(self, scope):
        if not self._lock.acquire(blocking=False):
            raise TvActivationIntentError("tv_activation_busy")
        try:
            if self._held:
                raise TvActivationIntentError("tv_activation_held")
            if not isinstance(scope, TvActivationScope):
                raise TvActivationIntentError()
            # Any existing state, malformed or valid, denies a NEW attempt.
            if self._intents.find_one({"_id": scope.intent_id}) is not None:
                raise TvActivationIntentError("tv_activation_already_reserved")
            self.require_owned(scope)
            self._index()
            self.require_owned(scope)
            metadata = scope._metadata
            row = {"_id": scope.intent_id, "schema": 1, "scope_schema": 4,
                "action": "activate_app", "state": "intent", "job_id": metadata["_id"],
                "cycle_number": metadata.get("cycle_number"), "device_id": metadata["assigned_device_id"],
                "qualification_id": metadata["tv_qualification_id"], "owner": metadata["lease_owner"],
                "fencing_token": metadata["device_fencing_token"], "created_at": _utc(self._journal._now()),
                "job_snapshot": deepcopy(metadata)}
            self._held = True
            try:
                result = self._intents.insert_one(row)
                if result.acknowledged is not True:
                    raise ValueError
            except DuplicateKeyError:
                raise TvActivationIntentError("tv_activation_already_reserved") from None
            except Exception:  # noqa: BLE001 -- ambiguous storage ACK must HOLD without retry/details.
                raise TvActivationIntentError("tv_activation_write_uncertain") from None
            self.require_owned(scope)
            if self.read(scope) is None:
                raise TvActivationIntentError("tv_activation_write_uncertain")
            # Reading the stored receipt can itself block or race cancellation.
            # A saved fact must not lend its earlier owner check to a new grant.
            self.require_owned(scope)
            return TvActivationReservation("reserved", scope.intent_id)
        except TvActivationIntentError:
            raise
        except Exception:  # noqa: BLE001 -- preserve private storage/metadata behind fixed uncertainty.
            raise TvActivationIntentError("tv_activation_write_uncertain") from None
        finally:
            self._lock.release()
