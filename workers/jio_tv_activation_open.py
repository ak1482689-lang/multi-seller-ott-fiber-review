"""Durable actual-Open callback, NOT an executor, input grant or factory.

The trusted phase caller invokes record_open only from the existing worker's
post-native-ACK callback, and must retain/drain its exclusive device ownership.
Recovering a factual receipt never binds a new executing phase or replays Open.
"""

import math
import threading
from copy import deepcopy
from dataclasses import dataclass
from datetime import timedelta

from bson import ObjectId
from pymongo.write_concern import WriteConcern

from workers.jio_otp_outcome_policy import OTP_CORRECTION_PHASE_FIELDS
from workers.jio_tv_activation_binding import _APPS, _digest, _same
from workers.jio_tv_activation_intent import (
    _ABSENT,
    _BLOCKED,
    _NAMES,
    _ROW_KEYS,
    TvActivationIntent,
    TvActivationScope,
    _comparable,
    _integer,
    _name,
    _snapshot,
)
from workers.jio_tv_async_owner import TvAsyncOwner
from workers.jio_tv_request_handoff import _snapshot as _field
from workers.jio_tv_request_handoff import _utc


class TvActivationOpenError(RuntimeError):
    def __init__(self, code="tv_activation_open_scope_lost"):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class TvActivationOpenReceipt:
    state: str


_PROMOTED = ("tv_activation_step_at", "tv_activation_intent_id", "tv_cleanup_state")
_DELIVERY = ("activation_delivery_done_at", "activation_delivery_cycle")
_COMPLETION_UNSET = ("mobile_ciphertext", "otp_ciphertext", *OTP_CORRECTION_PHASE_FIELDS,
    "lease_owner", "lease_until", "next_attempt_at", "failure_code", "failure_message",
    "recovery_state", "recovery_started_at", "recovery_deadline")
_COMPLETED = ("completed_at", "tv_cleanup_failure_code", "bot_handled_at", "purge_at")


def _stored_time(value):
    moment = _utc(value)
    # BSON's actual UTC precision. Normalize ONCE at acquisition, not on later
    # reads or by replacing a saved fact with a newer wall-clock time.
    return moment.replace(microsecond=moment.microsecond // 1000 * 1000)


def _typed_fields(document, names=None, prefix=""):
    # Mongo compares numeric values across BSON numeric types, including values
    # nested in otherwise equal objects. Keep object equality/keysets AND exact
    # scalar type predicates at every known leaf, not just the outer object.
    query = {}
    for name in document if names is None else names:
        if type(name) is not str or "." in name or name.startswith("$"):
            raise TvActivationOpenError()
        path = prefix + name
        query[path] = _field(document, name)
        if name in document and type(document[name]) is dict:
            query.update(_typed_fields(document[name], prefix=path + "."))
    return query


class TvActivationOpenCommitter:
    def __init__(self, journal, *, guard, owner=None, coalesced_ownership_reads=False):
        try:
            if owner is not None and type(owner) is not TvAsyncOwner:
                raise TypeError
            if type(coalesced_ownership_reads)is not bool:raise TypeError
            self._intent = TvActivationIntent(journal, guard=guard)
            self._journal, self._guard = journal, guard
            self._owner = owner
            self._intents = self._intent._intents
            self._leases = self._intent._leases
            self._jobs = journal._jobs.with_options(write_concern=WriteConcern(w="majority", j=True))
            self._scope, self._attempted, self._opened = None, False, False
            self._completion_attempted = False
            self._lock = threading.Lock()
            from workers.jio_tv_activation_guard_read import TvActivationGuardRead
            self._owned_read=TvActivationGuardRead(journal)if coalesced_ownership_reads else None
            self._owned_seal=(self._journal,self._jobs,self._intents,self._leases,self._guard,self._owner,self._owned_read)
        except Exception:  # noqa: BLE001 -- storage/configuration details are private.
            raise TvActivationOpenError("tv_activation_open_config_invalid") from None

    def _external(self):
        approved = self._guard()
        if approved is not None and approved is not True:
            raise TvActivationOpenError()

    def _load(self, scope, *, required=False, completion=False, history=None):
        """Read exact original phase plus explicitly typed factual Open receipt."""
        if type(scope) is not TvActivationScope or type(scope._metadata) is not dict:
            raise TvActivationOpenError()
        source=self._intents
        if history is not None:
            from workers.jio_tv_activation_guard_read import _History
            if(type(history)is not _History or history._source is not self._journal
                    or history._clock is not self._journal._clock):raise TvActivationOpenError()
            source=history._intents
        row = source.find_one({"_id": scope.intent_id})
        keys = set(row) if type(row) is dict else set()
        extra = {"open_receipt", "completion_receipt", "completed_at"} if completion else {"open_receipt"}
        if type(row) is not dict or not _ROW_KEYS <= keys or not keys <= _ROW_KEYS | extra:
            raise TvActivationOpenError("tv_activation_open_history_invalid")
        meta = scope._metadata
        expected = {"_id": scope.intent_id, "schema": 1, "scope_schema": 4,
            "action": "activate_app", "job_id": meta["_id"],
            "cycle_number": meta.get("cycle_number"), "device_id": meta["assigned_device_id"],
            "qualification_id": meta["tv_qualification_id"], "owner": meta["lease_owner"],
            "fencing_token": meta["device_fencing_token"]}
        snapshot = row.get("job_snapshot")
        now = _utc(self._journal._now())
        if (not (type(row.get("state")) is str and row["state"] in (
                    {"intent", "completed"} if completion else {"intent"}))
                or type(snapshot) is not dict or not _same(_comparable(snapshot), _comparable(meta))
                or any(not _same(row.get(key), value) for key, value in expected.items())
                or _utc(row.get("created_at"), bson=True) > now):
            raise TvActivationOpenError("tv_activation_open_history_invalid")
        _utc(snapshot.get("lease_until"), bson=True)
        _utc(meta.get("lease_until"), bson=True)
        receipt = row.get("open_receipt")
        if "open_receipt" in row:
            if (type(receipt) is not dict or set(receipt) != {"schema", "opened_at", "recorded_at"}
                    or not _same(receipt.get("schema"), 1)
                    or meta.get("open_app") is not True
                    or not _utc(row["created_at"], bson=True) <= _utc(receipt["opened_at"], bson=True)
                    <= _utc(receipt["recorded_at"], bson=True) <= now):
                raise TvActivationOpenError("tv_activation_open_history_invalid")
        elif required:
            raise TvActivationOpenError("tv_activation_open_unconfirmed")
        if completion:
            self._completion_fact(row, receipt, now)
        return row, receipt

    @staticmethod
    def _completion_fact(row, opened, now):
        fact = row.get("completion_receipt")
        expected = {"schema", "drained_at", "recorded_at", "cleanup_state"}
        if type(fact) is not dict or not expected <= fact.keys() or not fact.keys() <= expected | {"failure_code"}:
            raise TvActivationOpenError("tv_activation_completion_unconfirmed")
        state = fact.get("cleanup_state")
        if (not _same(fact.get("schema"), 1) or type(state) is not str
                or state not in {"completed", "needs_attention"}
                or (state == "completed" and "failure_code" in fact)
                or (state == "needs_attention" and (opened is None
                    or not _same(fact.get("failure_code"), "tv_activation_cleanup_incomplete")))
                or not _utc(row["created_at"], bson=True) <= _utc(fact.get("drained_at"), bson=True)
                    <= _utc(fact.get("recorded_at"), bson=True) <= now
                or (opened is not None and _utc(opened["opened_at"], bson=True)
                    > _utc(fact["drained_at"], bson=True))
                or (row["job_snapshot"].get("open_app") is True and opened is None)
                or (row["state"] == "completed" and _utc(row.get("completed_at"), bson=True)
                    != _utc(fact["recorded_at"], bson=True))
                or (row["state"] == "intent" and "completed_at" in row)):
            raise TvActivationOpenError("tv_activation_completion_unconfirmed")
        return fact

    @staticmethod
    def _projection(current, scope, receipt, now):
        """Only an EXACT receipt-bound promotion may be compared to old scope."""
        projected = deepcopy(current)
        promoted = any(name in current for name in _PROMOTED)
        if promoted:
            if (receipt is None or not _same(current.get("tv_activation_intent_id"), scope.intent_id)
                    or not _same(current.get("tv_cleanup_state"), "in_progress")
                    or _utc(current.get("tv_activation_step_at"), bson=True)
                    != _utc(receipt["opened_at"], bson=True)
                    or not _utc(receipt["recorded_at"], bson=True)
                    <= _utc(current.get("updated_at"), bson=True) <= now):
                raise TvActivationOpenError()
            for name in _PROMOTED:
                projected.pop(name)
            if "updated_at" in scope._metadata:
                projected["updated_at"] = deepcopy(scope._metadata["updated_at"])
            else:
                projected.pop("updated_at", None)
            if "activation_delivery_done_at" in current:
                delivery = _utc(current["activation_delivery_done_at"], bson=True)
                if not _utc(receipt["opened_at"], bson=True) <= delivery <= now:
                    raise TvActivationOpenError()
                if scope._metadata.get("job_kind") == "monthly_activation":
                    cycle = max(2, scope._metadata.get("cycle_number") or 2)
                    if not _same(current.get("activation_delivery_cycle"), cycle):
                        raise TvActivationOpenError()
                elif "activation_delivery_cycle" in current:
                    raise TvActivationOpenError()
                for name in _DELIVERY:
                    projected.pop(name, None)
            elif "activation_delivery_cycle" in current:
                raise TvActivationOpenError()
        elif any(name in current for name in _DELIVERY):
            raise TvActivationOpenError()
        return projected, promoted

    def _current(self, scope, receipt, *, budget_seconds=0):
        for _ in range(2):
            self._external()
            current = self._jobs.find_one({"_id": scope._metadata["_id"]})
            if type(current) is not dict:
                raise TvActivationOpenError()
            projected, promoted = self._projection(current, scope, receipt, _utc(self._journal._now()))
            metadata = _snapshot(self._journal, projected)
            if not _same(_comparable(metadata), _comparable(scope._metadata)):
                raise TvActivationOpenError()
            lease = self._leases.find_one({"_id": metadata["assigned_device_id"]})
            self._external()
            now = _utc(self._journal._now())
            deadline = now + timedelta(seconds=budget_seconds)
            if (type(lease) is not dict or not _same(lease.get("owner"), metadata["lease_owner"])
                    or not _same(lease.get("fencing_token"), metadata["device_fencing_token"])
                    or _utc(lease.get("lease_until"), bson=True) <= deadline
                    or _utc(current.get("lease_until"), bson=True) <= deadline):
                raise TvActivationOpenError()
        return current, promoted

    def reserve(self, scope):
        try:
            if self._scope is not None:
                raise TvActivationOpenError("tv_activation_open_held")
            private = deepcopy(scope)
            current = self._jobs.find_one({"_id": private._metadata["_id"]})
            if any(name in current for name in (*_PROMOTED, *_DELIVERY)):
                raise TvActivationOpenError()
            reservation = self._intent.reserve(private)
            self._scope = private
            return reservation
        except TvActivationOpenError:
            raise
        except Exception:  # noqa: BLE001 -- only NEW acknowledged reservation binds a callback.
            raise TvActivationOpenError() from None

    def require_owned(self, *, budget_seconds=0):
        try:
            if (type(budget_seconds) not in {int, float} or not math.isfinite(budget_seconds)
                    or budget_seconds < 0 or self._scope is None or self._completion_attempted
                    or (self._attempted and not self._opened)):
                raise TvActivationOpenError("tv_activation_open_held")
            if self._owned_seal[-1]is not None and any(a is not b for a,b in zip((self._journal,
                    self._jobs,self._intents,self._leases,self._guard,self._owner,self._owned_read),self._owned_seal)):
                raise TvActivationOpenError()
            if self._owned_read is None:
                _, receipt = self._load(self._scope, required=self._opened)
                self._current(self._scope, receipt, budget_seconds=budget_seconds)
            else:
                # One fresh full storage read AFTER the external native/owner
                # guard. No callback or further storage IO follows validation.
                # Physical dispatch still checks its ORIGINAL scene afterward.
                if any(a is not b for a,b in zip((self._journal,self._jobs,self._intents,
                        self._leases,self._guard,self._owner,self._owned_read),self._owned_seal)):
                    raise TvActivationOpenError()
                from workers.jio_tv_activation_guard_read import TvActivationNativeGuard
                if type(self._guard)is TvActivationNativeGuard:
                    current,lease,history=self._guard.read_owned(self._owned_read,self._scope)
                else:
                    self._external()
                    current,lease,history=self._owned_read.read(self._scope)
                _,receipt=self._load(self._scope,required=self._opened,history=history)
                projected,_=self._projection(current,self._scope,receipt,_utc(self._journal._now()))
                metadata=_snapshot(history,projected)
                deadline=_utc(self._journal._now())+timedelta(seconds=budget_seconds)
                if(not _same(_comparable(metadata),_comparable(self._scope._metadata))
                        or not _same(lease.get('owner'),metadata['lease_owner'])
                        or not _same(lease.get('fencing_token'),metadata['device_fencing_token'])
                        or _utc(lease.get('lease_until'),bson=True)<=deadline
                        or _utc(current.get('lease_until'),bson=True)<=deadline
                        or any(a is not b for a,b in zip((self._journal,self._jobs,self._intents,
                            self._leases,self._guard,self._owner,self._owned_read),self._owned_seal))):
                    raise TvActivationOpenError()
            return True
        except TvActivationOpenError:
            raise
        except Exception:  # noqa: BLE001 -- private history/guard/storage details never escape.
            raise TvActivationOpenError() from None

    def _promote(self, scope, receipt):
        current, promoted = self._current(scope, receipt)
        if promoted:
            return TvActivationOpenReceipt("already_applied")
        names = {*_NAMES, *_ABSENT, *_BLOCKED, *_PROMOTED, *_DELIVERY, "mobile_ciphertext"} - {"updated_at"}
        query = _typed_fields(current, names)
        query["lease_until"]["$gt"] = _utc(self._journal._now())
        fields = {"tv_activation_step_at": receipt["opened_at"],
            "tv_activation_intent_id": scope.intent_id, "tv_cleanup_state": "in_progress"}
        try:
            result = self._jobs.update_one(query, {"$set": fields,
                "$max": {"updated_at": receipt["recorded_at"]}, "$push": {"audit": {
                "state": "ready_stb", "note": "TV app Open acknowledged; cleanup continues.",
                "at": receipt["recorded_at"]}}})
            if result.acknowledged is not True:
                raise ValueError
        except Exception:  # noqa: BLE001 -- lost ACK never retries this CAS or native Open.
            raise TvActivationOpenError("tv_activation_open_write_uncertain") from None
        if result.matched_count != 1:
            raise TvActivationOpenError()
        _, applied = self._current(scope, receipt)
        if not applied:
            raise TvActivationOpenError("tv_activation_open_write_uncertain")
        return TvActivationOpenReceipt("applied")

    def record_open(self):
        """Zero-argument existing-worker callback AFTER actual native Open ACK."""
        if not self._lock.acquire(blocking=False):
            raise TvActivationOpenError("tv_activation_open_held")
        try:
            if self._scope is None or self._attempted:
                raise TvActivationOpenError("tv_activation_open_held")
            self._attempted = True
            opened_at = _stored_time(self._journal._now())
            scope = self._scope
            row, receipt = self._load(scope)
            if receipt is not None or scope._metadata.get("open_app") is not True:
                raise TvActivationOpenError()
            self._intent._index()
            # The ACK already happened. Preserve that fact even when the owner
            # was cancelled during native transport. Only subsequent job
            # promotion/input requires a fresh live owner; a fact is no grant.
            receipt = {"schema": 1, "opened_at": opened_at,
                "recorded_at": _stored_time(self._journal._now())}
            try:
                # Exact base row, including original typed scope/presence. Keep
                # state=intent and the unique device lane until later cleanup.
                query = _typed_fields(row)
                query["open_receipt"] = {"$exists": False}
                result = self._intents.update_one(query, {"$set": {"open_receipt": receipt}})
                if result.acknowledged is not True or result.matched_count != 1:
                    raise ValueError
            except Exception:  # noqa: BLE001 -- never infer failure means Open did not occur.
                raise TvActivationOpenError("tv_activation_open_write_uncertain") from None
            _, saved = self._load(scope, required=True)
            # Mongo's default BSON decoder returns naive UTC datetimes. Match
            # the original instant, never relabel/recreate its acquisition time.
            if (not _same(saved["schema"], receipt["schema"])
                    or any(_utc(saved[name], bson=True) != _utc(receipt[name])
                           for name in ("opened_at", "recorded_at"))):
                raise TvActivationOpenError("tv_activation_open_write_uncertain")
            result = self._promote(scope, saved)
            self._opened = True
            return result
        except TvActivationOpenError:
            raise
        except Exception:  # noqa: BLE001 -- cancellation/control exceptions propagate; details do not.
            raise TvActivationOpenError() from None
        finally:
            self._lock.release()

    def recover(self, scope):
        """Factual saved Open promotion only; never bind an executing callback."""
        try:
            private = deepcopy(scope)
            _, receipt = self._load(private, required=True)
            return self._promote(private, receipt)
        except TvActivationOpenError:
            raise
        except Exception:  # noqa: BLE001 -- malformed history and private callbacks HOLD.
            raise TvActivationOpenError() from None

    def _terminal(self, scope, row, opened, current):
        """Exact factual completion, never a stripped ready_stb/input projection."""
        fact, original = row["completion_receipt"], scope._metadata
        if type(current) is not dict or type(current.get("state")) is not str:
            raise TvActivationOpenError()
        if current["state"] not in {"completed", "delivered"}:
            return False
        now = _utc(self._journal._now())
        recorded = _utc(fact["recorded_at"], bson=True)
        attempts = deepcopy(original.get("attempts", {}))
        attempts["stb"] = attempts.get("stb", 0) + 1
        changed = {"state", "attempts", "updated_at", *_COMPLETION_UNSET}
        for name in {*_NAMES, *_ABSENT, *_BLOCKED} - changed - {"tv_activation_step_at", "completed_at",
                                                               "activation_delivery_done_at"}:
            if (name in current) != (name in original) or (name in original and not _same(current[name], original[name])):
                raise TvActivationOpenError()
        if (not _same(current.get("attempts"), attempts)
                or not _same(current.get("tv_activation_intent_id"), scope.intent_id)
                or not _same(current.get("tv_cleanup_state"), fact["cleanup_state"])
                or _utc(current.get("completed_at"), bson=True) != recorded
                or any(name in current for name in _COMPLETION_UNSET)
                or (("tv_cleanup_failure_code" in current) != ("failure_code" in fact))
                or ("failure_code" in fact and not _same(current["tv_cleanup_failure_code"], fact["failure_code"]))):
            raise TvActivationOpenError()
        if opened is None:
            if any(name in current for name in ("tv_activation_step_at", *_DELIVERY)):
                raise TvActivationOpenError()
        elif _utc(current.get("tv_activation_step_at"), bson=True) != _utc(opened["opened_at"], bson=True):
            raise TvActivationOpenError()
        if "activation_delivery_done_at" in current:
            if not _utc(opened["opened_at"], bson=True) <= _utc(current["activation_delivery_done_at"], bson=True) <= now:
                raise TvActivationOpenError()
            if original.get("job_kind") == "monthly_activation":
                if not _same(current.get("activation_delivery_cycle"), max(2, original.get("cycle_number") or 2)):
                    raise TvActivationOpenError()
            elif "activation_delivery_cycle" in current:
                raise TvActivationOpenError()
        elif "activation_delivery_cycle" in current:
            raise TvActivationOpenError()
        updated = _utc(current.get("updated_at"), bson=True)
        if current["state"] == "completed":
            if not recorded <= updated <= now or any(name in current for name in ("bot_handled_at", "purge_at")):
                raise TvActivationOpenError()
        elif (opened is None or "activation_delivery_done_at" not in current
                or not recorded <= updated <= now
                or not recorded <= _utc(current.get("bot_handled_at"), bson=True) <= updated
                or _utc(current.get("purge_at"), bson=True)
                    != _utc(current.get("bot_handled_at"), bson=True) + timedelta(days=90)
                or _utc(current["activation_delivery_done_at"], bson=True)
                    > _utc(current.get("bot_handled_at"), bson=True)):
            raise TvActivationOpenError()
        return True

    @staticmethod
    def _same_completion(actual, expected):
        # Keep the actual acquired drain instant pinned throughout this one
        # invocation. Merely well-formed replacement facts are not our receipt.
        return (type(actual) is dict and type(expected) is dict and actual.keys() == expected.keys()
                and all(_utc(actual[name], bson=True) == _utc(value, bson=True)
                        if name in {"drained_at", "recorded_at"} else _same(actual[name], value)
                        for name, value in expected.items()))

    def _finish_completion(self, scope, *, expected=None):
        row, opened = self._load(scope, required=scope._metadata["open_app"], completion=True)
        fact = row["completion_receipt"]
        if expected is not None and not self._same_completion(fact, expected):
            raise TvActivationOpenError("tv_activation_open_write_uncertain")
        pinned = deepcopy(fact)
        current = self._jobs.find_one({"_id": scope._metadata["_id"]})
        applied = self._terminal(scope, row, opened, current)
        if not applied:
            if row["state"] != "intent":
                raise TvActivationOpenError()
            current, promoted = self._current(scope, opened)
            if promoted is not (opened is not None):
                raise TvActivationOpenError()
            names = {*_NAMES, *_ABSENT, *_BLOCKED, *_PROMOTED, *_DELIVERY,
                     *_COMPLETION_UNSET, *_COMPLETED} - {"updated_at"}
            query = _typed_fields(current, names)
            query["lease_until"]["$gt"] = _utc(self._journal._now())
            count = scope._metadata.get("attempts", {}).get("stb", 0)
            fields = {"state": "completed", "completed_at": fact["recorded_at"],
                "attempts.stb": count + 1,
                "tv_activation_intent_id": scope.intent_id, "tv_cleanup_state": fact["cleanup_state"]}
            unset = dict.fromkeys(_COMPLETION_UNSET, "")
            if "failure_code" in fact:
                fields["tv_cleanup_failure_code"] = fact["failure_code"]
            else:
                unset["tv_cleanup_failure_code"] = ""
            self._write(self._jobs, query, {"$set": fields, "$unset": unset,
                "$max": {"updated_at": fact["recorded_at"]}, "$push": {"audit": {
                "state": "completed", "at": fact["recorded_at"],
                "note": ("TV activation acknowledged; cleanup needs attention. No replay permitted."
                         if "failure_code" in fact else "TV app phase and owned drain completed.")}}})
            current = self._jobs.find_one({"_id": scope._metadata["_id"]})
            if not self._terminal(scope, row, opened, current):
                raise TvActivationOpenError("tv_activation_open_write_uncertain")
        if row["state"] == "intent":
            # Release the shared unresolved lane ONLY after durable job receipt
            # and retained real drain. No input/recovery/standby is called here.
            self._intent._index()
            self._write(self._intents, _typed_fields(row), {"$set": {
                "state": "completed", "completed_at": fact["recorded_at"]}})
            terminal, _ = self._load(scope, required=scope._metadata["open_app"], completion=True)
            # The ACK callback/read itself may race another job binding or a
            # valid-looking timestamp replacement. Re-read BOTH exact facts;
            # neither a successful DB call nor terminal state alone is proof.
            current = self._jobs.find_one({"_id": scope._metadata["_id"]})
            if (terminal["state"] != "completed"
                    or not self._same_completion(terminal["completion_receipt"], pinned)
                    or not self._terminal(scope, terminal, opened, current)):
                raise TvActivationOpenError("tv_activation_open_write_uncertain")
        return TvActivationOpenReceipt("already_applied" if applied else "applied")

    @staticmethod
    def _write(collection, query, update):
        try:
            result = collection.update_one(query, update)
            if result.acknowledged is not True or result.matched_count != 1:
                raise ValueError
        except Exception:  # noqa: BLE001 -- ambiguous completion never retries or releases.
            raise TvActivationOpenError("tv_activation_open_write_uncertain") from None

    def record_completion(self, *, drain, cleanup_state, failure_code=None):
        if not self._lock.acquire(blocking=False):
            raise TvActivationOpenError("tv_activation_open_held")
        try:
            if (self._scope is None or self._completion_attempted or self._owner is None
                    or self._owner.owns_drain(drain) is not True
                    or (self._scope._metadata["open_app"] is True and not self._opened)
                    or (self._scope._metadata["open_app"] is False and self._attempted)):
                raise TvActivationOpenError("tv_activation_open_held")
            self._completion_attempted = True
            row, opened = self._load(self._scope, required=self._opened)
            self._current(self._scope, opened)
            fact = {"schema": 1, "drained_at": _stored_time(drain.closed_at),
                "recorded_at": _stored_time(self._journal._now()), "cleanup_state": cleanup_state}
            if failure_code is not None:
                fact["failure_code"] = failure_code
            candidate = {**row, "completion_receipt": fact}
            self._completion_fact(candidate, opened, _utc(self._journal._now()))
            self._intent._index()
            query = _typed_fields(row)
            query["completion_receipt"] = {"$exists": False}
            self._write(self._intents, query, {"$set": {"completion_receipt": fact}})
            return self._finish_completion(self._scope, expected=fact)
        except TvActivationOpenError:
            raise
        except Exception:  # noqa: BLE001 -- native/session/storage details never enter receipts.
            raise TvActivationOpenError() from None
        finally:
            self._lock.release()

    def recover_completion(self, scope):
        """Reconcile durable drain/completion facts, never reserve/replay input."""
        try:
            return self._finish_completion(deepcopy(scope))
        except TvActivationOpenError:
            raise
        except Exception:  # noqa: BLE001 -- malformed receipts and private IO HOLD.
            raise TvActivationOpenError() from None

    def recover_job(self, job):
        """Resolve saved original history only, including secret-free terminal jobs.

        The stored scope is private to this factual committer; it is never
        returned, reserved, rebound to a native flow or made current by removing
        progress fields from the supplied job. Absent history alone returns None.
        """
        try:
            if (type(job) is not dict or not _same(job.get("number_backend"), "tv")
                    or not (type(job.get("_id")) is ObjectId or _name(job.get("_id")))
                    or not _name(job.get("assigned_device_id"))
                    or not _name(job.get("tv_qualification_id"))
                    or (job.get("cycle_number") is not None and not _integer(job["cycle_number"]))):
                raise ValueError
            selector = TvActivationScope({"_id": job["_id"], "cycle_number": job.get("cycle_number")})
            row = self._intents.find_one({"_id": selector.intent_id})
            if row is None:
                return None
            original = row.get("job_snapshot") if type(row) is dict else None
            allowed = {*_NAMES, *_BLOCKED, "mobile_revision"}
            if (type(original) is not dict or not original.keys() <= allowed
                    or not _same(original.get("state"), "ready_stb")
                    or any((name in original) != (name in job)
                           or (name in original and not _same(original[name], job[name]))
                           for name in ("_id", "cycle_number", "number_backend", "assigned_device_id", "tv_qualification_id"))
                    or not _name(original.get("lease_owner"))
                    or not _integer(original.get("device_fencing_token"), 1)
                    or type(original.get("target_app")) is not str or original["target_app"] not in _APPS
                    or any(type(original.get(name)) is not bool for name in ("clear_app_data", "open_app"))
                    or any(original.get(name) is not None for name in _BLOCKED)
                    or not _digest(original.get("mobile_revision"))
                    or not _same(original["mobile_revision"],
                                 original["tv_apps_checkpoint"]["activation_binding"]["mobile_revision"])):
                raise ValueError
            scope = TvActivationScope(deepcopy(original))
            # These existing paths re-read and validate the exact original row,
            # timestamps/current job and original ownership where still needed.
            # A receiptless or malformed row must raise, never mean no history.
            if "completion_receipt" in row:
                return self.recover_completion(scope)
            return self.recover(scope)
        except TvActivationOpenError:
            raise
        except Exception:  # noqa: BLE001 -- never expose persisted scope or storage details.
            raise TvActivationOpenError("tv_activation_open_history_invalid") from None
