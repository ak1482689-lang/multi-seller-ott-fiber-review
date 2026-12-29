"""Original Apps/app binding and factual journal reader, NEVER input authority.

No consumed OTP reconstruction, decryption, ownership/lease read, observation or
write. A future caller still needs a one-shot phase reservation, current fences
and separately qualified native evidence before any activation input.
"""

import hashlib
import re
from copy import deepcopy
from dataclasses import dataclass, field

from bson import ObjectId

from workers.jio_tv_input_journal import TvActionScope, TvInputJournal
from workers.jio_tv_request_handoff import _utc
from workers.jio_tv_request_reference import TvOtpRequestRef
from workers.jio_tv_receipt_freshness import (
    REQUEST_FRESHNESS, policy_matches, receipt_policy, recording_limit,
)


class TvActivationBindingError(RuntimeError):
    def __init__(self):
        self.code = "tv_apps_activation_unconfirmed"
        super().__init__(self.code)


_POLICY = ("target_app", "clear_app_data", "open_app")
_APPS = frozenset(("hoichoi", "jiohotstar", "sonyliv", "zee5"))
_BINDING = frozenset(("schema", "job_id", "cycle_number", "job_kind", "number_backend",
    "device_id", "qualification_id", "mobile_revision", "verify_revision", "otp_generation",
    "otp_expiry_requeues", *_POLICY, "request_ref"))
_IDENTITY = ("qualification_id", "source_session", "source_uuid", "phone_session", "context")
_FACT = frozenset(("schema", "state", *_IDENTITY, "verified_intent_id", "return_intent_id",
    "return_acknowledged_at", "recorded_at", "activation_binding"))


def _name(value, maximum=160):
    return type(value) is str and 1 <= len(value) <= maximum


def _digest(value):
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _same(actual, expected):
    if type(actual) is not type(expected):
        return False
    if type(expected) is dict:
        return actual.keys() == expected.keys() and all(_same(actual[key], value) for key, value in expected.items())
    return actual == expected


def _projection(job, *, minimum_generation=1):
    if (type(job) is not dict
            or not (type(job.get("_id")) is ObjectId or _name(job.get("_id"), 256))
            or job.get("number_backend") != "tv" or type(job.get("number_backend")) is not str
            or not _name(job.get("assigned_device_id")) or not _name(job.get("tv_qualification_id"))
            or type(job.get("otp_generation")) is not int or job["otp_generation"] < minimum_generation
            or type(job.get("otp_expiry_requeues", 0)) is not int or job.get("otp_expiry_requeues", 0) not in {0, 1}
            or (job.get("cycle_number") is not None and (type(job["cycle_number"]) is not int or job["cycle_number"] < 0))
            or (job.get("job_kind") is not None and not _name(job["job_kind"], 256))
            or type(job.get("target_app")) is not str or job["target_app"] not in _APPS
            or any(type(job.get(key)) is not bool for key in _POLICY[1:])
            or not _name(job.get("mobile_ciphertext"), 8192) or len(job["mobile_ciphertext"]) < 16):
        raise ValueError
    return {"job_id": job["_id"], "cycle_number": job.get("cycle_number"),
        "job_kind": job.get("job_kind"), "number_backend": "tv", "device_id": job["assigned_device_id"],
        "qualification_id": job["tv_qualification_id"], "otp_generation": job["otp_generation"],
        "otp_expiry_requeues": job.get("otp_expiry_requeues", 0),
        "mobile_revision": hashlib.sha256(("tv-mobile-v1:" + job["mobile_ciphertext"]).encode()).hexdigest(),
        **{key: job[key] for key in _POLICY}}


def build_apps_activation_binding(job, scope, *, request_ref=None):
    """Seal only at original promotion. Completely absent policy stays legacy.

    Missing/partial/malformed fields cannot be filled from a later ready_stb
    job. Scope is the ORIGINAL verify scope while its ciphertext still exists.
    """
    try:
        if type(job) is not dict:
            raise ValueError
        if not any(key in job for key in _POLICY):
            return None
        projection = _projection(job)
        if not isinstance(scope, TvActionScope) or scope.phase != "verify" or not _digest(scope._revision):
            raise ValueError
        bound = dict(scope._bindings)
        for key in ("_id", "number_backend", "assigned_device_id", "tv_qualification_id",
                    "mobile_ciphertext", "cycle_number", "job_kind", "otp_generation"):
            if not _same(job.get(key), bound[key]):
                raise ValueError
        if not _same(job.get("otp_expiry_requeues", 0), bound["otp_expiry_requeues"]):
            raise ValueError
        if not isinstance(request_ref, TvOtpRequestRef):
            raise TypeError
        reference = TvOtpRequestRef.from_metadata(request_ref.to_metadata())
        if (reference.otp_generation + 1 != projection["otp_generation"]
                or reference.otp_expiry_requeues != projection["otp_expiry_requeues"]
                or reference.intent_id != job.get("tv_otp_request_intent_id")
                or ("tv_otp_request_ref" in job and not _same(job["tv_otp_request_ref"], reference.to_metadata()))):
            raise ValueError
        return {"schema": 1, **projection, "verify_revision": scope._revision,
                "request_ref": reference.to_metadata()}
    except Exception:  # noqa: BLE001 -- no private job/scope data in errors.
        raise TvActivationBindingError() from None


@dataclass(frozen=True)
class TvAppsActivationEvidence:
    state: str
    target_app: str
    clear_data: bool
    open_app: bool
    _metadata: dict = field(repr=False)


def _id(revision, action):
    return hashlib.sha256(("tv-input-v1:" + revision + ":" + action).encode()).hexdigest()


def read_apps_activation(journal, job):
    """Resolve sealed history by reference after OTP/lease loss, no live proof.

    Raw source/session names are saved bindings, not independently verifiable
    live-source facts. A future runtime must compare them with qualified ports.
    All provider timestamps remain ORIGINAL; this read refreshes no deadline.
    """
    try:
        fact = job.get('tv_apps_checkpoint') if type(job) is dict else None
        binding = fact.get('activation_binding') if type(fact) is dict else None
        if type(binding) is dict and 'number_proof' in binding:
            from workers.jio_tv_registered_number import read_registered_activation
            return read_registered_activation(journal, job)
        if type(job) is dict and job.get('number_verification_method') is not None:
            raise ValueError  # No registered-number marker on an OTP-only history.
        if not isinstance(journal, TvInputJournal):
            raise TypeError
        if job.get("otp_request_confirmed") is not True:
            raise ValueError
        projection = _projection(job)
        fact = job.get("tv_apps_checkpoint")
        if (type(fact) is not dict or set(fact) != _FACT
                or type(fact["schema"]) is not int or fact["schema"] != 2
                or fact["state"] != "applications_list_top" or type(fact["state"]) is not str
                or any(not _name(fact[key]) for key in _IDENTITY)):
            raise ValueError
        binding = fact["activation_binding"]
        if (type(binding) is not dict or set(binding) != _BINDING
                or type(binding["schema"]) is not int or binding["schema"] != 1
                or not _digest(binding["verify_revision"]) or not _digest(binding["mobile_revision"])
                or any(not _same(binding[key], value) for key, value in projection.items())
                or fact["qualification_id"] != projection["qualification_id"]):
            raise ValueError
        reference = TvOtpRequestRef.from_metadata(binding["request_ref"])
        if (reference.otp_generation + 1 != binding["otp_generation"]
                or reference.otp_expiry_requeues != binding["otp_expiry_requeues"]
                or ("tv_otp_request_ref" in job and not _same(reference.to_metadata(), job["tv_otp_request_ref"]))):
            raise ValueError
        now = _utc(journal._now())

        def row(identity, action, generation, counter):
            if not _digest(identity):
                raise ValueError
            value = journal._intents.find_one({"_id": identity})
            expected = {"_id": identity, "schema": 1, "scope_schema": 2, "action": action,
                "state": "transport_acked", "job_id": binding["job_id"],
                "cycle_number": binding["cycle_number"], "otp_generation": generation,
                "otp_expiry_requeues": counter, "device_id": binding["device_id"],
                "qualification_id": binding["qualification_id"]}
            if type(value) is not dict or any(not _same(value.get(key), want) for key, want in expected.items()):
                raise ValueError
            reserved, acked = _utc(value.get("reserved_at"), bson=True), _utc(value.get("transport_acked_at"), bson=True)
            if not reserved <= acked <= now:
                raise ValueError
            return value, reserved, acked

        def accepted(value, reserved, acked, outcome):
            observed = _utc(value.get("provider_observed_at"), bson=True)
            recorded = _utc(value.get("provider_recorded_at"), bson=True)
            if (not _same(value.get("provider_outcome"), outcome)
                    or not reserved <= observed <= recorded <= now or acked > recorded
                    or (recorded - observed).total_seconds() > recording_limit(
                        value, qualification_id=binding["qualification_id"])):
                raise ValueError
            return observed, recorded, receipt_policy(value, qualification_id=binding["qualification_id"])

        def request(ref, *, parent=False):
            value, reserved, acked = row(ref.intent_id, ref.action, ref.otp_generation, ref.otp_expiry_requeues)
            observed, recorded, policy = accepted(value, reserved, acked, "otp_sent")
            if ref.action == "generate_otp":
                if ref.otp_expiry_requeues not in {0, 1} or "parent_request" in value:
                    raise ValueError
                if ref.otp_expiry_requeues == 1:
                    from workers.jio_tv_mobile_change import read_replacement_receipt
                    read_replacement_receipt(journal, job, generation=ref.otp_generation, before=reserved)
            else:
                if parent or ref.otp_expiry_requeues != 1:
                    raise ValueError
                previous = TvOtpRequestRef.from_metadata(value.get("parent_request"))
                if (previous.action != "generate_otp" or previous.otp_expiry_requeues != 0
                        or previous.otp_generation + 1 != ref.otp_generation):
                    raise ValueError
                if request(previous, parent=True)[1] > observed:
                    raise ValueError
            return observed, recorded, policy

        submit_id, returned_id = (_id(binding["verify_revision"], action) for action in ("submit_otp", "return_apps"))
        if (not _same(fact["verified_intent_id"], submit_id) or not _same(fact["return_intent_id"], returned_id)
                or not _same(job.get("tv_verified_intent_id"), submit_id)):
            raise ValueError
        submit, reserved, acked = row(submit_id, "submit_otp", binding["otp_generation"], binding["otp_expiry_requeues"])
        if not _same(submit.get("parent_request"), reference.to_metadata()):
            raise ValueError
        observed, recorded, _ = accepted(submit, reserved, acked, "number_verified")
        requested, request_recorded, request_policy = request(reference)
        if (request_recorded > observed
                or not _same(job.get("tv_otp_request_intent_id"), reference.intent_id)
                or not _same(job.get("tv_otp_request_qualification_id"), binding["qualification_id"])
                or _utc(job.get("tv_otp_requested_at"), bson=True) != requested
                or _utc(job.get("tv_otp_request_recorded_at"), bson=True) != request_recorded
                or not policy_matches(job, request_policy,
                    qualification_id=binding["qualification_id"], field=REQUEST_FRESHNESS)
                or _utc(job.get("myjio_verified_at"), bson=True) != observed
                or _utc(job.get("tv_verified_recorded_at"), bson=True) != recorded):
            raise ValueError
        _, return_reserved, return_acked = row(returned_id, "return_apps", binding["otp_generation"], binding["otp_expiry_requeues"])
        apps_recorded = _utc(fact["recorded_at"], bson=True)
        if (not recorded <= return_reserved <= return_acked <= apps_recorded <= now
                or _utc(fact["return_acknowledged_at"], bson=True) != return_acked):
            raise ValueError
        return TvAppsActivationEvidence("confirmed", binding["target_app"], binding["clear_app_data"],
                                        binding["open_app"], deepcopy(fact))
    except Exception:  # noqa: BLE001 -- malformed metadata/storage failures expose no payload or native text.
        raise TvActivationBindingError() from None
