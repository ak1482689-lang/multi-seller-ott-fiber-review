"""Customer-action boundaries: synthetic queue documents only, never live jobs."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from operator import ge, gt, le, lt
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from handlers import jio_automation
from reseller_gateway import service
from utils import jio_customer_controls as controls

_MISSING = object()


@pytest.mark.parametrize(("changes", "kind", "accepted", "change", "cancel"), [
    (0, None, False, True, True), (1, None, False, False, True),
    (0, "monthly_activation", False, True, False), (0, None, True, False, False),
])
def test_customer_buttons_respect_quota_progress_and_monthly_refund_boundary(changes, kind, accepted, change, cancel):
    job = {"state": "awaiting_customer_otp", "mobile_change_count": changes, "job_kind": kind}
    if accepted:
        job["otp_accepted_at"] = datetime.now(timezone.utc)
    callbacks = [button.callback_data for row in jio_automation._change_mobile_markup("JIO-TEST", job).inline_keyboard
                 for button in row]
    assert ("jio_change:JIO-TEST" in callbacks) is change
    assert ("jio_cancel:JIO-TEST" in callbacks) is cancel
    resend = [button.callback_data for row in jio_automation._resend_otp_markup("JIO-TEST", job).inline_keyboard
              for button in row]
    assert "jio_resend:JIO-TEST" in resend
    assert ("jio_change:JIO-TEST" in resend) is change
    assert ("jio_cancel:JIO-TEST" in resend) is cancel
OLD_MOBILE = "9000100022"
NEW_MOBILE = "9000100024"
THIRD_MOBILE = "9000100025"


def _get(document: dict, path: str):
    value = document
    for component in path.split("."):
        if not isinstance(value, dict) or component not in value:
            return _MISSING
        value = value[component]
    return value


def _equal(value, expected) -> bool:
    return value is _MISSING and expected is None or value == expected


def _matches(document: dict, selector: dict) -> bool:
    """Relevant Mongo semantics, including missing/null and dotted-path guards."""
    for key, expected in selector.items():
        if key == "$or":
            if not any(_matches(document, alternative) for alternative in expected):
                return False
            continue
        if key == "$and":
            if not all(_matches(document, alternative) for alternative in expected):
                return False
            continue
        if key == "$nor":
            if any(_matches(document, alternative) for alternative in expected):
                return False
            continue
        value = _get(document, key)
        if not isinstance(expected, dict):
            if not _equal(value, expected):
                return False
            continue
        for operator, operand in expected.items():
            if operator == "$exists":
                accepted = (value is not _MISSING) == operand
            elif operator == "$in":
                accepted = any(_equal(value, member) for member in operand)
            elif operator == "$nin":
                accepted = not any(_equal(value, member) for member in operand)
            elif operator == "$ne":
                accepted = not _equal(value, operand)
            elif operator == "$eq":
                accepted = _equal(value, operand)
            elif operator in {"$lt", "$lte", "$gt", "$gte"}:
                try:
                    accepted = value is not _MISSING and value is not None and {
                        "$lt": lt,
                        "$lte": le,
                        "$gt": gt,
                        "$gte": ge,
                    }[operator](value, operand)
                except TypeError:
                    accepted = False
            else:
                raise AssertionError(f"Unsupported selector in synthetic test: {operator}")
            if not accepted:
                return False
    return True


def _set(document: dict, path: str, value) -> None:
    components = path.split(".")
    target = document
    for component in components[:-1]:
        target = target.setdefault(component, {})
    target[components[-1]] = deepcopy(value)


def _unset(document: dict, path: str) -> None:
    components = path.split(".")
    target = document
    for component in components[:-1]:
        target = target.get(component, {})
    target.pop(components[-1], None)


def _patch(document: dict, patch: dict) -> None:
    for key, value in patch.get("$set", {}).items():
        _set(document, key, value)
    for key in patch.get("$unset", {}):
        _unset(document, key)
    for key, value in patch.get("$inc", {}).items():
        previous = _get(document, key)
        _set(document, key, (0 if previous is _MISSING else previous) + value)
    for key, value in patch.get("$push", {}).items():
        target = _get(document, key)
        if target is _MISSING:
            _set(document, key, [])
            target = _get(document, key)
        target.extend(deepcopy(value["$each"])) if "$each" in value else target.append(deepcopy(value))


class Jobs:
    """In-memory atomic CAS; races happen between preview and actual selection."""

    def __init__(self, document: dict, before_claim=None):
        self.document = deepcopy(document)
        self.before_claim = before_claim
        self.claims = []
        self.updates = []

    async def find_one(self, selector, *args, **kwargs):
        return deepcopy(self.document) if _matches(self.document, selector) else None

    async def find_one_and_update(self, selector, patch, *args, **kwargs):
        self.claims.append((deepcopy(selector), deepcopy(patch)))
        if self.before_claim is not None:
            callback, self.before_claim = self.before_claim, None
            callback(self.document)
        if not _matches(self.document, selector):
            return None
        before = deepcopy(self.document)
        _patch(self.document, patch)
        return deepcopy(self.document) if kwargs.get("return_document") else before

    async def update_one(self, selector, patch, *args, **kwargs):
        self.updates.append((deepcopy(selector), deepcopy(patch)))
        if not _matches(self.document, selector):
            return SimpleNamespace(matched_count=0, modified_count=0)
        _patch(self.document, patch)
        return SimpleNamespace(matched_count=1, modified_count=1)

    async def insert_one(self, document):
        self.document = deepcopy(document)
        return SimpleNamespace(inserted_id=document["_id"])

    async def count_documents(self, selector):
        return int(_matches(self.document, selector))


def _job(**fields):
    return {
        "_id": "JIO-RO-PREOTP", "order_id": "RO-PREOTP",
        "job_source": "reseller_gateway", "user_id": 123, "reseller_id": 123,
        "state": "awaiting_customer_otp", "otp_generation": 2,
        "otp_request_confirmed": True,
        "mobile_ciphertext": f"secret:{OLD_MOBILE}", "mobile_last4": OLD_MOBILE[-4:],
        "mobile_change_count": 0, "attempts": {"verify_otp": 0}, "audit": [],
        "lease_until": None,
        **fields,
    }


@pytest.fixture
def gateway_jobs(monkeypatch):
    def install(document=None, before_claim=None):
        jobs = Jobs(document or _job(), before_claim=before_claim)
        monkeypatch.setattr(service, "jio_automation_jobs_col", lambda: jobs)
        monkeypatch.setattr(service, "encrypt_secret", lambda value: f"secret:{value}")
        monkeypatch.setattr(jio_automation, "decrypt_secret", lambda value: value.removeprefix("secret:"))
        return jobs
    return install


@pytest.mark.parametrize("count", [0, 1, 2, 100])
def test_explicit_mobile_change_counter_is_authoritative(count):
    assert controls.mobile_change_count({"mobile_change_count": count}) == count


@pytest.mark.parametrize("count", [-1, True, False, 0.0, 1.0, "0", "1", [], {}])
def test_corrupt_mobile_change_counter_fails_closed(count):
    assert controls.mobile_change_count({"mobile_change_count": count}) >= 1


def test_legacy_change_count_recognizes_existing_private_audit_notes():
    assert controls.mobile_change_count({}) == 0
    assert controls.mobile_change_count({"mobile_change_count": None, "audit": None}) == 0
    assert controls.mobile_change_count({"audit": [
        {"note": "Encrypted automation job created."},
        {"note": "Customer changed mobile before submitting OTP."},
        {"note": "Reseller customer CHANGED MOBILE before OTP submission."},
        None,
    ]}) == 2


@pytest.mark.parametrize("audit", ["unexpected", "", {}, False, 0, ("changed mobile",)])
def test_corrupt_legacy_audit_cannot_grant_an_extra_number_change(audit):
    assert controls.mobile_change_count({"audit": audit}) >= 1


@pytest.mark.parametrize("state", sorted(controls.PRE_OTP_STATES))
def test_initial_request_and_customer_waiting_are_preotp(state):
    assert controls.pre_otp_controls_allowed(_job(state=state))


@pytest.mark.parametrize("state", ["ready_verify_otp", "ready_stb", "completed", "delivered", "failed", "manual_review", "cancelled", "unexpected", None])
def test_nonpreotp_state_never_allows_customer_controls(state):
    assert not controls.pre_otp_controls_allowed(_job(state=state))


@pytest.mark.parametrize("field", controls.IRREVERSIBLE_FIELDS)
@pytest.mark.parametrize("value", [datetime(2026, 10, 7, tzinfo=timezone.utc), "malformed", "", 0, False])
def test_every_irreversible_marker_blocks_even_when_state_regresses(field, value):
    assert not controls.pre_otp_controls_allowed(_job(**{field: value}))


@pytest.mark.parametrize("state", ["ready_request_otp", "awaiting_customer_otp", "awaiting_customer_resend"])
def test_permanent_otp_acceptance_survives_retry_state(state):
    job = _job(state=state, otp_accepted_at=datetime.now(timezone.utc))
    assert controls.otp_accepted(job)
    assert not controls.pre_otp_controls_allowed(job)


@pytest.mark.parametrize("attempts", [{"verify_otp": 1}, {"verify_otp": "0"}, {"verify_otp": False}, {"verify_otp": 0.0}, [], "", False])
def test_invalid_or_used_verify_attempts_fail_closed(attempts):
    assert controls.otp_accepted(_job(attempts=attempts))
    assert not controls.pre_otp_controls_allowed(_job(attempts=attempts))


def test_same_number_reuse_is_activation_progress_without_otp():
    job = _job(same_mobile_reused_at=datetime.now(timezone.utc), state="ready_stb")
    assert not controls.otp_accepted(job)
    assert controls.number_verified(job)
    assert controls.activation_started(job)
    assert not controls.pre_otp_controls_allowed(job)


def test_generate_otp_checkpoint_is_not_customer_otp_acceptance():
    job = _job(otp_submit_started_at=datetime.now(timezone.utc))
    assert not controls.otp_accepted(job)
    assert controls.pre_otp_controls_allowed(job)


def test_selector_fences_mobile_generation_every_progress_field_and_worker_lease():
    now = datetime.now(timezone.utc)
    job = _job()
    selector = controls.pre_otp_action_filter(job, now)
    assert selector["_id"] == job["_id"]
    assert selector["state"] == job["state"]
    assert selector["otp_generation"] == job["otp_generation"]
    assert selector["mobile_ciphertext"] == job["mobile_ciphertext"]
    assert selector["customer_cancelled_at"] is None
    assert selector["attempts.verify_otp"] == {"$in": [None, 0]}
    for field in controls.IRREVERSIBLE_FIELDS:
        assert selector[field] is None
    assert _matches(job, selector)
    assert not _matches({**job, "lease_until": now + timedelta(seconds=1)}, selector)
    assert not _matches({**job, "otp_generation": 3}, selector)
    assert not _matches({**job, "mobile_ciphertext": "new-secret"}, selector)


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [0, 1])
async def test_gateway_creation_preserves_replacement_already_used_before_dispatch(monkeypatch, gateway_jobs, count):
    jobs = gateway_jobs(_job(order_id="OTHER-ORDER", state="delivered"))
    monkeypatch.setattr(service, "services_col", lambda: SimpleNamespace(
        find_one=AsyncMock(return_value={
            "_id": "source-service", "plans": [{"plan_id": "source-plan"}],
        }),
    ))
    monkeypatch.setattr(service, "plan_jio_automation_enabled", lambda *_args: True)
    monkeypatch.setattr(service, "target_app_for_plan", lambda *_args: "jiohotstar")
    result, created = await service.create_external_job({
        "external_order_id": "RO-PREOTP", "reseller_id": 123,
        "source_service_id": "source-service", "source_plan_id": "source-plan",
        "target_app": "jiohotstar", "mobile": OLD_MOBILE,
        "mobile_change_count": count,
    })
    assert created is True
    assert result["mobile_change_count"] == count
    assert jobs.document["mobile_change_count"] == count
    if count == 1:
        with pytest.raises(ValueError):
            await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)


@pytest.mark.asyncio
async def test_gateway_one_replacement_then_rejects_third_distinct_entry(gateway_jobs):
    jobs = gateway_jobs()
    changed = await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)
    assert changed["mobile_change_count"] == 1
    assert changed["pre_otp_controls_allowed"] is True
    assert jobs.document["mobile_ciphertext"] == f"secret:{NEW_MOBILE}"
    assert jobs.document["otp_generation"] == 3
    with pytest.raises(ValueError):
        await service.change_external_mobile("RO-PREOTP", THIRD_MOBILE)
    assert jobs.document["mobile_change_count"] == 1
    assert jobs.document["mobile_ciphertext"] == f"secret:{NEW_MOBILE}"
    assert len(jobs.claims) == 1


@pytest.mark.asyncio
async def test_gateway_replacement_does_not_inherit_provider_recovery_window(gateway_jobs):
    job = _job(**dict.fromkeys(controls.OTP_PROVIDER_RECOVERY_FIELDS, "old-window"),
               otp_postcheck_error_retries=1)
    jobs = gateway_jobs(job)
    await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)
    assert not set(controls.OTP_PROVIDER_RECOVERY_FIELDS) & jobs.document.keys()
    assert "otp_postcheck_error_retries" not in jobs.document
    assert jobs.document["mobile_change_count"] == 1


@pytest.mark.asyncio
async def test_gateway_generation_snapshot_rejects_new_mobile_on_stale_confirmation(gateway_jobs):
    jobs = gateway_jobs()
    with pytest.raises(ValueError, match="mobile_change_request_changed"):
        await service.change_external_mobile("RO-PREOTP", NEW_MOBILE, expected_otp_generation=1)
    assert jobs.claims == []
    assert jobs.document["mobile_change_count"] == 0


@pytest.mark.asyncio
async def test_gateway_same_candidate_replay_reconciles_even_after_generation_advanced(gateway_jobs):
    jobs = gateway_jobs(_job(mobile_change_count=1, otp_generation=3, state="ready_stb"))
    state = await service.change_external_mobile("RO-PREOTP", OLD_MOBILE, expected_otp_generation=2)
    assert state["mobile_change_count"] == 1
    assert jobs.claims == []


@pytest.mark.asyncio
async def test_owner_can_cancel_held_order_without_reopening_customer_refund(gateway_jobs):
    jobs = gateway_jobs(_job(state="otp_retry_hold", otp_accepted_at=datetime.now(timezone.utc)))
    with pytest.raises(ValueError, match="cancel_requires_review"):
        await service.cancel_external_job("RO-PREOTP", "Customer refund", pre_otp_only=True)
    result = await service.cancel_external_job("RO-PREOTP", "Owner cancelled hold", pre_otp_only=False)
    assert result["status"] == "cancelled"
    assert result["pre_otp_cancel_confirmed"] is False
    assert "otp_accepted_at" in jobs.document


@pytest.mark.asyncio
async def test_gateway_same_number_retry_is_noop_after_consuming_replacement(gateway_jobs):
    jobs = gateway_jobs(_job(mobile_change_count=1))
    state = await service.change_external_mobile("RO-PREOTP", OLD_MOBILE)
    assert state["mobile_change_count"] == 1
    assert jobs.document["otp_generation"] == 2
    assert jobs.claims == []


@pytest.mark.asyncio
@pytest.mark.parametrize("counter", [-1, True, "0", {}, 1.0])
async def test_gateway_corrupt_counter_never_grants_replacement(gateway_jobs, counter):
    jobs = gateway_jobs(_job(mobile_change_count=counter))
    with pytest.raises(ValueError):
        await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)
    assert jobs.claims == []
    assert jobs.document["mobile_ciphertext"] == f"secret:{OLD_MOBILE}"


@pytest.mark.asyncio
async def test_gateway_legacy_audit_consumed_replacement_remains_exhausted(gateway_jobs):
    document = _job(audit=[{"note": "Customer changed mobile before submitting OTP."}])
    document.pop("mobile_change_count")
    jobs = gateway_jobs(document)
    with pytest.raises(ValueError):
        await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)
    assert jobs.claims == []


@pytest.mark.asyncio
@pytest.mark.parametrize("progress", [
    {"otp_accepted_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"same_mobile_reused_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"myjio_verified_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"tv_activation_step_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
])
async def test_gateway_sticky_progress_blocks_change_despite_preotp_state(gateway_jobs, progress):
    jobs = gateway_jobs(_job(**progress))
    with pytest.raises(ValueError):
        await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)
    assert jobs.claims == []


@pytest.mark.asyncio
@pytest.mark.parametrize("race", [
    {"otp_generation": 3},
    {"mobile_ciphertext": "replacement-won", "mobile_change_count": 1},
    {"otp_accepted_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"same_mobile_reused_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"lease_until": datetime(2099, 1, 1, tzinfo=timezone.utc)},
])
async def test_gateway_change_actual_cas_rejects_progress_between_preview_and_claim(gateway_jobs, race):
    jobs = gateway_jobs(before_claim=lambda document: document.update(race))
    with pytest.raises(ValueError):
        await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)
    assert len(jobs.claims) == 1
    assert jobs.document.get("mobile_change_count", 0) == race.get("mobile_change_count", 0)
    assert jobs.document["mobile_ciphertext"] == race.get("mobile_ciphertext", f"secret:{OLD_MOBILE}")


@pytest.mark.asyncio
async def test_preotp_gateway_cancellation_persists_explicit_refund_proof(gateway_jobs):
    jobs = gateway_jobs()
    result = await service.cancel_external_job("RO-PREOTP", "Customer cancelled", pre_otp_only=True)
    assert result["status"] == "cancelled"
    assert result["pre_otp_cancel_confirmed"] is True
    for field in ("otp_accepted", "number_verified", "same_mobile_reused", "activation_started"):
        assert result[field] is False
    assert jobs.document["pre_otp_cancel_confirmed"] is True
    assert jobs.document["otp_idle_cleanup_pending"] is True
    assert "mobile_ciphertext" not in jobs.document
    assert "otp_ciphertext" not in jobs.document
    replay = await service.cancel_external_job("RO-PREOTP", "Repeat", pre_otp_only=True)
    assert replay["pre_otp_cancel_confirmed"] is True
    assert len(jobs.claims) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("progress", [
    {"state": "ready_verify_otp"},
    {"state": "ready_stb"},
    {"otp_accepted_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"same_mobile_reused_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"attempts": {"verify_otp": 1}},
])
async def test_preotp_gateway_cancel_never_proves_safe_after_progress(gateway_jobs, progress):
    jobs = gateway_jobs(_job(**progress))
    with pytest.raises(ValueError):
        await service.cancel_external_job("RO-PREOTP", "Cancel", pre_otp_only=True)
    assert jobs.claims == []
    assert jobs.document.get("pre_otp_cancel_confirmed") is not True


@pytest.mark.asyncio
@pytest.mark.parametrize("race", [
    {"otp_accepted_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"same_mobile_reused_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"state": "ready_stb"},
    {"otp_generation": 3},
    {"lease_until": datetime(2099, 1, 1, tzinfo=timezone.utc)},
])
async def test_preotp_cancel_actual_cas_loses_to_progress_without_refund_proof(gateway_jobs, race):
    jobs = gateway_jobs(before_claim=lambda document: document.update(race))
    with pytest.raises(ValueError):
        await service.cancel_external_job("RO-PREOTP", "Cancel", pre_otp_only=True)
    assert len(jobs.claims) == 1
    assert jobs.document.get("pre_otp_cancel_confirmed") is not True
    assert jobs.document["state"] != "cancelled"


@pytest.mark.asyncio
async def test_prepaid_monthly_gateway_activation_cannot_authorize_initial_order_refund(gateway_jobs):
    jobs = gateway_jobs(_job(job_kind="monthly_activation", cycle_number=2))
    with pytest.raises(ValueError):
        await service.cancel_external_job("RO-PREOTP", "Cancel", pre_otp_only=True)
    assert jobs.claims == []
    assert jobs.document.get("pre_otp_cancel_confirmed") is not True


@pytest.mark.asyncio
async def test_legacy_cancelled_gateway_job_without_proof_requires_review(gateway_jobs):
    jobs = gateway_jobs(_job(state="cancelled"))
    with pytest.raises(ValueError):
        await service.cancel_external_job("RO-PREOTP", "Cancel", pre_otp_only=True)
    assert jobs.claims == []


@pytest.mark.asyncio
async def test_cancelled_gateway_job_with_corrupt_proof_requires_review(gateway_jobs):
    jobs = gateway_jobs(_job(state="cancelled", pre_otp_cancel_confirmed="true"))
    with pytest.raises(ValueError):
        await service.cancel_external_job("RO-PREOTP", "Cancel", pre_otp_only=True)
    assert jobs.claims == []


@pytest.mark.asyncio
async def test_cancelled_job_cannot_accept_later_customer_otp(gateway_jobs):
    jobs = gateway_jobs()
    await service.cancel_external_job("RO-PREOTP", "Cancel", pre_otp_only=True)
    with pytest.raises(ValueError):
        await service.submit_external_otp("RO-PREOTP", "123456", "late-otp")
    assert jobs.document["state"] == "cancelled"
    assert "otp_ciphertext" not in jobs.document
    assert "otp_accepted_at" not in jobs.document


@pytest.mark.asyncio
async def test_accepted_customer_otp_closes_controls_permanently(gateway_jobs):
    jobs = gateway_jobs()
    result = await service.submit_external_otp("RO-PREOTP", "123456", "first-otp")
    assert result["otp_accepted"] is True
    assert result["pre_otp_controls_allowed"] is False
    assert jobs.document.get("otp_accepted_at") is not None
    # An invalid-code/provider retry may regress state and remove transient receipt.
    jobs.document.update(state="awaiting_customer_otp")
    jobs.document.pop("otp_received_at", None)
    with pytest.raises(ValueError):
        await service.cancel_external_job("RO-PREOTP", "Cancel", pre_otp_only=True)
    with pytest.raises(ValueError):
        await service.change_external_mobile("RO-PREOTP", NEW_MOBILE)
    assert jobs.document["state"] == "awaiting_customer_otp"


@pytest.mark.asyncio
async def test_otp_submission_actual_cas_loses_to_customer_cancellation(gateway_jobs):
    def cancel(document):
        document.update(state="cancelled", pre_otp_cancel_confirmed=True)
        document.pop("mobile_ciphertext", None)
    jobs = gateway_jobs(before_claim=cancel)
    with pytest.raises(ValueError):
        await service.submit_external_otp("RO-PREOTP", "123456", "racing-otp")
    assert jobs.document["state"] == "cancelled"
    assert "otp_ciphertext" not in jobs.document
    assert "otp_accepted_at" not in jobs.document


def test_gateway_public_controls_are_secret_free_and_same_number_progress_is_explicit():
    now = datetime.now(timezone.utc)
    public = service._public_state(_job(
        state="ready_stb", same_mobile_reused_at=now, myjio_verified_at=now,
        otp_ciphertext="private-otp", audit=[{"note": "private-audit"}],
    ))
    assert public["otp_accepted"] is False
    assert public["number_verified"] is True
    assert public["activation_started"] is True
    assert public["same_mobile_reused"] is True
    assert public["pre_otp_controls_allowed"] is False
    assert "mobile_ciphertext" not in public
    assert "otp_ciphertext" not in public
    assert "audit" not in public
    assert OLD_MOBILE not in repr(public)


def _ott_order(**fields):
    return {
        "_id": "RO-PREOTP", "user_id": 123, "status": "processing",
        "fulfillment_mode": "jio_stb", "jio_automation_job_id": "JIO-RO-PREOTP",
        "final_price": 100.0, "payment_method": "wallet",
        **fields,
    }


@pytest.fixture
def ott_controls(monkeypatch):
    from utils import delivery

    def install(job=None, order=None, *, user_id=123, before_claim=None, refund_outage=False):
        jobs = Jobs(job or _job(job_source="ott"), before_claim=before_claim)
        orders = Jobs(order or _ott_order())
        query = SimpleNamespace(
            data="jio_cancel_confirm:JIO-RO-PREOTP", from_user=SimpleNamespace(id=user_id),
            answer=AsyncMock(), edit_message_text=AsyncMock(),
        )
        context = SimpleNamespace(
            user_data={"awaiting": "jio_otp:JIO-RO-PREOTP"},
            bot=SimpleNamespace(send_message=AsyncMock()),
        )

        async def credit_synthetic_order(order_id, reason, **kwargs):
            # This is never a real wallet operation: assert job fencing order.
            assert jobs.document["state"] == "cancelled"
            assert jobs.document["pre_otp_cancel_confirmed"] is True
            assert "mobile_ciphertext" not in jobs.document
            assert "otp_ciphertext" not in jobs.document
            assert kwargs["expected_status"] == orders.document["status"]
            assert kwargs["restore_reserved_stock"] is True
            if refund_outage and not orders.document.get("synthetic_outage_seen"):
                orders.document["synthetic_outage_seen"] = True
                raise RuntimeError("Synthetic refund service outage")
            orders.document.update(status="refunded", refund_amount=100.0)
            return True

        refund = AsyncMock(side_effect=credit_synthetic_order)
        monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
        monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
        monkeypatch.setattr(delivery, "refund_order_to_wallet", refund)
        return jobs, orders, query, context, refund
    return install


@pytest.mark.asyncio
@pytest.mark.parametrize("callback", ["jio_cancel_callback", "jio_cancel_confirm_callback"])
async def test_ott_cancel_callbacks_require_customer_ownership(ott_controls, callback):
    jobs, _orders, query, context, refund = ott_controls(user_id=999)
    await getattr(jio_automation, callback)(SimpleNamespace(callback_query=query), context)
    assert jobs.claims == []
    assert query.answer.await_args.kwargs["show_alert"] is True
    refund.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("callback", ["jio_cancel_callback", "jio_cancel_confirm_callback"])
async def test_ott_monthly_activation_cannot_refund_the_original_prepaid_order(ott_controls, callback):
    jobs, _orders, query, context, refund = ott_controls(
        job=_job(job_source="ott", job_kind="monthly_activation", cycle_number=2),
        order=_ott_order(status="completed"),
    )
    await getattr(jio_automation, callback)(SimpleNamespace(callback_query=query), context)
    assert jobs.claims == []
    assert jobs.document["state"] == "awaiting_customer_otp"
    refund.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", controls.IRREVERSIBLE_FIELDS)
async def test_ott_cancel_confirmation_requires_no_irreversible_progress(ott_controls, field):
    jobs, _orders, query, context, refund = ott_controls(
        job=_job(job_source="ott", **{field: datetime.now(timezone.utc)}),
    )
    await jio_automation.jio_cancel_confirm_callback(SimpleNamespace(callback_query=query), context)
    assert jobs.claims == []
    refund.assert_not_awaited()


@pytest.mark.asyncio
async def test_ott_cancel_prompt_only_confirms_and_does_not_modify_or_refund(ott_controls):
    jobs, _orders, query, context, refund = ott_controls()
    query.data = "jio_cancel:JIO-RO-PREOTP"
    await jio_automation.jio_cancel_callback(SimpleNamespace(callback_query=query), context)
    assert jobs.claims == []
    refund.assert_not_awaited()
    buttons = [button.callback_data
               for row in query.edit_message_text.await_args.kwargs["reply_markup"].inline_keyboard
               for button in row]
    assert "jio_cancel_confirm:JIO-RO-PREOTP" in buttons
    assert "jio_cancel_keep:JIO-RO-PREOTP" in buttons


@pytest.mark.asyncio
async def test_ott_cancel_rejects_unverified_upi_without_job_fence_or_credit(ott_controls):
    jobs, _orders, query, context, refund = ott_controls(order=_ott_order(payment_method="upi"))
    await jio_automation.jio_cancel_confirm_callback(SimpleNamespace(callback_query=query), context)
    assert jobs.claims == []
    refund.assert_not_awaited()


@pytest.mark.asyncio
async def test_ott_cancel_fences_job_and_removes_secrets_before_existing_refund(ott_controls):
    jobs, orders, query, context, refund = ott_controls()
    await jio_automation.jio_cancel_confirm_callback(SimpleNamespace(callback_query=query), context)
    refund.assert_awaited_once()
    assert jobs.document["state"] == "cancelled"
    assert jobs.document["customer_cancel_refund_pending"] is False
    assert jobs.document["customer_cancel_notice_sent_at"] is not None
    assert jobs.document["otp_idle_cleanup_pending"] is True
    assert orders.document["status"] == "refunded"
    assert context.user_data["awaiting"] is None
    assert context.bot.send_message.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("race", [
    {"otp_accepted_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"same_mobile_reused_at": datetime(2026, 10, 7, tzinfo=timezone.utc)},
    {"state": "ready_stb"},
    {"lease_until": datetime(2099, 1, 1, tzinfo=timezone.utc)},
])
async def test_ott_cancel_claim_losing_to_worker_or_otp_never_calls_refund(ott_controls, race):
    jobs, _orders, query, context, refund = ott_controls(before_claim=lambda document: document.update(race))
    await jio_automation.jio_cancel_confirm_callback(SimpleNamespace(callback_query=query), context)
    assert len(jobs.claims) == 1
    assert jobs.document.get("pre_otp_cancel_confirmed") is not True
    refund.assert_not_awaited()


@pytest.mark.asyncio
async def test_ott_confirmed_cancel_refund_outage_is_durable_and_replay_finishes_once(ott_controls):
    jobs, orders, query, context, refund = ott_controls(refund_outage=True)
    update = SimpleNamespace(callback_query=query)
    await jio_automation.jio_cancel_confirm_callback(update, context)
    assert jobs.document["state"] == "cancelled"
    assert jobs.document["pre_otp_cancel_confirmed"] is True
    assert jobs.document["customer_cancel_refund_pending"] is True
    assert "customer_cancel_refund_lock_until" not in jobs.document
    assert orders.document["status"] == "processing"
    # Advance synthetic retry eligibility, without any wall-clock sleep.
    jobs.document["customer_cancel_refund_retry_at"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    await jio_automation.jio_cancel_confirm_callback(update, context)
    assert orders.document["status"] == "refunded"
    assert jobs.document["customer_cancel_refund_pending"] is False
    assert refund.await_count == 2
    assert context.bot.send_message.await_count == 1
    # A third delivery/retry does not credit or send a second receipt.
    await jio_automation.jio_cancel_confirm_callback(update, context)
    assert refund.await_count == 2
    assert context.bot.send_message.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["completed", "cancelled", "refund_processing", "payment_pending"])
async def test_ott_cancel_refund_helper_cannot_credit_historical_or_owned_status(ott_controls, status):
    jobs, _orders, _query, _context, refund = ott_controls(
        job=_job(job_source="ott", state="cancelled", pre_otp_cancel_confirmed=True,
                 customer_cancelled_at=datetime.now(timezone.utc)),
        order=_ott_order(status=status),
    )
    assert await jio_automation._refund_cancelled_customer_job(jobs.document) is False
    refund.assert_not_awaited()


@pytest.mark.asyncio
async def test_ott_refund_helper_requires_matching_customer_and_automation_job(ott_controls):
    jobs, _orders, _query, _context, refund = ott_controls(
        job=_job(job_source="ott", state="cancelled", pre_otp_cancel_confirmed=True,
                 customer_cancelled_at=datetime.now(timezone.utc)),
        order=_ott_order(user_id=999, jio_automation_job_id="JIO-OTHER"),
    )
    assert await jio_automation._refund_cancelled_customer_job(jobs.document) is False
    refund.assert_not_awaited()
