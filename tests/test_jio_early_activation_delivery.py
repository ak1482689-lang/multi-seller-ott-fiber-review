"""Offline activation delivery: one receipt while the worker still owns cleanup."""
import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from operator import ge, gt, le, lt
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pymongo import ReturnDocument

from handlers import jio_automation
from tests.conftest import FakeCursor
from utils import delivery

_MISSING = object()


def _get(document, path):
    value = document
    for key in path.split("."):
        if not isinstance(value, dict) or key not in value:
            return _MISSING
        value = value[key]
    return value


def _matches(document, query):
    for key, condition in query.items():
        if key == "$or":
            if not any(_matches(document, item) for item in condition):
                return False
            continue
        if key == "$nor":
            if any(_matches(document, item) for item in condition):
                return False
            continue
        value = _get(document, key)
        if not isinstance(condition, dict):
            if (None if value is _MISSING else value) != condition:
                return False
            continue
        for operator, expected in condition.items():
            if operator == "$exists" and (value is not _MISSING) != expected:
                return False
            if operator == "$type" and not (expected == "date" and isinstance(value, datetime)):
                return False
            if operator == "$ne" and value is not _MISSING and value == expected:
                return False
            if operator == "$in" and value not in expected:
                return False
            if operator == "$nin" and value in expected:
                return False
            if operator in {"$lt", "$lte", "$gt", "$gte"}:
                if value is _MISSING or value is None:
                    return False
                if isinstance(value, datetime) and isinstance(expected, datetime):
                    value = jio_automation.ensure_utc(value)
                    expected = jio_automation.ensure_utc(expected)
                comparisons = {"$lt": lt, "$lte": le, "$gt": gt, "$gte": ge}
                try:
                    if not comparisons[operator](value, expected):
                        return False
                except TypeError:
                    return False
    return True


def _apply(document, update):
    for operator, fields in update.items():
        for path, value in fields.items():
            keys = path.split(".")
            parent = document
            for key in keys[:-1]:
                parent = parent.setdefault(key, {})
            key = keys[-1]
            if operator == "$set":
                parent[key] = deepcopy(value)
            elif operator == "$unset":
                parent.pop(key, None)
            elif operator == "$push":
                parent.setdefault(key, []).append(deepcopy(value))
            elif operator == "$inc":
                parent[key] = parent.get(key, 0) + value


class OfflineCollection:
    """Small atomic Mongo fake supporting this reconciler's real query guards."""
    def __init__(self, documents):
        self.documents = {document["_id"]: deepcopy(document) for document in documents}
        self.queries = []
        self.updates = []
        self.claims = []

    async def find_one(self, query):
        for document in self.documents.values():
            if _matches(document, query):
                return deepcopy(document)
        return None

    def find(self, query):
        self.queries.append(deepcopy(query))
        return FakeCursor([
            deepcopy(document) for document in self.documents.values() if _matches(document, query)
        ])

    async def update_one(self, query, update):
        self.updates.append((deepcopy(query), deepcopy(update)))
        for document in self.documents.values():
            if _matches(document, query):
                _apply(document, update)
                return SimpleNamespace(matched_count=1, modified_count=1)
        return SimpleNamespace(matched_count=0, modified_count=0)

    async def find_one_and_update(self, query, update, return_document=None):
        self.claims.append((deepcopy(query), deepcopy(update)))
        for document in self.documents.values():
            if _matches(document, query):
                before = deepcopy(document)
                _apply(document, update)
                return deepcopy(document) if return_document == ReturnDocument.AFTER else before
        return None

    async def update_many(self, query, update):
        for document in self.documents.values():
            if _matches(document, query):
                _apply(document, update)


def _job(now, **overrides):
    return {
        "_id": "JIO-ORD-ACTIVE", "order_id": "ORD-ACTIVE", "user_id": 123,
        "target_app": "sonyliv", "state": "ready_stb", "created_at": now,
        "updated_at": now, "tv_activation_step_at": now,
        "lease_owner": "local-worker", "lease_until": now + timedelta(minutes=10),
        "device_session_fence": "fence-7", "mobile_ciphertext": "encrypted-mobile",
        "otp_ciphertext": "encrypted-otp", "job_expires_at": now + timedelta(minutes=10),
        **overrides,
    }


def _order(now, **overrides):
    return {
        "_id": "ORD-ACTIVE", "user_id": 123, "status": "processing",
        "service_id": "service-1", "plan_id": "plan-1", "service_name": "SonyLIV",
        "fulfillment_mode": "jio_stb", "fulfillment_duration": "1 Month",
        "jio_automation_job_id": "JIO-ORD-ACTIVE", "buyer_info": "9000100022",
        "quantity": 1, "final_price": 199, **overrides,
    }


def _wire(monkeypatch, now, *, job=None, order=None, missing_order=False):
    from support import order_service

    jobs = OfflineCollection([job or _job(now)])
    orders = OfflineCollection([] if missing_order else [order or _order(now)])
    service = {
        "_id": "service-1", "name": "SonyLIV", "plans": [],
        "delivery_template": "🔐 Delivery Details\n{account}\n\n{account}",
    }
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "decrypt_secret", lambda _: "9000100022")
    monkeypatch.setattr(delivery, "orders_col", lambda: orders)
    monkeypatch.setattr(delivery, "services_col", lambda: SimpleNamespace(find_one=AsyncMock(return_value=service)))
    monkeypatch.setattr(delivery, "users_col", lambda: SimpleNamespace(find_one=AsyncMock(return_value={})))
    financial = AsyncMock(return_value={})
    monkeypatch.setattr(delivery, "_apply_completed_order_side_effects", financial)
    post_purchase = AsyncMock()
    monkeypatch.setattr(delivery, "_post_purchase_to_channel", post_purchase)
    monkeypatch.setattr(delivery, "notify_order_status_staff", AsyncMock())
    monkeypatch.setattr(order_service, "sync_manual_order_status", AsyncMock())
    pending = []
    monkeypatch.setattr(delivery, "_queue_background", lambda future, _: pending.append(future))
    owner_notice = AsyncMock()
    monkeypatch.setattr(jio_automation, "_notify_admins", owner_notice)
    bot = SimpleNamespace(send_message=AsyncMock())
    return SimpleNamespace(
        jobs=jobs, orders=orders, bot=bot, context=SimpleNamespace(bot=bot),
        financial=financial, post_purchase=post_purchase, pending=pending,
        owner_notice=owner_notice,
    )


async def _drain(state):
    for future in state.pending:
        await future
    state.pending.clear()


@pytest.mark.parametrize("target_app", jio_automation.JIO_TARGET_APPS)
@pytest.mark.asyncio
async def test_real_early_completion_sends_one_standard_receipt_and_retains_worker_fence(monkeypatch, target_app):
    now = datetime.now(timezone.utc)
    state = _wire(monkeypatch, now, job=_job(now, target_app=target_app, job_expires_at=now - timedelta(seconds=1)))
    before = deepcopy(state.jobs.documents["JIO-ORD-ACTIVE"])

    await jio_automation.reconcile_jio_automation_jobs(state.context)
    await _drain(state)
    await jio_automation.reconcile_jio_automation_jobs(state.context)

    active = state.jobs.documents["JIO-ORD-ACTIVE"]
    assert active["state"] == "ready_stb"
    assert isinstance(active["activation_delivery_done_at"], datetime)
    assert not {"bot_handled_at", "bot_lock_until", "purge_at"} & active.keys()
    for field in ("lease_owner", "lease_until", "device_session_fence", "mobile_ciphertext", "otp_ciphertext", "updated_at"):
        assert active[field] == before[field]
    order = state.orders.documents["ORD-ACTIVE"]
    assert order["status"] == "completed"
    assert order["completion_side_effects_state"] == "processing"
    assert order["delivery_notification_state"] == "sent"
    assert order["completed_at"] and order["expiry_date"]
    state.financial.assert_awaited_once()
    state.post_purchase.assert_awaited_once()
    state.bot.send_message.assert_awaited_once()
    text = state.bot.send_message.await_args.kwargs["text"]
    assert text.startswith("✅ Order Delivered Successfully!")
    assert text.count("Delivery Details") == 1
    assert text.count("Registered mobile: 9000100022") == 1
    assert "activation step completed" not in text
    claim = state.orders.claims[0]
    assert claim[0] == {"_id": "ORD-ACTIVE", "status": "processing"}
    for field in ("confirmed_at", "completed_at", "expiry_date", "account_details", "delivery_notification_state", "completion_side_effects_state"):
        assert field in claim[1]["$set"]

    active["state"] = "completed"
    active["completed_at"] = now + timedelta(seconds=10)
    await jio_automation.reconcile_jio_automation_jobs(state.context)

    assert active["state"] == "delivered"
    assert active["bot_handled_at"] and active["purge_at"]
    assert "mobile_ciphertext" not in active and "otp_ciphertext" not in active
    state.financial.assert_awaited_once()
    state.bot.send_message.assert_awaited_once()


@pytest.mark.parametrize("checkpoint", [None, True, "Open", "2026-10-07T00:00:00Z", "future"])
@pytest.mark.asyncio
async def test_unverified_checkpoint_flags_never_complete(monkeypatch, checkpoint):
    now = datetime.now(timezone.utc)
    if checkpoint == "future":
        checkpoint = now + timedelta(days=1)
    state = _wire(monkeypatch, now, job=_job(now, tv_activation_step_at=checkpoint, open_app=True))

    await jio_automation.reconcile_jio_automation_jobs(state.context)

    assert state.orders.documents["ORD-ACTIVE"]["status"] == "processing"
    state.bot.send_message.assert_not_awaited()
    state.financial.assert_not_awaited()
    assert "activation_delivery_done_at" not in state.jobs.documents["JIO-ORD-ACTIVE"]


@pytest.mark.parametrize("status", ["cancelled", "refunded", "pending", "payment_pending", "missing", "different_job", "different_buyer"])
@pytest.mark.asyncio
async def test_early_delivery_honors_order_owner_and_current_status(monkeypatch, status):
    now = datetime.now(timezone.utc)
    order = _order(now, status="processing" if status in {"different_job", "different_buyer"} else status)
    if status == "different_job":
        order["jio_automation_job_id"] = "JIO-NEW-OWNER"
    if status == "different_buyer":
        order["user_id"] = 456
    state = _wire(monkeypatch, now, order=order, missing_order=status == "missing")

    await jio_automation.reconcile_jio_automation_jobs(state.context)

    state.financial.assert_not_awaited()
    state.bot.send_message.assert_not_awaited()
    active = state.jobs.documents["JIO-ORD-ACTIVE"]
    assert active["state"] == "ready_stb"
    assert active["lease_owner"] == "local-worker"
    assert not {"activation_delivery_done_at", "bot_handled_at", "purge_at", "bot_lock_until"} & active.keys()


@pytest.mark.asyncio
async def test_locked_candidates_and_reseller_jobs_do_not_starve_eligible_early_delivery(monkeypatch):
    now = datetime.now(timezone.utc)
    state = _wire(monkeypatch, now)
    eligible = state.jobs.documents["JIO-ORD-ACTIVE"]
    locked = {
        f"JIO-LOCKED-{index}": _job(now, _id=f"JIO-LOCKED-{index}", bot_lock_until=now + timedelta(minutes=1))
        for index in range(20)
    }
    reseller = _job(now, _id="JIO-RESELLER", job_source="reseller_gateway")
    state.jobs.documents = {**locked, reseller["_id"]: reseller, eligible["_id"]: eligible}

    await asyncio.gather(
        jio_automation.reconcile_jio_automation_jobs(state.context),
        jio_automation.reconcile_jio_automation_jobs(state.context),
    )
    await _drain(state)

    state.financial.assert_awaited_once()
    state.bot.send_message.assert_awaited_once()
    assert eligible["activation_delivery_done_at"]
    assert "activation_delivery_done_at" not in reseller
    checkpoint_queries = [query for query in state.jobs.queries if "tv_activation_step_at" in query]
    assert checkpoint_queries
    assert all(query["job_source"] == {"$ne": "reseller_gateway"} and "$or" in query for query in checkpoint_queries)
    early_claim = next(claim for claim in state.jobs.claims if "tv_activation_step_at" in claim[0])
    assert early_claim[0]["state"] == "ready_stb"
    assert early_claim[0]["activation_delivery_done_at"] == {"$exists": False}
    assert timedelta(minutes=1, seconds=59) < early_claim[1]["$set"]["bot_lock_until"] - now < timedelta(minutes=2, seconds=1)


@pytest.mark.asyncio
async def test_standard_delivery_and_financial_failures_keep_existing_durable_recovery_fields(monkeypatch):
    now = datetime.now(timezone.utc)
    state = _wire(monkeypatch, now)
    state.financial.side_effect = RuntimeError("offline financial write failure")
    state.bot.send_message.side_effect = RuntimeError("offline Telegram failure")

    await jio_automation.reconcile_jio_automation_jobs(state.context)
    await _drain(state)

    order = state.orders.documents["ORD-ACTIVE"]
    assert order["status"] == "completed"
    assert order["completion_side_effects_state"] == "processing"
    assert order["delivery_notification_state"] == "retry"
    assert order["delivery_notification_next_attempt_at"]
    assert state.jobs.documents["JIO-ORD-ACTIVE"]["state"] == "ready_stb"
    assert state.jobs.documents["JIO-ORD-ACTIVE"]["mobile_ciphertext"] == "encrypted-mobile"
    state.jobs.documents["JIO-ORD-ACTIVE"]["state"] = "completed"
    state.bot.send_message.reset_mock(side_effect=True)
    await jio_automation.reconcile_jio_automation_jobs(state.context)
    state.bot.send_message.assert_not_awaited()
    state.financial.assert_awaited_once()

    order["delivery_notification_next_attempt_at"] = now - timedelta(seconds=1)
    assert await delivery.recover_order_delivery_notifications(state.context) == 1
    state.bot.send_message.assert_awaited_once()
    assert order["delivery_notification_state"] == "sent"
    state.financial.assert_awaited_once()


@pytest.mark.parametrize("state_name", ["completed", "manual_review", "failed"])
@pytest.mark.asyncio
async def test_cleanup_failure_after_checkpoint_notifies_owner_without_customer_failure(monkeypatch, state_name):
    now = datetime.now(timezone.utc)
    state = _wire(monkeypatch, now, job=_job(
        now, state=state_name, tv_cleanup_state="needs_attention",
        tv_cleanup_failure_message="TV close failed", failure_message="TV close failed",
    ))
    manual_staff = AsyncMock()
    monkeypatch.setattr(delivery, "notify_manual_order_staff", manual_staff)

    await jio_automation.reconcile_jio_automation_jobs(state.context)
    await _drain(state)
    await jio_automation.reconcile_jio_automation_jobs(state.context)

    assert state.orders.documents["ORD-ACTIVE"]["status"] == "completed"
    assert state.jobs.documents["JIO-ORD-ACTIVE"]["state"] == "delivered"
    state.bot.send_message.assert_awaited_once()
    assert "Order Delivered Successfully" in state.bot.send_message.await_args.kwargs["text"]
    state.owner_notice.assert_awaited_once()
    assert "cleanup needs attention" in state.owner_notice.await_args.args[1]
    assert "Do not redeliver or charge" in state.owner_notice.await_args.args[1]
    manual_staff.assert_not_awaited()


@pytest.mark.asyncio
async def test_refund_after_early_delivery_is_never_restored_at_terminal_cleanup(monkeypatch):
    now = datetime.now(timezone.utc)
    state = _wire(monkeypatch, now)
    await jio_automation.reconcile_jio_automation_jobs(state.context)
    await _drain(state)
    order = state.orders.documents["ORD-ACTIVE"]
    order.update(status="refunded", jio_automation_state="owner_refunded")
    state.jobs.documents["JIO-ORD-ACTIVE"]["state"] = "completed"

    await jio_automation.reconcile_jio_automation_jobs(state.context)

    assert order["status"] == "refunded" and order["jio_automation_state"] == "owner_refunded"
    assert state.jobs.documents["JIO-ORD-ACTIVE"]["state"] == "delivered"
    state.financial.assert_awaited_once()
    state.bot.send_message.assert_awaited_once()


def _monthly(now, *, cycle=2, total=3):
    return (
        _job(now, job_kind="monthly_activation", cycle_number=cycle, cycle_total=total),
        _order(now, status="completed", completed_at=now - timedelta(days=31),
               monthly_activation_started_at=now - timedelta(days=31),
               monthly_activation_completed=cycle - 1, monthly_activation_total=total,
               monthly_activation_queued_cycle=cycle, monthly_activation_state="processing"),
    )


@pytest.mark.asyncio
async def test_monthly_cycle_early_and_terminal_receipt_once_without_financial_replay(monkeypatch):
    now = datetime.now(timezone.utc)
    job, order = _monthly(now)
    state = _wire(monkeypatch, now, job=job, order=order)

    await jio_automation.reconcile_jio_automation_jobs(state.context)
    active = state.jobs.documents[job["_id"]]
    paid_order = state.orders.documents[order["_id"]]
    assert paid_order["monthly_activation_completed"] == 2
    assert paid_order["monthly_activation_notifications"]["2"]["sent_at"]
    assert active["activation_delivery_cycle"] == 2
    assert active["state"] == "ready_stb" and "bot_handled_at" not in active
    assert active["mobile_ciphertext"] == "encrypted-mobile"
    assert active["lease_owner"] == "local-worker"
    active["state"] = "completed"
    await jio_automation.reconcile_jio_automation_jobs(state.context)
    await jio_automation.reconcile_jio_automation_jobs(state.context)

    state.bot.send_message.assert_awaited_once()
    text = state.bot.send_message.await_args.kwargs["text"]
    assert "Monthly activation completed" in text and "Activation: 2/3" in text
    state.financial.assert_not_awaited()
    state.post_purchase.assert_not_awaited()
    assert paid_order["final_price"] == 199
    assert active["state"] == "delivered" and "mobile_ciphertext" not in active


@pytest.mark.parametrize("terminal", [False, True])
@pytest.mark.asyncio
async def test_monthly_failed_notice_retries_without_duplicate_cycle_or_fake_delivery(monkeypatch, terminal):
    now = datetime.now(timezone.utc)
    job, order = _monthly(now, total=2)
    if terminal:
        job["state"] = "completed"
    state = _wire(monkeypatch, now, job=job, order=order)
    state.bot.send_message.side_effect = RuntimeError("offline Telegram failure")

    await jio_automation.reconcile_jio_automation_jobs(state.context)

    active = state.jobs.documents[job["_id"]]
    paid_order = state.orders.documents[order["_id"]]
    assert paid_order["monthly_activation_completed"] == 2
    assert paid_order["monthly_activation_notifications"]["2"]["state"] == "retry"
    assert not {"activation_delivery_done_at", "bot_handled_at", "purge_at", "bot_lock_until"} & active.keys()
    assert active["mobile_ciphertext"] == "encrypted-mobile"
    state.bot.send_message.reset_mock(side_effect=True)

    await jio_automation.reconcile_jio_automation_jobs(state.context)

    state.bot.send_message.assert_awaited_once()
    assert "All prepaid activations" in state.bot.send_message.await_args.kwargs["text"]
    assert paid_order["monthly_activation_completed"] == 2
    assert paid_order["monthly_activation_notifications"]["2"]["state"] == "sent"
    assert active["activation_delivery_done_at"]
    assert active["state"] == ("delivered" if terminal else "ready_stb")
    state.financial.assert_not_awaited()


@pytest.mark.asyncio
async def test_monthly_logical_cycle_notice_claim_prevents_competing_job_duplicate(monkeypatch):
    now = datetime.now(timezone.utc)
    job, order = _monthly(now)
    state = _wire(monkeypatch, now, job=job, order=order)
    duplicate = {**job, "_id": "JIO-DUPLICATE", "state": "completed"}
    state.jobs.documents[duplicate["_id"]] = deepcopy(duplicate)
    # Terminal compatibility permits an old cycle's completed worker report;
    # the order's cycle receipt claim, not its worker id, owns this notice.
    state.orders.documents[order["_id"]].pop("jio_automation_job_id")

    await asyncio.gather(
        jio_automation._resolve_completed(state.context, {**job, "state": "completed"}, now),
        jio_automation._resolve_completed(state.context, duplicate, now),
    )

    state.bot.send_message.assert_awaited_once()
    assert state.orders.documents[order["_id"]]["monthly_activation_completed"] == 2
    state.financial.assert_not_awaited()


@pytest.mark.asyncio
async def test_monthly_requeue_discards_previous_activation_and_cleanup_markers(monkeypatch):
    now = datetime.now(timezone.utc)
    job, order = _monthly(now)
    job.update(state="delivered", activation_delivery_done_at=now, activation_delivery_cycle=2,
               tv_cleanup_state="needs_attention", tv_cleanup_notice_sent_at=now,
               bot_handled_at=now, purge_at=now + timedelta(days=90))
    job.update(dict.fromkeys(jio_automation.OTP_PROVIDER_RECOVERY_FIELDS, "old-window"))
    job.update(otp_postcheck_error_retries=1, otp_request_warning="old-warning")
    job.update(invalid_otp_entries_total=6, otp_hold_count=1, otp_hold_started_at=now,
               otp_hold_until=now, otp_hold_released_at=now)
    order.update(monthly_activation_completed=2, monthly_activation_state="scheduled",
                 monthly_activation_next_at=now)
    state = _wire(monkeypatch, now, job=job, order=order)
    monkeypatch.setattr(jio_automation, "plan_jio_automation_enabled", lambda *_: True)
    monkeypatch.setattr(jio_automation, "encrypt_secret", lambda _: "next-cycle-mobile")
    plan = {"plan_id": "plan-1", "jio_automation": {"target_app": "sonyliv"}}

    result = await jio_automation.queue_jio_monthly_activation(order, {"_id": "service-1"}, plan, state.context)

    assert result == "queued"
    active = state.jobs.documents[job["_id"]]
    assert active["cycle_number"] == 3 and active["state"] == "ready_request_otp"
    assert not {
        "tv_activation_step_at", "activation_delivery_done_at", "activation_delivery_cycle",
        "tv_cleanup_state", "tv_cleanup_notice_sent_at", "bot_handled_at", "purge_at",
    } & active.keys()
    assert not set(jio_automation.OTP_PROVIDER_RECOVERY_FIELDS) & active.keys()
    assert "otp_postcheck_error_retries" not in active and "otp_request_warning" not in active
    assert not {"invalid_otp_entries_total", "otp_hold_count", "otp_hold_started_at", "otp_hold_until",
                "otp_hold_released_at"} & active.keys()
    state.bot.send_message.reset_mock()
    await jio_automation.reconcile_jio_automation_jobs(state.context)
    state.bot.send_message.assert_not_awaited()
    assert state.orders.documents[order["_id"]]["monthly_activation_completed"] == 2
