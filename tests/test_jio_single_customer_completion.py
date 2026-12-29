"""Offline regressions for one final Jio receipt, not an intermediate DM."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from handlers import jio_automation
from tests.conftest import FakeCursor
from utils import delivery


@pytest.mark.parametrize("target_app", jio_automation.JIO_TARGET_APPS)
@pytest.mark.parametrize("job_kind", [None, "monthly_activation"])
@pytest.mark.asyncio
async def test_tv_checkpoint_never_sends_an_intermediate_customer_notice(
    monkeypatch, target_app, job_kind,
):
    now = datetime.now(timezone.utc)
    jobs = SimpleNamespace(find_one_and_update=AsyncMock(), update_one=AsyncMock())
    orders = SimpleNamespace(find_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    bot = SimpleNamespace(send_message=AsyncMock())
    job = {
        "_id": "JIO-CHECKPOINT", "order_id": "ORD-CHECKPOINT", "user_id": 123,
        "state": "ready_stb", "target_app": target_app,
        "tv_activation_step_at": now, "job_kind": job_kind,
    }

    await jio_automation._notify_tv_activation_step(SimpleNamespace(bot=bot), job, now)

    bot.send_message.assert_not_awaited()
    jobs.find_one_and_update.assert_not_awaited()
    jobs.update_one.assert_not_awaited()
    orders.find_one.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("checkpoint", [None, True, "opened", "2026-10-07T00:00:00Z", "future"])
async def test_unverified_open_flag_cannot_be_resolved_as_final_completion(monkeypatch, checkpoint):
    orders = SimpleNamespace(find_one=AsyncMock())
    complete = AsyncMock(return_value=True)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(delivery, "complete_automated_manual_order", complete)
    now = datetime.now(timezone.utc)
    if checkpoint == "future":
        checkpoint = now + timedelta(minutes=1)
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation._resolve_completed(SimpleNamespace(bot=bot), {
        "_id": "JIO-OPEN", "order_id": "ORD-OPEN", "state": "ready_stb",
        "tv_activation_step_at": checkpoint, "open_app": True,
    }, now, activation_early=True)

    orders.find_one.assert_not_awaited()
    complete.assert_not_awaited()
    bot.send_message.assert_not_awaited()


@pytest.mark.parametrize("state", ["ready_stb", "completed"])
@pytest.mark.asyncio
async def test_reconciler_uses_durable_checkpoint_for_early_standard_completion(
    monkeypatch, state,
):
    now = datetime.now(timezone.utc)
    job = {
        "_id": "JIO-CHECKPOINT", "order_id": "ORD-CHECKPOINT", "user_id": 123,
        "state": state, "target_app": "sonyliv", "tv_activation_step_at": now,
    }

    def find(query):
        early = "tv_activation_step_at" in query
        terminal = "bot_handled_at" in query and not early
        candidates = [job] if (early and state == "ready_stb") or (terminal and state == "completed") else []
        return FakeCursor(candidates)

    jobs = SimpleNamespace(
        find=Mock(side_effect=find), update_many=AsyncMock(),
        find_one_and_update=AsyncMock(return_value=job),
    )
    resolve = AsyncMock()
    checkpoint_notice = AsyncMock()
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "_resolve_completed", resolve)
    monkeypatch.setattr(jio_automation, "_notify_tv_activation_step", checkpoint_notice)
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation.reconcile_jio_automation_jobs(SimpleNamespace(bot=bot))

    checkpoint_notice.assert_not_awaited()
    bot.send_message.assert_not_awaited()
    assert resolve.await_count == 1
    assert resolve.await_args.kwargs == ({"activation_early": True} if state == "ready_stb" else {})
    for call in jobs.find.call_args_list:
        query = call.args[0]
        assert query["job_source"] == {"$ne": "reseller_gateway"}
        if "tv_activation_step_at" in query:
            assert query["tv_activation_step_at"]["$type"] == "date"
            assert query["activation_delivery_done_at"] == {"$exists": False}
            assert "bot_lock_until" in query["$or"][0]


@pytest.mark.parametrize("target_app, app_name", jio_automation.JIO_TARGET_APPS.items())
@pytest.mark.asyncio
async def test_completed_job_sends_one_standard_receipt_with_registered_mobile(
    monkeypatch, target_app, app_name,
):
    from support import order_service

    now = datetime.now(timezone.utc)
    order = {
        "_id": "ORD-DONE", "user_id": 123, "status": "processing",
        "service_id": "svc-1", "plan_id": "plan-1", "service_name": app_name,
        "fulfillment_mode": "jio_stb", "fulfillment_duration": "1 Month",
        "buyer_info": "9000100027", "quantity": 1, "final_price": 99,
    }
    orders = SimpleNamespace(
        find_one=AsyncMock(return_value=order),
        find_one_and_update=AsyncMock(return_value=order.copy()),
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)),
    )
    jobs = SimpleNamespace(update_one=AsyncMock())
    service = {
        "_id": "svc-1", "delivery_template": (
            f"🔐 Delivery Details\n{app_name} access was refreshed on your registered mobile number."
            "\n{account}\n\n{account}"
        ),
        "plans": [],
    }
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(delivery, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "decrypt_secret", lambda _value: "+91 98765 43210")
    monkeypatch.setattr(delivery, "services_col", lambda: SimpleNamespace(
        find_one=AsyncMock(return_value=service),
    ))
    monkeypatch.setattr(delivery, "_apply_completed_order_side_effects", AsyncMock(return_value={}))
    monkeypatch.setattr(delivery, "_post_purchase_to_channel", AsyncMock())
    monkeypatch.setattr(delivery, "notify_order_status_staff", AsyncMock())
    background = []
    monkeypatch.setattr(delivery, "_queue_background", lambda future, _label: background.append(future))
    monkeypatch.setattr(order_service, "sync_manual_order_status", AsyncMock())
    bot = SimpleNamespace(send_message=AsyncMock())
    job = {
        "_id": "JIO-ORD-DONE", "order_id": "ORD-DONE", "user_id": 123,
        "state": "completed", "target_app": target_app,
        "completed_at": now, "mobile_ciphertext": "encrypted-mobile",
    }

    await jio_automation._resolve_completed(SimpleNamespace(bot=bot), job, now)
    for future in background:
        await future

    bot.send_message.assert_awaited_once()
    message = bot.send_message.await_args.kwargs["text"]
    assert message.startswith("✅ Order Delivered Successfully!")
    assert "Order ID: ORD-DONE" in message
    assert message.count("Delivery Details") == 1
    assert message.count(f"{app_name} access refresh is complete.") == 1
    assert message.count("Registered mobile: 9000100022") == 1
    assert message.count(
        f"Open {app_name} and sign in using this registered mobile number to check your access."
    ) == 1
    assert "access was refreshed on your registered mobile number" not in message
    assert "9000100027" not in message  # The completed job's mobile takes priority.
    assert "activation step completed" not in message
    claim_filter, completion_update = orders.find_one_and_update.await_args.args
    assert claim_filter == {"_id": "ORD-DONE", "status": "processing"}
    assert completion_update["$set"]["status"] == "completed"
    assert completion_update["$set"]["account_details"] == (
        f"{app_name} access refresh is complete.\nRegistered mobile: 9000100022\n"
        f"Open {app_name} and sign in using this registered mobile number to check your access."
    )
    assert jobs.update_one.await_args.args[1]["$set"]["state"] == "delivered"


@pytest.mark.asyncio
async def test_completed_order_replay_does_not_send_a_second_final_receipt(monkeypatch):
    orders = SimpleNamespace(find_one=AsyncMock(return_value={
        "_id": "ORD-DELIVERED", "status": "completed",
    }), update_one=AsyncMock())
    jobs = SimpleNamespace(update_one=AsyncMock())
    complete = AsyncMock()
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(delivery, "complete_automated_manual_order", complete)
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation._resolve_completed(SimpleNamespace(bot=bot), {
        "_id": "JIO-ORD-DELIVERED", "order_id": "ORD-DELIVERED",
        "state": "completed", "target_app": "sonyliv",
    }, datetime.now(timezone.utc))

    complete.assert_not_awaited()
    bot.send_message.assert_not_awaited()
    assert jobs.update_one.await_args.args[1]["$set"]["state"] == "delivered"


@pytest.mark.asyncio
async def test_monthly_renewal_keeps_its_final_completion_notice(monkeypatch):
    now = datetime.now(timezone.utc)
    order = {"_id": "ORD-RENEW", "status": "completed", "completed_at": now}
    orders = SimpleNamespace(
        find_one=AsyncMock(return_value=order),
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)),
    )
    jobs = SimpleNamespace(update_one=AsyncMock())
    complete = AsyncMock()
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(delivery, "complete_automated_manual_order", complete)
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation._resolve_completed(SimpleNamespace(bot=bot), {
        "_id": "JIO-RENEW", "order_id": "ORD-RENEW", "user_id": 123,
        "state": "completed", "job_kind": "monthly_activation",
        "cycle_number": 2, "cycle_total": 2,
    }, now)

    complete.assert_not_awaited()
    bot.send_message.assert_awaited_once()
    message = bot.send_message.await_args.kwargs["text"]
    assert "Monthly activation completed" in message
    assert "Activation: 2/2" in message
    assert "All prepaid activations for this order are complete." in message
    assert orders.update_one.await_args_list[0].args[1]["$set"]["monthly_activation_completed"] == 2
    assert jobs.update_one.await_args.args[1]["$set"]["state"] == "delivered"


def test_completed_mobile_falls_back_to_validated_order_value(monkeypatch):
    monkeypatch.setattr(jio_automation, "decrypt_secret", Mock(side_effect=RuntimeError("bad key")))
    assert jio_automation._completed_jio_account_details(
        {"target_app": "sonyliv", "mobile_ciphertext": "invalid"},
        {"buyer_info": "+91 98765 43210"},
    ) == (
        "SonyLIV access refresh is complete.\nRegistered mobile: 9000100022\n"
        "Open SonyLIV and sign in using this registered mobile number to check your access."
    )


def test_completed_copy_never_echoes_unvalidated_customer_input():
    details = jio_automation._completed_jio_account_details(
        {"target_app": "sonyliv"}, {"buyer_info": "unsafe <b>arbitrary text</b>"},
    )
    assert details == (
        "SonyLIV access refresh is complete.\n"
        "Open SonyLIV and sign in using your registered mobile number to check your access."
    )
    assert "unsafe" not in details


@pytest.mark.parametrize("template", [
    "🔐 Delivery Details\n{account}",
    "Delivery Details:\n{account}\n\n{account}",
    "{account}\n{account}",
    "SonyLIV access refresh is complete.\nRegistered mobile: 9000100022",
])
def test_jio_render_removes_only_duplicate_heading_and_exact_generated_content(template):
    details = "SonyLIV access refresh is complete.\nRegistered mobile: 9000100022"
    service = {"delivery_template": template}
    rendered = delivery._delivery_details_block(service, {"fulfillment_mode": "jio_stb"}, details)

    assert rendered == details
    assert service["delivery_template"] == template  # Saved templates are never mutated.


def test_jio_render_preserves_distinct_saved_instructions_and_manual_override():
    service = {"delivery_template": "🔐 Delivery Details\nKeep your mobile registered.\n{account}"}
    order = {"fulfillment_mode": "jio_stb"}
    details = "SonyLIV access refresh is complete.\nRegistered mobile: 9000100022"

    assert delivery._delivery_details_block(service, order, details) == (
        f"Keep your mobile registered.\n{details}"
    )
    literal = "🔐 Delivery Details\nCustom manual body stays literal."
    assert delivery._delivery_details_block(service, order, details, literal) == literal


@pytest.mark.parametrize("app_name", jio_automation.JIO_TARGET_APPS.values())
@pytest.mark.parametrize("period", ["", "."])
def test_jio_render_deduplicates_only_its_same_app_legacy_refresh_line(app_name, period):
    legacy = f"{app_name} access was refreshed on your registered mobile number{period}"
    details = f"{app_name} access refresh is complete.\nRegistered mobile: 9000100022"
    rendered = delivery._delivery_details_block(
        {"delivery_template": f"{legacy}\n\n{legacy}\n\nKeep your mobile registered."},
        {"fulfillment_mode": "jio_stb"}, details,
    )

    assert rendered == f"Keep your mobile registered.\n\n{details}"


def test_pasted_sony_legacy_template_keeps_one_final_refresh_and_distinct_instructions():
    template = (
        "🔐 Delivery Details\n"
        "SonyLIV access was refreshed on your registered mobile number.\n\n"
        "🔐 Delivery Details\n"
        "SonyLIV access was refreshed on your registered mobile number\n\n"
        "Keep your mobile registered. Contact support if you cannot sign in."
    )
    details = jio_automation._completed_jio_account_details(
        {"target_app": "sonyliv"}, {"buyer_info": "9000100022"},
    )
    service = {"delivery_template": template}
    rendered = delivery._delivery_details_block(service, {"fulfillment_mode": "jio_stb"}, details)

    assert "Delivery Details" not in rendered  # The standard receipt provides the title.
    assert "access was refreshed" not in rendered
    assert rendered.count("SonyLIV access refresh is complete.") == 1
    assert rendered.count("Registered mobile: 9000100022") == 1
    assert rendered.count("Open SonyLIV and sign in") == 1
    assert "Keep your mobile registered. Contact support if you cannot sign in." in rendered
    assert service["delivery_template"] == template


def test_jio_legacy_cleanup_preserves_other_apps_and_longer_manual_instructions():
    saved_instruction = (
        "SonyLIV access was refreshed on your registered mobile number. Keep this number for renewals."
    )
    template = f"ZEE5 access was refreshed on your registered mobile number.\n{saved_instruction}"
    details = "SonyLIV access refresh is complete.\nRegistered mobile: 9000100022"

    assert delivery._delivery_details_block(
        {"delivery_template": template}, {"fulfillment_mode": "jio_stb"}, details,
    ) == f"{template}\n\n{details}"
    assert delivery._delivery_details_block(
        {"delivery_template": "SonyLIV access was refreshed on your registered mobile number."},
        {"fulfillment_mode": "manual"}, details,
    ) == (
        "SonyLIV access was refreshed on your registered mobile number.\n\n📄 Details:\n"
        f"{details}"
    )


@pytest.mark.parametrize("fulfillment_mode", ["auto", "shared", "manual", "telegram"])
def test_non_jio_template_render_is_unchanged(fulfillment_mode):
    order = {"fulfillment_mode": fulfillment_mode}
    template = "🔐 Delivery Details\n{account}\n\n{account}"
    details = "Account credential"

    assert delivery._delivery_details_block({"delivery_template": template}, order, details) == (
        "🔐 Delivery Details\nAccount credential\n\nAccount credential"
    )
    assert delivery._delivery_details_block(
        {"delivery_template": "Keep this static template."}, order, details,
    ) == "Keep this static template.\n\n📄 Details:\nAccount credential"
