from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest
from cryptography.fernet import Fernet
from pymongo.errors import PyMongoError

from admin import services as admin_services
from handlers import jio_automation
from tests.conftest import unwrap
from workers.jio_stb_worker import (
    JIOHOME_PACKAGE,
    MOBILE_ALREADY_REGISTERED,
    MYJIO_PACKAGE,
    OTP_REQUESTED,
    VERIFIED_STB_PROFILE,
    AdbDevice,
    JioWorker,
    WorkerConfig,
    WorkerError,
)


@pytest.fixture(autouse=True)
def isolated_worker_clock(monkeypatch):
    """Worker clock mocks must not replace time.sleep for Mongo threads."""
    from workers import jio_stb_worker

    clock = jio_stb_worker.time
    monkeypatch.setattr(jio_stb_worker, "time", SimpleNamespace(
        monotonic=clock.monotonic, sleep=clock.sleep,
    ))


def _enabled_plan():
    return {
        "plan_id": "plan-1",
        "name": "JioHotstar",
        "duration": "1 Month",
        "delivery_mode": "manual",
        "jio_automation": {
            "enabled": True,
            "profile": jio_automation.PROFILE_NAME,
            "target_app": "jiohotstar",
            "clear_app_data": True,
            "open_app": True,
        },
    }


def test_ott_and_reseller_use_one_queue_occupancy_filter():
    from reseller_gateway import service as gateway_service

    now = datetime.now(timezone.utc)
    query = jio_automation.queue_occupancy_filter(now)
    assert gateway_service.queue_occupancy_filter(now) == query
    assert "job_source" not in str(query)
    assert "awaiting_customer_resend" not in str(query)
    assert "awaiting_customer_otp" in str(query)


def test_worker_mongo_operations_have_bounded_network_waits(monkeypatch):
    captured = {}

    class FakeDatabase:
        def __getitem__(self, _name):
            return Mock()

    class FakeClient:
        def __getitem__(self, _name):
            return FakeDatabase()

    def fake_mongo_client(uri, **kwargs):
        captured["uri"] = uri
        captured["kwargs"] = kwargs
        return FakeClient()

    monkeypatch.setattr(
        "workers.jio_stb_worker.MongoClient", fake_mongo_client
    )
    config = SimpleNamespace(
        mongo_uri="mongodb://example.invalid",
        mongo_db_name="ott_bot",
        encryption_key=Fernet.generate_key().decode("ascii"),
    )

    JioWorker(config)

    assert captured["uri"] == config.mongo_uri
    assert captured["kwargs"]["serverSelectionTimeoutMS"] == 10_000
    assert captured["kwargs"]["connectTimeoutMS"] == 10_000
    assert captured["kwargs"]["socketTimeoutMS"] == 15_000
    assert captured["kwargs"]["waitQueueTimeoutMS"] == 10_000


@pytest.mark.parametrize(
    ("service", "plan", "expected"),
    [
        ({"name": "Jio Hotstar"}, {"name": "Monthly"}, "jiohotstar"),
        ({"name": "ZEE 5 Premium"}, {"name": "Monthly"}, "zee5"),
        ({"name": "Hoichoi"}, {"name": "Annual"}, "hoichoi"),
        ({"name": "Sony Liv"}, {"name": "Premium"}, "sonyliv"),
        ({"name": "Sony"}, {"name": "Premium"}, "sonyliv"),
        (
            {"name": "Premium", "parent_service_name": "Hotstar"},
            {"name": "Monthly"},
            "jiohotstar",
        ),
    ],
)
def test_supported_service_names_select_the_tv_app(service, plan, expected):
    assert jio_automation.detect_jio_target_app(service, plan) == expected


def test_plan_name_wins_if_parent_name_mentions_a_different_supported_app():
    service = {"name": "SonyLIV", "parent_service_name": "Hotstar"}
    plan = {"name": "ZEE5 Monthly"}

    assert jio_automation.detect_jio_target_app(service, plan) == "zee5"


def test_new_supported_manual_plan_is_automatically_configured():
    plan = {
        "name": "Premium Monthly",
        "delivery_mode": "manual",
        "required_info_mode": "inherit",
        "required_info": "",
        "jio_automation": {"enabled": False},
    }

    changed = jio_automation.apply_automatic_jio_plan_defaults(
        plan, {"name": "ZEE5"}
    )

    assert changed is True
    assert plan["jio_automation"]["enabled"] is True
    assert plan["jio_automation"]["target_app"] == "zee5"
    assert plan["required_info_mode"] == "custom"
    assert "10-digit mobile number" in plan["required_info"]
    assert "ZEE5" in plan["required_info"]


def test_unrelated_or_automatic_delivery_plan_is_not_auto_configured():
    unrelated = {"name": "Netflix", "delivery_mode": "manual"}
    automatic = {"name": "SonyLIV", "delivery_mode": "auto"}

    assert not jio_automation.apply_automatic_jio_plan_defaults(
        unrelated, {"name": "Netflix"}
    )
    assert not jio_automation.apply_automatic_jio_plan_defaults(
        automatic, {"name": "SonyLIV"}
    )


def test_normalize_indian_mobile_accepts_common_formats():
    assert jio_automation.normalize_indian_mobile("98765 43210") == "9000100022"
    assert jio_automation.normalize_indian_mobile("+919000100022") == "9000100022"
    assert jio_automation.normalize_indian_mobile("09876543210") == "9000100022"
    assert jio_automation.normalize_indian_mobile("12345") is None
    assert jio_automation.normalize_indian_mobile("5876543210") is None


def test_encrypt_secret_round_trip_and_mask(monkeypatch):
    key = Fernet.generate_key().decode("ascii")
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENCRYPTION_KEY", key)
    ciphertext = jio_automation.encrypt_secret("9000100022")
    assert "9000100022" not in ciphertext
    assert jio_automation.decrypt_secret(ciphertext) == "9000100022"
    assert jio_automation.display_mobile("9000100022") == "9000100022"


def test_plan_switch_requires_global_switch_and_manual_mode(monkeypatch):
    plan = _enabled_plan()
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", False)
    assert jio_automation.plan_jio_automation_enabled(plan) is False
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    assert jio_automation.plan_jio_automation_enabled(plan) is True
    plan["delivery_mode"] = "auto"
    assert jio_automation.plan_jio_automation_enabled(plan) is False


def test_checkout_rules_apply_to_configured_plan_while_global_switch_is_off(monkeypatch):
    plan = _enabled_plan()
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", False)

    assert jio_automation.plan_jio_automation_configured(plan) is True
    assert jio_automation.plan_jio_automation_enabled(plan) is False


@pytest.mark.asyncio
async def test_jio_checkout_rejects_invalid_mobile_before_payment(monkeypatch):
    from handlers import catalog

    plan = _enabled_plan()
    service = {"_id": "svc-1", "name": "Hoichoi", "plans": [plan]}
    monkeypatch.setattr(catalog, "find_service_by_id", AsyncMock(return_value=service))
    monkeypatch.setattr(catalog, "find_available_plan", lambda _service, _plan_id: plan)
    render = AsyncMock()
    monkeypatch.setattr(catalog, "_render_payment_methods", render)
    message = SimpleNamespace(text="not a mobile", reply_text=AsyncMock())
    context = SimpleNamespace(user_data={
        "awaiting": "required_info",
        "order_flow": {
            "service_id": "svc-1",
            "plan_id": "plan-1",
            "checkout_id": "checkout-1",
        },
    })

    await catalog.handle_required_info_input(
        SimpleNamespace(message=message), context
    )

    assert context.user_data["awaiting"] == "required_info"
    assert "required_info_value" not in context.user_data["order_flow"]
    assert "valid 10-digit" in message.reply_text.await_args.args[0]
    render.assert_not_awaited()


@pytest.mark.asyncio
async def test_jio_checkout_normalizes_mobile_and_forces_quantity_one(monkeypatch):
    from handlers import catalog

    plan = _enabled_plan()
    plan["price"] = 99
    service = {"_id": "svc-1", "name": "Hoichoi", "plans": [plan]}
    monkeypatch.setattr(catalog, "services_col", lambda: SimpleNamespace())
    monkeypatch.setattr(catalog, "find_service_by_id", AsyncMock(return_value=service))
    monkeypatch.setattr(catalog, "find_available_plan", lambda _service, _plan_id: plan)
    render = AsyncMock()
    monkeypatch.setattr(catalog, "_render_payment_methods", render)
    monkeypatch.setattr(catalog, "_check_jio_renewal_mobile", AsyncMock(return_value=True))
    message = SimpleNamespace(text="+91 98765 43210", reply_text=AsyncMock())
    context = SimpleNamespace(user_data={
        "awaiting": "required_info",
        "order_flow": {
            "service_id": "svc-1",
            "plan_id": "plan-1",
            "checkout_id": "checkout-1",
            "quantity": 9,
        },
    })

    await catalog.handle_required_info_input(
        SimpleNamespace(message=message, effective_user=SimpleNamespace(id=123)), context
    )

    assert context.user_data["awaiting"] is None
    assert context.user_data["order_flow"]["required_info_value"] == "9000100022"
    # The checkout marker hides quantity controls and stale callbacks are
    # separately clamped to one by _save_checkout_quantity.
    assert context.user_data["order_flow"]["jio_single_quantity"] is True
    render.assert_awaited_once()


@pytest.mark.asyncio
async def test_jio_buy_skips_quantity_picker_and_uses_one(monkeypatch):
    from handlers import catalog

    plan = _enabled_plan()
    plan.update({"price": 99, "stock": 50, "is_active": True})
    service = {"_id": "svc-1", "name": "JioHotstar", "plans": [plan]}
    monkeypatch.setattr(catalog, "services_col", lambda: SimpleNamespace())
    monkeypatch.setattr(catalog, "find_service_by_id", AsyncMock(return_value=service))
    monkeypatch.setattr(catalog, "find_available_plan", lambda _service, _plan_id: plan)
    quantity_picker = AsyncMock()
    continue_checkout = AsyncMock()
    monkeypatch.setattr(catalog, "_render_quantity_picker", quantity_picker)
    monkeypatch.setattr(catalog, "_continue_plan_checkout", continue_checkout)
    query = SimpleNamespace(
        data="buy:svc-1:plan-1",
        answer=AsyncMock(),
    )
    context = SimpleNamespace(user_data={})

    await catalog.buy_callback(SimpleNamespace(callback_query=query), context)

    flow = continue_checkout.await_args.args[4]
    assert flow["quantity"] == 1
    assert flow["quantity_selected"] is True
    quantity_picker.assert_not_awaited()


@pytest.mark.asyncio
async def test_jio_buy_shows_payment_before_asking_for_mobile(monkeypatch):
    from handlers import catalog

    plan = _enabled_plan()
    plan.update({
        "price": 99,
        "required_info_mode": "custom",
        "required_info": "Send the 10-digit mobile number for JioHotstar.",
    })
    service = {"_id": "svc-1", "name": "JioHotstar", "plans": [plan]}
    render = AsyncMock()
    query = SimpleNamespace(edit_message_text=AsyncMock())
    context = SimpleNamespace(user_data={})
    flow = catalog._flow_for_selection(context, "svc-1", "plan-1", 99)

    monkeypatch.setattr(catalog, "_render_payment_methods", render)

    await catalog._continue_plan_checkout(query, context, service, plan, flow)

    assert context.user_data.get("awaiting") != "required_info"
    query.edit_message_text.assert_not_awaited()
    render.assert_awaited_once()


@pytest.mark.asyncio
async def test_jio_crypto_opens_payment_picker_before_mobile(monkeypatch):
    from handlers import catalog

    plan = _enabled_plan()
    plan.update({"price": 99, "stock": 5, "is_active": True})
    service = {
        "_id": "svc-1",
        "name": "JioHotstar",
        "required_info": "Send the customer mobile number.",
        "plans": [plan],
    }
    monkeypatch.setattr(catalog, "services_col", lambda: SimpleNamespace())
    monkeypatch.setattr(catalog, "find_service_by_id", AsyncMock(return_value=service))
    monkeypatch.setattr(catalog, "find_available_plan", lambda _service, _plan_id: plan)
    monkeypatch.setattr(
        catalog, "get_settings", AsyncMock(return_value={
            "binance_auto_verify_enabled": True, "binance_payment_assets": {"USDT_BEP20": True},
        })
    )
    query = SimpleNamespace(
        data="pay_crypto:checkout-1",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )
    context = SimpleNamespace(user_data={
        "order_flow": {
            "service_id": "svc-1",
            "plan_id": "plan-1",
            "checkout_id": "checkout-1",
            "quantity": 1,
        },
    })

    await catalog.pay_crypto_callback(
        SimpleNamespace(callback_query=query), context
    )

    assert context.user_data.get("awaiting") != "required_info"
    assert "pending_crypto_order" in context.user_data
    markup = query.edit_message_text.await_args.kwargs["reply_markup"]
    choices = [button.callback_data for row in markup.inline_keyboard for button in row]
    assert "topup_crypto_asset:USDT_BSC" in choices
    assert "crypto_pick:coins" in choices
    assert "buy:svc-1:plan-1" in choices
    assert not any(choice.startswith("topup_crypto_asset:BTC") for choice in choices)


@pytest.mark.asyncio
async def test_queue_jio_job_claims_paid_manual_order_without_plaintext(monkeypatch):
    key = Fernet.generate_key().decode("ascii")
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENCRYPTION_KEY", key)

    jobs = SimpleNamespace(
        insert_one=AsyncMock(),
        find_one=AsyncMock(return_value=None),
        update_one=AsyncMock(),
        count_documents=AsyncMock(return_value=32),
    )
    orders = SimpleNamespace(
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)),
        find_one=AsyncMock(),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    bot = SimpleNamespace(send_message=AsyncMock())
    context = SimpleNamespace(bot=bot)
    order = {
        "_id": "ORD-TEST",
        "user_id": 123,
        "buyer_info": "+91 98765 43210",
        "quantity": 1,
        "stock_reserved": True,
        "status": "pending",
    }

    queued = await jio_automation.queue_jio_automation(
        order,
        {"_id": "svc-1", "duration": "1 Month"},
        _enabled_plan(),
        context,
    )

    assert queued is True
    inserted = jobs.insert_one.await_args.args[0]
    assert inserted["state"] == "preparing"
    assert inserted["target_app"] == "jiohotstar"
    assert inserted["target_app_label"] == "JioHotstar"
    assert inserted["mobile_last4"] == "3210"
    assert "9000100022" not in str(inserted)
    assert jio_automation.decrypt_secret(inserted["mobile_ciphertext"]) == "9000100022"
    claim_filter, claim_update = orders.update_one.await_args.args
    assert claim_filter == {"_id": "ORD-TEST", "status": "pending", "stock_reserved": True}
    assert claim_update["$set"]["status"] == "processing"
    assert claim_update["$set"]["fulfillment_mode"] == "jio_stb"
    bot.send_message.assert_awaited_once()
    queue_notice = bot.send_message.await_args.kwargs["text"]
    assert "Queue position: #33" in queue_notice
    assert "Orders ahead: 32" in queue_notice
    assert "Estimated OTP request" in queue_notice


def test_jio_queue_eta_scales_with_orders_ahead():
    assert jio_automation.queue_eta_minutes(0) == (1, 2)
    assert jio_automation.queue_eta_minutes(32) == (129, 194)


@pytest.mark.asyncio
async def test_unclaimable_order_cancels_job_and_removes_secret(monkeypatch):
    key = Fernet.generate_key().decode("ascii")
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENCRYPTION_KEY", key)
    jobs = SimpleNamespace(insert_one=AsyncMock(), update_one=AsyncMock())
    orders = SimpleNamespace(
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=0)),
        find_one=AsyncMock(return_value={"_id": "ORD-RACE", "status": "completed"}),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)

    queued = await jio_automation.queue_jio_automation(
        {
            "_id": "ORD-RACE",
            "user_id": 123,
            "buyer_info": "9000100022",
            "quantity": 1,
            "stock_reserved": True,
            "status": "pending",
        },
        {"_id": "svc-1"},
        _enabled_plan(),
        SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock())),
    )

    assert queued is False
    cancellation = jobs.update_one.await_args.args[1]
    assert cancellation["$set"]["state"] == "cancelled"
    assert cancellation["$set"]["purge_at"] > datetime.now(timezone.utc) + timedelta(days=89)
    assert "mobile_ciphertext" in cancellation["$unset"]


@pytest.mark.asyncio
async def test_invalid_mobile_falls_back_without_creating_job(monkeypatch):
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENABLED", True)
    orders = SimpleNamespace(update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)))
    jobs = SimpleNamespace(insert_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)

    queued = await jio_automation.queue_jio_automation(
        {
            "_id": "ORD-BAD",
            "user_id": 123,
            "buyer_info": "not a mobile",
            "quantity": 1,
            "stock_reserved": True,
            "status": "pending",
        },
        {"_id": "svc-1"},
        _enabled_plan(),
        SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock())),
    )

    assert queued is False
    jobs.insert_one.assert_not_awaited()
    assert orders.update_one.await_args.args[1]["$set"]["jio_automation_fallback_reason"]


@pytest.mark.asyncio
async def test_otp_reply_is_encrypted_and_customer_message_is_deleted(monkeypatch):
    key = Fernet.generate_key().decode("ascii")
    monkeypatch.setattr(jio_automation, "JIO_AUTOMATION_ENCRYPTION_KEY", key)
    job = {
        "_id": "JIO-ORD-TEST",
        "order_id": "ORD-TEST",
        "user_id": 123,
        "state": "awaiting_customer_otp",
        "otp_request_confirmed": True,
        "otp_generation": 1,
        # Naive Mongo-style datetime verifies ensure_utc handling.
        "otp_expires_at": datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=4),
    }
    jobs = SimpleNamespace(
        find_one=AsyncMock(return_value=job),
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    message = SimpleNamespace(
        text="123456",
        reply_text=AsyncMock(),
        delete=AsyncMock(),
    )
    context = SimpleNamespace(
        user_data={"awaiting": "jio_otp:JIO-ORD-TEST"},
        bot=SimpleNamespace(send_message=AsyncMock()),
    )
    update = SimpleNamespace(
        effective_user=SimpleNamespace(id=123),
        message=message,
    )

    handled = await jio_automation.maybe_handle_jio_otp(
        update, context, "jio_otp:JIO-ORD-TEST"
    )

    assert handled is True
    update_doc = jobs.update_one.await_args.args[1]
    assert update_doc["$set"]["state"] == "ready_verify_otp"
    ciphertext = update_doc["$set"]["otp_ciphertext"]
    assert "123456" not in ciphertext
    assert jio_automation.decrypt_secret(ciphertext) == "123456"
    assert context.user_data["awaiting"] is None
    message.delete.assert_awaited_once()
    confirmation = context.bot.send_message.await_args.kwargs["text"]
    assert confirmation == "✅ OTP received securely. Activation is being prepared now."
    assert "Hotstar" not in confirmation


@pytest.mark.asyncio
@pytest.mark.parametrize("otp_text", ["12345", "1234567", "123456789012345"])
async def test_invalid_length_numeric_jio_otp_is_warned_and_not_sent_to_support(monkeypatch, otp_text):
    job = {
        "_id": "JIO-ORD-SHORT",
        "order_id": "ORD-SHORT",
        "user_id": 123,
        "state": "awaiting_customer_otp",
        "otp_request_confirmed": True,
        "otp_generation": 1,
        "otp_expires_at": datetime.now(timezone.utc) + timedelta(minutes=4),
    }
    jobs = SimpleNamespace(
        find_one=AsyncMock(return_value=job),
        update_one=AsyncMock(),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    message = SimpleNamespace(
        text=otp_text,
        reply_text=AsyncMock(),
        delete=AsyncMock(),
    )
    context = SimpleNamespace(
        user_data={"awaiting": None},
        bot=SimpleNamespace(send_message=AsyncMock()),
    )
    update = SimpleNamespace(
        effective_user=SimpleNamespace(id=123),
        message=message,
    )

    handled = await jio_automation.maybe_handle_jio_otp(
        update, context, awaiting=None
    )

    assert handled is True
    warning = message.reply_text.await_args.args[0]
    assert "6-digit Jio verification OTP" in warning
    jobs.update_one.assert_not_awaited()
    message.delete.assert_not_awaited()
    context.bot.send_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_ott_customer_number_change_requires_unleased_pre_otp_job(monkeypatch):
    old_mobile = "9000100022"
    new_mobile = "9000100024"
    job = {
        "_id": "JIO-ORD-CHANGE", "order_id": "ORD-CHANGE", "user_id": 123,
        "state": "awaiting_customer_otp",
        "mobile_ciphertext": "old-secret",
        "service_id": "svc-1", "plan_id": "plan-1",
    }
    changed = {**job, "state": "ready_request_otp", "mobile_last4": "4321"}
    jobs = SimpleNamespace(
        find_one=AsyncMock(return_value=job),
        find_one_and_update=AsyncMock(return_value=changed),
        update_one=AsyncMock(),
    )
    orders = SimpleNamespace(update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)))
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "services_col", lambda: SimpleNamespace(
        find_one=AsyncMock(return_value={"_id": "svc-1", "plans": [_enabled_plan()]}),
    ))
    monkeypatch.setattr("handlers.catalog._check_jio_renewal_mobile", AsyncMock(return_value=True))
    monkeypatch.setattr(jio_automation, "decrypt_secret", lambda _value: old_mobile)
    monkeypatch.setattr(jio_automation, "encrypt_secret", lambda _value: "new-secret")
    message = SimpleNamespace(text=new_mobile, reply_text=AsyncMock())
    update = SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message)
    context = SimpleNamespace(user_data={
        "awaiting": "jio_change_mobile:JIO-ORD-CHANGE",
        "jio_mobile_change_approved": jio_automation._mobile_change_snapshot(job, 123, datetime.now(timezone.utc)),
    })

    await jio_automation.handle_jio_change_mobile_input(update, context)

    query, patch = jobs.find_one_and_update.await_args.args
    assert query["state"] == "awaiting_customer_otp"
    assert query["mobile_ciphertext"] == "old-secret"
    assert query["mobile_change_count"] is None
    assert query["$or"]
    assert patch["$inc"]["otp_generation"] == 1
    assert "otp_ciphertext" in patch["$unset"]
    assert "otp_postcheck_error_retries" in patch["$unset"]
    assert set(jio_automation.OTP_PROVIDER_RECOVERY_FIELDS) <= patch["$unset"].keys()
    assert patch["$set"]["mobile_order_sync_pending"] is True
    assert orders.update_one.await_args.args[1]["$set"]["buyer_info"] == new_mobile
    assert context.user_data["awaiting"] is None


@pytest.mark.asyncio
async def test_ott_number_change_blocked_after_any_otp_submission(monkeypatch):
    jobs = SimpleNamespace(
        find_one=AsyncMock(return_value=None),
        find_one_and_update=AsyncMock(return_value=None),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "encrypt_secret", lambda _value: "new-secret")
    message = SimpleNamespace(text="9000100024", reply_text=AsyncMock())
    update = SimpleNamespace(effective_user=SimpleNamespace(id=123), message=message)
    context = SimpleNamespace(user_data={"awaiting": "jio_change_mobile:JIO-ORD-CHANGE"})

    await jio_automation.handle_jio_change_mobile_input(update, context)

    query = jobs.find_one.await_args.args[0]
    assert query["otp_received_at"] is None
    jobs.find_one_and_update.assert_not_awaited()
    assert "before you submit the OTP" in message.reply_text.await_args.args[0]


@pytest.mark.asyncio
async def test_rejected_otp_prompt_requests_correction_without_new_otp(monkeypatch):
    generation = 2
    claimed = {
        "_id": "JIO-ORD-RETRY",
        "order_id": "ORD-RETRY",
        "user_id": 123,
        "state": "awaiting_customer_otp",
        "otp_request_confirmed": True,
        "otp_generation": generation,
        "otp_retry_reason": "incorrect_otp",
    }
    jobs = SimpleNamespace(
        find_one_and_update=AsyncMock(return_value=claimed),
        update_one=AsyncMock(),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation._prompt_for_otp(
        SimpleNamespace(bot=bot), claimed, datetime.now(timezone.utc)
    )

    prompt = bot.send_message.await_args.kwargs["text"]
    assert "was not accepted" in prompt
    assert "same request" in prompt
    assert "will not generate another OTP" in prompt
    assert "OTP sent to mobile" not in prompt
    assert "otp_retry_reason" in jobs.update_one.await_args.args[1]["$unset"]


def test_worker_defaults_are_non_destructive(monkeypatch):
    key = Fernet.generate_key().decode("ascii")
    values = {
        "MONGO_URI": "mongodb://localhost:27017",
        "MONGO_DB_NAME": "ott_test",
        "JIO_AUTOMATION_ENCRYPTION_KEY": key,
        "JIO_PHONE_SERIAL": "TEST-SERIAL",
    }
    for name in (
        "MONGO_URL",
        "JIO_AUTOMATION_DRY_RUN",
        "JIO_STB_CLEAR_DATA_ENABLED",
        "JIO_STB_HOTSTAR_POST_CLEAR_ENABLED",
        "JIO_STB_LIVE_PROFILE_ACK",
        "JIO_STB_SETTINGS_SEQUENCE",
        "JIO_STB_HOTSTAR_DOWN_COUNT",
        "JIO_STB_ZEE5_DOWN_COUNT",
        "JIO_STB_HOICHOI_DOWN_COUNT",
        "JIO_STB_SONYLIV_DOWN_COUNT",
        "JIO_STB_DEVICE_LABEL",
        "JIO_STB_ROW_STEP_DELAY_MS",
            "JIO_STB_TV_KEY_DELAY_MS",
        "JIO_STB_APP_LIST_READY_TTL_SECONDS",
        "JIO_WORKER_POLL_SECONDS",
    ):
        monkeypatch.delenv(name, raising=False)
    for name, value in values.items():
        monkeypatch.setenv(name, value)

    config = WorkerConfig.from_env()

    assert config.dry_run is True
    assert config.stb_clear_data_enabled is False
    assert config.stb_hotstar_post_clear_enabled is False
    assert config.live_profile_ack == ""
    assert config.hotstar_down_count == 8
    assert config.zee5_down_count is None
    assert config.hoichoi_down_count is None
    assert config.sonyliv_down_count is None
    assert config.configured_apps() == ["jiohotstar"]
    assert config.list_normalize_up_count == 30
    assert config.row_step_delay_ms == 10
    assert config.tv_key_delay_ms == 62
    assert config.app_list_ready_ttl_seconds == 0
    assert config.poll_seconds == 2
    assert config.stb_device_label == ""
    assert config.lease_seconds == 600
    assert config.settings_sequence[0] == "HOME"
    first_right = config.settings_sequence.index("RIGHT")
    assert config.settings_sequence[2:first_right].count("LEFT") >= 6


def test_sonyliv_uses_owner_confirmed_twenty_two_rows(monkeypatch):
    monkeypatch.setenv("MONGO_URI", "mongodb://localhost:27017")
    monkeypatch.setenv("MONGO_DB_NAME", "ott_test")
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode("ascii"))
    monkeypatch.setenv("JIO_PHONE_SERIAL", "TEST-SERIAL")
    monkeypatch.setenv("JIO_STB_SONYLIV_DOWN_COUNT", "22")

    config = WorkerConfig.from_env()

    assert config.sonyliv_down_count == 22
    assert config.app_down_count("sonyliv") == 22
    assert "sonyliv" in config.configured_apps()


def test_android_bounds_center_handles_leaf_xml_element():
    node = __import__("xml.etree.ElementTree", fromlist=["Element"]).Element(
        "node", {"bounds": "[48,865][924,1009]"}
    )
    assert not list(node)
    assert AdbDevice._bounds_center(node.attrib["bounds"]) == (486, 937)


def test_android_label_matches_myjio_option_accessibility_suffix():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node text="" content-desc="Fiber settings option" '
        'bounds="[0,0][100,100]" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.dump_ui = Mock(return_value=xml)

    assert device.find_text("Fiber settings") is not None


def test_reference_taps_scale_to_the_active_phone_resolution():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.shell = Mock(return_value="Physical size: 1080x2400\nOverride size: 720x1600")
    device.tap = Mock()

    device.tap_reference(540, 1200)

    device.tap.assert_called_once_with(360, 800, wait_seconds=0.0)


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        ("showing=false\nshowingAndNotOccluded=false\nmIsShowing=false", False),
        ("showing=false\nshowingAndNotOccluded=true\nmIsShowing=false", False),
        ("showing=true\nshowingAndNotOccluded=true\nmIsShowing=true", True),
    ],
)
def test_phone_lock_detection_uses_keyguard_policy(policy, expected):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.shell = Mock(return_value=policy)

    assert device.is_locked() is expected


def test_foreground_package_uses_current_focus_not_background_windows():
    windows = """
      mCurrentFocus=Window{a123 u0 com.phonepe.app/.ui.transaction.TransactionActivity}
      Window #2 Window{b456 u0 com.jio.myjio/.dashboard.activities.DashboardActivity}:
        mOwnerUid=10234 showForAllUsers=false package=com.jio.myjio
      mFocusedApp=ActivityRecord{c789 u0 com.phonepe.app/.ui.transaction.TransactionActivity t81}
    """
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.shell = Mock(return_value=windows)

    assert device.foreground_package() == "com.phonepe.app"


def test_resume_package_never_force_stops_the_existing_myjio_task():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.shell = Mock(return_value="")

    device.resume_package(MYJIO_PACKAGE)

    commands = [invocation.args for invocation in device.shell.call_args_list]
    assert commands
    assert any(MYJIO_PACKAGE in command for command in commands)
    assert not any(command[:2] == ("am", "force-stop") for command in commands)


def test_myjio_child_label_taps_smallest_clickable_parent():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    root = parse(
        '<hierarchy><node content-desc="Home card" clickable="true" '
        'bounds="[100,200][700,800]">'
        '<node text="Home" clickable="false" bounds="[200,300][300,350]" />'
        '</node></hierarchy>'
    )
    label = list(root.iter("node"))[1]
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        dump_ui=Mock(return_value=root),
        tap=Mock(),
        tap_reference=Mock(),
    )

    worker._tap_myjio_node(label, fallback=(10, 20))

    worker.device.tap.assert_called_once_with(
        400, 500, expected_package=MYJIO_PACKAGE
    )
    worker.device.tap_reference.assert_not_called()


def test_foreign_foreground_is_never_dumped_dismissed_or_typed_into():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value="com.phonepe.app")
    device.resume_package = Mock()
    device.require_unlocked = Mock()
    device.dump_ui = Mock()
    device.tap = Mock()
    device.clear_focused_text = Mock()
    device.type_digits = Mock()
    worker = object.__new__(JioWorker)
    worker.device = device
    worker._ensure_myjio_foreground = Mock(
        side_effect=WorkerError(
            "myjio_foreground_interrupted", "Different app is foreground"
        )
    )

    assert device.dismiss_myjio_interruption() is False
    with pytest.raises(WorkerError) as error:
        worker.verify_otp("9000100022", "123456")

    assert error.value.code == "myjio_foreground_interrupted"
    device.dump_ui.assert_not_called()
    device.tap.assert_not_called()
    device.clear_focused_text.assert_not_called()
    device.type_digits.assert_not_called()


def test_scoped_ui_dump_aborts_before_capturing_a_foreign_screen():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value="com.phonepe.app")
    device.shell = Mock()

    with pytest.raises(WorkerError) as error:
        device.dump_ui(expected_package=MYJIO_PACKAGE)

    assert error.value.code == "myjio_foreground_interrupted"
    device.shell.assert_not_called()


def test_verify_resumes_myjio_and_checks_success_before_retyping(monkeypatch):
    verified = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node content-desc="Fiber settings option" />'
        '<node text="Registered mobile ending 3210" /></hierarchy>'
    )
    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(side_effect=["com.phonepe.app", MYJIO_PACKAGE]),
        resume_package=Mock(),
        dump_ui=Mock(return_value=verified),
        clear_focused_text=Mock(),
        type_digits=Mock(),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.verify_otp("9000100022", "123456")

    device.resume_package.assert_called_once_with(MYJIO_PACKAGE)
    device.dump_ui.assert_called_once_with(expected_package=MYJIO_PACKAGE)
    device.type_digits.assert_not_called()


def test_submitted_otp_is_not_retyped_while_myjio_result_is_pending():
    otp_screen = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node class="android.widget.EditText" text="" />'
        '<node text="Enter OTP" /></hierarchy>'
    )
    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        resume_package=Mock(),
        dump_ui=Mock(return_value=otp_screen),
        clear_focused_text=Mock(),
        type_digits=Mock(),
    )
    worker = object.__new__(JioWorker)
    worker.device = device

    with pytest.raises(WorkerError) as error:
        worker.verify_otp(
            "9000100022",
            "123456",
            submitted_before=True,
            input_completed_before=True,
        )

    assert error.value.code == "otp_not_verified"
    device.clear_focused_text.assert_not_called()
    device.type_digits.assert_not_called()


def test_verified_otp_accepts_current_myjio_profile_return(monkeypatch):
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node content-desc="Fiber settings option" />'
        '<node text="+919000100022 | Customer" /></hierarchy>'
    )
    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        resume_package=Mock(),
        clear_focused_text=Mock(),
        type_digits=Mock(),
        dump_ui=Mock(return_value=xml),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.verify_otp("9000100022", "123456")

    device.type_digits.assert_not_called()


def test_request_otp_skips_when_full_mobile_is_already_on_fiber_profile(monkeypatch):
    mobile = "9000100022"
    element = __import__("xml.etree.ElementTree", fromlist=["Element"]).Element
    fiber = element(
        "node",
        {"content-desc": "Fiber settings option", "bounds": "[100,600][700,900]"},
    )
    root = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node content-desc="Fiber settings option" />'
        '<node text="+91 98765 43210 | Customer" /></hierarchy>'
    )
    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=""),
        launch_package=Mock(),
        resume_package=Mock(),
        tap=Mock(),
        tap_reference=Mock(),
        dump_ui=Mock(return_value=root),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    worker._wait_for_myjio_text = Mock(return_value=fiber)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    outcome = worker.request_otp(mobile)

    assert outcome == MOBILE_ALREADY_REGISTERED
    device.resume_package.assert_called_once_with(MYJIO_PACKAGE)
    device.launch_package.assert_not_called()
    device.tap.assert_not_called()


def test_mobile_entry_uses_home_fiber_route_not_dashboard_avatar(monkeypatch):
    element = __import__("xml.etree.ElementTree", fromlist=["Element"]).Element
    nodes = [
        element(
            "node",
            {"text": label, "bounds": bounds, "clickable": "true"},
        )
        for label, bounds in (
            ("Home", "[10,20][110,120]"),
            ("Profile", "[120,20][220,120]"),
            ("Fiber settings", "[10,130][210,230]"),
            ("Personal information", "[10,240][210,340]"),
            ("Registered mobile number", "[10,350][210,450]"),
        )
    ]
    entry = __import__(
        "xml.etree.ElementTree", fromlist=["fromstring"]
    ).fromstring(
        '<hierarchy><node class="android.widget.EditText" />'
        '<node text="Generate OTP" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker._myjio_mobile_entry_ready = False
    worker.device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        resume_package=Mock(),
        require_foreground=Mock(),
        shell=Mock(),
        tap=Mock(),
        tap_reference=Mock(),
    )
    worker._wait_for_myjio_text = Mock(
        side_effect=[None, nodes[0], nodes[1], nodes[2], nodes[3], nodes[4]]
    )
    worker._wait_for_mobile_entry = Mock(return_value=entry)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    outcome, root = worker._open_mobile_entry()

    assert outcome is None
    assert root is entry
    worker.device.resume_package.assert_not_called()
    tapped_centers = [invocation.args for invocation in worker.device.tap.call_args_list]
    assert tapped_centers == [
        (60, 70),
        (170, 70),
        (110, 180),
        (110, 290),
        (110, 400),
    ]


def test_mobile_entry_reuses_personal_information_without_cold_navigation():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    personal = parse(
        '<hierarchy><node text="Personal information" />'
        '<node text="Registered mobile number" clickable="true" '
        'bounds="[10,350][210,450]" /></hierarchy>'
    )
    editor = parse(
        '<hierarchy><node class="android.widget.EditText" />'
        '<node text="Generate OTP" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(return_value=personal), tap=Mock(),
    )
    worker._wait_for_mobile_entry = Mock(return_value=editor)
    worker._wait_for_myjio_text = Mock()

    outcome, root = worker._open_mobile_entry()

    assert outcome is None and root is editor
    worker.device.tap.assert_called_once_with(110, 400, expected_package=MYJIO_PACKAGE)
    worker._wait_for_myjio_text.assert_not_called()


def test_mobile_entry_backs_once_from_abandoned_otp_page():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    otp_page = parse(
        '<hierarchy><node text="Enter OTP" />'
        '<node class="android.widget.EditText" /></hierarchy>'
    )
    editor = parse(
        '<hierarchy><node class="android.widget.EditText" />'
        '<node text="Generate OTP" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(return_value=otp_page), require_foreground=Mock(), shell=Mock(),
    )
    worker._wait_for_warm_mobile_checkpoint = Mock(return_value=editor)
    worker._wait_for_myjio_text = Mock()

    outcome, root = worker._open_mobile_entry()

    assert outcome is None and root is editor
    worker.device.shell.assert_called_once_with("input", "keyevent", "4")
    worker._wait_for_warm_mobile_checkpoint.assert_called_once_with(timeout=4)
    worker._wait_for_myjio_text.assert_not_called()


def test_resend_reuses_matching_otp_screen_and_checkpoints_once():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    screen = parse(
        '<hierarchy><node text="OTP sent to ******3210" />'
        '<node text="Enter OTP" /><node class="android.widget.EditText" />'
        '<node text="Resend OTP" enabled="true" clickable="true" '
        'bounds="[10,20][110,120]" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(return_value=screen), tap=Mock(),
    )
    worker._open_mobile_entry = Mock()
    worker._consume_ready_mobile_entry = Mock()
    checkpoint = Mock()

    assert worker.request_otp(
        "9000100022", before_submit=checkpoint, allow_current_otp_resend=True
    ) == OTP_REQUESTED
    checkpoint.assert_called_once_with()
    worker.device.tap.assert_called_once_with(60, 70, expected_package=MYJIO_PACKAGE)
    worker._open_mobile_entry.assert_not_called()


def test_resend_limit_never_taps_or_checkpoints():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    screen = parse(
        '<hierarchy><node text="OTP resend limit reached. Try again later" />'
        '<node text="Enter OTP" /><node class="android.widget.EditText" />'
        '<node text="Resend OTP" bounds="[10,20][110,120]" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(return_value=screen), tap=Mock(),
    )
    checkpoint = Mock()

    with pytest.raises(WorkerError, match="resend limit") as caught:
        worker.request_otp(
            "9000100022", before_submit=checkpoint,
            allow_current_otp_resend=True,
        )
    assert caught.value.code == "provider_otp_limit"
    checkpoint.assert_not_called()
    worker.device.tap.assert_not_called()


def test_resend_countdown_defers_without_tapping_or_using_a_new_otp():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    screen = parse(
        '<hierarchy><node text="OTP sent to ******3210" />'
        '<node text="Enter OTP" /><node class="android.widget.EditText" />'
        '<node text="Resend OTP in 30 seconds" enabled="false" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(return_value=screen), tap=Mock(),
    )
    checkpoint = Mock()

    with pytest.raises(WorkerError) as caught:
        worker.request_otp(
            "9000100022", before_submit=checkpoint,
            allow_current_otp_resend=True,
        )
    assert caught.value.code == "provider_otp_cooldown"
    checkpoint.assert_not_called()
    worker.device.tap.assert_not_called()


def test_provider_rejects_resend_after_tap_without_claiming_otp_sent():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    screen = parse(
        '<hierarchy><node text="OTP sent to ******3210" />'
        '<node text="Enter OTP" /><node class="android.widget.EditText" />'
        '<node text="Resend OTP" enabled="true" clickable="true" '
        'bounds="[10,20][110,120]" /></hierarchy>'
    )
    blocked = parse('<hierarchy><node text="OTP resend limit reached" /></hierarchy>')
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(side_effect=[screen, blocked]), tap=Mock(),
    )
    checkpoint = Mock()

    outcome = worker.request_otp(
        "9000100022", before_submit=checkpoint,
        allow_current_otp_resend=True,
    )

    assert outcome == "otp_provider_limit"
    checkpoint.assert_called_once_with()
    worker.device.tap.assert_called_once()


def test_provider_cooldown_keeps_job_queued_instead_of_consuming_retry():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1", recovery_timeout_seconds=1800)
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()
    job = {
        "_id": "JIO-COOLDOWN", "state": "ready_request_otp",
        "lease_owner": "worker-1", "recovery_attempts": {"request_otp": 3},
    }

    assert worker.defer_recoverable_error(
        job, "request_otp",
        WorkerError("provider_otp_cooldown", "MyJio requires a wait"),
    ) is True

    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == "ready_request_otp"
    assert patch["$set"]["failure_code"] == "provider_otp_cooldown"
    assert patch["$set"]["next_attempt_at"] > datetime.now(timezone.utc)


def test_network_error_is_restarted_once_without_clearing_myjio_data():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    error_page = parse('<hierarchy><node text="Our system is not working" /></hierarchy>')
    personal = parse(
        '<hierarchy><node text="Personal information" />'
        '<node text="Registered mobile number" clickable="true" '
        'bounds="[10,350][210,450]" /></hierarchy>'
    )
    editor = parse(
        '<hierarchy><node class="android.widget.EditText" />'
        '<node text="Generate OTP" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(side_effect=[error_page, personal]),
        dismiss_myjio_interruption=Mock(return_value=False), tap=Mock(), shell=Mock(),
    )
    worker._restart_stuck_myjio_startup = Mock(return_value=True)
    worker._wait_for_mobile_entry = Mock(return_value=editor)
    worker._wait_for_myjio_text = Mock()

    outcome, root = worker._open_mobile_entry()

    assert outcome is None and root is editor
    worker._restart_stuck_myjio_startup.assert_called_once_with()
    worker._wait_for_myjio_text.assert_not_called()
    worker.device.shell.assert_not_called()


@pytest.mark.parametrize("fast_mode", [False, True])
def test_generate_otp_waits_for_all_ten_digits_and_enabled_button(monkeypatch, fast_mode):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    incomplete = parse(
        '<hierarchy><node class="android.widget.EditText" text="98765" />'
        '<node text="Generate OTP" enabled="false" /></hierarchy>'
    )
    ready = parse(
        '<hierarchy><node class="android.widget.EditText" text="9000100022" />'
        '<node text="Generate OTP" enabled="true" bounds="[10,20][110,120]" />'
        '</hierarchy>'
    )
    disabled = parse(
        '<hierarchy><node class="android.widget.EditText" text="9000100022" />'
        '<node text="Generate OTP" enabled="false" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(experimental_fast_mode=fast_mode)
    worker.device = SimpleNamespace(dump_ui=Mock(side_effect=[incomplete, disabled, ready]))
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    captured_root, button = worker._wait_for_generate_otp("9000100022")

    assert captured_root is ready
    assert button.attrib["text"] == "Generate OTP"
    assert worker.device.dump_ui.call_count == 3
    assert sleep.call_args_list == [call(0.01 if fast_mode else 0.04)] * 2


def test_current_registered_number_ignores_editable_mobile_value():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    root = parse(
        '<hierarchy><node text="Current number :" />'
        '<node text="+91 91234 56789" class="android.widget.TextView" />'
        '<node text="9000100009" class="android.widget.EditText" />'
        '</hierarchy>'
    )

    assert JioWorker._mobile_entry_has_current_number(
        root, "9000100020"
    ) is True
    assert JioWorker._mobile_entry_has_current_number(
        root, "9000100009"
    ) is False


def test_same_number_on_visible_editor_skips_generate_otp(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    entry = parse(
        '<hierarchy><node text="Current number :" />'
        '<node text="+91 98765 43210" class="android.widget.TextView" />'
        '<node text="" class="android.widget.EditText" bounds="[20,30][220,130]" />'
        '<node text="Generate OTP" enabled="true" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker._myjio_mobile_entry_ready = True
    worker.device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        clear_focused_text=Mock(),
        type_digits=Mock(),
    )
    worker._wait_for_mobile_entry = Mock(return_value=entry)

    assert worker.request_otp("9000100022") == MOBILE_ALREADY_REGISTERED
    worker.device.clear_focused_text.assert_not_called()
    worker.device.type_digits.assert_not_called()


def test_hide_soft_keyboard_only_when_android_confirms_it_is_visible(monkeypatch):
    visible = SimpleNamespace(
        require_foreground=Mock(),
        shell=Mock(side_effect=[
            ("mShowRequested=true mInputShown=true\n"
             "mIsInputViewShown=true"),
            "",
        ]),
    )
    device = object.__new__(AdbDevice)
    device.config = SimpleNamespace()
    device.require_foreground = visible.require_foreground
    device.shell = visible.shell
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    assert device.hide_soft_keyboard_if_visible(
        expected_package=MYJIO_PACKAGE
    ) is True
    assert visible.shell.call_args_list == [
        call("dumpsys", "input_method"),
        call("input", "keyevent", "4"),
    ]
    assert visible.require_foreground.call_count == 2

    hidden = Mock(return_value="mInputShown=false mIsInputViewShown=false")
    device.shell = hidden
    assert device.hide_soft_keyboard_if_visible(
        expected_package=MYJIO_PACKAGE
    ) is False
    hidden.assert_called_once_with("dumpsys", "input_method")

    # Some Android builds leave this view flag stale after the IME closes.
    # Back must not be pressed when the active input flag says false.
    stale_view = Mock(return_value="mInputShown=false mIsInputViewShown=true")
    device.shell = stale_view
    assert device.hide_soft_keyboard_if_visible(
        expected_package=MYJIO_PACKAGE
    ) is False
    stale_view.assert_called_once_with("dumpsys", "input_method")


def test_ready_mobile_entry_skips_full_myjio_navigation(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    entry = parse(
        '<hierarchy><node class="android.widget.EditText" text="" '
        'bounds="[20,30][220,130]" />'
        '<node text="Generate OTP" enabled="true" clickable="true" '
        'bounds="[10,200][210,300]" />'
        '</hierarchy>'
    )
    generate = list(entry.iter("node"))[1]
    otp_screen = parse(
        '<hierarchy><node class="android.widget.EditText" text="" />'
        '<node text="Enter OTP" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker._myjio_mobile_entry_ready = True
    worker.device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        clear_focused_text=Mock(),
        type_digits=Mock(),
        hide_soft_keyboard_if_visible=Mock(),
        tap=Mock(),
        tap_reference=Mock(),
        dump_ui=Mock(return_value=otp_screen),
        launch_package=Mock(),
    )
    worker._wait_for_mobile_entry = Mock(return_value=entry)
    worker._wait_for_generate_otp = Mock(return_value=(entry, generate))
    worker._observe_otp_request = Mock(return_value=OTP_REQUESTED)
    checkpoint = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    result = worker.request_otp("9000100022", before_submit=checkpoint)

    assert result == OTP_REQUESTED
    worker.device.launch_package.assert_not_called()
    worker.device.clear_focused_text.assert_not_called()
    worker.device.type_digits.assert_called_once_with(
        "9000100022", expected_package=MYJIO_PACKAGE
    )
    worker.device.hide_soft_keyboard_if_visible.assert_not_called()
    checkpoint.assert_called_once_with()
    worker.device.dump_ui.assert_not_called()


def test_stale_blank_mobile_editor_is_cleared_before_otp_submission():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    entry = parse(
        '<hierarchy><node class="android.widget.EditText" text="" '
        'bounds="[20,30][220,130]" />'
        '<node text="Generate OTP" enabled="true" clickable="true" '
        'bounds="[10,200][210,300]" /></hierarchy>'
    )
    generate = list(entry.iter("node"))[1]
    worker = object.__new__(JioWorker)
    worker._myjio_mobile_entry_ready = True
    worker._prepared_mobile_entry_root = entry
    worker.device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        clear_focused_text=Mock(), type_digits=Mock(),
        hide_soft_keyboard_if_visible=Mock(), tap=Mock(), tap_reference=Mock(),
        dump_ui=Mock(return_value=entry),
    )
    worker._wait_for_generate_otp = Mock(side_effect=[
        WorkerError("mobile_input_not_ready", "Number did not match"),
        (entry, generate),
    ])
    worker._observe_otp_request = Mock(return_value=OTP_REQUESTED)
    checkpoint = Mock()

    assert worker.request_otp("9000100022", before_submit=checkpoint) == OTP_REQUESTED
    worker.device.type_digits.assert_has_calls([
        call("9000100022", expected_package=MYJIO_PACKAGE),
        call("9000100022", expected_package=MYJIO_PACKAGE),
    ])
    worker.device.clear_focused_text.assert_called_once_with(
        max_characters=10, expected_package=MYJIO_PACKAGE,
    )
    checkpoint.assert_called_once_with()
    worker.device.dump_ui.assert_called_once_with(expected_package=MYJIO_PACKAGE)
    assert worker.device.tap.call_count == 3  # end focus, refocus for full clear, verified button


def test_prepared_mobile_editor_cache_avoids_initial_ui_dump():
    entry = __import__(
        "xml.etree.ElementTree", fromlist=["fromstring"]
    ).fromstring(
        '<hierarchy><node class="android.widget.EditText" />'
        '<node text="Generate OTP" enabled="true" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker._myjio_mobile_entry_ready = True
    worker._prepared_mobile_entry_root = entry
    worker.device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
    )
    worker._wait_for_mobile_entry = Mock()

    assert worker._consume_ready_mobile_entry() is entry
    worker._wait_for_mobile_entry.assert_not_called()
    assert worker._prepared_mobile_entry_root is None


def test_visible_mobile_editor_is_reused_after_worker_restart():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    entry = parse(
        '<hierarchy><node class="android.widget.EditText" text="" />'
        '<node text="Generate OTP" enabled="true" /></hierarchy>'
    )
    worker = object.__new__(JioWorker)
    worker._myjio_mobile_entry_ready = False
    worker.device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
    )
    worker._wait_for_mobile_entry = Mock(return_value=entry)

    assert worker._consume_ready_mobile_entry() is entry
    worker._wait_for_mobile_entry.assert_called_once_with(timeout=0.8)


def test_verify_otp_marks_explicit_myjio_rejection_for_reentry(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    root = parse(
        '<hierarchy><node text="Invalid OTP. Enter a valid OTP" />'
        '<node class="android.widget.EditText" bounds="[20,30][220,130]" />'
        '</hierarchy>'
    )
    fresh = parse(
        '<hierarchy><node text="Verify OTP" />'
        '<node class="android.widget.EditText" text="123456" bounds="[20,30][220,130]" />'
        '</hierarchy>'
    )
    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        resume_package=Mock(),
        tap=Mock(),
        clear_focused_text=Mock(),
        type_digits=Mock(),
        dump_ui=Mock(side_effect=[root, root, fresh, root, fresh]),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    with pytest.raises(WorkerError) as error:
        worker.verify_otp("9000100022", "123456")

    assert error.value.code == "customer_otp_rejected"
    assert device.tap.call_count >= 2
    assert device.clear_focused_text.call_count >= 2


def test_corrected_otp_refocuses_rejected_field_and_can_verify(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    rejected = parse(
        '<hierarchy><node text="Invalid OTP. Enter a valid OTP" />'
        '<node class="android.widget.EditText" text="111111" '
        'bounds="[20,30][220,130]" />'
        '</hierarchy>'
    )
    verified = parse(
        '<hierarchy><node content-desc="Fiber settings option" />'
        '<node text="Registered mobile ending 3210" /></hierarchy>'
    )
    cleared = parse(
        '<hierarchy><node text="Invalid OTP. Enter a valid OTP" />'
        '<node class="android.widget.EditText" text="" '
        'bounds="[20,30][220,130]" /></hierarchy>'
    )
    entered = parse(
        '<hierarchy><node text="Verify OTP" />'
        '<node class="android.widget.EditText" text="654321" '
        'bounds="[20,30][220,130]" /></hierarchy>'
    )
    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        resume_package=Mock(),
        tap=Mock(),
        clear_focused_text=Mock(),
        type_digits=Mock(),
        dump_ui=Mock(side_effect=[rejected, cleared, entered, verified]),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    before_submit = Mock()
    after_submit = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.verify_otp(
        "9000100022",
        "654321",
        before_submit=before_submit,
        after_submit=after_submit,
    )

    device.tap.assert_called_once_with(212, 80, expected_package=MYJIO_PACKAGE)
    device.clear_focused_text.assert_called_once_with(
        max_characters=6, expected_package=MYJIO_PACKAGE
    )
    device.type_digits.assert_called_once_with(
        "654321", expected_package=MYJIO_PACKAGE
    )
    before_submit.assert_called_once_with()
    after_submit.assert_called_once_with()


def test_corrected_otp_stops_when_old_digits_remain(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    rejected = parse(
        '<hierarchy><node text="Invalid OTP" />'
        '<node class="android.widget.EditText" text="111111" '
        'bounds="[20,30][220,130]" /></hierarchy>'
    )
    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        tap=Mock(), clear_focused_text=Mock(),
        clear_focused_text_from_start=Mock(), type_digits=Mock(),
        dump_ui=Mock(return_value=rejected),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    with pytest.raises(WorkerError) as error:
        worker.verify_otp("9000100022", "654321")

    assert error.value.code == "otp_field_not_cleared"
    device.clear_focused_text_from_start.assert_called_once_with(
        max_characters=6, expected_package=MYJIO_PACKAGE
    )
    device.type_digits.assert_not_called()


def test_otp_clear_uses_forward_delete_if_cursor_stays_at_first_digit():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    old = parse(
        '<hierarchy><node class="android.widget.EditText" text="111111" '
        'bounds="[20,30][220,130]" /></hierarchy>'
    )
    empty = parse(
        '<hierarchy><node class="android.widget.EditText" text="" '
        'bounds="[20,30][220,130]" /></hierarchy>'
    )
    device = SimpleNamespace(
        tap=Mock(), clear_focused_text=Mock(),
        clear_focused_text_from_start=Mock(),
        dump_ui=Mock(side_effect=[old, empty]),
    )
    worker = object.__new__(JioWorker)
    worker.device = device

    assert worker._clear_otp_editors(old) is empty
    device.clear_focused_text_from_start.assert_called_once()


def test_corrected_otp_clears_and_uses_one_shot_segmented_input(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring

    def screen(values: str, *, rejected: bool = True):
        prefix = '<node text="Invalid OTP" />' if rejected else '<node text="Verify OTP" />'
        cells = "".join(
            f'<node class="android.widget.EditText" text="{value}" '
            f'bounds="[{index * 20},20][{index * 20 + 18},60]" />'
            for index, value in enumerate(values)
        )
        return parse(f"<hierarchy>{prefix}{cells}</hierarchy>")

    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        tap=Mock(), clear_focused_text=Mock(), type_digits=Mock(),
        dump_ui=Mock(side_effect=[
            screen("111111"), screen("      "), screen("654321", rejected=False),
            parse('<hierarchy><node text="Fiber settings" />'
                  '<node text="Registered mobile ending 3210" /></hierarchy>'),
        ]),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.verify_otp("9000100022", "654321")

    assert device.clear_focused_text.call_count == 6
    device.type_digits.assert_called_once_with(
        "654321", expected_package=MYJIO_PACKAGE,
    )
    assert device.dump_ui.call_count == 4


def test_partial_one_shot_otp_falls_back_to_verified_cells(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring

    def screen(values: str):
        cells = "".join(
            f'<node class="android.widget.EditText" text="{value}" '
            f'bounds="[{index * 20},20][{index * 20 + 18},60]" />'
            for index, value in enumerate(values)
        )
        return parse(f'<hierarchy><node text="Verify OTP" />{cells}</hierarchy>')

    device = SimpleNamespace(
        require_unlocked=Mock(),
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        tap=Mock(), clear_focused_text=Mock(), type_digits=Mock(),
        type_otp_cells=Mock(),
        dump_ui=Mock(side_effect=[
            screen("      "), screen("6     "), screen("      "),
            screen("654321"),
            parse('<hierarchy><node text="Fiber settings" />'
                  '<node text="Registered mobile ending 3210" /></hierarchy>'),
        ]),
    )
    worker = object.__new__(JioWorker)
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.verify_otp("9000100022", "654321")

    device.type_digits.assert_called_once_with(
        "654321", expected_package=MYJIO_PACKAGE,
    )
    device.type_otp_cells.assert_called_once()
    assert device.type_otp_cells.call_args.args[0] == "654321"
    assert device.clear_focused_text.call_count == 6


def test_otp_verdict_does_not_wait_eight_seconds_for_explicit_rejection(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    rejected = parse('<hierarchy><node text="Invalid OTP" /></hierarchy>')
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(dump_ui=Mock(return_value=rejected))
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    state, root = worker._wait_for_otp_verdict("9000100022")

    assert state == "rejected"
    assert root is rejected
    sleep.assert_not_called()


def test_corrected_otp_does_not_mistake_old_error_banner_for_new_rejection(monkeypatch):
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    stale = parse('<hierarchy><node text="Invalid OTP" /></hierarchy>')
    checking = parse('<hierarchy><node text="Verify OTP" /></hierarchy>')
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        dump_ui=Mock(side_effect=[stale, checking, stale])
    )
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    state, root = worker._wait_for_otp_verdict(
        "9000100022", stale_rejection_possible=True
    )

    assert state == "rejected"
    assert root is stale
    assert worker.device.dump_ui.call_count == 3


def test_verify_otp_recognizes_current_myjio_wrong_otp_wording():
    root = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        "<hierarchy><node text=\"That's not the OTP we sent! Please check and try again.\" />"
        '<node class="android.widget.EditText" /></hierarchy>'
    )

    assert JioWorker._verification_screen_state(root, "9000100022") == "rejected"


def test_wait_for_text_retries_until_android_label_appears(monkeypatch):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    expected = __import__("xml.etree.ElementTree", fromlist=["Element"]).Element("node")
    device.find_text = Mock(side_effect=[None, expected])
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    assert device.wait_for_text("Profile", timeout=5, poll_seconds=0.1) is expected
    assert device.find_text.call_count == 2


def test_ui_dump_retries_empty_adb_output(monkeypatch):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.shell = Mock(return_value="")
    device.run = Mock(side_effect=["", "<hierarchy />"])
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    assert device.dump_ui().tag == "hierarchy"
    assert device.shell.call_count == 4
    assert device.run.call_count == 2
    assert device.shell.call_args_list[0].args[:2] == ("rm", "-f")
    assert device.shell.call_args_list[2].args[:2] == ("rm", "-f")


def test_unrelated_myjio_edit_field_is_not_treated_as_otp_screen():
    root = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node text="Search" />'
        '<node class="android.widget.EditText" /></hierarchy>'
    )

    assert JioWorker._verification_screen_state(root, "9000100022") == "unknown"


def test_myjio_permission_popup_uses_explicit_allow_button():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node resource-id="com.android.permissioncontroller:id/'
        'permission_allow_foreground_only_button" bounds="[40,744][680,840]" '
        'clickable="true" text="While using the app" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    device.dump_ui = Mock(return_value=xml)
    device.tap = Mock()

    assert device.dismiss_myjio_interruption() is True
    device.tap.assert_called_once_with(
        360, 792, wait_seconds=1, expected_package=MYJIO_PACKAGE
    )


def test_myjio_server_error_uses_only_exact_retry_action():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node text="Our system is not working" />'
        '<node text="Try Again" bounds="[40,744][680,840]" '
        'clickable="true" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    device.dump_ui = Mock(return_value=xml)
    device.tap = Mock()

    assert device.dismiss_myjio_interruption() is True
    device.tap.assert_called_once_with(
        360, 792, wait_seconds=2, expected_package=MYJIO_PACKAGE
    )


def test_real_myjio_not_responding_modal_uses_exact_ok_action():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        "<hierarchy>"
        "<node text=\"Our systems aren't responding. Please try again later.\" />"
        '<node text="Ok" bounds="[380,838][628,872]" '
        'clickable="false" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    device.dump_ui = Mock(return_value=xml)
    device.tap = Mock()

    assert device.dismiss_myjio_interruption() is True
    device.tap.assert_called_once_with(
        504, 855, wait_seconds=2, expected_package=MYJIO_PACKAGE
    )


def test_myjio_retry_action_is_not_tapped_without_server_error():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node text="Choose your account" />'
        '<node text="Try Again" bounds="[40,744][680,840]" '
        'clickable="true" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    device.dump_ui = Mock(return_value=xml)
    device.tap = Mock()

    assert device.dismiss_myjio_interruption() is False
    device.tap.assert_not_called()


def test_myjio_promotional_banner_closes_only_its_own_control():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node content-desc="Promotional banner" '
        'bounds="[32,472][688,1128]">'
        '<node content-desc="Close" bounds="[588,492][688,564]" '
        'clickable="true" /></node></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    device.dump_ui = Mock(return_value=xml)
    device.tap = Mock()

    assert device.dismiss_myjio_interruption() is True
    device.tap.assert_called_once_with(
        638, 528, wait_seconds=1, expected_package=MYJIO_PACKAGE
    )


def test_myjio_unrelated_close_is_not_tapped():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node text="Account settings" />'
        '<node content-desc="Close" bounds="[588,492][688,564]" '
        'clickable="true" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value=MYJIO_PACKAGE)
    device.dump_ui = Mock(return_value=xml)
    device.tap = Mock()

    assert device.dismiss_myjio_interruption() is False
    device.tap.assert_not_called()


def test_stuck_myjio_restart_is_rate_limited(monkeypatch):
    worker = object.__new__(JioWorker)
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        launch_package=Mock(),
    )
    worker._next_myjio_startup_restart_monotonic = 0.0
    ticks = iter([100.0, 101.0])
    monotonic = Mock(side_effect=lambda: next(ticks, 101.0))
    monkeypatch.setattr("workers.jio_stb_worker.time.monotonic", monotonic)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    assert worker._restart_stuck_myjio_startup() is True
    assert worker._restart_stuck_myjio_startup() is False
    worker.device.launch_package.assert_called_once_with(MYJIO_PACKAGE)


def test_fresh_myjio_launch_can_handle_only_permission_controller_allow_button():
    xml = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node resource-id="com.android.permissioncontroller:id/'
        'permission_allow_button" bounds="[40,744][680,840]" '
        'clickable="true" text="Allow" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device._recent_launch_package = MYJIO_PACKAGE
    device._recent_launch_until = __import__("time").monotonic() + 10
    device.foreground_package = Mock(return_value="com.android.permissioncontroller")
    device.dump_ui = Mock(return_value=xml)
    device.tap = Mock()

    assert device.dismiss_myjio_interruption() is True
    device.dump_ui.assert_called_once_with(
        expected_package="com.android.permissioncontroller"
    )
    device.tap.assert_called_once_with(
        360,
        792,
        wait_seconds=1,
        expected_package="com.android.permissioncontroller",
    )


def test_unrelated_permission_controller_is_not_auto_accepted():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.foreground_package = Mock(return_value="com.android.permissioncontroller")
    device.dump_ui = Mock()

    assert device.dismiss_myjio_interruption() is False
    device.dump_ui.assert_not_called()


def test_locked_phone_stops_before_remote_or_app_actions():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.is_locked = Mock(return_value=True)

    with pytest.raises(WorkerError) as error:
        device.require_unlocked()

    assert error.value.code == "phone_locked"


def test_single_device_queue_waits_while_customer_otp_is_active():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="worker-1", lease_seconds=300
    )
    worker.jobs = SimpleNamespace(
        find_one=Mock(side_effect=[None, None, {"_id": "waiting-job"}]),
        find_one_and_update=Mock(),
    )

    assert worker.claim_job() is None
    worker.jobs.find_one_and_update.assert_not_called()


def test_single_device_queue_claims_next_order_after_otp_job_stopped():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="worker-1", lease_seconds=300,
        device_id="test-device",
    )
    next_job = {"_id": "next-job", "state": "ready_request_otp"}
    worker.acquire_device_lease = Mock(return_value=5)
    worker.jobs = SimpleNamespace(
        find_one=Mock(side_effect=[None, None, None, None, None]),
        find_one_and_update=Mock(return_value=next_job),
    )

    assert worker.claim_job() == next_job
    query = worker.jobs.find_one_and_update.call_args.args[0]
    assert query["state"] == "ready_request_otp"
    assert "_id" not in query


def test_single_device_queue_finishes_submitted_otp_before_new_request():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="worker-1", lease_seconds=300
    )
    actionable = {"_id": "verify-job", "state": "ready_verify_otp"}
    worker.jobs = SimpleNamespace(
        find_one=Mock(return_value=actionable),
        find_one_and_update=Mock(return_value=actionable),
    )

    assert worker.claim_job() == actionable
    claim_filter = worker.jobs.find_one_and_update.call_args.args[0]
    assert claim_filter["_id"] == "verify-job"
    assert claim_filter["state"] == "ready_verify_otp"


def test_single_device_queue_does_not_bypass_delayed_stb_retry():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="worker-1", lease_seconds=300
    )
    delayed = {"_id": "stb-job", "state": "ready_stb"}
    worker.jobs = SimpleNamespace(
        find_one=Mock(return_value=delayed),
        find_one_and_update=Mock(return_value=None),
    )

    assert worker.claim_job() is None
    claim_filter = worker.jobs.find_one_and_update.call_args.args[0]
    assert claim_filter["_id"] == "stb-job"
    assert claim_filter["state"] == "ready_stb"


def test_single_device_queue_claims_oldest_new_request_when_idle():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="worker-1", lease_seconds=300
    )
    queued = {"_id": "queued-job", "state": "ready_request_otp"}
    worker.jobs = SimpleNamespace(
        find_one=Mock(side_effect=[None, None, None, None, None]),
        find_one_and_update=Mock(return_value=queued),
    )

    assert worker.claim_job() == queued
    claim_filter = worker.jobs.find_one_and_update.call_args.args[0]
    assert claim_filter["state"] == "ready_request_otp"


def test_provider_cooldown_holds_phone_until_safe_retry_time():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="worker-1", lease_seconds=300)
    cooldown = {
        "_id": "resend-job", "state": "ready_request_otp",
        "next_attempt_at": datetime.now(timezone.utc) + timedelta(minutes=2),
    }
    worker.jobs = SimpleNamespace(
        find_one=Mock(side_effect=[None, None, None, cooldown]),
        find_one_and_update=Mock(),
    )

    assert worker.claim_job() is None
    worker.jobs.find_one_and_update.assert_not_called()


def test_provider_cooldown_claims_same_order_when_retry_is_due():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="worker-1", lease_seconds=300)
    cooldown = {
        "_id": "resend-job", "state": "ready_request_otp",
        "next_attempt_at": datetime.now(timezone.utc) - timedelta(seconds=1),
    }
    worker.jobs = SimpleNamespace(
        find_one=Mock(side_effect=[None, None, None, cooldown]),
        find_one_and_update=Mock(return_value=cooldown),
    )

    assert worker.claim_job() == cooldown
    claim_filter = worker.jobs.find_one_and_update.call_args.args[0]
    assert claim_filter["_id"] == "resend-job"


def test_run_once_releases_device_fence_after_job_processing():
    worker = object.__new__(JioWorker)
    worker.heartbeat = Mock()
    worker.claim_job = Mock(return_value={"_id": "job-1"})
    worker.process_job = Mock()
    worker.release_device_lease = Mock()

    assert worker.run_once() is True

    worker.process_job.assert_called_once_with({"_id": "job-1"})
    worker.release_device_lease.assert_called_once_with()


def test_run_once_releases_idle_device_fence_when_no_job_is_claimed():
    worker = object.__new__(JioWorker)
    worker.heartbeat = Mock()
    worker.claim_job = Mock(return_value=None)
    worker.process_job = Mock()
    worker.release_device_lease = Mock()

    assert worker.run_once() is False

    worker.process_job.assert_not_called()
    worker.release_device_lease.assert_called_once_with()


def _otp_postcheck_worker(screen: str, *, retries: int = 0) -> JioWorker:
    from xml.etree.ElementTree import fromstring

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1")
    worker.heartbeat = Mock()
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=MYJIO_PACKAGE),
        dump_ui=Mock(return_value=fromstring(f"<hierarchy>{screen}</hierarchy>")),
    )
    worker.decrypt = Mock(return_value="9000100022")
    worker.jobs = SimpleNamespace(
        find_one=Mock(return_value={
            "_id": "job-1", "order_id": "ORD-1",
            "state": "awaiting_customer_otp", "otp_generation": 3,
            "otp_postcheck_pending": True,
            "mobile_ciphertext": "encrypted-mobile",
            "otp_postcheck_error_retries": retries,
        }),
        update_one=Mock(),
    )
    return worker


def test_postcheck_verified_otp_page_never_resends():
    worker = _otp_postcheck_worker(
        '<node class="android.widget.EditText" text="" />'
        '<node text="Enter OTP" /><node text="OTP sent to ******3210" />'
    )

    worker.postcheck_waiting_otp_request()

    query, patch = worker.jobs.update_one.call_args.args
    assert query["state"] == "awaiting_customer_otp"
    assert query["otp_generation"] == 3
    assert patch["$set"]["otp_request_confirmed"] is True
    assert "otp_postcheck_pending" in patch["$unset"]


def test_postcheck_explicit_myjio_error_requeues_only_one_request():
    worker = _otp_postcheck_worker('<node text="Something went wrong" />')

    worker.postcheck_waiting_otp_request()

    query, patch = worker.jobs.update_one.call_args.args
    assert query["otp_postcheck_pending"] is True
    assert patch["$set"]["state"] == "ready_request_otp"
    assert patch["$inc"]["otp_postcheck_error_retries"] == 1
    assert "otp_submit_started_at" in patch["$unset"]


def test_postcheck_second_explicit_error_goes_to_manual_review():
    worker = _otp_postcheck_worker(
        '<node text="Something went wrong" />', retries=1
    )

    worker.postcheck_waiting_otp_request()

    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == "manual_review"
    assert patch["$set"]["failure_code"] == "provider_request_failed"
    assert "$inc" not in patch


def test_postcheck_provider_limit_never_retries():
    worker = _otp_postcheck_worker('<node text="OTP request limit reached" />')

    worker.postcheck_waiting_otp_request()

    patch = worker.jobs.update_one.call_args.args[1]
    assert patch["$set"]["state"] == "manual_review"
    assert patch["$set"]["failure_code"] == "provider_otp_limit"
    assert "$inc" not in patch


def test_postcheck_ambiguous_screen_does_not_generate_another_otp():
    worker = _otp_postcheck_worker('<node text="Loading" />')

    worker.postcheck_waiting_otp_request()

    # Retain the bounded observer; a loading page is neither failure nor
    # proof that a code was sent, so it cannot authorize another tap.
    worker.jobs.update_one.assert_not_called()


def test_run_once_postchecks_waiting_otp_under_device_fence():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False)
    worker._device_fencing_token = 7
    worker.heartbeat = Mock()
    worker.claim_job = Mock(return_value=None)
    worker.postcheck_waiting_otp_request = Mock()
    worker.prepare_expired_otp_standby_if_idle = Mock()
    worker.release_device_lease = Mock()

    assert worker.run_once() is False

    worker.postcheck_waiting_otp_request.assert_called_once_with()
    worker.release_device_lease.assert_called_once_with()


def test_verified_otp_is_durably_checkpointed_before_stb_action():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="worker-1")
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock(side_effect=["9000100022", "123456"])
    worker.verify_otp = Mock()
    worker.clear_and_open_app = Mock()
    worker.prepare_post_completion_standby = Mock()
    job = {
        "_id": "JIO-ORD-1",
        "state": "ready_verify_otp",
        "lease_owner": "worker-1",
        "mobile_ciphertext": "mobile-secret",
        "otp_ciphertext": "otp-secret",
        "target_app": "hoichoi",
        "clear_app_data": True,
        "open_app": True,
        "attempts": {"verify_otp": 0, "stb": 0},
    }

    worker.process_job(job)

    checkpoint = worker.jobs.update_one.call_args_list[0]
    assert checkpoint.args[0]["state"] == "ready_verify_otp"
    assert checkpoint.args[1]["$set"]["state"] == "ready_stb"
    assert checkpoint.args[1]["$set"]["attempts.verify_otp"] == 1
    assert "otp_ciphertext" in checkpoint.args[1]["$unset"]
    stb_call = worker.clear_and_open_app.call_args
    assert stb_call.args == ("hoichoi",)
    assert stb_call.kwargs["clear_data"] is True
    assert stb_call.kwargs["open_app"] is True
    assert callable(stb_call.kwargs["before_sensitive_step"])
    completed = worker.jobs.update_one.call_args_list[-1].args[1]["$set"]
    assert completed["state"] == "completed"
    assert "attempts.verify_otp" not in completed
    worker.prepare_post_completion_standby.assert_called_once_with()


def test_post_submit_screen_error_waits_for_same_otp_without_immediate_retry():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False,
        worker_id="worker-1",
        otp_timeout_seconds=300,
    )
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock(return_value="9000100022")

    def submitted_then_screen_error(_mobile, before_submit=None, *, before_input=None):
        before_input()
        before_submit()
        raise WorkerError("myjio_lost_focus", "Post-submit screen changed")

    worker.request_otp = Mock(side_effect=submitted_then_screen_error)
    job = {
        "_id": "JIO-ORD-OTP",
        "state": "ready_request_otp",
        "lease_owner": "worker-1",
        "mobile_ciphertext": "mobile-secret",
        "attempts": {"request_otp": 0},
    }

    worker.process_job(job)

    final_update = worker.jobs.update_one.call_args_list[-1].args[1]
    assert final_update["$set"]["state"] == "awaiting_customer_otp"
    assert final_update["$set"]["otp_postcheck_pending"] is True
    assert final_update["$set"]["otp_request_warning"] == "myjio_lost_focus"
    assert "next_attempt_at" in final_update["$unset"]


def test_confirmed_otp_request_does_not_need_a_second_background_screen_check():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False, worker_id="worker-1", otp_timeout_seconds=300,
    )
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock(return_value="9000100022")
    worker.request_otp = Mock(return_value=OTP_REQUESTED)
    job = {
        "_id": "JIO-ORD-OTP", "state": "ready_request_otp",
        "lease_owner": "worker-1", "mobile_ciphertext": "mobile-secret",
        "attempts": {"request_otp": 0},
    }

    worker.process_job(job)

    final_update = worker.jobs.update_one.call_args_list[-1].args[1]
    assert final_update["$set"]["state"] == "awaiting_customer_otp"
    assert final_update["$set"]["otp_postcheck_pending"] is False


def test_verify_foreground_interruption_preserves_same_otp_without_fresh_request():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False,
        worker_id="worker-1",
        foreground_retry_seconds=15,
    )
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock(side_effect=["9000100022", "123456"])
    worker.request_otp = Mock()
    worker.verify_otp = Mock(
        side_effect=WorkerError(
            "myjio_foreground_interrupted",
            "A different app interrupted MyJio",
        )
    )
    worker.clear_and_open_app = Mock()
    job = {
        "_id": "JIO-ORD-FOREGROUND",
        "state": "ready_verify_otp",
        "lease_owner": "worker-1",
        "mobile_ciphertext": "mobile-secret",
        "otp_ciphertext": "otp-secret",
        "otp_expires_at": datetime.now(timezone.utc) + timedelta(minutes=4),
        "attempts": {"verify_otp": 0, "stb": 0},
    }

    worker.process_job(job)

    updates = [invocation.args[1] for invocation in worker.jobs.update_one.call_args_list]
    assert updates[-1]["$set"]["state"] == "ready_verify_otp"
    assert "next_attempt_at" in updates[-1]["$set"]
    assert all(
        "otp_ciphertext" not in update.get("$unset", {}) for update in updates
    )
    assert not any(
        update.get("$set", {}).get("state") == "ready_request_otp"
        for update in updates
    )
    worker.request_otp.assert_not_called()
    worker.clear_and_open_app.assert_not_called()


def test_unexpected_verify_runtime_error_preserves_same_otp():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False,
        worker_id="worker-1",
        foreground_retry_seconds=15,
    )
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock(side_effect=["9000100022", "123456"])
    worker.verify_otp = Mock(side_effect=RuntimeError("transient runtime error"))
    worker.clear_and_open_app = Mock()
    job = {
        "_id": "JIO-ORD-RUNTIME",
        "state": "ready_verify_otp",
        "lease_owner": "worker-1",
        "mobile_ciphertext": "mobile-secret",
        "otp_ciphertext": "otp-secret",
        "otp_expires_at": datetime.now(timezone.utc) + timedelta(minutes=4),
        "attempts": {"verify_otp": 0, "stb": 0},
    }

    worker.process_job(job)

    update = worker.jobs.update_one.call_args.args[1]
    assert update["$set"]["state"] == "ready_verify_otp"
    assert "otp_ciphertext" not in update.get("$unset", {})
    worker.clear_and_open_app.assert_not_called()


def test_expired_preserved_otp_allows_only_one_fresh_request():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1")
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()
    job = {
        "_id": "JIO-ORD-EXPIRED",
        "lease_owner": "worker-1",
        "otp_ciphertext": "encrypted-secret",
        "otp_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1),
        "otp_expiry_requeues": 0,
    }

    worker.defer_verify_interruption(
        job, WorkerError("otp_not_verified", "Still pending")
    )

    update = worker.jobs.update_one.call_args.args[1]
    assert update["$set"]["state"] == "awaiting_customer_resend"
    assert "otp_expiry_requeues" not in update.get("$inc", {})
    assert "otp_ciphertext" in update["$unset"]


def test_second_expired_recovery_window_moves_to_manual_review():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1")
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()
    job = {
        "_id": "JIO-ORD-EXPIRED-TWICE",
        "lease_owner": "worker-1",
        "otp_ciphertext": "encrypted-secret",
        "otp_expires_at": datetime.now(timezone.utc) - timedelta(seconds=1),
        "otp_expiry_requeues": 1,
    }

    worker.defer_verify_interruption(
        job, WorkerError("otp_not_verified", "Still pending")
    )

    update = worker.jobs.update_one.call_args.args[1]
    assert update["$set"]["state"] == "manual_review"
    assert update["$set"]["failure_code"] == "customer_otp_timeout"


def test_same_registered_mobile_skips_otp_and_completes_stb_directly():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False,
        worker_id="worker-1",
        otp_timeout_seconds=300,
    )
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock(return_value="9000100022")
    worker.request_otp = Mock(return_value=MOBILE_ALREADY_REGISTERED)
    worker.clear_and_open_app = Mock()
    worker.prepare_post_completion_standby = Mock()
    job = {
        "_id": "JIO-ORD-SAME",
        "state": "ready_request_otp",
        "lease_owner": "worker-1",
        "mobile_ciphertext": "mobile-secret",
        "target_app": "sonyliv",
        "clear_app_data": True,
        "open_app": True,
        "attempts": {"request_otp": 0, "verify_otp": 0, "stb": 0},
    }

    worker.process_job(job)

    first_update = worker.jobs.update_one.call_args_list[0].args[1]
    assert first_update["$set"]["state"] == "ready_stb"
    assert "same_mobile_reused_at" in first_update["$set"]
    assert "otp_submit_started_at" in first_update["$unset"]
    stb_call = worker.clear_and_open_app.call_args
    assert stb_call.args == ("sonyliv",)
    assert stb_call.kwargs["clear_data"] is True
    assert stb_call.kwargs["open_app"] is True
    assert callable(stb_call.kwargs["before_sensitive_step"])
    assert worker.jobs.update_one.call_args_list[-1].args[1]["$set"]["state"] == "completed"


def test_rejected_customer_otp_reopens_same_window_without_stb_action():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="worker-1")
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()
    worker.decrypt = Mock(side_effect=["9000100022", "123456"])
    worker.verify_otp = Mock(
        side_effect=WorkerError("customer_otp_rejected", "Rejected")
    )
    worker.clear_and_open_app = Mock()
    job = {
        "_id": "JIO-ORD-WRONG",
        "state": "ready_verify_otp",
        "lease_owner": "worker-1",
        "mobile_ciphertext": "mobile-secret",
        "otp_ciphertext": "otp-secret",
        "otp_generation": 4,
        "invalid_otp_entries": 0,
        "attempts": {"verify_otp": 0, "stb": 0},
    }

    worker.process_job(job)

    update = worker.jobs.update_one.call_args.args[1]
    assert update["$set"]["state"] == "awaiting_customer_otp"
    assert update["$set"]["prompt_generation"] == 3
    assert update["$set"]["invalid_otp_entries"] == 1
    assert update["$set"]["otp_retry_reason"] == "incorrect_otp"
    assert "otp_ciphertext" in update["$unset"]
    worker.clear_and_open_app.assert_not_called()


def test_six_rejected_customer_otps_move_to_manual_review():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1")
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()
    job = {
        "_id": "JIO-ORD-WRONG-3",
        "lease_owner": "worker-1",
        "otp_generation": 1,
        "invalid_otp_entries": 5,
        "invalid_otp_entries_total": 5,
        "otp_hold_count": 1,
        "attempts": {"verify_otp": 5},
    }

    worker.requeue_rejected_customer_otp(job)

    update = worker.jobs.update_one.call_args.args[1]
    assert update["$set"]["state"] == "manual_review"
    assert update["$set"]["failure_code"] == "customer_otp_retry_limit"
    assert update["$set"]["invalid_otp_entries"] == 6


def test_interrupted_submit_checkpoint_never_sends_a_second_otp():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False,
        worker_id="worker-1",
        otp_timeout_seconds=300,
    )
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock()
    worker.request_otp = Mock()
    job = {
        "_id": "JIO-ORD-RECOVER",
        "state": "ready_request_otp",
        "lease_owner": "worker-1",
        "mobile_ciphertext": "mobile-secret",
        "otp_submit_started_at": datetime.now(timezone.utc),
        "attempts": {"request_otp": 0},
    }

    worker.process_job(job)

    worker.decrypt.assert_not_called()
    worker.request_otp.assert_not_called()
    recovered = worker.jobs.update_one.call_args.args[1]
    assert recovered["$set"]["state"] == "awaiting_customer_otp"
    assert recovered["$set"]["otp_request_warning"] == "recovered_submit_checkpoint"


def test_ready_stb_resume_does_not_decrypt_or_verify_otp_again():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="worker-1")
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.decrypt = Mock()
    worker.verify_otp = Mock()
    worker.clear_and_open_app = Mock()
    worker.prepare_post_completion_standby = Mock()
    job = {
        "_id": "JIO-ORD-2",
        "state": "ready_stb",
        "lease_owner": "worker-1",
        "target_app": "sonyliv",
        "clear_app_data": True,
        "open_app": True,
        "attempts": {"verify_otp": 1, "stb": 0},
    }

    worker.process_job(job)

    worker.decrypt.assert_not_called()
    worker.verify_otp.assert_not_called()
    stb_call = worker.clear_and_open_app.call_args
    assert stb_call.args == ("sonyliv",)
    assert stb_call.kwargs["clear_data"] is True
    assert stb_call.kwargs["open_app"] is True
    assert callable(stb_call.kwargs["before_sensitive_step"])
    assert worker.jobs.update_one.call_args.args[1]["$set"]["state"] == "completed"


@pytest.mark.parametrize(
    ("error_code", "expected_state"),
    [
        ("phone_locked", "ready_stb"),
        ("remote_not_ready", "ready_stb"),
        ("adb_timeout", "ready_stb"),
    ],
)
def test_stb_precheck_failures_retry_only_before_destructive_navigation(
    error_code, expected_state
):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1")
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()
    job = {
        "_id": "JIO-ORD-3",
        "state": "ready_stb",
        "attempts": {"stb": 0},
    }

    worker.fail_job(job, "stb", WorkerError(error_code, "safe message"))

    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["state"] == expected_state
    if expected_state == "ready_stb":
        assert fields["next_attempt_at"] > datetime.now(timezone.utc)
    else:
        assert "next_attempt_at" not in fields


def test_main_publishes_sanitized_preflight_failure(monkeypatch):
    from workers import jio_stb_worker as worker_module

    fake_worker = SimpleNamespace(
        preflight=Mock(side_effect=WorkerError("phone_locked", "private detail")),
        heartbeat=Mock(),
    )
    monkeypatch.setattr(
        worker_module.WorkerConfig, "from_env", lambda: SimpleNamespace()
    )
    monkeypatch.setattr(worker_module, "JioWorker", lambda _config: fake_worker)
    monkeypatch.setattr(
        worker_module,
        "build_parser",
        lambda: SimpleNamespace(
            parse_args=lambda: SimpleNamespace(preflight=True, once=False)
        ),
    )

    assert worker_module.main() == 2
    fake_worker.heartbeat.assert_called_once_with(
        "degraded", "phone_locked", force=True
    )


def test_normal_worker_stays_alive_after_recoverable_preflight_failure(monkeypatch):
    from workers import jio_stb_worker as worker_module

    error = WorkerError("phone_not_ready", "private detail")
    fake_worker = SimpleNamespace(
        preflight=Mock(side_effect=error),
        heartbeat=Mock(),
        run_forever=Mock(),
    )
    monkeypatch.setattr(
        worker_module.WorkerConfig, "from_env", lambda: SimpleNamespace()
    )
    monkeypatch.setattr(worker_module, "JioWorker", lambda _config: fake_worker)
    monkeypatch.setattr(
        worker_module,
        "build_parser",
        lambda: SimpleNamespace(
            parse_args=lambda: SimpleNamespace(preflight=False, once=False)
        ),
    )

    assert worker_module.main() == 0
    fake_worker.heartbeat.assert_called_once_with(
        "degraded", "phone_not_ready", force=True
    )
    fake_worker.run_forever.assert_called_once_with(
        initial_preflight_error=error
    )


def test_normal_worker_stays_alive_after_database_preflight_failure(monkeypatch):
    from workers import jio_stb_worker as worker_module

    fake_worker = SimpleNamespace(
        preflight=Mock(side_effect=PyMongoError("temporary outage")),
        heartbeat=Mock(side_effect=PyMongoError("temporary outage")),
        run_forever=Mock(),
    )
    monkeypatch.setattr(
        worker_module.WorkerConfig, "from_env", lambda: SimpleNamespace()
    )
    monkeypatch.setattr(worker_module, "JioWorker", lambda _config: fake_worker)
    monkeypatch.setattr(
        worker_module,
        "build_parser",
        lambda: SimpleNamespace(
            parse_args=lambda: SimpleNamespace(preflight=False, once=False)
        ),
    )

    assert worker_module.main() == 0
    recovery_error = fake_worker.run_forever.call_args.kwargs[
        "initial_preflight_error"
    ]
    assert recovery_error.code == "database_unavailable"
    fake_worker.heartbeat.assert_called_once_with(
        "degraded", "database_unavailable", force=True
    )


def test_worker_retries_after_database_failure_without_blocking_idle_standby(monkeypatch):
    from workers import jio_stb_worker as worker_module

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        worker_id="test-worker", dry_run=True,
        stb_clear_data_enabled=False, poll_seconds=2,
    )
    worker.run_once = Mock(side_effect=PyMongoError("temporary outage"))
    worker.heartbeat = Mock(side_effect=PyMongoError("temporary outage"))
    worker.prepare_startup_standby_if_idle = Mock(
        side_effect=PyMongoError("temporary outage")
    )
    monkeypatch.setattr(
        worker_module.time, "sleep", Mock(side_effect=KeyboardInterrupt)
    )

    with pytest.raises(KeyboardInterrupt):
        worker.run_forever()

    worker.run_once.assert_called_once_with()
    worker.prepare_startup_standby_if_idle.assert_not_called()
    worker.heartbeat.assert_called_once_with(
        "degraded", "database_unavailable", force=True
    )


def test_idle_poll_checks_next_order_without_cold_standby(monkeypatch):
    from workers import jio_stb_worker as worker_module

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        worker_id="test-worker", dry_run=False,
        stb_clear_data_enabled=True, poll_seconds=2,
    )
    worker.run_once = Mock(side_effect=[False, KeyboardInterrupt])
    worker.prepare_startup_standby_if_idle = Mock()
    worker._report_recovery_health = Mock()
    sleep = Mock()
    monkeypatch.setattr(worker_module.time, "sleep", sleep)

    with pytest.raises(KeyboardInterrupt):
        worker.run_forever()

    assert worker.run_once.call_count == 2
    sleep.assert_called_once_with(2)
    worker.prepare_startup_standby_if_idle.assert_not_called()


def test_adb_timeout_does_not_expose_typed_secret(monkeypatch):
    secret = "654321"

    def timeout(*_args, **_kwargs):
        raise __import__("subprocess").TimeoutExpired(
            cmd=["adb", "shell", "input", "text", secret],
            timeout=30,
        )

    monkeypatch.setattr("workers.jio_stb_worker.subprocess.run", timeout)
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))

    with pytest.raises(WorkerError) as error:
        device.run("shell", "input", "text", secret)

    assert error.value.code == "adb_timeout"
    assert secret not in str(error.value)
    assert error.value.__suppress_context__ is True


def test_worker_recovery_does_not_reconnect_an_authorized_phone(monkeypatch):
    from workers import jio_stb_worker as worker_module

    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.run = Mock(return_value="device")
    device.require_unlocked = Mock()
    reconnect = Mock(side_effect=AssertionError("must not reset an active USB transport"))
    monkeypatch.setattr(worker_module.subprocess, "run", reconnect)

    device.recover_transport()

    device.run.assert_called_once_with("get-state", timeout=10)
    device.require_unlocked.assert_called_once_with()
    reconnect.assert_not_called()


def test_worker_recovery_waits_for_missing_phone_without_forced_reconnect(monkeypatch):
    from workers import jio_stb_worker as worker_module

    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.run = Mock(side_effect=WorkerError("adb_command_failed", "synthetic device missing"))
    device.require_unlocked = Mock()
    reconnect = Mock(side_effect=AssertionError("must not reset a reappearing phone"))
    monkeypatch.setattr(worker_module.subprocess, "run", reconnect)

    with pytest.raises(WorkerError) as caught:
        device.recover_transport()

    assert caught.value.code == "phone_not_ready"
    device.require_unlocked.assert_not_called()
    reconnect.assert_not_called()


def test_worker_recovery_preserves_adb_timeout_diagnostic(monkeypatch):
    from workers import jio_stb_worker as worker_module

    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.run = Mock(side_effect=WorkerError("adb_timeout", "synthetic timeout"))
    reconnect = Mock(side_effect=AssertionError("must not reset USB on timeout"))
    monkeypatch.setattr(worker_module.subprocess, "run", reconnect)

    with pytest.raises(WorkerError) as caught:
        device.recover_transport()

    assert caught.value.code == "adb_timeout"
    reconnect.assert_not_called()


def test_adb_command_with_none_stdout_is_treated_as_empty(monkeypatch):
    completed = SimpleNamespace(returncode=0, stdout=None, stderr=None)
    monkeypatch.setattr(
        "workers.jio_stb_worker.subprocess.run", Mock(return_value=completed)
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))

    assert device.run("shell", "true") == ""


def test_adb_output_is_always_decoded_as_utf8(monkeypatch):
    run = Mock(return_value=SimpleNamespace(returncode=0, stdout="Profile 🤩", stderr=""))
    monkeypatch.setattr("workers.jio_stb_worker.subprocess.run", run)
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))

    assert device.run("shell", "uiautomator", "dump") == "Profile 🤩"
    assert run.call_args.kwargs["encoding"] == "utf-8"
    assert run.call_args.kwargs["errors"] == "replace"


def test_worker_refuses_clear_data_without_calibrated_profile_ack(monkeypatch):
    key = Fernet.generate_key().decode("ascii")
    for name, value in {
        "MONGO_URI": "mongodb://localhost:27017",
        "MONGO_DB_NAME": "ott_test",
        "JIO_AUTOMATION_ENCRYPTION_KEY": key,
        "JIO_PHONE_SERIAL": "TEST-SERIAL",
        "JIO_AUTOMATION_DRY_RUN": "false",
        "JIO_STB_CLEAR_DATA_ENABLED": "true",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("JIO_STB_LIVE_PROFILE_ACK", raising=False)
    worker = object.__new__(JioWorker)
    worker.config = WorkerConfig.from_env()

    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_hotstar(clear_data=True, open_app=True)

    assert error.value.code == "stb_profile_not_acknowledged"
    assert VERIFIED_STB_PROFILE not in str(error.value)


def test_worker_refuses_uncalibrated_app_before_touching_remote():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(app_down_count=lambda _target: None)
    worker.device = Mock()

    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_app("zee5", clear_data=True, open_app=True)

    assert error.value.code == "app_profile_not_calibrated"
    worker.device.assert_not_called()


@pytest.mark.asyncio
async def test_admin_enable_saves_phone_question_and_previous_setting(monkeypatch):
    service = {
        "_id": "svc-1",
        "plans": [{
            **_enabled_plan(),
            "jio_automation": {"enabled": False},
            "required_info_mode": "inherit",
            "required_info": "",
        }],
    }
    collection = SimpleNamespace(
        find_one=AsyncMock(return_value=service),
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)),
    )
    monkeypatch.setattr(admin_services, "services_col", lambda: collection)
    render = AsyncMock()
    monkeypatch.setattr(admin_services, "_render_plan_view", render)
    query = SimpleNamespace(
        data="admin_jio_auto_toggle:svc-1:plan-1",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )

    await unwrap(admin_services.admin_plan_jio_toggle_callback)(
        SimpleNamespace(callback_query=query), SimpleNamespace()
    )

    fields = collection.update_one.await_args.args[1]["$set"]
    assert fields["plans.$.jio_automation"]["enabled"] is True
    assert fields["plans.$.jio_automation"]["previous_required_info_mode"] == "inherit"
    assert fields["plans.$.required_info_mode"] == "custom"
    assert "10-digit mobile number" in fields["plans.$.required_info"]
    render.assert_awaited_once_with(query, "svc-1", "plan-1")


@pytest.mark.asyncio
async def test_admin_jio_screen_reports_recent_worker_mode(monkeypatch):
    service = {"_id": "svc-1", "plans": [_enabled_plan()]}
    monkeypatch.setattr(
        admin_services,
        "services_col",
        lambda: SimpleNamespace(find_one=AsyncMock(return_value=service)),
    )
    monkeypatch.setattr(
        admin_services,
        "jio_worker_status_col",
        lambda: SimpleNamespace(find_one=AsyncMock(return_value={
            "last_seen_at": datetime.now(timezone.utc),
            "state": "ready",
            "dry_run": True,
            "stb_clear_data_enabled": False,
            "configured_apps": ["jiohotstar"],
        })),
    )
    query = SimpleNamespace(
        data="admin_jio_auto:svc-1:plan-1",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )

    await unwrap(admin_services.admin_plan_jio_callback)(
        SimpleNamespace(callback_query=query), SimpleNamespace()
    )

    text = query.edit_message_text.await_args.args[0]
    assert "Local worker: Online (Dry Run), Clear Data locked" in text
    assert "TV app profile: Ready" in text
    keyboard = query.edit_message_text.await_args.kwargs["reply_markup"]
    callbacks = {
        button.callback_data
        for row in keyboard.inline_keyboard
        for button in row
        if button.callback_data
    }
    for app_id in jio_automation.JIO_TARGET_APPS:
        assert f"admin_jio_auto_app:svc-1:plan-1:{app_id}" in callbacks


@pytest.mark.asyncio
async def test_admin_app_selection_keeps_enabled_customer_prompt_in_sync(monkeypatch):
    service = {"_id": "svc-1", "plans": [_enabled_plan()]}
    collection = SimpleNamespace(
        find_one=AsyncMock(return_value=service),
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)),
    )
    monkeypatch.setattr(admin_services, "services_col", lambda: collection)
    render = AsyncMock()
    monkeypatch.setattr(admin_services, "_render_plan_view", render)
    query = SimpleNamespace(
        data="admin_jio_auto_app:svc-1:plan-1:sonyliv",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )

    await unwrap(admin_services.admin_plan_jio_app_callback)(
        SimpleNamespace(callback_query=query), SimpleNamespace()
    )

    fields = collection.update_one.await_args.args[1]["$set"]
    assert fields["plans.$.jio_automation"]["target_app"] == "sonyliv"
    assert fields["plans.$.required_info_mode"] == "custom"
    assert "SonyLIV" in fields["plans.$.required_info"]
    render.assert_awaited_once_with(query, "svc-1", "plan-1")


@pytest.mark.asyncio
async def test_manual_review_returns_processing_order_to_manual_chat(monkeypatch):
    orders = SimpleNamespace(
        update_one=AsyncMock(return_value=SimpleNamespace(matched_count=1)),
        find_one=AsyncMock(return_value={
            "_id": "ORD-TEST",
            "user_id": 123,
            "status": "pending",
        }),
    )
    jobs = SimpleNamespace(update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    from utils import delivery

    manual_notice = AsyncMock()
    monkeypatch.setattr(delivery, "notify_manual_order_staff", manual_notice)
    admin_notice = AsyncMock()
    monkeypatch.setattr(jio_automation, "_notify_admins", admin_notice)
    bot = SimpleNamespace(send_message=AsyncMock())
    job = {
        "_id": "JIO-ORD-TEST",
        "order_id": "ORD-TEST",
        "user_id": 123,
        "state": "manual_review",
        "mobile_last4": "3210",
        "failure_code": "phone_not_ready",
    }

    await jio_automation._resolve_manual_review(
        SimpleNamespace(bot=bot), job, datetime.now(timezone.utc)
    )

    order_update = orders.update_one.await_args.args[1]["$set"]
    assert order_update["status"] == "pending"
    assert order_update["fulfillment_mode"] == "manual"
    manual_notice.assert_awaited_once()
    bot.send_message.assert_awaited_once()
    admin_notice.assert_awaited_once()
    job_update = jobs.update_one.await_args.args[1]
    assert job_update["$set"]["purge_at"] > datetime.now(timezone.utc) + timedelta(days=89)
    assert "mobile_ciphertext" in job_update["$unset"]
    assert "otp_ciphertext" in job_update["$unset"]


@pytest.mark.asyncio
async def test_completed_worker_job_uses_existing_order_completion_path(monkeypatch):
    orders = SimpleNamespace(
        find_one=AsyncMock(return_value={
            "_id": "ORD-DONE",
            "status": "processing",
            "fulfillment_duration": "1 Month",
        }),
        update_one=AsyncMock(),
    )
    jobs = SimpleNamespace(update_one=AsyncMock())
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    from utils import delivery

    complete = AsyncMock(return_value=True)
    monkeypatch.setattr(delivery, "complete_automated_manual_order", complete)
    job = {
        "_id": "JIO-ORD-DONE",
        "order_id": "ORD-DONE",
        "user_id": 123,
        "state": "completed",
        "completed_at": datetime.now(timezone.utc),
    }

    await jio_automation._resolve_completed(
        SimpleNamespace(bot=SimpleNamespace()), job, datetime.now(timezone.utc)
    )

    complete.assert_awaited_once()
    final_update = jobs.update_one.await_args.args[1]
    assert final_update["$set"]["state"] == "delivered"
    assert final_update["$set"]["purge_at"] > datetime.now(timezone.utc) + timedelta(days=89)
    assert "otp_ciphertext" in final_update["$unset"]


@pytest.mark.asyncio
async def test_same_mobile_reuse_notice_is_clear_english_and_idempotent(monkeypatch):
    now = datetime.now(timezone.utc)
    job = {
        "_id": "JIO-ORD-SAME-NOTICE",
        "order_id": "ORD-SAME-NOTICE",
        "user_id": 123,
        "state": "ready_stb",
        "same_mobile_reused_at": now,
    }
    jobs = SimpleNamespace(
        find_one_and_update=AsyncMock(return_value=job),
        update_one=AsyncMock(),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation._notify_same_mobile_reuse(
        SimpleNamespace(bot=bot), job, now
    )

    bot.send_message.assert_awaited_once()
    message = bot.send_message.await_args.kwargs["text"]
    assert "Activation started without OTP" in message
    assert "already registered" in message
    assert "no OTP is required" in message
    claim_filter = jobs.find_one_and_update.await_args.args[0]
    assert claim_filter["same_mobile_notice_sent_at"] == {"$exists": False}
    final_update = jobs.update_one.await_args.args[1]
    assert final_update["$set"]["same_mobile_notice_sent_at"] == now
    assert "same_mobile_notice_lock_until" in final_update["$unset"]


@pytest.mark.asyncio
async def test_automated_completion_claims_only_processing_order(monkeypatch):
    from support import order_service
    from utils import delivery

    order = {"_id": "ORD-PROCESSING", "status": "processing"}
    monkeypatch.setattr(
        delivery,
        "orders_col",
        lambda: SimpleNamespace(find_one=AsyncMock(return_value=order)),
    )
    finish = AsyncMock(return_value=True)
    monkeypatch.setattr(delivery, "_complete_order", finish)
    sync = AsyncMock()
    monkeypatch.setattr(order_service, "sync_manual_order_status", sync)
    context = SimpleNamespace(bot=SimpleNamespace())

    completed = await delivery.complete_automated_manual_order(
        "ORD-PROCESSING", "Activated", "1 Month", context
    )

    assert completed is True
    assert finish.await_args.kwargs["expected_status"] == "processing"
    assert "notify_readonly" not in finish.await_args.kwargs
    sync.assert_awaited_once_with(context.bot, "ORD-PROCESSING")


def test_live_stb_sequence_normalizes_each_destructive_menu(monkeypatch):
    root = __import__("xml.etree.ElementTree", fromlist=["Element"]).Element("root")
    __import__("xml.etree.ElementTree", fromlist=["SubElement"]).SubElement(
        root, "node", {"resource-id": "remote_dpad"}
    )

    class Device:
        def __init__(self):
            self.keys = []

        def shell(self, *args):
            return ""

        def launch_activity(self, _component, **_kwargs):
            return None

        def require_unlocked(self):
            return None

        def foreground_package(self):
            return "com.jio.home"

        def dump_ui(self, **_kwargs):
            return root

        def remote_key(self, key, **_kwargs):
            self.keys.append(key)

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=True,
        live_profile_ack=VERIFIED_STB_PROFILE,
        settings_sequence=("HOME", "UP", "OK"),
        list_normalize_up_count=3,
        stb_device_label="",
        hotstar_down_count=2,
        app_down_count=lambda _target: 2,
    )
    worker.device = Device()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", lambda _seconds: None)

    worker.clear_and_open_hotstar(clear_data=True, open_app=True)

    assert worker.device.keys == ["HOME", "UP", "OK"] + ["UP"] * 120 + [
        "DOWN", "DOWN", "OK",
        "DOWN", "OK", "UP", "OK", "UP", "OK",
        "WAIT:12", "OK", "WAIT:5", "OK", "WAIT:5", "BACK", "BACK",
        "BACK",
    ]


def test_hotstar_post_activation_clear_can_be_disabled(monkeypatch):
    class Device:
        def __init__(self):
            self.keys = []

        def shell(self, *_args):
            return ""

        def require_unlocked(self):
            return None

        def remote_key(self, key, **_kwargs):
            self.keys.append(key)

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=True,
        stb_hotstar_post_clear_enabled=False,
        live_profile_ack=VERIFIED_STB_PROFILE,
        settings_sequence=(),
        list_normalize_up_count=0,
        app_down_count=lambda _target: 0,
    )
    worker.device = Device()
    worker._ensure_jio_remote_ready = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app("jiohotstar", clear_data=True, open_app=True)

    assert worker.device.keys == ["UP"] * 120 + [
        "OK", "DOWN", "OK", "UP", "OK", "UP", "OK",
        "WAIT:12", "OK", "WAIT:5", "OK", "WAIT:5", "BACK", "BACK", "BACK",
    ]


def test_hotstar_completion_notice_precedes_post_activation_clear(monkeypatch):
    events = []

    class Device:
        def shell(self, *_args):
            return ""

        def require_unlocked(self):
            return None

        def remote_key(self, key, **_kwargs):
            events.append(key)

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=True,
        stb_hotstar_post_clear_enabled=True,
        live_profile_ack=VERIFIED_STB_PROFILE,
        settings_sequence=(),
        list_normalize_up_count=0,
        app_down_count=lambda _target: 0,
    )
    worker.device = Device()
    worker._ensure_jio_remote_ready = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app(
        "jiohotstar", clear_data=True, open_app=True,
        on_activation_step=lambda: events.append("ACTIVATION_NOTICE"),
    )

    assert events == ["UP"] * 120 + [
        "OK", "UP", "OK", "ACTIVATION_NOTICE", "WAIT:12", "OK",
        "WAIT:5", "OK", "WAIT:5", "BACK", "BACK", "DOWN", "OK", "UP", "OK", "BACK",
    ]


def test_prepared_application_list_skips_home_and_uses_fast_row_delay(monkeypatch):
    class Device:
        def __init__(self):
            self.keys = []

        def shell(self, *_args):
            return ""

        def require_unlocked(self):
            return None

        def remote_key(self, key, **kwargs):
            self.keys.append((key, kwargs.get("delay_ms")))

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=False,
        live_profile_ack="",
        settings_sequence=("HOME", "OK"),
        list_normalize_up_count=30,
        row_step_delay_ms=250,
        app_down_count=lambda _target: 3,
    )
    worker.device = Device()
    worker._app_list_ready_until_monotonic = float("inf")
    worker._ensure_jio_remote_ready = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app("hoichoi", clear_data=False, open_app=False)

    assert worker.device.keys == [("UP", 250)] * 120 + [
        ("DOWN", 250),
        ("DOWN", 250),
        ("DOWN", 250),
        ("OK", 62),
    ]
    assert worker._application_list_ready() is False


def test_prepare_application_list_parks_at_top_with_fast_rows(monkeypatch):
    class Device:
        def __init__(self):
            self.keys = []

        def shell(self, *_args):
            return ""

        def require_unlocked(self):
            return None

        def remote_key(self, key, **kwargs):
            self.keys.append((key, kwargs.get("delay_ms")))

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        settings_sequence=("HOME", "OK"),
        list_normalize_up_count=3,
        row_step_delay_ms=250,
        app_list_ready_ttl_seconds=900,
    )
    worker.device = Device()
    worker._ensure_jio_remote_ready = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.prepare_application_list()

    assert worker.device.keys == [
        ("HOME", None),
        ("OK", None),
    ] + [("UP", 250)] * 120
    assert worker._application_list_ready() is True


def test_sony_ready_list_round_trip_uses_22_down_then_10ms_top_normalization(monkeypatch):
    """Stitch target selection, confirmed exit, and next-order standby together."""
    events = []
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=False,
        live_profile_ack="",
        settings_sequence=("HOME", "OK"),
        list_normalize_up_count=30,
        row_step_delay_ms=10,
        tv_key_delay_ms=250,
        app_list_ready_ttl_seconds=900,
        app_down_count=lambda target: 22 if target == "sonyliv" else None,
    )
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), shell=Mock(return_value=""),
        foreground_package=Mock(return_value=JIOHOME_PACKAGE),
        remote_repeat=Mock(side_effect=lambda key, count, **kwargs: events.append(
            ("rows", key, count, kwargs["delay_ms"])
        )),
        remote_key=Mock(side_effect=lambda key, **kwargs: events.append(
            ("key", key, kwargs.get("delay_ms"))
        )),
    )
    worker._ensure_jio_remote_ready = Mock()
    worker._application_list_ready = Mock(return_value=True)
    worker.prepare_myjio_mobile_entry = Mock(side_effect=lambda: events.append("MYJIO_READY"))
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app("sonyliv", clear_data=False, open_app=True)
    worker.prepare_post_completion_standby()

    assert events == [
        ("rows", "UP", 120, 10),
        ("rows", "DOWN", 22, 10),
        ("key", "OK", 250), ("key", "UP", 250), ("key", "OK", 250),
        ("key", "WAIT:10", 250), ("key", "BACK", 250),
        ("key", "BACK", 250), ("key", "OK", 250),
        ("key", "BACK", 250),
        ("rows", "UP", 120, 10), "MYJIO_READY",
    ]
    worker.device.remote_repeat.assert_has_calls([
        call("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10),
        call("UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=10),
    ])
    assert worker._app_list_ready_until_monotonic > 0


@pytest.mark.parametrize(
    ("target_app", "post_open"),
    [
        ("jiohotstar", ["WAIT:12", "OK", "WAIT:5", "OK", "WAIT:5", "BACK", "BACK", "BACK"]),
        ("hoichoi", ["WAIT:10", "BACK", "UP", "OK", "BACK"]),
        ("sonyliv", ["WAIT:10", "BACK", "BACK", "OK", "BACK"]),
        ("zee5", ["WAIT:10", "OK", "DOWN", "DOWN", "OK", "WAIT:5", "BACK", "UP", "OK", "BACK"]),
    ],
)
def test_each_app_uses_its_confirmed_post_open_sequence(
    monkeypatch, target_app, post_open
):
    root = __import__("xml.etree.ElementTree", fromlist=["Element"]).Element("root")
    __import__("xml.etree.ElementTree", fromlist=["SubElement"]).SubElement(
        root, "node", {"resource-id": "remote_dpad"}
    )

    class Device:
        def __init__(self):
            self.keys = []

        def shell(self, *args):
            return ""

        def launch_activity(self, _component, **_kwargs):
            return None

        def require_unlocked(self):
            return None

        def foreground_package(self):
            return "com.jio.home"

        def dump_ui(self, **_kwargs):
            return root

        def remote_key(self, key, **_kwargs):
            self.keys.append(key)

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=False,
        live_profile_ack="",
        settings_sequence=(),
        list_normalize_up_count=1,
        stb_device_label="",
        app_down_count=lambda _target: 0,
    )
    worker.device = Device()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", lambda _seconds: None)

    worker.clear_and_open_app(target_app, clear_data=False, open_app=True)

    assert worker.device.keys == ["UP"] * 120 + ["OK", "UP", "OK", *post_open]


@pytest.mark.parametrize("target_app", ["jiohotstar", "hoichoi", "sonyliv", "zee5"])
def test_tv_activation_checkpoint_precedes_exit(monkeypatch, target_app):
    events = []

    class Device:
        def shell(self, *_args):
            return ""

        def require_unlocked(self):
            return None

        def remote_key(self, key, **_kwargs):
            events.append(key)

    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=False,
        live_profile_ack="",
        settings_sequence=(),
        list_normalize_up_count=0,
        app_down_count=lambda _target: 0,
    )
    worker.device = Device()
    worker._ensure_jio_remote_ready = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker.clear_and_open_app(
        target_app,
        clear_data=False,
        open_app=True,
        on_activation_step=lambda: events.append("ACTIVATION_NOTICE"),
    )

    assert events.count("ACTIVATION_NOTICE") == 1
    assert events.index("ACTIVATION_NOTICE") < events.index("BACK")
    if target_app == "jiohotstar":
        assert events.index("ACTIVATION_NOTICE") < events.index("WAIT:12")
    else:
        assert events.index("ACTIVATION_NOTICE") < events.index("WAIT:10")


def test_tv_activation_checkpoint_is_fenced_to_live_job():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id="worker-1")
    worker.jobs = SimpleNamespace(
        update_one=Mock(return_value=SimpleNamespace(matched_count=1))
    )
    worker.heartbeat = Mock()
    worker.job_still_owned = Mock(return_value=True)
    worker.clear_and_open_app = Mock(
        side_effect=lambda *_args, **kwargs: kwargs["on_activation_step"]()
    )
    worker.prepare_post_completion_standby = Mock()
    job = {
        "_id": "JIO-EARLY",
        "state": "ready_stb",
        "lease_owner": "worker-1",
        "target_app": "jiohotstar",
    }

    worker.process_job(job)

    checkpoint = worker.jobs.update_one.call_args_list[0]
    assert checkpoint.args[0] == {
        "_id": "JIO-EARLY", "state": "ready_stb", "lease_owner": "worker-1",
        "number_backend": {"$exists": False},
    }
    assert "tv_activation_step_at" in checkpoint.args[1]["$set"]
    assert worker.jobs.update_one.call_args_list[-1].args[1]["$set"]["state"] == "completed"


@pytest.mark.asyncio
async def test_tv_activation_checkpoint_does_not_send_second_customer_receipt(monkeypatch):
    now = datetime.now(timezone.utc)
    job = {
        "_id": "JIO-EARLY",
        "order_id": "ORD-EARLY",
        "user_id": 123,
        "state": "ready_stb",
        "target_app": "jiohotstar",
        "tv_activation_step_at": now,
    }
    jobs = SimpleNamespace(
        find_one_and_update=AsyncMock(return_value=job),
        update_one=AsyncMock(),
    )
    orders = SimpleNamespace(
        find_one=AsyncMock(return_value={"_id": "ORD-EARLY", "status": "processing"})
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: orders)
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation._notify_tv_activation_step(SimpleNamespace(bot=bot), job, now)

    bot.send_message.assert_not_awaited()
    jobs.find_one_and_update.assert_not_awaited()
    jobs.update_one.assert_not_awaited()
    orders.find_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_tv_activation_notice_skips_cancelled_order(monkeypatch):
    now = datetime.now(timezone.utc)
    job = {"_id": "JIO-CANCELLED", "order_id": "ORD-CANCELLED", "state": "ready_stb"}
    jobs = SimpleNamespace(
        find_one_and_update=AsyncMock(return_value=job),
        update_one=AsyncMock(),
    )
    monkeypatch.setattr(jio_automation, "jio_automation_jobs_col", lambda: jobs)
    monkeypatch.setattr(jio_automation, "orders_col", lambda: SimpleNamespace(
        find_one=AsyncMock(return_value={"status": "cancelled"})
    ))
    bot = SimpleNamespace(send_message=AsyncMock())

    await jio_automation._notify_tv_activation_step(SimpleNamespace(bot=bot), job, now)

    bot.send_message.assert_not_awaited()
    jobs.find_one_and_update.assert_not_awaited()
    jobs.update_one.assert_not_awaited()


def test_remote_recovery_launches_explicit_stb_shortcut(monkeypatch):
    root = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node resource-id="com.jio.home:id/remote_dpad" /></hierarchy>'
    )
    device = SimpleNamespace(
        launch_activity=Mock(),
        foreground_package=Mock(return_value="com.jio.home"),
        dump_ui=Mock(return_value=root),
        tap_known_android_permission=Mock(return_value=False),
        tap_exact_label_in_root=Mock(return_value=False),
        shell=Mock(),
    )
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(stb_device_label="Bed Room TV")
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker._ensure_jio_remote_ready()

    device.launch_activity.assert_called_once_with(
        "com.jio.home/.cleanarchitecture.common.screen.RemoteShortcutActivity",
        action="com.jio.btremoteapp.action.OPEN_BT_REMOTE",
    )
    device.tap_exact_label_in_root.assert_not_called()


def test_remote_recovery_never_dumps_a_foreign_foreground_screen(monkeypatch):
    ready = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node resource-id="remote_dpad" /></hierarchy>'
    )
    device = SimpleNamespace(
        launch_activity=Mock(),
        foreground_package=Mock(side_effect=["com.phonepe.app", "com.jio.home"]),
        dump_ui=Mock(return_value=ready),
        tap_known_android_permission=Mock(return_value=False),
        tap_exact_label_in_root=Mock(return_value=False),
        shell=Mock(),
    )
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(stb_device_label="Bed Room TV")
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker._ensure_jio_remote_ready()

    device.dump_ui.assert_called_once_with(expected_package="com.jio.home")
    assert device.launch_activity.call_count == 2


def test_remote_recovery_reconnects_only_configured_saved_tv(monkeypatch):
    selector = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node text="Bed Room TV" bounds="[10,20][110,120]" /></hierarchy>'
    )
    ready = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring(
        '<hierarchy><node resource-id="remote_dpad" /></hierarchy>'
    )
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.launch_activity = Mock()
    device.foreground_package = Mock(return_value="com.jio.home")
    device.dump_ui = Mock(side_effect=[selector, ready])
    device.tap = Mock()
    device.shell = Mock()
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(stb_device_label="Bed Room TV")
    worker.device = device
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    worker._ensure_jio_remote_ready()

    device.tap.assert_called_once_with(
        60, 70, wait_seconds=1, expected_package="com.jio.home"
    )
    assert device.dump_ui.call_count == 2


def test_remote_hides_phone_keyboard_before_any_tv_press():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    ready = parse('<hierarchy><node resource-id="remote_dpad" /></hierarchy>')
    device = SimpleNamespace(
        launch_activity=Mock(), foreground_package=Mock(return_value=JIOHOME_PACKAGE),
        dump_ui=Mock(return_value=ready),
        soft_keyboard_visible=Mock(side_effect=[True, False]),
        hide_soft_keyboard_if_visible=Mock(return_value=True),
        remote_key=Mock(),
    )
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(stb_device_label="")
    worker.device = device

    worker._ensure_jio_remote_ready()

    device.hide_soft_keyboard_if_visible.assert_called_once_with(
        expected_package=JIOHOME_PACKAGE
    )
    assert device.dump_ui.call_count == 2
    device.remote_key.assert_not_called()


def test_remote_stops_if_phone_keyboard_does_not_close():
    parse = __import__("xml.etree.ElementTree", fromlist=["fromstring"]).fromstring
    ready = parse('<hierarchy><node resource-id="remote_dpad" /></hierarchy>')
    device = SimpleNamespace(
        launch_activity=Mock(), foreground_package=Mock(return_value=JIOHOME_PACKAGE),
        dump_ui=Mock(return_value=ready),
        soft_keyboard_visible=Mock(return_value=True),
        hide_soft_keyboard_if_visible=Mock(return_value=True),
        remote_key=Mock(),
    )
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(stb_device_label="")
    worker.device = device

    with pytest.raises(WorkerError) as caught:
        worker._ensure_jio_remote_ready()
    assert caught.value.code == "remote_keyboard_obscured"
    device.remote_key.assert_not_called()


def test_worker_heartbeat_is_throttled_and_contains_no_full_serial():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=True,
        stb_clear_data_enabled=False,
        live_profile_ack="",
        phone_serial="SECRET-SERIAL-1234",
        worker_id="worker-1",
        configured_apps=lambda: ["jiohotstar"],
    )
    worker.status = SimpleNamespace(update_one=Mock())
    worker._last_heartbeat_monotonic = 0.0

    worker.heartbeat("ready")
    worker.heartbeat("ready")

    worker.status.update_one.assert_called_once()
    fields = worker.status.update_one.call_args.args[1]["$set"]
    assert fields["phone_serial_last4"] == "1234"
    assert fields["configured_apps"] == ["jiohotstar"]
    assert "SECRET-SERIAL" not in str(fields)


def test_startup_standby_never_interrupts_an_active_otp_session():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False)
    worker._startup_standby_attempted = False
    worker.jobs = SimpleNamespace(find_one=Mock(return_value={"_id": "active"}))
    worker.acquire_device_lease = Mock()
    worker.prepare_idle_standby = Mock()

    assert worker.prepare_startup_standby_if_idle() is False
    worker.acquire_device_lease.assert_not_called()
    worker.prepare_idle_standby.assert_not_called()


def test_idle_standby_does_not_reopen_jiohome_when_tv_checkpoint_is_ready():
    worker = object.__new__(JioWorker)
    worker._application_list_ready = Mock(return_value=True)
    worker.prepare_application_list = Mock()
    worker.prepare_myjio_mobile_entry = Mock()

    worker.prepare_idle_standby()

    worker.prepare_application_list.assert_not_called()
    worker.prepare_myjio_mobile_entry.assert_called_once_with()


def test_post_completion_standby_reuses_current_jiohome_screen(monkeypatch):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        app_list_ready_ttl_seconds=900,
    )
    worker._app_list_ready_until_monotonic = 0.0
    worker.device = SimpleNamespace(
        foreground_package=Mock(return_value=JIOHOME_PACKAGE)
    )
    worker._move_application_list_to_top = Mock()
    worker.prepare_application_list = Mock()
    worker.prepare_myjio_mobile_entry = Mock()
    monkeypatch.setattr(
        "workers.jio_stb_worker.time.monotonic", lambda: 100.0
    )

    worker.prepare_post_completion_standby()

    worker._move_application_list_to_top.assert_called_once_with()
    worker.prepare_application_list.assert_not_called()
    worker.prepare_myjio_mobile_entry.assert_called_once_with()
    assert worker._app_list_ready_until_monotonic == 1000.0


def test_tv_list_checkpoint_survives_worker_restart_and_is_consumed():
    class Checkpoints:
        def __init__(self):
            self.document = None

        def find_one(self, query, _projection):
            assert query == {"_id": "device-1"}
            return self.document

        def update_one(self, query, update, upsert=False):
            assert query == {"_id": "device-1"}
            self.document = {"_id": "device-1", **update["$set"]}

    checkpoints = Checkpoints()
    config = SimpleNamespace(device_id="device-1", app_list_ready_ttl_seconds=900)
    first = object.__new__(JioWorker)
    first.config = config
    first.tv_checkpoints = checkpoints
    first._mark_application_list_ready()

    restarted = object.__new__(JioWorker)
    restarted.config = config
    restarted.tv_checkpoints = checkpoints
    restarted._durable_app_list_loaded = False
    restarted._app_list_ready_until_monotonic = 0.0
    assert restarted._application_list_ready() is True

    restarted._invalidate_application_list_ready()
    after_consumption = object.__new__(JioWorker)
    after_consumption.config = config
    after_consumption.tv_checkpoints = checkpoints
    after_consumption._durable_app_list_loaded = False
    after_consumption._app_list_ready_until_monotonic = 0.0
    assert after_consumption._application_list_ready() is False


def test_expired_durable_tv_checkpoint_is_not_reused():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(device_id="device-1")
    worker.tv_checkpoints = SimpleNamespace(find_one=Mock(return_value={
        "state": "applications_list_top",
        "ready_until": datetime.now(timezone.utc) - timedelta(seconds=1),
    }))
    worker._durable_app_list_loaded = False
    worker._app_list_ready_until_monotonic = 0.0

    assert worker._application_list_ready() is False


def test_device_lease_forces_refresh_of_stale_in_memory_tv_checkpoint():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(device_id="device-1")
    worker.tv_checkpoints = SimpleNamespace(find_one=Mock(return_value={
        "state": "not_ready", "ready_until": datetime.now(timezone.utc),
    }))
    worker._durable_app_list_loaded = True
    worker._app_list_ready_until_monotonic = float("inf")

    assert worker._application_list_ready(force_reload=True) is False
    assert worker._app_list_ready_until_monotonic == 0.0
    worker.tv_checkpoints.find_one.assert_called_once()


def test_tv_navigation_stops_if_durable_checkpoint_cannot_be_invalidated():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        device_id="device-1", app_down_count=lambda _target: 8,
    )
    worker.tv_checkpoints = SimpleNamespace(
        find_one=Mock(return_value={
            "state": "applications_list_top",
            "ready_until": datetime.now(timezone.utc) + timedelta(minutes=5),
        }),
        update_one=Mock(side_effect=PyMongoError("temporary outage"))
    )
    worker._app_list_ready_until_monotonic = float("inf")
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), shell=Mock(), remote_key=Mock(),
    )
    worker._ensure_jio_remote_ready = Mock()

    with pytest.raises(WorkerError) as caught:
        worker.clear_and_open_app("jiohotstar", clear_data=False, open_app=False)

    assert caught.value.code == "tv_checkpoint_unavailable"
    worker.device.remote_key.assert_not_called()


def test_startup_standby_prepares_both_surfaces_when_queue_is_idle():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False)
    worker._startup_standby_attempted = False
    worker.jobs = SimpleNamespace(find_one=Mock(return_value=None))
    worker.acquire_device_lease = Mock(return_value=3)
    worker.prepare_idle_standby = Mock()
    worker.heartbeat = Mock()

    assert worker.prepare_startup_standby_if_idle() is True
    worker.prepare_idle_standby.assert_called_once_with()
    worker.heartbeat.assert_called_once_with("ready", force=True)


def test_startup_standby_retries_after_bounded_remote_failure(monkeypatch):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        dry_run=False,
        poll_seconds=2,
        foreground_retry_seconds=15,
    )
    worker._startup_standby_attempted = False
    worker._next_startup_standby_attempt_monotonic = 0.0
    worker._myjio_mobile_entry_ready = False
    worker.jobs = SimpleNamespace(find_one=Mock(return_value=None))
    worker.acquire_device_lease = Mock(return_value=3)
    worker.prepare_idle_standby = Mock(side_effect=[
        WorkerError("remote_not_ready", "Remote is reconnecting"),
        None,
    ])
    worker.heartbeat = Mock()
    clock = iter([100.0, 100.0, 116.0])
    # Replace only the worker's module binding, not Python's shared time
    # module: Mongo background threads also call monotonic during this test.
    monkeypatch.setattr(
        "workers.jio_stb_worker.time", SimpleNamespace(monotonic=lambda: next(clock))
    )

    assert worker.prepare_startup_standby_if_idle() is False
    assert worker._startup_standby_attempted is False
    assert worker._next_startup_standby_attempt_monotonic == 115.0
    worker.heartbeat.assert_called_once_with(
        "degraded", "remote_not_ready", force=True
    )

    assert worker.prepare_startup_standby_if_idle() is True
    assert worker._startup_standby_attempted is True
    assert worker.prepare_idle_standby.call_count == 2


def test_device_checkpoint_is_fenced_after_admin_cancellation():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1")
    worker.jobs = SimpleNamespace(find_one=Mock(return_value=None))
    job = {
        "_id": "job-1",
        "device_fencing_token": 17,
    }

    assert worker.job_still_owned(job, "ready_stb") is False
    worker.jobs.find_one.assert_called_once_with(
        {
            "_id": "job-1",
            "state": "ready_stb",
            "lease_owner": "worker-1",
            "device_fencing_token": 17,
            "number_backend": {"$exists": False},
        },
        {"_id": 1},
    )


def test_cancelled_stb_job_stops_before_app_selection():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        app_down_count=lambda _target: 2,
        stb_clear_data_enabled=True,
        live_profile_ack=VERIFIED_STB_PROFILE,
        row_step_delay_ms=1,
        list_normalize_up_count=30,
    )
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), shell=Mock(), remote_key=Mock(),
    )
    worker._ensure_jio_remote_ready = Mock()
    worker._application_list_ready = Mock(return_value=True)
    worker._invalidate_application_list_ready = Mock()
    guard = Mock(side_effect=[None, WorkerError("job_no_longer_owned", "cancelled")])

    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_app(
            "jiohotstar", clear_data=True, open_app=True,
            before_sensitive_step=guard,
        )

    assert error.value.code == "job_no_longer_owned"
    assert [call.args[0] for call in worker.device.remote_key.call_args_list] == ["UP"] * 120 + ["DOWN", "DOWN"]


@pytest.mark.asyncio
async def test_pending_jio_otp_is_not_relayed_into_active_support(monkeypatch):
    from telegram.ext import ApplicationHandlerStop

    from support import handlers as support_handlers

    update = SimpleNamespace(
        effective_message=SimpleNamespace(text="123456"),
        effective_chat=SimpleNamespace(type="private"),
        effective_user=SimpleNamespace(id=123),
    )
    context = SimpleNamespace(user_data={})
    monkeypatch.setattr(
        support_handlers,
        "get_customer",
        AsyncMock(return_value={"support_session_active": True}),
    )
    relay = AsyncMock()
    monkeypatch.setattr(support_handlers, "relay_customer_message", relay)
    consume = AsyncMock(return_value=True)
    monkeypatch.setattr(jio_automation, "maybe_handle_jio_otp", consume)

    with pytest.raises(ApplicationHandlerStop):
        await support_handlers.support_text_handler(update, context)

    consume.assert_awaited_once_with(update, context)
    relay.assert_not_awaited()


@pytest.mark.parametrize("key,count,point", [
    ("UP", 30, (540, 1660)), ("DOWN", 22, (540, 2134)),
])
def test_fast_remote_rows_are_continuous_without_five_row_pauses(monkeypatch, key, count, point):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(return_value=False)
    device.tap = Mock()
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)
    device._scripted_remote_rows = Mock(return_value=True)

    device.remote_repeat(key, count, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert device.tap.call_count == 0
    device._scripted_remote_rows.assert_called_once_with(
        key, point, count, 10, expected_package=JIOHOME_PACKAGE,
    )
    assert device.require_foreground.call_count == 2  # start and end, no row pauses
    assert device.soft_keyboard_visible.call_count == 2
    sleep.assert_not_called()


def test_slow_custom_list_setting_is_split_at_action_budget_not_five_rows():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(return_value=False)
    device._scripted_remote_rows = Mock(return_value=True)

    device.remote_repeat("DOWN", 120, expected_package=JIOHOME_PACKAGE, delay_ms=1000)

    assert [item.args[2] for item in device._scripted_remote_rows.call_args_list] == [7] * 17 + [1]
    assert device.require_foreground.call_count == 19


def test_worker_uses_batched_rows_for_post_completion_normalization():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(list_normalize_up_count=30, row_step_delay_ms=150)
    worker.device = SimpleNamespace(remote_repeat=Mock(), remote_key=Mock())

    worker._move_application_list_to_top()

    worker.device.remote_repeat.assert_called_once_with(
        "UP", 120, expected_package=JIOHOME_PACKAGE, delay_ms=150,
    )
    worker.device.remote_key.assert_not_called()


def test_fast_remote_rows_stop_when_keyboard_interrupts(monkeypatch):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(side_effect=[False, True])
    device.tap = Mock()
    device._scripted_remote_rows = Mock(return_value=True)
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    with pytest.raises(WorkerError) as error:
        device.remote_repeat("UP", 12, expected_package=JIOHOME_PACKAGE, delay_ms=150)

    assert error.value.code == "remote_keyboard_obscured"
    assert device.tap.call_count == 0
    device._scripted_remote_rows.assert_called_once()


@pytest.mark.parametrize("key", ["UP", "DOWN"])
def test_fast_remote_rows_stop_before_execution_when_keyboard_is_present(key):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(return_value=True)
    device._scripted_remote_rows = Mock()
    device.tap = Mock()

    with pytest.raises(WorkerError, match="keyboard"):
        device.remote_repeat(key, 22, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    device._scripted_remote_rows.assert_not_called()
    device.tap.assert_not_called()


def test_fast_remote_up_failure_falls_back_to_idempotent_taps(monkeypatch):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(return_value=False)
    device._scripted_remote_rows = Mock(return_value=False)
    device.tap = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    device.remote_repeat("UP", 7, expected_package=JIOHOME_PACKAGE, delay_ms=150)

    assert device.tap.call_count == 7
    assert device._scripted_remote_rows.call_count == 1
    assert device.require_foreground.call_count == 4  # fallback context + five-row checks


def test_fast_remote_script_contains_only_bounded_coordinate_taps():
    script = AdbDevice._remote_rows_script((540, 1660), 3, 150)
    assert script.count("Tap(540,1660,35)") == 3
    assert script.count("UserWait(150)") == 3
    assert "start data >>" in script
    with pytest.raises(WorkerError):
        AdbDevice._remote_rows_script((540, 1660), 120, 1000)
    with pytest.raises(WorkerError):
        AdbDevice._remote_rows_script((540, 1660), 121, 10)
    assert AdbDevice._remote_rows_script((540, 1660), 120, 10).count("Tap(") == 120


@pytest.mark.parametrize("key", ["UP", "DOWN"])
@pytest.mark.parametrize("delay_ms", [10, 40])
def test_application_list_rows_allow_10ms_and_existing_40ms(monkeypatch, key, delay_ms):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(return_value=False)
    device._scripted_remote_rows = Mock(return_value=False)
    device.tap = Mock()
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    device.remote_repeat(key, 3, expected_package=JIOHOME_PACKAGE, delay_ms=delay_ms)

    assert device.tap.call_count == 3
    assert sleep.call_args_list == [call(delay_ms / 1000)] * 3
    assert device.require_foreground.call_count == 3
    assert device.soft_keyboard_visible.call_count == 3


@pytest.mark.parametrize("key", ["UP", "DOWN"])
def test_application_list_rows_reject_gap_below_10ms_before_any_tap(key):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock()
    device.tap = Mock()

    with pytest.raises(WorkerError) as error:
        device.remote_repeat(key, 3, expected_package=JIOHOME_PACKAGE, delay_ms=9)

    assert error.value.code == "invalid_remote_sequence"
    device.screen_size.assert_not_called()
    device.tap.assert_not_called()


@pytest.mark.parametrize("delay_ms", [10, 40])
def test_scripted_application_list_allows_10ms_and_existing_40ms(delay_ms):
    script = AdbDevice._remote_rows_script((540, 1660), 5, delay_ms)
    assert script.count(f"UserWait({delay_ms})") == 5
    assert script.count("Tap(540,1660,35)") == 5
    with pytest.raises(WorkerError):
        AdbDevice._remote_rows_script((540, 1660), 5, 9)


@pytest.mark.parametrize("key", ["UP", "DOWN"])
def test_10ms_rows_keep_foreground_and_keyboard_checks_before_and_after(monkeypatch, key):
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(return_value=False)
    device._scripted_remote_rows = Mock(return_value=True)
    device.tap = Mock()
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    device.remote_repeat(key, 12, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert device.require_foreground.call_count == 2
    assert device.soft_keyboard_visible.call_count == 2
    device._scripted_remote_rows.assert_called_once()
    device.tap.assert_not_called()
    sleep.assert_not_called()


def _confirmed_remote_script_output(count):
    return (
        f"Events injected: {count * 4}\n"
        ":Dropped: keys=0 pointers=0 trackballs=0 flips=0 rotations=0\n"
        "// Monkey finished"
    )


def _scripted_remote_test_device():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.screen_size = Mock(return_value=(1080, 2400))
    device.require_foreground = Mock()
    device.soft_keyboard_visible = Mock(return_value=False)
    device.tap = Mock()
    device.run = Mock(return_value="pushed")
    device._remote_script_support_ready = True
    return device


@pytest.mark.parametrize("key,count", [("UP", 30), ("DOWN", 22)])
def test_continuous_script_uses_device_side_limiter_and_only_one_launch(monkeypatch, key, count):
    device = _scripted_remote_test_device()
    device.shell = Mock(side_effect=lambda *args, **kwargs: (
        _confirmed_remote_script_output(count) if args[0] == "toybox" else ""
    ))
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    device.remote_repeat(key, count, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    launches = [item for item in device.shell.call_args_list if item.args[0] == "toybox"]
    assert len(launches) == 1
    assert launches[0].args[:7] == (
        "toybox", "timeout", "-s", "KILL", "6" if count == 30 else "5", "monkey", "-p",
    )
    assert launches[0].args[7] == JIOHOME_PACKAGE
    assert launches[0].args[-2:] == ("-v", "1")
    assert launches[0].kwargs["timeout"] == (11 if count == 30 else 10)
    device.run.assert_called_once()
    assert device.require_foreground.call_count == 3  # start, after push, end
    assert device.soft_keyboard_visible.call_count == 3
    device.tap.assert_not_called()
    sleep.assert_not_called()


@pytest.mark.parametrize("bad_output", [
    "Events injected: 1",
    _confirmed_remote_script_output(21),
    _confirmed_remote_script_output(22).replace("pointers=0", "pointers=1"),
    _confirmed_remote_script_output(22).replace("// Monkey finished", "** Monkey aborted due to error."),
    _confirmed_remote_script_output(22) + "\n// Injection Failed",
    _confirmed_remote_script_output(22) + "\nSecurityException",
    _confirmed_remote_script_output(22).replace("Events injected: 88", "Events injected: 89"),
])
def test_unconfirmed_down_never_replays_or_falls_back(monkeypatch, bad_output):
    device = _scripted_remote_test_device()
    device.shell = Mock(side_effect=lambda *args, **kwargs: bad_output if args[0] == "toybox" else "")
    sleep = Mock()
    # Isolate the worker clock. Patching Python's shared time module lets
    # unrelated database-monitor threads consume these two synthetic ticks.
    monkeypatch.setattr("workers.jio_stb_worker.time", SimpleNamespace(
        sleep=sleep, monotonic=Mock(side_effect=[100.0, 108.0]),
    ))

    with pytest.raises(WorkerError) as error:
        device.remote_repeat("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert error.value.code == "remote_rows_uncertain"
    assert len([item for item in device.shell.call_args_list if item.args[0] == "toybox"]) == 1
    device.tap.assert_not_called()
    sleep.assert_not_called()


@pytest.mark.parametrize("code", ["adb_timeout", "adb_unavailable", "adb_command_failed"])
def test_early_transport_error_holds_runner_guard_without_replaying(monkeypatch, code):
    device = _scripted_remote_test_device()

    def shell(*args, **kwargs):
        if args[0] == "toybox":
            raise WorkerError(code, "transport unavailable")
        return ""

    device.shell = Mock(side_effect=shell)
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time", SimpleNamespace(
        sleep=sleep, monotonic=Mock(side_effect=[100.0, 102.0]),
    ))

    with pytest.raises(WorkerError) as error:
        device.remote_repeat("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert error.value.code == "remote_rows_uncertain"
    sleep.assert_called_once_with(5.0)  # device bound 5s + 2s margin, two elapsed
    device.tap.assert_not_called()


def test_up_transport_timeout_also_waits_instead_of_replaying_live_runner(monkeypatch):
    device = _scripted_remote_test_device()

    def shell(*args, **kwargs):
        if args[0] == "toybox":
            raise WorkerError("adb_timeout", "timed out")
        return ""

    device.shell = Mock(side_effect=shell)
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time", SimpleNamespace(
        sleep=sleep, monotonic=Mock(side_effect=[100.0, 101.0]),
    ))

    with pytest.raises(WorkerError) as error:
        device.remote_repeat("UP", 30, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert error.value.code == "remote_rows_uncertain"
    sleep.assert_called_once_with(7.0)
    device.tap.assert_not_called()


def test_positively_ended_partial_up_run_can_fall_back_to_hard_top(monkeypatch):
    device = _scripted_remote_test_device()
    device.shell = Mock(side_effect=lambda *args, **kwargs: (
        _confirmed_remote_script_output(2) if args[0] == "toybox" else ""
    ))
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    device.remote_repeat("UP", 30, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert device.tap.call_count == 30
    assert len([item for item in device.shell.call_args_list if item.args[0] == "toybox"]) == 1
    assert sleep.call_args_list == [call(0.01)] * 30


def test_pre_execution_push_failure_falls_back_safely(monkeypatch):
    device = _scripted_remote_test_device()
    device.run = Mock(side_effect=WorkerError("adb_command_failed", "push failed"))
    device.shell = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    device.remote_repeat("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert device.tap.call_count == 22
    device.shell.assert_not_called()  # no Monkey execution occurred


def test_device_without_timeout_support_never_launches_script_and_caches_fallback(monkeypatch):
    device = _scripted_remote_test_device()
    del device._remote_script_support_ready
    device.shell = Mock(side_effect=["/system/bin/monkey", "unsupported timeout"])
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", Mock())

    device.remote_repeat("DOWN", 3, expected_package=JIOHOME_PACKAGE, delay_ms=10)
    device.remote_repeat("DOWN", 3, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert device.tap.call_count == 6
    assert device.shell.call_args_list == [
        call("command", "-v", "monkey", timeout=5),
        call("toybox", "timeout", "--help", timeout=5),
    ]
    device.run.assert_not_called()


@pytest.mark.parametrize("code", ["remote_not_ready", "unexpected_phone_screen", "adb_timeout"])
def test_context_failure_after_push_never_falls_back_to_unverified_taps(code):
    device = _scripted_remote_test_device()
    device.require_foreground = Mock(side_effect=[None, WorkerError(code, "focus changed")])
    device.shell = Mock(return_value="")

    with pytest.raises(WorkerError) as error:
        device.remote_repeat("DOWN", 22, expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert error.value.code == code
    assert device.shell.call_args_list == [call("rm", "-f", device.run.call_args.args[2], timeout=5)]
    device.tap.assert_not_called()


def test_uncertain_down_invalidates_checkpoint_and_never_selects_app():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(
        stb_clear_data_enabled=False, live_profile_ack="", settings_sequence=("HOME", "OK"),
        list_normalize_up_count=30, row_step_delay_ms=10,
        app_down_count=lambda target: 22,
    )
    worker.device = SimpleNamespace(
        require_unlocked=Mock(), shell=Mock(), remote_key=Mock(),
        remote_repeat=Mock(side_effect=WorkerError("remote_rows_uncertain", "unconfirmed DOWN")),
    )
    worker._ensure_jio_remote_ready = Mock()
    worker._application_list_ready = Mock(return_value=True)
    worker._invalidate_application_list_ready = Mock()

    with pytest.raises(WorkerError) as error:
        worker.clear_and_open_app("sonyliv", clear_data=False, open_app=True)

    assert error.value.code == "remote_rows_uncertain"
    assert worker._invalidate_application_list_ready.call_count == 2
    worker.device.remote_key.assert_not_called()  # no OK/Open/Clear Data


def test_uncertain_row_execution_is_manual_review_not_automatic_retry():
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(worker_id="worker-1")
    worker.jobs = SimpleNamespace(update_one=Mock())
    worker.heartbeat = Mock()
    worker.fail_job(
        {"_id": "JIO-UNCERTAIN", "state": "ready_stb", "attempts": {"stb": 0}},
        "stb", WorkerError("remote_rows_uncertain", "unconfirmed DOWN"),
    )

    fields = worker.jobs.update_one.call_args.args[1]["$set"]
    assert fields["state"] == "manual_review"
    assert fields["failure_code"] == "remote_rows_uncertain"
    assert "next_attempt_at" not in fields


@pytest.mark.parametrize("repeat_available", [True, False])
def test_application_list_row_default_and_compatibility_fallback_are_10ms(repeat_available):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace()
    worker.device = SimpleNamespace(remote_key=Mock())
    if repeat_available:
        worker.device.remote_repeat = Mock()

    worker._remote_rows("UP", 3)

    if repeat_available:
        worker.device.remote_repeat.assert_called_once_with(
            "UP", 3, expected_package=JIOHOME_PACKAGE, delay_ms=10,
        )
        worker.device.remote_key.assert_not_called()
    else:
        assert worker.device.remote_key.call_args_list == [
            call("UP", expected_package=JIOHOME_PACKAGE, delay_ms=10),
        ] * 3


def test_10ms_list_setting_does_not_shorten_cold_keys_or_explicit_app_waits(monkeypatch):
    device = AdbDevice(SimpleNamespace(step_delay_ms=800, row_step_delay_ms=10))
    device.tap_reference = Mock()
    sleep = Mock()
    monkeypatch.setattr("workers.jio_stb_worker.time.sleep", sleep)

    device.remote_key("HOME", expected_package=JIOHOME_PACKAGE)
    device.remote_key("WAIT:12", expected_package=JIOHOME_PACKAGE, delay_ms=10)
    device.remote_key("WAIT:60", expected_package=JIOHOME_PACKAGE, delay_ms=10)

    assert sleep.call_args_list == [call(0.8), call(12.0), call(60.0)]
    device.tap_reference.assert_called_once()


def test_10ms_row_gap_and_faster_tv_keys_do_not_change_cold_myjio_pacing(monkeypatch):
    monkeypatch.delenv("JIO_STB_STEP_DELAY_MS", raising=False)
    monkeypatch.delenv("JIO_STB_ROW_STEP_DELAY_MS", raising=False)
    monkeypatch.delenv("JIO_STB_TV_KEY_DELAY_MS", raising=False)
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("MONGO_URI", "mongodb://test.invalid")
    monkeypatch.setenv("JIO_PHONE_SERIAL", "TEST-SERIAL")
    monkeypatch.setenv("MONGO_DB_NAME", "test_jio")
    config = WorkerConfig.from_env()
    assert config.row_step_delay_ms == 10
    assert config.step_delay_ms == 800
    assert config.tv_key_delay_ms == 62


def test_fast_otp_cells_keep_order_and_verify_foreground_in_chunks():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.require_foreground = Mock()
    actions = []
    device.tap = Mock(side_effect=lambda *args: actions.append(("tap", *args)))
    device.shell = Mock(side_effect=lambda *args, **kwargs: actions.append(args))
    centers = [(100 + i, 200) for i in range(6)]

    device.type_otp_cells("123456", centers, expected_package=MYJIO_PACKAGE)

    assert device.require_foreground.call_count == 4
    assert len(actions) == 2
    for offset, action in zip((0, 3), actions):
        assert action[:7] == ("toybox", "timeout", "-s", "KILL", "8", "sh", "-c")
        assert action[7] == "'" + " && ".join(
            command
            for digit, (x, y) in zip("123456"[offset:offset + 3], centers[offset:offset + 3])
            for command in (f"input tap {x} {y}", f"input text {digit}")
        ) + "'"


def test_fast_otp_cells_reject_malformed_code_without_phone_actions():
    device = AdbDevice(SimpleNamespace(adb_path="adb", phone_serial="TEST-SERIAL"))
    device.shell = Mock()
    with pytest.raises(WorkerError):
        device.type_otp_cells("12345", [(1, 2)] * 6, expected_package=MYJIO_PACKAGE)
    device.shell.assert_not_called()
