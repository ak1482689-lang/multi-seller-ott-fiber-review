from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
from handlers import catalog


def _history(monkeypatch, orders):
    monkeypatch.setattr(catalog, "get_settings", AsyncMock(return_value={
        "jio_renewal_mobile_lock_enabled": True,
    }))
    cursor = SimpleNamespace(
        sort=Mock(), limit=Mock(), to_list=AsyncMock(return_value=orders),
    )
    cursor.sort.return_value = cursor
    cursor.limit.return_value = cursor
    collection = SimpleNamespace(
        find=Mock(return_value=cursor),
        find_one=AsyncMock(return_value=orders[-1] if orders else None),
    )
    monkeypatch.setattr(catalog, "orders_col", lambda: collection)
    return collection


def _service_plan():
    service = {"_id": "hotstar-super", "parent_service_id": "hotstar"}
    plan = {"jio_automation": {"target_app": "jiohotstar"}}
    return service, plan


@pytest.mark.asyncio
async def test_renewal_number_lock_is_off_by_default(monkeypatch):
    collection = _history(monkeypatch, [{
        "service_id": "hotstar-super", "buyer_info": "9000100022",
        "jio_target_app": "jiohotstar",
    }])
    monkeypatch.setattr(catalog, "get_settings", AsyncMock(return_value={}))
    service, plan = _service_plan()

    assert await catalog._check_jio_renewal_mobile(
        7, service, plan, "9000100023", origin_order_id="ORD-old"
    )
    collection.find_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_first_jio_purchase_has_no_number_lock(monkeypatch):
    collection = _history(monkeypatch, [])
    service, plan = _service_plan()

    assert await catalog._check_jio_renewal_mobile(7, service, plan, "9000100022")
    assert collection.find.call_args.args[0]["user_id"] == 7


@pytest.mark.asyncio
async def test_jio_renewal_accepts_only_original_number(monkeypatch):
    _history(monkeypatch, [{
        "service_id": "hotstar-super", "buyer_info": "9000100022",
        "jio_target_app": "jiohotstar",
    }])
    service, plan = _service_plan()

    assert await catalog._check_jio_renewal_mobile(7, service, plan, "+91 98765 43210")
    assert not await catalog._check_jio_renewal_mobile(7, service, plan, "9000100023")


@pytest.mark.asyncio
async def test_legacy_jio_renewal_without_verifiable_mobile_fails_closed(monkeypatch):
    _history(monkeypatch, [{
        "service_id": "hotstar-super", "buyer_info": "not provided",
    }])
    service, plan = _service_plan()

    assert not await catalog._check_jio_renewal_mobile(7, service, plan, "9000100022")


@pytest.mark.asyncio
async def test_other_jio_app_does_not_lock_first_hotstar_order(monkeypatch):
    _history(monkeypatch, [{
        "service_id": "sony", "buyer_info": "9000100022",
        "jio_target_app": "sonyliv",
    }])
    service, plan = _service_plan()

    assert await catalog._check_jio_renewal_mobile(7, service, plan, "9000100023")


@pytest.mark.asyncio
async def test_reminder_renewal_checks_its_original_order_not_latest(monkeypatch):
    collection = _history(monkeypatch, [
        {"service_id": "hotstar-super", "jio_target_app": "jiohotstar",
         "buyer_info": "9000100023"},
        {"service_id": "hotstar-super", "jio_target_app": "jiohotstar",
         "buyer_info": "9000100022"},
    ])
    service, plan = _service_plan()

    assert await catalog._check_jio_renewal_mobile(
        7, service, plan, "9000100022", origin_order_id="ORD-original"
    )
    assert not await catalog._check_jio_renewal_mobile(
        7, service, plan, "9000100023", origin_order_id="ORD-original"
    )
    assert collection.find_one.await_args.args[0]["_id"] == "ORD-original"


@pytest.mark.asyncio
async def test_owner_approved_override_replaces_original_lock(monkeypatch):
    _history(monkeypatch, [{
        "service_id": "hotstar-super", "jio_target_app": "jiohotstar",
        "buyer_info": "9000100022", "renewal_mobile_override_fingerprint": "approved",
    }])
    monkeypatch.setattr(catalog, "_jio_renewal_mobile_fingerprint",
                        lambda mobile: "approved" if mobile == "9000100023" else "other")
    service, plan = _service_plan()

    assert await catalog._check_jio_renewal_mobile(7, service, plan, "9000100023")
    assert not await catalog._check_jio_renewal_mobile(7, service, plan, "9000100022")


@pytest.mark.asyncio
async def test_jio_checkout_defers_mobile_until_payment_even_if_plan_prompt_disabled(monkeypatch):
    monkeypatch.setattr(catalog, "plan_jio_automation_configured", lambda *_: True)
    query = SimpleNamespace(
        message=SimpleNamespace(reply_text=AsyncMock()),
        edit_message_text=AsyncMock(),
    )
    context = SimpleNamespace(user_data={})
    service, plan = _service_plan()
    plan["required_info_mode"] = "disabled"

    assert await catalog._require_checkout_info(query, context, service, plan, {})
    assert not context.user_data.get("awaiting")
    query.edit_message_text.assert_not_awaited()


@pytest.mark.asyncio
async def test_number_mismatch_shows_contact_owner_button(monkeypatch):
    monkeypatch.setattr(config, "SUPER_ADMIN_IDS", [9])
    message = SimpleNamespace(reply_text=AsyncMock())

    await catalog._show_jio_renewal_lock(message)

    button = message.reply_text.await_args.kwargs["reply_markup"].inline_keyboard[0][0]
    assert button.url == "tg://user?id=9"


@pytest.mark.asyncio
async def test_reminder_button_binds_checkout_to_original_order(monkeypatch):
    original = {
        "_id": "ORD-1", "user_id": 7, "service_id": "hotstar-super",
        "plan_id": "p1", "status": "completed", "fulfillment_mode": "jio_stb",
    }
    collection = SimpleNamespace(find_one=AsyncMock(return_value=original))
    monkeypatch.setattr(catalog, "orders_col", lambda: collection)
    monkeypatch.setattr(catalog, "find_service_by_id", AsyncMock(return_value={"_id": "hotstar-super"}))
    monkeypatch.setattr(catalog, "find_available_plan", lambda *_: {"plan_id": "p1"})
    monkeypatch.setattr(catalog, "plan_jio_automation_configured", lambda *_: True)
    query = SimpleNamespace(
        data="renew_jio:ORD-1", from_user=SimpleNamespace(id=7),
        answer=AsyncMock(), message=SimpleNamespace(reply_text=AsyncMock()),
    )
    context = SimpleNamespace(user_data={"order_flow": {"plan_id": "old"}})

    async def render(*_args, **_kwargs):
        context.user_data["order_flow"] = {"plan_id": "p1"}

    monkeypatch.setattr(catalog, "_render_plan_detail", render)

    await catalog.jio_renewal_callback(SimpleNamespace(callback_query=query), context)

    assert context.user_data["order_flow"]["renewal_origin_order_id"] == "ORD-1"
    assert collection.find_one.await_args.args[0]["user_id"] == 7
