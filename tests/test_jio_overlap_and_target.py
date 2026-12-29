"""Overlapping customer input and parked TV focus; synthetic storage/remote only."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import mongomock
import pytest

from handlers import catalog, jio_automation
from tests.test_jio_checkpoint_speed import APP_ROWS, worker_at_list
from tests.test_jio_otp_queue_races import Jobs, job, message_context
from workers import jio_experimental_speed as speed
from workers.jio_stb_worker import JioWorker


@pytest.mark.asyncio
@pytest.mark.parametrize('digits', ['123456', '12345', '1234567'])
async def test_second_paid_number_prompt_does_not_steal_active_first_order_otp(monkeypatch, digits):
    jobs = Jobs(job(), job(_id='second-queued', order_id='ORD-SECOND', state='ready_request_otp',
                           created_at=datetime.now(timezone.utc), otp_request_confirmed=None))
    monkeypatch.setattr(jio_automation, 'jio_automation_jobs_col', lambda: jobs)
    monkeypatch.setattr(jio_automation, 'encrypt_secret', lambda value: 'synthetic-code')
    from handlers import jio_paid_details
    number_input = AsyncMock()
    monkeypatch.setattr(jio_paid_details, 'maybe_handle_paid_mobile', number_input)
    update, context = message_context('jio_paid_mobile:ORD-SECOND')
    update.message.text = digits

    await catalog.text_router.__wrapped__(update, context)

    first = jobs.collection.find_one({'_id': 'active-old'})
    assert first['state'] == ('ready_verify_otp' if len(digits) == 6 else 'awaiting_customer_otp')
    assert jobs.collection.find_one({'_id': 'second-queued'})['state'] == 'ready_request_otp'
    assert context.user_data['awaiting'] == 'jio_paid_mobile:ORD-SECOND'
    number_input.assert_not_awaited()
    if len(digits) != 6:
        assert '6-digit' in update.message.reply_text.await_args.args[0]


@pytest.mark.asyncio
async def test_ten_digit_second_order_mobile_keeps_its_explicit_number_route(monkeypatch):
    from handlers import jio_paid_details
    number_input = AsyncMock()
    monkeypatch.setattr(jio_paid_details, 'maybe_handle_paid_mobile', number_input)
    otp_input = AsyncMock()
    monkeypatch.setattr(jio_automation, 'maybe_handle_jio_otp', otp_input)
    update, context = message_context('jio_paid_mobile:ORD-SECOND')
    update.message.text = '9000100011'
    await catalog.text_router.__wrapped__(update, context)
    number_input.assert_awaited_once_with(update, context, order_id='ORD-SECOND')
    otp_input.assert_not_awaited()


@pytest.mark.parametrize('new_user', [123, 456])
@pytest.mark.parametrize('source', ['main', 'reseller_gateway'])
def test_new_order_stays_queued_while_first_confirmed_otp_window_is_live(new_user, source):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id='synthetic', device_id='synthetic', lease_seconds=300)
    worker.acquire_device_lease = Mock(return_value=3)
    raw = mongomock.MongoClient(tz_aware=True).db.jobs
    now = datetime.now(timezone.utc)
    raw.insert_many([job(customer_action_deadline_at=now + timedelta(minutes=10)),
                     job(_id='new-order', state='ready_request_otp', created_at=now,
                         user_id=new_user, job_source=source, otp_request_confirmed=None)])
    worker.jobs = raw
    assert worker.claim_job() is None
    assert raw.find_one({'_id': 'active-old'})['state'] == 'awaiting_customer_otp'
    assert raw.find_one({'_id': 'new-order'})['state'] == 'ready_request_otp'


@pytest.mark.asyncio
@pytest.mark.parametrize('private_scope', [
    {'user_id': 456}, {'job_source': 'reseller_gateway'},
    {'storefront_bot_id': 321, 'storefront_quote_id': 'a' * 32},
])
async def test_second_number_prompt_never_submits_another_customer_or_bot_otp(monkeypatch, private_scope):
    jobs = Jobs(job(**private_scope))
    monkeypatch.setattr(jio_automation, 'jio_automation_jobs_col', lambda: jobs)
    from handlers import jio_paid_details
    number_input = AsyncMock()
    monkeypatch.setattr(jio_paid_details, 'maybe_handle_paid_mobile', number_input)
    update, context = message_context('jio_paid_mobile:ORD-SECOND')
    await catalog.text_router.__wrapped__(update, context)
    number_input.assert_awaited_once_with(update, context, order_id='ORD-SECOND')
    assert not jobs.writes
    assert context.user_data['awaiting'] == 'jio_paid_mobile:ORD-SECOND'


@pytest.mark.parametrize('target', APP_ROWS)
def test_reused_checkpoint_normalizes_actual_focus_before_selecting_app(monkeypatch, target):
    worker = worker_at_list()
    focus, selected = [5], []  # Marker says top, real list still points five rows lower.

    def rows(key, count, **kwargs):
        focus[0] = max(0, focus[0] - count) if key == 'UP' else focus[0] + count

    worker.device.remote_repeat.side_effect = rows
    worker.device.remote_key.side_effect = lambda key, **kwargs: selected.append(focus[0]) if key == 'OK' else None
    monkeypatch.setattr('workers.jio_stb_worker.time', SimpleNamespace(sleep=Mock(), monotonic=lambda: 100))
    worker.clear_and_open_app(target, clear_data=False, open_app=False)
    assert selected == [APP_ROWS[target]]
    assert worker.device.remote_repeat.call_args_list[0].args == ('UP', 120)
    assert not any(call.args[0] == 'HOME' for call in worker.device.remote_key.call_args_list)


@pytest.mark.parametrize('clear_before', [False, True])
@pytest.mark.parametrize('open_app', [False, True])
def test_app_info_gets_exact_two_second_wait_before_any_next_control(clear_before, open_app):
    steps = speed.tv_prelaunch_steps(clear_before, open_app)
    assert steps[0] == ('OK', 2000)
    waits = speed.baseline_tv_prelaunch_waits(clear_before, open_app, 62)
    assert waits[0] == 2.0
    if clear_before:
        assert waits[1] == .75


def test_recognized_sony_product_cannot_inherit_copied_zee5_target():
    service = {'name': 'Sony LIV'}
    plan = {'name': 'Sony LIV (Automatic)', 'jio_automation': {'enabled': True, 'target_app': 'zee5'}}
    assert jio_automation.target_app_for_plan(plan, service) is None
    assert plan['jio_automation']['target_app'] == 'zee5'  # Read-only inference, no hidden DB edit.


def test_claim_evidence_correlates_order_stage_without_customer_secrets(caplog):
    worker = object.__new__(JioWorker)
    worker.config = SimpleNamespace(dry_run=False, worker_id='synthetic', device_id='synthetic', lease_seconds=300)
    worker.acquire_device_lease = Mock(return_value=4)
    raw = mongomock.MongoClient(tz_aware=True).db.jobs
    raw.insert_one(job(_id='JIO-ORD-SYNTHETIC', state='ready_request_otp', target_app='sonyliv',
                       mobile_ciphertext='never-log-mobile', otp_ciphertext='never-log-code'))
    worker.jobs = raw
    with caplog.at_level('INFO', logger='jio_stb_worker'):
        assert worker.claim_job()['_id'] == 'JIO-ORD-SYNTHETIC'
    assert 'JIO-ORD-SYNTHETIC' in caplog.text and 'ready_request_otp' in caplog.text
    assert 'sonyliv' in caplog.text
    assert 'never-log-mobile' not in caplog.text and 'never-log-code' not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize('stage', ['rejected', 'correction_saved', 'deadline_ended', 'terminal', 'unconfirmed'])
async def test_overlapping_prompt_survives_correction_timeout_and_terminal_routes(monkeypatch, stage):
    now = datetime.now(timezone.utc)
    fields = dict(state='ready_verify_otp', otp_ciphertext='old-rejected-code',
                  otp_input_clear_pending=True, otp_rejection_event_key='3:1', otp_rejection_generation=3,
                  invalid_otp_entries_total=0, invalid_otp_entries=0, otp_hold_count=0,
                  lease_owner='synthetic', lease_until=now + timedelta(minutes=2))
    if stage == 'correction_saved':
        fields['otp_correction_ciphertext'] = 'already-saved-correction'
    elif stage == 'deadline_ended':
        fields.update(state='awaiting_customer_otp', customer_action_deadline_at=now - timedelta(seconds=1),
                      otp_expires_at=now - timedelta(seconds=1))
    elif stage == 'terminal':
        fields['state'] = 'completed'
    elif stage == 'unconfirmed':
        fields.update(state='awaiting_customer_otp', otp_request_confirmed=False)
    jobs = Jobs(job(**fields))

    async def find_one_and_update(selector, patch, **kwargs):
        return jobs.collection.find_one_and_update(selector, patch, **kwargs)

    jobs.find_one_and_update = find_one_and_update
    monkeypatch.setattr(jio_automation, 'jio_automation_jobs_col', lambda: jobs)
    monkeypatch.setattr(jio_automation, 'encrypt_secret', lambda value: 'synthetic-corrected-code')
    from handlers import jio_paid_details
    number_input = AsyncMock()
    monkeypatch.setattr(jio_paid_details, 'maybe_handle_paid_mobile', number_input)
    update, context = message_context('jio_paid_mobile:ORD-SECOND')
    await catalog.text_router.__wrapped__(update, context)
    saved = jobs.collection.find_one({'_id': 'active-old'})
    assert context.user_data['awaiting'] == 'jio_paid_mobile:ORD-SECOND'
    assert saved['state'] == ('manual_review' if stage == 'deadline_ended' else fields['state'])
    if stage == 'rejected':
        assert saved['otp_ciphertext'] == 'old-rejected-code'
        assert saved['otp_correction_ciphertext'] == 'synthetic-corrected-code'
    elif stage == 'correction_saved':
        assert saved['otp_correction_ciphertext'] == 'already-saved-correction'
    if stage == 'terminal':
        number_input.assert_awaited_once_with(update, context, order_id='ORD-SECOND')
    else:
        number_input.assert_not_awaited()
