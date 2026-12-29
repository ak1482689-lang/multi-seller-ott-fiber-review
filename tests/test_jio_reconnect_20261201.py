"""Jio reconnect regressions; synthetic commands only, never live hardware."""
from types import SimpleNamespace as NS
import socket
import subprocess
from unittest.mock import Mock

import pytest
from workers import jio_stb_worker as module
from workers.jio_stb_worker import AdbDevice,JioWorker,WorkerError,MYJIO_PACKAGE,JIOHOME_PACKAGE


@pytest.fixture(autouse=True)
def deny_real_IO(monkeypatch):
    def deny(*args,**kwargs):raise AssertionError('live_IO_forbidden_in_Jio_reconnect_tests')
    monkeypatch.setattr(socket.socket,'connect',deny)
    monkeypatch.setattr(socket,'create_connection',deny)
    monkeypatch.setattr(subprocess,'run',deny)


def device():return AdbDevice(NS(adb_path='synthetic-adb',phone_serial='SYNTHETIC-PHONE'))


def preflight_phone(*,bluetooth='1',enable_error=True):
    worker=object.__new__(JioWorker);worker._require_legacy_tv_lane_clear=Mock();worker.device=device()
    worker.device.run=Mock(return_value='device');worker.device.require_unlocked=Mock()
    def shell(*args,**kwargs):
        if args==('pm','list','packages'):return 'package:'+MYJIO_PACKAGE+'\npackage:'+JIOHOME_PACKAGE
        if args==('settings','get','global','bluetooth_on'):return bluetooth
        if args==('svc','bluetooth','enable'):
            if enable_error:raise WorkerError('adb_command_failed','synthetic exit137')
            return ''
        raise AssertionError('unexpected_phone_command')
    worker.device.shell=Mock(side_effect=shell)
    return worker


def loop_worker(monkeypatch):
    worker=object.__new__(JioWorker)
    worker.config=NS(worker_id='synthetic-worker',dry_run=False,stb_clear_data_enabled=False,
                     poll_seconds=2,foreground_retry_seconds=15)
    worker._require_focus_drain_clear=Mock();worker._tv_lane_pending=Mock(return_value=False)
    worker.owner_login_tick=Mock(return_value=False);worker.refresh_number_backend=Mock(return_value=False)
    worker._require_legacy_tv_lane_clear=Mock();worker._report_recovery_health=Mock()
    worker._invalidate_application_list_ready=Mock();worker.preflight=Mock();worker.device=device()
    worker.device.run=Mock(return_value='device');worker.device.require_unlocked=Mock()
    worker.device.shell=Mock(return_value='1');worker.device.recover_transport=Mock()
    clock=NS(monotonic=Mock(return_value=100.0),sleep=Mock())
    monkeypatch.setattr(module,'time',clock)
    return worker,clock


def test_connected_already_enabled_Bluetooth_never_calls_broken_enable_command():
    worker=preflight_phone()
    worker._check_phone_preflight()
    assert all(c.args!=('svc','bluetooth','enable') for c in worker.device.shell.call_args_list)


def test_Bluetooth_failure_is_not_reported_as_USB_disconnection(monkeypatch):
    worker=preflight_phone(bluetooth='0')
    monkeypatch.setattr(module,'time',NS(monotonic=Mock(return_value=100.0),sleep=Mock()))
    with pytest.raises(WorkerError) as caught:worker._check_phone_preflight()
    assert caught.value.code=='bluetooth_enable_failed'


@pytest.mark.parametrize('code',['phone_not_ready','adb_timeout','adb_command_failed','bluetooth_disabled','phone_locked'])
def test_loss_after_healthy_start_reenters_preflight_before_next_claim(monkeypatch,code):
    worker,clock=loop_worker(monkeypatch)
    worker.run_once=Mock(side_effect=[WorkerError(code,'synthetic'),KeyboardInterrupt])
    with pytest.raises(KeyboardInterrupt):worker.run_forever()
    assert worker.preflight.call_count==1
    assert worker.device.recover_transport.call_count==2  # Idle read, then one recovery.


def test_idle_unplugged_phone_cannot_publish_ready_or_claim_a_job(monkeypatch):
    worker,clock=loop_worker(monkeypatch)
    worker.device.run=Mock(side_effect=WorkerError('adb_command_failed','synthetic missing transport'))
    worker.device.recover_transport=Mock(side_effect=WorkerError('phone_not_ready','synthetic'))
    worker.run_once=Mock(return_value=False);clock.sleep.side_effect=KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):worker.run_forever()
    assert worker.run_once.call_count==0


def test_no_forced_USB_reconnect_for_known_authorized_device():
    value=device();value.run=Mock(return_value='device');value.require_unlocked=Mock()
    value.recover_transport()
    value.run.assert_called_once_with('get-state',timeout=10)


def test_failed_enable_ACK_with_actual_ON_readback_is_ready():
    value=device();values=iter(['0','1'])
    def shell(*args,**kwargs):
        if args==('settings','get','global','bluetooth_on'):return next(values)
        raise WorkerError('adb_command_failed','synthetic OEM command killed')
    value.shell=Mock(side_effect=shell)
    value.ensure_bluetooth_enabled()
    assert value._bluetooth_enable_after==0


def test_successful_command_needs_actual_ON_not_only_zero_exit(monkeypatch):
    value=device();states=iter(['0','0','0','1'])
    value.shell=Mock(side_effect=lambda *a,**k:next(states) if a[0]=='settings' else '')
    clock=NS(monotonic=Mock(return_value=100),sleep=Mock());monkeypatch.setattr(module,'time',clock)
    value.ensure_bluetooth_enabled()
    assert clock.sleep.call_count==2


def test_failed_enable_has_backoff_but_manual_ON_is_seen_immediately(monkeypatch):
    value=device();enabled=False;enable_calls=[]
    def shell(*args,**kwargs):
        if args[0]=='settings':return '1' if enabled else '0'
        enable_calls.append(args);raise WorkerError('adb_command_failed','synthetic')
    value.shell=Mock(side_effect=shell)
    monkeypatch.setattr(module,'time',NS(monotonic=Mock(return_value=100),sleep=Mock()))
    for _ in range(3):
        with pytest.raises(WorkerError,match='Bluetooth'):value.ensure_bluetooth_enabled()
    assert len(enable_calls)==1
    enabled=True;value.ensure_bluetooth_enabled()
    assert len(enable_calls)==1


@pytest.mark.parametrize('state',['','null','unknown','true'])
def test_unknown_state_never_enabled_or_claimed_as_ready(state):
    value=device();value.shell=Mock(return_value=state)
    with pytest.raises(WorkerError) as caught:value.ensure_bluetooth_enabled()
    assert caught.value.code=='bluetooth_state_unavailable' and value.shell.call_count==1


def test_idle_transport_probe_is_read_only_throttled_no_duplicate_start(monkeypatch):
    worker,clock=loop_worker(monkeypatch)
    worker.run_once=Mock(side_effect=[False,False,KeyboardInterrupt])
    with pytest.raises(KeyboardInterrupt):worker.run_forever()
    assert worker.device.recover_transport.call_count==1
    worker.device.shell.assert_called_once_with('settings','get','global','bluetooth_on',timeout=10)
    worker.preflight.assert_not_called()


def test_Web_mode_does_not_require_or_probe_ADB_phone(monkeypatch):
    worker,clock=loop_worker(monkeypatch);worker._web_enabled=Mock(return_value=True)
    worker.run_once=Mock(side_effect=KeyboardInterrupt)
    with pytest.raises(KeyboardInterrupt):worker.run_forever()
    worker.device.recover_transport.assert_not_called();worker.device.shell.assert_not_called()


def test_non_connection_order_error_does_not_cold_reset_device_or_replay_order(monkeypatch):
    worker,clock=loop_worker(monkeypatch)
    worker.run_once=Mock(side_effect=[WorkerError('app_action_unverified','synthetic'),KeyboardInterrupt])
    with pytest.raises(KeyboardInterrupt):worker.run_forever()
    worker.preflight.assert_not_called()
    assert worker.device.recover_transport.call_count==1  # Read-only initial health check only.


def test_initial_offline_start_recovers_in_same_process_before_claim(monkeypatch):
    worker,clock=loop_worker(monkeypatch)
    worker.run_once=Mock(side_effect=KeyboardInterrupt)
    with pytest.raises(KeyboardInterrupt):worker.run_forever(initial_preflight_error=WorkerError('phone_not_ready','synthetic'))
    worker.preflight.assert_called_once();worker.device.recover_transport.assert_called_once()
    worker.run_once.assert_called_once()


def test_boot_unplugged_then_connected_retries_without_process_or_job_duplication(monkeypatch):
    worker,clock=loop_worker(monkeypatch)
    worker.device.recover_transport=Mock(side_effect=[WorkerError('phone_not_ready','synthetic'),None])
    worker.run_once=Mock(side_effect=KeyboardInterrupt)
    with pytest.raises(KeyboardInterrupt):worker.run_forever(initial_preflight_error=WorkerError('phone_not_ready','synthetic'))
    assert worker.device.recover_transport.call_count==2
    worker.preflight.assert_called_once();worker.run_once.assert_called_once()


def test_phone_lock_during_idle_never_claims_order(monkeypatch):
    worker,clock=loop_worker(monkeypatch)
    worker.device.recover_transport=Mock(side_effect=WorkerError('phone_locked','synthetic'))
    worker.run_once=Mock();clock.sleep.side_effect=KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):worker.run_forever()
    worker.run_once.assert_not_called()
    worker._report_recovery_health.assert_called_once_with('degraded','phone_locked')


def test_enable_command_zero_exit_but_never_ON_cannot_pass(monkeypatch):
    value=device();value.shell=Mock(side_effect=lambda *a,**k:'0' if a[0]=='settings' else '')
    monkeypatch.setattr(module,'time',NS(monotonic=Mock(return_value=100),sleep=Mock()))
    with pytest.raises(WorkerError) as caught:value.ensure_bluetooth_enabled()
    assert caught.value.code=='bluetooth_enable_failed'
    assert sum(c.args==('svc','bluetooth','enable') for c in value.shell.call_args_list)==1


def test_preflight_connected_phone_still_checks_both_required_apps_before_Bluetooth():
    worker=preflight_phone();worker.device.shell=Mock(return_value='package:'+MYJIO_PACKAGE)
    with pytest.raises(WorkerError) as caught:worker._check_phone_preflight()
    assert caught.value.code=='package_missing'
    worker.device.shell.assert_called_once_with('pm','list','packages')
