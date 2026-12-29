"""Wake and dismiss only an explicitly unsecured Android swipe lock.

No credentials, lock-policy changes, app launches, TV input or worker startup.
The caller supplies the exact device transport and existing-worker admission.
An uncertain input acknowledgement is held in a durable caller-owned journal.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
import re


class WakeHeld(Exception):
    pass


def validated_worker_target(data):
    required={'script_relative','worker_source_sha256','task_arguments_sha256'}
    if (type(data) is not dict or set(data)!=required
            or data['script_relative']!='workers/jio_app_focus_launcher.py'
            or any(type(data[k]) is not str or not re.fullmatch(r'[0-9a-f]{64}',data[k])
                   for k in ('worker_source_sha256','task_arguments_sha256'))):
        raise WakeHeld('wake_target_binding_invalid')
    return data


def read_journal(path):
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        if (not isinstance(data, dict) or type(data.get('input_pending_or_held')) is not bool
                or not isinstance(data.get('state'), str)):
            raise ValueError
        return data
    except Exception:
        # An unreadable journal might contain an unacknowledged input. Never
        # erase/replace it or interpret it as a clean first run.
        raise WakeHeld('prior_journal_unreadable_manual_review_required') from None


def write_journal(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8') as output:
        json.dump(data, output, indent=2)
        output.flush()
        os.fsync(output.fileno())
    temporary.replace(path)


@dataclass(frozen=True)
class LockState:
    showing: bool
    secure: bool
    occluded: bool


def recovery_admitted(status, lease, now, worker_id):
    def utc(value):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)

    if 'focus_drain_state' in lease:
        return False
    until = lease.get('lease_until')
    if isinstance(until, datetime) and utc(until) > now and lease.get('owner') != worker_id:
        return False
    seen = status.get('last_seen_at')
    return (status.get('state') == 'degraded' and status.get('last_error_code') == 'phone_locked'
            and status.get('dry_run') is False and isinstance(seen, datetime)
            and 0 <= (now - utc(seen)).total_seconds() <= 90)


def lock_state(policy):
    def flags(*names):
        values = []
        for name in names:
            values += re.findall(r'(?m)^\s*' + name + r'=(true|false)\b', policy)
        return values

    showing = flags('showing', 'mIsShowing')
    secure = flags('secure', 'mIsSecure')
    occluded = flags('occluded', 'mOccluded')
    if not showing or not secure or not occluded:
        raise WakeHeld('lock_state_unknown')
    # Any secure/occluded signal refuses input. Unknown is never unsecured.
    return LockState('true' in showing, 'true' in secure, 'true' in occluded)


def portrait_size(output):
    match = re.search(r'Override size:\s*(\d+)x(\d+)', output)
    match = match or re.search(r'Physical size:\s*(\d+)x(\d+)', output)
    if not match:
        raise WakeHeld('screen_size_unknown')
    width, height = map(int, match.groups())
    if not 200 <= width < height <= 10000:
        raise WakeHeld('portrait_screen_required')
    return width, height


def wake_swipe_once(*, shell, admitted, save, sleep):
    """At most one wake and one swipe; postcheck is mandatory, never replay."""
    def eligible():
        if admitted() is not True:
            raise WakeHeld('worker_not_waiting_for_swipe_unlock')
        current = lock_state(shell('dumpsys', 'window', 'policy'))
        if current.secure:
            raise WakeHeld('secure_lock_manual_unlock_required')
        if current.occluded:
            raise WakeHeld('lock_occluded_no_input')
        return current

    if not eligible().showing:
        return 'already_unlocked_no_input'
    # Intent is persisted before input. Any transport error leaves an intent
    # that the wrapper will refuse to dispatch again on later scheduled ticks.
    save('wake_intent')
    shell('input', 'keyevent', 'KEYCODE_WAKEUP')
    save('wake_acknowledged')
    sleep(0.6)
    if not eligible().showing:
        save('complete_wake_only_unlocked')
        return 'complete_wake_only_unlocked'
    power = shell('dumpsys', 'power')
    if not re.search(r'(?m)^\s*mWakefulness=Awake\b', power):
        raise WakeHeld('display_not_verified_awake')
    width, height = portrait_size(shell('wm', 'size'))
    # Last fresh lock and worker check immediately before a swipe. If the
    # owner has unlocked meanwhile, do not swipe their foreground app.
    if not eligible().showing:
        save('complete_wake_only_unlocked')
        return 'complete_wake_only_unlocked'
    save('swipe_intent')
    shell('input', 'touchscreen', 'swipe', str(width // 2), str(round(height * .82)),
          str(width // 2), str(round(height * .22)), '350')
    save('swipe_acknowledged')
    sleep(0.8)
    final = lock_state(shell('dumpsys', 'window', 'policy'))
    if final.showing or final.secure or final.occluded:
        raise WakeHeld('swipe_unlock_not_confirmed_no_retry')
    save('complete_swipe_unlock_verified')
    return 'complete_swipe_unlock_verified'
