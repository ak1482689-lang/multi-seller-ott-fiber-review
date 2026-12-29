"""Local Windows worker for optional MyJio + Jio OTT fulfillment.

Run this on the Windows PC connected to the authorized Android phone. The
Telegram bot and this process coordinate through MongoDB; customer mobile and
OTP values remain Fernet-encrypted at rest and are never written to logs.
"""
from __future__ import annotations

import argparse
import atexit
import asyncio
import hashlib
import logging
from logging.handlers import RotatingFileHandler
import math
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

from cryptography.fernet import Fernet, InvalidToken
from dotenv import load_dotenv
from pymongo import MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

# Task Scheduler launches this worker as a file, so Python initially puts the
# workers directory (not the repository root) on its import path. Opt-in helper
# imports must work in that real launch mode as well as pytest's package mode.
if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Prefer a worker-only secret file, then use the normal project .env only as a
# fallback. Existing process environment values always win.
load_dotenv(Path.cwd() / ".env.worker", override=False)
load_dotenv(override=False)

logger = logging.getLogger("jio_stb_worker")

# Re-enter device preflight after losing a previously healthy transport; an
# earlier startup success is not permanent connection/readiness evidence.
DEVICE_RECOVERY_ERRORS = frozenset({
    'phone_not_ready', 'phone_locked', 'adb_unavailable', 'adb_timeout',
    'adb_command_failed', 'bluetooth_disabled', 'bluetooth_enable_failed',
    'bluetooth_state_unavailable', 'package_missing',
})

from utils.jio_number_mode import MODE_DOCUMENT_ID, MODE_LABELS, in_flight_number_filter
from utils.jio_customer_controls import (
    CUSTOMER_INPUT_BUDGET_SECONDS, customer_window_fields, customer_window_elapsed, otp_submitted_in_time,
    legacy_customer_window_patch, idle_cleanup_busy_filter,
)
from workers.jio_otp_outcome_policy import (
    CUSTOMER_OTP_HOLD_THRESHOLD, CUSTOMER_OTP_RETRY_LIMIT,
    OTP_CORRECTION_FIELDS, OTP_CORRECTION_PHASE_FIELDS, rejection_policy, resend_wait_policy,
)

READY_STATES = ("ready_request_otp", "ready_verify_otp", "ready_stb")
ACTIONABLE_SESSION_STATES = ("ready_verify_otp", "ready_stb")
LIVE_SESSION_STATES = (
    "preparing",
    "ready_request_otp",
    "awaiting_customer_otp",
    "ready_verify_otp",
    "ready_stb",
    "awaiting_customer_resend",
    "otp_retry_hold",
)
RETRYABLE_STB_ERRORS = {
    "adb_command_failed",
    "adb_timeout",
    "phone_locked",
    "remote_not_ready",
    "remote_keyboard_obscured",
    "ui_dump_invalid",
}
RETRYABLE_VERIFY_ERRORS = {
    "adb_command_failed",
    "adb_timeout",
    "adb_unavailable",
    "myjio_foreground_interrupted",
    "myjio_verification_session_unavailable",
    "otp_not_verified",
    "otp_input_incomplete",
    "otp_field_not_cleared",
    "phone_locked",
    "ui_dump_invalid",
}
INFRASTRUCTURE_RECOVERY_ERRORS = {
    "adb_command_failed",
    "adb_timeout",
    "adb_unavailable",
    "bluetooth_disabled",
    "myjio_foreground_interrupted",
    "phone_locked",
    "phone_not_ready",
    "remote_not_ready",
    "ui_dump_invalid",
}
BOUNDED_UI_RECOVERY_ERRORS = {
    "myjio_network_unavailable",
    "remote_keyboard_obscured",
    "unexpected_phone_screen",
    "unexpected_request_error",
    "unexpected_stb_error",
}
PROVIDER_COOLDOWN_RECOVERY_ERRORS = {"provider_otp_cooldown"}
MAX_UI_RECOVERY_ATTEMPTS = 3
PERMISSION_CONTROLLER_PACKAGES = {
    "com.android.permissioncontroller",
    "com.google.android.permissioncontroller",
}
MYJIO_PACKAGE = "com.jio.myjio"
JIOHOME_PACKAGE = "com.jio.home"
JIOHOME_REMOTE_ACTION = "com.jio.btremoteapp.action.OPEN_BT_REMOTE"
JIOHOME_REMOTE_ACTIVITY = (
    "com.jio.home/.cleanarchitecture.common.screen.RemoteShortcutActivity"
)
REMOTE_DPAD_RESOURCE_ID = "remote_dpad"
REMOTE_LIST_TAP_DURATION_MS = 35
REMOTE_LIST_MAX_SCRIPTED_MS = 8_000
# Programmed post-number settle/readiness retry only. Fresh ten-digit/button
# evidence and ownership checks still precede the tap; ADB/UI latency is extra.
GENERATE_OTP_FAST_DELAY_SECONDS = 0.010
# Bound the read-only, batched readiness capture independently of UI polling.
# This removes host/ADB round trips, not Android's hierarchy-rendering time.
GENERATE_OTP_CAPTURE_DEVICE_SECONDS = 6
GENERATE_OTP_CAPTURE_HOST_SECONDS = 8
OTP_REQUESTED = "otp_requested"
OTP_REQUEST_UNCONFIRMED = "otp_request_unconfirmed"
MOBILE_ALREADY_REGISTERED = "mobile_already_registered"
OTP_PROVIDER_LIMIT = "otp_provider_limit"
PROVIDER_REQUEST_RETRY_CODES = {"provider_request_unavailable", "provider_request_failed"}
REFERENCE_WIDTH = 1080
REFERENCE_HEIGHT = 2400
VERIFIED_STB_PROFILE = "jio-stb-ui-2026-09-v1"
TARGET_APP_LABELS = {
    "jiohotstar": "JioHotstar",
    "zee5": "ZEE5",
    "hoichoi": "Hoichoi",
    "sonyliv": "SonyLIV",
}
TARGET_APP_COUNT_FIELDS = {
    "jiohotstar": "hotstar_down_count",
    "zee5": "zee5_down_count",
    "hoichoi": "hoichoi_down_count",
    "sonyliv": "sonyliv_down_count",
}
TARGET_APP_POST_OPEN_STEPS = {
    # Keep the owner-confirmed exit sequences. The owner requested the
    # post-open 30-second waits be reduced to 10 seconds; Hotstar's separate
    # initial 12-second launch/Continue wait is unchanged.
    # Halfway through the existing ten-second post-Continue wait, press OK
    # once more for Hotstar. Keep the total wait and the exit route unchanged.
    "jiohotstar": ("WAIT:12", "OK", "WAIT:5", "OK", "WAIT:5", "BACK", "BACK"),
    "hoichoi": ("WAIT:10", "BACK", "UP", "OK", "BACK"),
    "sonyliv": ("WAIT:10", "BACK", "BACK", "OK"),
    # Zee5 needs the in-app confirmation after launch, then five seconds
    # to settle before the existing owner-confirmed logout/exit route.
    "zee5": ("WAIT:10", "OK", "DOWN", "DOWN", "OK", "WAIT:5", "BACK", "UP", "OK", "BACK"),
}


def env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise RuntimeError(f"{name} must be true or false")


def env_positive_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    value = int(raw)
    if value <= 0:
        raise RuntimeError(f"{name} must be positive")
    return value


def env_optional_nonnegative_int(name: str) -> int | None:
    raw = os.getenv(name, "").strip()
    if not raw:
        return None
    value = int(raw)
    if value < 0:
        raise RuntimeError(f"{name} must be zero or a positive integer")
    return value


class WorkerError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _legacy_backend_supported(job: dict) -> bool:
    # UI labels/capability claims cannot enable an execution implementation.
    backend = job.get("number_backend", "adb")
    return type(backend) is str and backend in ("adb", "web")


def _require_legacy_backend(job: dict) -> None:
    if not _legacy_backend_supported(job):
        raise WorkerError("number_backend_unavailable", "This worker cannot operate this order's number backend")


def _legacy_backend_filter() -> dict:
    return {"$or": [
        {"number_backend": {"$exists": False}},
        {"number_backend": {"$type": "string", "$not": {"$type": "array"}, "$in": ["adb", "web"]}},
    ]}


def _backend_snapshot(job: dict) -> dict:
    # Mongo scalar equality also matches array elements; retain scalar identity.
    return {"number_backend": {"$eq": job["number_backend"], "$type": "string",
                              "$not": {"$type": "array"}}
            if "number_backend" in job else {"$exists": False}}


@dataclass(frozen=True)
class WorkerConfig:
    mongo_uri: str
    mongo_db_name: str
    encryption_key: str
    adb_path: str
    phone_serial: str
    worker_id: str
    device_id: str
    poll_seconds: int
    lease_seconds: int
    recovery_timeout_seconds: int
    device_lease_seconds: int
    otp_timeout_seconds: int
    foreground_retry_seconds: int
    dry_run: bool
    stb_clear_data_enabled: bool
    stb_hotstar_post_clear_enabled: bool
    step_delay_ms: int
    row_step_delay_ms: int
    tv_key_delay_ms: int
    app_list_ready_ttl_seconds: int
    hotstar_down_count: int
    zee5_down_count: int | None
    hoichoi_down_count: int | None
    sonyliv_down_count: int | None
    list_normalize_up_count: int
    stb_device_label: str
    live_profile_ack: str
    settings_sequence: tuple[str, ...]
    experimental_fast_mode: bool = False
    number_backend: str = "adb"
    web_session_path: str = ".jio-web-session.enc"
    obs_order_reset_enabled: bool = False

    @classmethod
    def from_env(cls) -> "WorkerConfig":
        mongo_uri = (
            os.getenv("MONGO_URI", "").strip()
            or os.getenv("MONGO_URL", "").strip()
        )
        db_name = os.getenv("MONGO_DB_NAME", "ott_bot").strip()
        key = os.getenv("JIO_AUTOMATION_ENCRYPTION_KEY", "").strip()
        serial = os.getenv("JIO_PHONE_SERIAL", "").strip()
        number_backend = os.getenv("JIO_NUMBER_BACKEND", "adb").strip().lower()
        if number_backend not in {"adb", "web"}:
            raise RuntimeError("JIO_NUMBER_BACKEND must be adb or web")
        if not mongo_uri:
            raise RuntimeError("MONGO_URI or MONGO_URL is required")
        if not db_name:
            raise RuntimeError("MONGO_DB_NAME is required")
        if not key:
            raise RuntimeError("JIO_AUTOMATION_ENCRYPTION_KEY is required")
        try:
            Fernet(key.encode("ascii"))
        except Exception as exc:
            raise RuntimeError("JIO_AUTOMATION_ENCRYPTION_KEY must be a valid Fernet key") from exc
        if not serial:
            raise RuntimeError("JIO_PHONE_SERIAL is required")
        raw_sequence = os.getenv(
            "JIO_STB_SETTINGS_SEQUENCE",
            "HOME,WAIT:3,UP,UP,LEFT,LEFT,LEFT,LEFT,LEFT,LEFT,LEFT,LEFT,LEFT,LEFT,RIGHT,RIGHT,RIGHT,OK,WAIT:3,DOWN,DOWN,OK,WAIT:3,OK,WAIT:4",
        )
        sequence = tuple(item.strip().upper() for item in raw_sequence.split(",") if item.strip())
        device_id = os.getenv("JIO_DEVICE_ID", "").strip()
        if not device_id:
            serial_key = hashlib.sha256(serial.encode("utf-8")).hexdigest()[:12]
            device_id = f"{socket.gethostname()}-{serial_key}"
        return cls(
            obs_order_reset_enabled=env_bool("JIO_OBS_ORDER_RESET_ENABLED", os.name == "nt"),
            number_backend=number_backend,
            web_session_path=os.getenv("JIO_WEB_SESSION_PATH", ".jio-web-session.enc").strip(),
            mongo_uri=mongo_uri,
            mongo_db_name=db_name,
            encryption_key=key,
            adb_path=os.getenv("ADB_PATH", "adb").strip() or "adb",
            phone_serial=serial,
            worker_id=os.getenv("JIO_WORKER_ID", f"{socket.gethostname()}-{os.getpid()}"),
            device_id=device_id,
            poll_seconds=env_positive_int("JIO_WORKER_POLL_SECONDS", 2),
            # A full JioHome remote sequence can take more than two minutes on
            # a slow STB. Keep a generous single-worker lease so a restarted
            # or duplicate process cannot claim the same destructive step.
            lease_seconds=env_positive_int("JIO_WORKER_LEASE_SECONDS", 600),
            recovery_timeout_seconds=env_positive_int(
                "JIO_RECOVERY_TIMEOUT_SECONDS", 1800
            ),
            device_lease_seconds=env_positive_int(
                "JIO_DEVICE_LEASE_SECONDS", 600
            ),
            otp_timeout_seconds=env_positive_int("JIO_OTP_TIMEOUT_SECONDS", 300),
            foreground_retry_seconds=env_positive_int(
                "JIO_FOREGROUND_RETRY_SECONDS", 15
            ),
            dry_run=env_bool("JIO_AUTOMATION_DRY_RUN", True),
            stb_clear_data_enabled=env_bool("JIO_STB_CLEAR_DATA_ENABLED", False),
            stb_hotstar_post_clear_enabled=env_bool(
                "JIO_STB_HOTSTAR_POST_CLEAR_ENABLED", False
            ),
            step_delay_ms=env_positive_int("JIO_STB_STEP_DELAY_MS", 800),
            row_step_delay_ms=env_positive_int(
                "JIO_STB_ROW_STEP_DELAY_MS", 10
            ),
            tv_key_delay_ms=env_positive_int("JIO_STB_TV_KEY_DELAY_MS", 62),
            experimental_fast_mode=env_bool("JIO_EXPERIMENTAL_FAST_MODE", False),
            # Zero retains a tracked parked position until it is consumed or
            # invalidated. Positive values keep optional age-based expiry.
            app_list_ready_ttl_seconds=(
                env_optional_nonnegative_int("JIO_STB_APP_LIST_READY_TTL_SECONDS") or 0
            ),
            hotstar_down_count=env_positive_int("JIO_STB_HOTSTAR_DOWN_COUNT", 8),
            zee5_down_count=env_optional_nonnegative_int("JIO_STB_ZEE5_DOWN_COUNT"),
            hoichoi_down_count=env_optional_nonnegative_int("JIO_STB_HOICHOI_DOWN_COUNT"),
            sonyliv_down_count=env_optional_nonnegative_int("JIO_STB_SONYLIV_DOWN_COUNT"),
            list_normalize_up_count=env_positive_int("JIO_STB_LIST_NORMALIZE_UP_COUNT", 30),
            stb_device_label=os.getenv("JIO_STB_DEVICE_LABEL", "").strip(),
            live_profile_ack=os.getenv("JIO_STB_LIVE_PROFILE_ACK", "").strip(),
            settings_sequence=sequence,
        )

    def app_down_count(self, target_app: str) -> int | None:
        field = TARGET_APP_COUNT_FIELDS.get(target_app)
        return getattr(self, field, None) if field else None

    def configured_apps(self) -> list[str]:
        return [app_id for app_id in TARGET_APP_LABELS if self.app_down_count(app_id) is not None]


class AdbDevice:
    """Small ADB wrapper that never invokes a shell on the Windows host."""

    REMOTE_COORDS = {
        "BACK": (145, 398),
        "HOME": (540, 398),
        "APPS": (880, 398),
        "UP": (540, 1660),
        "RIGHT": (780, 1897),
        "OK": (540, 1897),
        "DOWN": (540, 2134),
        "LEFT": (300, 1897),
    }

    def hide_phone_keyboard(self, *, expected_package: str, before_dispatch: Callable[[], bool]) -> None:
        """One local Android Back, never a TV remote/fallback/retry.

        The TV composition supplies current affirmative IME evidence and exact
        scene/job ownership in the final callback AFTER foreground preparation.
        Native ACK uncertainty belongs to that one-shot composition/journal.
        """
        if expected_package != "com.jio.home" or not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "Phone keyboard action is not verified")
        self.require_unlocked()
        self.require_foreground(expected_package)
        try:
            approved = before_dispatch()
        except Exception:
            raise WorkerError("app_action_unverified", "Phone keyboard action is not verified") from None
        if approved is not True:
            raise WorkerError("app_action_unverified", "Phone keyboard action is not verified")
        try:
            self.shell("toybox", "timeout", "-s", "KILL", "1", "input", "keyevent", "4", timeout=3)
        except BaseException:
            # A lost USB ACK can leave the finite Android operation in flight.
            # Retain the caller's fence through its 1s bound plus 2s margin;
            # cancellation cannot turn this wait into physical replay rights.
            end = time.monotonic() + 3
            while time.monotonic() < end:
                try:
                    time.sleep(max(0, end - time.monotonic()))
                except BaseException:
                    continue
            raise


    def __init__(self, config: WorkerConfig):
        self.config = config
        self._screen_size: tuple[int, int] | None = None
        self._recent_launch_package = ""
        self._recent_launch_until = 0.0
        # Independent opt-in RAW reads; legacy helpers keep their old behavior.
        self._tv_raw_lock = threading.Lock()
        self._tv_raw_held = False
        self._tv_raw_identity = None
        self._tv_raw_sequence = 0
        self._tv_raw_last_capture = -math.inf

    async def capture_tv_phone_raw(
        self, *, guard, source_session, context, expected_boot_id,
        clock=time.monotonic, timeout=2.0,
    ):
        """Collect original private observations; never affirm native readiness.

        No legacy lock/IME defaults, XML temporary files, fallback, reconnect or
        preparation. The caller still owns the outer device fence. Unknown raw
        lock/IME fields do not become qualified evidence or input permission.
        Failure holds only this opt-in acquisition lane, not legacy Phone/Web.
        """
        from workers.jio_tv_phone_raw import (
            TvPhoneRawCapture, TvPhoneRawError, TvPhoneRawRead, _read_command,
        )

        if getattr(self, '_tv_activation_executor', None) is not None:
            raise TvPhoneRawError('tv_phone_raw_unavailable')  # Separate owned reader, not an untracked escape.

        if not self._tv_raw_lock.acquire(blocking=False):
            raise TvPhoneRawError("tv_phone_raw_busy")
        try:
            if self._tv_raw_held:
                raise TvPhoneRawError("tv_phone_raw_held")
            try:
                path, serial, device = self.config.adb_path, self.config.phone_serial, self.config.device_id
                if (not callable(guard) or not callable(clock)
                        or type(timeout) not in {int, float} or not math.isfinite(timeout)
                        or not .05 <= timeout <= 2
                        or any(not isinstance(value, str) or not 1 <= len(value) <= 160
                               or any(ord(char) < 32 for char in value)
                               for value in (serial, device, source_session, context))
                        or not isinstance(path, str) or not path or "\0" in path
                        or not isinstance(expected_boot_id, str)
                        or not re.fullmatch(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", expected_boot_id)):
                    raise ValueError
                boot = expected_boot_id.lower()
                identity = (path, serial, device, source_session, context, boot)
                if self._tv_raw_identity is not None and self._tv_raw_identity != identity:
                    raise ValueError
                self._tv_raw_identity = identity
                last_clock = self._tv_raw_last_capture

                def now():
                    nonlocal last_clock
                    value = clock()
                    if type(value) not in {int, float} or not math.isfinite(value) or value < last_clock:
                        raise ValueError
                    last_clock = value
                    return value

                async def authorize():
                    if (await guard() is not True
                            or (self.config.adb_path, self.config.phone_serial, self.config.device_id)
                            != (path, serial, device)
                            or now() - started_at > timeout):
                        raise ValueError

                started_at = now()
                if started_at <= self._tv_raw_last_capture:
                    raise ValueError
                commands = (
                    ("boot_before", ("cat", "/proc/sys/kernel/random/boot_id")),
                    ("policy_before", ("dumpsys", "window", "policy")),
                    # The dedicated handset omits foreground fields from
                    # `windows`; `displays` includes explicit current focus.
                    # No activity/package-presence fallback is permitted.
                    ("foreground_before", ("dumpsys", "window", "displays")),
                    # Capture explicit window state, not the large IME
                    # client/history dump or a request-to-show flag. This
                    # remains opaque raw evidence until a qualified decoder.
                    ("ime_window", ("dumpsys", "window", "windows")),
                    ("foreground_after", ("dumpsys", "window", "displays")),
                    ("policy_after", ("dumpsys", "window", "policy")),
                    ("boot_after", ("cat", "/proc/sys/kernel/random/boot_id")),
                )
                reads, total = [], 0
                async with asyncio.timeout(timeout):
                    for name, tail in commands:
                        await authorize()
                        read_started = now()
                        raw = await _read_command(
                            (path, "-s", serial, "shell", "toybox", "timeout", "-s", "KILL", "1", *tail),
                            max_bytes=min(65536, 262144 - total),
                        )
                        captured_at = now()  # actual read/exit end, before subsequent guard/parsing
                        await authorize()
                        if not raw:
                            raise ValueError
                        if name.startswith("boot_"):
                            if raw.decode("ascii").strip().lower() != boot:
                                raise ValueError
                        elif name.startswith("foreground_"):
                            if self._foreground_package_from_dump(raw.decode("utf-8")) != JIOHOME_PACKAGE:
                                raise ValueError
                        total += len(raw)
                        reads.append(TvPhoneRawRead(name, read_started, captured_at, raw))
                    if now() - started_at > timeout:
                        raise ValueError
                sample = TvPhoneRawCapture(source_session, context, device, serial, boot,
                    self._tv_raw_sequence + 1, started_at, captured_at, tuple(reads))
                self._tv_raw_sequence, self._tv_raw_last_capture = sample.sequence, captured_at
                return sample
            except asyncio.CancelledError:
                self._tv_raw_held = True
                raise asyncio.CancelledError() from None
            except Exception:
                self._tv_raw_held = True
                raise TvPhoneRawError("tv_phone_raw_unavailable") from None
            except BaseException:
                self._tv_raw_held = True
                raise
        finally:
            # _read_command drains owned launch/child even on repeated cancel.
            self._tv_raw_lock.release()


    def run(self, *args: str, timeout: int = 30, check: bool = True) -> str:
        executor = getattr(self, '_tv_activation_executor', None)
        if executor is not None:
            from workers.jio_tv_activation_executor import TvActivationExecutor, TvActivationExecutorError
            if type(executor) is not TvActivationExecutor:
                raise WorkerError('tv_activation_executor_held', 'TV command execution held')
            try:
                return executor.run(self, *args, timeout=timeout, check=check)
            except TvActivationExecutorError:
                # Existing row cleanup recognizes WorkerError and cannot let
                # a secondary refused rm mask the original control exception.
                raise WorkerError('tv_activation_executor_held', 'TV command execution held') from None
        command = [self.config.adb_path, "-s", self.config.phone_serial, *args]
        try:
            completed = subprocess.run(
                command,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except subprocess.TimeoutExpired:
            # TimeoutExpired includes the full command. For input-text calls
            # that command may contain a mobile number or OTP, so never let
            # the original exception reach logs or the Mongo failure record.
            raise WorkerError("adb_timeout", "ADB command timed out") from None
        except OSError:
            raise WorkerError("adb_unavailable", "ADB could not be started") from None
        if check and completed.returncode != 0:
            detail = (completed.stderr or completed.stdout or "ADB command failed").strip()
            raise WorkerError("adb_command_failed", detail[:300])
        # Keep a final empty-output guard even though UTF-8 decoding above
        # prevents Windows' locale decoder from dropping ADB output containing
        # emoji or other non-cp1252 characters.
        return (completed.stdout or "").strip()


    def shell(self, *args: str, timeout: int = 30) -> str:
        return self.run("shell", *args, timeout=timeout)

    def boot_id(self) -> str:
        """Bind a persistent parked-TV marker to this phone boot, not its age."""
        value = self.shell("cat", "/proc/sys/kernel/random/boot_id", timeout=10).strip()
        if not re.fullmatch(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", value):
            raise WorkerError("phone_not_ready", "Could not verify the phone boot identity")
        return value.lower()

    def recover_transport(self) -> None:
        """Probe the existing phone transport without disconnecting it.

        ``adb reconnect`` forcibly drops an already-authorized USB transport.
        During a degraded-worker retry it can race a newly reappearing phone
        and keep the device flapping indefinitely.  An ordinary get-state
        starts the ADB server when needed and leaves a healthy link untouched.
        """
        try:
            state = self.run("get-state", timeout=10)
        except WorkerError as exc:
            if exc.code != "adb_command_failed":
                raise
            # A missing/offline serial is an expected retry condition, not a
            # reason to tear down every transport through the ADB server.
            state = ""
        if state != "device":
            raise WorkerError(
                "phone_not_ready",
                "Configured phone is not available through ADB",
            )
        self.require_unlocked()

    def ensure_bluetooth_enabled(self) -> None:
        """Read first: an OEM-broken enable command must not reject ON state.

        A command ACK/exit code is not readiness proof. Verify actual state
        after it (including a failed/unknown ACK), never falsify the Android
        setting, reset USB, guess a Binder transaction or disable Bluetooth.
        Failed enables have bounded backoff, but a manual/OS ON is seen on the
        very next recovery poll without waiting for that backoff.
        """
        def state():return self.shell('settings','get','global','bluetooth_on',timeout=10).strip()
        current=state()
        if current=='1':return
        if current!='0':raise WorkerError('bluetooth_state_unavailable','Bluetooth readiness could not be verified')
        now=time.monotonic()
        if now<getattr(self,'_bluetooth_enable_after',0.0):
            raise WorkerError('bluetooth_enable_failed','Phone connected, but Bluetooth is not enabled')
        self._bluetooth_enable_after=now+60
        try:self.shell('svc','bluetooth','enable',timeout=10)
        except WorkerError:pass  # Only the following readback can admit readiness.
        for attempt in range(8):
            current=state()
            if current=='1':
                self._bluetooth_enable_after=0.0
                return
            if current!='0':raise WorkerError('bluetooth_state_unavailable','Bluetooth readiness could not be verified')
            if attempt<7:time.sleep(.25)
        raise WorkerError('bluetooth_enable_failed','Phone connected, but Android did not enable Bluetooth')

    def tap(
        self,
        x: int,
        y: int,
        wait_seconds: float = 0.0,
        *,
        expected_package: str | None = None,
        before_dispatch: Callable[[], bool] | None = None,
    ) -> None:
        if before_dispatch is not None and not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        if expected_package:
            self.require_foreground(expected_package)
        if before_dispatch is not None:
            try:
                executor = getattr(self, '_tv_activation_executor', None)
                approved = (executor.dispatch_callback(before_dispatch) if executor is not None
                            else before_dispatch())
            except Exception:
                raise WorkerError("app_action_unverified", "TV app action is not verified") from None
            if approved is not True:
                raise WorkerError("app_action_unverified", "TV app action is not verified")
        self.shell("input", "tap", str(x), str(y))
        if wait_seconds:
            time.sleep(wait_seconds)


    def screen_size(self) -> tuple[int, int]:
        """Return the active Android input size, preferring an override size."""
        if self._screen_size is not None:
            return self._screen_size
        output = self.shell("wm", "size")
        override = re.search(r"Override size:\s*(\d+)x(\d+)", output)
        physical = re.search(r"Physical size:\s*(\d+)x(\d+)", output)
        match = override or physical
        if match is None:
            raise WorkerError("screen_size_unknown", "Android screen size could not be detected")
        width, height = int(match.group(1)), int(match.group(2))
        if width <= 0 or height <= 0:
            raise WorkerError("screen_size_invalid", "Android screen size is invalid")
        self._screen_size = (width, height)
        return self._screen_size

    def tap_reference(
        self,
        x: int,
        y: int,
        wait_seconds: float = 0.0,
        *,
        expected_package: str | None = None,
        before_dispatch: Callable[[], bool] | None = None,
    ) -> None:
        """Scale a coordinate measured on the 1080x2400 reference phone."""
        if before_dispatch is not None and not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        width, height = self.screen_size()
        actual_x = round(x * width / REFERENCE_WIDTH)
        actual_y = round(y * height / REFERENCE_HEIGHT)
        guarded = {"before_dispatch": before_dispatch} if before_dispatch is not None else {}
        if expected_package:
            self.tap(
                actual_x,
                actual_y,
                wait_seconds=wait_seconds,
                expected_package=expected_package,
                **guarded,
            )
        else:
            self.tap(actual_x, actual_y, wait_seconds=wait_seconds, **guarded)

    def launch_package(self, package: str) -> None:
        self._remember_launch(package)
        self.shell("am", "force-stop", package)
        self.shell("monkey", "-p", package, "-c", "android.intent.category.LAUNCHER", "1")

    def resume_package(self, package: str) -> None:
        """Bring an existing Android task forward without destroying its state."""
        self._remember_launch(package)
        self.shell(
            "monkey",
            "-p",
            package,
            "-c",
            "android.intent.category.LAUNCHER",
            "1",
        )

    def launch_activity(self, component: str, *, action: str | None = None) -> None:
        self._remember_launch(component.split("/", 1)[0])
        args = ["am", "start"]
        if action:
            args.extend(("-a", action))
        args.extend(("-n", component))
        self.shell(*args)

    def _remember_launch(self, package: str) -> None:
        """Bound permission handling to an app action this worker just started."""
        self._recent_launch_package = package
        self._recent_launch_until = time.monotonic() + 15

    def is_locked(self) -> bool:
        policy = self.shell("dumpsys", "window", "policy")
        # Some OEM builds (including the automation Realme handset) report
        # showingAndNotOccluded=true while KeyguardServiceDelegate.showing and
        # KeyguardStateMonitor.mIsShowing are both false.  The former is not a
        # reliable lock-state signal on those devices.
        return bool(re.search(
            r"(?m)^\s*(?:showing|mIsShowing)=true\b",
            policy,
        ))

    def require_unlocked(self) -> None:
        if self.is_locked():
            raise WorkerError(
                "phone_locked",
                "The automation phone is locked; unlock it before running the worker",
            )

    @staticmethod
    def _foreground_package_from_dump(output: str) -> str | None:
        # Parse only Android's explicit foreground/resumed fields. Searching
        # the complete window dump for a package name is unsafe because it also
        # contains background windows from previously opened apps.
        patterns = (
            r"(?m)^\s*mCurrentFocus=Window\{[^\r\n]*?\bu\d+\s+([A-Za-z0-9_.]+)/",
            r"(?m)^\s*mFocusedApp=ActivityRecord\{[^\r\n]*?\bu\d+\s+([A-Za-z0-9_.]+)/",
            r"(?m)^\s*topResumedActivity=ActivityRecord\{[^\r\n]*?\bu\d+\s+([A-Za-z0-9_.]+)/",
            r"(?m)^\s*mResumedActivity:\s*ActivityRecord\{[^\r\n]*?\bu\d+\s+([A-Za-z0-9_.]+)/",
        )
        for pattern in patterns:
            match = re.search(pattern, output or "")
            if match is not None:
                return match.group(1)
        return None

    def foreground_package(self) -> str:
        windows = self.shell("dumpsys", "window", "windows")
        package = self._foreground_package_from_dump(windows)
        if package:
            return package
        activities = self.shell("dumpsys", "activity", "activities")
        return self._foreground_package_from_dump(activities) or ""

    def current_focus(self) -> str:
        """Compatibility alias returning only the real foreground package."""
        return self.foreground_package()

    def require_foreground(self, package: str) -> None:
        if self.foreground_package() == package:
            return
        if package == MYJIO_PACKAGE:
            raise WorkerError(
                "myjio_foreground_interrupted",
                "A different app interrupted the MyJio automation screen",
            )
        raise WorkerError(
            "remote_not_ready",
            "JioHome is not the foreground remote screen",
        )

    def dump_ui(self, *, expected_package: str | None = None) -> ET.Element:
        # Every observation owns a new path. A stale/parallel dump must never
        # supply another screen's editable number, OTP or input coordinates.
        last_error: ET.ParseError | None = None
        reason = "empty_capture"
        for attempt in range(3):
            if expected_package:
                self.require_foreground(expected_package)
            remote_path = f"/data/local/tmp/jio_ui_{uuid.uuid4().hex}.xml"
            try:
                # Android's command can exit successfully with a NULL root.
                # Capture its fixed diagnostic, never echo its raw contents.
                output = self.run("shell", f"uiautomator dump {remote_path} 2>&1",
                                  timeout=20, check=False)
                if expected_package:
                    self.require_foreground(expected_package)
                if "null root" in output.casefold():
                    reason = "null_root"
                elif "could not get idle state" in output.casefold():
                    reason = "ui_not_idle"
                else:
                    xml_text = self.run("shell", "cat", remote_path, timeout=20, check=False)
                    if expected_package:
                        self.require_foreground(expected_package)
                    try:
                        root = ET.fromstring(xml_text)
                        if root.tag == "hierarchy" and next(root.iter("node"), None) is not None:
                            return root
                        reason = "invalid_hierarchy"
                    except ET.ParseError as exc:
                        last_error = exc
                        reason = "malformed_capture" if xml_text else "empty_capture"
                logger.warning("Jio UI capture unavailable: reason=%s attempt=%d/3", reason, attempt + 1)
            finally:
                # Cleanup must not turn a foreign-screen/transport failure into
                # a successful observation or mask the original exception.
                try:
                    self.shell("rm", "-f", remote_path, timeout=3)
                except WorkerError:
                    pass
            if attempt < 2:
                time.sleep(0.5)
        raise WorkerError(
            "ui_dump_invalid", f"Android UI capture unavailable ({reason}); no screen input is authorized"
        ) from last_error


    def dump_generate_ui(self) -> ET.Element:
        """Fresh Generate readiness evidence in one bounded ADB round trip.

        The ordinary capture makes five ADB calls. Batch only those read-only
        observations and temporary-capture cleanup; never put input or secrets
        in the script. Keep the full hierarchy (including provider errors),
        foreground evidence on both sides, and a unique path so a failed dump
        cannot reuse a previous customer's tree. Unsupported devices retain
        the existing capture; incomplete/invalid captures never authorize input.
        """
        if getattr(self, "_generate_capture_supported", None) is False:
            return self.dump_ui(expected_package=MYJIO_PACKAGE)
        started_at = time.monotonic()
        token = f"JIO_CAPTURE_{uuid.uuid4().hex}"
        remote_path = f"/data/local/tmp/jio_generate_{uuid.uuid4().hex}.xml"
        # All interpolated values are fixed prefixes plus generated hex IDs.
        # No mobile, OTP, user text, or untrusted shell expression is included.
        body = (
            f'printf "\\n{token}_BEFORE\\n"; dumpsys window windows; '
            f'printf "\\n{token}_UI\\n"; '
            f'rm -f {remote_path} && uiautomator dump {remote_path} >/dev/null 2>&1 '
            f'&& cat {remote_path}; '
            f'printf "\\n{token}_AFTER\\n"; dumpsys window windows; '
            f'rm -f {remote_path}; printf "\\n{token}_END\\n"'
        )
        command = (
            f"toybox timeout -s KILL {GENERATE_OTP_CAPTURE_DEVICE_SECONDS} "
            f"sh -c '{body}'"
        )
        capture_completed = False
        try:
            output = self.run(
                "shell", command, timeout=GENERATE_OTP_CAPTURE_HOST_SECONDS,
                check=False,
            )
            before_marker = f"{token}_BEFORE\n"
            if before_marker not in output:
                # No body was executed (e.g. this Android lacks toybox timeout).
                # A fresh ordinary capture is safe: this path has sent no input.
                self._generate_capture_supported = False
                logger.info("Jio Generate readiness capture: mode=baseline reason=unsupported_batch")
                return self.dump_ui(expected_package=MYJIO_PACKAGE)
            markers = [f"{token}_{suffix}" for suffix in ("BEFORE", "UI", "AFTER", "END")]
            if any(output.count(marker) != 1 for marker in markers):
                raise WorkerError("adb_timeout", "Generate readiness capture did not complete within its bound")
            _prefix, before, xml_text, after, _tail = re.split(
                "|".join(re.escape(marker) for marker in markers), output,
            )
            capture_completed = True
            for foreground_dump in (before, after):
                foreground = self._foreground_package_from_dump(foreground_dump)
                if not foreground:
                    # Keep Android builds that need the activity fallback on
                    # the existing path; never infer ownership from XML alone.
                    self._generate_capture_supported = False
                    logger.info("Jio Generate readiness capture: mode=baseline reason=foreground_unavailable")
                    return self.dump_ui(expected_package=MYJIO_PACKAGE)
                if foreground != MYJIO_PACKAGE:
                    raise WorkerError(
                        "myjio_foreground_interrupted",
                        "A different app interrupted the MyJio readiness capture",
                    )
            try:
                root = ET.fromstring(xml_text.strip())
            except ET.ParseError:
                raise WorkerError("ui_dump_invalid", "Generate readiness UI tree could not be parsed") from None
            if root.tag != "hierarchy":
                raise WorkerError("ui_dump_invalid", "Generate readiness UI tree was not an Android hierarchy")
            self._generate_capture_supported = True
            logger.info(
                "Jio Generate readiness capture: mode=batch elapsed=%.3fs",
                time.monotonic() - started_at,
            )
            return root
        finally:
            # Normal completion cleaned inside the single command. A killed
            # read-only capture needs one best-effort cleanup, never a tap.
            if not capture_completed:
                try:
                    self.shell("rm", "-f", remote_path, timeout=3)
                except WorkerError:
                    pass

    @staticmethod
    def _bounds_center(raw: str) -> tuple[int, int] | None:
        values = [int(value) for value in re.findall(r"\d+", raw or "")]
        if len(values) != 4:
            return None
        return ((values[0] + values[2]) // 2, (values[1] + values[3]) // 2)

    def find_text(
        self, *labels: str, expected_package: str | None = None
    ) -> ET.Element | None:
        wanted = {label.strip().casefold() for label in labels}
        root = self.dump_ui(expected_package=expected_package)
        for node in root.iter("node"):
            text = (node.attrib.get("text") or "").strip().casefold()
            description = (node.attrib.get("content-desc") or "").strip().casefold()
            candidates = {text, description}
            # MyJio's accessibility labels vary by app release: a visible
            # "Fiber settings" row can be exposed as "Fiber settings option".
            # Match only these harmless semantic suffixes, not arbitrary
            # substrings that could tap a different control.
            for value in tuple(candidates):
                for suffix in (" option", " heading"):
                    if value.endswith(suffix):
                        candidates.add(value[: -len(suffix)].strip())
            if wanted.intersection(candidates):
                return node
        return None

    def require_text(self, *labels: str) -> ET.Element:
        node = self.find_text(*labels)
        if node is None:
            raise WorkerError("unexpected_phone_screen", f"Expected screen label was not found: {labels[0]}")
        return node

    def wait_for_text(
        self, *labels: str, timeout: float = 15.0, poll_seconds: float = 1.0
    ) -> ET.Element | None:
        """Wait for a stable Android label without assuming a fixed load time."""
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            node = self.find_text(*labels)
            if node is not None:
                return node
            if time.monotonic() >= deadline:
                return None
            time.sleep(max(poll_seconds, 0.1))

    def tap_text(
        self,
        *labels: str,
        fallback: tuple[int, int] | None = None,
        expected_package: str | None = None,
    ) -> None:
        node = self.find_text(*labels, expected_package=expected_package)
        center = self._bounds_center(node.attrib.get("bounds", "")) if node is not None else None
        if center is None:
            if fallback is None:
                raise WorkerError("unexpected_phone_screen", f"Could not tap screen label: {labels[0]}")
            self.tap_reference(
                *fallback, expected_package=expected_package
            )
            return
        self.tap(*center, expected_package=expected_package)

    @staticmethod
    def has_resource(root: ET.Element, resource_id: str) -> bool:
        """Match both short and package-qualified Android resource IDs."""
        return any(
            (node.attrib.get("resource-id") or "").rsplit("/", 1)[-1]
            == resource_id
            for node in root.iter("node")
        )

    def tap_exact_label_in_root(
        self,
        root: ET.Element,
        *labels: str,
        expected_package: str | None = None,
    ) -> bool:
        """Tap only an exact visible/accessibility label from a known UI tree."""
        wanted = {label.strip().casefold() for label in labels if label.strip()}
        if not wanted:
            return False
        for node in root.iter("node"):
            values = {
                (node.attrib.get("text") or "").strip().casefold(),
                (node.attrib.get("content-desc") or "").strip().casefold(),
            }
            if not wanted.intersection(values):
                continue
            center = self._bounds_center(node.attrib.get("bounds", ""))
            if center is not None:
                self.tap(
                    *center,
                    wait_seconds=1,
                    expected_package=expected_package,
                )
                return True
        return False

    def tap_known_android_permission(
        self, root: ET.Element, *, expected_package: str | None = None
    ) -> bool:
        """Accept only explicit Android permission controls on the dedicated phone."""
        allowed_permission_ids = {
            "permission_allow_foreground_only_button",
            "permission_allow_button",
            "permission_allow_one_time_button",
        }
        for node in root.iter("node"):
            resource_id = (node.attrib.get("resource-id") or "").rsplit("/", 1)[-1]
            if resource_id not in allowed_permission_ids:
                continue
            center = self._bounds_center(node.attrib.get("bounds", ""))
            if center is not None:
                self.tap(
                    *center,
                    wait_seconds=1,
                    expected_package=expected_package,
                )
                return True
        return False

    def dismiss_permission_for(self, expected_owner: str) -> bool:
        """Accept only a fresh permission sheet caused by our own app launch."""
        foreground = self.foreground_package()
        if (
            foreground not in PERMISSION_CONTROLLER_PACKAGES
            or self._recent_launch_package != expected_owner
            or time.monotonic() > self._recent_launch_until
        ):
            return False
        root = self.dump_ui(expected_package=foreground)
        return self.tap_known_android_permission(
            root, expected_package=foreground
        )

    @staticmethod
    def _myjio_promotional_close(root: ET.Element) -> ET.Element | None:
        """Recognize a Close sibling only inside the explicit MyJio ad modal.

        New MyJio exposes ``Dismiss banner`` containing a close header AND a
        separate ``Promotional banner`` button. The advertisement itself is
        clickable: never use the modal/image center, a generic X or Android Back.
        """
        def label(node):
            return (node.get("text") or node.get("content-desc") or "").strip().casefold()
        def box(node):
            match = re.fullmatch(r"\[(\d+),(\d+)\]\[(\d+),(\d+)\]", node.get("bounds", ""))
            if match is None:
                return None
            left, top, right, bottom = map(int, match.groups())
            return (left, top, right, bottom) if 0 <= left < right <= 5000 and 0 <= top < bottom <= 5000 else None
        parents = {child: parent for parent in root.iter() for child in parent}
        matches = []
        for banner in root.iter("node"):
            if label(banner) != "promotional banner" or banner.get("package", MYJIO_PACKAGE) != MYJIO_PACKAGE:
                continue
            modal = parents.get(banner)
            while modal is not None and label(modal) != "dismiss banner":
                modal = parents.get(modal)
            if modal is None or modal.get("package", MYJIO_PACKAGE) != MYJIO_PACKAGE:
                continue
            # An OTP/payment/account/permission form is not a promotional ad.
            blocked = ("otp", "payment", "permission", "delete account", "sign out", "log out", "logout")
            if any(n.get("class") == "android.widget.EditText" or any(word in label(n) for word in blocked)
                   for n in modal.iter("node") if n is not banner):
                continue
            banners = [n for n in modal.iter("node") if label(n) == "promotional banner"]
            closes = [n for n in modal.iter("node") if label(n) == "close"
                      and n.get("clickable") == "true" and n.get("enabled") == "true"
                      and n.get("package", MYJIO_PACKAGE) == MYJIO_PACKAGE]
            if len(banners) != 1 or len(closes) != 1:
                continue
            advert, target, outer = box(banner), box(closes[0]), box(modal)
            if advert is None or target is None or outer is None:
                continue
            left, top, right, bottom = target
            width, height = right-left, bottom-top
            # Relative layout, not phone-model or screenshot coordinates.
            if (not 12 <= width <= 144 or not 12 <= height <= 144
                    or width > (advert[2]-advert[0])/3
                    or not outer[0] <= left < right <= outer[2]
                    or not outer[1] <= top < bottom <= outer[3]
                    or right > advert[2]+4 or left < advert[2]-3*width
                    or top < advert[1]-3*height or bottom > advert[1]+2*height):
                continue
            matches.append(closes[0])
        return matches[0] if len(matches) == 1 else None


    def dismiss_myjio_promotional_banner(self, root=None, *, before_dispatch=None) -> bool:
        """Close one recognized offer after re-reading its current Close button."""
        if before_dispatch is not None and not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "Invalid promotion input guard")
        if self.foreground_package() != MYJIO_PACKAGE:
            return False
        root = self.dump_ui(expected_package=MYJIO_PACKAGE) if root is None else root
        node = self._myjio_promotional_close(root)
        if node is None:
            return False
        bounds = node.get("bounds")
        def current_offer():
            if before_dispatch is not None:
                decision = before_dispatch()
                if decision is not None and decision is not True:
                    return False
            current = self._myjio_promotional_close(self.dump_ui(expected_package=MYJIO_PACKAGE))
            if current is None or current.get("bounds") != bounds:
                return False
            if before_dispatch is not None:
                decision = before_dispatch()
                if decision is not None and decision is not True:
                    return False
            return True
        self.tap(*self._bounds_center(bounds), wait_seconds=1,
                 expected_package=MYJIO_PACKAGE, before_dispatch=current_offer)
        logger.info("MyJio known promotional popup Close acknowledged; awaiting fresh next screen")
        return True


    def dismiss_myjio_interruption(self) -> bool:
        """Dismiss only known, safe blockers shown over the MyJio flow."""
        # Never inspect or interact with an unrelated foreground app. Bringing
        # MyJio back is handled separately and does not touch the foreign app.
        foreground = self.foreground_package()
        if foreground in PERMISSION_CONTROLLER_PACKAGES:
            return self.dismiss_permission_for(MYJIO_PACKAGE)
        if foreground != MYJIO_PACKAGE:
            return False
        root = self.dump_ui(expected_package=MYJIO_PACKAGE)
        nodes = list(root.iter("node"))

        # Android runtime permission sheets are modal. The user configured this
        # dedicated phone for unattended automation, so allow only the explicit
        # foreground/standard permission actions—not arbitrary dialog buttons.
        if self.tap_known_android_permission(
            root, expected_package=MYJIO_PACKAGE
        ):
            return True

        # MyJio can replace its dashboard with a transient backend/network
        # error page (for example "Our system is not working") even though
        # Android itself still has internet access. Retry only when an
        # unambiguous MyJio error marker and an exact retry action are both
        # present. This must never tap a generic button on an unknown screen.
        normalized = " ".join(
            " ".join(filter(None, (
                node.attrib.get("text"), node.attrib.get("content-desc"),
            )))
            for node in nodes
        ).casefold()
        server_error_markers = (
            "our system is not working",
            "our systems are not working",
            "our system isn't working",
            "our system isn't responding",
            "our systems aren't responding",
            "something went wrong",
            "unable to connect",
            "server error",
        )
        if any(marker in normalized for marker in server_error_markers):
            for node in nodes:
                label = (
                    node.attrib.get("text")
                    or node.attrib.get("content-desc")
                    or ""
                ).strip().casefold()
                if label not in {"ok", "retry", "try again"}:
                    continue
                center = self._bounds_center(node.attrib.get("bounds", ""))
                if center is not None:
                    self.tap(
                        *center,
                        wait_seconds=2,
                        expected_package=MYJIO_PACKAGE,
                    )
                    return True

        # The current MyJio home screen can be covered by a full-screen
        # promotional banner. Its close control is exposed as a clickable
        # "Close" descendant of the "Promotional banner" accessibility node.
        # Never tap an unrelated Close button (which could discard an order).
        for banner in nodes:
            banner_label = (
                banner.attrib.get("text") or banner.attrib.get("content-desc") or ""
            ).strip().casefold()
            if banner_label != "promotional banner":
                continue
            for child in banner.iter("node"):
                child_label = (
                    child.attrib.get("text") or child.attrib.get("content-desc") or ""
                ).strip().casefold()
                if child_label != "close" or child.attrib.get("clickable") != "true":
                    continue
                center = self._bounds_center(child.attrib.get("bounds", ""))
                if center is not None:
                    self.tap(
                        *center,
                        wait_seconds=1,
                        expected_package=MYJIO_PACKAGE,
                    )
                    return True

        if self.dismiss_myjio_promotional_banner(root=root):
            return True

        # MyJio occasionally shows promotional/onboarding modals. Restrict the
        # automatic dismissal to unambiguous negative/acknowledgement buttons.
        safe_labels = {"skip", "not now", "maybe later", "no thanks", "no, thanks", "got it"}
        for node in nodes:
            label = (node.attrib.get("text") or node.attrib.get("content-desc") or "").strip().casefold()
            if label not in safe_labels or node.attrib.get("clickable") != "true":
                continue
            center = self._bounds_center(node.attrib.get("bounds", ""))
            if center is not None:
                self.tap(
                    *center,
                    wait_seconds=1,
                    expected_package=MYJIO_PACKAGE,
                )
                return True
        return False


    def clear_focused_text(
        self,
        max_characters: int = 20,
        *,
        expected_package: str | None = None,
    ) -> None:
        if expected_package:
            self.require_foreground(expected_package)
        # Send the entire clear operation as one Android input command, which
        # minimizes the interval in which another app could steal focus.
        self.shell("input", "keyevent", "123", *("67" for _ in range(max_characters)))

    def clear_focused_text_from_start(
        self, max_characters: int = 6, *, expected_package: str | None = None
    ) -> None:
        if expected_package:
            self.require_foreground(expected_package)
        # Compose can keep the cursor at the first OTP box even when MOVE_END
        # was sent. Forward-delete from the start is a safe second strategy.
        self.shell("input", "keyevent", "122", *("112" for _ in range(max_characters)))

    def type_digits(
        self, value: str, *, expected_package: str | None = None
    ) -> None:
        if not value.isdigit():
            raise WorkerError("invalid_secret_format", "Only numeric input is allowed")
        if expected_package:
            self.require_foreground(expected_package)
        self.shell("input", "text", value)

    @staticmethod
    def _validated_input_points(centers: list[tuple[int, int]]) -> None:
        if not 1 <= len(centers) <= 6 or any(
            not isinstance(point, (tuple, list)) or len(point) != 2
            or any(type(value) is not int or not 0 <= value <= 5000 for value in point)
            for point in centers
        ):
            raise WorkerError("otp_input_incomplete", "OTP input coordinates are invalid")

    def _otp_input_batch(self, commands: list[str], *, expected_package: str) -> None:
        """One bounded Android shell call; no secrets are echoed on failure."""
        self.require_foreground(expected_package)
        guard_until = time.monotonic() + 9
        try:
            self.shell(
                "toybox", "timeout", "-s", "KILL", "8", "sh", "-c",
                "'" + " && ".join(commands) + "'", timeout=13,
            )
        except WorkerError:
            # A disconnect can return before Android's shell stops. Retain
            # the phone fence until the finite device-side timeout has elapsed.
            remaining = guard_until - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            raise WorkerError("otp_input_incomplete", "Android OTP input batch was interrupted") from None
        self.require_foreground(expected_package)

    def clear_otp_cells(
        self, centers: list[tuple[int, int]], *, expected_package: str,
        before_input: Callable[[], None] | None = None,
    ) -> None:
        """Clear reverse cells in bounded batches, including start-cursor builds."""
        self._validated_input_points(centers)
        characters = 6 if len(centers) == 1 else 1
        for offset in range(0, len(centers), 3):
            if before_input is not None:
                before_input()
            commands = []
            for x, y in centers[offset:offset + 3]:
                commands.extend([
                    f"input tap {x} {y}",
                    "input keyevent 123 " + " ".join(["67"] * characters)
                    + " 122 " + " ".join(["112"] * characters),
                ])
            self._otp_input_batch(commands, expected_package=expected_package)

    def type_otp_cells(
        self, otp: str, centers: list[tuple[int, int]], *, expected_package: str,
        before_input: Callable[[], None] | None = None,
    ) -> None:
        """Inject verified separate cells with only two bounded ADB batches."""
        if not re.fullmatch(r"\d{6}", otp) or len(centers) != 6:
            raise WorkerError("invalid_otp", "Jio OTP must contain six digits")
        self._validated_input_points(centers)
        for offset in (0, 3):
            if before_input is not None:
                before_input()
            commands = []
            for digit, (x, y) in zip(otp[offset:offset + 3], centers[offset:offset + 3]):
                commands.extend([f"input tap {x} {y}", f"input text {digit}"])
            self._otp_input_batch(commands, expected_package=expected_package)

    def hide_soft_keyboard_if_visible(
        self, *, expected_package: str | None = None
    ) -> bool:
        """Hide only a confirmed visible IME, never navigate back blindly."""
        if expected_package:
            self.require_foreground(expected_package)
        if not self.soft_keyboard_visible():
            return False
        self.shell("input", "keyevent", "4")
        time.sleep(0.2)
        if expected_package:
            self.require_foreground(expected_package)
        return True

    def soft_keyboard_visible(self) -> bool:
        """Read Android IME visibility without changing phone or TV state."""
        state = self.shell("dumpsys", "input_method")
        if not isinstance(state, str):
            return False
        # On this Android build mIsInputViewShown can remain true after the
        # keyboard actually closes. mInputShown is the active IME state and
        # takes precedence whenever dumpsys reports it; treating stale view
        # state as visible sent Back to JioHome and left the remote screen.
        active = re.search(r"\bmInputShown=(true|false)\b", state)
        if active is not None:
            return active.group(1) == "true"
        fallback = re.search(r"\bmIsInputViewShown=(true|false)\b", state)
        return fallback is not None and fallback.group(1) == "true"

    def remote_key(
        self,
        key: str,
        *,
        expected_package: str | None = None,
        delay_ms: int | None = None,
        before_dispatch: Callable[[], bool] | None = None,
    ) -> None:
        if before_dispatch is not None and not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        key = key.upper()
        if key.startswith("WAIT:"):
            if before_dispatch is not None:
                raise WorkerError("app_action_unverified", "TV app action is not verified")
            try:
                time.sleep(float(key.split(":", 1)[1]))
            except ValueError as exc:
                raise WorkerError("invalid_remote_sequence", f"Invalid step: {key}") from exc
            return
        coords = self.REMOTE_COORDS.get(key)
        if coords is None:
            raise WorkerError("invalid_remote_sequence", f"Unsupported remote step: {key}")
        guarded = {"before_dispatch": before_dispatch} if before_dispatch is not None else {}
        self.tap_reference(*coords, expected_package=expected_package, **guarded)
        effective_delay = self.config.step_delay_ms if delay_ms is None else delay_ms
        time.sleep(max(effective_delay, 0) / 1000)

    def remote_repeat(
        self, key: str, count: int, *, expected_package: str, delay_ms: int,
        before_dispatch: Callable[[], bool] | None = None,
        scripted_only: bool = False,
    ) -> None:
        """Traverse a bounded list continuously, then verify the remote context.

        The usual 10ms calibrated traversals fit in one script. Slower custom
        settings split only at an eight-second action budget, not every five
        rows. No selection or Clear Data follows an uncertain DOWN execution.
        """
        if before_dispatch is not None and not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        if type(scripted_only) is not bool:
            raise WorkerError("invalid_remote_sequence", "Invalid TV row transport policy")
        key = key.upper()
        if key not in {"UP", "DOWN"} or not 0 <= count <= 120:
            raise WorkerError("invalid_remote_sequence", "Invalid TV row traversal")
        if not 10 <= delay_ms <= 1000:
            raise WorkerError("invalid_remote_sequence", "Unsafe TV row delay")
        if not count:
            return
        chunk_size = min(120, REMOTE_LIST_MAX_SCRIPTED_MS // (
            REMOTE_LIST_TAP_DURATION_MS + delay_ms
        ))
        if scripted_only and count > chunk_size:
            raise WorkerError("remote_script_required", "One finite TV traversal is required")
        x, y = self.REMOTE_COORDS[key]
        width, height = self.screen_size()
        point = (round(x * width / REFERENCE_WIDTH), round(y * height / REFERENCE_HEIGHT))
        guarded = {"before_dispatch": before_dispatch} if before_dispatch is not None else {}
        for start in range(0, count, chunk_size):
            self._require_remote_context(expected_package)
            chunk = min(chunk_size, count - start)
            if self._scripted_remote_rows(
                key, point, chunk, delay_ms, expected_package=expected_package, **guarded,
            ):
                continue
            if scripted_only:
                raise WorkerError("remote_script_required", "One finite TV traversal is required")
            # This fallback is reachable only before script execution, or
            # after a positively ended idempotent UP run. Preserve periodic
            # checks on devices without scripted input; never replay DOWN.
            self._require_remote_context(expected_package)
            for index in range(chunk):
                if index and index % 5 == 0:
                    self._require_remote_context(expected_package)
                if before_dispatch is None:
                    self.tap(*point)
                else:
                    self.tap(*point, expected_package=expected_package, **guarded)
                time.sleep(delay_ms / 1000)
        self._require_remote_context(expected_package)

    def _require_remote_context(self, expected_package: str) -> None:
        self.require_foreground(expected_package)
        if self.soft_keyboard_visible():
            raise WorkerError(
                "remote_keyboard_obscured", "Phone keyboard covered the JioHome remote"
            )

    @staticmethod
    def _remote_rows_script(point: tuple[int, int], count: int, delay_ms: int) -> str:
        if (not 1 <= count <= 120 or not 10 <= delay_ms <= 1000
                or count * (REMOTE_LIST_TAP_DURATION_MS + delay_ms)
                > REMOTE_LIST_MAX_SCRIPTED_MS):
            raise WorkerError("invalid_remote_sequence", "Unsafe scripted TV traversal")
        x, y = point
        if not 0 <= x <= 5000 or not 0 <= y <= 5000:
            raise WorkerError("invalid_remote_sequence", "Invalid remote coordinates")
        steps = [
            f"Tap({x},{y},{REMOTE_LIST_TAP_DURATION_MS})\nUserWait({delay_ms})"
            for _ in range(count)
        ]
        return (
            f"type= user\ncount= {count * 4}\nspeed= 1.0\nstart data >>\n"
            + "\n".join(steps) + "\n"
        )

    @staticmethod
    def _remote_script_completed(result: str, count: int) -> bool:
        """Require the complete script and zero dropped events, not any count.

        AOSP counts DOWN, its 35ms wait, UP and UserWait as four events per
        row. Failed injections count too, hence the independent drop/error
        checks and verbose terminal marker.
        """
        if not isinstance(result, str):
            return False
        events = re.findall(r"(?m)^Events injected:\s*(\d+)\s*$", result)
        dropped = re.findall(
            r"(?m)^:Dropped: keys=(\d+) pointers=(\d+) trackballs=(\d+) "
            r"flips=(\d+) rotations=(\d+)\s*$", result,
        )
        return (
            events == [str(count * 4)]
            and dropped == [("0", "0", "0", "0", "0")]
            and "// Monkey finished" in result
            and not re.search(
                r"aborted|injection failed|securityexception|remoteexception|"
                r"runtimeexception|crash|\*\* Error|interrupted in sleep",
                result, re.IGNORECASE,
            )
        )

    def _scripted_remote_rows(
        self, key: str, point: tuple[int, int], count: int, delay_ms: int,
        *, expected_package: str, before_dispatch: Callable[[], bool] | None = None,
    ) -> bool:
        """Send one finite script; DOWN is never replayed after launch."""
        if before_dispatch is not None and not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        script = self._remote_rows_script(point, count, delay_ms)
        remote = f"/data/local/tmp/jio_remote_rows_{uuid.uuid4().hex}.txt"
        execution_started = False
        runner_ended = False
        context_check_failed = False
        runner_guard_until = 0.0
        try:
            support = getattr(self, "_remote_script_support_ready", None)
            if support is False:
                return False
            if support is not True:
                available = self.shell("command", "-v", "monkey", timeout=5)
                limiter = self.shell("toybox", "timeout", "--help", timeout=5)
                support = (
                    isinstance(available, str) and available.strip().endswith("/monkey")
                    and isinstance(limiter, str)
                    and "usage: timeout" in limiter and "-s SIGNAL" in limiter
                    and "DURATION COMMAND" in limiter
                )
                self._remote_script_support_ready = support
                if not support:
                    return False
            with tempfile.TemporaryDirectory(prefix="jio-remote-rows-") as directory:
                local = Path(directory) / "remote.txt"
                local.write_text(script, encoding="ascii")
                self.run("push", str(local), remote, timeout=15)
                try:
                    # Recheck after push: an app/keyboard could have appeared
                    # during the file transfer, before the first TV command.
                    try:
                        self._require_remote_context(expected_package)
                        if before_dispatch is not None:
                            try:
                                executor = getattr(self, '_tv_activation_executor', None)
                                approved = (executor.dispatch_callback(before_dispatch) if executor is not None
                                            else before_dispatch())
                            except Exception:
                                raise WorkerError(
                                    "app_action_unverified", "TV app action is not verified",
                                ) from None
                            if approved is not True:
                                raise WorkerError(
                                    "app_action_unverified", "TV app action is not verified",
                                )
                    except WorkerError:
                        context_check_failed = True
                        raise
                    execution_started = True
                    action_seconds = (
                        count * (REMOTE_LIST_TAP_DURATION_MS + delay_ms) + 999
                    ) // 1000
                    device_bound = action_seconds + 4
                    runner_guard_until = time.monotonic() + device_bound + 2
                    result = self.shell(
                        "toybox", "timeout", "-s", "KILL", str(device_bound),
                        "monkey", "-p", expected_package, "-f", remote, "-v", "1",
                        timeout=device_bound + 5,
                    )
                    runner_ended = True
                    if not self._remote_script_completed(result, count):
                        if key == "UP" and before_dispatch is None:
                            # The native command positively returned. UP
                            # normalizes a hard boundary, so normal taps are
                            # safe after this ended (possibly partial) script.
                            return False
                        raise WorkerError(
                            "remote_rows_uncertain",
                            "DOWN input traversal was not fully confirmed; "
                            "no app was selected",
                        )
                finally:
                    try:
                        self.shell("rm", "-f", remote, timeout=5)
                    except WorkerError:
                        pass
        except BaseException as exc:
            # Guarded scopes retain the resource through native control-flow
            # interruption too; cancellation cannot make a dispatched script
            # disappear. The legacy unguarded exception behavior stays intact.
            if not isinstance(exc, (WorkerError, OSError)) and before_dispatch is None:
                raise
            if execution_started:
                # A host ADB timeout can leave Android's finite Monkey run
                # alive. Device-side timeout kills its own process group;
                # Retain the device lease until that bound + margin passes
                # even if transport fails early, before serving another job.
                if not runner_ended:
                    while True:
                        remaining_guard = runner_guard_until - time.monotonic()
                        if remaining_guard <= 0:
                            break
                        try:
                            time.sleep(remaining_guard)
                        except BaseException:
                            if before_dispatch is None:
                                raise
                            # Repeated interrupt must not hand the still-live
                            # finite runner to another physical owner early.
                            continue
                        break
                if not isinstance(exc, (WorkerError, OSError)):
                    raise
                # Never send DOWN again or proceed to OK/Clear Data.
                # This code is intentionally outside automatic retry sets.
                raise WorkerError(
                    "remote_rows_uncertain",
                    "TV row traversal ended uncertainly; "
                    "safe manual review is required",
                ) from None
            if context_check_failed:
                raise
            if not isinstance(exc, (WorkerError, OSError)):
                raise
            logger.warning(
                "Scripted TV rows unavailable before execution; using normal taps (%s)",
                exc.code if isinstance(exc, WorkerError) else type(exc).__name__,
            )
            return False
        return True



class JioWorker:
    def _require_native_tv_drain_clear(self) -> None:
        if getattr(self, "_tv_native_undrained", None) is not None:
            raise WorkerError("tv_native_drain_unproved", "Native TV resources have not proved cleanup")
        if hasattr(self, "device_leases"):
            try:
                row = self.device_leases.find_one({"_id": self.config.device_id}, {"tv_native_drain_state": 1})
            except Exception:
                raise WorkerError("tv_native_drain_unproved", "Native TV cleanup status is unavailable") from None
            if row is not None and "tv_native_drain_state" in row:
                raise WorkerError("tv_native_drain_unproved", "Native TV resources have not proved cleanup")


    def __init__(self, config: WorkerConfig, *, tv_runtime_factory=None, tv_journal=None,
                 app_focus_runtime_factory=None):
        self.config = config
        self._obs_order_preparation = None
        self._obs_capture_undrained = None
        self._tv_runtime_factory = tv_runtime_factory
        self._tv_journal = tv_journal
        # Trusted composition is explicit; ordinary startup never loads a
        # private binding or starts a screen/OCR producer on its own.
        self._app_focus_runtime_factory = app_focus_runtime_factory
        self.fernet = Fernet(config.encryption_key.encode("ascii"))
        self.client = MongoClient(
            config.mongo_uri,
            serverSelectionTimeoutMS=10_000,
            connectTimeoutMS=10_000,
            # A half-open Atlas socket must not leave the long-running worker
            # process alive but unable to publish heartbeats or claim jobs.
            # The outer worker loop can recover from a bounded database error;
            # Task Scheduler can only restart a process that actually exits.
            socketTimeoutMS=15_000,
            waitQueueTimeoutMS=10_000,
        )
        self.db = self.client[config.mongo_db_name]
        self.jobs = self.db["jio_automation_jobs"]
        self.status = self.db["jio_worker_status"]
        self.mode_control = self.db["jio_backend_config"]
        self.owner_logins = self.db["jio_owner_login"]
        self._number_backend = getattr(config, "number_backend", "adb")
        self._mode_initialized = False
        self._mode_next_check = 0.0
        self._mode_switch_blocked = None
        self.device_leases = self.db["jio_device_leases"]
        self.tv_checkpoints = self.db["jio_tv_checkpoints"]
        self.device = AdbDevice(config)
        self._last_heartbeat_monotonic = 0.0
        self._device_fencing_token: int | None = None
        self._app_list_ready_until_monotonic = 0.0
        self._durable_app_list_loaded = False
        self._myjio_mobile_entry_ready = False
        self._prepared_mobile_entry_root: ET.Element | None = None
        self._recent_myjio_root: tuple[float, ET.Element] | None = None
        self._startup_standby_attempted = False
        self._next_startup_standby_attempt_monotonic = 0.0
        self._next_myjio_startup_restart_monotonic = 0.0

    def number_backend(self) -> str:
        return getattr(self, "_number_backend", getattr(getattr(self, "config", None), "number_backend", "adb"))

    def _web_enabled(self) -> bool:
        return self.number_backend() == "web"

    def _adopt_number_backend(self, backend: str) -> None:
        self._number_backend = backend
        self._myjio_mobile_entry_ready = False
        self._prepared_mobile_entry_root = None
        self._recent_myjio_root = None

    def _number_switch_block_reason(self, token: int) -> str | None:
        """Observe the current boundary while holding this switch's fence."""
        from utils.jio_owner_login import SOURCE, reserves_device

        if self.jobs.find_one(in_flight_number_filter(), {"_id": 1}) is not None:
            return "active_order"
        if self.jobs.find_one({
            "$or": [
                {"otp_idle_cleanup_pending": True},
                {"tv_runtime_blocked": True},
                {"state": "cancelled", "otp_request_confirmed": True,
                 "otp_idle_cleanup_pending": {"$exists": False}},
            ],
            # An explicitly Web-bound job never opened the phone's OTP
            # screen. Its provider context is checked by ensure_idle_context.
            "$nor": [{"number_backend": {
                "$eq": "web", "$type": "string", "$not": {"$type": "array"},
            }}],
        }, {"_id": 1}) is not None:
            return "otp_cleanup_pending"
        owner_logins = getattr(self, "owner_logins", None)
        if owner_logins is not None:
            recovery = owner_logins.find_one({"_id": "default", "source": SOURCE,
                "device_id": getattr(self.config, "device_id", None)})
            if reserves_device(recovery) or (recovery and recovery.get("command_state") == "queued"):
                return "owner_recovery_active"
        self._require_legacy_tv_lane_clear()
        if hasattr(self, "device_leases") and getattr(self, "_device_fencing_token", None) != token:
            raise WorkerError("lease_lost", "The phone ownership changed during mode validation")
        self._require_device_input_owned()
        return None


    def refresh_number_backend(self, *, force=False) -> bool:
        """Apply owner requests only at a fenced, challenge-free boundary.

        A failed validation never changes the current backend. The shared
        applied mode survives worker restarts; OTP jobs retain their binding.
        This lightweight control read is throttled, not an extra order delay.
        """
        if not hasattr(self, "mode_control"):
            return False
        now_mono = time.monotonic()
        if not force and now_mono < getattr(self, "_mode_next_check", 0.0):
            return False
        self._mode_next_check = now_mono + 5
        record = self.mode_control.find_one({"_id": MODE_DOCUMENT_ID}) or {}
        if not isinstance(record, dict):
            return False
        # Never borrow (or later release) a lease held by another action in
        # this process. A standby/OTP/activation uses its original backend.
        if getattr(self, "_device_fencing_token", None) is not None:
            return False
        applied = record.get("applied_backend")
        def tv_lane():
            from workers.jio_tv_order_lane import attached_lane, TvOrderLaneError
            try:
                return attached_lane(self)
            except TvOrderLaneError as error:
                raise WorkerError(error.code, "TV order lane is not qualified") from None

        def supported(backend):
            return (_legacy_backend_supported({"number_backend": backend})
                    or backend == "tv" and getattr(self, "_tv_order_lane", None) is not None)

        if not getattr(self, "_mode_initialized", False):
            if _legacy_backend_supported({"number_backend": applied}):
                self._adopt_number_backend(applied)
            elif applied == "tv" and getattr(self, "_tv_order_lane", None) is not None:
                # Re-attached exact source admission, never just a saved mode.
                lane = tv_lane()
                if self.device.boot_id() != lane.binding.boot_id:
                    raise WorkerError("tv_screen_unqualified", "TV phone binding needs fresh qualification")
                self._adopt_number_backend(applied)
            self._mode_initialized = True
        desired = record.get("desired_backend")
        if desired == "tv" and getattr(self, "_tv_order_lane", None) is None:
            # A UI command is not native admission. Keep the current flow and
            # pin existing orders until the separately qualified TV queue/
            # runtime adapter is installed; never silently fall back for NEW
            # orders while TV has been requested. /jiomode normal clears this
            # pending request through the existing idle-boundary switch.
            self._mode_switch_blocked = "tv_mode_unqualified"
            self.mode_control.update_one({"_id": MODE_DOCUMENT_ID,
                "desired_backend": "tv", "revision": record.get("revision")},
                {"$set": {"switch_blocked": "tv_mode_unqualified",
                    "validated_at": datetime.now(timezone.utc)}})
            return False
        if (not supported(desired)
                or not supported(self.number_backend())
                or ("applied_backend" in record and applied != self.number_backend())
                or desired == self.number_backend()):
            self._mode_switch_blocked = None
            return False
        selector = {"_id": MODE_DOCUMENT_ID, "desired_backend": desired,
                    "revision": record.get("revision"),
                    "applied_backend": applied if "applied_backend" in record else {"$exists": False}}

        def validation_key():
            path = Path(getattr(self.config, "web_session_path", ".jio-web-session.enc"))
            try:
                stamp = path.stat().st_mtime_ns
            except OSError:
                stamp = None
            return desired, record.get("revision"), stamp

        # Five-second control reads must not cause repeated slow Jio HTTP
        # login checks. A refreshed vault/new owner request bypasses backoff.
        if (not force and validation_key() == getattr(self, "_mode_validation_key", None)
                and now_mono < getattr(self, "_mode_validation_after", 0.0)):
            return False

        def blocked(code):
            self._mode_switch_blocked = code
            self.mode_control.update_one(selector, {"$set": {
                "switch_blocked": code, "validated_at": datetime.now(timezone.utc),
            }})

        token = self.acquire_device_lease()
        if token is None:
            blocked("device_busy")
            return False

        def can_switch():
            reason = self._number_switch_block_reason(token)
            if reason is not None:
                blocked(reason)
                return False
            return True

        try:
            if not can_switch():
                return False
            standby=getattr(self,'_tv_standby',None)
            if standby is not None and self.number_backend()=='tv' and desired!='tv':
                try:
                    standby.close(self)
                except Exception:
                    raise WorkerError('tv_standby_held','TV standby exit requires review') from None
                if not can_switch():
                    return False
            # An ad-hoc CLI test may have a pending API update without an order
            # document. Protect that context in both switching directions.
            if desired == "web" or self._web_enabled():
                self._web_call("ensure_idle_context", require_auth=desired == "web")
            if desired == "adb":
                if not can_switch():
                    return False
                self._check_phone_preflight()
            if desired == "tv":
                # Fresh exact native screen/phone read under THIS switch's
                # lease, before persisting applied mode. A heartbeat is not it.
                from workers.jio_tv_order_lane import TvOrderLaneError
                try:
                    tv_lane().require_mode_ready(self)
                except TvOrderLaneError as error:
                    raise WorkerError(error.code, "TV screen qualification held") from None
            # Web/Phone preflight can outlive earlier queue/lease reads.
            if not can_switch():
                return False
            result = self.mode_control.update_one(selector, {
                "$set": {"applied_backend": desired, "applied_by_worker": self.config.worker_id,
                         "applied_at": datetime.now(timezone.utc)},
                "$unset": {"switch_blocked": ""},
            })
            if result.matched_count != 1:
                # The owner changed the request while validation was running.
                return False
            self._adopt_number_backend(desired)
            self._mode_switch_blocked = None
            self._active_web_session_expired = False
            self._mode_validation_key = None
            self.heartbeat("ready", force=True)
            logger.info("Jio number backend switched to %s at an idle boundary", desired)
            return True
        except WorkerError as exc:
            blocked(exc.code)
            self._mode_validation_key = validation_key()
            self._mode_validation_after = time.monotonic() + (300 if exc.code in {
                "web_session_missing", "web_session_invalid", "web_session_expired",
                "web_mode_unverified", "web_previous_update_pending", "web_otp_request_uncertain",
                "web_access_blocked",
            } else 30)
            return False
        finally:
            # If this process has lost/replaced its token, never release the
            # replacement. release_device_lease also fences the DB update.
            if not hasattr(self, "device_leases") or getattr(self, "_device_fencing_token", None) == token:
                self.release_device_lease()




    def _web_call(self, method: str, *args, **kwargs):
        from workers.jio_web_api import JioConnectionPool, JioWebApiClient, JioWebError, SessionVault
        try:
            vault = SessionVault(Path(self.config.web_session_path), self.config.encryption_key)
            with vault.locked():
                pool = getattr(self, "_web_connection_pool", None)
                if pool is None:
                    pool = self._web_connection_pool = JioConnectionPool()
                    atexit.register(pool.shutdown)
                with JioWebApiClient.from_vault(vault, transport=pool,
                                               otp_timeout=CUSTOMER_INPUT_BUDGET_SECONDS) as api:
                    return getattr(api, method)(*args, **kwargs)
        except JioWebError as exc:
            code = {"web_update_pending": "otp_not_verified",
                    "web_read_unavailable": "myjio_network_unavailable"}.get(exc.code, exc.code)
            raise WorkerError(code, str(exc)) from None

    def acquire_device_lease(self) -> int | None:
        """Return this process' fencing token, or None if another worker owns the phone."""
        self._require_focus_drain_clear()
        # ``device_leases`` is always configured by the real constructor.  A
        # small compatibility fallback keeps isolated unit workers (created
        # with ``object.__new__``) focused on queue selection rather than
        # requiring a Mongo fixture for the separate device-wide fence.
        if not hasattr(self, "device_leases"):
            self._device_fencing_token = 1
            return 1
        now = datetime.now(timezone.utc)
        lease_seconds = int(getattr(self.config, "device_lease_seconds", 600) or 600)
        device_id = str(getattr(self.config, "device_id", "jio-stb-default"))
        lease_until = now + timedelta(seconds=lease_seconds)
        current = self.device_leases.find_one({"_id": device_id})
        if current is not None and "focus_drain_state" in current:
            raise WorkerError("app_screen_drain_unproved", "Owned screen cleanup requires factual drain proof")
        if current is not None and "tv_native_drain_state" in current:
            raise WorkerError("tv_native_drain_unproved", "Native TV resources have not proved cleanup")
        if current is None:
            try:
                self.device_leases.insert_one({
                    "_id": device_id,
                    "owner": self.config.worker_id,
                    "fencing_token": 1,
                    "lease_until": lease_until,
                    "updated_at": now,
                })
                self._device_fencing_token = 1
                return 1
            except DuplicateKeyError:
                current = self.device_leases.find_one({"_id": device_id})

        if current is not None and "tv_native_drain_state" in current:
            raise WorkerError("tv_native_drain_unproved", "Native TV resources have not proved cleanup")

        if current and current.get("owner") == self.config.worker_id:
            renewed = self.device_leases.find_one_and_update(
                {
                    "_id": device_id,
                    "owner": self.config.worker_id,
                    "fencing_token": current.get("fencing_token", 1),
                    "focus_drain_state": {"$exists": False},
                    "tv_native_drain_state": {"$exists": False},
                },
                {"$set": {"lease_until": lease_until, "updated_at": now}},
                return_document=ReturnDocument.AFTER,
            )
            if renewed:
                token = int(renewed.get("fencing_token") or 1)
                self._device_fencing_token = token
                return token
            return None

        current_until = current.get("lease_until") if current else None
        if isinstance(current_until, datetime) and current_until.tzinfo is None:
            current_until = current_until.replace(tzinfo=timezone.utc)
        if isinstance(current_until, datetime) and current_until > now:
            return None

        taken = self.device_leases.find_one_and_update(
            {
                "_id": device_id,
                "focus_drain_state": {"$exists": False},
                "tv_native_drain_state": {"$exists": False},
                "$or": [
                    {"lease_until": {"$lte": now}},
                    {"lease_until": None},
                    {"lease_until": {"$exists": False}},
                ],
            },
            {
                "$set": {
                    "owner": self.config.worker_id,
                    "lease_until": lease_until,
                    "updated_at": now,
                },
                "$inc": {"fencing_token": 1},
            },
            return_document=ReturnDocument.AFTER,
        )
        if not taken:
            return None
        token = int(taken.get("fencing_token") or 1)
        self._device_fencing_token = token
        return token


    def refresh_device_lease(self) -> None:
        if getattr(self, "_device_fencing_token", None) is None or not hasattr(
            self, "device_leases"
        ):
            return
        now = datetime.now(timezone.utc)
        lease_seconds = int(getattr(self.config, "device_lease_seconds", 600) or 600)
        device_id = str(getattr(self.config, "device_id", "jio-stb-default"))
        self.device_leases.update_one(
            {
                "_id": device_id,
                "owner": self.config.worker_id,
                "fencing_token": self._device_fencing_token,
            },
            {"$set": {
                "lease_until": now + timedelta(seconds=lease_seconds),
                "updated_at": now,
            }},
        )

    def release_device_lease(self) -> None:
        """Release this process' device fence after a bounded action finishes."""
        if (getattr(self, "_app_focus_undrained", None) is not None
                or getattr(self,"_obs_capture_undrained",None) is not None
                or getattr(self,"_tv_native_undrained",None) is not None):
            return  # Unknown owned descendants are never an idle handoff.
        token = getattr(self, "_device_fencing_token", None)
        if token is None or not hasattr(self, "device_leases"):
            return
        now = datetime.now(timezone.utc)
        device_id = str(getattr(self.config, "device_id", "jio-stb-default"))
        result = self.device_leases.update_one(
            {
                "_id": device_id,
                "owner": self.config.worker_id,
                "fencing_token": token,
                "focus_drain_state": {"$exists": False},
                "tv_native_drain_state": {"$exists": False},
            },
            {
                "$set": {"lease_until": now, "updated_at": now},
                "$unset": {"owner": ""},
            },
        )
        if result.acknowledged is True and result.matched_count == 1:
            self._device_fencing_token = None


    def _tv_lane_pending(self, *, reconcile: bool = False) -> bool:
        """Optional same-journal barrier; unknown history is never an idle phone."""
        journal = getattr(self, "_tv_journal", None)
        if journal is None:
            return False
        try:
            from workers.jio_tv_activation_intent import TvActivationIntent
            from workers.jio_tv_input_journal import TvInputJournal

            device_id = getattr(self.config, "device_id", None)
            if (not isinstance(journal, TvInputJournal) or journal._jobs is not self.jobs
                    or journal._leases is not self.device_leases
                    or type(device_id) is not str or not device_id):
                raise ValueError
            # Reuse the existing no-TTL/unique-lane contract, including drift
            # checks. Construction here does not create a journal or a grant.
            TvActivationIntent(journal, guard=lambda: None)
            query = {"device_id": device_id, "state": "intent"}
            pending = journal._intents.find_one(query)
            if (reconcile is True and not self.config.dry_run and type(pending) is dict
                    and pending.get("action") == "activate_app"
                    and "completion_receipt" in pending):
                current = self.jobs.find_one({"_id": pending.get("job_id")})
                if type(current) is dict and current.get("state") in {"completed", "delivered"}:
                    # Exact retained-drain facts only. No factory, input,
                    # replacement owner, lease or raw payload is reconstructed.
                    self._recover_tv_activation(current)
                    pending = journal._intents.find_one(query)
            return pending is not None
        except Exception:  # noqa: BLE001 -- invalid storage/configuration holds the lane.
            raise WorkerError("tv_history_held", "TV history requires factual recovery") from None

    def _require_legacy_tv_lane_clear(self) -> None:
        self._require_focus_drain_clear()
        self._require_native_tv_drain_clear()
        if self._tv_lane_pending():
            raise WorkerError("tv_history_held", "Unresolved TV history blocks legacy input")


    def heartbeat(
        self,
        state: str = "online",
        error_code: str | None = None,
        *,
        force: bool = False,
    ) -> None:
        """Publish a secret-free worker health record for the admin panel."""
        monotonic_now = time.monotonic()
        if (
            not force
            and not error_code
            and monotonic_now - self._last_heartbeat_monotonic < 30
        ):
            return
        now = datetime.now(timezone.utc)
        tv_hold_code = "tv_history_held"
        try:
            self._require_native_tv_drain_clear()
            tv_held = self._tv_lane_pending()
        except WorkerError as error:
            tv_held = True
            if error.code == "tv_native_drain_unproved":
                tv_hold_code = error.code
        if tv_held:
            state, error_code = "held", tv_hold_code
        # Publishing an ADB/preflight failure must not issue another ADB
        # boot-ID read and crash before the recovery loop can start.
        stb_ready = False
        if not tv_held and not error_code and not self._web_enabled():
            try:
                stb_ready = self._application_list_ready()
            except WorkerError as exc:
                self._app_list_ready_until_monotonic = 0.0
                self._durable_app_list_loaded = False
                error_code = exc.code
                if state in {"online", "ready"}:
                    state = "degraded"
                logger.warning("Worker readiness check deferred after %s", exc.code)
        fields = {
            "state": state,
            "number_backend": self.number_backend(),
            "device_id": getattr(self.config, "device_id", None),
            "owner_login_capability": 1,
            "mode_switch_blocked": getattr(self, "_mode_switch_blocked", None),
            "last_seen_at": now,
            "dry_run": self.config.dry_run,
            "stb_clear_data_enabled": self.config.stb_clear_data_enabled,
            "profile_acknowledged": self.config.live_profile_ack == VERIFIED_STB_PROFILE,
            "phone_serial_last4": self.config.phone_serial[-4:],
            "configured_apps": self.config.configured_apps(),
            "stb_app_list_ready": stb_ready,
            "myjio_mobile_entry_ready": not tv_held and bool(
                getattr(self, "_myjio_mobile_entry_ready", False)
            ),
            "updated_at": now,
        }
        if error_code:
            fields["last_error_code"] = error_code
        update = {
            "$set": fields,
            "$setOnInsert": {"created_at": now},
        }
        if not error_code:
            update["$unset"] = {"last_error_code": ""}
        self.status.update_one(
            {"_id": self.config.worker_id},
            update,
            upsert=True,
        )
        if not tv_held:
            self.refresh_device_lease()
        self._last_heartbeat_monotonic = monotonic_now

    def decrypt(self, ciphertext: str) -> str:
        try:
            return self.fernet.decrypt(ciphertext.encode("ascii")).decode("utf-8")
        except (InvalidToken, ValueError, UnicodeError) as exc:
            raise WorkerError("secret_decryption_failed", "Encrypted job secret is invalid") from exc

    def preflight(self) -> None:
        self._require_legacy_tv_lane_clear()
        self.client.admin.command("ping")
        self.refresh_number_backend(force=True)
        self._require_legacy_tv_lane_clear()
        if self._web_enabled():
            self._web_call("check_session")
            self.heartbeat("ready", force=True)
            logger.info("Web number-flow preflight passed for worker %s", self.config.worker_id)
            return
        self._check_phone_preflight()
        self.heartbeat("ready", force=True)
        logger.info("Preflight passed for worker %s", self.config.worker_id)

    def _check_phone_preflight(self) -> None:
        self._require_legacy_tv_lane_clear()
        state = self.device.run("get-state")
        if state != "device":
            raise WorkerError("phone_not_ready", "Configured phone is not authorized in ADB")
        self.device.require_unlocked()
        packages = self.device.shell("pm", "list", "packages")
        for package in (MYJIO_PACKAGE, JIOHOME_PACKAGE):
            if f"package:{package}" not in packages:
                raise WorkerError("package_missing", f"Required Android package is missing: {package}")
        self.device.ensure_bluetooth_enabled()

    def _probe_phone_readiness(self) -> None:
        """Read-only idle transport check; no stale ready while unplugged."""
        self._require_legacy_tv_lane_clear()
        self.device.recover_transport()  # get-state and lock read only, no USB reset.
        if self.device.shell('settings','get','global','bluetooth_on',timeout=10).strip()!='1':
            raise WorkerError('bluetooth_disabled','Phone connected, but Bluetooth is not enabled')

    @staticmethod
    def _ui_contains_mobile(root: ET.Element, mobile: str) -> bool:
        """Require the full target mobile, not only its last four digits."""
        for node in root.iter("node"):
            label = " ".join(filter(None, (
                node.attrib.get("text"), node.attrib.get("content-desc"),
            )))
            digits = re.sub(r"\D", "", label)
            if len(digits) >= 10 and digits[-10:] == mobile:
                return True
        return False

    @staticmethod
    def _mobile_entry_has_current_number(
        root: ET.Element, mobile: str
    ) -> bool:
        """Match MyJio's labelled current number, never the editable input."""
        visible_text = JioWorker._ui_text(root)
        if "current number" not in visible_text:
            return False
        for node in root.iter("node"):
            if node.attrib.get("class") == "android.widget.EditText":
                continue
            label = " ".join(filter(None, (
                node.attrib.get("text"), node.attrib.get("content-desc"),
            )))
            digits = re.sub(r"\D", "", label)
            if len(digits) >= 10 and digits[-10:] == mobile:
                return True
        return False

    @staticmethod
    def _ui_text(root: ET.Element) -> str:
        return " ".join(
            " ".join(filter(None, (
                node.attrib.get("text"), node.attrib.get("content-desc"),
            )))
            for node in root.iter("node")
        ).casefold()

    @staticmethod
    def _provider_otp_limit_visible(root: ET.Element) -> bool:
        """Recognize an explicit MyJio OTP cooldown, never infer one from silence."""
        text = JioWorker._ui_text(root)
        return any(marker in text for marker in (
            "otp limit", "resend limit", "too many otp", "too many attempts",
            "maximum otp", "otp request limit", "cannot send more otp", "can't send more otp",
        )) and ("otp" in text or "resend" in text or "too many attempts" in text)

    @staticmethod
    def _provider_otp_cooldown_visible(root: ET.Element) -> bool:
        text = JioWorker._ui_text(root)
        return "resend otp in " in text or "resend code in " in text

    @staticmethod
    def _provider_request_failure(root: ET.Element) -> str | None:
        """Only a visible provider rejection authorizes another Generate tap."""
        if JioWorker._provider_otp_limit_visible(root):
            return "provider_otp_limit"
        text = JioWorker._ui_text(root)
        if "unable to process your request" in text or "unable to process your required" in text:
            return "provider_request_unavailable"
        if "something went wrong" in text:
            return "provider_request_failed"
        if JioWorker._provider_otp_cooldown_visible(root):
            return "provider_otp_cooldown"
        return None

    @classmethod
    def _otp_destination_matches(cls, root: ET.Element, mobile: str) -> bool:
        """Match the sent-to recipient, not the old registered-number header.

        MyJio may show only three trailing digits plus visible prefix digits.
        Preserve all ten masked positions and check every visible digit; a
        bare three-digit suffix or digits typed into an OTP cell are not proof.
        """
        if re.fullmatch(r"[6-9][0-9]{9}", mobile) is None:
            return False
        labels = []
        for node in root.iter("node"):
            if any(child.attrib.get("class") == "android.widget.EditText"
                   for child in node.iter("node")):
                continue
            for attribute in ("text", "content-desc"):
                label = node.attrib.get(attribute, "").strip()
                if label and (not labels or label != labels[-1]):
                    labels.append(label)
        sent_marker = re.compile(
            r"\b(?:otp\s+(?:has\s+been\s+)?sent|"
            r"sent\s+(?:a\s+)?(?:6[\s-]*digit\s+)?otp\s+(?:to|on))\b",
            re.IGNORECASE,
        )
        phone_marker = re.compile(
            r"(?<![\w+*\u2022\u25cf])"
            r"(\+?[0-9*\u2022\u25cf](?:[\s-]*[0-9*\u2022\u25cf]){2,11})"
            r"(?![\w*\u2022\u25cf])"
        )
        matches = []
        for index, label in enumerate(labels):
            sent = sent_marker.search(label)
            if sent is None:
                continue
            destination = label[sent.end():]
            token = phone_marker.search(destination)
            # The heading and recipient are separate TextViews in some builds.
            # Only the immediately following label belongs to this heading;
            # scanning the whole tree could match the OLD header or a timer.
            if token is None and index + 1 < len(labels):
                destination = labels[index + 1]
                token = phone_marker.fullmatch(destination)
            if token is None:
                continue
            phone = re.sub(r"[\s-]", "", token.group(1))
            if phone.startswith("+"):
                if not phone.startswith("+91") or len(phone) != 13:
                    matches.append(False)
                    continue
                phone = phone[3:]
            elif len(phone) == 12 and phone.startswith("91"):
                phone = phone[2:]
            if len(phone) == 4 and phone.isascii() and phone.isdigit():
                # Preserve legacy explicit "mobile ending 1234" screens.
                ending = destination[:token.start()]
                matches.append(
                    re.search(r"\bending(?:\s+in)?\s*[:\-]?\s*$", ending, re.IGNORECASE)
                    is not None and phone == mobile[-4:]
                )
                continue
            if len(phone) != 10:
                matches.append(False)
                continue
            visible_tail = re.search(r"[0-9]+$", phone)
            tail_length = len(visible_tail.group()) if visible_tail is not None else 0
            enough_evidence = tail_length >= 4 or (
                tail_length == 3 and phone[0] in "6789"
            )
            matches.append(enough_evidence and all(
                shown in "*\u2022\u25cf" or shown == actual
                for shown, actual in zip(phone, mobile)
            ))
        return bool(matches) and all(matches)

    @classmethod
    def _confirmed_otp_page(cls, root: ET.Element, mobile: str) -> bool:
        """An enabled Generate tap alone is not proof that Jio accepted it."""
        if ("generate otp" in cls._ui_text(root)
                or cls._verification_screen_state(root, mobile) != "otp_entry"
                or not cls._otp_editors(root)
                or cls._provider_request_failure(root) not in {None, "provider_otp_cooldown"}):
            return False
        return cls._otp_destination_matches(root, mobile)

    def _observe_otp_request(
        self, mobile: str, timeout: float = 8.0, *, stale_failure_code: str | None = None,
    ) -> str:
        """Observe the first authoritative response; never retry an ambiguous tap."""
        deadline = time.monotonic() + max(timeout, 0.0)
        fresh_response_seen = False
        while True:
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            failure = self._provider_request_failure(root)
            stale_failure = (
                failure in PROVIDER_REQUEST_RETRY_CODES
                and failure == stale_failure_code and not fresh_response_seen
            )
            if failure is not None and failure != "provider_otp_cooldown" and not stale_failure:
                raise WorkerError(failure, "MyJio explicitly rejected the OTP request")
            if failure is None:
                fresh_response_seen = True
            if (self._confirmed_otp_page(root, mobile)
                    and failure in {None, "provider_otp_cooldown"}):
                return OTP_REQUESTED
            if failure == "provider_otp_cooldown":
                raise WorkerError(failure, "MyJio requires a wait before requesting another OTP")
            if time.monotonic() >= deadline:
                if stale_failure:
                    raise WorkerError(failure, "MyJio still shows the request rejection after retry")
                return OTP_REQUEST_UNCONFIRMED
            time.sleep(min(0.04, max(deadline - time.monotonic(), 0.0)))

    @staticmethod
    def _myjio_network_error_visible(root: ET.Element) -> bool:
        text = JioWorker._ui_text(root)
        return any(marker in text for marker in (
            "our system is not working", "our systems are not working",
            "our system isn't working", "our system isn't responding",
            "our systems aren't responding", "something went wrong",
            "unable to connect", "no internet connection",
            "server error", "network error",
        ))

    def _recover_myjio_network_screen(self, root: ET.Element) -> ET.Element:
        """Retry a known error once, then bounded process restart without data loss."""
        if not self._myjio_network_error_visible(root):
            return root
        if self.device.dismiss_myjio_interruption():
            time.sleep(1)
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        if self._myjio_network_error_visible(root):
            if self._restart_stuck_myjio_startup():
                root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            if self._myjio_network_error_visible(root):
                raise WorkerError(
                    "myjio_network_unavailable",
                    "MyJio still shows a network/server error after safe recovery",
                )
        return root

    def _resend_on_verified_otp_page(
        self, mobile: str, before_submit: Callable[[], None] | None,
    ) -> str | None:
        """Resend in place only when the existing OTP page names this mobile."""
        self._ensure_myjio_foreground()
        root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        failure = self._provider_request_failure(root)
        if failure in PROVIDER_REQUEST_RETRY_CODES:
            raise WorkerError(
                failure,
                "MyJio rejected the OTP request; no resend was submitted",
            )
        if failure == "provider_otp_limit":
            raise WorkerError(
                "provider_otp_limit",
                "MyJio says the OTP resend limit has been reached. Please wait before requesting another code.",
            )
        if failure == "provider_otp_cooldown":
            raise WorkerError(
                "provider_otp_cooldown",
                "MyJio requires a short wait before the next OTP resend.",
            )
        screen_text = self._ui_text(root)
        has_otp_editor = (
            bool(self._otp_editors(root))
            and "otp" in screen_text and "generate otp" not in screen_text
        )
        if not has_otp_editor:
            return None
        # A stale OTP page may belong to another customer. Match only the
        # sent-to recipient, including MyJio's three-digit masked variant.
        destination_visible = self._otp_destination_matches(root, mobile)
        if not destination_visible:
            raise WorkerError(
                "otp_resend_destination_unconfirmed",
                "MyJio did not show which mobile would receive the fresh OTP",
            )
        resend = next(
            (node for node in root.iter("node")
             if self._node_label(node) in {"resend otp", "resend code", "resend"}),
            None,
        )
        if resend is None or resend.attrib.get("enabled", "true") == "false":
            raise WorkerError(
                "provider_otp_cooldown",
                "MyJio has not enabled OTP resend yet. Please wait for its cooldown.",
            )
        if before_submit is not None:
            before_submit()
        self._tap_myjio_node(resend, fallback=(540, 1360), root=root)
        # The submission checkpoint prevents a second tap after a restart.
        # A positive MyJio limit response is authoritative even if the tap
        # itself succeeded; never claim that a fresh OTP was delivered.
        try:
            return self._observe_otp_request(mobile)
        except WorkerError as exc:
            if exc.code == "provider_otp_limit":
                return OTP_PROVIDER_LIMIT
            raise

    def _ensure_myjio_foreground(self, timeout: float = 5.0) -> None:
        """Safely resume MyJio without touching the unrelated foreground app."""
        if self.device.foreground_package() == MYJIO_PACKAGE:
            return
        self.device.resume_package(MYJIO_PACKAGE)
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            foreground = self.device.foreground_package()
            if foreground == MYJIO_PACKAGE:
                return
            if (
                foreground in PERMISSION_CONTROLLER_PACKAGES
                and self.device.dismiss_permission_for(MYJIO_PACKAGE)
            ):
                continue
            if time.monotonic() >= deadline:
                raise WorkerError(
                    "myjio_foreground_interrupted",
                    "A different app interrupted MyJio and it could not be resumed",
                )
            time.sleep(0.5)

    def _restart_stuck_myjio_startup(self) -> bool:
        """Boundedly restart a stuck MyJio splash/error page without clearing data."""
        now = time.monotonic()
        retry_after = float(getattr(
            self, "_next_myjio_startup_restart_monotonic", 0.0
        ) or 0.0)
        if retry_after > now:
            return False
        if self.device.foreground_package() != MYJIO_PACKAGE:
            return False
        # A persistent MyJio/backend outage must not produce a rapid visible
        # restart loop. One safe app-process restart is allowed every three
        # minutes; login/session data is untouched.
        self._next_myjio_startup_restart_monotonic = now + 180
        logger.warning(
            "MyJio dashboard stayed unavailable; performing one safe app restart"
        )
        self.device.launch_package(MYJIO_PACKAGE)
        time.sleep(5)
        return True

    @staticmethod
    def _verification_screen_state(root: ET.Element, mobile: str) -> str:
        labels = [
            " ".join(filter(None, (
                node.attrib.get("text"), node.attrib.get("content-desc"),
            )))
            for node in root.iter("node")
        ]
        normalized = " ".join(labels).casefold()
        confirmation_layout = (
            "personal information" in normalized
            or "fiber settings" in normalized
        )
        mobile_visible = any(
            mobile[-4:] in re.sub(r"\D", "", label)
            for label in labels
        )
        if mobile_visible and confirmation_layout:
            return "verified"
        if any(marker in normalized for marker in ("invalid or expired", "incorrect or expired", "invalid/expired")):
            return "not_accepted"
        if any(marker in normalized for marker in ("otp expired", "otp has expired", "otp is expired", "otp_expired")):
            return "expired"
        rejected_markers = (
            "invalid otp",
            "incorrect otp",
            "otp is invalid",
            "wrong otp",
            "not the otp we sent",
            "enter a valid otp",
            "enter valid otp",
        )
        if any(marker in normalized for marker in rejected_markers):
            return "rejected"
        has_editable_field = any(
            node.attrib.get("class") == "android.widget.EditText"
            for node in root.iter("node")
        )
        otp_markers = (
            "enter otp",
            "verify otp",
            "verify mobile number",
            "verification otp",
            "otp sent",
            "otp has been sent",
            "resend otp",
            "one time password",
        )
        if has_editable_field and any(
            marker in normalized for marker in otp_markers
        ):
            return "otp_entry"
        return "unknown"

    @staticmethod
    def _otp_editors(root: ET.Element) -> list[ET.Element]:
        editors = [
            node for node in root.iter("node")
            if node.attrib.get("class") == "android.widget.EditText"
            and node.attrib.get("enabled", "true") != "false"
        ]
        # Compose's accessibility traversal need not match the visual order.
        # All six numeric cells share a row; their actual bounds decide input.
        if len(editors) > 1 and all(AdbDevice._bounds_center(
            editor.attrib.get("bounds", ""),
        ) is not None for editor in editors):
            editors.sort(key=lambda editor: tuple(reversed(AdbDevice._bounds_center(
                editor.attrib.get("bounds", ""),
            ))))
        return editors

    @classmethod
    def _visible_otp_digits(cls, root: ET.Element) -> str | None:
        """Return readable OTP input, or None if Android masks its contents."""
        editors = cls._otp_editors(root)
        if not editors:
            return None
        values = [node.attrib.get("text", "") for node in editors]
        if any("•" in value or "*" in value for value in values):
            return None
        if any(re.search(r"[A-Za-z]", value) for value in values):
            return None
        return "".join(re.sub(r"\D", "", value) for value in values)

    @staticmethod
    def _otp_editor_end_point(editor: ET.Element) -> tuple[int, int] | None:
        values = [int(value) for value in re.findall(r"\d+", editor.attrib.get("bounds", ""))]
        if len(values) != 4:
            return None
        left, top, right, bottom = values
        if right <= left or bottom <= top:
            return None
        return right - min(8, max((right - left) // 8, 1)), (top + bottom) // 2

    def _clear_otp_editors(self, root: ET.Element, *, before_input=None) -> ET.Element:
        """Clear every visible OTP cell before a correction can be submitted."""
        editors = self._otp_editors(root)
        if not editors:
            raise WorkerError(
                "myjio_verification_session_unavailable",
                "MyJio OTP input field is not available",
            )
        centers = [self._otp_editor_end_point(editor) for editor in reversed(editors)]
        if any(center is None for center in centers):
            raise WorkerError("myjio_verification_session_unavailable", "MyJio OTP input field is not available")
        fast_cleared = False
        if bool(getattr(getattr(self, "config", None), "experimental_fast_mode", False)):
            from workers.jio_experimental_speed import run_fast_clear

            fast_cleared = run_fast_clear(
                self.device, centers, expected_package=MYJIO_PACKAGE, before_input=before_input,
            )
        if fast_cleared:
            cleared = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            fresh_editors = self._otp_editors(cleared)
            visible = self._visible_otp_digits(cleared)
            if (len(fresh_editors) != len(editors)
                    or self._verification_screen_state(cleared, "") not in {"otp_entry", "rejected"}
                    or "generate otp" in self._ui_text(cleared)
                    or visible is None):
                raise WorkerError("otp_field_not_cleared", "MyJio OTP screen/input changed after clearing")
            if visible == "":
                return cleared
            # A completed native Select All may be ignored by a Compose cell.
            # Keep the original bounded clear as a verified fallback. Never
            # inject a replacement over remaining/unknown input.
            editors = fresh_editors
            centers = [self._otp_editor_end_point(editor) for editor in reversed(editors)]
            if any(center is None for center in centers):
                raise WorkerError("otp_field_not_cleared", "MyJio OTP input bounds changed after clearing")
        if hasattr(self.device, "clear_otp_cells"):
            self.device.clear_otp_cells(
                centers, expected_package=MYJIO_PACKAGE, before_input=before_input,
            )
        else:
            for center in centers:
                if before_input is not None:
                    before_input()
                self.device.tap(*center, expected_package=MYJIO_PACKAGE)
                if before_input is not None:
                    before_input()
                self.device.clear_focused_text(
                    max_characters=6 if len(editors) == 1 else 1,
                    expected_package=MYJIO_PACKAGE,
                )
        cleared = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        visible = self._visible_otp_digits(cleared)
        if visible and hasattr(self.device, "clear_focused_text_from_start"):
            # A verified full clear is mandatory even if MOVE_END was ignored.
            remaining_editors = self._otp_editors(cleared)
            for editor in reversed(remaining_editors):
                center = self._otp_editor_end_point(editor)
                if center is None:
                    raise WorkerError("otp_field_not_cleared", "MyJio OTP input could not be cleared")
                if before_input is not None:
                    before_input()
                self.device.tap(*center, expected_package=MYJIO_PACKAGE)
                if before_input is not None:
                    before_input()
                self.device.clear_focused_text_from_start(
                    max_characters=6 if len(remaining_editors) == 1 else 1,
                    expected_package=MYJIO_PACKAGE,
                )
            cleared = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        if self._visible_otp_digits(cleared) != "":
            raise WorkerError(
                "otp_field_not_cleared",
                "MyJio did not confirm an empty OTP field; no new code was entered",
            )
        return cleared

    def _wait_for_otp_verdict(
        self, mobile: str, timeout: float = 8.0, *,
        stale_rejection_possible: bool = False,
        fresh_state_seen: bool = False,
    ) -> tuple[str, ET.Element]:
        """Check as soon as MyJio responds, without a fixed eight-second sleep."""
        deadline = time.monotonic() + timeout
        while True:
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            state = self._verification_screen_state(root, mobile)
            if state in {"verified", "expired", "not_accepted"}:
                return state, root
            if state != "rejected":
                fresh_state_seen = True
            if state == "rejected" and (
                not stale_rejection_possible or fresh_state_seen
            ):
                return state, root
            if time.monotonic() >= deadline:
                return ("unknown" if state == "rejected" else state), root
            time.sleep(min(0.07, max(deadline - time.monotonic(), 0.0)))

    @staticmethod
    def _node_label(node: ET.Element) -> str:
        label = (
            node.attrib.get("text")
            or node.attrib.get("content-desc")
            or ""
        ).strip().casefold()
        for suffix in (" option", " heading", " button"):
            if label.endswith(suffix):
                return label[: -len(suffix)].strip()
        return label

    def _tap_myjio_node(
        self, node: ET.Element, *, fallback: tuple[int, int],
        root: ET.Element | None = None,
    ) -> None:
        center = AdbDevice._bounds_center(node.attrib.get("bounds", ""))
        if center is not None and node.attrib.get("clickable") != "true":
            # Compose commonly exposes the visible label as a non-clickable
            # child of the real card/button. Tap the smallest clickable node
            # containing that label instead of relying on a stale coordinate.
            if root is None:
                try:
                    root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
                except WorkerError:
                    root = None
            containing: list[tuple[int, tuple[int, int]]] = []
            if root is not None:
                for candidate in root.iter("node"):
                    if candidate.attrib.get("clickable") != "true":
                        continue
                    values = [
                        int(value)
                        for value in re.findall(
                            r"\d+", candidate.attrib.get("bounds", "")
                        )
                    ]
                    if len(values) != 4:
                        continue
                    left, top, right, bottom = values
                    if left <= center[0] <= right and top <= center[1] <= bottom:
                        area = max(right - left, 1) * max(bottom - top, 1)
                        containing.append(
                            (area, ((left + right) // 2, (top + bottom) // 2))
                        )
            if containing:
                center = min(containing, key=lambda item: item[0])[1]
        if center is None:
            self.device.tap_reference(
                *fallback, expected_package=MYJIO_PACKAGE
            )
            return
        self.device.tap(*center, expected_package=MYJIO_PACKAGE)

    def _wait_for_mobile_entry(self, timeout: float = 12.0) -> ET.Element | None:
        """Return the registered-number editor only when its safe controls exist."""
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            self._ensure_myjio_foreground(timeout=min(max(deadline - time.monotonic(), 0), 5.0))
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            root = self._recover_myjio_network_screen(root)
            text = self._ui_text(root)
            has_edit = any(
                node.attrib.get("class") == "android.widget.EditText"
                for node in root.iter("node")
            )
            if has_edit and "generate otp" in text:
                return root
            if self.device.dismiss_myjio_interruption():
                continue
            if time.monotonic() >= deadline:
                return None
            time.sleep(0.5)

    def _wait_for_generate_otp(
        self, mobile: str, timeout: float = 4.0, *, reuse_provider_retry: bool = False,
    ) -> tuple[ET.Element, ET.Element]:
        """Require all ten digits and an enabled Generate OTP control."""
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            root = (
                self.device.dump_generate_ui()
                if isinstance(self.device, AdbDevice)
                else self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            )
            # A known failed Generate request must retry this verified editor,
            # not force-stop MyJio and replay Home/Fiber navigation.
            if not reuse_provider_retry:
                root = self._recover_myjio_network_screen(root)
            if self._provider_otp_limit_visible(root):
                raise WorkerError(
                    "provider_otp_limit",
                    "MyJio says its OTP request limit/cooldown is active. Please wait before requesting another code.",
                )
            if self._provider_otp_cooldown_visible(root):
                raise WorkerError(
                    "provider_otp_cooldown",
                    "MyJio requires a short wait before the next OTP request.",
                )
            mobile_ready = False
            for node in root.iter("node"):
                if node.attrib.get("class") != "android.widget.EditText":
                    continue
                digits = re.sub(
                    r"\D",
                    "",
                    node.attrib.get("text")
                    or node.attrib.get("content-desc")
                    or "",
                )
                if digits == mobile or digits == f"91{mobile}":
                    mobile_ready = True
                    break
            generate = next(
                (
                    node
                    for node in root.iter("node")
                    if self._node_label(node) == "generate otp"
                    and node.attrib.get("enabled") == "true"
                    and self._node_has_visible_bounds(node)
                ),
                None,
            )
            if mobile_ready and generate is not None:
                return root, generate
            if time.monotonic() >= deadline:
                raise WorkerError(
                    "mobile_input_not_ready",
                    "MyJio did not confirm all ten mobile digits",
                )
            time.sleep(
                GENERATE_OTP_FAST_DELAY_SECONDS
                if bool(getattr(getattr(self, "config", None), "experimental_fast_mode", False))
                else 0.04
            )

    @staticmethod
    def _node_has_visible_bounds(node: ET.Element) -> bool:
        """Do not submit Generate using an absent/empty reference fallback."""
        match = re.fullmatch(r"\[(\d+),(\d+)\]\[(\d+),(\d+)\]", node.attrib.get("bounds", ""))
        if match is None:
            return False
        left, top, right, bottom = map(int, match.groups())
        return right > left and bottom > top

    @staticmethod
    def _mobile_edit_node(root: ET.Element) -> ET.Element | None:
        return next(
            (node for node in root.iter("node")
             if node.attrib.get("class") == "android.widget.EditText"),
            None,
        )

    @staticmethod
    def _mobile_edit_digits(edit: ET.Element | None) -> str:
        if edit is None:
            return ""
        return re.sub(
            r"\D", "", edit.attrib.get("text")
            or edit.attrib.get("content-desc") or "",
        )

    def _focus_mobile_edit_at_end(self, edit: ET.Element | None) -> None:
        # Compose may ignore MOVE_END and leave a centre-tapped cursor in the
        # middle of the old number. Tap inside the right edge first so all
        # ten old digits are behind the cursor before the bounded delete.
        values = [int(value) for value in re.findall(
            r"\d+", edit.attrib.get("bounds", "") if edit is not None else "",
        )]
        if len(values) == 4:
            left, top, right, bottom = values
            if right > left and bottom > top:
                inset = min(16, max((right - left) // 20, 1))
                self.device.tap(
                    right - inset, (top + bottom) // 2,
                    expected_package=MYJIO_PACKAGE,
                )
                return
        self.device.tap_reference(900, 930, expected_package=MYJIO_PACKAGE)

    def _clear_mobile_edit(
        self, root: ET.Element, *, before_input=None,
    ) -> ET.Element:
        """Confirm a full clear before replacing an existing number."""
        edit = self._mobile_edit_node(root)
        if edit is None:
            raise WorkerError("unexpected_phone_screen", "MyJio mobile editor disappeared")
        if bool(getattr(getattr(self, "config", None), "experimental_fast_mode", False)):
            from workers.jio_experimental_speed import run_fast_clear

            center = self._otp_editor_end_point(edit)
            if center is None:
                raise WorkerError("unexpected_phone_screen", "MyJio mobile editor bounds are unavailable")
            fast_cleared = run_fast_clear(
                self.device, [center], expected_package=MYJIO_PACKAGE, before_input=before_input,
            )
            if fast_cleared:
                cleared = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
                cleared_edit = self._mobile_edit_node(cleared)
                if "generate otp" not in self._ui_text(cleared) or cleared_edit is None:
                    raise WorkerError("unexpected_phone_screen", "MyJio mobile editor disappeared")
                if not self._mobile_edit_digits(cleared_edit):
                    return cleared
                root, edit = cleared, cleared_edit
            if before_input is not None:
                before_input()
            self._focus_mobile_edit_at_end(edit)
        count = min(max(len(self._mobile_edit_digits(edit)), 10), 20)
        if before_input is not None:
            before_input()
        self.device.clear_focused_text(
            max_characters=count, expected_package=MYJIO_PACKAGE,
        )
        cleared = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        cleared_edit = self._mobile_edit_node(cleared)
        if "generate otp" not in self._ui_text(cleared) or cleared_edit is None:
            raise WorkerError("unexpected_phone_screen", "MyJio mobile editor disappeared")
        if self._mobile_edit_digits(cleared_edit):
            # One bounded alternate clear covers Compose builds that ignore
            # MOVE_END. Never enter the new number over any surviving digits.
            if before_input is not None:
                before_input()
            self._focus_mobile_edit_at_end(cleared_edit)
            if before_input is not None:
                before_input()
            self.device.clear_focused_text_from_start(
                max_characters=min(max(len(self._mobile_edit_digits(cleared_edit)), 10), 20),
                expected_package=MYJIO_PACKAGE,
            )
            cleared = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            cleared_edit = self._mobile_edit_node(cleared)
        if (cleared_edit is None or "generate otp" not in self._ui_text(cleared)
                or self._mobile_edit_digits(cleared_edit)):
            raise WorkerError(
                "mobile_field_not_cleared",
                "MyJio did not clear the previous mobile; no replacement was entered",
            )
        return cleared


    def _wait_for_warm_mobile_checkpoint(self, timeout: float = 4.0) -> ET.Element | None:
        """Observe one Back transition without waiting for a cold dashboard."""
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            text = self._ui_text(root)
            if ("generate otp" in text and self._mobile_edit_node(root) is not None
                    or "personal information" in text
                    and "registered mobile number" in text):
                return root
            if time.monotonic() >= deadline:
                return None
            time.sleep(min(0.04, max(deadline - time.monotonic(), 0.0)))

    def _open_mobile_entry(
        self, mobile: str | None = None, *, warm_only: bool = False, before_navigation=None,
    ) -> tuple[str | None, ET.Element]:
        """Reuse a verified warm page before taking the calibrated cold route."""
        self.device.require_unlocked()
        self._myjio_mobile_entry_ready = False
        self._prepared_mobile_entry_root = None
        # Preserve MyJio's current task and loading progress. Force-stopping on
        # every bounded retry caused the app to visibly reopen several times
        # and could keep a slow dashboard in a permanent restart loop.
        if self.device.foreground_package() != MYJIO_PACKAGE:
            if warm_only:
                raise WorkerError("unexpected_phone_screen", "MyJio warm number screen is not foreground")
            if before_navigation is not None:
                before_navigation()
            self.device.resume_package(MYJIO_PACKAGE)

        # A completed number change normally leaves MyJio at Personal
        # information. Reopening its existing Registered mobile number card
        # is much faster than backing all the way to Home. Only use this
        # shortcut when a fresh accessibility tree shows both page markers;
        # an OTP/error/unknown page continues through the existing safe path.
        recent_root = getattr(self, "_recent_myjio_root", None)
        self._recent_myjio_root = None
        if hasattr(self.device, "dump_ui"):
            try:
                warm_root = (
                    recent_root[1]
                    if recent_root is not None
                    and time.monotonic() - recent_root[0] < 5
                    and self.device.foreground_package() == MYJIO_PACKAGE
                    else self.device.dump_ui(expected_package=MYJIO_PACKAGE)
                )
            except WorkerError:
                warm_root = None
            if warm_root is not None:
                if (not warm_only and isinstance(self.device, AdbDevice)
                        and self.device.dismiss_myjio_promotional_banner(
                            root=warm_root, before_dispatch=before_navigation)):
                    warm_root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
                if not warm_only:
                    warm_root = self._recover_myjio_network_screen(warm_root)
                warm_text = self._ui_text(warm_root)
                # An owner may stop a job while the phone is waiting for that
                # customer's OTP. Return to the number editor once before the
                # slower dashboard route; never submit/resend the old OTP.
                if (
                    "otp" in warm_text
                    and "generate otp" not in warm_text
                    and any(node.attrib.get("class") == "android.widget.EditText"
                            for node in warm_root.iter("node"))
                ):
                    back = next(
                        (node for node in warm_root.iter("node")
                         if self._node_label(node) in {"back", "navigate up", "up"}
                         and AdbDevice._bounds_center(node.attrib.get("bounds", ""))
                         is not None), None,
                    )
                    if back is not None:
                        # The header arrow navigates once even with an OTP
                        # keyboard open; Android Back can merely hide the IME.
                        if before_navigation is not None:
                            before_navigation()
                        self._tap_myjio_node(back, fallback=(70, 100), root=warm_root)
                        ready_root = self._wait_for_warm_mobile_checkpoint(timeout=4)
                    else:
                        self.device.require_foreground(MYJIO_PACKAGE)
                        keyboard_visible = getattr(self.device, "soft_keyboard_visible", None)
                        if callable(keyboard_visible) and keyboard_visible():
                            # Without an accessible header, Android Back first
                            # closes the IME. Observe the page again before the
                            # navigation Back, never replay the cold route just
                            # because the OTP keyboard consumed the first one.
                            if before_navigation is not None:
                                before_navigation()
                            self.device.shell("input", "keyevent", "4")
                            self.device.require_foreground(MYJIO_PACKAGE)
                            revealed = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
                            revealed_text = self._ui_text(revealed)
                            if not (
                                "otp" in revealed_text and "generate otp" not in revealed_text
                                and self._mobile_edit_node(revealed) is not None
                            ):
                                # A concurrent app transition may already have
                                # left OTP. Do not Back out of the safe editor.
                                if ("generate otp" in revealed_text and self._mobile_edit_node(revealed) is not None
                                        or "personal information" in revealed_text
                                        and "registered mobile number" in revealed_text):
                                    warm_root = revealed
                                    warm_text = revealed_text
                                else:
                                    raise WorkerError("unexpected_phone_screen", "MyJio OTP page changed while closing the keyboard")
                        # Only navigate if the fresh page still is OTP. A
                        # hidden-keyboard path retains the original one Back.
                        if "otp" in warm_text and "generate otp" not in warm_text:
                            if before_navigation is not None:
                                before_navigation()
                            self.device.shell("input", "keyevent", "4")
                        ready_root = self._wait_for_warm_mobile_checkpoint(timeout=4)
                    if ready_root is not None:
                        warm_root = ready_root
                        warm_text = self._ui_text(warm_root)
                        if "generate otp" in warm_text:
                            logger.info("Reused MyJio number editor after abandoned OTP page")
                            return None, ready_root
                    # Back may have dismissed the keyboard or a dialog only.
                    # Fall through to the existing screen-verified safe route.
                if (
                    "generate otp" in warm_text
                    and any(node.attrib.get("class") == "android.widget.EditText"
                            for node in warm_root.iter("node"))
                ):
                    return None, warm_root
                if (
                    "personal information" in warm_text
                    and "registered mobile number" in warm_text
                ):
                    registered = next(
                        (node for node in warm_root.iter("node")
                         if self._node_label(node) == "registered mobile number"),
                        None,
                    )
                    if registered is not None:
                        if before_navigation is not None:
                            before_navigation()
                        self._tap_myjio_node(
                            registered, fallback=(320, 410), root=warm_root
                        )
                        ready_root = self._wait_for_mobile_entry(timeout=12)
                        if ready_root is not None:
                            logger.info("Reused MyJio Personal information checkpoint")
                            return None, ready_root
                        raise WorkerError(
                            "unexpected_phone_screen",
                            "MyJio registered mobile editor did not open",
                        )

        if warm_only:
            raise WorkerError("unexpected_phone_screen", "MyJio did not expose a safe warm number editor")

        # Reuse the correct Fiber profile when it is already open. The generic
        # dashboard avatar opens the selected mobile account, so the full path
        # must begin with the Home (Fiber & AirFiber) card instead.
        fiber_settings = self._wait_for_myjio_text(
            "Fiber settings", timeout=1.5
        )
        if fiber_settings is None:
            home = self._wait_for_myjio_text("Home", timeout=10)
            # A previous interrupted attempt may have left MyJio one or more
            # safe levels below its dashboard. Walk back only while MyJio
            # exposes its own Back button; never restart the app.
            back_steps = 0
            while home is None and back_steps < 4:
                back = self._wait_for_myjio_text(
                    "Back button", timeout=0.8
                )
                if back is None:
                    break
                self.device.require_foreground(MYJIO_PACKAGE)
                self.device.shell("input", "keyevent", "4")
                back_steps += 1
                time.sleep(1)
                home = self._wait_for_myjio_text("Home", timeout=3)
            if home is None:
                home = self._wait_for_myjio_text("Home", timeout=20)
            if home is None and self._restart_stuck_myjio_startup():
                home = self._wait_for_myjio_text("Home", timeout=30)
            if home is None:
                raise WorkerError(
                    "unexpected_phone_screen", "MyJio dashboard did not open"
                )
            self._tap_myjio_node(home, fallback=(790, 1035))
            profile = self._wait_for_myjio_text("Profile", timeout=20)
            if profile is None:
                raise WorkerError(
                    "unexpected_phone_screen",
                    "MyJio Home/Fiber account did not open",
                )
            self._tap_myjio_node(profile, fallback=(975, 205))
            fiber_settings = self._wait_for_myjio_text(
                "Fiber settings", timeout=15
            )
        if fiber_settings is None:
            raise WorkerError(
                "unexpected_phone_screen", "MyJio Profile did not open"
            )
        # Reuse an already registered mobile before opening the editor.  The
        # warm fast path intentionally skips this scan and lets MyJio return
        # its explicit same-number result instead.
        if mobile:
            profile_root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            if self._ui_contains_mobile(profile_root, mobile):
                return MOBILE_ALREADY_REGISTERED, profile_root
        self._tap_myjio_node(fiber_settings, fallback=(310, 750))

        personal = self._wait_for_myjio_text(
            "Personal information", timeout=15
        )
        if personal is None:
            raise WorkerError(
                "unexpected_phone_screen", "MyJio Fiber settings did not open"
            )
        self._tap_myjio_node(personal, fallback=(375, 760))

        registered = self._wait_for_myjio_text(
            "Registered mobile number", timeout=15
        )
        if registered is None:
            raise WorkerError(
                "unexpected_phone_screen",
                "MyJio Personal information did not open",
            )
        self._tap_myjio_node(registered, fallback=(320, 410))
        root = self._wait_for_mobile_entry(timeout=12)
        if root is None:
            raise WorkerError(
                "unexpected_phone_screen",
                "MyJio registered mobile editor did not open",
            )
        return None, root


    def prepare_myjio_mobile_entry(self) -> None:
        """Park the dedicated phone at the safe number-entry screen."""
        if self._web_enabled():
            return
        _outcome, root = self._open_mobile_entry()
        self._myjio_mobile_entry_ready = True
        self._prepared_mobile_entry_root = root

    def _consume_ready_mobile_entry(self) -> ET.Element | None:
        was_prepared = bool(
            getattr(self, "_myjio_mobile_entry_ready", False)
        )
        prepared_root = getattr(self, "_prepared_mobile_entry_root", None)
        self._myjio_mobile_entry_ready = False
        self._prepared_mobile_entry_root = None
        self._recent_myjio_root = None
        try:
            self.device.require_unlocked()
            if self.device.foreground_package() != MYJIO_PACKAGE:
                return None
            if was_prepared and prepared_root is not None:
                # The dedicated automation handset has remained parked at the
                # exact editor captured during standby. Reuse that tree once;
                # the fresh post-input scan below still validates all 10
                # digits and the enabled Generate OTP control.
                return prepared_root
            if was_prepared and prepared_root is None:
                return self._wait_for_mobile_entry(timeout=1.5)
            # One fresh tree is enough to distinguish a parked editor from a
            # Personal information or OTP page. Keep the non-editor snapshot
            # for the immediate warm-route decision; dumping the same slow
            # Android hierarchy twice adds avoidable order-start latency.
            if not hasattr(self.device, "dump_ui"):
                return self._wait_for_mobile_entry(
                    timeout=1.5 if was_prepared else 0.8
                )
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            text = self._ui_text(root)
            if "generate otp" in text and any(
                node.attrib.get("class") == "android.widget.EditText"
                for node in root.iter("node")
            ):
                return root
            self._recent_myjio_root = (time.monotonic(), root)
            return None
        except WorkerError:
            return None

    def request_otp(
        self, mobile: str, before_submit=None, *, allow_current_otp_resend: bool = False,
        before_input=None, reuse_provider_retry: bool = False, web_request_id: str | None = None,
        before_generate=None,
    ) -> str:
        if not re.fullmatch(r"[6-9]\d{9}", mobile):
            raise WorkerError("invalid_mobile", "Job mobile number is invalid")
        if self._web_enabled():
            original_submit=before_submit
            if before_generate is not None:
                def before_submit():
                    before_generate()
                    if original_submit is not None:return original_submit()
            return self._web_call(
                "request_otp", mobile, before_submit=before_submit,
                before_input=before_input, allow_current_otp_resend=allow_current_otp_resend,
                request_id=web_request_id,
            )
        started_at = time.monotonic()
        if before_input is not None:
            before_input()
        if allow_current_otp_resend:
            if before_generate is not None:
                before_generate()
                before_generate=None  # The following OTP-page read is fresh.
            in_place = self._resend_on_verified_otp_page(mobile, before_submit)
            if in_place is not None:
                logger.info("Jio OTP resend reused the verified current OTP page")
                return in_place
        root = self._consume_ready_mobile_entry()
        if root is None:
            outcome, root = self._open_mobile_entry(mobile, before_navigation=before_input)
            if outcome == MOBILE_ALREADY_REGISTERED:
                return outcome
        # Some MyJio builds silently keep Generate OTP inactive when the new
        # number equals the labelled current number. Detect that safe state
        # before editing or submitting, so the order can continue directly
        # to its TV activation without a pointless OTP request.
        if self._mobile_entry_has_current_number(root, mobile):
            if before_input is not None:
                before_input()
            return MOBILE_ALREADY_REGISTERED
        if (reuse_provider_retry
                and self._mobile_edit_digits(self._mobile_edit_node(root)) in {mobile, f"91{mobile}"}
                and "generate otp" in self._ui_text(root)):
            generate_root, generate_otp = self._wait_for_generate_otp(
                mobile, reuse_provider_retry=True,
            )
            if before_generate is not None:
                before_generate()
                if before_input is not None:before_input()
                generate_root,generate_otp=self._wait_for_generate_otp(mobile,reuse_provider_retry=True)
            if before_submit is not None:
                before_submit()
            self._tap_myjio_node(generate_otp, fallback=(540, 1360), root=generate_root)
            logger.info("Retried Generate OTP on the unchanged verified mobile editor")
            return self._observe_otp_request(
                mobile, stale_failure_code=self._provider_request_failure(generate_root),
            )
        entry_ready_at = time.monotonic()
        edit = self._mobile_edit_node(root)
        if edit is None or "generate otp" not in self._ui_text(root):
            raise WorkerError("unexpected_phone_screen", "MyJio mobile editor is not confirmed")
        if before_input is not None:
            before_input()
        current_digits = self._mobile_edit_digits(edit)
        if not (current_digits and bool(getattr(getattr(self, "config", None), "experimental_fast_mode", False))):
            self._focus_mobile_edit_at_end(edit)
        # Most standby editors are empty. Sending twelve Android DELETE
        # keyevents in that case costs several seconds before Generate OTP
        # can even become enabled. A fresh post-input tree still verifies the
        # entire number; if a cached empty tree was stale, retry once with a
        # full clear before touching the provider button.
        if current_digits:
            root = self._clear_mobile_edit(root, before_input=before_input)
        if before_input is not None:
            before_input()
        self.device.type_digits(mobile, expected_package=MYJIO_PACKAGE)
        if bool(getattr(getattr(self, "config", None), "experimental_fast_mode", False)):
            time.sleep(GENERATE_OTP_FAST_DELAY_SECONDS)
        # Use the fresh enabled button bounds directly. Hiding the keyboard
        # first cost another ADB round trip and sometimes navigated away from
        # the number page; the post-tap background check below catches a
        # provider error without slowing the initial customer prompt.
        input_ready_at = time.monotonic()
        try:
            generate_root, generate_otp = self._wait_for_generate_otp(mobile)
        except WorkerError as exc:
            if current_digits or exc.code != "mobile_input_not_ready":
                raise
            # The standby snapshot claimed the editor was blank but another
            # input reached it first. Confirm the current editor and ownership
            # before refocusing; the cached coordinates may no longer be valid.
            if before_input is not None:
                before_input()
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            edit = self._mobile_edit_node(root)
            if edit is None or "generate otp" not in self._ui_text(root):
                raise WorkerError("unexpected_phone_screen", "MyJio mobile editor is not confirmed")
            if before_input is not None:
                before_input()
            self._focus_mobile_edit_at_end(edit)
            root = self._clear_mobile_edit(root, before_input=before_input)
            if before_input is not None:
                before_input()
            self.device.type_digits(mobile, expected_package=MYJIO_PACKAGE)
            if bool(getattr(getattr(self, "config", None), "experimental_fast_mode", False)):
                time.sleep(GENERATE_OTP_FAST_DELAY_SECONDS)
            generate_root, generate_otp = self._wait_for_generate_otp(mobile)
        button_ready_at = time.monotonic()
        if before_generate is not None:
            before_generate()
            if before_input is not None:before_input()
            # OBS startup may have taken time. Do not submit from old phone
            # coordinates/number evidence after joining the parallel lane.
            generate_root,generate_otp=self._wait_for_generate_otp(mobile)
        if before_submit is not None:
            before_submit()
        self._tap_myjio_node(
            generate_otp, fallback=(540, 1360), root=generate_root
        )
        logger.info(
            "Jio OTP request timing: entry=%.3fs input=%.3fs button=%.3fs submit=%.3fs",
            entry_ready_at - started_at,
            input_ready_at - entry_ready_at,
            button_ready_at - input_ready_at,
            time.monotonic() - button_ready_at,
        )
        # Wait only for screen evidence, not a fixed sleep. A provider error
        # toast must win over stale OTP widgets so Telegram never says "sent"
        # when Jio rejected Generate OTP.
        return self._observe_otp_request(mobile)


    def _wait_for_myjio_text(
        self, *labels: str, timeout: float = 15.0
    ) -> ET.Element | None:
        """Wait for MyJio content while clearing only recognised blockers."""
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            remaining = max(deadline - time.monotonic(), 0.0)
            self._ensure_myjio_foreground(timeout=min(remaining, 5.0))
            node = self.device.find_text(
                *labels, expected_package=MYJIO_PACKAGE
            )
            if node is not None:
                return node
            if self.device.dismiss_myjio_interruption():
                continue
            if time.monotonic() >= deadline:
                return None
            time.sleep(1)

    def verify_otp(
        self,
        mobile: str,
        otp: str,
        *,
        before_submit=None,
        after_submit=None,
        submitted_before: bool = False,
        input_completed_before: bool = False,
        before_input=None,
        on_rejection=None,
        force_clear_before_input: bool = False,
        web_request_id: str | None = None,
        customer_deadline_accepted: bool = False,
    ) -> None:
        started_at = time.monotonic()
        if not re.fullmatch(r"\d{6}", otp):
            raise WorkerError("invalid_otp", "Jio OTP must contain six digits")
        if self._web_enabled():
            self._web_call(
                "verify_otp", mobile, otp, before_submit=before_submit,
                before_input=before_input, after_submit=after_submit,
                on_rejection=on_rejection, submitted_before=submitted_before,
                request_id=web_request_id,
                **({"customer_deadline_accepted": True} if customer_deadline_accepted is True else {}),
            )
            return
        self.device.require_unlocked()
        if before_input is not None:
            before_input()
        self._ensure_myjio_foreground()
        root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        root = self._recover_myjio_network_screen(root)
        screen_state = self._verification_screen_state(root, mobile)
        if screen_state == "verified":
            return
        if screen_state in {"expired", "not_accepted"}:
            raise WorkerError("provider_otp_expired" if screen_state == "expired" else "provider_otp_not_accepted",
                              "MyJio explicitly rejected this OTP request; no new OTP was sent")
        if screen_state == "rejected" and input_completed_before:
            if on_rejection is not None:
                on_rejection()
            try:
                self._clear_otp_editors(root, before_input=before_input)
            except WorkerError as exc:
                logger.warning("Could not pre-clear rejected OTP: %s", exc.code)
            raise WorkerError(
                "customer_otp_rejected",
                "MyJio rejected the customer OTP",
            )
        # Once Android accepted the six input digits, do not submit them again
        # merely because another app covered MyJio or its response was slow.
        if input_completed_before:
            raise WorkerError(
                "otp_not_verified",
                "MyJio has not shown the final mobile confirmation yet",
            )
        if screen_state not in {"otp_entry", "rejected"}:
            raise WorkerError(
                "myjio_verification_session_unavailable",
                "MyJio did not restore the active OTP screen",
            )
        # A rejected OTP leaves focus on the Verify control in the current
        # MyJio build. ADB text input then succeeds as a command but never
        # reaches the OTP editor, causing the stale rejection banner to be
        # counted again. Explicitly focus the editable field for every initial
        # and corrected OTP before clearing or typing anything.
        editors = self._otp_editors(root)
        otp_input = editors[0] if editors else None
        input_center = (
            AdbDevice._bounds_center(otp_input.attrib.get("bounds", ""))
            if otp_input is not None
            else None
        )
        if input_center is None:
            raise WorkerError(
                "myjio_verification_session_unavailable",
                "MyJio OTP input field is not available",
            )
        # On some builds the six boxes are separate EditTexts; on others the
        # cursor remains at the first character of a single Compose field.
        # A correction must start from an observed empty input, never from
        # the rejected digits left on screen.
        replacing_previous = (
            force_clear_before_input or screen_state == "rejected"
            or self._visible_otp_digits(root) != ""
        )
        if replacing_previous:
            root = self._clear_otp_editors(root, before_input=before_input)
            if self._visible_otp_digits(root) != "":
                raise WorkerError("otp_field_not_cleared", "MyJio did not confirm an empty OTP field")
            editors = self._otp_editors(root)
        else:
            if before_input is not None:
                before_input()
            self.device.tap(*input_center, expected_package=MYJIO_PACKAGE)
        if before_submit is not None and not submitted_before:
            before_submit()
        entered_after_input = None
        if len(editors) > 1:
            if len(editors) != len(otp):
                raise WorkerError(
                    "otp_input_incomplete", "MyJio OTP boxes changed; no code was submitted"
                )
            centers = [AdbDevice._bounds_center(editor.attrib.get("bounds", "")) for editor in editors]
            if any(center is None for center in centers):
                raise WorkerError(
                    "otp_input_incomplete", "MyJio OTP box is not available"
                )
            # Android's text injector sends key events for the entire string
            # in one process. On MyJio builds that advance focus between OTP
            # boxes, this avoids twelve slow tap/text process launches.
            # Inspect a fresh tree before falling back to cell-by-cell entry.
            if before_input is not None:
                before_input()
            self.device.type_digits(otp, expected_package=MYJIO_PACKAGE)
            fast_entered = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
            fast_state = self._verification_screen_state(fast_entered, mobile)
            fast_visible = self._visible_otp_digits(fast_entered)
            if fast_state in {"otp_entry", "rejected"} and fast_visible != otp:
                logger.info("MyJio did not auto-advance all OTP boxes; using verified fallback")
                cleared = self._clear_otp_editors(fast_entered, before_input=before_input)
                retry_editors = self._otp_editors(cleared)
                if len(retry_editors) != len(otp):
                    raise WorkerError(
                        "otp_input_incomplete", "MyJio OTP boxes changed during retry"
                    )
                retry_centers = [
                    AdbDevice._bounds_center(editor.attrib.get("bounds", ""))
                    for editor in retry_editors
                ]
                if any(center is None for center in retry_centers):
                    raise WorkerError(
                        "otp_input_incomplete", "MyJio OTP box is not available"
                    )
                if hasattr(self.device, "type_otp_cells"):
                    self.device.type_otp_cells(
                        otp, retry_centers, expected_package=MYJIO_PACKAGE,
                        before_input=before_input,
                    )
                else:
                    for center, digit in zip(retry_centers, otp):
                        if before_input is not None:
                            before_input()
                        self.device.tap(*center, expected_package=MYJIO_PACKAGE)
                        if before_input is not None:
                            before_input()
                        self.device.type_digits(digit, expected_package=MYJIO_PACKAGE)
            else:
                # This fresh tree already verified the one-shot input. A
                # second immediate uiautomator dump added seconds but no new
                # safety signal; the verdict poll still observes the result.
                entered_after_input = fast_entered
        else:
            if before_input is not None:
                before_input()
            self.device.type_digits(otp, expected_package=MYJIO_PACKAGE)
        entered = entered_after_input
        if entered is None:
            entered = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        visible = self._visible_otp_digits(entered)
        entered_state = self._verification_screen_state(entered, mobile)
        if entered_state in {"expired", "not_accepted"}:
            if after_submit is not None:
                after_submit()
            raise WorkerError("provider_otp_expired" if entered_state == "expired" else "provider_otp_not_accepted",
                              "MyJio rejected this OTP request; no new OTP was sent")
        if entered_state != "verified" and visible != otp:
            raise WorkerError(
                "otp_input_incomplete", "MyJio did not accept all six OTP digits",
            )
        fresh_state_seen = entered_state != "rejected"
        if after_submit is not None:
            after_submit()
        if entered_state == "verified":
            return
        input_done_at = time.monotonic()
        screen_state, root = self._wait_for_otp_verdict(
            mobile,
            stale_rejection_possible=screen_state == "rejected",
            fresh_state_seen=fresh_state_seen,
        )
        logger.info(
            "Jio OTP verification timing: input=%.1fs verdict=%.1fs state=%s",
            input_done_at - started_at, time.monotonic() - input_done_at,
            screen_state,
        )
        if screen_state == "verified":
            return
        if screen_state in {"expired", "not_accepted"}:
            raise WorkerError("provider_otp_expired" if screen_state == "expired" else "provider_otp_not_accepted",
                              "MyJio rejected this OTP request; no new OTP was sent")
        if screen_state == "rejected":
            if on_rejection is not None:
                on_rejection()
            try:
                self._clear_otp_editors(root, before_input=before_input)
            except WorkerError as exc:
                logger.warning("Could not pre-clear rejected OTP: %s", exc.code)
            raise WorkerError(
                "customer_otp_rejected",
                "MyJio rejected the customer OTP",
            )
        raise WorkerError("otp_not_verified", "MyJio did not confirm the registered mobile change")

    def requeue_rejected_customer_otp(self, job: dict) -> None:
        """Count the rejected attempt once and consume a fenced correction slot."""
        original = self._owned_job_query(job, "ready_verify_otp")
        for field in ("otp_generation", "mobile_ciphertext", "otp_ciphertext"):
            original[field] = job[field] if field in job else {"$exists": False}
        for field in ("otp_rejection_event_key", "otp_rejection_generation"):
            if field in job:
                original[field] = job[field]
        if "lease_until" in job:
            original["lease_until"] = {"$type": "date", "$gt": datetime.now(timezone.utc)}
        # A customer can save the one correction slot between our read and
        # write. Compare its complete snapshot, then reread on a lost CAS;
        # never erase a newly received code merely because our read was older.
        for _attempt in range(4):
            current = self.jobs.find_one(original) if hasattr(self.jobs, "find_one") else dict(job)
            if current is None:
                return
            if ("customer_cancelled_at" in current
                    or current.get("customer_cancel_refund_pending") is True):
                return
            now = datetime.now(timezone.utc)
            policy = rejection_policy(current, now=now,
                experimental_fast_mode=bool(getattr(self.config, "experimental_fast_mode", False)))
            state, fields, unset, note = policy.state, policy.fields, policy.unset, policy.note
            timely_correction, job_expires = policy.timely_correction, policy.job_expires_at
            query = dict(original)
            for field in (*OTP_CORRECTION_FIELDS, "otp_rejection_event_key", "otp_rejection_generation",
                          "otp_input_clear_pending", "invalid_otp_entries", "invalid_otp_entries_total",
                          "otp_hold_count", "otp_expires_at", "otp_request_confirmed", "job_expires_at"):
                query[field] = current[field] if field in current else {"$exists": False}
            query["customer_action_deadline_at"] = current.get("customer_action_deadline_at")
            query.update({"customer_cancelled_at": {"$exists": False},
                          "customer_cancel_refund_pending": {"$ne": True}})
            if "lease_until" in current:
                query["lease_until"] = {"$type": "date", "$gt": datetime.now(timezone.utc)}
            if state == "ready_verify_otp":
                query["$and"] = ([{"otp_expires_at": {"$gt": datetime.now(timezone.utc)}}]
                                 if not timely_correction else [])
                if job_expires is not None:
                    query["$and"].append({"job_expires_at": {"$gt": datetime.now(timezone.utc)}})
                if not query["$and"]:
                    del query["$and"]
            result = self.jobs.update_one(query, {"$set": fields, "$unset": unset,
                "$push": {"audit": {"state": state, "note": note, "at": now}}})
            if result.matched_count == 1 or not hasattr(self.jobs, "find_one"):
                self.heartbeat("ready" if state != "manual_review" else "degraded", force=True)
                return
        logger.warning("OTP correction transition deferred after concurrent order updates for %s", job["_id"])

    def defer_verify_interruption(
        self, job: dict, error: WorkerError
    ) -> None:
        """Keep the same encrypted OTP while MyJio safely recovers focus."""
        now = datetime.now(timezone.utc)
        expires_at = job.get("otp_expires_at")
        if isinstance(expires_at, datetime) and expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        expired = (isinstance(expires_at, datetime) and expires_at <= now
                   and not otp_submitted_in_time(job))
        if expired:
            if self._web_enabled() and isinstance(job.get("otp_verify_submit_started_at"), datetime):
                self.fail_job(job, "verify_otp", WorkerError(
                    "web_update_unconfirmed", "The web verification was submitted, but the new number is not confirmed. Check the Jio profile before another OTP request.",
                ))
                return
            self.wait_for_customer_resend(
                job,
                failure_code="otp_window_expired_during_recovery",
                note="The preserved OTP expired; waiting for customer-confirmed resend.",
            )
            logger.warning(
                "Job %s parked for customer-confirmed resend after %s",
                job["_id"],
                error.code,
            )
            return

        retry_seconds = int(
            getattr(self.config, "foreground_retry_seconds", 15) or 15
        )
        update = {
            "$set": {
                "state": "ready_verify_otp",
                "next_attempt_at": now + timedelta(seconds=retry_seconds),
                "failure_code": error.code,
                "failure_message": str(error)[:300],
                "updated_at": now,
            },
            "$inc": {"verify_recovery_attempts": 1},
            "$unset": {"lease_owner": "", "lease_until": ""},
            "$push": {"audit": {
                "state": "ready_verify_otp",
                "note": (
                    "MyJio was interrupted; preserved the same OTP and "
                    f"scheduled safe recovery ({error.code})."
                ),
                "at": now,
            }},
        }
        heartbeat_state = "recovering"

        self.jobs.update_one(
            {
                "_id": job["_id"],
                "state": "ready_verify_otp",
                "lease_owner": self.config.worker_id,
            },
            update,
        )
        self.heartbeat(heartbeat_state, error.code, force=True)
        logger.warning(
            "Job %s safely deferred after %s", job["_id"], error.code
        )

    def _ensure_jio_remote_ready(self) -> None:
        """Open the STB D-pad and recover a lost saved-device connection safely."""
        # The current JioHome Compose build exposes no remote_dpad resource.
        # Its internal shortcut is permission-protected even though its PUBLIC
        # launcher restores the Remote. Recognize the exact demonstrated public
        # control layout; never infer readiness from foreground alone.
        def visual_remote():
            from workers.jio_tv_remote_pixels import parse_remote_pixels
            try:
                began = time.monotonic()
                self.device.require_unlocked()
                self.device.require_foreground(JIOHOME_PACKAGE)
                if self.device.soft_keyboard_visible():
                    return False
                result = subprocess.run([self.config.adb_path, '-s', self.config.phone_serial,
                    'exec-out', 'screencap', '-p'], capture_output=True, timeout=5,
                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
                view = parse_remote_pixels(result.stdout, ime_visible=False) if result.returncode == 0 else None
                self.device.require_foreground(JIOHOME_PACKAGE)
                return (view is not None and view.page == 'remote'
                        and not self.device.soft_keyboard_visible() and time.monotonic() - began <= 5)
            except (WorkerError, OSError, subprocess.TimeoutExpired):
                return False
        if isinstance(self.device, AdbDevice) and visual_remote():
            return
        for launch_attempt in range(2):
            try:
                self.device.launch_activity(JIOHOME_REMOTE_ACTIVITY, action=JIOHOME_REMOTE_ACTION)
            except WorkerError as error:
                denied = str(error).casefold()
                if (error.code != 'adb_command_failed' or 'permission denial' not in denied
                        or 'securityexception' not in denied):
                    raise
                # Normal package launcher only: no grant/root/internal activity
                # guessing, retry of a denied shortcut or shell permission edit.
                self.device.resume_package(JIOHOME_PACKAGE)
                if isinstance(self.device, AdbDevice) and visual_remote():
                    return
                raise WorkerError('remote_not_ready', 'Public JioHome entry is not a verified Remote') from None
            deadline = time.monotonic() + 15
            retried_scan = False
            while time.monotonic() < deadline:
                try:
                    foreground = self.device.foreground_package()
                    if (
                        foreground in PERMISSION_CONTROLLER_PACKAGES
                        and self.device.dismiss_permission_for(JIOHOME_PACKAGE)
                    ):
                        continue
                    if foreground != JIOHOME_PACKAGE:
                        # A foreign app may temporarily cover the dedicated
                        # phone. Relaunch the explicit remote shortcut; never
                        # inspect or tap that foreign app's UI.
                        self.device.launch_activity(
                            JIOHOME_REMOTE_ACTIVITY,
                            action=JIOHOME_REMOTE_ACTION,
                        )
                        time.sleep(1)
                        continue
                    root = self.device.dump_ui(
                        expected_package=JIOHOME_PACKAGE
                    )
                except WorkerError as exc:
                    if exc.code not in {"ui_dump_invalid", "remote_not_ready"}:
                        raise
                    time.sleep(1)
                    continue
                if AdbDevice.has_resource(root, REMOTE_DPAD_RESOURCE_ID):
                    # Android can leave a keyboard over JioHome after the
                    # MyJio number/OTP editor. A visible D-pad node alone is
                    # insufficient: taps at its coordinates would hit the
                    # keyboard instead of the TV remote.
                    if hasattr(self.device, "soft_keyboard_visible") and self.device.soft_keyboard_visible():
                        self.device.hide_soft_keyboard_if_visible(
                            expected_package=JIOHOME_PACKAGE
                        )
                        if self.device.soft_keyboard_visible():
                            raise WorkerError(
                                "remote_keyboard_obscured",
                                "Phone keyboard still covers the JioHome remote",
                            )
                        root = self.device.dump_ui(expected_package=JIOHOME_PACKAGE)
                        if not AdbDevice.has_resource(root, REMOTE_DPAD_RESOURCE_ID):
                            continue
                    return
                if self.device.tap_known_android_permission(
                    root, expected_package=JIOHOME_PACKAGE
                ):
                    continue
                connection_labels = {"retry scan"}
                if self.config.stb_device_label:
                    connection_labels.add(self.config.stb_device_label.casefold())
                if any(
                    (node.attrib.get(field) or "").strip().casefold() in connection_labels
                    for node in root.iter("node") for field in ("text", "content-desc")
                ):
                    # Invalidate before any reconnect/picker tap. A timed-out
                    # tap may already have connected a rebooted/different STB.
                    self._invalidate_application_list_ready()
                if (
                    self.config.stb_device_label
                    and self.device.tap_exact_label_in_root(
                        root,
                        self.config.stb_device_label,
                        expected_package=JIOHOME_PACKAGE,
                    )
                ):
                    time.sleep(3)
                    continue
                if not retried_scan and self.device.tap_exact_label_in_root(
                    root,
                    "Retry scan",
                    expected_package=JIOHOME_PACKAGE,
                ):
                    retried_scan = True
                    time.sleep(3)
                    continue
                time.sleep(1)

            # JioHome can restore its unrelated JioPC mousepad. Restarting the
            # package and relaunching the explicit STB shortcut is a safe,
            # bounded recovery and does not send any TV command by itself.
            if launch_attempt == 0:
                self._invalidate_application_list_ready()
                self.device.shell("am", "force-stop", JIOHOME_PACKAGE)
                self.device.shell("svc", "bluetooth", "enable")
                time.sleep(2)
        raise WorkerError(
            "remote_not_ready",
            "JioHome could not reconnect to the configured STB D-pad",
        )


    def _tv_phone_boot_id(self) -> str:
        # Real AdbDevice always provides this. Isolated unit workers without
        # an ADB transport keep their existing no-device fixture behavior.
        reader = getattr(self.device, "boot_id", None) if hasattr(self, "device") else None
        return reader() if callable(reader) else ""

    def _application_list_ready(self, *, force_reload: bool = False) -> bool:
        ready_until = float(
            getattr(self, "_app_list_ready_until_monotonic", 0.0) or 0.0
        )
        local_ready = ready_until > time.monotonic()
        if local_ready and not force_reload:
            return True
        if not hasattr(self, "tv_checkpoints"):
            return local_ready
        if not force_reload and getattr(self, "_durable_app_list_loaded", True):
            return False
        if force_reload:
            self._app_list_ready_until_monotonic = 0.0
        self._durable_app_list_loaded = True
        device_id = str(getattr(self.config, "device_id", "jio-stb-default"))
        try:
            checkpoint = self.tv_checkpoints.find_one(
                {"_id": device_id}, {
                    "state": 1, "ready_until": 1, "position_schema": 1,
                    "persistent_ready": 1, "phone_boot_id": 1,
                }
            )
        except PyMongoError as exc:
            logger.warning("Could not restore TV list checkpoint: %s", type(exc).__name__)
            return False
        if not checkpoint or checkpoint.get("state") != "applications_list_top":
            return False
        ttl = int(getattr(self.config, "app_list_ready_ttl_seconds", 900))
        if (checkpoint.get("position_schema") == 2
                and checkpoint.get("phone_boot_id") != self._tv_phone_boot_id()):
            logger.info("TV list checkpoint discarded after phone boot identity changed")
            return False
        if (ttl == 0 and checkpoint.get("position_schema") == 2
                and checkpoint.get("persistent_ready") is True):
            self._app_list_ready_until_monotonic = float("inf")
            logger.info("Reused durable parked STB Applications-list checkpoint")
            return True
        # Do not silently promote an old/unknown marker into a permanent
        # trusted position. Legacy and opt-in positive TTLs remain bounded.
        expires_at = checkpoint.get("ready_until")
        if not isinstance(expires_at, datetime):
            return False
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        remaining = (expires_at - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            return False
        self._app_list_ready_until_monotonic = time.monotonic() + remaining
        logger.info("Reused recent durable STB Applications-list checkpoint")
        return True

    def _invalidate_application_list_ready(self) -> None:
        self._app_list_ready_until_monotonic = 0.0
        self._durable_app_list_loaded = True
        if not hasattr(self, "tv_checkpoints"):
            return
        device_id = str(getattr(self.config, "device_id", "jio-stb-default"))
        try:
            self.tv_checkpoints.update_one(
                {"_id": device_id},
                {"$set": {"state": "not_ready", "ready_until": datetime.now(timezone.utc)}},
            )
        except PyMongoError as exc:
            raise WorkerError(
                "tv_checkpoint_unavailable",
                "Could not invalidate the previous TV position before navigation",
            ) from exc

    def _invalidate_legacy_tv_context(self) -> None:
        """Consume legacy cached positions before an explicitly bound TV flow.

        TV MyJio and Phone/Web share the physical screen, not their readiness
        proofs. Clearing old memory is conservative, never a new ready marker.
        Durable Apps invalidation must be acknowledged before any TV input.
        """
        self._myjio_mobile_entry_ready = False
        self._prepared_mobile_entry_root = None
        self._recent_myjio_root = None
        self._invalidate_application_list_ready()

    def _mark_application_list_ready(self) -> None:
        ttl = int(getattr(self.config, "app_list_ready_ttl_seconds", 900))
        now = datetime.now(timezone.utc)
        boot_id = self._tv_phone_boot_id()
        if hasattr(self, "tv_checkpoints"):
            device_id = str(getattr(self.config, "device_id", "jio-stb-default"))
            try:
                self.tv_checkpoints.update_one(
                    {"_id": device_id},
                    {"$set": {
                        "state": "applications_list_top",
                        "position_schema": 2,
                        "persistent_ready": ttl == 0,
                        "phone_boot_id": boot_id,
                        "ready_until": now + timedelta(seconds=ttl) if ttl else None,
                        "updated_at": now,
                    }},
                    upsert=True,
                )
            except PyMongoError as exc:
                raise WorkerError(
                    "tv_checkpoint_unavailable",
                    "Could not save the verified TV list position",
                ) from exc
        self._durable_app_list_loaded = True
        self._app_list_ready_until_monotonic = time.monotonic() + ttl if ttl else float("inf")

    def _remote_rows(
        self, key: str, count: int, *, before_dispatch: Callable[[], bool] | None = None,
        scripted_only: bool = False,
    ) -> None:
        if before_dispatch is not None and not callable(before_dispatch):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        if type(scripted_only) is not bool:
            raise WorkerError("invalid_remote_sequence", "Invalid TV row transport policy")
        row_delay = int(getattr(self.config, "row_step_delay_ms", 10) or 10)
        guarded = {"before_dispatch": before_dispatch} if before_dispatch is not None else {}
        if scripted_only:
            guarded["scripted_only"] = True
        repeat = getattr(self.device, "remote_repeat", None)
        if callable(repeat):
            try:
                repeat(
                    key, count, expected_package=JIOHOME_PACKAGE, delay_ms=row_delay, **guarded,
                )
            except WorkerError as exc:
                if exc.code == "remote_rows_uncertain":
                    self._invalidate_application_list_ready()
                raise
            return
        if scripted_only:
            raise WorkerError("remote_script_required", "One finite TV traversal is required")
        for _ in range(count):
            self.device.remote_key(
                key, expected_package=JIOHOME_PACKAGE, delay_ms=row_delay, **guarded,
            )

    def _tv_key(self, step: str, *, before_dispatch: Callable[[], bool] | None = None) -> None:
        # Cold MyJio Home/Fiber/Profile pacing is intentionally unchanged.
        # This shorter delay applies only after the STB Applications list is
        # reached; explicit WAIT steps still control TV app transitions.
        delay = max(50, int(getattr(self.config, "tv_key_delay_ms", 62) or 62))
        guarded = {"before_dispatch": before_dispatch} if before_dispatch is not None else {}
        self.device.remote_key(
            step, expected_package=JIOHOME_PACKAGE, delay_ms=delay, **guarded,
        )

    def _move_application_list_to_top(self) -> None:
        # A saved marker/phone remote proves no current TV position. Never
        # flood UP to manufacture an anchor; the per-job reader owns movement.
        raise WorkerError('app_screen_unverified', 'Fresh TV screen navigation is required')


    def reset_parked_tv_checkpoint_if_idle(self) -> bool:
        """Forget a manually moved TV position without sending TV/phone input."""
        if self.acquire_device_lease() is None:
            return False
        try:
            if self.jobs.find_one(
                {"state": {"$in": list(LIVE_SESSION_STATES)}}, {"_id": 1}
            ) is not None:
                return False
            self._invalidate_application_list_ready()
            return True
        finally:
            self.release_device_lease()

    def prepare_application_list(self, *, app_focus=None) -> None:
        """Keep idle behavior; scoped Sony cold entry uses fresh top proof."""
        self._require_app_focus(app_focus)
        self._invalidate_application_list_ready()
        self.device.require_unlocked()
        self.device.shell("svc", "bluetooth", "enable")
        self._ensure_jio_remote_ready()
        self._navigate_tv_screen(app_focus)


    def _require_app_focus(self, navigator) -> None:
        from workers.jio_app_focus import AppFocusNavigator

        if type(navigator) is not AppFocusNavigator:
            raise WorkerError("app_screen_unavailable", "Qualified STB focused-label source is required")
        self._app_focus_call(navigator.require_binding,
            device_id=self.config.device_id, lease_owner=self.config.worker_id,
            fencing_token=getattr(self, "_device_fencing_token", None))

    @staticmethod
    def _app_focus_call(action, **kwargs):
        try:
            return action(**kwargs)
        except Exception:
            # Screen/source/account/lease failures cannot leak metadata or
            # enter the old ADB/STB retry set.
            raise WorkerError("app_screen_unverified", "STB focused-label verification held") from None

    def prepare_idle_standby(self) -> None:
        """Warm the phone only; idle/startup must not move an unobserved TV."""
        self._require_legacy_tv_lane_clear()
        self.prepare_myjio_mobile_entry()


    def prepare_post_completion_standby(self) -> None:
        """Park only while idle; queued or live orders take priority."""
        self._require_legacy_tv_lane_clear()
        def idle_and_owned() -> bool:
            if self.jobs.find_one(
                {"state": {"$in": list(LIVE_SESSION_STATES)}}, {"_id": 1},
            ) is not None:
                return False
            self._require_device_input_owned()
            return True

        self._myjio_mobile_entry_ready = False
        self._prepared_mobile_entry_root = None
        if not idle_and_owned():
            return
        started_at = time.monotonic()
        self._invalidate_application_list_ready()
        # Leave the actual TV row unchanged. The next order reads its current
        # screen; a warm marker never substitutes for that evidence.
        # The TV operation can take time; yield before starting the longer
        # phone warm-up if an order was queued in the meantime.
        if not idle_and_owned():
            return
        # MyJio standby is the latency-critical half. It never force-stops or
        # reopens JioHome, even when the TV checkpoint above is unavailable.
        tv_ready_at = time.monotonic()
        self.prepare_myjio_mobile_entry()
        logger.info(
            "Jio post-completion standby timing: TV=%.1fs MyJio=%.1fs",
            tv_ready_at - started_at, time.monotonic() - tv_ready_at,
        )


    def prepare_startup_standby_if_idle(self) -> bool:
        """Prepare once after startup, but never interrupt an active OTP session."""
        self._require_legacy_tv_lane_clear()
        if bool(getattr(self, "_startup_standby_attempted", False)):
            return False
        monotonic_now = time.monotonic()
        if float(getattr(
            self, "_next_startup_standby_attempt_monotonic", 0.0
        ) or 0.0) > monotonic_now:
            return False
        if self.config.dry_run:
            self._startup_standby_attempted = True
            return False
        active = self.jobs.find_one(
            {"state": {"$in": list(LIVE_SESSION_STATES)}}, {"_id": 1}
        )
        if active is not None:
            self._next_startup_standby_attempt_monotonic = (
                monotonic_now + max(int(getattr(self.config, "poll_seconds", 2) or 2), 1)
            )
            return False
        if self.acquire_device_lease() is None:
            self._next_startup_standby_attempt_monotonic = monotonic_now + 5
            return False
        try:
            self.prepare_idle_standby()
        except WorkerError as exc:
            self._myjio_mobile_entry_ready = False
            self._next_startup_standby_attempt_monotonic = (
                time.monotonic()
                + max(int(getattr(
                    self.config, "foreground_retry_seconds", 15
                ) or 15), 10)
            )
            self.heartbeat("degraded", exc.code, force=True)
            logger.warning("Startup standby preparation skipped after %s", exc.code)
            return False
        except Exception:
            self._myjio_mobile_entry_ready = False
            self._next_startup_standby_attempt_monotonic = (
                time.monotonic() + 30
            )
            self.heartbeat(
                "degraded", "unexpected_startup_standby_error", force=True
            )
            logger.exception("Unexpected startup standby preparation failure")
            return False
        else:
            self._startup_standby_attempted = True
            self._next_startup_standby_attempt_monotonic = 0.0
            self.heartbeat("ready", force=True)
            logger.info("Phone standby ready; TV position will be verified for each order")
            return True
        finally:
            # Standby is a bounded device action. Do not leave a ten-minute
            # stale fence behind if this process is later stopped while idle.
            self.release_device_lease()


    @staticmethod
    def _idle_cleanup_busy_filter(now: datetime) -> dict:
        return idle_cleanup_busy_filter(now)

    def _prepare_tv_idle_cleanup_if_idle(self) -> bool:
        """Opt-in terminal cleanup only; never clear the unavailable-order lane.

        The existing lease is retained throughout the finite owned runtime.
        Factory receives validated terminal metadata, not customer ciphertext or
        financial details. Uncertain/foreign state never falls back to Phone.
        """
        factory = getattr(self, "_tv_runtime_factory", None)
        token = getattr(self, "_device_fencing_token", None)
        if not callable(factory) or self.config.dry_run or token is None:
            return False
        try:
            from copy import deepcopy

            from utils.jio_owner_login import SOURCE, reserves_device
            from workers.jio_tv_idle_cleanup import TvCleanupReceipt, TvCleanupScope, _query
            from workers.jio_tv_request_handoff import _utc
            from workers.jio_tv_runtime import TvJobRuntime

            candidate = self.jobs.find_one({
                "number_backend": {"$eq": "tv", "$type": "string", "$not": {"$type": "array"}},
                "assigned_device_id": {"$eq": self.config.device_id, "$type": "string",
                                       "$not": {"$type": "array"}},
                "$or": [
                    {"otp_idle_cleanup_pending": True,
                     "state": {"$in": ["awaiting_customer_resend", "manual_review", "cancelled"]}},
                    {"state": "cancelled", "otp_request_confirmed": True,
                     "otp_idle_cleanup_pending": {"$exists": False}},
                ],
            }, sort=[("updated_at", 1)])
            if candidate is None:
                return False
            scope = TvCleanupScope.from_job(candidate, owner=self.config.worker_id, fencing_token=token)
            now = datetime.now(timezone.utc)
            lease = self.device_leases.find_one({"_id": scope._metadata["assigned_device_id"]})
            owner_logins = getattr(self, "owner_logins", None)
            recovery = (owner_logins.find_one({"_id": "default", "source": SOURCE,
                        "device_id": scope._metadata["assigned_device_id"]})
                        if owner_logins is not None else None)
            if (lease is None or lease.get("owner") != self.config.worker_id
                    or type(lease.get("fencing_token")) is not int
                    or lease["fencing_token"] != token
                    or _utc(lease.get("lease_until"), bson=True) <= now
                    or reserves_device(recovery, now=now)
                    or self.jobs.find_one(_query(scope._metadata), {"_id": 1}) is None
                    or self.jobs.find_one(self._idle_cleanup_busy_filter(now), {"_id": 1}) is not None):
                raise ValueError
            runtime = factory(self, deepcopy(scope._metadata))
            if not isinstance(runtime, TvJobRuntime):
                raise TypeError
            with runtime:
                if not runtime.uses(self.jobs, self.device_leases):
                    raise ValueError
                self._invalidate_legacy_tv_context()
                receipt = runtime.run_cleanup(scope._metadata, owner=self.config.worker_id,
                                              fencing_token=token)
                if not isinstance(receipt, TvCleanupReceipt) or receipt.state not in {"applied", "already_applied"}:
                    raise ValueError
            # Original controller alone owns blank proof and exact cleanup CAS.
            return True
        except Exception:  # noqa: BLE001 -- private terminal/provider errors cannot escape.
            raise WorkerError("tv_cleanup_held", "TV cleanup held; no legacy fallback") from None

    def prepare_expired_otp_standby_if_idle(self) -> bool:
        """Persistently clear an abandoned number, never a queued/live order."""
        if callable(getattr(self, "_tv_runtime_factory", None)) and self._prepare_tv_idle_cleanup_if_idle():
            return True
        self._require_legacy_tv_lane_clear()
        if self._web_enabled():
            return False
        if self.config.dry_run or time.monotonic() < float(getattr(
            self, "_next_expired_idle_cleanup_monotonic", 0.0,
        ) or 0.0):
            return False
        now = datetime.now(timezone.utc)
        candidate = self.jobs.find_one({
            "$or": [
                {"otp_idle_cleanup_pending": True,
                 "state": {"$in": ["awaiting_customer_resend", "manual_review", "cancelled"]}},
                # Older cancellation paths did not set the marker. A proven
                # old OTP can be parked once, under the same idle/device fence;
                # no financial/order state or completed cleanup is replayed.
                {"state": "cancelled", "otp_request_confirmed": True,
                 "otp_idle_cleanup_pending": {"$exists": False}},
            ],
        }, sort=[("updated_at", 1)])
        if candidate is None:
            return False
        _require_legacy_backend(candidate)
        snapshot_query = {
            "_id": candidate["_id"], "state": candidate["state"],
            "otp_generation": candidate.get("otp_generation"), "otp_idle_cleanup_pending": True,
            **_backend_snapshot(candidate),
        }
        if "otp_idle_cleanup_pending" not in candidate:
            snapshot_query.update({"otp_request_confirmed": True,
                                   "otp_idle_cleanup_pending": {"$exists": False}})

        def guard() -> None:
            self._require_device_input_owned()
            self._require_legacy_tv_lane_clear()
            if self.jobs.find_one(snapshot_query, {"_id": 1}) is None or self.jobs.find_one(
                self._idle_cleanup_busy_filter(datetime.now(timezone.utc)), {"_id": 1},
            ) is not None:
                raise WorkerError("job_state_changed", "A queued/live order prevents idle number clearing")
            self._require_legacy_tv_lane_clear()

        try:
            guard()
            # A known OTP header arrow/one Back is the entire navigation.
            # Do not replay Home/Fiber or touch an unrelated foreground app.
            _, root = self._open_mobile_entry(warm_only=True, before_navigation=guard)
            edit = self._mobile_edit_node(root)
            if edit is None:
                raise WorkerError("unexpected_phone_screen", "MyJio number editor was not confirmed")
            if self._mobile_edit_digits(edit):
                guard()
                self._focus_mobile_edit_at_end(edit)
                root = self._clear_mobile_edit(root, before_input=guard)
            guard()
            completed = self.jobs.update_one(snapshot_query, {"$set": {
                "otp_idle_cleanup_pending": False, "otp_idle_cleanup_done_at": now,
            }})
            if completed.matched_count != 1:
                return False
            self._myjio_mobile_entry_ready = True
            self._prepared_mobile_entry_root = root
            logger.info("Expired OTP job %s left a verified blank warm number editor", candidate["_id"])
            return True
        except WorkerError as exc:
            self._myjio_mobile_entry_ready = False
            self._next_expired_idle_cleanup_monotonic = time.monotonic() + 15
            logger.info("Expired OTP standby deferred after %s", exc.code)
            return False

    def _clear_and_open_legacy_screen_aware(self, target_app: str, *, clear_data: bool, open_app: bool, before_sensitive_step: Callable[[], None] | None=None, on_activation_step: Callable[[], None] | None=None, app_focus=None, app_focus_runtime=None) -> None:
        before_app_action = None
        if app_focus_runtime is not None:
            from workers.jio_app_focus_runtime import FocusJobRuntime
            if type(app_focus_runtime) is not FocusJobRuntime or app_focus_runtime._worker is not self or app_focus_runtime._navigator is not app_focus or (not app_focus_runtime._entered) or app_focus_runtime._closed:
                raise WorkerError('app_screen_unverified', 'STB focused-label verification held')
        phase_clock = app_focus_runtime.clock if app_focus_runtime is not None else time.monotonic
        if before_app_action is not None and (not callable(before_app_action)):
            raise WorkerError('app_action_unverified', 'TV app action is not verified')
        guarded_sony = target_app in TARGET_APP_LABELS
        if guarded_sony:
            self._require_app_focus(app_focus)
            self._app_focus_call(app_focus.require_target, target_app=target_app)
            if app_focus_runtime is None:
                phase_clock = app_focus._clock

        def tv_key(step: str) -> None:
            self._tv_key(step)

        def correct_sony_row(correction: str, after: float) -> None:
            for preparation in range(2):
                decision = None

                def extra_dispatch() -> bool:
                    nonlocal decision
                    if before_sensitive_step and app_focus_runtime is None:
                        before_sensitive_step()
                    result = self._app_focus_call(app_focus.before_correction, key=correction, after=after)
                    if result is False:
                        decision = 'already_target'
                        raise WorkerError('app_action_unverified', 'Unneeded arrow cancelled before input')
                    if type(result) is str and result in {'UP', 'DOWN'}:
                        decision = result
                        raise WorkerError('app_action_unverified', 'Changed arrow cancelled before input')
                    if result is not True:
                        raise WorkerError('app_screen_unverified', 'STB focused-label verification held')
                    return focus_final_guard()
                try:
                    self._remote_rows(correction, 1, before_dispatch=extra_dispatch, scripted_only=True)
                except WorkerError as error:
                    if error.code != 'app_action_unverified':
                        raise WorkerError('app_screen_unverified', 'Correction outcome not verified; no input retry') from None
                    if decision == 'already_target':
                        return
                    if decision in {'UP', 'DOWN'} and preparation == 0:
                        correction, after = (decision, phase_clock())
                        continue
                    raise WorkerError('app_screen_unverified', 'Correction preparation not verified') from None
                except Exception:
                    raise WorkerError('app_screen_unverified', 'Correction outcome not verified; no input retry') from None
                if decision is not None:
                    raise WorkerError('app_screen_unverified', 'Unexpected correction transport result')
                self._app_focus_call(app_focus.confirm_sony_after_correction, after=phase_clock())
                return
            raise WorkerError('app_screen_unverified', 'Unstable STB focus requires verification')

        def app_ok(action: str, after: float) -> None:
            if guarded_sony and action == 'select_target':
                for preparation in range(2):
                    requested_correction = None

                    def sony_dispatch() -> bool:
                        nonlocal requested_correction
                        if app_focus_runtime is not None:
                            app_focus_runtime.mark_select_check()
                        if before_sensitive_step and app_focus_runtime is None:
                            before_sensitive_step()
                        if before_app_action is not None:
                            approved = before_app_action(target_app=target_app, action=action, after=after)
                            if approved is not True:
                                raise WorkerError('app_action_unverified', 'TV app action is not verified')
                        result = self._app_focus_call(app_focus.before_select_sony, after=after, allow_correction=before_app_action is None)
                        if type(result) is str and result in {'UP', 'DOWN'}:
                            requested_correction = result
                            raise WorkerError('app_action_unverified', 'Wrong-row select cancelled before input')
                        if result is not True:
                            raise WorkerError('app_screen_unverified', 'STB focused-label verification held')
                        return focus_final_guard()
                    try:
                        if app_focus_runtime is not None:
                            app_focus_runtime.mark_select_preparation()
                        self._tv_key('OK', before_dispatch=sony_dispatch)
                    except Exception as error:
                        if preparation == 0 and before_app_action is None and (type(requested_correction) is str) and (requested_correction in {'UP', 'DOWN'}) and isinstance(error, WorkerError) and (error.code == 'app_action_unverified'):
                            correct_sony_row(requested_correction, phase_clock())
                            after = phase_clock()
                            continue
                        if app_focus_runtime is not None:
                            app_focus_runtime.record_select_error(error)
                        raise WorkerError('app_screen_unverified', 'STB focused-label verification held') from None
                    if requested_correction is not None:
                        raise WorkerError('app_screen_unverified', 'Unexpected select transport result')
                    return
                raise WorkerError('app_screen_unverified', 'Unstable STB focus requires verification')
            elif before_app_action is None:
                self._tv_key('OK')
            else:

                def app_dispatch() -> bool:
                    approved = before_app_action(target_app=target_app, action=action, after=after)
                    return approved
                self._tv_key('OK', before_dispatch=app_dispatch)

        def focus_final_guard() -> bool:
            if app_focus_runtime is not None:
                return self._app_focus_call(lambda: app_focus_runtime.require_final_dispatch_current(app_focus))
            if before_sensitive_step:
                before_sensitive_step()
            self._require_app_focus(app_focus)
            return self._app_focus_call(app_focus.require_dispatch_current)
        started_at = phase_clock()
        if target_app not in TARGET_APP_LABELS:
            raise WorkerError('unsupported_target_app', 'The requested TV app is not supported')
        app_down_count = self.config.app_down_count(target_app)
        if app_down_count is None:
            raise WorkerError('app_profile_not_calibrated', f'{TARGET_APP_LABELS[target_app]} has not been calibrated on this worker')
        if target_app == 'sonyliv':
            if app_down_count not in {17, 18}:
                raise WorkerError('app_profile_not_calibrated', 'Sony screen profile is not qualified')
            app_down_count = 17
        if clear_data and (not self.config.stb_clear_data_enabled):
            raise WorkerError('stb_clear_not_enabled', 'JIO_STB_CLEAR_DATA_ENABLED is false; manual review is required')
        if clear_data and self.config.live_profile_ack != VERIFIED_STB_PROFILE:
            raise WorkerError('stb_profile_not_acknowledged', 'The calibrated Jio STB UI profile has not been acknowledged')
        focused_initial_rows = False
        self.device.require_unlocked()
        self.device.shell('svc', 'bluetooth', 'enable')
        self._ensure_jio_remote_ready()
        if before_sensitive_step:
            before_sensitive_step()
        self._invalidate_application_list_ready()
        entry = self._navigate_tv_screen(app_focus, runtime=app_focus_runtime,
            before_sensitive_step=before_sensitive_step)
        focused_initial_rows = entry == 'top'
        checkpoint_origin = 'fresh-screen-' + entry
        list_ready_at = phase_clock()
        logger.info('Jio TV target navigation: app=%s down_rows=%d checkpoint=%s', target_app, app_down_count, checkpoint_origin)
        if focused_initial_rows:

            def initial_dispatch() -> bool:
                self._app_focus_call(app_focus.before_initial_down, after=list_ready_at)
                return focus_final_guard()
            try:
                self._remote_rows('DOWN', app_down_count, scripted_only=True, before_dispatch=initial_dispatch)
            except Exception:
                raise WorkerError('app_screen_unverified', 'STB focused-label verification held') from None
        elif entry != 'target':
            raise WorkerError('app_screen_unverified', 'TV entry did not prove the target or top row')
        target_row_ready_at = phase_clock()
        if guarded_sony:
            correction = self._app_focus_call(app_focus.inspect_sony17, after=target_row_ready_at)
            if correction is not None:
                if type(correction) is not str or correction not in {'UP', 'DOWN'}:
                    raise WorkerError('app_screen_unverified', 'STB focused-label verification held')
                correct_sony_row(correction, target_row_ready_at)
                target_row_ready_at = phase_clock()
        if before_sensitive_step:
            before_sensitive_step()
        post_clear = bool(clear_data and open_app and (target_app == 'jiohotstar') and getattr(self.config, 'stb_hotstar_post_clear_enabled', False))
        if post_clear:
            from workers.jio_experimental_speed import hotstar_post_clear_waits
            post_confirmation_wait, post_cleared_wait = hotstar_post_clear_waits(max(50, int(getattr(self.config, 'tv_key_delay_ms', 62) or 62)))
        fast_prelaunch = False
        if not guarded_sony and before_app_action is None and bool(getattr(self.config, 'experimental_fast_mode', False)):
            from workers.jio_experimental_speed import run_tv_prelaunch
            fast_prelaunch = run_tv_prelaunch(self.device, clear_before=bool(clear_data and (not post_clear)), open_app=open_app, before_input=before_sensitive_step)
        if fast_prelaunch:
            navigation_ready_at = clear_ready_at = phase_clock()
            logger.info('Experimental TV pre-launch completed in %.3fs; App Info wait=2.0s', clear_ready_at - target_row_ready_at)
        else:
            from workers.jio_experimental_speed import baseline_tv_prelaunch_waits
            info_wait, confirmation_wait, cleared_wait = baseline_tv_prelaunch_waits(bool(clear_data and (not post_clear)), open_app, max(50, int(getattr(self.config, 'tv_key_delay_ms', 62) or 62)))
            app_ok('select_target', target_row_ready_at)
            time.sleep(info_wait)
            navigation_ready_at = phase_clock()
        if clear_data and (not post_clear) and (not fast_prelaunch):
            tv_key('DOWN')
            action_ready_at = phase_clock() if before_app_action is not None else 0.0
            if before_sensitive_step:
                before_sensitive_step()
            app_ok('clear_data', action_ready_at)
            time.sleep(confirmation_wait)
            tv_key('UP')
            action_ready_at = phase_clock() if before_app_action is not None else 0.0
            if before_sensitive_step:
                before_sensitive_step()
            app_ok('confirm_clear', action_ready_at)
            time.sleep(cleared_wait)
        if not fast_prelaunch:
            clear_ready_at = phase_clock()
        if open_app:
            if not fast_prelaunch:
                tv_key('UP')
                action_ready_at = phase_clock() if before_app_action is not None else 0.0
                if before_sensitive_step:
                    before_sensitive_step()
                app_ok('open', action_ready_at)
            if on_activation_step:
                on_activation_step()
            post_steps = TARGET_APP_POST_OPEN_STEPS[target_app]
            if target_app == 'jiohotstar':
                post_steps = post_steps[:-2]  # Verified exit replaces the blind BACK/BACK tail.
            for step in post_steps:
                if before_sensitive_step:
                    before_sensitive_step()
                tv_key(step)
            open_exit_ready_at = phase_clock()
            if post_clear:
                self._navigate_tv_screen(app_focus, runtime=app_focus_runtime,
                    before_sensitive_step=before_sensitive_step, goal='app_info')
                if before_sensitive_step:
                    before_sensitive_step()
                tv_key('DOWN')
                action_ready_at = phase_clock() if before_app_action is not None else 0.0
                if before_sensitive_step:
                    before_sensitive_step()
                app_ok('post_clear_data', action_ready_at)
                time.sleep(post_confirmation_wait)
                tv_key('UP')
                action_ready_at = phase_clock() if before_app_action is not None else 0.0
                if before_sensitive_step:
                    before_sensitive_step()
                app_ok('post_confirm_clear', action_ready_at)
                time.sleep(post_cleared_wait)
            if target_app in {'jiohotstar', 'sonyliv'}:
                self._navigate_tv_screen(app_focus, runtime=app_focus_runtime,
                    before_sensitive_step=before_sensitive_step, goal='applications_list')
        else:
            open_exit_ready_at = clear_ready_at
        logger.info('Jio TV timing for %s: list=%.1fs rows=%.1fs app_info=%.1fs pre_clear=%.1fs open_exit=%.1fs post_clear=%.1fs', target_app, list_ready_at - started_at, target_row_ready_at - list_ready_at, navigation_ready_at - target_row_ready_at, clear_ready_at - navigation_ready_at, open_exit_ready_at - clear_ready_at, phase_clock() - open_exit_ready_at)


    def _navigate_tv_screen(self, app_focus, *, runtime=None, before_sensitive_step=None,
                            goal='target_or_top') -> str:
        """Fresh screen -> at most one guarded key -> observe actual transition.

        A successful phone injection is not TV transition proof. In particular,
        never send another Back while the same slow profile/home page remains.
        Unknown/stale frames and unknown input outcomes never trigger a retry.
        """
        self._require_app_focus(app_focus)
        clock = app_focus._clock
        deadline = clock() + 90
        pending, settle_end, actions = None, 0.0, 0
        for _ in range(160):
            if clock() >= deadline:
                break
            decision, signature = self._app_focus_call(app_focus.inspect_entry,
                after=clock(), goal=goal)
            if decision in {'ready', 'top', 'target'}:
                return decision
            if pending is not None and signature == pending:
                if clock() >= settle_end:
                    app_focus.hold_entry()
                    raise WorkerError('app_screen_unverified', 'TV transition not confirmed; no repeated key sent')
                time.sleep(.25)
                continue
            pending = None
            if decision == 'wait':
                time.sleep(.25)
                continue
            if actions >= 40 or decision not in {'UP', 'DOWN', 'BACK', 'OK'}:
                break
            cancelled = False
            def dispatch() -> bool:
                nonlocal cancelled
                if before_sensitive_step and runtime is None:
                    before_sensitive_step()
                approved = self._app_focus_call(app_focus.before_entry_key,
                    key=decision, after=clock(), goal=goal)
                if approved is not True:
                    cancelled = True
                    raise WorkerError('app_action_unverified', 'Changed-screen navigation cancelled before input')
                if runtime is not None:
                    return self._app_focus_call(lambda: runtime.require_final_dispatch_current(app_focus))
                return self._app_focus_call(app_focus.require_dispatch_current)
            try:
                self._tv_key(decision, before_dispatch=dispatch)
            except WorkerError as error:
                if cancelled and error.code == 'app_action_unverified':
                    continue
                app_focus.hold_entry()
                raise WorkerError('app_screen_unverified', 'TV navigation outcome unverified; no key replay') from None
            except Exception:
                app_focus.hold_entry()
                raise WorkerError('app_screen_unverified', 'TV navigation outcome unverified; no key replay') from None
            actions += 1
            pending, settle_end = signature, clock() + 6
        app_focus.hold_entry()
        raise WorkerError('app_screen_unverified', 'Bounded screen navigation requires verification')

    def clear_and_open_app(
        self,
        target_app: str,
        *,
        clear_data: bool,
        open_app: bool,
        before_sensitive_step: Callable[[], None] | None = None,
        on_activation_step: Callable[[], None] | None = None,
        before_app_action: Callable[..., bool] | None = None,
        before_tv_navigation: Callable[..., bool] | None = None,
        before_tv_dispatch: Callable | None = None,
        app_focus=None,
        app_focus_runtime=None,
        resume_selected_target: bool = False,
        resume_app_info_open: bool = False,
        resume_app_info_clear_data: bool = False,
    ) -> None:
        if (type(resume_selected_target) is not bool or type(resume_app_info_open) is not bool
                or type(resume_app_info_clear_data) is not bool
                or sum((resume_selected_target,resume_app_info_open,resume_app_info_clear_data))>1
                or resume_app_info_open and open_app is not True
                or resume_app_info_clear_data and (clear_data is not True or open_app is not True)
                or ((resume_selected_target or resume_app_info_open or resume_app_info_clear_data) and
                (not callable(before_tv_navigation) or not callable(before_tv_dispatch)))):
            raise WorkerError("app_action_unverified", "Selected-target continuation requires qualified TV hooks")
        if before_tv_navigation is None:
            if before_app_action is not None or before_tv_dispatch is not None:
                raise WorkerError("app_action_unverified", "TV hooks require the isolated native lane")
            return self._clear_and_open_legacy_screen_aware(
                target_app, clear_data=clear_data, open_app=open_app,
                before_sensitive_step=before_sensitive_step, on_activation_step=on_activation_step,
                app_focus=app_focus, app_focus_runtime=app_focus_runtime)
        if before_app_action is not None and not callable(before_app_action):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        tv_entry = before_tv_navigation is not None
        if before_tv_dispatch is not None and (not tv_entry or not callable(before_tv_dispatch)):
            raise WorkerError("app_action_unverified", "TV app action is not verified")
        if tv_entry:
            if (not callable(before_tv_navigation) or not callable(before_app_action)
                    or not callable(before_sensitive_step)
                    or type(clear_data) is not bool or type(open_app) is not bool
                    or (open_app and not callable(on_activation_step))):
                raise WorkerError("app_action_unverified", "TV app action is not verified")
            # The eventual trusted caller must reserve the whole phase once
            # BEFORE movement and retain job/device checks through every gate.
            original_owner_check = before_sensitive_step

            def before_sensitive_step():
                try:
                    decision = original_owner_check()
                except Exception:
                    raise WorkerError("app_action_unverified", "TV app action is not verified") from None
                if decision is not None and decision is not True:
                    raise WorkerError("app_action_unverified", "TV app action is not verified")

        def owned_dispatch() -> bool:
            before_sensitive_step()
            return True

        def proved_dispatch(action: str, after: float) -> bool:
            from workers.jio_tv_app_proof import TvAppDispatchProof

            owned_dispatch()
            try:
                proof = before_tv_dispatch(target_app=target_app, action=action, after=after)
                if type(proof) is not TvAppDispatchProof:
                    raise ValueError
                # Native/source observation and current ownership may both
                # block. Pure age/identity checks MUST follow the final IO.
                owned_dispatch()
                proof.require_current(target_app=target_app, action=action, after=after,
                                      now=time.monotonic())
                executor = getattr(self.device, '_tv_activation_executor', None)
                if executor is not None:
                    executor.note_app_proof(proof, target_app=target_app, action=action, after=after)
            except Exception:  # noqa: BLE001 -- private proof/source failures cannot trigger fallback.
                raise WorkerError("app_action_unverified", "TV app action is not verified") from None
            return True

        def tv_key(step: str) -> None:
            if not tv_entry:
                self._tv_key(step)
            elif step.upper().startswith("WAIT:"):
                # WAIT has no native input/guard API. Check before waiting;
                # the following actual key rechecks after phone preparation.
                before_sensitive_step()
                self._tv_key(step)
            else:
                self._tv_key(step, before_dispatch=owned_dispatch)

        def app_ok(action: str, after: float) -> None:
            if before_app_action is None:
                self._tv_key("OK")
            else:
                # Do not observe here: screen-size/foreground preparation may
                # invalidate a prior app check. The tap boundary invokes this
                # trusted, job-bound proof producer immediately before input.
                def app_dispatch() -> bool:
                    approved = before_app_action(
                        target_app=target_app, action=action, after=after,
                    )
                    if tv_entry and approved is True:
                        if before_tv_dispatch is not None:
                            return proved_dispatch(action, after)
                        # A qualified proof producer can itself be slow. Do
                        # not carry its earlier owner decision into this tap.
                        owned_dispatch()
                    return approved

                self._tv_key("OK", before_dispatch=app_dispatch)

        started_at = time.monotonic()
        if target_app not in TARGET_APP_LABELS:
            raise WorkerError("unsupported_target_app", "The requested TV app is not supported")
        app_down_count = ({"hoichoi": 3, "jiohotstar": 5, "sonyliv": 17, "zee5": 22}[target_app]
                          if tv_entry else self.config.app_down_count(target_app))
        if app_down_count is None:
            raise WorkerError(
                "app_profile_not_calibrated",
                f"{TARGET_APP_LABELS[target_app]} has not been calibrated on this worker",
            )
        if clear_data and not self.config.stb_clear_data_enabled:
            raise WorkerError(
                "stb_clear_not_enabled",
                "JIO_STB_CLEAR_DATA_ENABLED is false; manual review is required",
            )
        if clear_data and self.config.live_profile_ack != VERIFIED_STB_PROFILE:
            raise WorkerError(
                "stb_profile_not_acknowledged",
                "The calibrated Jio STB UI profile has not been acknowledged",
            )
        if tv_entry:
            before_sensitive_step()
            self._invalidate_legacy_tv_context()
            try:
                entry = before_tv_navigation(target_app=target_app,
                    down_count=0 if resume_selected_target or resume_app_info_open or resume_app_info_clear_data else app_down_count, after=started_at)
            except Exception:  # noqa: BLE001 -- scope/source callback text must stay private.
                raise WorkerError("app_action_unverified", "TV app action is not verified") from None
            if entry is not True:
                raise WorkerError("app_action_unverified", "TV app action is not verified")
            before_sensitive_step()
            # Fresh paired Apps/Aha proof replaces all legacy readiness/prep
            # and normalization. A refused TV entry has no legacy fallback.
            checkpoint_origin = "qualified-tv"
        else:
            self.device.require_unlocked()
            self.device.shell("svc", "bluetooth", "enable")
            self._ensure_jio_remote_ready()
            if before_sensitive_step:
                before_sensitive_step()
            # A different process may have moved the TV while this worker
            # waited for its lease. Restore only the old mode's own checkpoint.
            use_ready_list = self._application_list_ready(force_reload=True)
            self._invalidate_application_list_ready()
            if not use_ready_list:
                for step in self.config.settings_sequence:
                    self.device.remote_key(step, expected_package=JIOHOME_PACKAGE)
            else:
                logger.info("Using prepared STB Applications-list checkpoint")
            # Legacy readiness proves the route, not actual row focus.
            self._move_application_list_to_top()
            checkpoint_origin = "warm" if use_ready_list else "cold"
        list_ready_at = time.monotonic()
        logger.info(
            "Jio TV target navigation: app=%s down_rows=%d checkpoint=%s",
            target_app, app_down_count, checkpoint_origin,
        )
        if tv_entry and (resume_selected_target or resume_app_info_open or resume_app_info_clear_data):
            # The independent current-target hook above must prove the actual
            # selected app. Resume ONLY the unchanged selection/clear/Open tail;
            # never repeat the old relative Aha -> target movement.
            pass
        elif tv_entry:
            if before_tv_dispatch is None:
                self._remote_rows("DOWN", app_down_count, before_dispatch=owned_dispatch)
            else:
                self._remote_rows("DOWN", app_down_count, scripted_only=True,
                    before_dispatch=lambda: proved_dispatch("navigate_rows", started_at))
        else:
            self._remote_rows("DOWN", app_down_count)
        target_row_ready_at = time.monotonic()
        if before_sensitive_step:
            before_sensitive_step()
        post_clear = bool(
            clear_data
            and open_app
            and target_app == "jiohotstar"
            and getattr(self.config, "stb_hotstar_post_clear_enabled", False)
        )
        if post_clear:
            if resume_app_info_clear_data:
                raise WorkerError("app_action_unverified", "Post-exit clearing cannot resume at pre-launch Clear Data")
            from workers.jio_experimental_speed import hotstar_post_clear_waits

            # Validate before app selection, not after activation. This route
            # previously retained the older half-second transition waits.
            post_confirmation_wait, post_cleared_wait = hotstar_post_clear_waits(
                max(50, int(getattr(self.config, "tv_key_delay_ms", 62) or 62)),
            )
        fast_prelaunch = False
        if before_app_action is None and bool(getattr(self.config, "experimental_fast_mode", False)):
            from workers.jio_experimental_speed import run_tv_prelaunch

            fast_prelaunch = run_tv_prelaunch(
                self.device, clear_before=bool(clear_data and not post_clear),
                open_app=open_app, before_input=before_sensitive_step,
            )
        if resume_app_info_open:
            # Only an independently authorized Open-only continuation may use
            # this entry. The original Open proof below still checks the actual
            # app, package, selected Open control, current source and frame age.
            navigation_ready_at = clear_ready_at = time.monotonic()
        elif fast_prelaunch:
            navigation_ready_at = clear_ready_at = time.monotonic()
            logger.info(
                "Experimental TV pre-launch completed in %.3fs; App Info wait=2.0s",
                clear_ready_at - target_row_ready_at,
            )
        else:
            from workers.jio_experimental_speed import baseline_tv_prelaunch_waits

            info_wait, confirmation_wait, cleared_wait = baseline_tv_prelaunch_waits(
                bool(clear_data and not post_clear), open_app,
                max(50, int(getattr(self.config, "tv_key_delay_ms", 62) or 62)),
            )
            if not resume_app_info_clear_data:
                app_ok("select_target", target_row_ready_at)
                time.sleep(info_wait)
            navigation_ready_at = time.monotonic()
        if clear_data and not post_clear and not fast_prelaunch and not resume_app_info_open:
            # The current app-info layout opens with Open selected and Clear
            # Data immediately below it on all four supported apps.
            if not resume_app_info_clear_data:
                tv_key("DOWN")
            action_ready_at = time.monotonic() if before_app_action is not None else 0.0
            if before_sensitive_step:
                before_sensitive_step()
            app_ok("clear_data", action_ready_at)
            time.sleep(confirmation_wait)
            # Confirmation opens on Cancel; one UP selects Clear Data.
            tv_key("UP")
            action_ready_at = time.monotonic() if before_app_action is not None else 0.0
            if before_sensitive_step:
                before_sensitive_step()
            app_ok("confirm_clear", action_ready_at)
            time.sleep(cleared_wait)
        if not fast_prelaunch:
            clear_ready_at = time.monotonic()
        if open_app:
            # After an initial Clear Data focus remains on its row. One UP
            # returns to Open. Without a clear, UP normalizes to the top row.
            if not fast_prelaunch:
                if not resume_app_info_open:
                    tv_key("UP")
                action_ready_at = time.monotonic() if before_app_action is not None else 0.0
                if before_sensitive_step:
                    before_sensitive_step()
                app_ok("open", action_ready_at)
            # The native batch also ends with Open. Persist its acknowledged
            # checkpoint before the app-launch wait and TV cleanup, so the
            # customer receipt does not depend on the later exit sequence.
            if on_activation_step:
                on_activation_step()
            for step in TARGET_APP_POST_OPEN_STEPS[target_app]:
                if before_sensitive_step:
                    before_sensitive_step()
                tv_key(step)
            open_exit_ready_at = time.monotonic()
            if post_clear:
                # The owner confirmed that two Back presses from JioHotstar
                # return to this app's info page with Open selected. Do not
                # reuse this destructive route for other apps until their
                # post-exit focus is confirmed. The feature can be disabled
                # independently without disabling ordinary activation.
                if before_sensitive_step:
                    before_sensitive_step()
                tv_key("DOWN")
                action_ready_at = time.monotonic() if before_app_action is not None else 0.0
                if before_sensitive_step:
                    before_sensitive_step()
                app_ok("post_clear_data", action_ready_at)
                time.sleep(post_confirmation_wait)
                tv_key("UP")
                action_ready_at = time.monotonic() if before_app_action is not None else 0.0
                if before_sensitive_step:
                    before_sensitive_step()
                app_ok("post_confirm_clear", action_ready_at)
                time.sleep(post_cleared_wait)
            if target_app in {"jiohotstar", "sonyliv"}:
                # These owner-confirmed exit sequences land on the app's
                # Open/Clear Data page, not the Applications list. Leave
                # App Info before standby normalizes and saves the list top.
                tv_key("BACK")
        else:
            open_exit_ready_at = clear_ready_at
        logger.info(
            "Jio TV timing for %s: list=%.1fs rows=%.1fs app_info=%.1fs "
            "pre_clear=%.1fs "
            "open_exit=%.1fs post_clear=%.1fs",
            target_app, list_ready_at - started_at,
            target_row_ready_at - list_ready_at,
            navigation_ready_at - target_row_ready_at,
            clear_ready_at - navigation_ready_at,
            open_exit_ready_at - clear_ready_at,
            time.monotonic() - open_exit_ready_at,
        )


    def clear_and_open_hotstar(self, *, clear_data: bool, open_app: bool) -> None:
        """Compatibility wrapper for existing tests and queued Hotstar jobs."""
        self.clear_and_open_app(
            "jiohotstar",
            clear_data=clear_data,
            open_app=open_app,
        )

    def claim_job(self) -> dict | None:
        now = datetime.now(timezone.utc)
        self._unavailable_number_lane = False
        if self.number_backend() == "tv":
            from workers.jio_tv_order_lane import attached_lane, TvOrderLaneError
            try:
                return attached_lane(self).claim(self)
            except TvOrderLaneError as error:
                self._unavailable_number_lane = True
                raise WorkerError(error.code, "TV order queue is held; no Normal fallback") from None
        if self._tv_lane_pending():
            self._unavailable_number_lane = True
            return None
        if not _legacy_backend_supported({"number_backend": self.number_backend()}):
            self._unavailable_number_lane = True
            return None
        fencing_token = self.acquire_device_lease()
        if fencing_token is None:
            return None
        try:
            if self._tv_lane_pending():
                self._unavailable_number_lane = True
                self.release_device_lease()
                return None
            if not self.config.dry_run and hasattr(self, "mode_control"):
                # Refuse to claim or perform idle cleanup from a process whose
                # local backend no longer agrees with the applied control.
                mode = self.mode_control.find_one({"_id": MODE_DOCUMENT_ID})
                current = self.number_backend()
                if mode is not None and (not isinstance(mode, dict)
                        or mode.get("applied_backend", current) != current):
                    self._unavailable_number_lane = True
                    self.release_device_lease()
                    return None
                self._require_device_input_owned()
        except BaseException:
            self.release_device_lease()
            raise
        from utils.jio_owner_login import SOURCE, reserves_device
        owner_logins = getattr(self, "owner_logins", None)
        if owner_logins is not None:
            recovery = owner_logins.find_one({"_id": "default", "source": SOURCE,
                "device_id": getattr(self.config, "device_id", None)})
            if reserves_device(recovery, now=now):
                # Another worker may have started recovery since our earlier
                # loop check. Recheck while fenced, including idle TV cleanup.
                self.release_device_lease()
                return None
        lease_available = [
            {"$or": [
                {"lease_until": {"$exists": False}},
                {"lease_until": None},
                {"lease_until": {"$lte": now}},
            ]},
            {"$or": [
                {"next_attempt_at": {"$exists": False}},
                {"next_attempt_at": None},
                {"next_attempt_at": {"$lte": now}},
            ]},
        ]

        selected_job: dict | None = None
        if not self.config.dry_run:
            # A different backend's unresolved screen is not an idle phone.
            # One bounded guard in the existing queue poll, not a scanner or
            # job migration. Closed TV history alone does not reserve the lane.
            unavailable = self.jobs.find_one({"$and": [
                {"$or": [{"state": {"$in": list(LIVE_SESSION_STATES)}},
                         {"otp_idle_cleanup_pending": True},
                         {"state": "cancelled", "otp_request_confirmed": True,
                          "otp_idle_cleanup_pending": {"$exists": False}}]},
                {"$nor": [_legacy_backend_filter()]},
            ]}, {"_id": 1, "number_backend": 1})
            if unavailable is not None and not _legacy_backend_supported(unavailable):
                self._unavailable_number_lane = True
                return None
            # An uncertain tap never asks the buyer for a code. Bound that
            # observation window before taking another customer's screen,
            # including when the cloud reconciler is temporarily unavailable.
            self._expire_unconfirmed_otp_requests(now)
            # Finish the current device session before requesting another
            # customer's OTP. Otherwise a second MyJio request replaces the
            # first customer's OTP page on this single automation phone.
            selected_job = self.jobs.find_one(
                {"state": {"$in": list(ACTIONABLE_SESSION_STATES)}},
                sort=[("created_at", 1)],
            )
            if selected_job is None:
                waiting_for_otp = self.jobs.find_one(
                    {
                        "state": "awaiting_customer_otp",
                        "$or": [
                            {"otp_expires_at": {"$exists": False}},
                            {"otp_expires_at": None},
                            {"otp_expires_at": {"$gt": now}},
                        ],
                    },
                    projection={"_id": 1},
                    sort=[("created_at", 1)],
                )
                if waiting_for_otp is not None:
                    return None
                # A provider cooldown retains the same customer's OTP page
                # on this one phone. Do not start another number change while
                # its safe resend is waiting; that would replace the page and
                # invalidate the customer's queued retry.
                cooldown_job = self.jobs.find_one(
                    {
                        "state": "ready_request_otp",
                        "failure_code": {"$in": [
                            "provider_otp_cooldown", *sorted(PROVIDER_REQUEST_RETRY_CODES),
                        ]},
                    },
                    sort=[("created_at", 1)],
                )
                if cooldown_job is not None:
                    next_attempt = self._aware_datetime(
                        cooldown_job.get("next_attempt_at")
                    )
                    if next_attempt is not None and next_attempt > now:
                        return None
                    selected_job = cooldown_job
                if selected_job is None:
                    held_job = self.jobs.find_one(
                        {"state": "otp_retry_hold"}, sort=[("otp_hold_until", 1)],
                    )
                    if held_job is not None:
                        hold_until = self._aware_datetime(held_job.get("otp_hold_until"))
                        other_pending = self.jobs.find_one({
                            "_id": {"$ne": held_job["_id"]},
                            "state": {"$in": ["preparing", "ready_request_otp"]},
                        }, {"_id": 1})
                        if (not _legacy_backend_supported(held_job)
                                or other_pending is None or hold_until is None or hold_until <= now):
                            selected_job = held_job

        if selected_job is not None and not _legacy_backend_supported(selected_job):
            # Hold this session; never skip it to run another customer's number.
            self.release_device_lease()
            _require_legacy_backend(selected_job)

        query: dict = {
            "state": (
                selected_job["state"]
                if selected_job is not None
                else ("ready_request_otp" if not self.config.dry_run else {"$in": list(READY_STATES)})
            ),
            "$and": [*lease_available, _legacy_backend_filter()],
        }
        if selected_job is not None:
            query["_id"] = selected_job["_id"]
        if self.config.dry_run:
            query["dry_run_checked_at"] = {"$exists": False}
        claim_fields = {
            "lease_owner": self.config.worker_id,
            "lease_until": now + timedelta(seconds=self.config.lease_seconds),
            "assigned_device_id": str(getattr(self.config, "device_id", "jio-stb-default")),
            "device_fencing_token": fencing_token,
            "updated_at": now,
        }
        if not self.config.dry_run and selected_job is None and hasattr(self, "mode_control"):
            # Re-read under the device fence. A requested-but-unvalidated API
            # switch must never silently start a NEW customer's OTP on Phone.
            # Already bound requests may finish on their original backend.
            # Validate the mode snapshot again because queue checks can wait.
            mode = self.mode_control.find_one({"_id": MODE_DOCUMENT_ID})
            if mode is not None and (not isinstance(mode, dict)
                    or mode.get("applied_backend", current) != current):
                self._unavailable_number_lane = True
                self.release_device_lease()
                return None
            desired = mode.get("desired_backend") if mode is not None else None
            if desired is not None and desired != current:
                query["number_backend"] = current
            else:
                query["$and"].append({"$or": [
                    {"number_backend": {"$exists": False}}, {"number_backend": current},
                ]})
            # Pin at claim, not after an OTP tap. A later mode request sees
            # this as in-flight and cannot move a partially started order.
            claim_fields["number_backend"] = current
        claimed = self.jobs.find_one_and_update(
            query,
            {"$set": claim_fields},
            sort=[("created_at", 1)],
            return_document=ReturnDocument.AFTER,
        )
        if isinstance(claimed, dict):
            # Correlate physical screen work without logging customer numbers,
            # OTPs or ciphertext. Existing timing-only lines cannot tell two
            # overlapping orders apart during an abandonment investigation.
            logger.info("Jio session claimed job=%s state=%s target=%s",
                        claimed.get("_id"), claimed.get("state"), claimed.get("target_app"))
        return claimed


    def release_dry_run(self, job: dict) -> None:
        self.jobs.update_one(
            {
                "_id": job["_id"],
                "state": job.get("state"),
                "lease_owner": self.config.worker_id,
            },
            {"$set": {"dry_run_checked_at": datetime.now(timezone.utc)},
             "$unset": {"lease_owner": "", "lease_until": ""}},
        )

    def _expire_unconfirmed_otp_requests(self, now: datetime) -> None:
        """Release only expired uncertain submissions; never invent a resend."""
        if not hasattr(self.jobs, "update_many"):
            return
        # Bounded compatibility repair inside the existing recovery cycle,
        # not a new timer or historical/terminal-order scan.
        if hasattr(self.jobs, "find"):
            for old in self.jobs.find({"state": {"$in": ["awaiting_customer_otp", "awaiting_customer_resend", "otp_retry_hold", "ready_verify_otp"]},
                                       "customer_action_deadline_at": None, "otp_request_confirmed": True,
                                       "$and": [_legacy_backend_filter()]}).limit(20):
                migration = legacy_customer_window_patch(old, now)
                if migration:
                    migration_query, migration_update = migration
                    self.jobs.update_one({**migration_query, **_backend_snapshot(old)}, migration_update)
        self.jobs.update_many({
            "state": {"$in": ["awaiting_customer_otp", "awaiting_customer_resend", "otp_retry_hold"]},
            "customer_action_deadline_at": {"$type": "date", "$lte": now},
            "$and": [_legacy_backend_filter()],
        }, {"$set": {"state": "manual_review", "failure_code": "customer_action_timeout",
                      "failure_message": "The 15-minute customer input deadline ended; owner review is required.",
                      "otp_idle_cleanup_pending": True, "updated_at": now},
            "$unset": {"otp_ciphertext": "", "otp_expires_at": "", "lease_owner": "", "lease_until": "",
                       **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, "")}})
        # The worker can safely park expired real OTP windows even while the
        # Telegram/cloud reconciler is restarting. A submitted verification
        # has state ready_verify_otp and is deliberately excluded.
        expiry_filter = {
            "state": "awaiting_customer_otp", "otp_request_confirmed": True,
            "otp_expires_at": {"$type": "date", "$lte": now},
            "customer_action_deadline_at": None,
            "$and": [_legacy_backend_filter()],
        }
        for resend_used, next_state in ((False, "awaiting_customer_resend"), (True, "manual_review")):
            self.jobs.update_many({
                **expiry_filter,
                "otp_expiry_requeues": {"$gte": 1} if resend_used else {"$in": [None, 0]},
            }, {"$set": {
                "state": next_state, "failure_code": "customer_otp_timeout",
                "failure_message": "The customer OTP window expired without a verified code.",
                "resend_available_at": now, "updated_at": now, "otp_idle_cleanup_pending": True,
            }, "$unset": {
                "otp_postcheck_pending": "", "otp_ciphertext": "", "otp_expires_at": "",
                "otp_submit_started_at": "", "otp_verify_submit_started_at": "",
                "otp_verify_input_completed_at": "", "lease_owner": "", "lease_until": "",
                **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
            }, "$push": {"audit": {
                "state": next_state, "at": now, "note": "Customer OTP window expired; no automatic OTP was sent.",
            }}})
        self.jobs.update_many({
            "state": "awaiting_customer_otp",
            "otp_request_confirmed": {"$ne": True},
            "otp_expires_at": {"$type": "date", "$lte": now},
            "$and": [_legacy_backend_filter()],
        }, {"$set": {
            "state": "manual_review", "otp_request_confirmed": False,
            "failure_code": "otp_request_unconfirmed",
            "failure_message": "MyJio did not confirm that the OTP request was accepted. No automatic resend was made.",
            "updated_at": now,
            "otp_idle_cleanup_pending": True,
        }, "$unset": {
            "otp_postcheck_pending": "", "otp_ciphertext": "", "otp_expires_at": "",
            **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
        }, "$push": {"audit": {
            "state": "manual_review", "at": now,
            "note": "Unconfirmed OTP request observation window expired; no duplicate OTP was sent.",
        }}})

    def resume_held_customer_otp(self, job: dict) -> None:
        """Resume only at a free phone slot; never Generate OTP for a wrong code."""
        _require_legacy_backend(job)
        now = datetime.now(timezone.utc)
        self._require_device_input_owned(job)
        query = {
            **self._owned_job_query(job, "otp_retry_hold"),
            "otp_generation": job.get("otp_generation"),
            "mobile_ciphertext": job.get("mobile_ciphertext"),
            "lease_until": {"$type": "date", "$gt": now},
        }
        if self.jobs.find_one(query, {"_id": 1}) is None:
            return
        # Selection gave this order a free device slot. Recheck immediately
        # before reading a page, because another old process may still hold an
        # active OTP/TV session. Do not navigate away from that session.
        if self.jobs.find_one({
            "_id": {"$ne": job["_id"]},
            "state": {"$in": list(ACTIONABLE_SESSION_STATES)},
        }, {"_id": 1}) is not None or self.jobs.find_one({
            "_id": {"$ne": job["_id"]}, "state": "awaiting_customer_otp",
            "otp_expires_at": {"$gt": now},
        }, {"_id": 1}) is not None:
            self.jobs.update_one(query, {"$unset": {"lease_owner": "", "lease_until": ""}})
            return
        expires = self._aware_datetime(job.get("otp_expires_at"))
        same_window = False
        if self._web_enabled() and expires is not None and expires > now:
            try:
                same_window = self._web_call(
                    "challenge_active", self.decrypt(job["mobile_ciphertext"]),
                    request_id=job.get("web_request_id"),
                )
            except WorkerError:
                same_window = False
        elif (expires is not None and expires > now
                and self.device.foreground_package() == MYJIO_PACKAGE):
            try:
                root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
                mobile = self.decrypt(job["mobile_ciphertext"])
                state = self._verification_screen_state(root, mobile)
                destination = self._otp_destination_matches(root, mobile)
                same_window = (
                    state in {"otp_entry", "rejected"}
                    and "generate otp" not in self._ui_text(root)
                    and destination and bool(self._otp_editors(root))
                    and self._provider_request_failure(root) not in {
                        "provider_otp_limit", *PROVIDER_REQUEST_RETRY_CODES,
                    }
                )
            except WorkerError:
                same_window = False
        fields = {
            "state": "awaiting_customer_otp" if same_window else "awaiting_customer_resend",
            "otp_hold_released_at": now, "updated_at": now,
        }
        unset = {
            "lease_owner": "", "lease_until": "", "next_attempt_at": "",
            "otp_ciphertext": "", "otp_verify_submit_started_at": "",
            "otp_verify_input_completed_at": "",
            **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
        }
        if same_window:
            fields.update({
                "otp_retry_reason": "incorrect_otp", "otp_request_confirmed": True,
                "prompt_generation": int(job.get("otp_generation") or 0) - 1,
            })
            unset.update({"failure_code": "", "failure_message": ""})
        else:
            # A hold does not grant another SMS window. Missing/None is the
            # legacy zero value; malformed counters must not reopen the quota.
            resend_count = job.get("otp_expiry_requeues")
            if resend_count is None:
                resend_count = 0
            counter_valid = type(resend_count) is int and resend_count >= 0
            can_request_fresh = counter_valid and resend_count == 0
            fields.update({
                "state": "awaiting_customer_resend" if can_request_fresh else "manual_review",
                "failure_code": (
                    "otp_hold_requires_fresh_request" if can_request_fresh else (
                        "otp_hold_resend_limit_reached" if counter_valid else "otp_resend_counter_invalid"
                    )
                ),
                "failure_message": (
                    "The previous OTP screen/window is no longer available. Request a fresh OTP when ready."
                    if can_request_fresh else (
                        "The previous OTP window is unavailable and the fresh OTP allowance is already used. Contact the owner."
                        if counter_valid else "The OTP request allowance could not be verified. Contact the owner."
                    )
                ),
                "otp_request_confirmed": False, "otp_idle_cleanup_pending": True,
            })
            if can_request_fresh:
                fields["resend_available_at"] = now
            else:
                unset["resend_available_at"] = ""
            unset.update({"otp_expires_at": "", "otp_submit_started_at": "", "otp_retry_reason": ""})
        self.jobs.update_one(query, {"$set": fields, "$unset": unset, "$push": {"audit": {
            "state": fields["state"], "at": now,
            "note": "Temporary OTP hold released at a free phone slot; no OTP was automatically sent.",
        }}})
        self.heartbeat("ready", force=True)

    def _defer_provider_request_rejection(
        self, job: dict, error: WorkerError, *, query: dict | None = None,
    ) -> None:
        """Persist explicit rejection before releasing the phone or retrying.

        Something-went-wrong gets one immediate next-loop retry. Unable-to-
        process gets sixty-second retries, bounded by the existing order
        lifetime and recovery timeout. No sleep holds the worker for a minute.
        """
        now = datetime.now(timezone.utc)
        deadline = self._aware_datetime(job.get("provider_request_retry_deadline"))
        if deadline is None:
            deadline = now + timedelta(seconds=int(
                getattr(getattr(self, "config", None), "recovery_timeout_seconds", 1800) or 1800
            ))
        order_expiry = self._aware_datetime(job.get("job_expires_at"))
        if order_expiry is not None:
            deadline = min(deadline, order_expiry)
        immediate_retries = int(job.get("otp_postcheck_error_retries") or 0)
        exhausted = now >= deadline or (
            error.code == "provider_request_failed" and immediate_retries >= 1
        )
        state = "manual_review" if exhausted else "ready_request_otp"
        fields = {
            "state": state, "otp_request_confirmed": False,
            "failure_code": error.code,
            "failure_message": (
                "MyJio still rejected the OTP request after the allowed recovery window; manual help is needed."
                if exhausted else (
                    "MyJio is unable to process the OTP request. Retrying in 60 seconds; no OTP is requested from the customer yet."
                    if error.code == "provider_request_unavailable"
                    else "MyJio reported Something went wrong. Retrying Generate OTP once on the same number page."
                )
            ),
            "provider_request_retry_deadline": deadline,
            "updated_at": now,
        }
        unset = {
            "otp_submit_started_at": "", "otp_postcheck_pending": "",
            "otp_expires_at": "", "otp_ciphertext": "", "otp_request_warning": "",
            "lease_owner": "", "lease_until": "",
            **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
        }
        if exhausted:
            unset["next_attempt_at"] = ""
        else:
            fields["next_attempt_at"] = min(
                now + timedelta(seconds=(60 if error.code == "provider_request_unavailable" else 0)),
                deadline,
            )
        update = {"$set": fields, "$unset": unset, "$push": {"audit": {
            "state": state, "note": fields["failure_message"], "at": now,
        }}}
        if error.code == "provider_request_failed" and not exhausted:
            update["$inc"] = {"otp_postcheck_error_retries": 1}
        elif error.code == "provider_request_unavailable" and not exhausted:
            update["$inc"] = {"provider_request_retry_count": 1}
        self.jobs.update_one(query or self._otp_request_job_query(job), update)
        if hasattr(self, "heartbeat"):
            self.heartbeat("degraded" if exhausted else "recovering", error.code, force=True)

    def postcheck_waiting_otp_request(self) -> None:
        """Observe uncertain submissions; explicit failure is not an OTP success."""
        if self._web_enabled():
            return
        now = datetime.now(timezone.utc)
        job = self.jobs.find_one({
            "state": "awaiting_customer_otp",
            "otp_postcheck_pending": True,
            "otp_expires_at": {"$gt": now},
        }, sort=[("created_at", 1)])
        if job is None:
            return
        _require_legacy_backend(job)
        if self.device.foreground_package() != MYJIO_PACKAGE:
            return
        try:
            root = self.device.dump_ui(expected_package=MYJIO_PACKAGE)
        except WorkerError as exc:
            logger.warning("OTP post-check deferred for %s after %s", job["_id"], exc.code)
            return
        mobile = self.decrypt(job["mobile_ciphertext"])
        query = {
            "_id": job["_id"],
            "state": "awaiting_customer_otp",
            "otp_generation": job.get("otp_generation", 0),
            "otp_postcheck_pending": True,
            **_backend_snapshot(job),
        }
        query["mobile_ciphertext"] = job.get("mobile_ciphertext")
        failure = self._provider_request_failure(root)
        if failure == "provider_otp_limit":
            self.jobs.update_one(query, {"$set": {
                "state": "manual_review",
                "failure_code": "provider_otp_limit",
                "failure_message": "MyJio rejected the OTP request because its limit is active.",
                "updated_at": now, "otp_request_confirmed": False,
            }, "$unset": {
                "otp_postcheck_pending": "", "otp_ciphertext": "", "otp_expires_at": "",
                **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
            }, "$push": {"audit": {
                "state": "manual_review", "note": "Post-tap MyJio OTP limit confirmed.", "at": now,
            }}})
            return
        if failure in PROVIDER_REQUEST_RETRY_CODES:
            self._defer_provider_request_rejection(
                job, WorkerError(failure, "MyJio explicitly rejected Generate OTP"), query=query,
            )
            return
        if self._confirmed_otp_page(root, mobile):
            self.jobs.update_one(query, {"$set": {
                "otp_request_confirmed": True, "updated_at": now,
                **customer_window_fields(job, now),
            }, "$unset": {
                "otp_postcheck_pending": "", "otp_request_warning": "",
                "failure_code": "", "failure_message": "",
                "provider_request_retry_deadline": "", "provider_request_retry_count": "",
            }})
            return
        # If the page is still loading or has changed unexpectedly, do not
        # infer failure and do not generate a second OTP.
        # Keep the observer pending, bounded by otp_expires_at. Removing it
        # after a single loading tree left the queue stuck with a false prompt.

    @staticmethod
    def _aware_datetime(value: object) -> datetime | None:
        if not isinstance(value, datetime):
            return None
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value

    def defer_recoverable_error(
        self,
        job: dict,
        stage: str,
        error: WorkerError,
    ) -> bool:
        """Pause a recoverable device/UI failure without consuming order attempts."""
        is_infrastructure = error.code in INFRASTRUCTURE_RECOVERY_ERRORS
        is_bounded_ui = error.code in BOUNDED_UI_RECOVERY_ERRORS
        is_provider_cooldown = error.code in PROVIDER_COOLDOWN_RECOVERY_ERRORS
        if not (is_infrastructure or is_bounded_ui or is_provider_cooldown):
            return False

        now = datetime.now(timezone.utc)
        started_at = self._aware_datetime(job.get("recovery_started_at")) or now
        deadline = self._aware_datetime(job.get("recovery_deadline"))
        if deadline is None:
            deadline = started_at + timedelta(
                # A single phone cannot serve other orders while retaining
                # this OTP page. Give the provider five minutes, then hand
                # off for manual review rather than starve the whole queue.
                seconds=(300 if is_provider_cooldown else int(
                    getattr(self.config, "recovery_timeout_seconds", 1800) or 1800
                ))
            )
        attempts = int(
            ((job.get("recovery_attempts") or {}).get(stage)) or 0
        ) + 1
        exhausted = now >= deadline or (
            is_bounded_ui and attempts >= MAX_UI_RECOVERY_ATTEMPTS
        )
        if exhausted:
            self.jobs.update_one(
                {
                    "_id": job["_id"],
                    "state": job.get("state"),
                    "lease_owner": self.config.worker_id,
                },
                {
                    "$set": {
                        "state": "manual_review",
                        "failure_code": (
                            "provider_otp_cooldown_exhausted"
                            if is_provider_cooldown else (
                                "device_recovery_timeout"
                                if is_infrastructure else "ui_recovery_exhausted"
                            )
                        ),
                        "failure_message": str(error)[:300],
                        "recovery_state": "manual_attention",
                        "updated_at": now,
                    },
                    "$inc": {f"recovery_attempts.{stage}": 1},
                    "$unset": {"lease_owner": "", "lease_until": ""},
                    "$push": {"audit": {
                        "state": "manual_review",
                        "note": f"Safe {stage} recovery exhausted after {error.code}.",
                        "at": now,
                    }},
                },
            )
            self.heartbeat("degraded", error.code, force=True)
            logger.warning(
                "Job %s moved to manual_review after safe recovery exhausted (%s)",
                job["_id"],
                error.code,
            )
            return True

        retry_seconds = (
            60 if is_provider_cooldown
            else min(60, 15 * (2 ** min(attempts - 1, 2)))
        )
        extended_expiry = max(
            self._aware_datetime(job.get("job_expires_at")) or now,
            deadline + timedelta(minutes=5),
        )
        self.jobs.update_one(
            {
                "_id": job["_id"],
                "state": job.get("state"),
                "lease_owner": self.config.worker_id,
            },
            {
                "$set": {
                    # Keep the queue state explicit so recovery records are
                    # self-contained and old/new workers agree on the exact
                    # stage being resumed after a restart.
                    "state": job.get("state"),
                    "recovery_state": (
                        "paused_infrastructure" if is_infrastructure else "recovering_ui"
                    ),
                    "recovery_started_at": started_at,
                    "recovery_deadline": deadline,
                    "next_attempt_at": now + timedelta(seconds=retry_seconds),
                    "job_expires_at": extended_expiry,
                    "failure_code": error.code,
                    "failure_message": str(error)[:300],
                    "updated_at": now,
                },
                "$inc": {f"recovery_attempts.{stage}": 1},
                "$unset": {"lease_owner": "", "lease_until": ""},
                "$push": {"audit": {
                    "state": str(job.get("state") or "recovering"),
                    "note": f"Paused for safe {stage} recovery after {error.code}.",
                    "at": now,
                }},
            },
        )
        self.heartbeat("recovering", error.code, force=True)
        logger.warning(
            "Job %s paused for safe %s recovery after %s",
            job["_id"],
            stage,
            error.code,
        )
        return True

    def wait_for_customer_resend(
        self,
        job: dict,
        *,
        failure_code: str,
        note: str,
    ) -> None:
        """Park an expired/uncertain OTP session until the customer requests a new one."""
        now = datetime.now(timezone.utc)
        policy = resend_wait_policy(job, now=now, failure_code=failure_code, note=note)
        state, resolved_note = policy.state, policy.note
        self.jobs.update_one(
            {
                "_id": job["_id"],
                "state": job.get("state"),
                "lease_owner": self.config.worker_id,
            },
            {
                "$set": policy.fields,
                "$unset": policy.unset,
                "$push": {"audit": {
                    "state": state,
                    "note": resolved_note,
                    "at": now,
                }},
            },
        )
        self.heartbeat("degraded" if policy.resend_already_used else "ready", force=True)

    def fail_job(self, job: dict, stage: str, error: WorkerError) -> None:
        if stage == "request_otp" and hasattr(self.jobs, "find_one"):
            if self.jobs.find_one(self._otp_request_job_query(job), {"_id": 1}) is None:
                logger.info("Ignored stale OTP-request failure for job %s", job["_id"])
                return
        if self.defer_recoverable_error(job, stage, error):
            return
        now = datetime.now(timezone.utc)
        attempts = int(((job.get("attempts") or {}).get(stage)) or 0) + 1
        retryable_stb_error = stage == "stb" and error.code in RETRYABLE_STB_ERRORS
        terminal = (
            stage == "verify_otp"
            or error.code.startswith("web_")
            or (stage == "stb" and not retryable_stb_error)
            or error.code in {"provider_otp_limit", "otp_resend_destination_unconfirmed"}
            or attempts >= 2
        )
        if terminal:
            next_state = "manual_review"
        elif stage == "stb":
            next_state = "ready_stb"
        else:
            next_state = "ready_request_otp"
        fields = {
            "state": next_state,
            f"attempts.{stage}": attempts,
            "failure_code": error.code,
            "failure_message": str(error)[:300],
            "updated_at": now,
        }
        if not terminal:
            fields["next_attempt_at"] = now + timedelta(seconds=60)
        update = {
            "$set": fields,
            "$unset": {
                "lease_owner": "",
                "lease_until": "",
                "otp_ciphertext": "",
                "otp_verify_submit_started_at": "",
                "otp_verify_input_completed_at": "",
                **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
            },
            "$push": {"audit": {
                "state": next_state,
                "note": f"{stage} failed: {error.code}",
                "at": now,
            }},
        }
        self.jobs.update_one(
            self._otp_request_job_query(job) if stage == "request_otp"
            else self._owned_job_query(job, job.get("state")),
            update,
        )
        self.heartbeat("degraded", error.code, force=True)
        logger.warning("Job %s moved to %s after %s", job["_id"], next_state, error.code)

    def _owned_job_query(self, job: dict, state: str) -> dict:
        """Use the same order/device fence for checkpoints and final writes."""
        query = {
            "_id": job["_id"],
            "state": state,
            "lease_owner": self.config.worker_id,
            **_backend_snapshot(job),
        }
        token = job.get("device_fencing_token")
        if token is not None:
            query["device_fencing_token"] = token
        if job.get("cycle_number") is not None:
            query["cycle_number"] = job["cycle_number"]
            if job.get("job_kind"):
                query["job_kind"] = job["job_kind"]
        return query

    def job_still_owned(self, job: dict, state: str) -> bool:
        """Fence destructive checkpoints against an admin cancellation."""
        if not hasattr(self.jobs, "find_one"):
            return True
        query = self._owned_job_query(job, state)
        return self.jobs.find_one(query, {"_id": 1}) is not None

    def _otp_request_job_query(self, job: dict) -> dict:
        """Fence the exact number revision, not just this order's lease."""
        return {
            **self._owned_job_query(job, "ready_request_otp"),
            "otp_generation": job.get("otp_generation"),
            "mobile_ciphertext": job.get("mobile_ciphertext"),
            "lease_until": {"$type": "date", "$gt": datetime.now(timezone.utc)},
            "customer_cancelled_at": {"$exists": False},
            "customer_cancel_refund_pending": {"$ne": True},
        }

    def _require_otp_request_owned(self, job: dict) -> None:
        """Read-only input fence; it must not mark Generate OTP submitted."""
        if hasattr(self.jobs, "find_one") and self.jobs.find_one(
            self._otp_request_job_query(job), {"_id": 1},
        ) is None:
            raise WorkerError("job_state_changed", "The OTP request changed before phone input")
        self._require_device_input_owned(job)

    def _require_device_input_owned(self, job: dict | None = None) -> datetime | None:
        self._require_focus_drain_clear()
        if hasattr(self, "device_leases"):
            token = getattr(self, "_device_fencing_token", None)
            if token is None or (job is not None and token != job.get("device_fencing_token")):
                raise WorkerError("lease_lost", "The phone ownership changed before input")
            lease = self.device_leases.find_one({
                "_id": str(getattr(self.config, "device_id", "jio-stb-default")),
                "owner": self.config.worker_id,
                "fencing_token": token,
                "lease_until": {"$type": "date", "$gt": datetime.now(timezone.utc)},
                "focus_drain_state": {"$exists": False},
            }, {"_id": 1, "lease_until": 1})
            if lease is None:
                raise WorkerError("lease_lost", "The phone ownership changed before input")
            return lease.get("lease_until")

    def _require_otp_verify_owned(self, job: dict) -> None:
        query = {
            **self._owned_job_query(job, "ready_verify_otp"),
            "otp_generation": job.get("otp_generation"),
            "mobile_ciphertext": job.get("mobile_ciphertext"),
            "otp_ciphertext": job.get("otp_ciphertext"),
            "lease_until": {"$type": "date", "$gt": datetime.now(timezone.utc)},
            "customer_cancelled_at": {"$exists": False},
            "customer_cancel_refund_pending": {"$ne": True},
        }
        if otp_submitted_in_time(job):
            query.update({"otp_received_at": job["otp_received_at"],
                          "customer_action_deadline_at": job["customer_action_deadline_at"]})
        if hasattr(self.jobs, "find_one") and self.jobs.find_one(query, {"_id": 1}) is None:
            raise WorkerError("job_state_changed", "The OTP verification changed before input")
        self._require_device_input_owned(job)

    def _complete_stb_job(
        self, job: dict, *, cleanup_error: WorkerError | None = None,
    ) -> None:
        """Finish delivery only after cleanup ends, preserving activation success."""
        if cleanup_error is not None:
            # Do not normalize from an uncertain app/exit screen or retain a
            # MyJio standby assumption. The next order must prepare cold.
            self._myjio_mobile_entry_ready = False
            if not self.job_still_owned(job, "ready_stb"):
                return
            self._invalidate_application_list_ready()
        now = datetime.now(timezone.utc)
        fields = {
            "state": "completed",
            "completed_at": now,
            "updated_at": now,
            "attempts.stb": int(((job.get("attempts") or {}).get("stb")) or 0) + 1,
            "tv_cleanup_state": "needs_attention" if cleanup_error else "completed",
        }
        unset_fields = {
            "mobile_ciphertext": "",
            "otp_ciphertext": "",
            **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
            "lease_owner": "",
            "lease_until": "",
            "next_attempt_at": "",
            "failure_code": "",
            "failure_message": "",
            "recovery_state": "",
            "recovery_started_at": "",
            "recovery_deadline": "",
        }
        if cleanup_error is not None:
            fields["tv_cleanup_failure_code"] = cleanup_error.code
            note = (
                "TV activation checkpoint fulfilled; subsequent cleanup needs attention: "
                f"{cleanup_error.code}. No activation replay is permitted."
            )
        else:
            unset_fields["tv_cleanup_failure_code"] = ""
            note = (
                f"MyJio verified; {TARGET_APP_LABELS.get(str(job.get('target_app') or 'jiohotstar'), 'Jio OTT')} "
                "clear/open/exit sequence completed."
            )
        completed = self.jobs.update_one(
            self._owned_job_query(job, "ready_stb"),
            {"$set": fields, "$unset": unset_fields, "$push": {"audit": {
                "state": "completed", "note": note, "at": now,
            }}},
        )
        if completed.matched_count != 1 or cleanup_error is not None:
            return
        # Delivery is already durable. Standby is a speed optimization and
        # cannot undo it; use it only when exit/cleanup reached a known screen.
        try:
            self.prepare_post_completion_standby()
        except WorkerError as exc:
            self._myjio_mobile_entry_ready = False
            logger.warning(
                "Completed job %s; standby preparation skipped after %s",
                job["_id"], exc.code,
            )
        except Exception:
            self._myjio_mobile_entry_ready = False
            logger.exception(
                "Completed job %s; unexpected standby preparation failure", job["_id"],
            )

    def _recover_tv_activation(self, job: dict) -> bool:
        """Optional same-journal factual reconciliation, never native recovery."""
        journal = getattr(self, "_tv_journal", None)
        if journal is None or self.config.dry_run:
            return False
        try:
            from utils.jio_owner_login import SOURCE, reserves_device
            from workers.jio_tv_activation_open import TvActivationOpenCommitter
            from workers.jio_tv_input_journal import TvInputJournal

            if (not isinstance(journal, TvInputJournal) or journal._jobs is not self.jobs
                    or journal._leases is not self.device_leases
                    or type(job) is not dict or type(job.get("assigned_device_id")) is not str
                    or job["assigned_device_id"] != self.config.device_id):
                raise ValueError

            def original_owner():
                # Invoked only for unapplied facts. Exact terminal closure does
                # not invent a new lease/owner to reconcile an already-drained
                # phase. No device operation/readiness probe belongs here.
                token = getattr(self, "_device_fencing_token", None)
                if (job.get("lease_owner") != self.config.worker_id or type(token) is not int
                        or type(job.get("device_fencing_token")) is not int
                        or token != job["device_fencing_token"]):
                    raise ValueError
                logins = getattr(self, "owner_logins", None)
                login = (logins.find_one({"_id": "default", "source": SOURCE,
                                         "device_id": self.config.device_id})
                         if logins is not None else None)
                if reserves_device(login, now=datetime.now(timezone.utc)):
                    raise ValueError
                return True

            result = TvActivationOpenCommitter(journal, guard=original_owner).recover_job(job)
            return result is not None
        except Exception:  # noqa: BLE001 -- no persisted/native private details or fallback.
            raise WorkerError("tv_activation_recovery_held", "TV factual recovery held") from None

    def _process_tv_job(self, job: dict) -> None:
        """Opt-in exact job-bound dispatch; no legacy completion/recovery fallback.

        Admission stays closed. A trusted injected factory owns qualified finite
        native resources; its runtime drains before this call relinquishes the
        physical lease. No ordinary heartbeat (which reads Phone readiness).
        """
        self._require_native_tv_drain_clear()
        if self._recover_tv_activation(job):
            return
        factory = getattr(self, "_tv_runtime_factory", None)
        if not callable(factory):
            raise WorkerError("number_backend_unavailable", "This number backend is unavailable")
        failure_phase='job_validation'
        try:
            from copy import deepcopy

            from workers.jio_tv_activation_binding import (
                _BINDING, _FACT, _IDENTITY, _digest, _name, _projection, _same,
            )
            from workers.jio_tv_activation_intent import (
                _ABSENT, _BLOCKED, _DATES, _NAMES, _integer,
            )
            from workers.jio_tv_input_journal import TvActionScope
            from workers.jio_tv_request_handoff import _utc
            from workers.jio_tv_runtime import TvJobRuntime

            def activation_claim(candidate):
                # Pure pre-factory validation only. Actual journal/history and
                # original scope revalidation belong to the injected runtime;
                # constructing a factory is not native qualification/admission.
                projection = _projection(candidate)
                fact = candidate.get("tv_apps_checkpoint")
                binding = fact.get("activation_binding") if type(fact) is dict else None
                attempts = candidate.get("attempts", {})
                if (type(candidate.get("state")) is not str or candidate["state"] != "ready_stb"
                        or not _integer(candidate.get("device_fencing_token"), 1)
                        or type(attempts) is not dict or not set(attempts) <= {"request_otp", "verify_otp", "stb"}
                        or any(not _integer(value) for value in attempts.values())
                        or any(name in candidate for name in _ABSENT)
                        or any(candidate.get(name) is not None for name in _BLOCKED)
                        or any(name in candidate and candidate[name] is not False for name in (
                            "customer_cancel_refund_pending", "otp_idle_cleanup_pending",
                            "otp_input_clear_pending", "otp_postcheck_pending"))
                        or type(fact) is not dict or set(fact) != _FACT
                        or not _same(fact.get("schema"), 2)
                        or not _same(fact.get("state"), "applications_list_top")
                        or any(not _name(fact.get(name)) for name in _IDENTITY)
                        or not _same(fact["qualification_id"], candidate.get("tv_qualification_id"))
                        or type(binding) is not dict or set(binding) != _BINDING
                        or not _same(binding.get("schema"), 1)
                        or not _digest(binding.get("verify_revision"))
                        or any(not _same(binding.get(name), value) for name, value in projection.items())):
                    raise ValueError
                for name in _DATES:
                    if name in candidate:
                        _utc(candidate[name], bson=True)
                names = {*_NAMES, *_ABSENT, *_BLOCKED, "mobile_ciphertext"} - {"lease_until"}
                return {name: deepcopy(candidate[name]) for name in names if name in candidate}

            activating = type(job.get("state")) is str and job["state"] == "ready_stb"
            scope = activation_claim(job) if activating else TvActionScope.from_job(job)
            token = getattr(self, "_device_fencing_token", None)
            if (job.get("recovery_state") is not None
                    or job.get("tv_qualification_id") is None
                    or job.get("lease_owner") != self.config.worker_id
                    or job.get("assigned_device_id") != self.config.device_id
                    or type(token) is not int or token != job["device_fencing_token"]):
                raise ValueError
            current = self.jobs.find_one({"_id": job["_id"]})
            lease = self.device_leases.find_one({"_id": job["assigned_device_id"]})
            now = datetime.now(timezone.utc)
            current_scope = (activation_claim(current) if activating else TvActionScope.from_job(current))
            if (current is None or (not _same(current_scope, scope) if activating else current_scope != scope)
                    or "customer_cancelled_at" in current
                    or current.get("customer_cancel_refund_pending") is True
                    or _utc(current.get("lease_until"), bson=True) <= now
                    or lease is None or lease.get("owner") != self.config.worker_id
                    or type(lease.get("fencing_token")) is not int
                    or lease["fencing_token"] != token
                    or _utc(lease.get("lease_until"), bson=True) <= now):
                raise ValueError
            if self.config.dry_run:
                return
            lane = getattr(self, "_tv_order_lane", None)
            if lane is not None:
                from workers.jio_tv_order_lane import attached_lane
                failure_phase='obs_preparation'
                attached_lane(self).prepare_order(self, job)
            failure_phase='native_factory'
            runtime = factory(self, deepcopy(job))
            if not isinstance(runtime, TvJobRuntime):
                raise ValueError
            with runtime:
                if not runtime.uses(self.jobs, self.device_leases):
                    raise ValueError
                journal = getattr(self, "_tv_journal", None)
                if journal is not None and runtime._journal is not journal:
                    raise ValueError
                self._invalidate_legacy_tv_context()
                failure_phase='native_runtime'
                runtime.run(job)
            # Exact controller CAS already owns generation/OTP/Profile/Apps.
            # Never run the legacy prompt/state/activation/standby tail.
        except Exception as error:  # noqa: BLE001 -- do not leak provider/payload exceptions.
            lane = getattr(self, "_tv_order_lane", None)
            if lane is not None:
                # Durable stop, not a second attempt of a partly sent action.
                from workers.jio_tv_verify import verify_failure
                diagnostic=verify_failure(error)
                lane.record_failure(self, job, phase=failure_phase,diagnostic=diagnostic)
                logger.warning('TV operation held: phase=%s reason=%s',diagnostic.phase,diagnostic.reason)
            raise WorkerError("tv_runtime_held", "TV runtime held; no legacy fallback") from None

        # Separate menu-only work AFTER durable completion and native drain.
        # Failure must never undo delivery, refund, or replay activation.
        standby=getattr(self,'_tv_standby',None)
        if standby is not None:
            try:
                completed=self.jobs.find_one({'_id':job['_id']})
                if (completed is not None and completed.get('state')in {'completed','delivered'}
                        and completed.get('tv_cleanup_state')=='completed'):
                    self._require_native_tv_drain_clear()
                    standby.park(self,completed)
            except Exception:
                logger.warning('TV post-completion standby held; delivered order unchanged')





    def _require_focus_drain_clear(self, *, persisted=False) -> None:
        if getattr(self,"_obs_capture_undrained",None) is not None:
            raise WorkerError("app_screen_drain_unproved","OBS recovery has not drained")
        if getattr(self, "_app_focus_undrained", None) is not None:
            raise WorkerError("app_screen_drain_unproved", "Owned screen cleanup requires factual drain proof")
        if persisted and hasattr(self, "device_leases"):
            row = self.device_leases.find_one({"_id": self.config.device_id}, {"focus_drain_state": 1})
            if row is not None and "focus_drain_state" in row:
                raise WorkerError("app_screen_drain_unproved", "Owned screen cleanup requires factual drain proof")

    def _hold_app_focus_undrained(self, runtime) -> None:
        # The exact owned runtime and original failure remain in memory; no
        # second cleanup/restart/force kill or marker retry is automatic.
        self._app_focus_undrained = runtime
        self._app_focus_drain_marker = "intent_unknown_no_retry"
        try:
            scope = runtime._identity
            digest = hashlib.sha256(repr(scope).encode("utf-8")).hexdigest()
            result = self.device_leases.update_one({"_id": self.config.device_id,
                "owner": self.config.worker_id, "fencing_token": self._device_fencing_token,
                "focus_drain_state": {"$exists": False}},
                {"$set": {"focus_drain_state": "unproved", "focus_drain_scope_sha256": digest}})
            if result.matched_count == 1:
                self._app_focus_drain_marker = "acknowledged"
        except Exception:
            pass  # Unknown ACK retains original local hold, never resubmitted.

    def _run_legacy_stb_app_phase(self, job: dict, target_app: str, *, before_sensitive_step,
                                  on_activation_step) -> None:
        """Explicit per-real-job screen composition, never default activation.

        The factory owns and drains its producer before this phase returns or
        raises, so the outer worker cannot relinquish its device lease while a
        native OCR/source owner is still outstanding. No failed factory falls
        back to unverified legacy input.
        """
        # Fallback for a pre-existing/same-number job that did not enter the
        # normal request lane. The durable per-order marker prevents a repeat.
        if self._obs_order_enabled():
            self._start_obs_order_preparation(job,self._owned_job_query(job,"ready_stb"),before_sensitive_step)
            self._wait_obs_order_preparation(job)
        options = dict(clear_data=bool(job.get("clear_app_data", True)),
                       open_app=bool(job.get("open_app", True)),
                       before_sensitive_step=before_sensitive_step,
                       on_activation_step=on_activation_step)
        factory = getattr(self, "_app_focus_runtime_factory", None)
        if factory is None or target_app not in TARGET_APP_LABELS:
            self.clear_and_open_app(target_app, **options)
            return
        runtime = None
        try:
            from workers.jio_app_focus_runtime import FocusJobRuntimeFactory, FocusJobRuntime
            if type(factory) is not FocusJobRuntimeFactory:
                raise ValueError
            runtime = factory(self, job)
            if type(runtime) is not FocusJobRuntime or runtime._worker is not self:
                raise ValueError
            with runtime:
                navigator = runtime.navigator

                self.clear_and_open_app(target_app, **{**options,
                    "before_sensitive_step": runtime.require_current, "app_focus": navigator,
                    "app_focus_runtime": runtime})
        except Exception:
            if runtime is not None:
                try:
                    info=runtime.refusal_diagnostic()
                    logger.warning(
                        "Sony focus refusal: phase=%s label=%s source_stage=%s source_kind=%s producer_drained=%s",
                        info['phase'],info['label'],info['source_stage'],info['source_kind'],info['producer_drained'],
                    )
                    final=runtime.final_check_diagnostic()
                    logger.warning(
                        "Sony final check: cause=%s guard=%s read=%s boundary=%s error=%s source_ms=%s frame_age_after_guard_ms=%s reader_stage=%s reader_kind=%s reader_ms=%s",
                        final['cause'],final['guard'],final['read'],final['boundary'],final['error'],
                        final['source_ms'],final['frame_age_after_guard_ms'],
                        final['reader_stage'],final['reader_kind'],final['reader_ms'],
                    )
                except Exception:
                    logger.warning("Sony focus refusal: diagnostic unavailable")
            if getattr(self, "_app_focus_undrained", None) is not None:
                raise WorkerError("app_screen_drain_unproved", "Owned screen cleanup requires factual drain proof") from None
            raise WorkerError("app_screen_unverified", "STB focused-label verification held") from None


    def _obs_order_enabled(self):
        return (getattr(self.config,"obs_order_reset_enabled",False)is True
                and not getattr(self.config,"dry_run",False))

    def _start_obs_order_preparation(self,job,query,guard):
        if not self._obs_order_enabled():return
        try:
            from workers.jio_obs_order_reset import ObsOrderPreparation
            current=getattr(self,"_obs_order_preparation",None)
            if current is None:
                current=ObsOrderPreparation(self.jobs)
                self._obs_order_preparation=current
            current.start(job['_id'],query,guard)
        except Exception:
            raise WorkerError('app_screen_unverified','OBS order preparation was not confirmed')from None

    def _wait_obs_order_preparation(self,job):
        if not self._obs_order_enabled():return
        try:
            current=getattr(self,"_obs_order_preparation",None)
            if current is None:raise ValueError
            current.wait(job['_id'])
        except Exception:
            raise WorkerError('app_screen_unverified','OBS capture recovery is not verified')from None

    def _drain_obs_order_preparation(self):
        current=getattr(self,"_obs_order_preparation",None)
        if current is None:return
        try:current.drain()
        except Exception:
            self._obs_capture_undrained=current
            logger.warning('jio_obs_order_reset drain=unproved')

    def process_job(self, job: dict) -> None:
        self._require_focus_drain_clear()
        if type(job.get("number_backend")) is str and job["number_backend"] == "tv":
            self._process_tv_job(job)
            return
        self._require_legacy_tv_lane_clear()
        _require_legacy_backend({"number_backend": self.number_backend()})
        _require_legacy_backend(job)
        if not self.job_still_owned(job, job["state"]):
            return
        self.heartbeat("working", force=True)
        if self.config.dry_run:
            logger.info("Dry-run claimed %s in state %s; no device action taken", job["_id"], job["state"])
            self.release_dry_run(job)
            self.heartbeat("ready", force=True)
            return
        state = job["state"]
        if state == "ready_request_otp":
            now = datetime.now(timezone.utc)
            window = customer_window_fields(job, now)
            if customer_window_elapsed(window, now):
                self.wait_for_customer_resend({**job, **window}, failure_code="customer_action_timeout",
                                             note="Customer input deadline ended; owner review required.")
                return
        if (state == "ready_verify_otp" and job.get("number_backend", "adb")
                != self.number_backend()):
            self.fail_job(job, "verify_otp", WorkerError(
                "web_backend_changed", "The number backend changed during this OTP request. Restore its original backend or review the order.",
            ))
            return
        if state == "otp_retry_hold":
            self.resume_held_customer_otp(job)
            return
        if (state == "ready_verify_otp" and job.get("otp_input_clear_pending") is True
                and isinstance(job.get("otp_rejection_event_key"), str)):
            # Rejection is durable before the old cells are cleared. A restart
            # resumes its transition, never types that rejected code again.
            self.requeue_rejected_customer_otp(job)
            return
        if state == "ready_stb" and isinstance(job.get("tv_activation_step_at"), datetime):
            # A crash after activation cannot prove whether exit/post-clear
            # finished. Never replay Open or destructive Clear Data from that
            # checkpoint; retain delivery and require cold next-order setup.
            self._complete_stb_job(
                job,
                cleanup_error=WorkerError(
                    "tv_cleanup_interrupted",
                    "Worker restarted after the durable TV activation checkpoint",
                ),
            )
            self.heartbeat("ready", force=True)
            return
        if job.get("recovery_state") == "paused_infrastructure":
            try:
                # A locked phone does not move the TV. Keep the durable Aha
                # position so an idle/unlock interval cannot force the full
                # Home -> Settings traversal on the next order. A transport
                # or remote failure still invalidates the uncertain position.
                if not self._web_enabled() or state == "ready_stb":
                    if job.get("failure_code") != "phone_locked":
                        self._invalidate_application_list_ready()
                    self.device.recover_transport()
            except WorkerError as exc:
                self.defer_recoverable_error(job, "device", exc)
                return

        if state == "ready_verify_otp":
            expires_at = self._aware_datetime(job.get("otp_expires_at"))
            web_postcheck = self._web_enabled() and isinstance(job.get("otp_verify_submit_started_at"), datetime)
            if (expires_at is not None and expires_at <= datetime.now(timezone.utc)
                    and not web_postcheck and not otp_submitted_in_time(job)):
                self.wait_for_customer_resend(
                    job,
                    failure_code="otp_window_expired_during_recovery",
                    note="The preserved OTP expired; waiting for customer-confirmed resend.",
                )
                return
        if state == "ready_request_otp":
            stage = "request_otp"
            now = datetime.now(timezone.utc)
            provider_retry_deadline = self._aware_datetime(job.get("provider_request_retry_deadline"))
            if (job.get("failure_code") in PROVIDER_REQUEST_RETRY_CODES
                    and provider_retry_deadline is not None and provider_retry_deadline <= now):
                self._defer_provider_request_rejection(
                    job, WorkerError(str(job["failure_code"]), "Provider retry window expired"),
                )
                return
            prior_submit = job.get("otp_submit_started_at")
            if (isinstance(prior_submit, datetime) and job.get("number_backend", "adb")
                    != self.number_backend()):
                self.fail_job(job, stage, WorkerError(
                    "web_backend_changed", "An interrupted OTP request belongs to a different number backend.",
                ))
                return
            if isinstance(prior_submit, datetime) and not self._web_enabled():
                if prior_submit.tzinfo is None:
                    prior_submit = prior_submit.replace(tzinfo=timezone.utc)
                prior_expiry = prior_submit + timedelta(
                    seconds=self.config.otp_timeout_seconds
                )
                if prior_expiry > now:
                    generation = int(job.get("otp_generation") or 0) + 1
                    self.jobs.update_one(
                        self._otp_request_job_query(job),
                        {"$set": {
                            "state": "awaiting_customer_otp",
                            "otp_generation": generation,
                            "otp_expires_at": prior_expiry,
                            "updated_at": now,
                            "attempts.request_otp": int(
                                ((job.get("attempts") or {}).get("request_otp")) or 0
                            ) + 1,
                            "otp_request_warning": "recovered_submit_checkpoint",
                            "otp_request_confirmed": False,
                            "otp_postcheck_pending": True,
                        }, "$unset": {
                            "lease_owner": "", "lease_until": "", "next_attempt_at": "",
                            "failure_code": "", "failure_message": "",
                            "otp_ciphertext": "",
                            **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
                        }, "$push": {"audit": {
                            "state": "awaiting_customer_otp",
                            "note": "Recovered an interrupted Generate OTP submission without sending another OTP.",
                            "at": now,
                        }}},
                    )
                    self.heartbeat("ready", force=True)
                    return
                self.jobs.update_one(
                    self._otp_request_job_query(job),
                    {"$set": {
                        "state": "awaiting_customer_resend",
                        "failure_code": "otp_request_window_expired",
                        "failure_message": "The previous OTP request window expired.",
                        "resend_available_at": now,
                        "updated_at": now,
                    }, "$unset": {
                        "otp_submit_started_at": "",
                        "lease_owner": "",
                        "lease_until": "",
                        **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
                    }, "$push": {"audit": {
                        "state": "awaiting_customer_resend",
                        "note": "Interrupted OTP request expired; waiting for customer-confirmed resend.",
                        "at": now,
                    }}},
                )
                self.heartbeat("ready", force=True)
                return
            otp_submit_started = False
            web_request_id = None
            if self._web_enabled():
                web_request_id = job.get("web_request_id") if isinstance(prior_submit, datetime) else None
                web_request_id = web_request_id or (
                    f"{job['_id']}:{int(job.get('otp_generation') or 0)}:"
                    f"{int(job.get('otp_expiry_requeues') or 0)}:{int(job.get('mobile_change_count') or 0)}"
                )

            def checkpoint_otp_submit() -> None:
                nonlocal otp_submit_started, job
                self._require_otp_request_owned(job)
                checkpoint_backend = self.number_backend()
                checkpoint = self.jobs.update_one(
                    self._otp_request_job_query(job),
                    {"$set": {
                        "otp_submit_started_at": datetime.now(timezone.utc),
                        "number_backend": checkpoint_backend,
                        **({"web_request_id": web_request_id} if web_request_id else {}),
                        "updated_at": datetime.now(timezone.utc),
                    }},
                )
                if checkpoint.matched_count != 1:
                    raise WorkerError(
                        "lease_lost", "The OTP request lease changed before submission"
                    )
                # A supported legacy job can acquire its binding at this CAS.
                # Subsequent guards must use the acknowledged new identity,
                # never the old absent-field snapshot or a freshly reread mode.
                job = {**job, "number_backend": checkpoint_backend}
                otp_submit_started = True

            post_submit_warning: WorkerError | None = None
            request_outcome = OTP_REQUESTED
            try:
                if self._obs_order_enabled():
                    self._start_obs_order_preparation(job,self._otp_request_job_query(job),
                        lambda:self._require_otp_request_owned(job))
                mobile = self.decrypt(job["mobile_ciphertext"])
                request_options = {
                    "before_submit": checkpoint_otp_submit,
                    "before_input": lambda: self._require_otp_request_owned(job),
                }
                if self._obs_order_enabled():
                    request_options['before_generate']=lambda:self._wait_obs_order_preparation(job)
                if self._web_enabled():
                    request_options["web_request_id"] = web_request_id
                if job.get("otp_expiry_requeues"):
                    request_options["allow_current_otp_resend"] = True
                if job.get("failure_code") in PROVIDER_REQUEST_RETRY_CODES:
                    request_options["reuse_provider_retry"] = True
                request_outcome = self.request_otp(mobile, **request_options)
                # Already-registered mobile can return without Generate OTP.
                self._wait_obs_order_preparation(job)
            except WorkerError as exc:
                if self._web_enabled() and exc.code.startswith("web_"):
                    # A timeout after an API POST cannot prove OTP dispatch.
                    # Keep the encrypted pending marker; never prompt the
                    # customer or replay the request on that uncertainty.
                    self.fail_job(job, stage, exc)
                    return
                if exc.code in PROVIDER_REQUEST_RETRY_CODES:
                    self._defer_provider_request_rejection(job, exc)
                    return
                if exc.code == "provider_otp_limit":
                    self.fail_job(job, stage, exc)
                    return
                if not otp_submit_started:
                    if exc.code in {"job_state_changed", "lease_lost"}:
                        logger.info("Stopped stale OTP request for job %s", job["_id"])
                        return
                    self.fail_job(job, stage, exc)
                    return
                # Generate OTP may already have reached Jio. Wait for that OTP
                # instead of retrying immediately and spamming the customer.
                post_submit_warning = exc
            except Exception as exc:
                logger.exception("Unexpected OTP-request failure for %s", job["_id"])
                if not otp_submit_started:
                    self.fail_job(job, stage, WorkerError("unexpected_request_error", type(exc).__name__))
                    return
                post_submit_warning = WorkerError(
                    "unexpected_post_submit_error", type(exc).__name__
                )
            now = datetime.now(timezone.utc)
            if request_outcome == OTP_PROVIDER_LIMIT:
                self.fail_job(
                    job, stage,
                    WorkerError(
                        "provider_otp_limit",
                        "MyJio rejected the fresh OTP request because its resend limit/cooldown is active. Please wait; the order needs manual help.",
                    ),
                )
                return
            if request_outcome == MOBILE_ALREADY_REGISTERED:
                transitioned = self.jobs.update_one(
                    self._otp_request_job_query(job),
                    {
                        "$set": {
                            "state": "ready_stb",
                            "myjio_verified_at": now,
                            "same_mobile_reused_at": now,
                            "customer_actions_closed_at": now,
                            "customer_actions_closed_reason": "same_mobile_verified",
                            "updated_at": now,
                        },
                        "$unset": {
                            "otp_ciphertext": "",
                            "otp_expires_at": "",
                            **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
                            "otp_submit_started_at": "",
                            "otp_verify_submit_started_at": "",
                            "otp_verify_input_completed_at": "",
                            "next_attempt_at": "",
                            "failure_code": "",
                            "failure_message": "",
                            "recovery_state": "",
                            "recovery_started_at": "",
                            "recovery_deadline": "",
                            "provider_request_retry_deadline": "",
                            "provider_request_retry_count": "",
                            "tv_activation_step_at": "",
                            "tv_activation_notice_sent_at": "",
                            "tv_activation_notice_lock_until": "",
                        },
                        "$push": {"audit": {
                            "state": "ready_stb",
                            "note": "Target mobile was already registered; skipped OTP and continued to STB.",
                            "at": now,
                        }},
                    },
                )
                if not transitioned.matched_count:
                    self.fail_job(
                        job,
                        stage,
                        WorkerError("job_state_changed", "Job changed during same-mobile reuse"),
                    )
                    return
                state = "ready_stb"
                job = {**job, "state": state}
            else:
                generation = int(job.get("otp_generation") or 0) + 1
                request_confirmed = request_outcome == OTP_REQUESTED and post_submit_warning is None
                awaiting_fields = {
                    "state": "awaiting_customer_otp",
                    "number_backend": self.number_backend(),
                    **({"web_request_id": web_request_id} if web_request_id else {}),
                    "otp_generation": generation,
                    **(customer_window_fields(job, now) if request_confirmed else
                       {"otp_expires_at": now + timedelta(seconds=self.config.otp_timeout_seconds)}),
                    "invalid_otp_entries": 0,
                    "otp_request_confirmed": request_confirmed,
                    "otp_postcheck_pending": not request_confirmed,
                    "updated_at": now,
                    "attempts.request_otp": int(((job.get("attempts") or {}).get("request_otp")) or 0) + 1,
                }
                if post_submit_warning is not None:
                    awaiting_fields["otp_request_warning"] = post_submit_warning.code
                elif not request_confirmed:
                    awaiting_fields["otp_request_warning"] = "otp_request_unconfirmed"
                self.jobs.update_one(
                    self._otp_request_job_query(job),
                    {"$set": awaiting_fields, "$unset": {
                        "lease_owner": "",
                        "lease_until": "",
                        "otp_ciphertext": "",
                        "next_attempt_at": "",
                        "failure_code": "",
                        "failure_message": "",
                        "otp_retry_reason": "",
                        "otp_verify_submit_started_at": "",
                        "otp_verify_input_completed_at": "",
                        "recovery_state": "",
                        "recovery_started_at": "",
                        "recovery_deadline": "",
                        "provider_request_retry_deadline": "",
                        "provider_request_retry_count": "",
                        **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
                    }, "$push": {"audit": {
                        "state": "awaiting_customer_otp",
                        "note": (
                            f"MyJio OTP submit checkpoint reached; post-check warning: {post_submit_warning.code}."
                            if post_submit_warning is not None
                            else "MyJio OTP requested; waiting for customer."
                        ),
                        "at": now,
                    }}},
                )
                self.heartbeat("ready", force=True)
                return

        stage = "verify_otp"
        activation_durable = False
        try:
            if state == "ready_verify_otp":
                mobile = self.decrypt(job["mobile_ciphertext"])
                otp = self.decrypt(job["otp_ciphertext"])

                def checkpoint_verify_submit() -> None:
                    checkpoint = self.jobs.update_one(
                        {
                            "_id": job["_id"],
                            "lease_owner": self.config.worker_id,
                            "state": "ready_verify_otp",
                            **_backend_snapshot(job),
                        },
                        {"$set": {
                            "otp_verify_submit_started_at": datetime.now(timezone.utc),
                            "updated_at": datetime.now(timezone.utc),
                        }},
                    )
                    if checkpoint.matched_count != 1:
                        raise WorkerError(
                            "lease_lost",
                            "The OTP verification lease changed before input",
                        )

                def checkpoint_verify_input_completed() -> None:
                    checkpoint = self.jobs.update_one(
                        {
                            "_id": job["_id"],
                            "lease_owner": self.config.worker_id,
                            "state": "ready_verify_otp",
                            **_backend_snapshot(job),
                        },
                        {"$set": {
                            "otp_verify_input_completed_at": datetime.now(timezone.utc),
                            "updated_at": datetime.now(timezone.utc),
                        }},
                    )
                    if checkpoint.matched_count != 1:
                        raise WorkerError(
                            "lease_lost",
                            "The OTP verification lease changed after input",
                        )

                def checkpoint_rejection_before_clear() -> None:
                    self._require_otp_verify_owned(job)
                    generation = job.get("otp_generation")
                    if type(generation) is not int or generation < 0:
                        raise WorkerError("job_state_changed", "OTP generation could not be verified")
                    total = job.get("invalid_otp_entries_total", job.get("invalid_otp_entries"))
                    if total is None:
                        total = 0
                    if type(total) is not int or total < 0:
                        total = CUSTOMER_OTP_RETRY_LIMIT
                    event_key = f"{generation}:{total + 1}"
                    now = datetime.now(timezone.utc)
                    query = {
                        **self._owned_job_query(job, "ready_verify_otp"),
                        "otp_generation": generation,
                        "mobile_ciphertext": job.get("mobile_ciphertext"),
                        "otp_ciphertext": job.get("otp_ciphertext"),
                        **({"otp_expires_at": job.get("otp_expires_at"),
                            "otp_received_at": job.get("otp_received_at"),
                            "customer_action_deadline_at": job.get("customer_action_deadline_at")}
                           if otp_submitted_in_time(job) else {"otp_expires_at": {"$gt": now}}),
                        "lease_until": {"$type": "date", "$gt": now},
                        "customer_cancelled_at": {"$exists": False},
                        "customer_cancel_refund_pending": {"$ne": True},
                    }
                    rejection_fields = {
                        "otp_rejection_event_key": event_key,
                        "otp_rejection_generation": generation,
                        "otp_rejection_detected_at": now,
                        "otp_input_clear_pending": True,
                    }
                    result = self.jobs.update_one(query, {"$set": rejection_fields})
                    if result.matched_count != 1:
                        raise WorkerError("job_state_changed", "OTP request changed before rejection notice")
                    job.update(rejection_fields)
                extra_options = {"on_rejection": checkpoint_rejection_before_clear}
                if self._web_enabled():
                    if not isinstance(job.get("web_request_id"), str) or not job["web_request_id"]:
                        raise WorkerError("web_otp_context_missing", "The saved web OTP request identity is missing.")
                    extra_options["web_request_id"] = job["web_request_id"]
                    if otp_submitted_in_time(job):
                        extra_options["customer_deadline_accepted"] = True
                if job.get("otp_correction_requires_clear") is True:
                    extra_options["force_clear_before_input"] = True
                self.verify_otp(
                    mobile,
                    otp,
                    before_submit=checkpoint_verify_submit,
                    after_submit=checkpoint_verify_input_completed,
                    submitted_before=isinstance(job.get("otp_verify_submit_started_at"), datetime),
                    input_completed_before=isinstance(job.get("otp_verify_input_completed_at"), datetime),
                    before_input=lambda: self._require_otp_verify_owned(job),
                    **extra_options,
                )
                now = datetime.now(timezone.utc)
                # Persist a durable boundary before the STB action and remove
                # the consumed OTP. A crash after this point resumes only the
                # TV step and never asks the customer for the same OTP again.
                transitioned = self.jobs.update_one(
                    {
                        "_id": job["_id"],
                        "lease_owner": self.config.worker_id,
                        "state": "ready_verify_otp",
                        **_backend_snapshot(job),
                    },
                    {
                        "$set": {
                            "state": "ready_stb",
                            "myjio_verified_at": now,
                            "customer_actions_closed_at": now,
                            "customer_actions_closed_reason": "verified_number",
                            "updated_at": now,
                            "attempts.verify_otp": int(
                                ((job.get("attempts") or {}).get("verify_otp")) or 0
                            ) + 1,
                        },
                        "$unset": {
                            "otp_ciphertext": "",
                            "otp_verify_submit_started_at": "",
                            "otp_verify_input_completed_at": "",
                            "next_attempt_at": "",
                            "failure_code": "",
                            "failure_message": "",
                            "recovery_state": "",
                            "recovery_started_at": "",
                            "recovery_deadline": "",
                            "tv_activation_step_at": "",
                            "tv_activation_notice_sent_at": "",
                            "tv_activation_notice_lock_until": "",
                            **dict.fromkeys(OTP_CORRECTION_PHASE_FIELDS, ""),
                        },
                        "$push": {"audit": {
                            "state": "ready_stb",
                            "note": "MyJio OTP verified; ready for the STB step.",
                            "at": now,
                        }},
                    },
                )
                if not transitioned.matched_count:
                    raise WorkerError(
                        "job_state_changed",
                        "The automation job changed while OTP verification completed",
                    )
                state = "ready_stb"
                job = {**job, "state": state}
            stage = "stb"
            if not self.job_still_owned(job, "ready_stb"):
                logger.info(
                    "Stopped job %s before the STB checkpoint because its state or fence changed",
                    job["_id"],
                )
                self.heartbeat("ready", force=True)
                return
            target_app = str(job.get("target_app") or "jiohotstar")

            def before_sensitive_stb_step() -> None:
                if not self.job_still_owned(job, "ready_stb"):
                    raise WorkerError(
                        "job_no_longer_owned",
                        "The order or device lease changed before the next TV action",
                    )
                self._require_device_input_owned(job)

            def record_tv_activation_step() -> None:
                nonlocal activation_durable
                now = datetime.now(timezone.utc)
                try:
                    result = self.jobs.update_one(
                        self._owned_job_query(job, "ready_stb"),
                        {"$set": {
                            "tv_activation_step_at": now,
                            "tv_cleanup_state": "in_progress",
                            "updated_at": now,
                        }, "$push": {
                            "audit": {
                                "state": "ready_stb",
                                "note": "TV app Open control acknowledged; launch and cleanup continue.",
                                "at": now,
                            },
                        }},
                    )
                except Exception as exc:
                    # A temporary DB outage must not strand the TV app at its
                    # Continue screen. Normal completion remains recoverable.
                    logger.warning(
                        "Could not checkpoint TV activation step for %s: %s",
                        job["_id"], type(exc).__name__,
                    )
                    return
                if result.matched_count != 1:
                    raise WorkerError(
                        "job_no_longer_owned",
                        "The order changed before the TV activation checkpoint",
                    )
                # Only an acknowledged durable checkpoint may convert a
                # later cleanup failure into fulfilled activation.
                activation_durable = True

            self._run_legacy_stb_app_phase(
                job, target_app,
                before_sensitive_step=before_sensitive_stb_step,
                on_activation_step=record_tv_activation_step,
            )
        except WorkerError as exc:
            if exc.code == "app_screen_drain_unproved":
                raise  # Do not fail/complete/retry or release the original lane.
            if exc.code == "job_no_longer_owned":
                logger.info("Stopped job %s after its state or device lease changed", job["_id"])
                self.heartbeat("ready", force=True)
            elif stage == "stb" and activation_durable:
                self._complete_stb_job(job, cleanup_error=exc)
                self.heartbeat("ready", force=True)
            elif stage == "verify_otp" and exc.code == "customer_otp_rejected":
                self.requeue_rejected_customer_otp(job)
            elif stage == "verify_otp" and exc.code in {"provider_otp_expired", "provider_otp_not_accepted"}:
                self.wait_for_customer_resend(job, failure_code=exc.code,
                    note=("Jio explicitly reported an expired OTP. Request one fresh OTP." if exc.code == "provider_otp_expired"
                          else "Jio did not accept this OTP; expiry was not confirmed. Request a fresh OTP if needed."))
            elif stage == "verify_otp" and exc.code in INFRASTRUCTURE_RECOVERY_ERRORS:
                self.defer_recoverable_error(job, stage, exc)
            elif stage == "verify_otp" and exc.code in RETRYABLE_VERIFY_ERRORS:
                self.defer_verify_interruption(job, exc)
            else:
                self.fail_job(job, stage, exc)
            return
        except Exception as exc:
            logger.exception("Unexpected %s failure for %s", stage, job["_id"])
            unexpected = WorkerError(
                f"unexpected_{stage}_error", type(exc).__name__
            )
            if stage == "stb" and activation_durable:
                self._complete_stb_job(job, cleanup_error=unexpected)
                self.heartbeat("ready", force=True)
            elif stage == "verify_otp" and job.get("otp_ciphertext"):
                self.defer_verify_interruption(job, unexpected)
            else:
                self.fail_job(job, stage, unexpected)
            return

        self._complete_stb_job(job)
        self.heartbeat("ready", force=True)

    def owner_login_tick(self) -> bool:
        self._require_legacy_tv_lane_clear()
        from workers.jio_owner_login import process_owner_login
        return process_owner_login(self)

    def run_once(self) -> bool:
        self._require_focus_drain_clear()
        if self._tv_lane_pending(reconcile=True):
            self.heartbeat("held", "tv_history_held")
            return False
        if self.owner_login_tick():
            self.heartbeat("owner_login")
            return False
        self.refresh_number_backend()
        self.heartbeat("ready")
        job = self.claim_job()
        if job is None:
            try:
                if (getattr(self, "_device_fencing_token", None) is not None
                        and not self.config.dry_run):
                    tv_cleaned = (callable(getattr(self, "_tv_runtime_factory", None))
                                  and self._prepare_tv_idle_cleanup_if_idle())
                    if not tv_cleaned and not getattr(self, "_unavailable_number_lane", False):
                        self.postcheck_waiting_otp_request()
                        self.prepare_expired_otp_standby_if_idle()
                standby = getattr(self, "_tv_standby", None)
                if standby is not None and not getattr(self, "_unavailable_number_lane", False):
                    try:
                        standby.tick(self)
                    except Exception:
                        # Standby never cancels/refunds an order. Unknown
                        # input/native drain remains held by existing guards.
                        logger.warning("Idle TV standby deferred; no OTP or activation replay")
            finally:
                self.release_device_lease()
            return False
        try:
            self.process_job(job)
        finally:
            self._drain_obs_order_preparation()
            # A terminal/manual/deferred job must never block the next queued
            # order merely because this process exits between loop iterations.
            self.release_device_lease()
        return True


    def _report_recovery_health(
        self, state: str, error_code: str | None = None
    ) -> None:
        """A DB outage must not terminate the worker while it is recovering."""
        try:
            self.heartbeat(state, error_code, force=True)
        except PyMongoError:
            logger.warning("Worker health update deferred while MongoDB is unavailable")

    def run_forever(
        self,
        *,
        initial_preflight_error: WorkerError | None = None,
    ) -> None:
        logger.info(
            "Jio worker started (%s, dry_run=%s, clear_data=%s, speed_profile=%s)",
            self.config.worker_id,
            self.config.dry_run,
            self.config.stb_clear_data_enabled,
            "experimental-three-second" if bool(getattr(self.config, "experimental_fast_mode", False)) else "baseline",
        )
        device_ready = initial_preflight_error is None
        recovery_error_code = (
            initial_preflight_error.code if initial_preflight_error is not None else None
        )
        next_phone_probe=0.0
        if initial_preflight_error is not None:
            logger.warning(
                "Worker will stay online while waiting for device recovery after %s",
                initial_preflight_error.code,
            )
        while True:
            try:
                self._require_focus_drain_clear(persisted=True)
                self._require_native_tv_drain_clear()
            except (WorkerError, PyMongoError) as exc:
                code = exc.code if isinstance(exc, WorkerError) else "database_unavailable"
                self._report_recovery_health("held", code)
                time.sleep(max(int(getattr(self.config, "poll_seconds", 2) or 2), 1))
                continue
            try:
                if self._tv_lane_pending(reconcile=True):
                    self._report_recovery_health("held", "tv_history_held")
                    time.sleep(max(int(getattr(self.config, "poll_seconds", 2) or 2), 1))
                    continue
                # Owner recovery must remain reachable while expired Web auth
                # or a disconnected phone prevents ordinary preflight.
                if self.owner_login_tick():
                    self._report_recovery_health("owner_login")
                    time.sleep(max(int(getattr(self.config, "poll_seconds", 2) or 2), 1))
                    continue
                if self.refresh_number_backend():
                    # Revalidate the chosen mode, including a previously
                    # unavailable ADB phone. No order was claimed during it.
                    device_ready = False
                # Mode/owner storage IO can outlive the earlier empty-lane
                # read. Recheck before transport recovery or ordinary input.
                self._require_legacy_tv_lane_clear()
            except WorkerError as exc:
                if exc.code in DEVICE_RECOVERY_ERRORS and not self._web_enabled():
                    # TV mode bootstrap reads the phone boot ID before the
                    # ordinary transport-recovery branch. An unplugged phone
                    # must remain degraded in THIS loop, not terminate the
                    # scheduled worker and wait for another process restart.
                    device_ready=False;recovery_error_code=exc.code;next_phone_probe=0.0
                    self._report_recovery_health("degraded",exc.code)
                    time.sleep(max(int(getattr(self.config,"foreground_retry_seconds",15)or 15),5))
                    continue
                if exc.code != "tv_history_held":
                    raise
                self._report_recovery_health("held", "tv_history_held")
                time.sleep(max(int(getattr(self.config, "poll_seconds", 2) or 2), 1))
                continue
            except PyMongoError:
                self._report_recovery_health("degraded", "database_unavailable")
                time.sleep(max(int(getattr(self.config, "poll_seconds", 2) or 2), 1))
                continue
            if device_ready and not self._web_enabled() and time.monotonic()>=next_phone_probe:
                try:
                    self._probe_phone_readiness()
                except WorkerError as exc:
                    device_ready=False;recovery_error_code=exc.code
                    self._report_recovery_health('degraded',exc.code)
                    time.sleep(max(int(getattr(self.config,'poll_seconds',2) or 2),1))
                    continue
                next_phone_probe=time.monotonic()+5
            if not device_ready:
                try:
                    if not self._web_enabled():
                        if recovery_error_code != "phone_locked":
                            self._invalidate_application_list_ready()
                        self.device.recover_transport()
                    self.preflight()
                except KeyboardInterrupt:
                    self._report_recovery_health("stopped")
                    raise
                except WorkerError as exc:
                    recovery_error_code = exc.code
                    self._report_recovery_health("degraded", exc.code)
                    logger.warning(
                        "Worker waiting for device recovery after %s", exc.code
                    )
                    time.sleep(max(
                        int(getattr(
                            self.config, "foreground_retry_seconds", 15
                        ) or 15),
                        5,
                    ))
                    continue
                except Exception:
                    self._report_recovery_health(
                        "degraded", "unexpected_preflight_recovery_error"
                    )
                    logger.exception("Unexpected device recovery failure")
                    time.sleep(30)
                    continue
                device_ready = True
                next_phone_probe=time.monotonic()+5
                standby=getattr(self,"_tv_standby",None)
                if standby is not None:standby.phone_reconnected()
                logger.info("Device connection recovered; queue processing resumed")
            try:
                worked = self.run_once()
            except KeyboardInterrupt:
                self._report_recovery_health("stopped")
                raise
            except WorkerError as exc:
                if exc.code in DEVICE_RECOVERY_ERRORS:
                    device_ready=False;recovery_error_code=exc.code;next_phone_probe=0.0
                self._report_recovery_health("degraded", exc.code)
                logger.warning("Worker loop error: %s", exc.code)
                worked = False
            except PyMongoError:
                self._report_recovery_health("degraded", "database_unavailable")
                logger.warning("Worker loop deferred while MongoDB is unavailable")
                worked = False
            except Exception:
                self._report_recovery_health(
                    "degraded", "unexpected_worker_loop_error"
                )
                logger.exception("Worker loop error")
                worked = False
            if not worked:
                # A synchronous cold TV/MyJio standby can take minutes. An
                # order arriving during it cannot be claimed, which looks
                # like a dead worker despite a healthy ADB connection. Keep
                # the queue poll responsive; the first order prepares only
                # what it needs, and completed orders still park both screens.
                time.sleep(self.config.poll_seconds)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Local MyJio/Jio OTT automation worker")
    parser.add_argument("--preflight", action="store_true", help="Check Mongo, ADB, packages, and Bluetooth, then exit")
    parser.add_argument("--once", action="store_true", help="Process at most one queued job, then exit")
    parser.add_argument(
        "--reset-tv-checkpoint", action="store_true",
        help="While idle, forget the parked TV position; sends no TV/phone input",
    )
    return parser


def main(argv=None, *, app_focus_runtime_factory=None, tv_setup=None) -> int:
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    log_dir = Path.cwd() / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    file_handler = RotatingFileHandler(
        log_dir / "jio_worker.log",
        maxBytes=2_000_000,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logging.basicConfig(level=level, handlers=[file_handler, stream_handler])
    args = build_parser().parse_args(argv)
    config = WorkerConfig.from_env()
    worker = JioWorker(config, app_focus_runtime_factory=app_focus_runtime_factory)
    if tv_setup is not None:
        from workers.jio_tv_production import TvProductionSetup
        if type(tv_setup) is not TvProductionSetup:
            logger.error("TV startup admission held; no order route changed")
            return 2
        try:
            tv_setup.install(worker)
        except Exception:
            logger.error("TV startup admission held; no order route changed")
            return 2

    if app_focus_runtime_factory is not None:
        logger.info("Sony screen correction enabled; unknown focus blocks selection")
    try:
        worker._require_focus_drain_clear(persisted=True)
    except WorkerError as exc:
        logger.error("Worker admission held: %s", exc.code)
        return 2
    except PyMongoError:
        logger.error("Worker admission held: database_unavailable")
        if args.preflight or args.once:
            return 2
        # Preserve the ordinary continuous worker's outage recovery, but its
        # first loop rechecks the barrier BEFORE owner/preflight/device input.
        worker.run_forever(initial_preflight_error=WorkerError(
            "database_unavailable", "Admission storage is temporarily unavailable"))
        return 0
    if getattr(args, "reset_tv_checkpoint", False):
        if worker.reset_parked_tv_checkpoint_if_idle():
            logger.info("Parked TV checkpoint reset; next TV setup will use the calibrated route")
            return 0
        logger.warning("TV checkpoint reset skipped: device lease or live order is busy")
        return 2
    initial_preflight_error: WorkerError | None = None
    try:
        worker.preflight()
    except (WorkerError, PyMongoError) as exc:
        error_code = exc.code if isinstance(exc, WorkerError) else "database_unavailable"
        try:
            worker.heartbeat("degraded", error_code, force=True)
        except PyMongoError:
            logger.warning("Failed preflight status deferred while MongoDB is unavailable")
        logger.error("Worker preflight failed: %s", error_code)
        if args.preflight or args.once:
            return 2
        # A continuously scheduled worker must not disappear merely because
        # the authorized phone is temporarily unplugged, locked, or rebooting.
        # It stays degraded without claiming jobs and resumes after preflight.
        initial_preflight_error = (
            exc if isinstance(exc, WorkerError)
            else WorkerError(error_code, "MongoDB is temporarily unavailable")
        )
    if args.preflight:
        return 0
    if args.once:
        worker.run_once()
        return 0
    worker.run_forever(initial_preflight_error=initial_preflight_error)
    return 0



if __name__ == "__main__":
    raise SystemExit(main())

