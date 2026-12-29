"""Expired sessions must be visible; module CLI errors must stay sanitized."""
from datetime import datetime, timezone
import runpy
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock
import warnings

from cryptography.fernet import Fernet
import pytest

from admin import jio_mode
from tests.test_jio_number_mode import owner_update
from workers.jio_web_api import JioWebError


@pytest.mark.parametrize("code", ["web_login_manual", "provider_otp_limit"])
def test_module_login_cli_reports_normalized_error_without_uncaught_exception(monkeypatch, tmp_path, capsys, code):
    from workers import jio_web_login

    def start(*args, **kwargs):
        raise JioWebError(code)

    monkeypatch.setattr(jio_web_login, "OwnerLoginRecovery", lambda _vault: SimpleNamespace(start=start))
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr(sys, "argv", ["jio_web_api", "--session", str(tmp_path / "test.enc"),
                                    "login-start", "--mobile", "9000100011"])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        with pytest.raises(SystemExit) as result:
            runpy.run_module("workers.jio_web_api", run_name="__main__")
    assert result.value.code == 2
    output = capsys.readouterr()
    assert code in output.out
    assert "9000100011" not in output.out and "Traceback" not in output.err
    assert not (tmp_path / "test.enc").exists()


@pytest.mark.parametrize("code,expected", [
    ("web_session_expired", "fresh Jio OTP"),
    ("web_login_manual", "website"),
    ("web_login_required", "owner Jio login"),
])
async def test_fresh_degraded_web_worker_does_not_look_ready(monkeypatch, code, expected):
    modes = SimpleNamespace(find_one=AsyncMock(return_value={"desired_backend": "web", "applied_backend": "web"}))
    workers = SimpleNamespace(find_one=AsyncMock(return_value={"last_seen_at": datetime.now(timezone.utc),
        "number_backend": "web", "state": "degraded", "last_error_code": code}))
    monkeypatch.setattr(jio_mode, "mode_collection", lambda: modes)
    monkeypatch.setattr(jio_mode, "jio_worker_status_col", lambda: workers)
    event = owner_update()
    await jio_mode._render(event)
    text = event.message.reply_text.await_args.args[0]
    assert "needs attention" in text.lower()
    assert expected in text
    assert "Worker: Online\n" not in text
