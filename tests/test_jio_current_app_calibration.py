"""Exercise the documented ADB calibration through the actual app selector."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from cryptography.fernet import Fernet
from dotenv import dotenv_values
import pytest

from tests.test_jio_checkpoint_speed import worker_at_list
from workers.jio_stb_worker import WorkerConfig


@pytest.mark.parametrize(
    "target, expected_row",
    [("hoichoi", 4), ("jiohotstar", 6), ("sonyliv", 18), ("zee5", 22)],
)
def test_current_adb_profile_selects_owner_confirmed_row(monkeypatch, target, expected_row):
    # A stale sample used for worker setup must not silently route Sony to Zee5.
    # Load its real configuration rather than computing expectations from it.
    values = dotenv_values(Path(__file__).parents[1] / ".env.worker.example")
    for name, value in values.items():
        monkeypatch.setenv(name, value or "")
    monkeypatch.setenv("MONGO_URI", "mongodb://synthetic.invalid")
    monkeypatch.setenv("JIO_AUTOMATION_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("JIO_PHONE_SERIAL", "synthetic-calibration-phone")
    worker = worker_at_list()
    worker.config = WorkerConfig.from_env()
    focus, opened = [65], []

    def move(key, count, **_kwargs):
        focus[0] = max(0, focus[0] - count) if key == "UP" else focus[0] + count

    worker.device.remote_repeat.side_effect = move
    worker.device.remote_key.side_effect = (
        lambda key, **_kwargs: opened.append(focus[0]) if key == "OK" else None
    )
    monkeypatch.setattr(
        "workers.jio_stb_worker.time", SimpleNamespace(sleep=Mock(), monotonic=lambda: 100)
    )

    worker.clear_and_open_app(target, clear_data=False, open_app=False)

    assert opened == [expected_row]
    assert focus[0] == expected_row
