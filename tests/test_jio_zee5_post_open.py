"""Zee5's owner-specified launch/confirmation/logout order, without a real TV."""
from unittest.mock import Mock

import pytest

from tests.test_jio_checkpoint_speed import worker_at_list
from workers.jio_stb_worker import JIOHOME_PACKAGE, WorkerError


class TvClock:
    def __init__(self):
        self.now = 100.0
        self.events = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def key(self, step, *, expected_package, delay_ms):
        assert expected_package == JIOHOME_PACKAGE
        self.events.append((step, self.now))
        self.now += float(step.split(":")[1]) if step.startswith("WAIT:") else delay_ms / 1000


@pytest.mark.parametrize("fast", [False, True])
@pytest.mark.parametrize("clear_data", [False, True])
def test_zee5_confirms_after_ten_seconds_then_waits_five_before_existing_logout(monkeypatch, fast, clear_data):
    worker = worker_at_list()
    worker.config.experimental_fast_mode = fast
    clock = TvClock()
    worker.device.remote_key.side_effect = clock.key
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)
    monkeypatch.setattr("workers.jio_experimental_speed.run_tv_prelaunch", Mock(return_value=True))
    opened = []

    def activation():
        opened.append(clock.now)
        clock.events.clear()

    worker.clear_and_open_app("zee5", clear_data=clear_data, open_app=True,
                              on_activation_step=activation)

    assert [key for key, _ in clock.events] == [
        "WAIT:10", "OK", "DOWN", "DOWN", "OK", "WAIT:5", "BACK", "UP", "OK", "BACK",
    ]
    assert clock.events[1][1] - opened[0] == pytest.approx(10)
    assert clock.events[6][1] - clock.events[5][1] == pytest.approx(5)
    assert len(opened) == 1  # No extra customer-completion notification.


def test_zee5_stops_before_logout_if_ownership_is_lost_during_five_second_wait(monkeypatch):
    worker = worker_at_list()
    clock = TvClock()
    worker.device.remote_key.side_effect = clock.key
    monkeypatch.setattr("workers.jio_stb_worker.time", clock)

    def owned():
        if any(key == "WAIT:5" for key, _ in clock.events):
            raise WorkerError("device_lease_lost", "Synthetic ownership loss")

    with pytest.raises(WorkerError, match="Synthetic ownership loss"):
        worker.clear_and_open_app("zee5", clear_data=False, open_app=True,
                                  before_sensitive_step=owned)
    assert [key for key, _ in clock.events][-1] == "WAIT:5"
    assert not any(key == "BACK" for key, _ in clock.events)
