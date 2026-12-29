"""Reproduce residual TV focus selecting Zee5 for a SonyLIV request."""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tests.test_jio_checkpoint_speed import worker_at_list


@pytest.mark.parametrize("initial_focus", [35, 55, 119])
def test_sony_selection_resets_deep_list_focus_before_opening(monkeypatch, initial_focus):
    worker = worker_at_list()
    focus, opened = [initial_focus], []

    def move(key, count, **_kwargs):
        focus[0] = max(0, focus[0] - count) if key == "UP" else focus[0] + count

    worker.device.remote_repeat.side_effect = move
    worker.device.remote_key.side_effect = lambda key, **_kwargs: opened.append(focus[0]) if key == "OK" else None
    monkeypatch.setattr("workers.jio_stb_worker.time", SimpleNamespace(sleep=Mock(), monotonic=lambda: 100))

    worker.clear_and_open_app("sonyliv", clear_data=False, open_app=False)

    assert opened == [22]
    assert 27 not in opened  # Zee5 must not inherit five residual rows.
    assert not any(call.args[0] == "HOME" for call in worker.device.remote_key.call_args_list)


@pytest.mark.parametrize("target, expected", [("jiohotstar", 8), ("hoichoi", 6), ("zee5", 27)])
def test_other_apps_also_select_the_calibrated_row_from_deep_focus(monkeypatch, target, expected):
    worker = worker_at_list()
    focus, opened = [65], []

    def move(key, count, **_kwargs):
        focus[0] = max(0, focus[0] - count) if key == "UP" else focus[0] + count

    worker.device.remote_repeat.side_effect = move
    worker.device.remote_key.side_effect = lambda key, **_kwargs: opened.append(focus[0]) if key == "OK" else None
    monkeypatch.setattr("workers.jio_stb_worker.time", SimpleNamespace(sleep=Mock(), monotonic=lambda: 100))

    worker.clear_and_open_app(target, clear_data=False, open_app=False)

    assert opened == [expected]
