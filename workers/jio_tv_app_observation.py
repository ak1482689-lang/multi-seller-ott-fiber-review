"""Typed output from a separately qualified SAME-frame app pixel decoder.

No decoder or I/O is provided here. Neutral keyboard/native state must be an
affirmative qualified interpretation of the original pixels, not OCR silence.
These data do not establish liveness, ownership or physical input permission.
"""
from dataclasses import dataclass, field

from workers.jio_tv_app_proof import TvAppView, _ACTIONS, _APPS
from workers.jio_tv_location import TvLocation
from workers.jio_tv_observer import TvReadout


class TvAppObservationError(RuntimeError):
    def __init__(self):
        self.code = 'tv_app_observation_unqualified'
        super().__init__(self.code)


def expected_app_view(target_app, action):
    if type(target_app) is not str or target_app not in _APPS or type(action) is not str or action not in _ACTIONS:
        raise TvAppObservationError()
    return (*_ACTIONS[action], None if action == 'navigate_rows' else target_app)


@dataclass(frozen=True)
class TvAppFrameReadout:
    native: TvLocation
    editor: TvReadout
    view: TvAppView = field(repr=False)

    def require_valid(self, qualification_id):
        if (type(qualification_id) is not str or not 1 <= len(qualification_id) <= 160
                or type(self.native) is not TvLocation or type(self.editor) is not TvReadout
                or type(self.view) is not TvAppView
                or type(self.view.qualification_id) is not str or self.view.qualification_id != qualification_id
                or type(self.view.page) is not str or type(self.view.focus) is not str
                or (self.view.page, self.view.focus) not in set(_ACTIONS.values())
                or self.editor != TvReadout(tv_keyboard=False)):
            raise TvAppObservationError()
        location = (self.view.page, self.view.focus)
        if location == _ACTIONS['navigate_rows']:
            expected = TvLocation('applications_list', 'aha', aha_ready=True)
            if self.view.target_app is not None:
                raise TvAppObservationError()
        else:
            expected = TvLocation('applications_list') if location == _ACTIONS['select_target'] else TvLocation()
            if type(self.view.target_app) is not str or self.view.target_app not in _APPS:
                raise TvAppObservationError()
        if self.native != expected:
            raise TvAppObservationError()
        return True
