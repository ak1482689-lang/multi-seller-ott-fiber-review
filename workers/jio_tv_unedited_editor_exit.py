"""One observed Back from an UNEDITED number field to the same Profile.

This is a low-level one-use controller, not journal recovery or OTP rollback.
The caller must persist a separate exact recovery intent BEFORE invocation and
freshly guard the device, request history and absence of clear/type/OTP actions
before every input. It never completes, removes or replays an older intent.
No registration change, Generate, Submit, extra Back or device-lease release.
"""
import math
import re
import threading

from workers.jio_tv_location import TvLocation
from workers.jio_tv_number_navigation import TvNumberNavigator


class TvUneditedEditorExitError(RuntimeError):
    def __init__(self):
        self.code = 'tv_unedited_editor_exit_held'
        super().__init__(self.code)


class TvUneditedEditorExit:
    def __init__(self, *, remote, wait_for_transition=False, **scene_options):
        self._cursor = TvNumberNavigator(remote=remote,
            wait_for_transition=wait_for_transition, **scene_options)
        self._lock = threading.Lock()
        self._used = False

    def leave(self, *, after, original_mobile):
        if not self._lock.acquire(blocking=False):
            raise TvUneditedEditorExitError()
        try:
            if self._used:
                raise TvUneditedEditorExitError()
            self._used = True
            if type(original_mobile) is not str or re.fullmatch(r'[6-9][0-9]{9}', original_mobile) is None:
                raise TvUneditedEditorExitError()
            cursor = self._cursor
            if (type(after) not in (int, float) or not math.isfinite(after)
                    or after > cursor._now()):
                raise TvUneditedEditorExitError()
            value = cursor._read(after)
            editor = value.editor
            if (value.native != TvLocation()
                    or (editor.page, editor.focus, editor.outcome) != ('number', 'keypad:0', 'unknown')
                    or editor.entry_digits != original_mobile or editor.tv_keyboard is not False):
                raise TvUneditedEditorExitError()
            # _step rechecks fresh scene at the physical boundary and waits
            # read-only for slow rendering. It NEVER repeats an issued key.
            value = cursor._step(value, 'BACK')
            cursor._expect_native(value, 'myjio_profile', 'registered_mobile')
            if value.native.registered_mobile != original_mobile:
                raise TvUneditedEditorExitError()
            return value
        except BaseException as error:
            if not isinstance(error, Exception):
                raise
            raise TvUneditedEditorExitError() from None
        finally:
            self._lock.release()
