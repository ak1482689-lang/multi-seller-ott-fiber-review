"""Pure sections from ONE complete `dumpsys window -a`, not three fake reads.

Only the observed policy/display/windows schema is admitted. Each native full
dump is capped at 160 KiB (including unneeded sections); the existing normalized
record limits and combined 256 KiB selected-fact budget remain in the pair.
This parser alone proves neither capture completeness/EOF nor current state.
"""
import re

from workers.jio_tv_phone_batch import WINDOW_FACT_LIMIT

WINDOW_BUNDLE_LIMIT = 160 * 1024
_HEADERS = re.compile(rb'(?m)^WINDOW MANAGER [^\r\n]+\r?$')
_SELECT = {'policy': b'WINDOW MANAGER POLICY STATE',
           'foreground': b'WINDOW MANAGER DISPLAY CONTENTS',
           'ime': b'WINDOW MANAGER WINDOWS'}


def window_sections(raw):
    if type(raw) is not bytes or not 1 <= len(raw) <= WINDOW_BUNDLE_LIMIT or b'\0' in raw:
        raise ValueError('window_bundle_invalid')
    raw.decode('utf-8')
    headers = list(_HEADERS.finditer(raw))
    sections = {}
    for index, header in enumerate(headers):
        for name, prefix in _SELECT.items():
            if header.group().startswith(prefix + b' ') or header.group().rstrip(b'\r') == prefix:
                if name in sections:
                    raise ValueError('window_bundle_invalid')
                value = raw[header.start():headers[index+1].start() if index+1 < len(headers) else len(raw)]
                if not 1 <= len(value) <= (WINDOW_FACT_LIMIT if name == 'ime' else 65536):
                    raise ValueError('window_bundle_invalid')
                sections[name] = value
    if set(sections) != set(_SELECT):
        raise ValueError('window_bundle_invalid')
    return sections
