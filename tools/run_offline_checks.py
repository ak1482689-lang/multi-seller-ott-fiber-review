"""Run a fixed set of synthetic tests without credentials, network or ADB.

This is a review test runner, not a security sandbox or live worker entry point.
Only the synthetic OCR test child may create a subprocess.
"""
from pathlib import Path
import asyncio
import json
import os
import socket
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
TESTS = [
    'tests/test_jio_tv_input.py',
    'tests/test_jio_tv_input_journal.py',
]


def main():
    # Never inherit runtime credentials, real database URIs, user profiles or
    # dotenv sources into an offline reference test process.
    keep = {'SYSTEMROOT', 'WINDIR', 'PATH', 'TEMP', 'TMP', 'COMSPEC', 'PATHEXT',
            'LOCALAPPDATA', 'PROGRAMFILES', 'PROGRAMFILES(X86)', 'NUMBER_OF_PROCESSORS',
            'PROCESSOR_ARCHITECTURE', 'PROCESSOR_ARCHITEW6432'}
    safe = {key: value for key, value in os.environ.items() if key.upper() in keep}
    os.environ.clear()
    os.environ.update(safe)
    os.environ.update(PYTEST_DISABLE_PLUGIN_AUTOLOAD='1', PYTHON_DOTENV_DISABLED='1',
                      JIO_AUTOMATION_ENABLED='false', BOT_TOKEN='', MONGO_URI='',
                      API_ID='', API_HASH='')
    import dotenv
    dotenv.load_dotenv = lambda *args, **kwargs: False
    sys.path.insert(0, str(ROOT))
    os.chdir(ROOT)

    def no_network(*args, **kwargs):
        raise RuntimeError('Offline review: network access is disabled')

    socket.socket.connect = no_network
    socket.socket.connect_ex = no_network
    socket.create_connection = no_network
    socket.getaddrinfo = no_network
    real_popen = subprocess.Popen

    def synthetic_child_only(args, *extra, **kwargs):
        if not isinstance(args, (list, tuple)) or kwargs.get('shell'):
            raise RuntimeError('Offline review: external process is disabled')
        executable = Path(str(args[0])).resolve()
        children = [Path(str(part)) for part in args[1:] if str(part).endswith('.py')]
        if (executable != Path(sys.executable).resolve() or len(children) != 1
                or children[0].name != 'synthetic_ocr.py'
                or not children[0].is_file()):
            raise RuntimeError('Offline review: only synthetic OCR children are allowed')
        kwargs.setdefault('creationflags', getattr(subprocess, 'CREATE_NO_WINDOW', 0))
        return real_popen(args, *extra, **kwargs)

    subprocess.Popen = synthetic_child_only
    import pytest

    class Results:
        def __init__(self):
            self.counts = {'passed': 0, 'failed': 0, 'skipped': 0, 'errors': 0}

        def pytest_runtest_logreport(self, report):
            if report.when == 'call':
                self.counts[report.outcome] += 1
            elif report.failed:
                self.counts['errors'] += 1
            elif report.skipped:
                self.counts['skipped'] += 1

        def pytest_collectreport(self, report):
            if report.failed:
                self.counts['errors'] += 1

    results = Results()
    started = time.monotonic()
    status = pytest.main(['-q', '--noconftest', '--maxfail=3', '--tb=short', '-p', 'pytest_asyncio.plugin',
                          '-o', 'asyncio_default_fixture_loop_scope=function',
                          '-o', 'cache_dir=.pytest_cache', *TESTS], plugins=[results])
    report = {'state': 'PASSED' if status == 0 else 'NOT_PASSED',
              'scope': 'focused synthetic export tests, not live or full private suite',
              'files': TESTS, 'counts': results.counts, 'exit_code': int(status),
              'seconds': round(time.monotonic() - started, 3),
              'runtime_credentials_loaded': False, 'network_enabled': False,
              'device_actions': 0, 'OTP_requests_or_Submit_actions': 0,
              'external_process_allowlist': ['synthetic_ocr.py using this Python only']}
    report['excluded_from_focused_run'] = ['Full-app integration tests needing omitted private-app modules/fixtures',
        'Native OCR pipeline and broad cross-module navigation/entry tests; not qualified in this filtered export',
        'Observer image/digit fixtures require consistent geometry/fragment regeneration after anonymization']
    (ROOT / 'OFFLINE_TEST_RESULTS.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report), flush=True)
    raise SystemExit(int(status))


if __name__ == '__main__':
    main()
