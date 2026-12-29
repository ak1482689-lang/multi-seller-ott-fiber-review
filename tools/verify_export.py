"""Offline syntax/hash/literal-pattern publication gate. Never import the worker."""
import ast
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
PATTERNS = {
    'private_key': r'-----BEGIN [A-Z ]*PRIVATE KEY-----',
    'credential_uri': r'''(?i)(?:mongodb(?:\+srv)?|postgres(?:ql)?|mysql|redis|amqp)://[^\s"']+:[^\s"']+@[^\s"']+''',
    'telegram_token': r'(?<![A-Za-z0-9])[0-9]{8,12}:[A-Za-z0-9_-]{30,}',
    'github_token': r'\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{30,})\b',
    'provider_key': r'\b(?:sk_live_|sk_test_|sk_|tgb_|mkeapi_|tvr_|psk_|qamify_)[A-Za-z0-9_-]{24,}\b',
    'aws_key': r'\bAKIA[0-9A-Z]{16}\b',
    'google_key': r'\bAIza[0-9A-Za-z_-]{30,}\b',
    'private_windows_path': r'''(?i)[A-Z]:[\\/]+Users[\\/]+(?!Public(?:[\\/]))[^\s"'<>]+''',
    'personal_email': r'(?i)\b[A-Z0-9._%+-]+@(?:gmail|outlook|hotmail|live|yahoo|icloud)\.[A-Z]{2,}\b',
    'phone_like': r'(?<![A-Za-z0-9])(?:\+91[- ]?)?[6-9][0-9]{9}(?![A-Za-z0-9])',
}
METADATA = {'START_HERE.md', 'AGENTS.md', '.gitignore', '.gitattributes',
            'requirements-review.txt', 'SOURCE_MANIFEST.json', 'PUBLIC_AUDIT.json',
            'OFFLINE_TEST_RESULTS.json', 'docs/FIBER_HANDOFF.md', 'docs/STATUS.json',
            'docs/WORKFLOW.md', 'tools/verify_export.py', 'tools/run_offline_checks.py'}
IGNORED = {'.git', '__pycache__', '.pytest_cache'}


def main():
    manifest = json.loads((ROOT / 'SOURCE_MANIFEST.json').read_text(encoding='utf-8'))
    entries = {entry['path']: entry for entry in manifest['files']}
    allowed = set(entries) | METADATA
    findings = []
    checked = parsed = hashes = 0
    exact = sum(entry['exact_normalized_source'] for entry in entries.values())
    for path in sorted(ROOT.rglob('*')):
        relative = path.relative_to(ROOT)
        if any(part in IGNORED for part in relative.parts) or not path.is_file():
            continue
        name = relative.as_posix()
        if path.is_symlink() or name not in allowed:
            findings.append({'path': name, 'kind': 'unexpected_or_symlink_file'})
            continue
        raw = path.read_bytes()
        checked += 1
        try:
            text = raw.decode('utf-8')
        except UnicodeDecodeError:
            findings.append({'path': name, 'kind': 'non_text_file'})
            continue
        if name in entries:
            if hashlib.sha256(raw).hexdigest() != entries[name]['sha256']:
                findings.append({'path': name, 'kind': 'source_hash_mismatch'})
            else:
                hashes += 1
        if path.suffix == '.py':
            try:
                ast.parse(text, filename=name)
                parsed += 1
            except SyntaxError:
                findings.append({'path': name, 'kind': 'python_syntax_error'})
        for kind, pattern in PATTERNS.items():
            for match in re.finditer(pattern, text):
                # Public synthetic fixtures only, never dial/contact these values.
                digits = re.sub(r'\D', '', match.group(0))
                if (kind == 'phone_like' and digits.removeprefix('91').startswith('900010')
                        and (name.startswith('tests/') or name == 'utils/telegram_accounts.py')):
                    continue
                findings.append({'path': name, 'kind': kind,
                                 'line': text.count('\n', 0, match.start()) + 1})
    for name in entries:
        if not (ROOT / name).is_file():
            findings.append({'path': name, 'kind': 'missing_source'})
    tests = json.loads((ROOT / 'OFFLINE_TEST_RESULTS.json').read_text(encoding='utf-8')) if (ROOT / 'OFFLINE_TEST_RESULTS.json').is_file() else {}
    if tests.get('state') != 'PASSED':
        findings.append({'path': 'OFFLINE_TEST_RESULTS.json', 'kind': 'focused_tests_not_passed'})
    result = {
        'state': 'PUBLIC_EXPORT_AUDIT_PASSED' if not findings else 'BLOCKED',
        'observed_UTC': datetime.now(timezone.utc).isoformat(),
        'blocking_findings': len(findings), 'findings': findings,
        'text_files_checked': checked, 'python_syntax_checks_passed': parsed,
        'source_hashes_verified': hashes, 'exact_normalized_source_files': exact,
        'fixture_anonymized_source_files': len(entries) - exact,
        'credential_or_private_data_pattern_categories_checked': len(PATTERNS),
        'original_git_history_copied': False,
        'scope': 'allowlist + syntax + hashes + literal pattern scan + focused synthetic tests',
        'limitations': ['Pattern checks are not a proof that every possible secret type is detectable.',
                       'No complete private application or live device/OTP test was run.',
                       'Outside-scope imports are listed in SOURCE_MANIFEST.json.'],
    }
    (ROOT / 'PUBLIC_AUDIT.json').write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result), flush=True)
    raise SystemExit(1 if findings else 0)


if __name__ == '__main__':
    main()
