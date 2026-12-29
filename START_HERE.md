# Jio Fiber review workspace

This is a sanitized, history-free public review copy of the owner's existing
Fiber automation implementation. It is not a new activation flow, a production
deployment, or a complete runnable OTT shop clone.

Start with [the current handoff](docs/FIBER_HANDOFF.md), then
[the machine-readable status](docs/STATUS.json). Review the actual exported
implementation under `workers/`, with its existing tests under `tests/`.

## What is included

- 122 worker modules/package files, primarily the existing Jio/Fiber worker.
- 118 test/package files, including input, OCR, ownership, journal and recovery tests.
- 65 required/common configuration, database, utility, admin and handler files.
- A file-by-file source/hash manifest and safe offline verification tools.
- A historical diagnostic excerpt, its evidence limits, and the existing flow rules.

`SOURCE_MANIFEST.json` distinguishes 264 normalized source-exact files from 41
files with anonymized fixture literals. Original fixture values and alias maps
are not published. Synthetic phone-shaped aliases are offline fixtures, never
numbers to contact. Some anonymized tests may require fixture-expectation work;
only the focused tests recorded in `OFFLINE_TEST_RESULTS.json` were run here.
An exploratory observer run stopped after three anonymized-number fixture
failures (113 tests had passed); images/word fragments were not regenerated to
match replaced full-number literals. A broader exploratory run was interrupted
after compatibility failures. These are not qualified live-worker regressions.
The final focused run covers unchanged input-transport and intent-journal tests.

## Important boundaries

- The original repository remains private. Its Git history was not copied.
- No `.env`, real tokens/passwords, customer database, Chrome profile, raw device
  screenshot/log, SSH key, mailbox or private runtime files are included.
- There is no Railway connection, production entry point, workflow or deployment
  configuration in this repository. Updating it does not update the live bot.
- Fiber is intentionally paused. An old saved READY/blank record is not a live
  screen verification. No new device input, OTP request or Submit was performed
  for this publication.
- This is an export of installed laptop code, not a claim that installed and
  cloud-release implementations are identical.
- The manifest lists outside-scope imports that were deliberately not exported.
  Those dependencies must be reviewed privately before any future production use.

## Useful entry points

| Area | Existing implementation |
| --- | --- |
| Main local worker | `workers/jio_stb_worker.py` |
| TV input and capability probe | `workers/jio_tv_input.py` |
| Durable device intent/no-replay boundary | `workers/jio_tv_input_journal.py` |
| Number / OTP entry | `workers/jio_tv_number_entry.py`, `workers/jio_tv_otp_entry.py` |
| TV runtime and cleanup | `workers/jio_tv_runtime.py`, `workers/jio_tv_cleanup_runtime.py` |
| Observer / OCR process | `workers/jio_tv_observer.py`, `workers/jio_tv_ocr_process.py` |
| Existing order bridge | `handlers/jio_automation.py` |

See [the collaboration workflow](docs/WORKFLOW.md) before proposing changes.
Run `python tools/verify_export.py` for offline syntax, manifest and pattern
checks. This check does not import the worker or access a device/network.
`python tools/run_offline_checks.py` runs the explicitly selected synthetic tests;
it is not a live activation test. Dependencies are listed in
`requirements-review.txt` and are not installed automatically.

Public accessibility removes GitHub authentication as a requirement for reading
these files. An external assistant still needs its own browsing/repository-file
tool; publishing does not automatically load every file into its chat.
