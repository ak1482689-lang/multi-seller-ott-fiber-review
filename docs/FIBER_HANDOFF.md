# Current Fiber diagnostic handoff

Status: review/WIP only. No current end-to-end live success is claimed.

## Fresh read-only observations

At 2026-12-29 17:45-17:47 UTC (23:15-23:17 IST):

| Observation | Result | Elapsed |
| --- | --- | --- |
| Normal Windows worker task | Disabled intentionally; worker/broker processes 0 | not a startup failure |
| ADB get-state | device | 0.781 s |
| ADB command -v monkey | required capability found | 0.610 s |
| ADB toybox timeout --help | required limiter capabilities found | 0.781 s |

The three probes used 20-second bounds. They did not reproduce a timeout.
They were not typing, TV reading, number verification or activation tests.

The last test is admin-cancelled. Its uncertain `enter_mobile` intent is already
`unknown_no_replay_closed`, with `replay_authorized=false`. Pending device
intents were 0, no active device lease or native drain marker was observed, and
the stored standby record was consumed. Historical `editor_blank=true` is not
current visual proof.

## Exact last recorded error (historical, not a fresh reproduction)

The last relevant log entry was recorded on 2026-12-26 at 07:51 IST:

```text
phase = typing_monkey_probe
reason = tv_input_adb_timeout
subsequent hold = tv_runtime_held
```

This is the read-only `command -v monkey` preparation stage, not a failed OTP
Submit result. Earlier historical diagnostics included `open_OCR ->
tv_ocr_timeout`, `runtime -> tv_ocr_timeout`, and `open_capture_refresh ->
unavailable`. The log had not advanced since 2026-12-26 02:21:09 UTC.

The installed input module already contains 20-second monkey/limiter probe
bounds. Its hash matched the saved installation pin. A historical installation
receipt reported 162 tests; that is not a new test run or current live proof.

## Source provenance

The original private production baseline was
`ae593021ac52d84eea0882ff5ab32258e36b1327`. The prior private diagnostic handoff
commit was `59311d906a75541d1582d542fac641ea08381e38` on
`codex/fiber-claude-wip-20261229`. Those private references are provenance, not
publicly accessible commits or code that should be deployed.

This public repository starts a new history. Its root `workers/` files are the
selected installed laptop implementation, not the old cloud-release versions.
The manifest records normalized source hashes and fixture transformations.
No raw log or original fixture mapping was copied. The historical excerpt above
is an explicitly selected, redacted diagnostic summary.

## Keep the existing flow

Normal recovery -> Aha-ready Apps -> phone Apps -> Jio Apps -> MyJio ->
Settings -> Profile -> registered-number editor, leaving its field empty.
Do not blindly relaunch an already-open MyJio app. Successful number verification
hands off to existing SonyLIV, ZEE5, Hoichoi and JioHotstar activation/delivery.

Approved MyJio TV checkpoints only:

1. MyJio Home once after opening the app.
2. Complete entered mobile number immediately before Generate OTP.
3. Submit outcome: verified success/number update or a specific error.

Preserve original app-specific activation checks. Do not add TV/OBS reads during
Home/Aha recovery, phone Apps/Jio Apps navigation, Settings/Profile transitions
or each tap. Phone-only readiness must not silently trigger paired TV/OBS reads.
Reuse calibrated layout/transport. Preserve leases, ownership, freshness,
source fencing and no-replay. A tap acknowledgement is not screen evidence.

## Requested review

1. Separate the intentional pause and passing fresh capability probes from the
   old timeout. Do not invent a newly reproduced failure.
2. Review `workers/jio_tv_input.py` around `typing_monkey_probe`, caller timing,
   deadline propagation, exception diagnostics, and the existing intent boundary.
3. Identify the smallest additional safe diagnostic needed. Request missing
   dependencies/evidence explicitly rather than replacing working flows.
4. If a change is justified, propose a minimal diff, an offline regression test
   and a bounded live verification plan. Do not bypass guards or globally remove
   timeouts. Keep the old activation/delivery implementation.
5. Quote the public commit inspected and exact file/function in every finding.

No action in this repository authorizes reviving the cancelled test, reopening
a closed unknown intent, or repeating number/OTP/Generate/Submit. No credentials
or direct device-control access are granted to an external reviewer.
