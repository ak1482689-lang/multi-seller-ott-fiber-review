# Shared review workflow

This public repository is a shared code/evidence reference, not a deployment
repository. Its `main` is a review branch. It has no live Railway or worker
connection. The original private repository is unchanged by this publication.

## Reviewer

Read `START_HERE.md` and `docs/FIBER_HANDOFF.md`, then request individual source
files as needed. Record the commit hash inspected. Return findings with exact
file/function, supported evidence, a minimal proposed patch and test plan.
Public visibility alone does not give a chat browsing tools or device access.

## Owner's implementation workflow

1. Verify whether the existing implementation already handles the proposed fix.
2. Apply justified changes only to the original working implementation, preserving
   existing checkpoints/guards and unrelated owner changes.
3. Run relevant offline tests. Only perform a separately authorized bounded live
   test, from a safe checkpoint, with no uncertain action replay.
4. Refresh allowlisted public source/diagnostic files, anonymize fixtures, update
   the manifest and evidence, and rerun privacy checks before pushing.
5. Use a public WIP branch for incomplete public review work. Do not connect it to
   deployment. Production promotion belongs to the private tested workflow.

Do not upload `.env`, tokens, account credentials, original customer/OTP data,
browser profiles, raw logs, device screenshots, runtime receipts, queue/database
dumps or SSH material. Do not upload private Git history. Source hashes are
provenance, not evidence of successful live operation.

The published synthetic test results are a focused export test run. They do not
claim full private application coverage, complete dependency export, or live
number/OTP/activation/delivery success.

Export limitation: replacing complete test numbers does not automatically update
split OCR word fragments, masked-digit expectations or synthetic image geometry.
The exploratory observer run demonstrated three such failures before stopping;
do not mistake them for a newly reproduced installed-worker failure. Broader
cross-module/native OCR tests also need their original private test environment.
The final focused pass intentionally covers input transport and the durable
intent journal only. Keep this limitation visible in any review findings.
