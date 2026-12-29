# Review-only repository instructions

- Reply to the owner in Hinglish (Romanized Hindi mixed with English).
- Keep code, identifiers and requested English artifacts unchanged. New OTT bot
  user-facing messages, warnings and button text must be English.
- Do not edit README files unless expressly requested.
- This is a sanitized public review export. Never add private runtime material,
  real credentials, customer/OTP data, profiles or original Git history.
- Reuse existing recovery/navigation/activation/delivery. Do not recreate flows.
- Resolve and safely verify the current error before advancing. Do not claim
  current readiness from historical READY/blank records.
- Recovery chains existing normal fixed-button recovery to Aha-ready Apps, then
  phone Apps -> Jio Apps -> MyJio -> Settings -> Profile -> empty number editor.
  Reuse calibrated layout and transport, not legacy coordinates. Do not blindly
  relaunch an already-open MyJio app.
- Approved MyJio TV reads only: Home once after launch, complete entered number
  before Generate OTP, and Submit outcome. Preserve only the original app-specific
  activation checks for JioHotstar, SonyLIV, Hoichoi and ZEE5.
- No extra TV/OBS reads at Home/Aha/phone menus/Settings/Profile/every tap. A
  phone-only readiness observation must not silently invoke a paired TV read.
- Keep lease/source ownership, freshness and durable intent/no-replay guards.
  A tap ACK is not proof of screen state. Never replay unknown input or OTP.
- No production/runtime change, deployment, device action or new payment/order is
  authorized by access to this repository. Keep Fiber paused during review.
- Read `docs/FIBER_HANDOFF.md` and cite the commit inspected in review findings.
