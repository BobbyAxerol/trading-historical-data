# VN daily — scoped recovery, 21 November 2026

Owner approval: “bạn làm tiếp nhé, duyệt”, following the specific request to
repair VN daily before a fresh matching admission. This does not reopen the
failed SQLITE-VERIFIED MATCHING admission or change its clock/costs/pins.

## Observed defect

The FPT-only staged `vn-daily` container runs vnstock 4.0.5 /vnai 2.5.6.
On 21 November at 09:34 UTC its VCI call failed JSON decoding on all five
provider attempts. The collector nevertheless set `last_run_date` to today.
It then slept until the following day. The shared heartbeat helper correctly
preserved the error; the global monitor correctly blocked. Not an OOM.

A single read-only POST using the same VCI endpoint/source/payload family
subsequently returned HTTP200/application-json, 644 bytes, one list item:
SHA256 `52cd5226708ed29d766f768f18a2f26df45db7e7734dafb5691b246e20f95800`.
This proves the endpoint responded during that probe, not permanent stability.
No provider switch, adjusted-price substitution or vnstock upgrade is needed.

## Narrow fix and execution

- Persist an attempted cycle before provider IO, including same-day counters.
- Retry failed cycles after 5 then 15 minutes, at most three daily cycles;
  retain the old failed cycle as attempt1 during the legacy migration.
- Only complete success marks the day complete. Empty/unusable source data
  fails before append. A later symbol success cannot hide an earlier error.
- Preserve error heartbeat until genuine successful source/write work.
- Same symbol FPT, schedule16:30, `--skip-derived`, container/image/entrypoint,
  0.5CPU/512MiB, storage path, schema, dedupe and partition locks.
- Freeze only the small delta against exact deployed source hash
  `ff26ad3aa30720498c97876e21f5614ba0af92cf3d5ea091eba75a4e5bd1fe08`.
  Add one helper; do not deploy the unrelated newer collector/dependencies.
- Test candidate offline in the existing container with network denied;
  retain original source/schedule/heartbeat and test/deployment evidence under
  `releases/vn-daily-retry/20261121-v1`. Stop/start only that idle container
  after PASS; verify actual source hashes, identity, genuine heartbeat and monitor.
- Host preparation uses ordinary `primus-build` and its own1CPU/1GiB profile.
  Self-imposed repair window: first1795255619 (10:06:59UTC), end1795259219
  (11:06:59UTC); no matching budget or failed start is borrowed/reopened.

No image build/pull, dependency install, monitor/registry/threshold waiver,
manifest publication, user environment, other service/project or raw deletion.
The immutable released manifest remains
`f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
The global monitor will recover only from real successful collector work.

## Verification status

11 tiny stdlib scheduling tests PASS. Installed-candidate integration and
deployment have not run at the time of this source commit; actual results
will be appended. Fixing this prerequisite alone is not F4 commissioning.
