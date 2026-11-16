# F2 → F3 automatic, conditional handoff — 16 Nov 2026

1. **Authority/status:** Bobby explicitly requested continuing F2 acceptance →
   both-user reader gates → publication if PASS → F3 → F4 → F5. This is an
   operational handoff within `OKX_FINISH_F_APPROVED_PACKET_20261115.md`,
   direction A and the exact c11 amendment, not a new grant or successful gate.
2. **Objective:** prevent a successful F2 publication from being left idle
   awaiting another conversational approval. Keep the actual existing F2
   controller, worker, checkpoint and frozen source untouched.
3. **Scope:** ONE F3 controller queued through Bobby's ordinary
   `/usr/local/bin/primus-build --wait -- ...`. Acquiring the slot is NOT
   predecessor acceptance. The original F3 admission authenticates F2's
   actual clean worker, settled PASS lease, exact one-dataset CAS, installed
   reader and all four genuine Bobby/Thanhvuong shadow/post receipts.
4. **Prerequisites:** original F2 CID
   `8b3c0d8360d8b0f8803d3254a24e3bfda40f9d2ac5b10225f7b7b12bd8c7596c`;
   F2 config `84a92503561499e681fd7a85c9cea08122f919e68e2c420246aa15d6e3b0a29a`;
   F3 config `b878f9ca623a4b7b88e4d6b019e3779201ed915d250fe178947d7faa2b0af221`;
   F3 source ZIP `1f6b906a54cbd6e746b2b59bbb40266a00f02a1528b804d4db3074ee58d5f486`.
   These are separately committed source/config, never a mutable latest pin.
5. **Guides/reuse:** F card §§7–11, original
   `tools/okx_overnight/f_finish_f3_control.py` and `f_finish_f3_admission.py`,
   `OKX_F3_F4_PREPARATION_20261115.md`, implementation_plan H07/H10 and the
   linked unified OKX guide. No replacement gate or new market-data path.
6. **Deliverable:** finite transient unit
   `primus-hmd-okx-f3-after-f2-20261116.service`, exact launch-intent/result
   receipts under the original private F root. No automatic worker retry,
   image build/pull, environment sync, provider GET or raw deletion.
7. **Ordering:** normal shared-slot wait → authenticate F2 → original F3
   native tests/fit → causal ATM/held-leg/reference/replay checks → both-user
   shadow → reader-only CAS → both-user post. Failed/missing F2 evidence
   stops before a F3 worker or reservation; slot release alone cannot pass it.
8. **Native/user gates:** original 127 matching native tests and all physical
   policy/replay/user gates remain mandatory. Daily quarantine is not silently
   removed. A1 stays `BLOCKED_RETAINED`, never retried or published.
9. **Resources/accounting:** unchanged whole F/stage ceilings and all old
   debits/UNKNOWN. Queue is capped at 0.25 CPU/256 MiB/no swap/64 tasks;
   the original F3 controller enforces its existing 500 CPU-second ceiling
   and original 26,500 CPU-second whole-pipeline reservation. Launch/queue
   overhead is included, not an extra allowance. Waiting never bypasses the
   normal shared 3 CPU/8 GiB build envelope or resets the F clock. Outer unit
   lifetime is bounded by the original F2 publication deadline plus F3's
   existing eight-hour pipeline window, also before the fixed F deadline
   **22 Nov 2026 16:50:38 Vietnam**. No ongoing updater timer is installed.
10. **Truthful exit:** queuing/running F3 is not publication or complete F.
    Original F3 intentionally leaves its lease pending after reader-pointer
    publication until qualified code-only environment finalization. F4 cannot
    start from that pending state, and F5 cannot skip applicable operations.
11. **Stops:** changed frozen source/config, external manifest drift, failed
    predecessor, native/data/user/fit/resource gate or deadline stops the
    queued successor. Restart=no; no automatic repin, retry or quota reset.
12. **Handoff/cleanup:** verify actual unit PID/cgroup and queued wait; preserve
    checkpoints/raw/failure receipts and unrelated dirty work. Report F2/F3
    separately. F4 whole-controller/all-family release integration and F5
    remain subsequent work, not falsely represented as scheduled by this unit.

At preparation, actual F2 remained running/noOOM/restart0 in
`FULL_ORIGINAL_CANONICAL`; latest recorded checkpoint was 3,584 audited pages,
nine closed windows and 352,800 private rows. This is historical preparation
evidence, not current health, full acceptance or consumer release.

## Actual queue admitted and observed

- The finite transient unit was created successfully, MainPID **1768203**.
  Actual `wchan=locks_lock_inode_wait` and command line confirmed the normal
  `primus-build --wait` slot wait, NOT a second native worker. Actual cgroup
  remains inside the existing build aggregate's HMD queue slice.
- Observed limits: 0.25 CPU, 256 MiB, no swap; inherited CPU soft/hard
  500/515 seconds. Queue used about 5 MiB and 0.0831 CPU-seconds when checked.
  Outer lifetime is 1 day 10 hours 40 minutes 21 seconds from this launch,
  fixed from original predecessor/finalization clocks, not a renewed deadline.
- Exact launch intent/result: original private F root,
  `f3-auto-after-f2-intent-20261116.json` and
  `f3-auto-after-f2-launch-20261116.json`.
- The same original F2 CID/PID **1684652** remained running/noOOM/restart0.
  Its next recorded checkpoint reached **5,376 pages / 15 closed windows /
  636,800 private rows**; full acceptance and consumer release remained false.
- F3 data-generation directory was absent: **zero F3 native starts** at this
  observation. F4/F5 were not launched or commissioned by this handoff.
- Fresh read-only source checks matched all **210 F2 / 218 F3** frozen
  members and both separately committed config bytes. No native test rerun,
  payload query, manifest/venv change, provider call or raw deletion here.
