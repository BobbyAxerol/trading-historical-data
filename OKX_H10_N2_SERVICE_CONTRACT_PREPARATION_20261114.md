# H10 — exact N2 service contract,14Nov2026

1. **Status / authority:** SOURCE_PREPARED_NOT_INSTALLED under the approved
   ordered completion goal and N2 N204 scheduler scope. Source2a8ba8d. No
   runtime activation, canary clock, unit, container, GET, timer or CAS started.
2. **Objective:** close the source-level mismatch between legacy N04's FOUR
   unit descriptors and the SIX expressly approved N2 service/timer files.
   Rendering a unit is neither actual commissioning nor publication.
3. **Scope / non-goals:** additive `tools/okx_overnight/n2_services.py` plus
   `tests/test_okx_n2_services.py`. The legacy N04 module, its names/control
   root and actual runtime ledgers remain unchanged. No image, user environment,
   permission, canonical payload, raw-retirement or other-project action.
4. **Inputs / prerequisites:** reuse N04's worker sizing and shared V2 budget
   component; actual accepted releases, frozen ID allowlist, old pending/cost
   reconciliation, source/controller/watchdog pins and canary receipts still
   required. `activation_policy_sha256=None` explicitly means no activation
   policy was registered; the budget-component hash is not an N2 scope grant.
5. **Guide / reuse:** implementation_plan H10, detailed guide§28.11 and
   `OKX_NIGHT_N2_APPROVAL_PACKET_20261114.md` N204 items6–12. Reuse
   `n04_services.profile` and `n04_budget.CAPS/GROWTH_CAP/policy_sha`; no new
   quota, cursor, request loop, publisher or kernel validator is introduced.
6. **Deliverables / exact paths:** only the future file names
   `/etc/systemd/system/primus-hmd-okx-n2-{eth-rest,eth-archive,venue}.{service,timer}`.
   Frozen controls stay `/etc/primus-hmd-volume/okx-night-n2-v1/`; private state
   descriptor is under runtime `state/okx_historical/phase_n2_incremental`.
   No directory or systemd file was created by these pure rendering functions.
7. **Order / runtime gate:** source fixtures/commit → relevant acceptance and
   publication → separately frozen actual controller/watchdog and finite
   commissioning packet → normal-slot matching tests → real Docker/kernel/
   data/user/alert/cost checks → installation/enabling of only the six files
   after every mandatory actual commissioning gate passes. Existing native
   N204 remains withdrawn; no consumed start or old ledger is reused/reset.
8. **Tests / results:**48tiny fixtures across N2 descriptors, legacy services,
   shared budget and commissioning readiness PASS/zero skips. Exact names,
   separate controller/worker sizing, shared caps, three schedules, hardening,
   injected-mode rejection and explicit not-commissioned flags checked.
   No actual systemd installation, worker execution or observed cycle follows.
9. **Resources / observed source cost:** before imports1CPU affinity/512MiB
   address-space/20CPU-s/40wall-s and denied socket connect. Measured0.609646
   wall/0.371295processCPU seconds, VmHWM29632KiB. These are source-fixture
   facts, not a container profile. No heavy-slot refusal bypass or data scan.
   Old DR3/R1/N204/P1 costs, starts and deadlines remain preserved.
10. **Runtime policy / limits of rendering:** foreman0.25CPU/256MiB under
    unchanged aggregate `primus-build.slice`; independently limited container
    REST/venue1CPU1GiB or archive2CPU2GiB/noSwap/128PIDs/restart=no, as existing
    commissioning validator requires. Both count against aggregate3CPU8GiB.
    No parent set-property or persistent child-slice file. Future admission,
    five leases, actual watchdog and exact-volume/health checks remain required.
11. **Schedules / shared accounting:** REST15min, venue30min, archive03UTC;
    routine worker wall900/900/3600s, no persistent catchup storm/restart loop.
    ALL services share3000GET/1GiBresponse/8000CPU-s/4hwall/64GiBread/4GiBout
    perUTCday,4GiBtemp peak and32GiBcumulative growth, spacing>=1010ms and
    durable global backoff. Descriptors do not enforce these in a live process;
    actual controller/ledger commissioning remains mandatory before enabling.
12. **Evidence / isolation / next:** all126DR3/128R1 frozen bytes and ZIPs
    independently MATCH after source change; the194member P1 source ZIP stays
    `be9bd2e865110dbcda7bfcb510e5c7b526cc9a03873aca2647c94d427760365c`.
    Both new files are outside these closures. No live hotpatch, repin,
    manifest/env/timer/install/cleanup/push. DR3 acceptance and queued R1 still
    gate publication; controller integration/actual commissioning remain open.
