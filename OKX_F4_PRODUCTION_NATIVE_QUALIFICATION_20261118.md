# F4 production: frozen offline qualification card

Owner-approved source PREP only, inside the fixed 18–19 November production
window and its original 1,500 CPU-seconds/8 GiB reads/256 MiB output budget.
At most three native starts including technical corrections. No market GET,
canonical mount, publication, environment change, image build or updater.

## Attempt 1 — 1 CPU / 2 GiB

- Source commit: `fc39562c30605fd175012b3c7c3851be81338445`.
- Frozen ZIP SHA256: `b06974dd7e82bb290c58d4c8c37f85ae83010d3d29d834765feb94caed477b2f`.
- Configuration SHA256: `0ee1085b6c9d58555428035780496039e5c76cfc0decedeec97d03130fd1efb3`.
- Exact ordered test-ID SHA256: `2824955fce66a52585043bb62d3b11c3d637000e0c7937134d5486c03d0f5e73`.
- Frozen inventory: 321 source members, 646 ordered test IDs. No test may skip.
- Native limits: 250 CPU-seconds soft/255 hard, 600 wall-seconds, 2 GiB
  read/decode, 128 MiB tmpfs, no network/swap/capabilities, readonly root.
- Parent/controller: 60 CPU-seconds maximum; retained output at most16 MiB.
- Fixed packet deadline: `1795084434` (19Nov10:33:54 UTC).

The second explicit 1-GiB profile must use the exact same source ZIP and
ordered IDs after a genuine 2-GiB PASS. Native PASS is not actual host
commissioning, source EOF, publication or permission to skip whole-fit.

The original OLD figure3,528,086,653 bytes is its measured rchar subtotal,
not an assertion that the previous measurement included a512-MiB codec
reserve. The new worker's cumulative OLD source fence includes that reserve
once **inside its enforced limit**; an actual overrun stops rather than
changing or refunding any original cost. All four old-read floors remain.

Status at card creation: **FROZEN / NOT_RUN**.
