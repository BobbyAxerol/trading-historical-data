# Packet C — owner-approved execution,13Nov2026

Bobby explicitly replied **"DUyệt nhé"** to the exact twelve-field proposal
at commitc6f2f9f: `OKX_B2_CLOSEOUT_AND_ACCEPTANCE_RECOVERY_20261113.md`,
SHA256 `3169224267c4d7fbe86a68027e6df3f9a074ada428e2322f0ca67a72db0d0737`.
This supersedes only its historical proposed status; preserve proposal bytes.

Sequence: matching ordinary-slot source/image regression → ONE F0 additive
metadata closeout → ONE A1 included eight-group pilot/fit/full acceptance if
it fits → ONE V04 core5 offline audit. No automatic retry; any unexpected
failure retains all evidence and stops. The B2 failure and exit1 are NEVER
rewritten or called exit0; new F0 actual clean exit is a separate admission
attestation, not proof of the payloads. A1 still performs full acceptance.

Approved numerical limits, including tests/preparation/finalization:

| Stage | CPU/RAM/swap | Duration/CPU | Read/temp/output |
| --- | --- | --- | --- |
| F0 |1/1GiB/0|10min/120CPU-s|64MiB/0/64MiB |
| A1 |2/4GiB/0|3h/15000TOTALCPU-s|256GiB/64GiB/24GiB |
| V04 |1/2GiB/0|20min/600CPU-s|8GiB/1GiB/256MiB |

Hard08:00VN14Nov2026; latest A1admission05:00VN. Do not renew old N02/N01
clocks or spent grants. A1 prior debits300CPU/512MiBread +10observerCPU/
55106497observer-readB +at least120CPU/512MiBread new preparation; charge
greater measured values. Separate F0/V04 costs. Existing image3ebae593...,
networknone/restart=no/128PIDs/read-only and ordinary primus-build aggregate
3CPU/8GiB; retain all five leases and fresh pinned volume/health/floors.
No provider GET, capture retry, image build/pull, raw/ledger/partial deletion,
manifest/endpoint publication, consumer install, updater, push/merge or
other-project change. Source helpers/fixture PASS alone do not activate a job.

## Source preparation and admission

The additive authority, immutable invocation, finite controller/F0 worker and
private core5 audit/query harness are in `tools/okx_overnight/packet_c*.py`.
The existing A1 worker accepts this explicit context; its old default authority
and expired deadline remain unchanged. A1's three-hour budget starts with its
matching fixture unit, not again after F0; every old debit remains charged.
First-generation receipts lacking optional `numeric_profile` keep the exact
legacy default already used by the pipeline. Batch profiles are not relaxed.

Nine tiny stdlib C authority/terminal/hash/Decimal tests PASS (0.009s), using
CPU15s/AS256MiB/alarm30s bounds, the documented tiny-test exemption. An initial
synthetic timestamp omitted Docker's required `Z`; corrected only the fixture
and rechecked before any runtime activation. No actual worker was retried.
The larger ordinary-slot regression command returned75/busy: no test started.
Full frozen source/existing-image regression remains a mandatory queued gate.

The queue uses the ordinary `primus-build --wait` launcher, never bypasses its
slot/refusal, holds the slot through actual worker exits and does not signal the
current holder. Its own waiting wrapper may be terminated only if still waiting
at04:45VN14Nov; after admission no timer resets. Hard stop remains08:00VN.
Fresh shared-memory headroom must also fit each stage's full configured limit.
One frozen source ZIP feeds controller, fixtures and workers; source drift,
any started-stage failure or any cap/fit failure stops without automatic retry.

### Pre-activation layout correction

The first metadata installer stopped on a missing `phase_h06_acceptance`
parent after creating only the empty control directory. No activation/source
ZIP/registration, systemd unit, fixture unit or data worker existed. Preserve
that directory and record the interruption. The narrow bootstrap-completion
mode requires it to be empty, both bulk/output roots absent, no exact-prefix
Docker handles and no controller unit; it cannot restart any installed or
started stage. Create only the approved runtime parents, then finish the SAME
unused queue. All preparation costs remain inside the new A1 debit, no refund
or new stage grant. Fix: use explicit approved parent creation, not deletion or
namespace replacement. Any started test/worker failure still stops permanently.

## Installed finite queue —16:50:50UTC13Nov2026

Status at16:53UTC/23:53VN: `C_FINITE_NORMAL_SLOT_QUEUE_INSTALLED`, systemd
unit `primus-hmd-okx-c-20261113.service` active/running, waiting only on the
ordinary build slot. No `controller-started.json`, fixture handle or F0/A1/V04
worker yet; this is NOT acceptance PASS. Waiting unit measured22,077,440B RAM
and0.398058CPU-s at16:50:50UTC. No exception/bypass or current-holder signal.

- Frozen ZIP SHA256:
  `a936fe249c2e68f7ced176212a2baa4227f455c67d58f8843c73875b23f3a894`.
- Activation SHA256:
  `254f40df0c57508e482f32a96ad9f71707a8a8be11c9e2385d4dc415561913c7`.
- Source HEAD `ffb527dd2647fbbd6cbf73c09320c6f958b3dfc3`; all220frozen
  Python members clean against that HEAD and still hash-matching. Unrelated
  worktree backlog remains untouched; HEAD is provenance, not a live pin.
- Queue cutoff04:45VN14Nov(epoch1794606300); latest A1admission05:00VN;
  hard08:00VN. Only the waiting wrapper may be cancelled at queue cutoff.
  Once admitted, the SAME A1 three-hour clock includes its fixtures and F0.
- Input B2 failure/exit1 and V03-R1 exit0 retained. Canonical manifest unchanged
  at4210fd8c...; no GET, raw deletion, publication, install or image build/pull.

Physical `du -sx -B1` on the REAL `/mnt/primus_market_data_01/primus/`
paths, not a symlink-only measurement: control815,104B +A1fixture-root8,192B
+V04root4,096B =827,392B (~0.79MiB). This is preparatory disk only, not an
estimate of future acceptance output. At16:53UTC filesystem available:
volume1,224,107,401,216B (~1140GiB), root211,754,651,648B (~197GiB).
Shared-host changes are not attributed to packet C.

Observe without starting a second invocation:

```bash
sudo -n journalctl -u primus-hmd-okx-c-20261113.service -f
```

The private control directory is
`/srv/primus/historical-market-data/state/okx_historical/phase_n_overnight/20261113-B2-closeout-v1`.
Later `tests-result.json`, `f0-result.json`, `n02-a1-progress.json`,
`a1-completion.json` and the V04 report are produced only by their actual
stage. Any failure produces retained stop/failure evidence, never a new grant.
