# N01-B2 execution —13Nov2026

## 1. Approval / status

Bobby's latest **Duyệt nhé** approves exact proposal
`8beeb657a60b7de3b3a616b5b0bb736401e57469920e2a640a0edbf14d27f9c6` in
[immutable B2 card](OKX_B1_IO_RECOVERY_20261113.md). Its historical proposed
wording is retained, superseded only by this approval. SOURCE_PREPARING;
no runtime start or completion claimed in this initial record.

## 2. Objective

Complete exact original248 using verified183 prefix + sealed184 recovery;
full184 pilot PASS/remaining-fit before checkpoint184, then64 in SAME worker.

## 3. Scope / exclusions

Same original T1 eight groups/31buckets; no extra dates/symbols/orderbook,
V03 retry, publication, updater, environments, image build/pull, raw deletion,
push/merge or other-project mutation.

## 4. Inputs / provenance

Exact consumed B1 terminal183/read-reserve/nonOOM/restart0, original unchanged
journal192GET/687610927responseB/8REST and pins in approved card§4. New namespace
numeric-n01-b2, checkpoint n01-b2-checkpoint.json; old partials never adopted.

## 5. Traceability / architecture

[Plan](implementation_plan.md#n01-b2--owner_approved13nov2026),
[source optimization](OKX_NONBOOK_CONVERTER_OPTIMIZATION_20261113.md#7-large-file-io-regression--explicit-archive-transaction-13nov2026).
Same exact decimals/provenance/native units, bounded4096-row groups/Zstd,
immutable prefix, mixed-input reader and later full reconciliation gates.

## 6. Deliverables

Separate b2_authority/control/worker; reuse existing guarded worker and
transport/parser/Parquet path. Explicit archive_eof with512MiB bounded ledger
cache, durable ledger commit only after full ZIP EOF and exact shard checks.
Separate new frozen ZIP, source map, one-use registration and controls.

## 7. Execution

Fresh settled chain/host guards → ordinary-slot matching host/image fixtures
→ freeze → five leases → rehash183 once → recover184 WITHOUT GET → pilot
→ PASS/fit only checkpoint184 and64 continuation. No automatic A1 yet.

## 8. Tests

Offline authority, debit tampering, wall/cap, pilot IO/proof, checkpoint refusal,
conditional continuation and immutable namespace fixtures. Full normal-slot
host and existing-image results will be recorded after execution, not presumed.

## 9. Envelope

2CPU/2GiB/noSwap/128PIDs/no restart. New4h from actual activation, hard08:00VN
14Nov. Cumulative60000CPU/128GiBread/48GiB ALL old/new/control/tmp/log output;
600GET<=1rps/2GiBresponse/24REST. Minimum33400CPU/65GiBread debits, greater
actual preparation charged. Pilot INCLUDED1800wall/1800CPU/8GiBread/4GiBoutput,
process rchar<=8x actual expanded+256MiB. Same running/admission RAM and
305GiBvolume/105GiBlocal/100000inode floors after remaining-output reservations.

## 10. Acceptance boundary

Pilot proof reuses pinned eight-group native qualification plus full184
CRC/header/units/hash; not a fabricated fresh REST or full-market proof.
Exact248 and actual clean exit before separately bound A1. Existing N02--N05
global22:00VN13Nov deadline unchanged. No manifest/endpoint change.

## 11. Stop / retention

Any cap/pin/mount/monitor/precision/conflict/CRC/fit error stops ONCE, retains
all raw/partials/failures/checkpoints. No hidden reset/retry or lock stealing.

## 12. Disk / handoff

Last settled T1+N allocated footprint19259674624B (~17.94GiB); B2 minimum
output debit19261771776B including2MiB log allowance, actual greater wins.
Final source/test/start/deadline/pilot/checkpoint/free-space facts follow
below after measurement. No bytes reclaimed; future prune remains gated.

Initial preflight refused before preparation/registration/GET because the
copied proposal digest omitted its second hexadecimal character `b` (63chars).
Actual immutable file and committed910d328 bytes both hash to the64char
digest above. Corrected the transcription, NOT the proposal or approval scope;
no worker/clock/GET was consumed. Added64-hex pin-shape regression.

### Actual activation —19:23:27VN13Nov2026

- Source commits `0d4e3da` (B2 implementation) and `cd341c8` (digest correction).
  Frozen169 Python members ALL match `cd341c8b70a44fba68585b57c13f3d7bac09cab1`;
  source ZIP `e877c8b0dfd8b12695be9237b9945834b6cba83c7c8564ebefe4650cf0091c37`.
- Focused ordinary-slot30tests PASS/1.688s. Full ordinary-slot host528PASS/
  zero skip/34.769s,31.138677CPU-s/136651626rcharB/229876KiB process peak.
  Existing-image528PASS/zero skip/32.833s,33.225685CPU-s/134543242rcharB/
  215652KiB process peak. Offline fixtures are NOT production coverage proof.
- Preparation upper203.800827CPU-s/620317270readB; conservative1000CPU/1GiB
  new-prep debit applied, not refunded. Runtime prior33400CPU/69793218560readB.
- Actual CID `e529783773448a0fcdf739851d2951430ba7faac4c0d07dacb6a99bd577d290a`;
  Docker start12:23:27.5729324UTC. Activation12:23:27.3941407UTC, deadline
  **23:23:27.394141VN13Nov2026**. Controller completed its launch role; this
  does not mean worker/capture completed. Actual caps verified2CPU/2GiB,
  MemorySwap=Memory (zero swap),128PIDs/restart=no/read-only/no-new-privileges.
- Registration `b14532239261c4fe518f0444be5b6e4494cf2c9f6f3ae414e743d345a81695e9`;
  amendment `cc221f618229a1b765c2f5e85060a0527fb6053178b900c716338ff07052b815`;
  queue `2895694fe5b1179f8ccffbf3cadac683df3bd3d5622d0ab40811797d3d7e8ee6`.
- At19:24:33VN worker RUNNING/noOOM/restart0,183 checkpoint, hashing immutable
  prefix; total33433.085807CPU-s/75077280648readB (includes prior65GiB).
  No full184 pilot PASS or complete248 claimed yet. Journal unchanged before
  capture; recover184 cannot invoke GET.
- Metered all-output19269271552B (~17.95GiB), ~0.009GiB above settled
  T1+N19259674624B; retained source/fixtures/control explain initial growth,
  not new market coverage. No raw/partial deletion or reclaim.
- Fresh free volume1230605840384B (~1146.09GiB), local219672997888B
  (~204.58GiB),43756110/76501630 free inodes. Host free-space changes include
  other workloads; no claim all differences are HMD. Remaining-output reserve
  and floors passed. Manifest/user environments/other streams unchanged.

Follow without restarting anything:

```bash
sudo -n docker logs --tail 20 -f primus-hmd-okx-n-20261113-n01-b2
python3 -m json.tool /srv/primus/historical-market-data/state/okx_historical/phase_n_overnight/20261113-N-v1/n01-b2-progress.json
```

Next trust boundary: full184 pilot+fit → conditional64 → actual clean248 →
explicit successful-generation A1 binding. N02--N05 global22:00VN13Nov is
unchanged; do not run old N02 against retained failed N01 or call launch PASS
an acceptance/publication. Preserve B1's frozen source and all failed evidence.

### Prefix verified / full184 pilot running —19:28VN

All183 original raw/ledger/Parquet hashes revalidated and reused ONCE;
prefix review charged15637070455readB. Full184 conversion started from
sealed raw, checkpoint still183 by design until full pilot+fit PASS.
At19:28:14VN total33586.072868CPU-s/86059440703readB/19300712448ALLoutputB;
Docker sample100.32%CPU/271.5MiB RAM/3PIDs under2CPU/2GiB. No failure,
OOM, restart, pilot PASS or complete248 claimed. Source ZIP and canonical
manifest rehashed unchanged. Worker remains background after this handoff;
do not invoke the one-use launcher again.
