# F3V approved execution —17November2026

This supersedes ONLY the proposed/unactivated status of F3V in
[the immutable proposal](OKX_F3U_TERMINAL_AND_F3V_PROPOSAL_20261117.md).
It is not full acceptance, publication, another provider fetch, or F4/F5 PASS.

## Owner approval and accounting correction

Approval was recorded once at17Nov12:05:29UTC /19:05:29Asia/Saigon.
Authority SHA256:
`5ca0dd081d04dcef2f117f3a9644c69ec82bf3727a5934539fa0ad648d052791`.

The proposal erroneously printed whole-F CPU185,000seconds. Historical
whole-F cost was already216,349.954seconds. Execution correctly stopped
BEFORE any data worker instead of hiding that inconsistency. N3 had already
approved316,000seconds. Bobby explicitly confirmed:
“Giữ trần cũ 316.000, sửa dòng ghi nhầm”.

This is a clarification, NOT a new316k budget or an accounting reset. Keep
the original proposal, authority and failed preflight immutable. The additive
`whole-cpu-clarification-1.json` has SHA256
`ded9aa4cdbc1dc75a0564f8537455f4e2519cca5d274217cc373014f378a4678`.
Its original N3 authority pin is
`e18e7a836b4369666b5ba038ac7956639e35ee09704734cdb6591ba0d65d2af4`.

The independent ledger authenticates all seven original SQL reservation
tables read-only; replaces the SQL F3 subset with its inclusive historical
total once; then includes distinct F2P and N3 non-SQL settlements once each.
Nested historical snapshot copies and N3 failed preparations are NOT new
charges on top of their already charged packet. No FAILED/UNKNOWN is refunded.

| Whole F | Historical debit | With full F3V | Effective cap |
| --- | ---: | ---: | ---: |
| CPU seconds |216,349.954 |244,099.954 |316,000 |
| Read bytes |4,532,364,902,400 |4,946,292,375,552 |5,487GiB |
| Output bytes |197,873,631,232 |201,136,799,744 |284GiB |

Read/output above are conservative accounting, NOT actual disk growth.
All old stage/global/traffic costs and the original whole-F deadline remain.

## Fixed clocks and finite reservations

| Field | Approved value |
| --- | --- |
| Original first prep |17Nov04:07:13.319444UTC; never reset |
| Native absolute end |17Nov22:05:29UTC /18Nov05:05:29VN |
| Whole F3V absolute end |18Nov00:05:29UTC /07:05:29VN |
| Native active maximum |8hours, also bounded by native absolute end |
| New starts |ONE data worker, zero automatic retries |
| New CPU, including prep |250prep +18,000native +9,000finalization +500controller =27,750seconds |
| New read |1prep +256native +128finalization +0.5controller =385.5GiB |
| New output |32MiB prep +1GiB native +2GiB finalization +8MiB controller |
| Native/user phase |1CPU/2GiB, no swap/network, sequential |
| Controller |0.25CPU/256MiB after actual ordinary-slot admission |
| Temp |1GiB native; at most2GiB sequential finalization; global cap unchanged |
| F3 cumulative caps |35,000CPU-seconds,2,159GiB read,20GiB output |

Queueing, source corrections and qualification do not renew any deadline.
The existing pending250CPU prep reservation includes the source work and
fixtures, not a second allowance. Two preparation-only schema failures were
retained: old F2 R/M SQL lacks traffic columns; F2P/N3 receipts use CPU seconds.
Unit normalization does not change any historical debit. No data start used.

## Frozen implementation and gate order

- Functional source/test commit:`1d55405`.
- Separately committed config:`1eea147`,
  `configs/okx_finish_f3v_20261117.json`, SHA256
  `7b21d30767939291f9541fe739c3bad8493a4c943cc21ef1b1f8bd1249a5ff5a`.
- Frozen source ZIP:317members,1,204,364bytes, SHA256
  `57c280e40f4af4f0759467f4312fae78bdf1ed009a56a8f6df43eb25632c6a27`.
- Canonical read pin stays
  `9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
- Runtime root:
  `/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3V-v1`.

1. Normal Bobby `primus-build --wait` slot; do not bypass a busy slot.
2. Fresh offline matching native qualification:283 worker +41 host fixtures,
   expected324, zero skips. Tiny source-only subset50 already PASS; it is
   NOT native/full-period acceptance.
3. Authenticate actual stopped U CID/controller, original source and every
   historical receipt; exact host/kernel/mount/monitor/storage/resource gates.
4. ONE fresh native worker, same pinned image, original payload/footer and
   replay proofs, actual first-day and late-prefix pilots. Persist complete
   actual inputs FIRST; persist component CPU/read/wall estimates and all
   exceeded limits BEFORE refusing. Preserve2x uncertainty,24 original replay
   passes,40GiB metadata reserve and6,300seconds finalization wall reserve.
5. Only full remaining fit permits full native acceptance. Actual exit0,
   noOOM/restart0 precedes actual Bobby/Thanhvuong shadow/post/hash/ACL probes
   and exact reader-pointer-only CAS. No quarantined data is unmasked.
6. Prepare exact HMD-only pyproject/uv.lock plans; apply with `apply_patch`;
   verify hashes; offline/no-deps install and actual default-import queries
   for Bobby `.venv`, `.venv-hmd-reader`, Thanhvuong `.venv`. Same pending
   reservation/deadline: publication alone does NOT finish F3V.

Entrypoint (the finite recorded dispatcher owns the normal slot):
`python -B -m tools.okx_overnight.f3v_dispatch`.
Only launch with the recorded approval environment, exact committed config
and immutable queue intent; imports/writing this document are not launch.

No GET, image build/pull, raw cleanup, A1 retry, other-project edit, timer,
push/merge or broad dependency sync. Stop with evidence on any failed gate.
B0 stays `pass_with_accepted_waivers`; F2 remains public, F3 not yet released,
A1 remains BLOCKED_RETAINED, and F4/F5 retain separate remaining gates.
