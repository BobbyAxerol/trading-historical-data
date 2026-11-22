# F4 COMMISSIONING COMPLETION — execution

Owner explicitly approved `Duyệt F4 COMMISSIONING COMPLETION đúng card`.
Card `17bdf2a`, SHA `6ab0bb3beaa385367090d5a6db91e5ba922a1c9421b48b361774b55c00e69c81`.
First execution22Nov2026 **07:17:31UTC/14:17:31VN**; PREP ends
10:17:31UTC/17:17:31VN. Immutable hard end23Nov07:00UTC/14:00VN.

New16kCPU/256GiBread/12GiBout (4GiB scratch included)/3200GET/2GiBresponse;
PREP4500CPU/64GiBread/2GiBout/20GET/16MiBresponse conservatively charged once.
Planning actual UNKNOWN; minimum200CPU/256MiBread/8MiBout included in PREP.
All predecessor charges retained. Initial canonical manifest remains
`c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`.

## Admission result — STOP_RETAINED before activation

Direct read of original DB found the section9 "unused original market token"
is actually consumed: `3720f4b3…` is FAILED,
`OLD_FREEZE_CPU_STOP_BEFORE_PROVIDER_RETAINED`, actual0GET/0response.
There are8old F4 market reservations, not7.0GET is not an unused start.
This was an incorrect assumption in the card I prepared, not insufficient
CPU/RAM. The card explicitly requires STOP for a consumed token.

Live Docker inspect of the exact retained container
`9468c31cb26ff4a239231cc989c97944ab2dbf1317410cc6da4f1cd42fe4c0bd`
confirmed exited1/Pid0/Running=false/OOMKilled=false/restart0; finished
21Nov07:00:47UTC. Both original financial and shared ledgers have0pending.
Retained closeout SHA:
`1838d44990aaadf727be4a3a21a93857f08115df2434a3b0c3c2de5b8a7cd63d`.

No new authority activation, ledger amendment/reservation/settlement, API
call, container start, publication or updater enablement. The temporary
unqualified integration edits were removed from all13existing modules;
their committed functional source remains unchanged. No user edits touched.
Only a read-only admission diagnostic and generated-fixture tests were added.

## Verification and evidence

Source commit `e5c4e1e`: diagnostic +8fixture tests.
`/usr/bin/python3 -B -m unittest -v tests.test_okx_f4commission_preflight`:
**8PASS,0failure,0error,0skip**,0.009s test runtime. Tiny stdlib/generated-DB
checks; no build-slot bypass or native qualification claim.

`/usr/bin/python3 -B -m tools.okx_overnight.f4commission_preflight` and
`--record-refusal` both returned `STOP_RETAINED`, reason
`CARD_UNUSED_ORIGINAL_MARKET_TOKEN_IS_ALREADY_CONSUMED`.
One new private append-only receipt at
`state/okx_historical/phase_f_finish/20261115-F-v1/f4-commissioning-completion-20261122-v1/admission-refusal.json`,
2085logicalB, SHA
`9aaa6deeb8b83bbac6fb682f17db653956f6aa69566ba159f2c5d29b5902b4a8`.
No original DB mutation; read-only SQLite fixture also proves writes refused.

Fresh monitor22Nov07:27:31UTC: healthy=true,blocked_checks=[],
operational_status=`pass_with_accepted_waivers`. Canonical manifest remains
`c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`.
Prior full-union qualification remains PASS_OFFLINE_ONLY_NOT_COMMISSIONED;
not relabelled as commissioning. A1 BLOCKED_RETAINED; F5 not in this card.

## Accounting and next gate

Financial charged baseline unchanged:198490.367CPU-s/3344175838516readB/
148702756864outputB/91GET/462893responseB. All old FAILED/UNKNOWN retained.
New full conservative PREP obligation4500CPU/64GiBread/2GiBout is retained
in the refusal receipt, **not yet posted** because activation authority
failed. Actual aggregate PREP remains UNKNOWN_NOT_ZERO, not0cost; any valid
successor must debit it ONCE within this SAME approved grant and fixed clock,
never refund or restart a second grant. No shared market Work was invented.

Next allowed gate is approval of the narrow
[authority correction](OKX_F4_COMMISSIONING_AUTHORITY_CORRECTION_20261122.md:20):
retain consumed stage8 FAILED, authorize exactly one new stage9 generation.
All quotas, start counts, first/deadline, scope and manifest pin stay unchanged.
No market/native/renewal starts until this contradiction is resolved.
