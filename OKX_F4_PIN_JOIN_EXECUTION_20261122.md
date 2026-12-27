# F4 PIN-JOIN — owner-approved execution record

Owner reply “duyệt hết bạn làm ngay nhé” approves the exact proposal at
451b9b8, SHA7801d5ebffb3da666b3d67ebd60a93da4fab213290b288b10ea1e2189e728f52.
The immutable proposal's historical CHƯA DUYỆT heading is not rewritten.

Originalfirst22Nov07:17:31UTC; PREP hardend22Nov14UTC/21VN; whole hardend
23Nov07UTC/14VN. No clock reset. Original PREP remains FAILED/full charged
4500CPU/64GiBread/2GiBout and actual20GET/99464B. Successor is exactly
2500CPU/48GiBread/2GiBout. Inclusive18500CPU/304GiBread/14GiBout from original
first; global3200GET/2GiB unchanged. New remaining grant subtracts the entire
settled old debit, including actual old traffic, before any new admission.

Implementation uses explicit PIN-JOIN context only. Other contexts cannot
select the new cap/deadline/successor route. Runtime authority is append-only
with exact failed-PREP, original requalification and closeout authentication.
No old source/receipt is overwritten. New native90/91 must qualify the SAME
new ZIP, followed by two new matching profiles and one CREATE-only/no START.
The optional one20GET renewal is allowed only because the old window cannot
satisfy the unchanged freshness gate; old20GET links stay exact and charged.

Normal-slot1CPU/1GiB generated source regression:68PASS/0skip/0fail,
0.668s. Includes producer→authenticate→screen→recomputed require_fit,
tampered/missing current pin, retained failure/accounting, immutable authority,
fixed clocks and explicit context isolation. An initial admission returned75
with no job started; the subsequent normal --wait acquired the ordinary slot.
These fixtures do NOT constitute native/FIT/commissioning qualification.

Status: SOURCE_QUALIFIED_FOR_ACTIVATION, native/FIT/commissioning NOT_RUN.
No new container, provider request, manifest publication, environment change
or updater yet. New renewal, if needed, uses exactly one distinct cycle and
requires the old window to fail the unchanged30-minute freshness condition.

## Actual activation and native90 frozen configuration

Successor PREP reserved once through original ledger API; old PREP stays
FAILED/full charged, original stage9 worker token still UNUSED. Source
b511b1a2191b656fc5eeef3b564e2a470af315ed,464members,1224expected test executions,
retaining the original1173multiset. Explicit normal slot/profile/health/
calendar/headroom/predecessor-terminal gates PASS before activation.

- Native90,2GiB config SHA:
  f17a73a5e197fdc8de36822999d64ea391be544314898b87b52acab8e2d69ee1
- Frozen ZIP SHA:
  23b713a7234baff8df0862d4ba369a62f558865ba8aabf71b72bf7c70cecba2c
- Full ordered test-ID SHA:
  7877c0dd04463e2ec83ffd304755d8d0560c878974f69337e3fe3af8a8e7435d

Both source and configuration are separately committed before the one
native90 start. Runtime root: state/okx_historical/phase_f_finish/20261115-F-v1/
f4-pin-join-completion-20261122-v1. Native90 not yet run at this record.

## Native90 actual failure and mandatory closeout

The one native90 start has completed:1224test executions,1222PASS,
2errors/0failures/0skips, exit1/noOOM/restart0/PID0. CID
8980496a28c5d218edd9ac6cef5273ed2396e7f2359cc2a467afd9f602d79a96.
Actual CPU80.861949s, workerwall81.656697s, parentelapsed84.559335s,
read/decode1466184036B, peakRSS310780KiB. Kernel memory.peak was unavailable;
no synthetic peak or successful qualification is inferred.

Both errors are PublishCompositionTests using the real host clock with the
retained finite consumer FINISH1795341038 (22Nov09:50:38UTC/16:50:38VN).
This is NOT merely a fixture issue: the live finite consumer still rejects
deadlines beyond that old FINISH. Source review also finds direct old finite
clock checks in worker registration/supervisor, and a host-cycle path gate
limited to stages1–3. These require explicit-context composition repair and
regressions before any newly qualified market run; changing only test time
would hide genuine later failures.

The installed normal-slot closeout API independently observed the exact CID
terminal and settled this successor PREP FAILED once at FULL2500CPU-s/
48GiBread/2GiBout, actual0GET/0responseB. Old4500CPU/64GiB/2GiB and actual
20GET/99464B remain charged. Original finite pending0, shared pending0,
historical stop/ACK retained. Finite charged205490367CPU-ms/
3464434922804readB/152997724160outB/111GET/562357responseB. Nothing refunded.

Native91, new matching, CREATE, renewal, stage9 market, publication and timer
installation were NOT attempted. No data/manifest/environment was changed.
No failure retry is permitted by this card. All source, logs and receipts
remain immutable; current status STOP_RETAINED_NO_MARKET_RETRY.

## Candidate repair, not a new runtime attempt

Commit0f9efc8 retains the actual failure/closeout and fixes fixture clock
determinism, while explicitly testing that expired/default production queries
still refuse. Commit31d96a6 fixes the remaining stage9 composition:

- Explicit stage9 content clocks in worker registration and supervisor/
  watchdog; retained finite policy/default deadline is never mutated.
- Actual host-cycle stage9 path support only in its explicit context, with
  the original physical-DB, pending lease, exact CID and native gates intact.
- Read-only finite consumer clock projection produced only by ActualUsers
  after fresh immutable authority plus SAME pending worker authentication.
  Host independently compares it again before launching each user probe.
  Thanhvuong receives no access to private state, and no venv is changed.
- Legacy/default, ongoing-day work and finite stage9 clocks remain distinct.
  The approved originalfirst/hardend and unused stage9 token are exact;
  no arbitrary future deadline or fabricated projection can grant a host run.

Tiny stdlib regression83PASS/0skip/0fail in0.888s; includes12new generated
clock/lease/path fixtures. The static native selector inventory also finds
exactly those12unique IDs; no imported TestCase duplication was introduced.
They are added to the candidate native suite, but NO new native ZIP has been
frozen or executed. These tests do not attest actual qualification/CAS/timers.

Read-only final checks: canonical manifestSHA remains
c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b;
stage9 directory absent; successor retained allocation2097152B; root free
157543927808B, volume free1007521734656B. No cleanup/raw deletion was needed.
Closeout SHAfe688ba848894ea5bfca3d777e8bf1006339bd5b342cb90b9abb59c4c82c4f15.
