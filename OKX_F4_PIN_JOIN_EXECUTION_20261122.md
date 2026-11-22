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
