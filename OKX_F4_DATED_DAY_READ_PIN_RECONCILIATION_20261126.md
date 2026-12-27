# F4 dated-day read-pin reconciliation — PROPOSED, not activated

## Actual issue and evidence

The owner-approved DATED-DAY source preparation stopped before new authority,
reservation or native/market starts. Full evidence and exact two-field diff:
`OKX_F4_DATED_DAY_EXECUTION_20261126.md`. Current global manifest changed
because Binance daily maintenance refreshed its audit reference and timestamp.
All OKX entries and the19dataset inventory are unchanged. Do not roll back
the real manifest, pause another collector or silently accept any latest hash.

## Narrow amendment requested

Allow a source-only, separately witnessed READ-pin reconciliation from
`f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`
to `fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c`.
The original financial manifest/source/token/row hash remains historical and
unchanged; the successor must distinguish financial bindings from the new
read snapshot. Add immutable before/after hashes and an exact allowed diff,
not an UPDATE of old authorities or financial reservations.

The allowed diff is ONLY the Binance daily matrix audit hash and global
updated_at, after verifying the new audit file hash, dataset inventory,
unchanged OKX entry content and existing reader/schema/source invariants.
Any other difference, missing proof, changed snapshot during validation,
STOP or failed qualification refuses execution. The real global manifest
must never be written or reverted by this reconciliation step.

After source/regression and this exact reconciliation PASS, allow ONE
continuation of the not-yet-activated preparation into the already approved
qualification sequence. Keep all original start limits (native2/matching2/
CREATE-noSTART1), market/GET limits, CPU/RAM, both fixed clocks and all old
charges. Preserve the conservative100CPU-second preflight debit inside the
original3600CPU-second PREP. No additional quota, native/market retry,
image build, venv change, raw deletion or historical expansion is requested.

Preparation still ends26Nov11:00UTC (18:00Vietnam). Whole remaining fit,
including the bounded normal-slot wait, must PASS before continuation. This
document does not extend the clock or grant future launch-relative windows.

The global manifest may change again during natural timer observation. The
recommended amendment is scoped to this F4 commissioning only, ending at
the existing hard end: subsequent READ snapshots may be reconciled by the
SAME exact two-field/audit/unchanged-OKX rule with a new immutable receipt,
never by unrestricted auto-repin. If the owner approves only the exact hash
transition above, any later hash difference remains a separate STOP.

Requested approval: **Duyệt reconcile pin đọc theo đúng hai trường Binance
daily nêu trên, giữ nguyên quota, financial pin và deadline F4.**
