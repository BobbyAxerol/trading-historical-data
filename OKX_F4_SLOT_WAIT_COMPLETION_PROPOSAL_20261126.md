# F4 SLOT-WAIT COMPLETION — proposal only, not activated

## Confirmed state

Source repair is committed and qualified. Native130/131 each passed all1,675
tests, zero skip. Actual finite/ongoing matching independently passed full
9,752-file SHA verification; all original per-phase240CPU-s fences passed.
Both containers exited0/noOOM/restart0. No replacement runtime retry needed.

The ordinary build slot remained occupied by other Portal jobs. Every CREATE
launcher returned75 before command entry. At09:53:36UTC/16:53:36VN the SAME
3,600s cumulative wait cap was fully retained and exhausted. CREATE and
commission intents remain absent. No renewal GET, market start, manifest
change, payload rewrite or other-project intervention occurred.

Immutable terminal SHA256:
`28d79aee37a12e621cbebc013e7aaa353ce0373a48d4b9866f2ebfa0979469c5`.
Qualified ZIP:
`14bfbb66bb80fdf301d520eec173d4a3f4599c079a0c43aa55dbcfd421599dc7`.
Read manifest remains:
`fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c`.

## Recommended narrow additional authority

1. Add at most3,600 seconds of resource-admission waiting, raising ONLY the
   cumulative wait cap3,600→7,200 seconds. Keep all old wait charges byte-exact;
   append extension/debits separately. No resetting clocks or counters.
2. Fixed end for the additional wait: **26 November11:00UTC /18:00VN**,
   or exhaustion of its3,600s, whichever is earlier. A late approval does not
   move this end. Normal launcher only; do not stop another session, bypass
   its lock or hold an idle build slot. Fail closed before a real intent if
   the extra wait or original complete-pipeline clock no longer fits.
3. Reuse current exact source/native/matching receipts. Authenticate actual
   terminal identity, source/config hashes, mutable health/STOP/ACK/ledger
   state and complete current FIT again BEFORE CREATE/commissioning. No
   repeat native or full matching run, no new source qualification claimed.
4. One UNUSED CREATE → original HOST renewal/canary → scheduled/readers/
   publication/updater chain, strictly conditional on actual PASS/FIT. Any
   real action failure still stops without retry. No market retry granted.
5. Existing PREP5,000CPU-s/64GiB read/4GiB output and all posted work costs
   remain unchanged. Admission/closeout overhead must fit the original
   posted margin; otherwise stop. No new financial hold, GET, response,
   market start, CPU/RAM or work-output allowance. Native rights are already
   consumed, not renewed. Preserve the original financial WORKER and pins.

Fixed PREP end remains26November16:00UTC/23:00VN; require the FULL remaining
10,800s bound to fit, not just the next action. Dated exception still ends
27November00:00UTC; hard end29November07:05:08UTC. None is extended here.

No fetch/build/pull/raw deletion, user-environment change, other-project
change, push/merge or independent historical backfill. No automatic activation
from this proposal. Owner confirmation requested:

**Duyệt F4 SLOT-WAIT COMPLETION: thêm tối đa3.600s chờ, tổng7.200s,
kết thúc cố định18:00VN26/11; giữ mọi quota công việc và clock khác.**
