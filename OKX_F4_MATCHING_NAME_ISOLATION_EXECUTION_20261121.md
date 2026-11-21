# F4 matching name isolation — approved offline execution

Exact [card](OKX_F4_MATCHING_NAME_ISOLATION_PROPOSAL_20261121.md) approved.
First planning21Nov15:28:12VN/08:28:12UTC, fixed deadline17:08:12VN/10:08:12UTC.
NEW2000CPU-s/32GiB read/1GiB output/1GiB scratch; max4 starts, zero retry.
Original caps, manifest and all previous FAILED/full debits retained.
Native70/2GiB→71/1GiB, then matching finite2GiB→ongoing1GiB only onPASS.
No provider requests, market/publication/updater or old-container mutation.
Predecessor completion SHA b3f1e46af5414e7f430ff899f41b50121f97808c746a2134d0d0cdc2097f6ba7,
full new ACK PREP settledFAILED/0pending; no matching worker had started.

One original PREP reserved, no shared/work/network lease.25 bounded stdlib
fixtures PASS; ACK/content readers and phase caps unchanged. Exact context
imports/runtime/control/native70/71/pricing/closeout PASS. Actual Docker
preflight confirms both packet-specific matching names absent; no old name,
container or evidence was modified. Shared normal launcher/profile retained.

Native70/2GiB source commit02ed770,441 members,1122 executions retaining1119.
ConfigSHA `fc74bdcc047a408fcd73ebe705b83db2f62e5ec8b32295febe814287fdbe56bf`;
ZIP `e32d3986ec760448e32bc921e0d27c40c03a04e2d8a5a4e02edc6e2a769ebe43`;
executionID SHA `b90e1aba0fa5d1cf3330bac1d2351a62457625f98bc9cd1b08a44f697199050a`.

Native70 PASS1122/1122,0skip/errors/failures/OOM/restart;79.163301CPU-s,
80.215774wall-s, peakRSS304236KiB/read1464861479B. CID
`e2054d03b81a783a60c4a4b368563b5f532959b46e207eccdcb77b08e2e37045`.
Native71/1GiB configSHA
`25545355cf9a2d38ee1704b5a2d0ef3b6a3383d0b2a6f32f69aeb0c644734920`;
sameZIP/executionID as above; not commissioning or data-acceptance evidence.

Native71 PASS1122/1122,0skip/errors/failures/OOM/restart;81.647115CPU-s,
83.399653wall-s, peakRSS303004KiB/read1464865237B. CID
`d01b3b521852162c00f2ef7d293d88f64fef3999b8fdde283cc0ea1c483b1b78`.
Both actual profiles qualified on identical ZIP/IDs before matching.

## Actual terminal — STOP_RETAINED_NO_RETRY

Packet-specific matchingfinite was actually created/started successfully:
CID `33da34e5e2fcd08c1ce7d1feb8d1e1941ac05647e0ed773daaf47c5add59179c`.
Name isolation and stable ACK snapshots no longer stopped the full hash.
9752/9752 physical hashes PASS,1412234859 referencedB; hash phase47.250254CPU-s/
69.740771wall-s. No file mismatch reported; this is not full data acceptance.

Later actual allocator metadata fetch stopped with sqlite3.OperationalError
at liquidity_union._stream cursor.fetchmany, called by the immutable locator's
progress-callback guarded scan. Safe failure retained type+locations only,
not SQLite extended error code/name or the callback's original exception.
Therefore root cause is UNKNOWN; do not label corruption/SQLITE_INTERRUPT/
ACK drift as established or count the allocator/union as PASS.
An ACK freshness sampling-order race is a source-inspection hypothesis:
Guard.quick captures truncated now BEFORE reading a concurrently refreshed
ACK. Latest ACK epoch1795250491.1874437 precedes result mtime by~27ms; this
temporal proximity is not causal proof. No callback/ACK-clock edit is granted
by the name-isolation card, and no such edit was made after STOP.

Actual matching132.467905CPU-s/171.132513wall-s/7386543968readB,
peakRSS145720KiB. OLD cumulative phase81.297122CPU-s<92.677285 and
2261121297readB<3528086653; failed=false. Container exited1/PID0/noOOM/
restart0. It did NOT finish allocator/union; ongoing matching was NOT_RUN.

Original PREP settledFAILED/0pending, full new2000CPU-s/32GiB/1GiB financial
debit retained (not measured usage). Finite183890.367CPU-s; F4109444.812CPU-s.
Actual packet allocation142761984B: output3985408B, retained scratch138776576B;
no cleanup/delete under this packet. Manifest remains
f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad.
0GET/response/publication/install/updater; no old-container mutation.
Full14-term remaining price still UNKNOWN, not admission/commissioning.

Next proposed scope: [SQLite guard recovery](OKX_F4_SQLITE_GUARD_RECOVERY_PROPOSAL_20261121.md).
