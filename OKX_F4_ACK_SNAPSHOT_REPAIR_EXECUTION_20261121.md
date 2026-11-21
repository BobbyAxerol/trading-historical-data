# F4 ACK snapshot — approved offline execution

Owner approved the exact [card](OKX_F4_ACK_SNAPSHOT_REPAIR_PROPOSAL_20261121.md).
Fixed planning start21Nov08:13:31UTC, deadline09:53:31UTC/16:53:31VN.
New2000CPU-s/32GiB read/1GiB output/1GiB scratch; max4 starts, no retry.
Native68/2GiB→69/1GiB, then finite2GiB→ongoing1GiB matching only.
Manifest unchanged;0GET/market/publication/updater. Original costs retained.

Predecessor closeout now settled FAILED,0pending, full2500CPU-s/40GiB/1GiB
debit. CompletionSHA cbb62fe6d66a6a4b24e6fd510519180feb22178a7856604b8f59b704b8db70cb.
Original PREP reserved once, no shared/network lease or market token.
22 bounded stdlib fixtures PASS, including deterministic atomic replacement
(old immutable reader rejects, mutable FD snapshot survives), unlink,
in-place mutation, symlink/FIFO/hardlink/partial read, stale/future/wrong
CID/pins/profile, revoked lease and immediate CPU/read stops. Immutable
bounded/pinned implementation unchanged. Redundant cached resource check
removed; immediate and post-expensive-work fences retained.
No new container start yet; explicit context imports precede source freeze.

Explicit context imports PASS (runtime/control/native/count/matching/pricing/
closeout); no market origin or worker token. Source commit a05e868.
Native68/2GiB configSHA
`befdd7febff3d9ce7c0d8f6eec836ede3473f0602aa4ab22ff7a6757953b8d9a`.
SourceZIP `3e9e371a4e56396404ba1d77a235d532d7d61357bbdc15afa52373db5c7a75ae`,
440 members;1119 executions retaining the original1111 multiset.
ExecutionID SHA `59f3a767b625be7a657974473bff9affd1b7702aa6f90122d58b6c72679215b7`.

Native68 PASS1119/1119,0skip/OOM/restart;84.029CPU-s/84.817wall-s,
peakRSS305604KiB, read1464844312B.
Native69/1GiB configSHA
`ad2552256a0cf2b2ac5e4cd3a1ef0603d86628e3bffd87ad5c60058b813648c6`;
same sourceZIP and executionID SHA above. Not a commissioning proof.

Native69 PASS1119/1119,0skip/OOM/restart;79.485CPU-s/80.567wall-s,
peakRSS304824KiB. Both profiles have identical ZIP/IDs,0provider requests.
Matching finite2GiB may start once, then ongoing1GiB only after finitePASS.
