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
