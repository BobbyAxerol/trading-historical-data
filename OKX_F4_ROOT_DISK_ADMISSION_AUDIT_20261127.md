# F4 root-disk admission audit — 27 November 2026

Owner approved investigating/remediating root capacity to prepare continuation
after the native137 disk STOP. This is a separate administration scope, not
permission to retry that terminal action, reset its wait/clock/accounting,
lower a floor, delete arbitrary resources or change another project's code.

## Result: byte floor currently passes; nothing deleted

Read-only measurements at **07:20:55 UTC / 14:20:55 Vietnam**:

| Filesystem | Available bytes | Available GiB | Required GiB |
| --- | ---: | ---: | ---: |
| Root `/dev/vda1` |119,395,266,560|111.20|105|
| Market volume `/dev/sda` |1,077,225,484,288|1,003.24|305|

Root headroom is only about6.20GiB above its unchanged floor. At07:17:06UTC,
root had119,517,601,792B free, with74,496,962free inodes; volume had
43,081,296free inodes. Both exceed the100,000inode floor. These are volatile
shared-host observations, not a reservation or a guarantee for a later run.

The earlier native137 STOP observed109,417,525,248B free. Its byte deficit
has disappeared during other host activity. **This investigation reclaimed
0bytes**: no delete/prune/move, service restart, mount change, GET, build/pull
or F4 container start occurred. The cause of the external space increase
was not established; do not attribute it to this work.

## Bounded inventory, not a full-host disposal certificate

Allocated bytes measured with filesystem-local `du -x`, low I/O/CPU priority
and explicit10–45second scan timeouts:

| Location | Allocated bytes | Disposition |
| --- | ---: | --- |
| `/var/lib/containerd` |46,602,424,320|Keep; daemon-managed shared content/snapshots, not safe manual deletion|
| `/var/lib/docker` |40,312,737,792|Keep; includes35,073,056,768B volumes and3,390,210,048B container logs|
| `/home/bobby` |88,700,772,352|Keep; includes active workspaces, environments, IDE and agent state|
| `/srv/portal-ci-runner` |36,178,001,920|Keep; other project/active CI, not a free cache allowance|
| `/srv/primus/historical-market-data` |550,395,904|Keep required local control/state/logs/releases; not an obsolete market-volume copy|

The multi-root scan and the `/tmp` scan reached their timeouts; no complete
`/var`, `/srv`, `/tmp` or whole-root total is claimed. Partial temporary
workspace results are not classified as disposable. No secret contents were
read. Paths above identify accounting scope, not approved removal targets.

Rootful `docker system df` reported235images/43.37GB,320containers/7.201MB,
76volumes/35.05GB and3.158GB build cache. Its nominal reclaimable totals
(32.51GB images,8.249GB volumes,1.385GB cache) are **not** validated safe
targets or additive physical space. Journal reports3.7G, retained.

Exact container `.Image` IDs, not merely `ancestor` matches, confirm four
available HMD images are referenced: vn30-tail1, maintenance256,
collector-live5, phase-e3containers. `phase-g-7bc78fe53718`
(`74f5bf833593f48aa023109ea4906cd1e1c2747ccb944b4f642b554a28ead375`)
has no current container reference, but its892MB nominal size is not unique
reclaimable allocation; no release/retention deletion decision was made.
Keep all five images rather than perform an unnecessary global prune.

## Preserved qualification and next admission boundary

Actual native136 remains container
`4bb8d25b09077f402b723aa19eab6ecbcd8f30e5de20c9de64cbce1a3b3665d0`,
exited0/noOOM/restarts0; its1,747PASS tests and frozen source are retained.
Native137 controller remains MainPID0/exit1/NRestarts0, with its original
`STOP_RETAINED_NO_RETRY`; no matching, CREATE, publication or updater ran.

Release manifest rehashed at07:19:54UTC remains
`f551982ef7310a036267cab10b85268dcae21605bef979373d7c8698bc3c908b`.
No financial/shared ledger was written by this audit. Preserve full failed
posted charges and cumulative14,360/14,400wait seconds (40seconds left).
The old shared900second RAM window must not be restarted implicitly.

No cleanup is needed merely to pass the currently observed byte floor.
Continuation still needs an explicit runtime readmission covering the failed
137 action and remaining matching/wait lifetime, preserving reusable136
only if its exact source/authority requirements continue to match. The disk
approval is not that numerical/start/window permission. Do not rerun136,
download or build again just to repeat this capacity check.
