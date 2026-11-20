# F4 FULL-UNIVERSE frozen native qualification

Authority: unchanged approved card `OKX_F4_FULL_UNIVERSE_RECOVERY_PACKET_20261120.md`,
commit `9723d97b2184fe2a4fe441c4dffe5fa81e5624ae`, SHA256
`42828c16c950fab9313948f231e1f54463d061ab2c98337565a0f969f35e9738`.
This record is not market authority or a renewal of any deadline.

## Initial native44 / 2 GiB

Source commit: `659ca7b522831f452a409d817f86a633a0478665`.
409 frozen members; 952 test executions, retaining the complete predecessor
916-execution multiset without omitting source or tests.

- ZIP SHA256: `e8655b0ad067248d9a735adb81def7947fbf2984e57bfd61923b22d6f11eac1f`
- Config SHA256: `63fdfd249caa89a2771adcca5edf68d99b12effad8a22df8058cd9675ae3dbb5`
- Exact ordered test IDs SHA256: `1393afaecbdb35f6180d30435c9da9b2ff6412abcf86cc06fa3cc5e08ab8cfa6`

Run once under the normal Bobby build slot: 1 CPU/2 GiB/no swap,
offline/read-only/cap-drop/no-new-privileges/128 PIDs. Worker bounds remain
255 CPU-seconds, 600 wall-seconds, 2 GiB logical read/decode and 128 MiB tmpfs;
parent 60 CPU-seconds and 8 MiB output. Existing pinned image only, no build/pull.
ZIP bounds remain 6 MiB expanded/4 MiB compressed. Native45 at 1 GiB must use
the identical source members and exact test inventory after native44 PASS.
Only the one card-authorized shared pre-Work correction46/47 is available.

PREP hard end: 20 November 2026 20:00 UTC. Packet hard end:
22 November 2026 03:00 UTC. Every prior cost and failed result is retained.
Qualification PASS alone does not permit bypassing matching full-density,
whole-pipeline FIT, source/quality/reader/ACL/CAS or financial admission gates.

## Native44 actual result / native45 freeze

Native44 PASS: 952 executions, zero failures/errors/skips, 72.842394 CPU-seconds,
74.687862 worker wall-seconds, process peak RSS 310,264 KiB, logical
read/decode 1,429,241,748 bytes. Actual container exited0/noOOM/restart0;
kernel observed 1 CPU/2 GiB/no swap, offline/read-only, cap-drop and NNP.
Container: `409e45774ed236146062d0447464fb1c2a56a0a09098169c1691a8c41d3b3808`.
No canonical mount or provider request; this is not commissioning.

Native45 /1 GiB source commit: `be9c2b79039449025ff7e64ada5a9a5a59d70734`.
Same 409 members, ZIP and 952-test inventory as native44:

- ZIP SHA256: `e8655b0ad067248d9a735adb81def7947fbf2984e57bfd61923b22d6f11eac1f`
- Config SHA256: `ff676c321d05273b76ee50dedbb8636df6f2352f6306563ce9bc6744e98b6662`
- Test IDs SHA256: `1393afaecbdb35f6180d30435c9da9b2ff6412abcf86cc06fa3cc5e08ab8cfa6`

Native45 is authorized once with 1 GiB instead of 2 GiB; all other worker,
parent, source, network and fixed-clock bounds above remain unchanged.
