# M5 exact frozen native qualification

Owner approved M5 card a2ab811; included PREP only, no market authority here.
Source commit cb5094900db87e42e75009e941727b6c28b005e1.
390 unchanged source members; expanded4,170,332B within original4MiB.
ALL857 retained IDs plus18 new,875 total, zero skips required.

## Initial pair32/2GiB →33/1GiB

Native32 config SHA256:
`92d4b1aadff01c86c4e57dd565470fe8dd4df814fe8a0c7c53d2eb6efea4287d`

Exact ZIP SHA256:
`ac6b0f8ff77f7e955f264a331daaf2517075db3e988abb81d30375292ae97a8d`

Exact expected test-ID inventory SHA256:
`332688a061a0778fb5e8e7b22dd90a6fba06e3fc4727e9a275b02f456fefc5e5`

Existing pinned image only,1CPU/no-network/no-swap/RO/cap-drop/NNP/128PIDs;
native255CPU/600wall/2GiBread/128MiBtmpfs, parent60CPU/8MiBout.
Original PREP end19Nov20UTC/final22Nov03UTC remain fixed.
Native qualification is not CREATE-only integration, measurement, canary,
source data acceptance, publication or updater commissioning.

## One conditional corrected pair34/2GiB →35/1GiB

Native32 retained STOP:874PASS/1old namespace fixture failure/0skips,
no OOM/restart/network/market. Native33 unused; no transfer of that right.
Source correction efe5d30c56d2194cefa84e260eea7ad9a5cb8b57 updates ONLY the
fixture's allowed stage4/denied stage5, preserving ALL875 expected IDs.
Focused shadow/M5/precreate28regressions PASS/zero skips before freeze34.

Native34 config SHA256:
`2681a85fb05b232bd10ae78d0007378f8ad61437588d15b524e2cab682a14539`

Corrected exact ZIP SHA256:
`459fbefa6aac801e58662dd516c319cbfa3239ef5e2e817b11e606f82d0079bd`

Same expected test-ID inventory:
`332688a061a0778fb5e8e7b22dd90a6fba06e3fc4727e9a275b02f456fefc5e5`

Only this one remaining technical correction is approved. If it fails, STOP;
no additional pair, measurement retry, market retry, source relabelling or
new clock. Every old cost and immutable failed source remains retained.

Native34 actual875PASS/0errors/failures/skips;74.728CPU-s,
1,412,784,717read-decodeB,308,516KiB peak RSS; exit0/noOOM/restart0.
Exact container98ef8dc9735b34563b3e8f954605fcb0ae659ed559e475148c390e61987ec480.

Native35 config SHA256:
`93f655c23695041a73b4d97aaafc78e3c16da233be2e6f28474a1dd01266f8a7`

Native35 uses the identical corrected ZIP459fbefa… and875ID inventory above,
only the explicit memory profile is1GiB. No qualification claim before run.
