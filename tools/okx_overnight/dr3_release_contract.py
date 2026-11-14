"""Distinct finite DR3 publication policy; shared accounting, never old retry.

Source preparation only until committed source/manifest registration and
actual full DR3 settlement plus all four manifest holders are terminal.
"""
from functools import partial
from pathlib import Path

from tools.okx_overnight import dr1_release_contract as shared
from tools.okx_overnight import dr3_release_handoff as handoff

old, probe = shared.old, shared.probe
GIB, MIB, PHYSICAL = shared.GIB, shared.MIB, shared.PHYSICAL
PACKET='H10-DR3-P1-20261114'
RUN=old.RUNTIME/'state/okx_historical/phase_h10_dr3_release/20261114-P1-v1'
PROFILE='DR3-P1'
NAME=probe.DR3_NAME
PHASE_CGROUP=probe.DR3_CGROUP
SLICE=Path(PHASE_CGROUP).name
CAPS=dict(shared.CAPS)
PREP_CPU,CONTROLLER_CPU=shared.PREP_CPU,shared.CONTROLLER_CPU
PREP_READ,CONTROLLER_READ=shared.PREP_READ,shared.CONTROLLER_READ
WORKER_READ,NATIVE_READ,PREP_OUTPUT=shared.WORKER_READ,shared.NATIVE_READ,shared.PREP_OUTPUT
LIMITS=dict(shared.LIMITS)
IDENTITY=shared.IDENTITY
SOURCE_SCHEMA='hmd-okx-dr3-p1-source-registration-v1'
SOURCE_PACKET=old.REPO/'configs/okx_dr3_p1_source_20261114.json'
PHASE='DR3_RELEASE'
PREDECESSOR_RUN=handoff.d.RUN
PREDECESSOR_PACKET=handoff.d.PACKET
HANDOFF_STATUS='DR3_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION'
HARD_DEADLINE=probe.DR3_DEADLINE
WORKER_ENTRY='tools.okx_overnight.dr3_release_entry'
APPROVAL_ENV='PRIMUS_HMD_DR3_P1_APPROVED'
PRIVATE_STATUS='PRIVATE_DR3_WHEEL_LINKS_QUERY_PASS_NOT_PUBLICATION'
COMPLETE_STATUS='DR3_P1_PUBLISHED_ACTUAL_BOTH_USERS_PASS'
SOURCE_ROOTS=('tools/okx_overnight/dr3_release_entry.py',
    'tools/okx_overnight/dr1_release_control.py','tools/okx_overnight/dr1_release_worker.py',
    'tests/test_okx_dr1_release_control.py','tests/test_okx_dr3_release_control.py',
    'tests/test_okx_dr3_manifest_interlock.py')
physical=shared.physical
source_packet=partial(shared.source_packet,context='DR3')
activate=partial(shared.activate,context='DR3')
validate_activation=partial(shared.validate_activation,context='DR3')
child_resources=partial(shared.child_resources,context='DR3')
controller_resources=partial(shared.controller_resources,context='DR3')
package_argv=partial(shared.package_argv,context='DR3')
