"""Explicit DR3: reuse authenticated S1 projections, normalize every prefix row.

The old DR2 ZIP/receipts/start remain untouched. No publish, API, raw cleanup,
new image or consumer environment change. This owns a distinct one-use run.
"""
import json
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import a1_dr2 as previous, a1_norm_pilot as norm
from tools.okx_overnight.a1_dr2_control import bootstrap as old_bootstrap
from tools.okx_overnight.a1_dr3_fit import fit as measured_fit
from tools.okx_overnight.a1_s1_reuse import RECEIPT_PINS, qualified_predecessor, artifacts, prior

MIB,GIB=1024**2,1024**3
old,cal=previous.old,previous.cal
PACKET='A1-DR3-20261114'
STARTED,DEADLINE=1794669600,previous.DEADLINE  #15:20UTC; SAME02:11:37UTC final cap
RUN=previous.RUN.parent/'20261114-A1-DR3-v1'
SOURCE_ROOT='tools/okx_overnight/a1_dr3_entry.py'
SOURCE_PACKET=old.old.n.REPO/'configs/okx_a1_dr3_prestart_signature_fix_20261114.json'
APPROVAL_ENV='PRIMUS_HMD_OKX_A1_DR3_20261114_APPROVED'
CONTAINER_NAME='primus-hmd-okx-a1-dr3-20261114'
CAPS=dict(previous.CAPS)
PIPELINE_TEMP_CAP=99*GIB
# Retain FULL first native preparation, which stopped before RUN/start creation.
# A JavaScript JSON intermediate rounded nanosecond stat integers. The new
# packet is emitted as original Python JSON BYTES, never decoded through JS.
PREP_CPU,PREP_READ,PREP_OUTPUT=360,256*MIB,32*MIB
CONTROL_CPU,CONTROL_READ=900,8*GIB
PREVIEW_TEMP_RESERVE=64*MIB
SEMANTICS=previous.SEMANTICS
CAL_RECEIPTS=previous.CAL_RECEIPTS
TESTS=previous.TESTS+['tests.test_okx_a1_s1_reuse','tests.test_okx_a1_dr3_fit',
    'tests.test_okx_a1_dr3','tests.test_okx_a1_normalization','tests.test_okx_a1_norm_pilot']
ADDITIONAL_RO_MOUNTS=[(previous.RUN,'/dr2',False)]
WORKER_STOP='DR3_STOP_RETAINED_NO_RETRY'
WORKER_SUCCESS='DR3_FULL_ACCEPTANCE_AND_BENCHMARK_PASS'
CONTROL_SUCCESS='DR3_COMPLETE_PRIVATE_NOT_PUBLISHED'
START_STATUS='DR3_STARTED'
PROGRESS_STATUS='DR3_RUNNING_PRIVATE'
SIGNAL_STOP_REASON='DR3_SIGNAL_OR_HARD_GUARD'
NORM_CID='44776192925a862a719aa0058a34956dbb09ec442a1417335dd589c5fd5e25b8'
NORM_RECEIPTS={
    'out/measurements.json':'6d0f58862e58d5bec3438534a3e3eb84e746132d13349b0c4d258dcf4ef3ea6a',
    'out/terminal.json':'23edefe386faf5bebf5a7910a9a02d50915411f13a508ff40c3fb467730a3038',
    'completion.json':'8d0be73fedf6216ab702bd35f4f593e5268f677a87a3baa8629104b9cfb132e9',
}


def bootstrap(pin):
    args=old_bootstrap(pin)
    args[-1]=args[-1].replace('from tools.okx_overnight.a1_dr2_worker import inside;',
        'from tools.okx_overnight.a1_dr3_entry import inside;')
    require('a1_dr3_entry import inside' in args[-1] and 'a1_dr2_worker import inside' not in args[-1],
        'DR3_EXACT_NEW_FROZEN_ENTRYPOINT')
    return args


def retained(cal_root,dr1_root):
    from tools.okx_overnight.n02_tests import inspect
    from tools.okx_overnight.n204_offline_profile import validate
    base=previous.retained(cal_root,dr1_root)
    dr2_actual=inspect(prior.CONTAINER_ID)
    documents={name:(previous.RUN/name).read_bytes() for name in RECEIPT_PINS}
    settled=qualified_predecessor(documents,dr2_actual)['retained_debits']
    require(all(sha(norm.RUN/name)==pin for name,pin in NORM_RECEIPTS.items()),'DR3_ACTUAL_NORM_RECEIPTS')
    completion=json.loads((norm.RUN/'completion.json').read_bytes())
    terminal=json.loads((norm.RUN/'out/terminal.json').read_bytes())
    actual=inspect(NORM_CID); state=actual['State']
    reg=json.loads((norm.RUN/'registration.json').read_bytes())
    require(actual['Id']==completion['container_id']==NORM_CID and state['Status']=='exited'
        and state['ExitCode']==0 and not state.get('Error') and actual['RestartCount']==0
        and all(state[k] is False for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
        and completion['status']==terminal['status']=='NORM1_COMPLETE_NOT_ACCEPTANCE'
        and completion['worker']==terminal and completion['failure'] is terminal['failure'] is None
        and completion['successor_full_conservative_debit']==norm.CAPS
        and completion['prior_budgets_reset'] is False,'DR3_ACTUAL_NORM_CLEAN_EXIT_WITH_COSTS')
    validate(actual,json.loads((norm.RUN/'out/kernel.json').read_bytes()),container_id=NORM_CID,
        command=norm.bootstrap(reg['source_zip_sha256']),host_netns=reg['host_netns'],resource_profile=(1,2*GIB))
    require(json.loads((norm.RUN/'out/fixtures.json').read_bytes())==dict(passed=True,tests_run=53,skipped=0),
        'DR3_REAL53_MATCHING_NORMALIZATION_FIXTURES')
    base.update(normalization=json.loads((norm.RUN/'out/measurements.json').read_bytes()),
        dr2_actual=dr2_actual,norm_receipts=dict(NORM_RECEIPTS),
        cpu_seconds_debit=settled['cpu_seconds']+60+norm.CAPS['cpu_seconds'],
        spent_read_lower_bound=settled['read_known_lower_bound']+512*MIB+norm.CAPS['read_bytes'],
        allocations=dict(temp_bytes=settled['temp_bytes']+norm.CAPS['temp_bytes'],
            output_bytes=settled['output_bytes']+MIB+norm.CAPS['output_bytes']))
    return base


def remaining_fit(bound,measurements,database_sizes,*,normalization,prefix_rows=0,
        pending_prefix_rows=27876073,**kwargs):
    return measured_fit(bound=bound,measurements=measurements,database_sizes=database_sizes,
        normalization=normalization,prefix_rows=prefix_rows or 27876073,
        pending_prefix_rows=pending_prefix_rows,clone_temp_bytes=kwargs['clone_bytes'],**kwargs)


def reuse_projections(activation,*,guard,charge):
    documents={name:(Path('/dr2')/name).read_bytes() for name in RECEIPT_PINS}
    return artifacts(Path('/dr2'),documents,activation['retained']['dr2_actual'],guard=guard,charge=charge)


def registered(packet,pin,members):
    require(packet['packet']==PACKET and packet['started_epoch']==STARTED and packet['deadline_epoch']==DEADLINE
        and packet['source_zip_sha256']==pin and packet['members']==members and packet['caps']==CAPS
        and packet['manifest_sha256']==old.old.MANIFEST and packet['pipeline_temp_cap']==PIPELINE_TEMP_CAP
        and packet['max_starts']==1 and packet['retries']==0 and packet['prior_budgets_reset'] is False
        and packet['cal_receipts']==CAL_RECEIPTS and packet['dr1_receipts']==cal.RECEIPTS
        and packet['dr2_receipts']==RECEIPT_PINS and packet['norm_receipts']==NORM_RECEIPTS,
        'DR3_PRECOMMITTED_SOURCE_COSTS_AND_FIXED_CLOCK')


def completed(actual,terminal):
    # Reuse exact result/cap predicates without manufacturing an old receipt.
    state=actual['State']
    require(actual['Id'] and state['Status']=='exited' and state['ExitCode']==0
        and not state.get('Error') and actual['RestartCount']==0
        and all(state[k] is False for k in ('Running','OOMKilled','Dead','Restarting','Paused')),
        'DR3_ACTUAL_CLEAN_EXIT')
    result=terminal['result']
    require(terminal['status']==WORKER_SUCCESS and terminal['failure'] is None
        and terminal['consumer_released'] is False
        and result['acceptance']['source_rows']==145113167 and result['acceptance']['gap_buckets']==0
        and result['acceptance']['expected_intervals_complete'] is True
        and result['source_proof_verified'] is result['all248_raw_ledger_part_hashes_verified'] is True
        and result['network_requests']==result['raw_deleted']==0,'DR3_FULL_ACTUAL_ACCEPTANCE_REQUIRED')
    require(terminal['cpu_seconds_charged']<=CAPS['cpu_seconds']
        and terminal['read_bytes_charged']<=CAPS['read_bytes']
        and terminal['observed_resources']['temp_bytes']<=CAPS['temp_bytes']
        and terminal['observed_resources']['output_bytes']<=CAPS['output_bytes']
        and terminal['finished_epoch']<=DEADLINE,'DR3_FINAL_UNCHANGED_CAPS')
