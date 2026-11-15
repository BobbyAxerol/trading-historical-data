"""New bounded combined-pipeline measurement; no old worker/cap/clock reset."""
import datetime as dt
import math
from pathlib import Path
import sys

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import a1_digest_packet as old

MIB,GIB=old.MIB,old.GIB
BASE_METADATA_CONTEXT=old
REPO,RUNTIME,NORM_ROOT,NORM_PIN,DR3_ROOT,DR3_PINS=old.REPO,old.RUNTIME,old.NORM_ROOT,old.NORM_PIN,old.DR3_ROOT,old.DR3_PINS
PACKET='A1-M3-COMBINED-20261115'
ENTRY_MODULE='tools.okx_overnight.a1_combined_control'
APPROVAL_ENV='PRIMUS_HMD_A1_M3_20261115_APPROVED'
RUN=RUNTIME/'state/okx_historical/phase_h06_acceptance/20261115-A1-M3-v1'
NAME='primus-hmd-okx-a1-m3-20261115';UNIT=NAME+'.service'
SOURCE_PACKET=REPO/'configs/okx_a1_m3_20261115.json'
PREP_STARTED=int(dt.datetime(2026,11,15,5,3,37,tzinfo=dt.timezone.utc).timestamp())
DEADLINE=old.DEADLINE  # ORIGINAL15Nov17:30:40UTC, never renewed
CAPS=dict(cpu_seconds=1200,read_bytes=4*GIB,temp_bytes=2*GIB,output_bytes=256*MIB)
PREP_CPU,CONTROLLER_CPU=240,120
PREP_READ,CONTROLLER_READ=256*MIB,128*MIB
WORKER_WALL=1200;RESOURCE_PROFILE=(2,4*GIB);WORKER_CPU_LIMIT=(820,830)
MANIFEST=old.MANIFEST;V06_ID,V06_UNIT=old.V06_ID,old.V06_UNIT
M2_ROOT=old.RUN
M2_REG='bb7aac77ebc38182a373abc81d998f2dd603823c2b685acde090cea4bb7a6def'
M2_ZIP='8876a27ee3eb530ed17bbc5d17af6d410327f7da820d46695d3f3db09cd55290'
M2_ID='2ca719f0820bfeaf043b6aa0c4d4914df3f008fcdc2eab413e4d98980f55becf'
M2_TERMINAL='d4cde957c3b64d4f181f0e83a2b94432f7719e80c868d5a4550b5a995b947e69'
M2_COMPLETION='f1e2b94ebbaa60a3cba1d148399d382d521bf2a4ebdc9e01a76d21f373f57514'
M2_MEASURED_GROUPS=old.GROUPS-{'1/SWAP/ETH-USDT','2/FUTURES/ETH-USD','2/OPTION/ETH-USD'}
M2_FILES=('control/registration.json','control/worker-registration.json','out/kernel.json',
    'out/tests.json','out/measurements.json','out/terminal.json','launch.json','actual-terminal.json','completion.json')
WORKER_SUCCESS='M3_COMBINED_EIGHT_PARTS_COMPLETE_NOT_ACCEPTANCE'
CONTROL_SUCCESS='M3_COMPLETE_NOT_ACCEPTANCE';STOP='M3_STOP_RETAINED_NO_RETRY'
MEASUREMENT_DB_ACCESS=True
MIN_TESTS=80
SOURCE_PREP_DEBITS=dict(cpu_seconds=240,read_bytes=256*MIB,output_bytes=4*MIB)
PRIOR=dict(old.PRIOR,
    cpu_seconds=old.PRIOR['cpu_seconds']+old.CAPS['cpu_seconds']+SOURCE_PREP_DEBITS['cpu_seconds'],
    new_read_bytes=old.PRIOR['new_read_bytes']+old.CAPS['read_bytes']+SOURCE_PREP_DEBITS['read_bytes'],
    temp_bytes=old.PRIOR['temp_bytes']+old.CAPS['temp_bytes'],
    output_bytes=old.PRIOR['output_bytes']+old.CAPS['output_bytes']+SOURCE_PREP_DEBITS['output_bytes'])
TESTS=['tests.test_okx_'+name for name in ('a1_combined_packet','a1_measurement_context',
    'a1_combined_measurement','a1_digest_measurement',
    'a1_stage_profile','a1_batched_pipeline','a1_arrow_finalize','a1_transaction_batch',
    'a1_prepared_exact','a1_prepared_digest','overnight_a1_exact','a1_transaction_batch_native',
    'a1_arrow_finalize_native','a1_batched_pipeline_native','overnight_a1_pipeline','overnight_a1_benchmark')]


def policy():
    return dict(packet=PACKET,prep_started_epoch=PREP_STARTED,hard_deadline_epoch=DEADLINE,
        caps=CAPS,prep_cpu_debit=PREP_CPU,controller_cpu_reserve=CONTROLLER_CPU,
        read_debit=PREP_READ+CONTROLLER_READ,worker_wall_seconds=WORKER_WALL,
        resource_profile=list(RESOURCE_PROFILE),manifest_sha256=MANIFEST,
        norm_registration_sha256=NORM_PIN,dr3_receipt_pins=DR3_PINS,
        m2_registration_sha256=M2_REG,m2_source_zip_sha256=M2_ZIP,
        m2_container_id=M2_ID,m2_terminal_sha256=M2_TERMINAL,m2_completion_sha256=M2_COMPLETION,
        prior_costs=PRIOR,max_starts=1,retries=0,network_gets=0,original_db_access=False,
        measurement_db_access=True,publish=False,prior_budgets_reset=False)


def admission(now):
    require(type(now) in (int,float) and math.isfinite(now)
        and PREP_STARTED<=now<DEADLINE-WORKER_WALL-60,'M3_ORIGINAL_MASTER_FULL_WINDOW')
    require(PRIOR['cpu_seconds']+CAPS['cpu_seconds']<=110000
        and PRIOR['new_read_bytes']+CAPS['read_bytes']<=256*GIB
        and PRIOR['temp_bytes']+CAPS['temp_bytes']<=128*GIB
        and PRIOR['output_bytes']+CAPS['output_bytes']<=24*GIB,'M3_ALL_OLD_PREP_M2_COSTS_RETAINED')


def selected(value):return old.selected(value)


def stopped_m2(completion,terminal,launch,actual,items):
    """Authenticate the exact consumed harness failure; NEVER manufacture PASS.

    M3 measures all eight whole pipelines independently, not an M2 restart.
    Five partial paired timings cannot certify the three unmeasured parts.
    """
    selected(items);state=actual['State'];cid=launch['container_id']
    require(type(cid) is str and len(cid)==64 and all(c in '0123456789abcdef' for c in cid)
        and actual['Id']==completion['container_id']==cid==M2_ID and state['Status']=='exited'
        and state['Running'] is False and state['Pid']==0 and state['ExitCode']==1
        and all(state.get(k) is False for k in ('OOMKilled','Dead','Restarting','Paused'))
        and not state.get('Error') and actual['RestartCount']==0,
        'M3_AUTHENTIC_M2_ACTUAL_TERMINAL')
    require(completion['status']=='M2_STOP_RETAINED_NO_RETRY'
        and completion['failure']==dict(type='QualificationError',reason='M2_ACTUAL_CLEAN_EXIT')
        and completion['worker'] is None
        and terminal['failure']==dict(type='QualificationError',reason='A1_BATCH_DECLARED_GROUP_BOUNDS')
        and terminal['status']=='M2_STOP_RETAINED_NO_RETRY'
        and completion['successor_full_conservative_debit']==old.CAPS
        and completion['prior_budgets_reset'] is terminal['prior_budgets_reset'] is False
        and terminal['original_db_opened'] is terminal['measurement_db_opened'] is False
        and terminal['consumer_released'] is terminal['data_accepted'] is False
        and terminal['network_requests']==terminal['raw_deleted']==0,'M3_GENUINE_CONSUMED_M2_FAILURE_NOT_PASS')
    require(type(terminal['cpu_seconds_charged']) in (int,float)
        and math.isfinite(terminal['cpu_seconds_charged'])
        and 0<=terminal['cpu_seconds_charged']<=old.CAPS['cpu_seconds']
        and type(terminal['read_bytes_charged']) is int
        and 0<=terminal['read_bytes_charged']<=old.CAPS['read_bytes'], 'M3_M2_SETTLED_UNDER_CAPS')
    measured=terminal['measurements']
    require(type(measured) is dict and set(measured)==M2_MEASURED_GROUPS,
        'M3_M2_ONLY_FIVE_GENUINE_PARTIAL_GROUPS')
    for item in items:
        if item['group'] not in measured:continue
        result=measured[item['group']]
        require(result['rows']==item['part']['rows'] and result['part']==item['part']
            and result['report_sha256']==item['artifact']['report_sha256']
            and result['all_output_columns_compared'] is result['original_exact_checker_on_every_row'] is True,
            'M3_M2_ORIGINAL_ROWS_AND_FULL_COLUMN_PARITY')
    return dict(container_id=cid,full_m2_debit=old.CAPS,source_accepted=False,
        paired_measurement_complete=False,m2_accepted=False,retained_failure=terminal['failure'],
        original_master_renewed=False,original_db_access=False)


def extra_bindings(reg):
    return [(M2_ROOT/name,'/m2/'+name,True) for name in M2_FILES]


def measure_item(item,*,guard,charge):
    from tools.okx_overnight.a1_combined_measurement import measure
    return measure(item,guard=guard,charge=charge,output=Path('/out/_scratch/whole')/item['group'].replace('/','_'))


def pinned_metadata():
    from tools.okx_overnight.a1_combined_control import metadata_inputs
    return metadata_inputs(context=sys.modules[__name__])


def extra_quiescence():
    from tools.okx_overnight.a1_combined_control import m2_unit_terminal
    return m2_unit_terminal(context=sys.modules[__name__])


def verify_worker_inputs(reg):
    from tools.okx_overnight.a1_combined_control import verify_m2_inputs
    return verify_m2_inputs(reg,context=sys.modules[__name__])


def finalize_measurement(reg,*,guard,charge):
    from tools.okx_overnight.a1_combined_measurement import measure_joint
    return measure_joint(reg['selected'],guard=guard,charge=charge,output=Path('/out/_scratch/joint'))


def validate_measurements(terminal):
    measured=terminal['measurements'];extra=terminal['additional_measurement']
    require(set(measured)==old.GROUPS and sum(value['rows'] for value in measured.values())==77089
        and all(len(value['comparisons'])==2 and all(result['all_canonical_fields_compared'] is True
            and result['all_staging_fields_digest_ordinal_compared'] is True
            for result in value['comparisons'].values()) for value in measured.values()),
        'M3_GENUINE_EIGHT_WHOLE_PIPELINE_PARITY')
    require(extra['status']=='JOINT_WHOLE_PART_CURSOR_BENCHMARK_NOT_ACCEPTANCE'
        and extra['pipeline']['source_rows']==77089 and len(extra['benchmark']['queries'])==6
        and extra['data_accepted'] is extra['consumer_released'] is False,
        'M3_ACTUAL_JOINT_BENCHMARK_NOT_FULL_ACCEPTANCE')
