"""One owner-approved corrective measurement, never a retry of old M3."""
import hashlib
import math
from pathlib import Path
import subprocess
import sys

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import a1_combined_packet as old
from tools.okx_overnight import a1_combined_control as combined
from tools.okx_overnight import a1_digest_control as shared
from tools.okx_overnight.a1_combined_packet import (
    MIB,GIB,REPO,RUNTIME,NORM_ROOT,NORM_PIN,DR3_ROOT,DR3_PINS,BASE_METADATA_CONTEXT,
    MANIFEST,V06_ID,V06_UNIT,M2_ROOT,M2_REG,M2_ZIP,M2_ID,M2_TERMINAL,M2_COMPLETION,
    M2_FILES,M2_MEASURED_GROUPS,stopped_m2,selected,measure_item,
    finalize_measurement,validate_measurements)

PACKET='A1-M3-R1-COMBINED-20261115'
ENTRY_MODULE='tools.okx_overnight.a1_combined_r1_packet'
APPROVAL_ENV='PRIMUS_HMD_A1_M3_R1_20261115_APPROVED'
RUN=RUNTIME/'state/okx_historical/phase_h06_acceptance/20261115-A1-M3-r1-v1'
NAME='primus-hmd-okx-a1-m3-r1-20261115';UNIT=NAME+'.service'
SOURCE_PACKET=REPO/'configs/okx_a1_m3_r1_20261115.json'
PREP_STARTED=1794724261  #15Nov06:31:01UTC, first approved preparation; not renewed
DEADLINE=old.DEADLINE
CAPS=dict(cpu_seconds=600,read_bytes=4*GIB,temp_bytes=2*GIB,output_bytes=256*MIB)
PREP_CPU,CONTROLLER_CPU=120,120
PREP_READ,CONTROLLER_READ=128*MIB,128*MIB
WORKER_WALL=1200;RESOURCE_PROFILE=(2,4*GIB);WORKER_CPU_LIMIT=(330,340)
WORKER_SUCCESS='M3_R1_COMBINED_EIGHT_PARTS_COMPLETE_NOT_ACCEPTANCE'
CONTROL_SUCCESS='M3_R1_COMPLETE_NOT_ACCEPTANCE';STOP='M3_R1_STOP_RETAINED_NO_RETRY'
MEASUREMENT_DB_ACCESS=True
PRIOR=dict(old.PRIOR,
    cpu_seconds=old.PRIOR['cpu_seconds']+old.CAPS['cpu_seconds'],
    new_read_bytes=old.PRIOR['new_read_bytes']+old.CAPS['read_bytes'],
    temp_bytes=old.PRIOR['temp_bytes']+old.CAPS['temp_bytes'],
    output_bytes=old.PRIOR['output_bytes']+old.CAPS['output_bytes'])
TESTS=[*old.TESTS,'tests.test_okx_a1_combined_r1_packet'];MIN_TESTS=110
M3_ROOT=old.RUN
M3_ID='a8aeddbf59ec7e0266c2b62b49a8ecd9f180398cf377d1f929a82468006b0cbd'
M3_ZIP='cd49558175e626c7b3436e2d019616480b446519832a289e5aee2e648620d561'
M3_PINS={
    'control/registration.json':'d589cb89defda8cd9950380f8595ce243cecf4fc0c9413e6da0356f811a67f9f',
    'control/worker-registration.json':'c3b1666dd1201c8cdff9560352e8a80d5263a401a59bee8ecc8637d1ec2ba07b',
    'out/kernel.json':'0aaf1d7abee590d06d289cad2e0d3a329dbf42c69e158f4fd06ea0a2fefc4c5c',
    'out/tests.json':'fe608198b7fd0a55554644b032a9667133f7eb4fdd6d411e25a831793b8554f0',
    'out/terminal.json':'89e652f87a48022151cf44c82566ea8e3e4804b910771cee6d13ddf4f13bb87a',
    'launch.json':'237416398a9d9be2dcf3c1e8a92912c5140e2e16cbbe306a47899d06dabbe038',
    'actual-terminal.json':'13ff1726f663f68900c1c5e5af9766422173382033b9fe3d32e4c1af2315a8eb',
    'completion.json':'9ad92c87b9cacc460981c40fc2d03bba5d817a015460fba01fd4868435747715',
}


def policy():
    return dict(old.policy(),packet=PACKET,prep_started_epoch=PREP_STARTED,caps=CAPS,
        prep_cpu_debit=PREP_CPU,controller_cpu_reserve=CONTROLLER_CPU,
        read_debit=PREP_READ+CONTROLLER_READ,prior_costs=PRIOR,
        m3_source_zip_sha256=M3_ZIP,m3_container_id=M3_ID,m3_receipt_pins=M3_PINS)


def admission(now):
    require(type(now) in (int,float) and math.isfinite(now)
        and PREP_STARTED<=now<DEADLINE-WORKER_WALL-60,'M3_R1_ORIGINAL_MASTER_FULL_WINDOW')
    require(PRIOR['cpu_seconds']+CAPS['cpu_seconds']<=110000
        and PRIOR['new_read_bytes']+CAPS['read_bytes']<=256*GIB
        and PRIOR['temp_bytes']+CAPS['temp_bytes']<=128*GIB
        and PRIOR['output_bytes']+CAPS['output_bytes']<=24*GIB,'M3_R1_ALL_SPENT_COSTS_RETAINED')


def stopped_m3(documents,actual,items):
    selected(items)
    terminal=documents['out/terminal.json'];done=documents['completion.json']
    tests=documents['out/tests.json'];state=actual['State']
    require(actual['Id']==done['container_id']==documents['launch.json']['container_id']==M3_ID
        and state['Status']=='exited' and state['Running'] is False and state['Pid']==0
        and state['ExitCode']==1 and actual['RestartCount']==0
        and all(state.get(k) is False for k in ('OOMKilled','Dead','Restarting','Paused'))
        and not state.get('Error'),'M3_R1_GENUINE_M3_TERMINAL')
    require(done['status']==terminal['status']==old.STOP and done['worker'] is None
        and done['failure']==dict(type='QualificationError',reason='M2_ACTUAL_CLEAN_EXIT')
        and terminal['failure']==dict(type='QualificationError',reason='M2_ALL_MATCHING_NATIVE_FIXTURES')
        and terminal['measurements']=={} and terminal['additional_measurement'] is None
        and done['successor_full_conservative_debit']==old.CAPS
        and done['prior_costs']==terminal['prior_costs']==old.PRIOR
        and done['prior_budgets_reset'] is terminal['prior_budgets_reset'] is False
        and terminal['original_db_opened'] is terminal['consumer_released'] is terminal['data_accepted'] is False
        and terminal['network_requests']==terminal['raw_deleted']==0,
        'M3_R1_KEEP_FAILED_FIXTURE_AND_FULL_M3_DEBIT')
    require(tests['passed'] is False and tests['tests_run']==104 and tests['errors']==1
        and tests['failures']==tests['skipped']==0
        and tests['codec_versions']=={'pyarrow':'20.0.0','duckdb':'1.5.5'},
        'M3_R1_AUTHENTIC_103_PASS_ONE_ERROR_NOT_SUCCESS')
    require(type(terminal['cpu_seconds_charged']) in (int,float)
        and math.isfinite(terminal['cpu_seconds_charged'])
        and 0<=terminal['cpu_seconds_charged']<=old.CAPS['cpu_seconds']
        and type(terminal['read_bytes_charged']) is int
        and 0<=terminal['read_bytes_charged']<=old.CAPS['read_bytes'],
        'M3_R1_PREDECESSOR_SETTLED_CAPS')
    worker=documents['control/worker-registration.json']
    require(worker['source_zip_sha256']==M3_ZIP and worker['selected']==items,
        'M3_R1_SAME_ORIGINAL_EIGHT_PART_SELECTION')
    return dict(container_id=M3_ID,full_m3_debit=old.CAPS,retained_failure=terminal['failure'],
        measurement_complete=False,data_accepted=False,original_master_renewed=False)


def m3_unit_terminal():
    raw=subprocess.check_output(['sudo','-n','systemctl','show',old.UNIT,
        '--property=Id,MainPID,ActiveState,SubState'],timeout=20)
    require(len(raw)<=4096,'M3_R1_BOUNDED_UNIT')
    value=dict(line.split('=',1) for line in raw.decode().splitlines())
    require(value['Id']==old.UNIT and value['MainPID']=='0'
        and value['ActiveState'] in ('inactive','failed'),'M3_R1_WAIT_OLD_CONTROLLER_TERMINAL')
    return value


def pinned_metadata():
    items,retained=combined.metadata_inputs(context=sys.modules[__name__])
    require(sha(M3_ROOT/'source.zip')==M3_ZIP,'M3_R1_IMMUTABLE_OLD_ZIP')
    docs={}
    for name,pin in M3_PINS.items():
        path=M3_ROOT/name
        require(path.is_file() and not path.is_symlink() and path.resolve()==path
            and 0<path.stat().st_size<=512*1024,'M3_R1_BOUNDED_METADATA')
        raw=path.read_bytes()
        require(len(raw)<=512*1024 and hashlib.sha256(raw).hexdigest()==pin,
            'M3_R1_PINNED_OLD_RECEIPT:'+name)
        docs[name]=shared.shared.control_json(raw)
    actual=shared.shared.inspect_bounded(M3_ID)
    qualified=stopped_m3(docs,actual,items)
    shared.profile(actual,docs['control/worker-registration.json'],
        M3_PINS['control/worker-registration.json'],context=old)
    return items,dict(retained,m3_qualified=qualified,m3_unit=m3_unit_terminal(),m3_receipt_pins=M3_PINS)


def extra_quiescence():
    return dict(m2=combined.m2_unit_terminal(context=sys.modules[__name__]),m3=m3_unit_terminal())


def extra_bindings(reg):
    return old.extra_bindings(reg)+[(M3_ROOT/name,'/m3/'+name,True) for name in M3_PINS]


def verify_worker_inputs(reg):
    combined.verify_m2_inputs(reg,context=sys.modules[__name__])
    require(reg['retained']['m3_receipt_pins']==M3_PINS,'M3_R1_ALL_FIXED_PREDECESSOR_PINS')
    docs={}
    for name,pin in M3_PINS.items():
        path=Path('/m3')/name
        require(sha(path)==pin,'M3_R1_FIXED_M3_RECEIPT:'+name)
        docs[name]=shared.shared.control_json(path.read_bytes())
    return stopped_m3(docs,docs['actual-terminal.json'],reg['selected'])


def register():return combined.register(context=sys.modules[__name__])
def run(pin):return combined.run(pin,context=sys.modules[__name__])
def inside(pin):return combined.inside(pin,context=sys.modules[__name__])


if __name__=='__main__':
    require(sys.argv[1:]==['--register-approved-goal'],'M3_R1_EXACT_REGISTER_MODE')
    register()
