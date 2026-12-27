"""Finite metadata-only admission; no engine, worker, controller or publisher.

This intentionally stops at a necessary screen. A passing screen would still
need the complete remaining-fit/prefix/native qualification before any start.
"""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import a1_combined_r1_packet as previous
from tools.okx_overnight.a1_final_gate import screen
from tools.okx_overnight.a1_meter import allocation,process_measurement
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json,host_admission
from tools.okx_overnight.n02_bundle import closure,pack

REPO,RUNTIME=previous.REPO,previous.RUNTIME
MIB,GIB=previous.MIB,previous.GIB
PACKET='A1-FINAL-RELEASE-20261115'
ENTRY_MODULE='tools.okx_overnight.a1_final_preflight'
APPROVAL_ENV='PRIMUS_HMD_A1_FINAL_RELEASE_20261115_APPROVED'
RUN=RUNTIME/'state/okx_historical/phase_h06_acceptance/20261115-A1-FINAL-v1'
SOURCE_PACKET=REPO/'configs/okx_a1_final_release_20261115.json'
TESTS=['tests.test_okx_a1_final_gate','tests.test_okx_a1_wall_fit','tests.test_okx_a1_combined_r1_packet']
PREP_STARTED=int(dt.datetime(2026,11,15,7,12,49,tzinfo=dt.timezone.utc).timestamp())
MASTER_DEADLINE=previous.DEADLINE
DEADLINE=min(PREP_STARTED+8*3600,MASTER_DEADLINE)
CAPS=dict(cpu_seconds=30000,read_bytes=160*GIB,temp_bytes=64*GIB,output_bytes=22*GIB)
PREP_DEBIT=dict(cpu_seconds=600,read_bytes=128*MIB,temp_bytes=0,output_bytes=8*MIB)
PRIOR=dict(previous.PRIOR,cpu_seconds=previous.PRIOR['cpu_seconds']+previous.CAPS['cpu_seconds'],
    new_read_bytes=previous.PRIOR['new_read_bytes']+previous.CAPS['read_bytes'],
    temp_bytes=previous.PRIOR['temp_bytes']+previous.CAPS['temp_bytes'],
    output_bytes=previous.PRIOR['output_bytes']+previous.CAPS['output_bytes'])
INVENTORY=RUNTIME/'state/okx_historical/phase_h06_acceptance/20261114-A1-full-v1/bulk/a1/input-inventory.json'
INVENTORY_PIN='0f10e7aa305e2d098ab99cac12427653c216e918106189fe64c238f2c8aba416'
RECEIPTS={
    'control/registration.json':'60b7ea60174ea8047f23367595b067f0c2838f553bc7834cf5739b0f2ca2ad68',
    'out/tests.json':'ed8bafed19dba8829140c53e3f90ee2f90bdd38a6e47d11fd1c0458780b146c7',
    'out/measurements.json':'f053a2de7f67712bf71b8306c44c779a2046364f56567e742db32c31e792338a',
    'out/terminal.json':'a909751839525c8c19a16219c7392de16bf4e8ae8bbce07ef2188e82a4f08a66',
    'actual-terminal.json':'e822070c8f5c41d50a2c8825eeda63fa91914c076f80aeabe0cc0f6c94b9aeba',
    'completion.json':'9b555eb25cb1485c9b4d21275a05161c6898576b5ffe8efd6648a659e41f5cd1',
}


def policy():
    return dict(packet=PACKET,prep_started_epoch=PREP_STARTED,hard_deadline_epoch=DEADLINE,
        original_master_deadline_epoch=MASTER_DEADLINE,caps=CAPS,prior_costs=PRIOR,
        prep_conservative_debit=PREP_DEBIT,max_starts=3,full_worker_retries=0,
        resource_profile=[2,4*GIB],network_gets=0,inventory_sha256=INVENTORY_PIN,
        m3_r1_receipt_pins=RECEIPTS,manifest_sha256=previous.MANIFEST,
        original_db_or_payload_access_for_this_preflight=False,
        conditional_publish_dataset='okx_nonbook_history_v1',
        publication_requires_full_a1_benchmark_reader_two_user_pass=True,
        preflight_only=True,prior_budgets_reset=False)


def source():
    return pack(closure(REPO,[ENTRY_MODULE.replace('.','/')+'.py',
        *[name.replace('.','/')+'.py' for name in TESTS]]))


def main():
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO
        and os.environ.get(APPROVAL_ENV)=='approved','FINAL_EXPLICIT_APPROVAL_BEFORE_IO')
    require(len(os.sched_getaffinity(0))==1
        and resource.getrlimit(resource.RLIMIT_AS)==(512*MIB,512*MIB)
        and resource.getrlimit(resource.RLIMIT_CPU)==(115,120),'FINAL_PREIMPORT_TINY_LIMITS')
    require(PREP_STARTED<=time.time()<DEADLINE-60,'FINAL_ORIGINAL_CLOCK')
    require(PRIOR['cpu_seconds']+CAPS['cpu_seconds']<=110000
        and PRIOR['new_read_bytes']+CAPS['read_bytes']<=256*GIB
        and PRIOR['temp_bytes']+CAPS['temp_bytes']<=128*GIB
        and PRIOR['output_bytes']+CAPS['output_bytes']<=24*GIB,'FINAL_NO_LINEAGE_CAP_RESET')
    require(not RUN.exists(),'FINAL_ONE_IMMUTABLE_PREFLIGHT_NO_RETRY')
    raw,pins=source();config=json.loads(SOURCE_PACKET.read_bytes())
    require(config==dict(policy(),source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins),
        'FINAL_EXACT_SEPARATE_SOURCE_CONFIG')
    for name,pin in pins.items():
        require(hashlib.sha256(subprocess.check_output(['git','show','HEAD:'+name])).hexdigest()==pin,
            'FINAL_COMMITTED_SOURCE:'+name)
    require(subprocess.check_output(['git','show','HEAD:configs/'+SOURCE_PACKET.name])
        ==SOURCE_PACKET.read_bytes(),'FINAL_COMMITTED_CONFIG')
    logical=0
    def read(path,pin):
        nonlocal logical
        path=Path(path)
        require(path.resolve()==path and path.is_file() and not path.is_symlink()
            and 0<path.stat().st_size<=4*MIB,'FINAL_BOUNDED_PHYSICAL_METADATA')
        signature=lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
        before=signature(path.stat());body=path.read_bytes();logical+=len(body)
        require(before==signature(path.stat()) and len(body)<=4*MIB and hashlib.sha256(body).hexdigest()==pin,
            'FINAL_AUTHENTIC_IMMUTABLE_METADATA:'+path.name)
        return json.loads(body)
    bound=read(INVENTORY,INVENTORY_PIN)
    require(bound['status']=='AUTHENTIC_FINAL248_METADATA_ONLY_NOT_ACCEPTANCE'
        and bound['parquet_rows']==144853961 and bound['parquet_parts']==54187,
        'FINAL_AUTHENTIC_ORIGINAL_CAPTURE_INVENTORY')
    docs={name:read(previous.RUN/name,pin) for name,pin in RECEIPTS.items()}
    original=read(previous.NORM_ROOT/'registration.json',previous.NORM_PIN)
    items=previous.selected(original['selected'])
    require(docs['control/registration.json']['selected']==items,'FINAL_SAME_EIGHT_ORIGINAL_PARTS')
    done=docs['completion.json'];terminal=docs['out/terminal.json'];tests=docs['out/tests.json']
    previous.validate_measurements(terminal)
    require(done['status']==previous.CONTROL_SUCCESS and terminal['status']==previous.WORKER_SUCCESS
        and done['failure'] is terminal['failure'] is None and done['worker']==terminal
        and done['successor_full_conservative_debit']==previous.CAPS
        and done['prior_costs']==previous.PRIOR
        and done['prior_budgets_reset'] is terminal['prior_budgets_reset'] is False
        and terminal['measurements']==docs['out/measurements.json'],
        'FINAL_GENUINE_M3_R1_SUCCESS_AND_FULL_DEBITS')
    require(tests['passed'] is True and tests['tests_run']==126
        and tests['errors']==tests['failures']==tests['skipped']==0
        and tests['codec_versions']=={'pyarrow':'20.0.0','duckdb':'1.5.5'},'FINAL_ACTUAL_NATIVE_126')
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',done['container_id']],timeout=20))[0]
    state=actual['State']
    require(actual['Id']==docs['actual-terminal.json']['Id']==done['container_id']
        and state['Status']=='exited' and state['Pid']==state['ExitCode']==0
        and all(state[k] is False for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
        and not state.get('Error') and actual['RestartCount']==0,'FINAL_ACTUAL_PREDECESSOR_TERMINAL')
    manifest=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    require(sha(manifest)==previous.MANIFEST,'FINAL_CURRENT_MANIFEST_PIN')
    host=host_admission(bulk=RUN.parent,local=RUNTIME/'logs',headroom=False)
    result=screen(bound,docs['out/measurements.json'],items,now_epoch=time.time(),deadline_epoch=DEADLINE,
        cpu_cap=CAPS['cpu_seconds'],cpu_reserved=PREP_DEBIT['cpu_seconds'])
    require(result['status']=='FINAL_PREFLIGHT_STOP','FINAL_PARTIAL_SCREEN_IS_NOT_A_COMPLETE_FULL_FIT')
    used=process_measurement()
    require(used['process_tree_cpu_seconds']<100 and max(logical,used['process_io']['rchar'])<128*MIB,
        'FINAL_METADATA_PREPARATION_WITHIN_RESERVED_DEBIT')
    os.umask(0o027);RUN.mkdir()
    exclusive_bytes(RUN/'source.zip',raw)
    exclusive_json(RUN/'registration.json',dict(config,registered_epoch=time.time(),host=host))
    exclusive_json(RUN/'fit.json',result)
    exclusive_json(RUN/'completion.json',dict(status='FINAL_PREFLIGHT_STOP_NO_WORKER_NO_PUBLICATION',
        result=result,source_zip_sha256=config['source_zip_sha256'],source_commit=
            subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        metadata_bytes_logically_read=logical,observed_process=used,
        prep_conservative_debit=PREP_DEBIT,prior_costs=PRIOR,approved_packet_caps=CAPS,
        unspent_authority_is_not_observed_consumption=True,
        old_starts_or_budgets_reset=False,new_container_starts=0,max_approved_starts=3,
        original_db_opened=False,original_raw_parquet_opened=False,current_prefix_requalified=False,
        data_accepted=False,consumer_released=False,manifest_changed=False,network_requests=0,
        raw_deleted=0,finished_epoch=time.time()))
    print(json.dumps(dict(status='FINAL_PREFLIGHT_STOP_NO_WORKER_NO_PUBLICATION',
        result=result,allocation=allocation(RUN),observed_process=process_measurement())))


if __name__=='__main__':
    require(sys.argv[1:]==['--run-approved-preflight'],'FINAL_EXACT_PREFLIGHT_MODE')
    main()
