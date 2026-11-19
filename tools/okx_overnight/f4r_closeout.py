"""Close only the original F4-R PREP after a retained pre-market FIT refusal.

Metadata/accounting finalization, not qualified market source. No container
create, provider, timer, source ZIP edit, manifest write or lost reservation.
"""
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4r_activation as run, f4r_authority as r
from tools.okx_overnight import f_finish_budget as finite, n04_budget as daily, f4r_stop
from tools.okx_overnight.a1_meter import allocation
from tools.okx_overnight.authority import exclusive_json


def validate_stop(whole, modes):
    finite.require(whole.get('status')=='ARITHMETIC_FIT_NOT_ADMISSION'
        and whole.get('exceeded_fields')==[]
        and modes.get('status')=='STOP_REMAINING_OR_MODE_NOT_FIT'
        and modes.get('two_finite_cycles')==whole['priced_subset_with_margin']
        and modes.get('inclusive_caps')==r.CAPS
        and modes.get('updater_commissioned') is False
        and modes.get('new_market_reservation_allowed') is False
        and modes.get('exceeded_fields') and all(v.startswith('mode.') for v in modes['exceeded_fields']),
        'F4R_ONLY_RETAINED_PREMARKET_MODE_FIT_STOP')


def close():
    resource.setrlimit(resource.RLIMIT_CPU,(20,25))
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==run.activation.REPO
        and os.environ.get('PRIMUS_HMD_F4R_APPROVED')=='approved'
        and time.time()<r.DEADLINE-60,'F4R_EXACT_APPROVED_PREP_CLOSEOUT_CLOCK')
    head=subprocess.check_output(['git','rev-parse','HEAD']).decode().strip()
    name='tools/okx_overnight/f4r_closeout.py'
    finite.require(subprocess.check_output(['git','show',head+':'+name])==run.read(run.activation.REPO/name),
        'F4R_CLOSEOUT_SOURCE_COMMITTED')
    root=run.ROOT;whole=json.loads(run.read(root/'whole-fit-before-admission-pair700.json'))
    modes=json.loads(run.read(root/'complete-pipeline-and-mode-fit.json'));validate_stop(whole,modes)
    finite.require(not (root/'completion.json').exists() and not (root/'market-admission.json').exists()
        and not (root/'production-config.json').exists() and not (run.activation.RUN/'f4-stage-2').exists(),
        'F4R_REFUSAL_BEFORE_ANY_NEW_MARKET_STAGE_OR_RESERVATION')
    current=run.read(run.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    finite.require(run.sha(current)==r.MANIFEST,'F4R_EXACT_UNCHANGED_CANONICAL_READ_PIN')
    actual=subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=primus-hmd-okx-f4r-stage2-','--format','{{json .}}'],timeout=20)
    finite.require(not actual.strip(),'F4R_ACTUAL_NO_NEW_MARKET_CONTAINER')
    profiles={}
    for folder in ('native-10-2g','native-11-1g'):
        path=root/folder;result=json.loads(run.read(path/'result.json'))
        state=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',result['container_id']],timeout=20))[0]
        finite.require(result['status']=='PASS' and result['failure'] is None
            and state['State']['Status']=='exited' and state['State']['Pid']==state['State']['ExitCode']==0
            and state['RestartCount']==0 and not state['State']['OOMKilled'], 'F4R_GENUINE_CLEAN_NATIVE_TERMINALS')
        profiles[folder]=dict(container_id=state['Id'],result_sha256=run.sha(run.read(path/'result.json')),
            tests=result['report']['tests_run'],cpu_seconds=result['report']['cpu_seconds'],
            read_decode_bytes=result['report']['read_decode_bytes'],peak_rss_kib=result['report']['peak_rss_kib'])
    shared=daily.read_status(run.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=run.now_ms())
    finite.require(shared['stop_reason'] is None and shared['historical_stop_acknowledged']
        and shared['pending_reservations']==0,'F4R_NO_NEW_UNSETTLED_SHARED_WORK')
    with sqlite3.connect((run.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        r.authority(db)
        state=finite.status(db,binding=r.BINDING,now_ms=run.now_ms())
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(r.TOKEN,)).fetchone()
        finite.require(row is not None and tuple(row[:3])==('F4','PREP','PENDING')
            and json.loads(row[3])==r.PREP and state['pending']==1
            and state['new_worker_starts']['F4']==1
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(r.WORKER_TOKEN,)).fetchone(),
            'F4R_SAME_PREP_ONLY_NO_SUCCESSOR_MARKET_GENERATION')
        exclusive_json(root/'prep-closeout-intent.json',dict(prep_token=r.TOKEN,full_debit=r.PREP,
            mode_report_sha256=run.sha(run.read(root/'complete-pipeline-and-mode-fit.json')),
            source_commit=head,actual_native_profiles=profiles,provider_requests=0))
        finite.settle(db,binding=r.BINDING,token=r.TOKEN,actual=r.PREP,outcome='BLOCKED',
            fault='ONGOING_MODE_COST_NOT_QUALIFIED',now_ms=run.now_ms(),temp_peak_bytes=512*run.MIB)
        after=finite.status(db,binding=r.BINDING,now_ms=run.now_ms())
    facts={}
    for label,path in (('root',Path('/')),('volume',run.activation.PHYSICAL)):
        st=os.statvfs(path);facts[label]=dict(available_bytes=st.f_bavail*st.f_frsize,free_inodes=st.f_favail)
    result=dict(status='NOT_COMMISSIONED_RETAINED_MODE_FIT_STOP',observed_ms=run.now_ms(),
        source_commit=head,manifest_sha256=run.sha(current),manifest_changed=False,
        original_prep_token=r.TOKEN,prep_state='BLOCKED',conservative_debit_not_actual_measurement=r.PREP,
        actual_native_profiles=profiles,new_offline_starts=3,unused_start9_not_transferable=True,
        market_generation_created=False,provider_requests=0,raw_deleted=0,data_payload_changed=False,
        new_market_reservation=False,updater_commissioned=False,finite_after=after,shared_after=shared,
        physical_packet_allocation=allocation(root),filesystems=facts,
        unresolved='NEED_QUALIFIED_PER_MODE_COST_AND_BOUNDED_INCREMENTAL_PIPELINE_NOT_WALL_CLAMP')
    exclusive_json(root/'completion.json',result)
    print(json.dumps(dict(status=result['status'],pending=after['pending'],manifest_changed=False,
        provider_requests=0,filesystems=facts,physical_packet_allocation=result['physical_packet_allocation'])))


if __name__=='__main__':close()
