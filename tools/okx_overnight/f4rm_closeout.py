"""Settle ONLY retained RM preparation after its actual pre-market STOP.

Original finite settlement API/ledger/binding and all historical debits are
preserved. No worker, latest pin, GET, CAS, timer, refund or replacement DB.
"""
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4rm_authority as rm,f4rm_activation as activation
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily,f4r_stop
from tools.okx_overnight.a1_meter import allocation
from tools.okx_overnight.authority import exclusive_json

ROOT=activation.ROOT
a=activation.old.activation
MEASUREMENT='a5845e7b8849fe549c2650e9413da3112dd08ff34d06c4baad191519f4203f73'
RESULTS={'native-12-2g':'2de2baf59c356a2e1710382e53e514f203fe158bdbe9db211542cff22a24857e',
    'native-13-1g':'04ebc615be7e3e84f1973a6342346de2f0162f3c6d062f2ff440e327a97bd254'}


def validate(value):
    finite.require(type(value) is dict and value.get('schema')==
        'HMD_F4RM_BOUNDED_PLAN_AND_UNCHANGED_PUBLICATION_COST_V1'
        and value.get('status')=='STOP_MODE_PUBLICATION_COST_NOT_QUALIFIED'
        and value.get('manifest_sha256')==rm.MANIFEST and value.get('failure') is None
        and value.get('these_are_upper_bounds_not_observed_durations') is True
        and value.get('conservative_2x_common_publication_wall_millis')==1680000
        and value.get('rest_venue_original_wall_millis')==900000
        and all(value.get(key) is False for key in ('new_market_reservation','manifest_changed',
            'environments_changed','timer_installed','updater_commissioned','full_mode_price_qualified'))
        and type(value.get('provider_requests')) is int and value['provider_requests']==0
        and set(value.get('phases',{}))=={'venue','eth-rest'},
        'F4RM_EXACT_ACTUAL_PREMARKET_COST_STOP_NOT_GREEN_OR_MISSING_PROOF')
    finite.digest(value.get('source_zip_sha256'))
    return value


def call(args):return subprocess.check_output(args,timeout=20)
def read(path):return activation.old.read(path)
def sha(raw):return activation.old.sha(raw)


def close():
    resource.setrlimit(resource.RLIMIT_CPU,(20,25))
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get('PRIMUS_HMD_F4RM_APPROVED')=='approved'
        and time.time()<rm.DEADLINE-60,'F4RM_EXACT_PREP_CLOSEOUT_CONTEXT_AND_CLOCK')
    head=call(['git','rev-parse','HEAD']).decode().strip()
    name='tools/okx_overnight/f4rm_closeout.py'
    finite.require(call(['git','show',head+':'+name])==read(a.REPO/name),
        'F4RM_CLOSEOUT_SOURCE_COMMITTED')
    raw=read(ROOT/'bounded-mode-measurement/result.json')
    finite.require(sha(raw)==MEASUREMENT,'F4RM_PIN_ACTUAL_ONE_MEASUREMENT')
    measured=validate(json.loads(raw))
    finite.require(not (ROOT/'completion.json').exists()
        and not (ROOT/'market-admission.json').exists()
        and not (a.RUN/'f4-stage-2').exists(),
        'F4RM_STOP_BEFORE_MARKET_OR_ANY_SECOND_CLOSEOUT')
    current=read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    finite.require(sha(current)==rm.MANIFEST,'F4RM_KEEP_EXACT_CANONICAL_PIN')
    containers=call(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=primus-hmd-okx-f4r-stage2-','--format','{{json .}}'])
    finite.require(not containers.strip(),'F4RM_NO_NEW_MARKET_CONTAINER')
    profiles={}
    for folder,pin in RESULTS.items():
        body=read(ROOT/folder/'result.json');finite.require(sha(body)==pin,'F4RM_EXACT_NATIVE_RESULT')
        value=json.loads(body);native=json.loads(call(['sudo','-n','docker','inspect',value['container_id']]))[0]
        finite.require(value['status']=='PASS' and value['failure'] is None
            and native['Id']==value['container_id'] and native['State']['Status']=='exited'
            and native['State']['Pid']==native['State']['ExitCode']==0
            and not native['State']['OOMKilled'] and native['RestartCount']==0
            and value['report']['tests_run']==744 and value['report']['skips']==0
            and value['source_zip_sha256']==measured['source_zip_sha256'],
            'F4RM_ACTUAL_CLEAN_744_TEST_NATIVE_TERMINALS')
        profiles[folder]=dict(container_id=native['Id'],result_sha256=pin,
            tests=value['report']['tests_run'],cpu_seconds=value['report']['cpu_seconds'],
            read_decode_bytes=value['report']['read_decode_bytes'],peak_rss_kib=value['report']['peak_rss_kib'])
    shared=daily.read_status(a.RUN/'f4-shared/ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=int(time.time()*1000))
    finite.require(shared['stop_reason'] is None and shared['historical_stop_acknowledged']
        and shared['pending_reservations']==0,'F4RM_NO_NEW_UNKNOWN_SHARED_WORK')
    with sqlite3.connect((a.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        rm.pending(db,now_ms=int(time.time()*1000))
        before=finite.status(db,binding=rm.BINDING,now_ms=int(time.time()*1000))
        finite.require(before['pending']==1 and before['new_worker_starts']['F4']==1
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(rm.WORKER_TOKEN,)).fetchone(),
            'F4RM_ONLY_PENDING_PREP_NO_NEW_MARKET_GENERATION')
        exclusive_json(ROOT/'prep-closeout-intent.json',dict(prep_token=rm.TOKEN,
            conservative_full_debit=rm.PREP,actual_measurement_sha256=MEASUREMENT,
            source_commit=head,actual_native_profiles=profiles,provider_requests=0))
        finite.settle(db,binding=rm.BINDING,token=rm.TOKEN,actual=rm.PREP,outcome='BLOCKED',
            fault='BOUNDED_MODE_PUBLICATION_NOT_QUALIFIED',now_ms=int(time.time()*1000),
            temp_peak_bytes=512*activation.old.MIB)
        after=finite.status(db,binding=rm.BINDING,now_ms=int(time.time()*1000))
    filesystems={}
    for label,path in (('root',Path('/')),('volume',a.PHYSICAL)):
        st=os.statvfs(path);filesystems[label]=dict(available_bytes=st.f_bavail*st.f_frsize,free_inodes=st.f_favail)
    value=dict(status='F4RM_SOURCE_QUALIFIED_NOT_COMMISSIONED_RETAINED_COST_STOP',
        observed_ms=int(time.time()*1000),source_commit=head,source_zip_sha256=measured['source_zip_sha256'],
        manifest_sha256=sha(current),manifest_changed=False,provider_requests=0,
        original_prep_token=rm.TOKEN,prep_state='BLOCKED',conservative_debit_not_actual_measurement=rm.PREP,
        actual_native_profiles=profiles,measurement_sha256=MEASUREMENT,
        finite_after=after,shared_after=shared,filesystems=filesystems,physical_packet_allocation=allocation(ROOT),
        market_generation_created=False,new_market_reservation=False,updater_commissioned=False,
        data_payload_changed=False,environments_changed=False,raw_deleted=0,
        unresolved=['QUALIFIED_BOUNDED_PUBLICATION_AND_READER_COST',
            'COMPLETE_DAY_DAILY_RANKING_FINALIZER','INDEPENDENT_ARCHIVE_IDLE_COST'],
        original_fixed_deadline_epoch=rm.DEADLINE,old_costs_reset=False)
    exclusive_json(ROOT/'completion.json',value)
    print(json.dumps(dict(status=value['status'],pending=after['pending'],provider_requests=0,
        filesystems=filesystems,physical_packet_allocation=value['physical_packet_allocation']),sort_keys=True))


if __name__=='__main__':close()
