"""Retain the exact approved PREP after a necessary-reservation STOP.

No native start, measurement, GET, market, CAS, refund or deadline extension.
The full conservative PREP is FINANCIAL accounting, not measured CPU/disk.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4finish_activation as activation
from tools.okx_overnight import f4finish_authority as approved
from tools.okx_overnight import f4finish_preflight as preflight
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily,f4r_stop
from tools.okx_overnight.a1_meter import allocation
from tools.okx_overnight.authority import exclusive_json

ROOT=activation.ROOT
a=activation.old.activation
FAULT='FINISH_FIXED_RESERVATION_CAP_MISMATCH'


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path):return activation.old.read(path)
def call(args):return subprocess.check_output(args,timeout=20)


def validate(value):
    finite.require(value==preflight.screen()
        and value['status']=='STOP_KNOWN_RESERVATION_FLOOR_EXCEEDS_CARD'
        and set(value['exceeded_fields'])=={'cpu_millis','output_bytes'}
        and all(value[k] is False for k in ('measurement','actual_disk_growth',
            'may_start_native','may_start_market','updater_commissioned')),
        'F4FINISH_EXACT_KNOWN_CAP_CONTRADICTION_NOT_QUALIFICATION')
    return value


def close():
    resource.setrlimit(resource.RLIMIT_CPU,(20,25))
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get('PRIMUS_HMD_F4FINISH_APPROVED')=='approved'
        and time.time()<approved.DEADLINE-60,'F4FINISH_EXACT_CLOSEOUT_CONTEXT')
    head=call(['git','rev-parse','HEAD']).decode().strip()
    for name in ('f4finish_closeout','f4finish_preflight','f4finish_authority'):
        path='tools/okx_overnight/'+name+'.py'
        finite.require(call(['git','show',head+':'+path])==read(a.REPO/path),
            'F4FINISH_CLOSEOUT_COMMITTED_EXACT_SOURCE')
    report=validate(preflight.screen())
    finite.require(not (ROOT/'completion.json').exists() and not (a.RUN/'f4-stage-2').exists()
        and not (ROOT/'market-admission.json').exists()
        and not (ROOT/'whole-mode-measurement').exists(),
        'F4FINISH_STOP_BEFORE_NATIVE_MEASUREMENT_AND_MARKET')
    for attempt,memory in ((14,2),(15,1),(16,2),(17,1)):
        finite.require(not (ROOT/('native-%d-%dg'%(attempt,memory))).exists(),
            'F4FINISH_NO_NATIVE_START_RIGHT_SPENT')
    native_names=call(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=primus-hmd-f4-production18-native-','--format','{{.Names}}']).decode().splitlines()
    finite.require(not any('primus-hmd-f4-production18-native-%d-'%v in name
        for name in native_names for v in (14,15,16,17)),
        'F4FINISH_ACTUAL_MANAGER_NO_NEW_NATIVE')
    market=call(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=primus-hmd-okx-f4r-stage2-','--format','{{json .}}'])
    finite.require(not market.strip(),'F4FINISH_ACTUAL_MANAGER_NO_NEW_MARKET')
    current=read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    finite.require(sha(current)==approved.MANIFEST,'F4FINISH_CANONICAL_PIN_UNCHANGED')
    shared=daily.read_status(a.RUN/'f4-shared/ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=int(time.time()*1000))
    finite.require(shared['pending_reservations']==0 and shared['stop_reason'] is None,
        'F4FINISH_NO_UNKNOWN_SHARED_WORK')
    with sqlite3.connect((a.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        approved.pending(db,now_ms=int(time.time()*1000))
        before=finite.status(db,binding=approved.BINDING,now_ms=int(time.time()*1000))
        finite.require(before['pending']==1 and before['new_worker_starts']['F4']==1
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(approved.WORKER_TOKEN,)).fetchone(),
            'F4FINISH_ONLY_PENDING_PREP_NO_MARKET')
        exclusive_json(ROOT/'necessary-reservation-preflight.json',report)
        exclusive_json(ROOT/'prep-closeout-intent.json',dict(source_commit=head,
            preflight_sha256=sha(read(ROOT/'necessary-reservation-preflight.json')),
            conservative_full_debit=approved.PREP,debit_is_not_measured_cpu_or_disk=True,
            native_starts=0,provider_requests=0,finite_before=before))
        finite.settle(db,binding=approved.BINDING,token=approved.TOKEN,actual=approved.PREP,
            outcome='BLOCKED',fault=FAULT,now_ms=int(time.time()*1000),temp_peak_bytes=512*1024**2)
        after=finite.status(db,binding=approved.BINDING,now_ms=int(time.time()*1000))
    filesystems={}
    for label,path in (('root',Path('/')),('volume',a.PHYSICAL)):
        node=os.statvfs(path)
        filesystems[label]=dict(available_bytes=node.f_bavail*node.f_frsize,free_inodes=node.f_favail)
    value=dict(status='F4FINISH_PREMARKET_KNOWN_CAP_STOP_NOT_COMMISSIONED',source_commit=head,
        observed_ms=int(time.time()*1000),manifest_sha256=sha(current),manifest_changed=False,
        preflight=report,original_prep_token=approved.TOKEN,prep_state='BLOCKED',
        conservative_debit_not_actual_measurement=approved.PREP,old_costs_reset=False,
        finite_after=after,shared_after=shared,filesystems=filesystems,
        physical_packet_allocation=allocation(ROOT),native_starts=0,measurement_starts=0,
        provider_requests=0,market_generation_created=False,new_market_reservation=False,
        updater_commissioned=False,data_payload_changed=False,environments_changed=False,
        raw_deleted=0,original_fixed_deadline_epoch=approved.DEADLINE)
    exclusive_json(ROOT/'completion.json',value)
    print(json.dumps(dict(status=value['status'],pending=after['pending'],
        floor=report['known_reservation_floor'],caps=report['approved_new_caps'],
        filesystems=filesystems,physical_packet_allocation=value['physical_packet_allocation']),sort_keys=True))


if __name__=='__main__':close()
