"""Close ONLY this failed M4 pre-create run FULL; no retry/start authority.

Normal terminal bookkeeping inside M4: preserve every original byte and
reservation; use standard settlement before the still-valid own day lease.
No acknowledgement, cap change, financial refund or successor is permitted.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4complete_m4_authority as a,f4r_context as c,f4r_stop
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight.authority import exclusive_json

ROOT=c.CONTROL/'f4complete-m4-20261119-v1'
STAGE=c.CONTROL/'f4-stage-3'
PIN='bab1ebee567a8e07a1562e1a7e82fb0998e82857193d8ffbafaedcb1d2da4c05'
REG='8cd4de5bef3900df0b0c09c1b3d808b8a3979fa9e1ea59c4ac2d9a8adb90342b'
FAULT='F4_EXACT_BOUNDED_FROZEN_COMMAND'


def read(path,maximum=4*1024**2):
    from tools.okx_overnight.f_finish_activation import read as bounded
    return bounded(path,maximum)


def sha(raw):return hashlib.sha256(raw).hexdigest()


def proof():
    folder=STAGE/'canary';raw=read(folder/'registration.json',65536);reg=json.loads(raw)
    failure=json.loads(read(folder/'failure-final-cost.json',65536))
    assert sha(raw)==REG and sha(read(STAGE/'source.zip'))==PIN
    assert reg['finite_token']==a.WORKER_TOKEN and reg['source_zip_sha256']==PIN
    assert reg['container_name']=='primus-hmd-okx-f4m4-stage3-canary'
    assert failure['reason']==FAULT and failure['holds_retained'] is True
    assert failure['host_measured']['measurement_complete'] is True
    assert not list((folder/'wire').iterdir())
    assert not any((folder/name).exists() for name in ('launch-intent.json','container.json',
        'terminal.json','kernel.json','result.json','worker-progress.json'))
    unit='primus-hmd-okx-f4complete-m4-stage3-canary-20261119.service'
    raw_unit=subprocess.check_output(['sudo','-n','systemctl','show',unit,
        '-pMainPID','-pActiveState','-pNRestarts','-pExecMainStatus','-pResult'],timeout=10)
    facts=dict(v.split('=',1) for v in raw_unit.decode().splitlines())
    assert facts==dict(MainPID='0',ActiveState='failed',NRestarts='0',ExecMainStatus='1',Result='exit-code')
    containers=subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=^/'+reg['container_name']+'$','--format','{{json .}}'],timeout=10)
    assert not containers.strip()
    manifest=read(Path('/mnt/primus_market_data_01/primus/historical-market-data/storage')/
        '_primus_metadata/release_manifest.json')
    assert sha(manifest)==a.MANIFEST
    return reg,dict(status='M4_ACTUAL_PRECREATE_NAME_STOP_NO_RETRY',source_zip_sha256=PIN,
        registration_sha256=REG,failure_sha256=sha(read(folder/'failure-final-cost.json')),
        actual_unit=facts,container_query_sha256=sha(containers),provider_requests=0,
        response_bytes=0,manifest_sha256=sha(manifest),host_measurement=failure['host_measured'])


def run():
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(15,20))
    assert os.getuid()==os.geteuid()==1000 and time.time()<a.PREP_END
    assert c.context()['name']==c.COMPLETE_M4_CORRECTED_NAME
    repo=Path('/srv/primus/src/historical-market-data')
    name='tools/okx_overnight/f4_m4_terminal.py'
    assert read(repo/name)==subprocess.check_output(['git','show','HEAD:'+name],cwd=repo)
    reg,proved=proof();stamp=int(time.time()*1000)
    target=ROOT/'terminal-stop';assert not target.exists()
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        a.authority(db)
        status=finite.status(db,binding=a.BINDING,now_ms=stamp)
        assert status['pending']==1 and status['stop_reason'] is None
        row=f4r_stop.row_body(db,a.WORKER_TOKEN,shared=False)
        assert row['state']=='PENDING' and row['gets']==row['response']==0 and row['source_sha']==PIN
        with daily.DailyLedger(c.CONTROL/'f4-shared/ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=stamp) as shared:
            work=f4r_stop.row_body(shared.db,reg['daily_work_token'],shared=True)
            state=shared.report(now_ms=stamp)
            assert state['pending_reservations']==1 and state['stop_reason'] is None
            assert work['state']=='PENDING' and work['item']==PIN
            assert stamp<work['deadline_ms'] and stamp//daily.DAY==work['day']
            target.mkdir(mode=0o700)
            exclusive_json(target/'proof.json',proved)
            exclusive_json(target/'intent.json',dict(finite_row=row,shared_row=work,
                outcome='BLOCKED',fault='PRECREATE_CONTAINER_NAME_VALIDATION',full_debit=True,
                no_refund=True,market_retry_authorized=False))
            finite.settle(db,binding=a.BINDING,token=a.WORKER_TOKEN,
                actual=dict(json.loads(row['reserved']),requests=0,response_bytes=0),outcome='BLOCKED',
                fault='PRECREATE_CONTAINER_NAME_VALIDATION',now_ms=int(time.time()*1000))
            shared.settle(reg['daily_work_token'],actual=json.loads(work['reserved']),
                growth_bytes=proved['host_measurement']['actual_host']['output_bytes'],now_ms=int(time.time()*1000))
            exclusive_json(target/'shared-closed.json',f4r_stop.row_body(shared.db,reg['daily_work_token'],shared=True))
            exclusive_json(target/'shared-status.json',shared.report(now_ms=int(time.time()*1000)))
        exclusive_json(target/'finite-closed.json',f4r_stop.row_body(db,a.WORKER_TOKEN,shared=False))
        exclusive_json(target/'finite-status.json',finite.status(db,binding=a.BINDING,now_ms=int(time.time()*1000)))
    exclusive_json(target/'terminal.json',dict(status='M4_BLOCKED_FULL_CHARGES_RETAINED_NO_PENDING',
        source_zip_sha256=PIN,provider_requests=0,automatic_retry=False,
        new_worker_or_native_start_authorized=False))
    print(json.dumps(dict(status='M4_BLOCKED_FULL_CHARGES_RETAINED_NO_PENDING',provider_requests=0)))


if __name__=='__main__':run()
