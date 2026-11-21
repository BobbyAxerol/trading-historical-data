"""One explicitly approved FAILED settlement, never a worker retry or refund."""
import json
import os
import resource
import signal
import subprocess
import time
from pathlib import Path
from tools.okx_overnight import f4fit_authority as a,f4fit_control as ctl,f_finish_budget as finite
from tools.okx_overnight import f4r_stop,n04_budget as daily
from tools.okx_overnight.authority import exclusive_json

SOURCE='c666dff9ab1e6f3a2878528569699f6f27a7acd07624ab364ca50d64dec8ab60'
CID='9468c31cb26ff4a239231cc989c97944ab2dbf1317410cc6da4f1cd42fe4c0bd'
FAULT='OLD_FREEZE_CPU_STOP_BEFORE_PROVIDER_RETAINED'
UNIT='primus-hmd-okx-f4-fit-final-waiter-20261121.service'
HOST_UNIT='primus-hmd-okx-f4-fit-final-canary-1-20261119.service'


def terminal(value):
    s=value['State']
    assert value['Id']==CID and s['Status']=='exited' and s['ExitCode']==1 and s['Pid']==0
    assert not s['Running'] and not s['OOMKilled'] and value['RestartCount']==0
    assert value['HostConfig']['RestartPolicy']['Name']=='no'
    assert value['HostConfig']['NanoCpus']==1000000000
    assert value['HostConfig']['Memory']==value['HostConfig']['MemorySwap']==2*finite.GIB
    return dict(container_id=CID,status=s['Status'],exit_code=s['ExitCode'],pid=0,oom=False,restarts=0)


def links(reg,container,progress,registration_sha):
    # Registration precedes Docker creation and deliberately has no CID.
    # Bind the actual CID through the separate creation/progress receipts.
    assert reg['finite_token']==a.WORKER_TOKEN and reg['source_zip_sha256']==SOURCE
    assert reg['container_name']=='primus-hmd-okx-f4-fit-final-stage8-canary'
    assert reg['manifest_sha256']==a.MANIFEST
    assert container['container_id']==progress['container_id']==CID
    assert progress['registration_sha256']==registration_sha
    assert progress['source_zip_sha256']==SOURCE and progress['commissioned'] is False


def show(unit):
    raw=subprocess.check_output(['sudo','-n','systemctl','show',unit,'-pMainPID','-pActiveState',
        '-pResult','-pNRestarts','-pExecMainStatus'],timeout=15)
    facts=dict(line.split('=',1) for line in raw.decode().splitlines())
    assert facts==dict(MainPID='0',ActiveState='failed',Result='exit-code',NRestarts='0',ExecMainStatus='1')
    return facts


def close():
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=finite.GIB);resource.setrlimit(resource.RLIMIT_CPU,(29,30));signal.alarm(90)
    assert os.getuid()==os.geteuid()==1000
    assert os.environ.get('PRIMUS_HMD_F4_FIT_ACCOUNTING_APPROVED')=='approved'
    root=ctl.ROOT;stage=ctl.activation.RUN/'f4-stage-8';folder=stage/'canary'
    assert not (root/'failure-closeout-intent.json').exists()
    name='tools/okx_overnight/f4fit_failure.py';source=ctl.read(ctl.activation.REPO/name)
    assert subprocess.check_output(['git','show','HEAD:'+name],timeout=15)==source
    card=ctl.read(root/'approved-card.md');assert ctl.sha(card)==a.PROPOSAL
    assert ctl.sha(ctl.read(stage/'source.zip',4*1024**2))==SOURCE
    manifest=ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    assert ctl.sha(manifest)==a.MANIFEST
    assert not (stage/'scheduled').exists() and not (root/'installation-observed.json').exists()
    assert not Path('/etc/primus-hmd-volume/okx-f4-v1').exists()
    assert not list((folder/'wire').iterdir())
    units={unit:show(unit) for unit in (UNIT,HOST_UNIT)}
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',CID],timeout=15))[0]
    proof=terminal(actual)
    error=subprocess.check_output(['sudo','-n','docker','logs','--tail','240',CID],stderr=subprocess.STDOUT,timeout=15)
    assert len(error)<=65536 and b'F4_SOURCE_PHASE_WORKER_OLD_CPU_READ_STOP_RETAINED' in error
    assert ctl.doc(root/'waiter/terminal.json')['status']=='STOP_RETAINED_NO_RETRY'
    failed=ctl.doc(folder/'failure-final-cost.json');reg=ctl.doc(folder/'registration.json')
    assert failed['holds_retained'] is True and failed['finite_token']==a.WORKER_TOKEN
    registration_sha=ctl.sha(ctl.read(folder/'registration.json'))
    links(reg,ctl.doc(folder/'container.json'),ctl.doc(folder/'worker-progress.json'),registration_sha)
    assert actual['Name']=='/'+reg['container_name']
    now=ctl.now()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now) as shared:
        a.authority(db)
        row=db.execute('SELECT stage,kind,state,source_sha,reserved,gets,response FROM reservations WHERE token=?',
            (a.WORKER_TOKEN,)).fetchone()
        assert row[:4]==('F4','WORKER','PENDING',SOURCE) and row[5:]==(0,0)
        assert db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall()==[(a.WORKER_TOKEN,)]
        assert db.execute('SELECT state,gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()==('PASS',20,99422)
        work=shared.db.execute('SELECT * FROM reservations WHERE id=?',(reg['daily_work_token'],)).fetchone()
        assert work is not None and work['state']=='PENDING' and work['kind']=='work'
        assert work['day']==now//daily.DAY and shared.report(now_ms=now)['pending_reservations']==1
        assert not shared.db.execute('SELECT 1 FROM f4_finite_links WHERE finite_token=?',(a.WORKER_TOKEN,)).fetchone()
        limits=json.loads(work['reserved']);full=json.loads(row[4])
        actual_finite=dict(full,requests=0,response_bytes=0)
        actual_shared=dict(limits,wall_millis=now-work['started_ms'])
        assert actual_shared['wall_millis']>=failed['host_measured']['actual_host']['wall_millis']
        finite_before=finite.status(db,binding=a.BINDING,now_ms=now)
        before=shared.report(now_ms=now)
        intent=dict(schema='HMD_F4FIT_APPROVED_TERMINAL_CLOSEOUT_V1',proposal_sha256=a.PROPOSAL,
            owner_approval=a.OWNER,terminal=proof,units=units,fault=FAULT,source_zip_sha256=SOURCE,
            logs_sha256=ctl.sha(error),registration_sha256=registration_sha,
            failure_sha256=ctl.sha(ctl.read(folder/'failure-final-cost.json')),
            original_finite_token=a.WORKER_TOKEN,original_shared_token=work['id'],
            finite_actual=actual_finite,shared_actual=actual_shared,network_requests=0,
            finite_before=finite_before,shared_before=before,
            old_costs_reset=False,market_retry=False,verified_ms=now)
        exclusive_json(root/'failure-closeout-intent.json',intent)
        # Preserve every earlier debt and the complete non-network reservation.
        # Only actually unspent network holds are released; no GET was attempted.
        shared.settle(work['id'],actual=actual_shared,growth_bytes=before['growth_highwater_bytes'],now_ms=now)
        finite.settle(db,binding=a.BINDING,token=a.WORKER_TOKEN,actual=actual_finite,
            outcome='FAILED',fault=FAULT,now_ms=now,temp_peak_bytes=4*finite.GIB)
        after=finite.status(db,binding=a.BINDING,now_ms=now)
        state=shared.report(now_ms=now)
        assert after['pending']==state['pending_reservations']==0
        assert state['stop_reason'] is None
        for key in ('cpu_millis','read_bytes','output_bytes'):
            assert after['charged'][key]==finite_before['charged'][key]
        result=dict(status='FAILED_FULL_NONNETWORK_DEBITS_RETAINED_NO_RETRY',fault=FAULT,
            proof_sha256=ctl.sha(ctl.read(root/'failure-closeout-intent.json')),finite=after,shared=state,
            source_zip_sha256=SOURCE,manifest_sha256=ctl.sha(manifest),market_GET=0,
            renewal_GET=20,publication=False,updater_installed=False)
        exclusive_json(root/'failure-closeout.json',result)
    print(json.dumps(dict(status=result['status'],pending=0,market_GET=0,manifest_unchanged=True)))


if __name__=='__main__':close()
