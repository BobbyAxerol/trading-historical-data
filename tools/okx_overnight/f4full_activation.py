"""One exact stage6 closeout -> FULL authority/PREP. No market start.

Independent terminal/boot/source/row/empty-wire proof precedes every write.
A partial cross-DB closeout retains its intent and refuses re-execution.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time
from tools.okx_overnight import f4full_authority as a, f4full_manifest as metadata
from tools.okx_overnight import f4r_context as c, f4r_stop
from tools.okx_overnight import f_finish_budget as finite, n04_budget as daily
from tools.okx_overnight import f_finish_activation as activation
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

ROOT=c.CONTROL/'f4-full-universe-recovery-20261120-v1'
OLD=c.CONTROL/'f4-journal-recovery-20261119-v1'
STAGE=c.CONTROL/'f4-stage-6'
SHARED=c.CONTROL/'f4-shared'
MIB=1024**2


def now(): return int(time.time()*1000)
def sha(raw): return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*MIB): return activation.read(Path(path),cap)
def doc(path,cap=65536): return json.loads(read(path,cap))


def proof():
    units={}
    for unit in ('primus-hmd-okx-f4-journal-canary-1-20261119.service',
            'primus-hmd-okx-f4-journal-waiter-20261119.service'):
        raw=subprocess.check_output(['sudo','-n','systemctl','show',unit,
            '-pMainPID','-pActiveState','-pNRestarts','-pResult','-pExecMainStatus'],timeout=15)
        facts=dict(line.split('=',1) for line in raw.decode().splitlines())
        assert facts==dict(MainPID='0',ActiveState='failed',NRestarts='0',Result='exit-code',ExecMainStatus='1')
        units[unit]=facts
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',a.OLD_CONTAINER],timeout=15))[0]
    state,host=actual['State'],actual['HostConfig']
    assert actual['Id']==a.OLD_CONTAINER and state['Status']=='exited' and state['ExitCode']==1
    assert state['Pid']==0 and not state['Running'] and not state['OOMKilled'] and actual['RestartCount']==0
    assert state['FinishedAt']=='2026-11-19T16:30:07.971002027Z'
    from tools.okx_overnight.f4_production18_protocol import IMAGE
    assert actual['Image']==IMAGE and host['NanoCpus']==10**9
    assert host['Memory']==host['MemorySwap']==2*1024**3 and host['ReadonlyRootfs']
    assert host['PidsLimit']==128 and host['RestartPolicy']['Name']=='no'
    source=read(STAGE/'source.zip'); assert sha(source)==a.OLD_SOURCE
    registration=read(STAGE/'canary/registration.json',65536);reg=json.loads(registration)
    assert (reg['finite_token'],reg['daily_work_token'],reg['source_zip_sha256'])==(
        a.OLD_FINITE,a.OLD_SHARED,a.OLD_SOURCE)
    assert reg['boot_id']==a.OLD_BOOT_ID==Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    assert doc(OLD/'waiter/terminal.json')['status']=='STOP_RETAINED_NO_RETRY'
    assert (STAGE/'canary/wire').is_dir() and not list((STAGE/'canary/wire').iterdir())
    assert not any((STAGE/'canary'/name).exists() for name in ('result.json','candidate','host-publication.json'))
    failure=doc(STAGE/'canary/failure-final-cost.json')
    assert failure['finite_token']==a.OLD_FINITE and failure['holds_retained'] is True
    assert failure['worker_cost_basis']=='FULL_RESERVATION_RETAINED_UNLESS_AUTHENTICATED_ACTUAL_TERMINAL'
    error=subprocess.check_output(['sudo','-n','docker','logs','--tail','60',a.OLD_CONTAINER],
        stderr=subprocess.STDOUT,timeout=15)
    assert len(error)<=65536 and b'F4_SOURCE_PHASE_WORKER_OLD_CPU_READ_STOP_RETAINED' in error
    current=read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    predecessor=read(c.CONTROL/'f4r-20261119-v1/read-manifest.json')
    bridge=metadata.compare(predecessor,current,old_pin=a.OLD_MANIFEST,new_pin=a.MANIFEST,initial=True)
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        _,pin=a.parent.authority(db);assert pin==a.PARENT_SHA
        old=f4r_stop.row_body(db,a.OLD_FINITE,shared=False)
        assert old['state']=='PENDING' and old['actual'] is None and old['source_sha']==a.OLD_SOURCE
        assert json.loads(old['reserved'])==a.OLD_BUDGET and old['gets']==old['response']==0
        assert db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
    with sqlite3.connect((SHARED/'ledger.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        db.row_factory=sqlite3.Row
        work=f4r_stop.row_body(db,a.OLD_SHARED,shared=True)
        assert work['state']=='PENDING' and work['actual'] is None and work['item']==a.OLD_SOURCE
        assert work['started_ms']==a.OLD_STARTED and json.loads(work['reserved'])==a.OLD_WORK
        assert db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
        assert not db.execute('SELECT 1 FROM f4_finite_links WHERE finite_token=?',(a.OLD_FINITE,)).fetchone()
    proved=dict(schema='HMD_F4FULL_INDEPENDENT_STOP_PROOF_V1',proposal_sha256=a.PROPOSAL,
        container_id=a.OLD_CONTAINER,source_zip_sha256=a.OLD_SOURCE,stopped_ms=a.OLD_STOPPED,
        verified_ms=now(),worker_exited_1_no_oom_restart_0=True,host_and_waiter_terminal=True,
        units=units,actual_GET=0,response_bytes=0,wire_files=0,boot_id=reg['boot_id'],
        registration_sha256=sha(registration),finite_row=old,shared_row=work,
        finite_row_sha256=sha(finite.encoded(old)),shared_row_sha256=sha(finite.encoded(work)),
        manifest_sha256=sha(current),failure_sha256=sha(error),
        final_cost_sha256=sha(read(STAGE/'canary/failure-final-cost.json')))
    return proved,bridge,predecessor,current


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(29,30))
    assert os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO
    assert os.environ.get('PRIMUS_HMD_F4_FULL_UNIVERSE_APPROVED')=='approved'
    assert c.context()['name']==c.FULL_UNIVERSE_NAME and time.time()<a.PREP_END-180
    assert not ROOT.exists() and not (c.CONTROL/'f4-stage-7').exists()
    card=read(activation.REPO/a.DOC)
    assert sha(card)==a.PROPOSAL and card==subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC])
    for name in ('f4full_activation','f4full_authority','f4full_manifest','f4now_day',
            'f4r_context','f_finish_budget','n04_budget'):
        path='tools/okx_overnight/'+name+'.py'
        assert read(activation.REPO/path)==subprocess.check_output(['git','show','HEAD:'+path])
    proved,bridge,predecessor,current=proof();host=activation.host()
    source=sha(read(activation.REPO/'tools/okx_overnight/f4full_authority.py'))
    from tools.okx_overnight.a1_meter import allocation_many
    growth=allocation_many([c.CONTROL/n for n in (*c.allocation_stages(),'f4-shared','f4-ongoing')
        if (c.CONTROL/n).is_dir()])['output_bytes']
    assert growth<=daily.GROWTH_CAP
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        before=finite.status(db,binding=a.BINDING,now_ms=now())
        prior=doc(c.CONTROL/'f4-production-completion-20261118-v1/authority.json',4*MIB)
        from tools.okx_overnight.f4_production18 import WHOLE_CAPS
        whole={k:prior['whole_amended_before'][k]+before['charged'][k]
            -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
        assert all(whole[k]+a.NEW[k]<=v for k,v in WHOLE_CAPS.items())
        assert all(before['charged'][k]+a.NEW[k]<=v
            for k,v in dict(finite.CAPS,read_bytes=a.FINITE_READ_CAP).items())
        local=before['per_stage']['F4']
        assert all(local[k]+a.NEW[k]<=v for k,v in zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP))
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',card)
        # Retain the earlier transitive origin proof separately from the new
        # exact metadata bridge; no old receipt is rewritten/relabelled.
        exclusive_bytes(ROOT/'manifest-bridge.json',read(OLD/'manifest-bridge.json',65536))
        exclusive_bytes(ROOT/'previous-read-manifest.json',predecessor)
        exclusive_bytes(ROOT/'read-manifest.json',current)
        exclusive_json(ROOT/'initial-metadata-bridge.json',bridge)
        bridge_pin=sha(read(ROOT/'initial-metadata-bridge.json',65536))
        exclusive_json(ROOT/'predecessor-proof.json',proved)
        exclusive_json(ROOT/'handoff-intent.json',dict(owner_approval=a.OWNER,proposal_sha256=a.PROPOSAL,
            actual_profile=profile,host=host,finite_before=before,whole_before=whole,whole_caps=WHOLE_CAPS))
        from tools.okx_overnight.f4r_authority import immutable_record
        with daily.DailyLedger(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
            state=shared.report(now_ms=now())
            assert state['pending_reservations']==1 and state['stop_reason'] is None
            assert state['historical_stop_acknowledged'] is True
            with finite.transaction(shared.db):proof_pin=immutable_record(shared.db,a.CLOSE,proved)
            shared.settle(a.OLD_SHARED,actual=a.OLD_WORK,growth_bytes=growth,now_ms=now(),
                stopped_work_proof_sha256=proof_pin)
            finite.settle(db,binding=a.BINDING,token=a.OLD_FINITE,
                actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),
                outcome='FAILED',fault=a.FAULT,now_ms=now())
            a.closed_old(db)
            exclusive_json(ROOT/'predecessor-full-terminal.json',dict(
                status='FULL_UNIVERSE_PREDECESSOR_FULL_DEBT_RETAINED_ZERO_NETWORK',
                closed_row=f4r_stop.row_body(db,a.OLD_FINITE,shared=False),
                closed_shared_row=f4r_stop.row_body(shared.db,a.OLD_SHARED,shared=True),
                proof_sha256=proof_pin,actual_GET=0,response_bytes=0))
            result=a.install(db,proposal_raw=card,source_sha256=source,
                closeout_proof_sha256=proof_pin,manifest_bridge_sha256=bridge_pin,now_ms=now())
            exclusive_json(ROOT/'authority.json',result)
            from tools.okx_overnight import f4now_day
            f4now_day.install(shared.db,result)
            exclusive_json(ROOT/'shared-after-amendment.json',shared.report(now_ms=now()))
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=source,budget=a.PREP,now_ms=now(),temp_peak_bytes=4*1024**3)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=now()))
    print(json.dumps(dict(status='FULL_UNIVERSE_PREP_ACTIVATED_FULL_OLD_DEBT_RETAINED',
        new_provider_requests=0,root=str(ROOT))))


if __name__=='__main__': begin()
