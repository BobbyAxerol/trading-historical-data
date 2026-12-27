"""ONE approved stopped-predecessor closeout and stage6 PREP activation.

Read-only proof comes first; all old failed payload and financial reservations
remain as evidence. No native start, provider request or publication here.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time
from tools.okx_overnight import f4journal_authority as a,f4now_day as day,f4r_context as c,f4r_stop
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight import f_finish_activation as activation
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

ROOT=c.CONTROL/'f4-journal-recovery-20261119-v1'
OLD=c.CONTROL/'f4-finish-now-20261119-v1'
STAGE=c.CONTROL/'f4-stage-5'
SHARED=c.CONTROL/'f4-shared'
def now():return int(time.time()*1000)
def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*1024**2):return activation.read(Path(path),cap)
def doc(path,cap=65536):return json.loads(read(path,cap))

def proof():
    units={}
    for unit in ('primus-hmd-okx-f4-now-waiter-20261119.service',
            'primus-hmd-okx-f4-now-canary-1-20261119.service'):
        raw=subprocess.check_output(['sudo','-n','systemctl','show',unit,
            '-pMainPID','-pActiveState','-pNRestarts','-pResult','-pExecMainStatus'],timeout=15)
        facts=dict(line.split('=',1) for line in raw.decode().splitlines())
        assert facts==dict(MainPID='0',ActiveState='failed',NRestarts='0',Result='exit-code',ExecMainStatus='1')
        units[unit]=facts
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',a.OLD_CONTAINER],timeout=15))[0]
    state=actual['State'];host=actual['HostConfig']
    assert actual['Id']==a.OLD_CONTAINER and state['Status']=='exited' and state['ExitCode']==1
    assert state['Pid']==0 and not state['Running'] and not state['OOMKilled'] and actual['RestartCount']==0
    assert state['FinishedAt']=='2026-11-19T14:08:19.112913926Z'
    assert actual['Image']=='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
    assert host['NanoCpus']==10**9 and host['Memory']==host['MemorySwap']==2*1024**3
    assert host['ReadonlyRootfs'] and host['PidsLimit']==128 and host['RestartPolicy']['Name']=='no'
    assert sha(read(STAGE/'source.zip'))==a.OLD_SOURCE
    assert doc(OLD/'waiter/terminal.json')['status']=='STOP_RETAINED_NO_RETRY'
    failure=doc(STAGE/'canary/failure-final-cost.json')
    assert failure['finite_token']==a.OLD_FINITE and failure['holds_retained'] is True
    assert failure['worker_cost_basis']=='FULL_RESERVATION_RETAINED_UNLESS_AUTHENTICATED_ACTUAL_TERMINAL'
    error=subprocess.check_output(['sudo','-n','docker','logs','--tail','60',a.OLD_CONTAINER],
        stderr=subprocess.STDOUT,timeout=15)
    assert len(error)<=65536
    assert b'F4_AUDIT_ONE_WINDOW_NO_UNKNOWN_PENDING_OR_REVISION' in error
    manifest=read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    assert sha(manifest)==a.MANIFEST
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        _,pin=a.parent.authority(db);assert pin==a.PARENT_SHA
        old=f4r_stop.row_body(db,a.OLD_FINITE,shared=False)
        assert old['state']=='PENDING' and old['actual'] is None and old['source_sha']==a.OLD_SOURCE
        assert json.loads(old['reserved'])==a.OLD_BUDGET and old['gets']==2 and old['response']==54147
        assert db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
    with sqlite3.connect((SHARED/'ledger.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        db.row_factory=sqlite3.Row
        work=f4r_stop.row_body(db,a.OLD_SHARED,shared=True)
        assert work['state']=='PENDING' and work['actual'] is None and work['item']==a.OLD_SOURCE
        assert work['started_ms']==a.OLD_STARTED and json.loads(work['reserved'])==a.OLD_WORK
        assert db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
        links=[dict(v) for v in db.execute('SELECT * FROM f4_finite_links WHERE finite_token=? ORDER BY before_gets',(a.OLD_FINITE,))]
        assert len(links)==2 and [v['before_gets'] for v in links]==[0,1]
        assert [v['response_bytes'] for v in links]==[25293,28854]
        gets=[]
        for link in links:
            assert link['state']=='RESPONSE_DEBITED'
            row=f4r_stop.row_body(db,link['token'],shared=True)
            assert row['state']=='SETTLED' and row['kind']=='get'
            assert json.loads(row['actual'])==daily.costs(requests=1,response_bytes=link['response_bytes'])
            gets.append(row)
    return dict(schema='HMD_F4JR_INDEPENDENT_STOP_PROOF_V1',proposal_sha256=a.PROPOSAL,
        container_id=a.OLD_CONTAINER,source_zip_sha256=a.OLD_SOURCE,stopped_ms=a.OLD_STOPPED,
        verified_ms=now(),worker_exited_1_no_oom_restart_0=True,host_and_waiter_terminal=True,
        units=units,actual_GET=2,response_bytes=54147,finite_row=old,shared_row=work,
        finite_row_sha256=sha(finite.encoded(old)),shared_row_sha256=sha(finite.encoded(work)),
        original_get_rows=gets,original_links=links,manifest_sha256=sha(manifest),
        failure_sha256=sha(error),final_cost_sha256=sha(read(STAGE/'canary/failure-final-cost.json')))

def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    assert os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO
    assert os.environ.get('PRIMUS_HMD_F4_JOURNAL_RECOVERY_APPROVED')=='approved'
    assert c.context()['name']==c.JOURNAL_NAME and time.time()<a.PREP_END-180
    assert not ROOT.exists() and not (c.CONTROL/'f4-stage-6').exists()
    card=read(activation.REPO/a.DOC)
    assert sha(card)==a.PROPOSAL and card==subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC])
    for name in ('f4journal_activation','f4journal_authority','f4now_day','f4r_context','f_finish_budget','n04_budget'):
        path='tools/okx_overnight/'+name+'.py'
        assert read(activation.REPO/path)==subprocess.check_output(['git','show','HEAD:'+path])
    proved=proof();host=activation.host();source=sha(read(activation.REPO/'tools/okx_overnight/f4journal_authority.py'))
    from tools.okx_overnight.a1_meter import allocation_many
    growth=allocation_many([c.CONTROL/n for n in (*c.allocation_stages(),'f4-shared','f4-ongoing')
        if (c.CONTROL/n).is_dir()])['output_bytes']
    assert growth<=daily.GROWTH_CAP
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        before=finite.status(db,binding=a.BINDING,now_ms=now())
        prior=doc(c.CONTROL/'f4-production-completion-20261118-v1/authority.json',4*1024**2)
        from tools.okx_overnight.f4_production18 import WHOLE_CAPS
        whole={k:prior['whole_amended_before'][k]+before['charged'][k]
            -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
        assert all(whole[k]+a.NEW[k]<=v for k,v in WHOLE_CAPS.items())
        effective=dict(finite.CAPS,read_bytes=a.FINITE_READ_CAP)
        assert all(before['charged'][k]+a.NEW[k]<=effective[k] for k in effective)
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',card)
        exclusive_bytes(ROOT/'manifest-bridge.json',read(OLD/'manifest-bridge.json',65536))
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
                actual=dict(a.OLD_BUDGET,requests=2,response_bytes=54147),
                outcome='FAILED',fault=a.FAULT,now_ms=now())
            a.closed_old(db)
            exclusive_json(ROOT/'predecessor-full-terminal.json',dict(
                status='JOURNAL_PREDECESSOR_FULL_DEBT_RETAINED_ACTUAL_TRAFFIC',
                closed_row=f4r_stop.row_body(db,a.OLD_FINITE,shared=False),
                closed_shared_row=f4r_stop.row_body(shared.db,a.OLD_SHARED,shared=True),
                proof_sha256=proof_pin,actual_GET=2,response_bytes=54147))
            result=a.install(db,proposal_raw=card,source_sha256=source,
                closeout_proof_sha256=proof_pin,now_ms=now())
            exclusive_json(ROOT/'authority.json',result)
            day.install(shared.db,result)
            exclusive_json(ROOT/'shared-after-amendment.json',shared.report(now_ms=now()))
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=source,budget=a.PREP,now_ms=now(),temp_peak_bytes=512*1024**2)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=now()))
    print(json.dumps(dict(status='JOURNAL_RECOVERY_PREP_ACTIVATED_FULL_OLD_DEBT_RETAINED',
        new_provider_requests=0,root=str(ROOT))))

def withdraw_prestart():
    """Retain the exact metadata-list refusal; never invent a container FAIL."""
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(9,10))
    assert c.context()['name']==c.JOURNAL_NAME and time.time()<a.PREP_END-180
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        a.pending(db,now_ms=now())
    assert not (c.CONTROL/'f4-stage-6').exists()
    assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
    folder=ROOT/'native-40-2g';cfg=doc(folder/'config.json',4*1024**2)
    assert sha(read(folder/'config.json'))=='6b324ef00e41f19fe7c305f842006c0d832cab88495241c9daa69b138651f462'
    assert sha(read(folder/'source.zip'))==cfg['source_zip_sha256']=='7c5560a08d3a27ab0172c5839f7590732fd9a928fa873fa25510ef9f32598b00'
    observed=subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc','--filter',
        'name=^/primus-hmd-f4-production18-native-4[01]-[12]g$','--format','{{.ID}}'],timeout=15)
    assert not observed.strip()
    exclusive_json(ROOT/'pre-market-source-correction.json',dict(
        status='PRE_START_WITHDRAWN_TECHNICAL_CORRECTION_NO_CONTAINER_NO_PROVIDER',
        reason='F4_PROTOCOL_EXACT_METADATA_CONTEXT',config_sha256=sha(read(folder/'config.json')),
        source_zip_sha256=cfg['source_zip_sha256'],container_starts=0,provider_requests=0,
        old_costs_reset=False,epoch=time.time(),original_prep_end=a.PREP_END))

if __name__=='__main__':begin()
