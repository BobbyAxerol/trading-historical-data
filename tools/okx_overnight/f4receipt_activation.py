"""One quiescent receipt-stop closeout; no stage6 replay or market start."""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time
from tools.okx_overnight import f4receipt_authority as a, f4r_context as c
from tools.okx_overnight import f_finish_budget as finite, n04_budget as daily
from tools.okx_overnight import f_finish_activation as activation, f4r_stop
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

ROOT=c.CONTROL/'f4-full-universe-receipt-20261120-v1'
OLD=c.CONTROL/'f4-full-universe-recovery-20261120-v1'
SHARED=c.CONTROL/'f4-shared'


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*1024**2):return activation.read(Path(path),cap)
def doc(path):return json.loads(read(path))
def now():return int(time.time()*1000)


def proof():
    previous=doc(OLD/'pre-work-terminal.json')
    assert previous['status']=='STOP_PRE_WORK_SERIALIZED_RECEIPT_VALIDATOR_NO_RETRY'
    assert previous['source_zip_sha256']=='c8635113021cdfb5487367330e9c78c4344909a8b32f370901f1326708dca069'
    assert previous['financial_stage7_rows']==previous['provider_requests']==0
    assert not (c.CONTROL/'f4-stage-7').exists() and not (OLD/'production-config.json').exists()
    assert not Path('/etc/primus-hmd-volume/okx-f4-v1').exists()
    # Fresh independent terminal checks, not just historical PASS receipts.
    facts=[]
    from tools.okx_overnight.f4_production18_protocol import IMAGE
    for item in previous['actual_terminal_containers']:
        value=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',item['id']],timeout=15))[0]
        state=value['State']
        assert value['Id']==item['id'] and value['Image']==IMAGE
        assert state['Status']=='exited' and state['ExitCode']==item['exit'] and state['Pid']==0
        assert not state['Running'] and not state['OOMKilled'] and value['RestartCount']==0
        facts.append(dict(id=value['Id'],exit=state['ExitCode'],pid=0,oom=False,restarts=0))
    for relative,pin in previous['retained_evidence'].items():
        assert sha(read(OLD/relative))==pin
    # Neither a newly live qualification nor a controller may race closeout.
    running=subprocess.check_output(['sudo','-n','docker','ps','--filter','name=primus-hmd-f4-',
        '--format','{{.ID}}'],timeout=15).strip()
    assert not running
    units={}
    for name in ('primus-hmd-okx-f4-full-waiter-20261119.service',
            'primus-hmd-okx-f4-full-canary-1-20261119.service',
            'primus-hmd-okx-f4-full-scheduled-1-20261119.service'):
        raw=subprocess.check_output(['sudo','-n','systemctl','show',name,
            '-pMainPID','-pActiveState','-pNRestarts'],timeout=15)
        value=dict(line.split('=',1) for line in raw.decode().splitlines())
        assert value['MainPID']=='0' and value['ActiveState'] in ('inactive','failed')
        assert value['NRestarts']=='0';units[name]=value
    assert Path('/proc/sys/kernel/random/boot_id').read_text().strip()==a.parent.OLD_BOOT_ID
    assert sha(read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        _,pin=a.parent.authority(db);assert pin==a.PARENT_SHA
        row=f4r_stop.row_body(db,a.parent.TOKEN,shared=False)
        assert row['state']=='PENDING' and row['actual'] is None
        assert json.loads(row['reserved'])==a.parent.PREP and row['gets']==row['response']==0
        assert db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
        assert not db.execute('SELECT 1 FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone()
    with sqlite3.connect((SHARED/'ledger.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        assert db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==0
    return dict(schema='HMD_F4_RECEIPT_QUIESCENT_PREP_CLOSEOUT_V1',
        verified_ms=now(),old_stop_sha256=sha(read(OLD/'pre-work-terminal.json')),
        old_authority_sha256=pin,old_prep_row=row,terminal_containers=facts,units=units,
        stage7_exists=False,stage7_financial_row=False,new_provider_requests=0,
        manifest_sha256=a.MANIFEST,old_source_zip_sha256=previous['source_zip_sha256'])


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(29,30))
    assert os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO
    assert os.environ.get('PRIMUS_HMD_F4_RECEIPT_FINALIZATION_APPROVED')=='approved'
    assert c.context()['name']==c.RECEIPT_NAME and time.time()<a.PREP_END-180
    assert not ROOT.exists()
    card=read(activation.REPO/a.DOC)
    assert sha(card)==a.PROPOSAL and card==subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC])
    for module in ('f4receipt_activation','f4receipt_authority','f4full_measure','f4r_context',
            'f_finish_budget','f4now_day'):
        name='tools/okx_overnight/'+module+'.py'
        assert read(activation.REPO/name)==subprocess.check_output(['git','show','HEAD:'+name])
    proved=proof();host=activation.host()
    source=sha(read(activation.REPO/'tools/okx_overnight/f4receipt_authority.py'))
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        before=finite.status(db,binding=a.BINDING,now_ms=now())
        prior=doc(c.CONTROL/'f4-production-completion-20261118-v1/authority.json')
        from tools.okx_overnight.f4_production18 import WHOLE_CAPS
        whole={k:prior['whole_amended_before'][k]+before['charged'][k]
            -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
        # OLD3500 is already charged PENDING: do not charge it twice or refund.
        assert all(whole[k]+a.REMAINING_MAX[k]<=v for k,v in WHOLE_CAPS.items())
        assert all(before['charged'][k]+a.REMAINING_MAX[k]<=v
            for k,v in dict(finite.CAPS,read_bytes=a.FINITE_READ_CAP).items())
        assert all(before['per_stage']['F4'][k]+a.REMAINING_MAX[k]<=v
            for k,v in zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP))
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',card)
        for relative in ('manifest-bridge.json','initial-metadata-bridge.json',
                'previous-read-manifest.json','read-manifest.json'):
            exclusive_bytes(ROOT/relative,read(OLD/relative))
        bridge_pin=sha(read(ROOT/'initial-metadata-bridge.json'))
        exclusive_json(ROOT/'predecessor-proof.json',proved)
        proof_pin=sha(read(ROOT/'predecessor-proof.json'))
        exclusive_json(ROOT/'handoff-intent.json',dict(proposal_sha256=a.PROPOSAL,
            actual_profile=profile,host=host,finite_before=before,whole_before=whole,
            remaining_combined_maximum=a.REMAINING_MAX,whole_caps=WHOLE_CAPS))
        finite.settle(db,binding=a.BINDING,token=a.parent.TOKEN,actual=a.parent.PREP,
            outcome='FAILED',fault=a.FAULT,now_ms=now())
        a.closed_prep(db)
        exclusive_json(ROOT/'predecessor-full-terminal.json',dict(
            status='RECEIPT_OLD_PREP_FULL_DEBT_RETAINED_ZERO_NEW_WORK',
            old_prep=f4r_stop.row_body(db,a.parent.TOKEN,shared=False),
            quiescence_sha256=proof_pin,provider_requests=0,market_starts=0))
        receipt=a.install(db,proposal_raw=card,source_sha256=source,
            closeout_proof_sha256=proof_pin,manifest_bridge_sha256=bridge_pin,now_ms=now())
        exclusive_json(ROOT/'authority.json',receipt)
        from tools.okx_overnight import f4now_day
        with daily.DailyLedger(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
            state=shared.report(now_ms=now())
            assert state['pending_reservations']==0 and state['stop_reason'] is None
            assert state['historical_stop_acknowledged'] is True
            f4now_day.install(shared.db,receipt)
            exclusive_json(ROOT/'shared-after-amendment.json',shared.report(now_ms=now()))
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=source,budget=a.PREP,now_ms=now(),temp_peak_bytes=4*1024**3)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=now()))
    print(json.dumps(dict(status='RECEIPT_PREP_ACTIVATED_OLD_FULL_DEBIT_RETAINED',
        root=str(ROOT),new_provider_requests=0,stage7_started=False)))


if __name__=='__main__':begin()
