"""Clean pre-provider M5 handoff and ONE approved FINISH-NOW PREP."""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time
from tools.okx_overnight import f4now_authority as a,f4now_day,f4r_context as c,f4r_stop
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight import f_finish_activation as activation
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

ROOT=c.CONTROL/'f4-finish-now-20261119-v1'
OLD=c.CONTROL/'f4complete-m5-20261119-v1'
SHARED=c.CONTROL/'f4-shared'
def now():return int(time.time()*1000)
def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*1024**2):return activation.read(Path(path),cap)

def proof():
    raw=subprocess.check_output(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4-m5-waiter-20261119.service','-pMainPID','-pActiveState','-pNRestarts','-pResult'],timeout=15)
    facts=dict(line.split('=',1) for line in raw.decode().splitlines())
    assert facts==dict(MainPID='0',ActiveState='inactive',NRestarts='0',Result='success')
    assert sorted(p.name for p in (OLD/'waiter').iterdir())==['intent.json']
    assert not (c.CONTROL/'f4-stage-4/canary').exists() and not (c.CONTROL/'f4-stage-4/scheduled').exists()
    assert sha(read(c.CONTROL/'f4-stage-4/source.zip'))==a.OLD_SOURCE
    containers=subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=^/primus-hmd-okx-f4-m5-stage4-(canary|scheduled)$','--format','{{json .}}'],timeout=15)
    assert not containers.strip()
    manifest=read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    assert sha(manifest)==a.MANIFEST
    return dict(status='M5_STOPPED_CLEAN_BEFORE_PROVIDER_NO_RETRY',actual_unit=facts,
        source_zip_sha256=a.OLD_SOURCE,container_query_sha256=sha(containers),
        manifest_sha256=sha(manifest),actual_GET=0,response_bytes=0)

def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    assert os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO
    assert os.environ.get('PRIMUS_HMD_F4_FINISH_NOW_APPROVED')=='approved'
    assert c.context()['name']==c.NOW_NAME and time.time()<a.PREP_END-180
    assert not ROOT.exists() and not (c.CONTROL/'f4-stage-5').exists()
    card=read(activation.REPO/a.DOC)
    assert sha(card)==a.PROPOSAL and card==subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC])
    for name in ('f4now_activation','f4now_authority','f4now_day','f4r_context','f_finish_budget','n04_budget'):
        relative='tools/okx_overnight/'+name+'.py'
        assert read(activation.REPO/relative)==subprocess.check_output(['git','show','HEAD:'+relative])
    proved=proof();host=activation.host()
    shared_status=daily.read_status(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=now())
    assert shared_status['pending_reservations']==0 and shared_status['stop_reason'] is None
    source=sha(read(activation.REPO/'tools/okx_overnight/f4now_authority.py'))
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        _,pin=a.parent.authority(db);assert pin==a.PARENT_SHA
        before=finite.status(db,binding=a.BINDING,now_ms=now())
        row=f4r_stop.row_body(db,a.OLD_FINITE,shared=False)
        assert before['pending']==1 and before['stop_reason'] is None and row['state']=='PENDING'
        assert row['source_sha']==a.OLD_SOURCE and row['gets']==row['response']==0
        assert json.loads(row['reserved'])==a.OLD_BUDGET
        prior=json.loads(read(c.CONTROL/'f4-production-completion-20261118-v1/authority.json'))
        from tools.okx_overnight.f4_production18 import WHOLE_CAPS
        whole={k:prior['whole_amended_before'][k]+before['charged'][k]
            -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
        assert all(whole[k]+a.NEW[k]<=v for k,v in WHOLE_CAPS.items())
        assert all(before['charged'][k]+a.NEW[k]<=finite.CAPS[k] for k in ('cpu_millis','read_bytes','output_bytes'))
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',card)
        exclusive_bytes(ROOT/'manifest-bridge.json',read(OLD/'manifest-bridge.json',65536))
        exclusive_json(ROOT/'m5-preget-proof.json',proved)
        exclusive_json(ROOT/'handoff-intent.json',dict(owner_approval=a.OWNER,proposal_sha256=a.PROPOSAL,
            actual_profile=profile,host=host,finite_before=before,shared_before=shared_status,
            old_row=row,whole_before=whole,whole_caps=WHOLE_CAPS))
        finite.settle(db,binding=a.BINDING,token=a.OLD_FINITE,
            actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),outcome='BLOCKED',fault=a.FAULT,now_ms=now())
        a.closed_old(db)
        exclusive_json(ROOT/'m5-full-terminal.json',dict(status='M5_FULL_DEBIT_RETAINED_NO_PROVIDER',
            closed_row=f4r_stop.row_body(db,a.OLD_FINITE,shared=False),proof_sha256=sha(read(ROOT/'m5-preget-proof.json'))))
        result=a.install(db,proposal_raw=card,source_sha256=source,
            preget_proof_sha256=sha(read(ROOT/'m5-preget-proof.json')),now_ms=now())
        exclusive_json(ROOT/'authority.json',result)
        with daily.DailyLedger(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
            f4now_day.install(shared.db,result)
            exclusive_json(ROOT/'shared-after-amendment.json',shared.report(now_ms=now()))
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=source,budget=a.PREP,now_ms=now(),temp_peak_bytes=512*1024**2)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=now()))
    print(json.dumps(dict(status='FINISH_NOW_PREP_ACTIVATED_M5_FULL_DEBT_RETAINED',provider_requests=0,root=str(ROOT))))

if __name__=='__main__':begin()
