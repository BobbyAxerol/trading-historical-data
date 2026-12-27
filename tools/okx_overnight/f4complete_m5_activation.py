"""One approved M5 append-only activation; no native/market start."""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time
from tools.okx_overnight import f4complete_m5_authority as a,f4r_activation as old,f4r_stop
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

ROOT=old.activation.RUN/'f4complete-m5-20261119-v1'
PRIOR=old.activation.RUN/'f4complete-m4-20261119-v1'
def now():return int(time.time()*1000)
def sha(raw):return hashlib.sha256(raw).hexdigest()

def screen(before):
    prior=json.loads(old.read(old.OLD_ROOT/'authority.json'))
    from tools.okx_overnight.f4_production18 import WHOLE_CAPS
    whole={k:prior['whole_amended_before'][k]+before['charged'][k]
        -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
    caps=dict(WHOLE_CAPS,read_bytes=a.WHOLE_READ_CAP)
    finite.require(all(whole[k]+a.NEW[k]<=caps[k] for k in caps)
        and all(before['charged'][k]+a.NEW[k]<=finite.CAPS[k] for k in finite.CAPS)
        and all(before['per_stage']['F4'][k]+a.NEW[k]<=v for k,v in zip(
            ('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)), 'F4M5_FULL_NEW_ALLOWANCE_AND_OLD_DEBT_FIT')
    from tools.okx_overnight import f4finish_fit
    raw=old.read(PRIOR/'finish-qualified-prices.json');prices=json.loads(raw)
    report=f4finish_fit.screen(finite_cycles=prices['finite_price'],modes=prices['modes'],
        prep=a.PREP,finalization=prices['finalization'],now_ms=now(),authority=a)
    f4finish_fit.require_fit(report,authority=a)
    return dict(whole_before=whole,whole_caps=caps,new_caps=a.NEW,
        old_qualified_price_sha256=sha(raw),old_source_screen=report,
        current_source_qualified=False,market_admission=False)

def begin():
    resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd()==old.activation.REPO
        and os.environ.get('PRIMUS_HMD_F4_M5_APPROVED')=='approved','F4M5_EXPLICIT_OWNER_APPROVAL')
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce()
    finite.require(not ROOT.exists() and not (old.activation.RUN/'f4-stage-4').exists(),
        'F4M5_ONE_NEW_GENERATION_ONLY')
    raw=old.read(old.activation.REPO/a.DOC)
    finite.require(sha(raw)==a.PROPOSAL and raw==subprocess.check_output(
        ['git','show',a.CARD_COMMIT+':'+a.DOC]),'F4M5_IMMUTABLE_APPROVED_PROPOSAL')
    for module in ('f4complete_m5_activation','f4complete_m5_authority','f_finish_budget','f4r_context','f4_host_profile'):
        path='tools/okx_overnight/'+module+'.py'
        finite.require(old.read(old.activation.REPO/path)==subprocess.check_output(['git','show','HEAD:'+path]),
            'F4M5_COMMITTED_SOURCE_BEFORE_ACTIVATION')
    from tools.okx_overnight.f4_m4_terminal import proof
    _,proved=proof()
    finite.require(sha(old.read(old.activation.RUN/'f4-stage-3/canary/failure-final-cost.json'))==
        '63299852c1a1d697392050b1fcff1b06bf54cf41666f4bdf0e593d7981656e83',
        'F4M5_EXACT_M4_FAILED_BYTES')
    terminal=json.loads(old.read(PRIOR/'terminal-stop/terminal.json'))
    finite.require(terminal['status']=='M4_BLOCKED_FULL_CHARGES_RETAINED_NO_PENDING'
        and terminal['provider_requests']==0,'F4M5_AUTHENTICATED_COMPLETED_CLOSEOUT')
    shared=daily.read_status(old.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=now())
    finite.require(shared['pending_reservations']==0 and shared['stop_reason'] is None,
        'F4M5_QUIESCENT_ORIGINAL_SHARED_LEDGER')
    host=old.activation.host()
    current=old.read(old.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    finite.require(sha(current)==a.MANIFEST,'F4M5_READ_PIN_UNCHANGED')
    with sqlite3.connect((old.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        a.closed_old(db);_,pin=a.parent.authority(db)
        finite.require(pin==a.PARENT_SHA,'F4M5_EXACT_PARENT_RECEIPT')
        before=finite.status(db,binding=a.BINDING,now_ms=now())
        finite.require(before['pending']==0 and before['stop_reason'] is None
            and before['new_worker_starts']['F4']==3,'F4M5_EXACT_THREE_TERMINAL_WORKERS')
        screened=screen(before)
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',raw);exclusive_bytes(ROOT/'read-manifest.json',current)
        exclusive_bytes(ROOT/'manifest-bridge.json',old.read(PRIOR/'manifest-bridge.json',65536))
        exclusive_json(ROOT/'preget-proof.json',proved)
        exclusive_json(ROOT/'headroom-screen.json',screened)
        exclusive_json(ROOT/'activation-intent.json',dict(proposal_sha256=a.PROPOSAL,owner_approval=a.OWNER,
            source_commit=subprocess.check_output(['git','rev-parse','HEAD']).decode().strip(),
            host=host,actual_profile=profile,original_finite_before=before,shared_before=shared))
        source=sha(old.read(old.activation.REPO/'tools/okx_overnight/f4complete_m5_authority.py'))
        result=a.install(db,proposal_raw=raw,source_sha256=source,
            preget_proof_sha256=sha(old.read(ROOT/'preget-proof.json')),now_ms=now())
        exclusive_json(ROOT/'authority.json',result)
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=source,
            budget=a.PREP,now_ms=now(),temp_peak_bytes=512*1024**2)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=now()))
    print(json.dumps(dict(status='M5_PREP_ACTIVATED_NOT_MARKET',provider_requests=0,root=str(ROOT))))

if __name__=='__main__':begin()
