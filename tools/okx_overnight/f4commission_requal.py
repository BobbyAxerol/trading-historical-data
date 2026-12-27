"""Explicit requalification amendment; no new grant, market retry or old edit."""
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import time
from tools.okx_overnight import f4commission_authority as a, f_finish_budget as f
from tools.okx_overnight import f4r_context as c
from tools.okx_overnight.authority import exclusive_json

DOC='OKX_F4_DEADLINE_FIX_REQUALIFICATION_PROPOSAL_20261122.md'
CARD_COMMIT='2bda592'
PROPOSAL='6fab2847c842f9229e05818fb9a6818e84954f4f7a6c15db5d14723dfebb072e'
TABLE='f4_deadline_fix_requalification_20261122'
PREP_END=1795356000
OWNER='Duyệt F4 DEADLINE-FIX REQUALIFICATION đúng card: matching tổng 3, container tổng 12, PREP đến 21:00VN22/11; giữ ngân sách và hard end14:00VN23/11.'
OLD_ZIP='d3b6c412d4c5515a0789861750bf5bf0b1739a10f234a235851e53d62c6418bb'
OLD_CID='5486e7e70fda158c71d26fca4dae12f9b99f0fceeab8e6fb2a33b85536f8f040'


def expected():
    return dict(schema='HMD_F4_DEADLINE_FIX_REQUALIFICATION_V1',owner_approval=OWNER,
        proposal_sha256=PROPOSAL,first_epoch=a.FIRST,prep_end_epoch=PREP_END,
        deadline_epoch=a.DEADLINE,prep_token=a.TOKEN,worker_token=a.WORKER_TOKEN,
        prep_caps=dict(a.PREP),new_caps=dict(a.NEW),native_numbers=[88,89],
        max_native_starts=4,max_matching_starts=3,max_actual_starts=12,
        max_create_only=1,max_finite_market_starts=2,max_installed_observations=3,
        market_retry=False,old_zip=OLD_ZIP,old_matching_cid=OLD_CID,old_costs_reset=False)


def validate(body):
    want=expected();extra={'parent_sha256','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4REQUAL_EXACT_CARD_CLOCK_CAPS')
    for key in extra:f.digest(body[key])
    return body


def witness(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    f.require(len(rows)==1,'F4REQUAL_ONE_APPEND_ONLY_RECORD')
    raw,pin=rows[0]
    f.require(hashlib.sha256(raw.encode()).hexdigest()==pin,'F4REQUAL_EXACT_IMMUTABLE_RECORD')
    return raw,pin


def authenticate(db,parent_pin):
    raw,pin=witness(db);body=validate(json.loads(raw))
    f.require(body['parent_sha256']==parent_pin,'F4REQUAL_AUTHENTIC_PARENT_NO_REPIN')
    return body,pin


def terminal(actual,exit_code=0):
    state=actual['State']
    f.require(not state['Running'] and state['Pid']==0 and state['ExitCode']==exit_code
        and not state['OOMKilled'] and actual['RestartCount']==0,'F4REQUAL_ACTUAL_TERMINAL_NO_OOM')


def retained(root):
    receipts={}
    for number,memory in ((86,2),(87,1)):
        base=root/('native-%d-%dg'%(number,memory))
        config=json.loads((base/'config.json').read_bytes())
        result=json.loads((base/'result.json').read_bytes())
        actual=json.loads((base/'inspect.json').read_bytes())
        f.require(config['source_zip_sha256']==OLD_ZIP and result['status']=='PASS'
            and result['failure'] is None,'F4REQUAL_RETAIN_BOTH_OLD_NATIVE_PASS')
        terminal(actual)
        for name in ('config.json','result.json','inspect.json'):
            p=base/name;receipts[str(p.relative_to(root))]=hashlib.sha256(p.read_bytes()).hexdigest()
    base=root/'full-density-commissioning/finite'
    outer=json.loads((base/'terminal.json').read_bytes())
    actual=json.loads((base/'inspect.json').read_bytes())
    f.require(outer['status']=='STOP_RETAINED_NO_RETRY' and actual['Id']==OLD_CID
        and actual['State']['ExitCode']==1,'F4REQUAL_KEEP_FAILED_MATCHING')
    terminal(actual,exit_code=1)
    for name in ('terminal.json','inspect.json','intent.json'):
        p=base/name;receipts[str(p.relative_to(root))]=hashlib.sha256(p.read_bytes()).hexdigest()
    return receipts


def install(db,*,proposal_raw,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    f.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL,'F4REQUAL_PINNED_APPROVED_CARD')
    with f.transaction(db):
        _,parent=a.authority(db);f._meta(db,a.BINDING,now_ms)
        row=db.execute('SELECT stage,kind,state,reserved,gets,response FROM reservations WHERE token=?',
            (a.TOKEN,)).fetchone()
        f.require(row is not None and row[:3]==('F4','PREP','PENDING')
            and json.loads(row[3])==a.PREP and row[4:]==(0,0)
            and db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall()==[(a.TOKEN,)],
            'F4REQUAL_KEEP_ONE_FULL_PENDING_PREP_NO_RESET')
        f.require(a.FIRST*1000<=now_ms and now_ms+a.remaining(now_ms,native=2)*1000<PREP_END*1000
            and not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone(),
            'F4REQUAL_UNUSED_STAGE9_AND_FULL_REMAINING_CLOCK_FIT')
        body=validate(dict(expected(),parent_sha256=parent,
            source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily
    from tools.okx_overnight.a1_meter import allocation
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    f.require(os.getuid()==os.geteuid()==1000 and c.context()['name']==c.COMMISSION_CORRECTED_NAME
        and os.environ.get('PRIMUS_HMD_F4_REQUAL_APPROVED')=='approved','F4REQUAL_OWNER_APPROVED_EXACT_CONTEXT')
    root=c.context()['root'];repo=Path.cwd();name=Path(__file__).resolve().relative_to(repo)
    card=(repo/DOC).read_bytes();source=(repo/name).read_bytes()
    f.require(subprocess.check_output(['git','show',CARD_COMMIT+':'+DOC],timeout=15)==card
        and subprocess.check_output(['git','show','HEAD:'+str(name)],timeout=15)==source,
        'F4REQUAL_COMMITTED_CARD_AND_IMPLEMENTATION')
    f.require(not c.context()['stage'].exists()
        and len(list(root.glob('native-*-*g/native-start-intent.json')))==2
        and len(list(root.glob('full-density-*/*/intent.json')))==1,'F4REQUAL_EXACT_RETAINED_STARTS')
    evidence=retained(root)
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',OLD_CID],timeout=15))[0]
    f.require(actual['Id']==OLD_CID,'F4REQUAL_EXACT_FAILED_CID');terminal(actual,exit_code=1)
    state=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now())
    f.require(state['pending_reservations']==0 and state['stop_reason'] is None,'F4REQUAL_SHARED_QUIESCENT')
    raw=ctl.read(c.CONTROL/a.parent.ROOT_NAME/'remaining-pipeline-price.json')
    f.require(hashlib.sha256(raw).hexdigest()==a.PRICE,'F4REQUAL_PINNED_PRIOR_PRICE_NOT_NEW_QUALIFICATION')
    prices=json.loads(raw);prices['prep_debit']=dict(a.PREP)
    from tools.okx_overnight.f4complete_preflight import calendar_fit
    # Reserve the complete renewal envelope in the forecast too. This is a
    # pure projection, not a fabricated shared reservation or actual usage.
    renewal=daily.costs(cpu_millis=100000,read_bytes=64*1024**2,output_bytes=32*1024**2,
        requests=20,response_bytes=16*1024**2,wall_millis=300000)
    forecast=calendar_fit(prices,now_ms=ctl.now(),
        charged={k:state['charged'][k]+renewal[k] for k in daily.CAPS},
        prep_wall_millis=max(0,PREP_END*1000-ctl.now()),policy=a)
    f.require(allocation(root)['allocated_bytes']+3*(384+8)*1024**2+32*1024**2<=a.PREP['output_bytes'],
        'F4REQUAL_ALL_RETAINED_AND_REMAINING_OUTPUT_FIT')
    health=a.health();host=ctl.activation.host()
    with ctl.original_db() as db:
        before=f.status(db,binding=a.BINDING,now_ms=ctl.now())
        f.require(before['charged']=={k:a.RETAINED[k]+a.PREP[k] for k in a.PREP},
            'F4REQUAL_ALL_OLD_COSTS_AND_ONE_ORIGINAL_PREP_RETAINED')
        receipt=install(db,proposal_raw=card,source_sha256=hashlib.sha256(source).hexdigest(),
            retained_sha256=hashlib.sha256(f.encoded(evidence)).hexdigest(),now_ms=ctl.now())
    exclusive_json(root/'requalification-authority.json',dict(receipt,retained=evidence,
        provider_requests=0,new_reservations=0,old_costs_reset=False,health=health,host=host,
        forecast=forecast,financial_before=before,shared_before=state,
        planning_actual='UNKNOWN_NOT_ZERO_INCLUDED_IN_FULL4500CPU64GiB2GiB_PREP'))
    print(json.dumps(dict(status='REQUALIFICATION_SAME_ORIGINAL_PENDING_PREP',sha256=receipt['sha256'],
        prep_end_epoch=PREP_END,remaining_wall_upper_seconds=a.remaining(time.time(),native=2),provider_requests=0)))
    signal.alarm(0)


if __name__=='__main__':begin()
