"""One immutable source/start qualification on the SAME metered PREP.

No reservation, clock, policy, network or financial allocation is created here.
The failed finite action and original immutable action plan remain untouched.
"""
import hashlib
import json
import os
from tools.okx_overnight import f4prep_closeout as a, f4r_context as c
from tools.okx_overnight import f_finish_budget as f, f4prep_closeout_control as control

DOC='OKX_F4_CACHED_WITNESS_QUALIFICATION_PROPOSAL_20261123.md'
CARD_COMMIT='5461995'
PROPOSAL='b17737a7cc65a42364b46e1dd21ef1e91b9ac5acfb5ea69e27073c60fdffa536'
OWNER='Duyệt F4 CACHED-WITNESS QUALIFICATION đúng card'
TABLE='f4_cached_witness_qualification_20261123'
FAILURES={
    'full-density-clock-corrected/finite/result.json':'9d2f7326a0f0e3780fd1446b9358ef4159fe9a4690f5fd868e5891012d31fd88',
    'full-density-clock-corrected/finite/terminal.json':'44ffbdf9f7093993ecadb4a5f5230f2b1a0b6796ad7dee035b1d413538f1fda6',
    'full-density-clock-corrected/finite/inspect.json':'d4b6d73cade8a48b394f0fb5ebaecdb547b008a40a2b7d73407a5fc0f3a3db61',
    'action-finite-result.json':'2ef16e2d722388f9e620583a88079a06a00e689550dc3d42a2277a9fd8c1ac8c',
}
EXTRA={
    'freeze100':control.action(60,256*control.MIB,16*control.MIB,180),
    'native100':control.action(315,5*control.GIB//2,128*control.MIB,660),
    'freeze101':control.action(60,256*control.MIB,16*control.MIB,180),
    'native101':control.action(315,5*control.GIB//2,128*control.MIB,660),
    'finite_cached':control.action(630,16*control.GIB+64*control.MIB,392*control.MIB,1830),
}


def selected():return os.environ.get(c.KEY) in (c.CACHED_NAME,c.PRODUCER_NAME,*c.REWINDOW_CONTEXTS)
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def plan():
    actions=dict(control.ACTIONS,**EXTRA);total=control.plan_totals(actions)
    f.require(total==dict(cpu_millis=4880000,read_bytes=81906368512,output_bytes=2308964352),
        'F4CACHE_COMPLETE_ORIGINAL_PLUS_ADDITIVE_UPPERS')
    return dict(schema='HMD_F4_CACHED_ACTION_PLAN_V1',actions=actions,full_upper_total=total,
        original_actions=control.ACTIONS,original_total=control.plan_totals(),
        original_first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
        no_missing_counter_refund=True)


def expected():
    return dict(schema='HMD_F4_CACHED_WITNESS_QUALIFICATION_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,prep_token=a.TOKEN,prep_caps=a.PREP,binding=a.BINDING,
        first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
        manifest_sha256=a.MANIFEST,native_numbers=[100,101],max_source_corrections=4,
        max_native_starts=13,max_matching_starts=8,max_actual_starts=27,max_create_only=3,
        failed_receipts=FAILURES,entire_prep_upper=plan()['full_upper_total'],
        financial_grant_changed=False,new_get_quota=0,old_costs_reset=False)


def validate(body):
    want=expected();extra={'closeout_sha256','source_commit','source_sha256',
        'original_plan_sha256','amended_plan_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),
        'F4CACHE_EXACT_ADDITIVE_QUALIFICATION_NO_NEW_GRANT')
    for key in extra-{'source_commit'}:f.digest(body[key])
    commit=body['source_commit']
    f.require(type(commit) is str and len(commit)==40 and all(v in '0123456789abcdef' for v in commit),
        'F4CACHE_COMMITTED_SOURCE')
    return body


def authenticate(db,*,parent_sha256):
    f.require(selected(),'F4CACHE_EXPLICIT_CONTEXT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    f.require(len(rows)==1,'F4CACHE_ONE_IMMUTABLE_QUALIFICATION')
    raw,pin=rows[0]
    f.require(type(raw) is str and len(raw.encode())<=65536
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4CACHE_QUALIFICATION_HASH')
    body=validate(json.loads(raw))
    f.require(body['closeout_sha256']==parent_sha256,'F4CACHE_SAME_FINANCIAL_WITNESS')
    return body,pin


def failed_proof(root):
    from tools.okx_overnight import f4commission_control as ctl
    for name,pin in FAILURES.items():f.require(ctl.sha(ctl.read(root/name,4*control.MIB))==pin,
        'F4CACHE_EXACT_RETAINED_FAILED_ACTION')
    value=ctl.doc(root/'action-finite-result.json')
    f.require(value['status']=='STOP_RETAINED_NO_RETRY' and value['exit_code']==1
        and value['charged_upper']==control.ACTIONS['finite'],'F4CACHE_FULL_FAILED_UPPER_RETAINED')
    intent=ctl.doc(root/'action-finite-intent.json')
    f.require(intent['name']=='finite' and intent['upper']==control.ACTIONS['finite']
        and intent['command']==['f4full_measure','finite'],'F4CACHE_ORIGINAL_FAILED_INTENT_NOT_REPLACED')
    return dict(FAILURES)


def original_plan(root):
    from tools.okx_overnight.f4prep_closeout_action import validate_plan
    from tools.okx_overnight import f4commission_control as ctl
    raw=ctl.read(root/'action-plan.json');validate_plan(json.loads(raw));return ctl.sha(raw)


def amended_plan(root):
    from tools.okx_overnight import f4commission_control as ctl
    raw=ctl.read(root/'cached-witness-action-plan.json')
    f.require(json.loads(raw)==plan(),'F4CACHE_EXACT_PREPOSTED_PLAN')
    receipt=ctl.doc(root/'cached-witness-qualification.json');body=validate(receipt['authority'])
    f.require(ctl.sha(f.encoded(body))==receipt['sha256']
        and body['amended_plan_sha256']==ctl.sha(raw)
        and body['original_plan_sha256']==original_plan(root),'F4CACHE_PLAN_JOINS_IMMUTABLE_AUTHORITY')
    return body


def retained(root):
    from tools.okx_overnight import f4commission_control as ctl
    facts=failed_proof(root)
    for n,m in ((98,2),(99,1)):
        folder=root/('native-%d-%dg'%(n,m))
        for name in ('config.json','result.json','inspect.json','native-start-intent.json','source.zip'):
            facts[folder.name+'/'+name]=ctl.sha(ctl.read(folder/name,8*control.MIB))
        value=ctl.doc(folder/'result.json')
        f.require(value['status']=='PASS' and value['failure'] is None,'F4CACHE_RETAIN_BOTH_NATIVE_PASS')
    f.require(not (root/'action-ongoing-intent.json').exists()
        and {p.parent.name for p in root.glob('full-density-*/*/intent.json')}=={'finite'}
        and not list(root.glob('precreate*/create.json')),'F4CACHE_NO_OTHER_MATCHING_OR_CREATE')
    return facts


def install(db,*,proposal_raw,source_commit,source_sha256,retained_sha256,
        original_plan_sha256,amended_plan_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    f.require(selected() and hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and a.FIRST*1000<=now_ms and now_ms+a.remaining(0)*1000<a.PREP_END*1000,
        'F4CACHE_CARD_AND_COMPLETE_REMAINING_CLOCK')
    with f.transaction(db):
        f.require(not exists(db),'F4CACHE_ONE_AMENDMENT_ONLY')
        _,parent=a.base_witness(db);a.closed_prep(db)
        meta=f._meta(db,a.BINDING,now_ms,active=False)
        rows=db.execute("SELECT token,stage,kind,reserved,actual,gets,response FROM reservations WHERE state='PENDING'").fetchall()
        f.require(meta[5] is None and len(rows)==1 and tuple(rows[0][:3])==(a.TOKEN,'F4','PREP')
            and json.loads(rows[0][3])==a.PREP and tuple(rows[0][4:])==(None,0,0)
            and not db.execute('SELECT 1 FROM reservations WHERE token IN (?,?)',
                (a.WORKER_TOKEN,a.OBS_TOKEN)).fetchone(),'F4CACHE_SAME_UNSPENT_PENDING_ONLY')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),closeout_sha256=parent,source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256,
            original_plan_sha256=original_plan_sha256,amended_plan_sha256=amended_plan_sha256))
        pin=immutable_record(db,TABLE,body)
        f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,
            'F4CACHE_NO_FINANCIAL_ROW_CHANGE')
    return dict(authority=body,sha256=pin)


def begin():
    import resource
    import signal
    import subprocess
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily
    from tools.okx_overnight import f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.authority import exclusive_json,exclusive_bytes
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    f.require(selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_CACHED_WITNESS_APPROVED')=='approved','F4CACHE_OWNER_APPROVED')
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not c.context()['stage'].exists()
        and not (root/'cached-witness-qualification.json').exists(),'F4CACHE_FRESH_AMENDMENT_NO_MARKET')
    card=ctl.read(repo/DOC);module='tools/okx_overnight/f4cached_witness.py';source=ctl.read(repo/module)
    commit=subprocess.check_output(['git','rev-parse','HEAD'],timeout=15).decode().strip()
    f.require(ctl.sha(card)==PROPOSAL
        and subprocess.check_output(['git','show',CARD_COMMIT+':'+DOC],timeout=15)==card
        and subprocess.check_output(['git','show',commit+':'+module],timeout=15)==source,
        'F4CACHE_EXACT_COMMITTED_CARD_AND_SOURCE')
    facts=retained(root);original_pin=original_plan(root);amended=plan()
    old=c.CONTROL/a.OLD_ROOT_NAME
    paths=[old/('native-%d-%dg/inspect.json'%(n,m)) for n,m in ((92,2),(94,2),(96,2),(97,1))]
    paths+=[old/'full-density-clock-corrected/finite/inspect.json']
    paths+=[root/'native-98-2g/inspect.json',root/'native-99-1g/inspect.json',
        root/'full-density-clock-corrected/finite/inspect.json']
    for path in paths:
        previous=ctl.doc(path)
        value=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',previous['Id']],timeout=15))[0]
        exit_code=1 if path==paths[-1] else 0
        f.require(value['Id']==previous['Id'] and value['State']['Status']=='exited'
            and value['State']['Pid']==0 and value['State']['ExitCode']==exit_code
            and not value['State']['OOMKilled'] and value['RestartCount']==0,'F4CACHE_ACTUAL_TERMINALS')
    f.require(ctl.sha(ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
        ==a.MANIFEST,'F4CACHE_UNCHANGED_MANIFEST')
    health=a.health();host=ctl.activation.host();names=f4full_measure.preflight_names()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        before=shared.report(now_ms=ctl.now())
        f.require(before['pending_reservations']==0 and before['stop_reason'] is None
            and before['historical_stop_acknowledged'],'F4CACHE_SHARED_QUIESCENT_ACK')
        from tools.okx_overnight import f4now_day
        f4now_day.authenticated(shared.db)
        receipt=install(db,proposal_raw=card,source_commit=commit,source_sha256=ctl.sha(source),
            retained_sha256=ctl.sha(f.encoded(facts)),original_plan_sha256=original_pin,
            amended_plan_sha256=ctl.sha(f.encoded(amended)),now_ms=ctl.now())
        exclusive_bytes(root/'cached-witness-approved-card.md',card)
        exclusive_bytes(root/'cached-witness-action-plan.json',f.encoded(amended))
        exclusive_json(root/'cached-witness-qualification.json',receipt)
        exclusive_json(root/'cached-witness-preflight.json',dict(health=health,host=host,
            names=names,retained=facts,shared=before,provider_requests=0))
        after=shared.report(now_ms=ctl.now())
        f.require(after['charged']==before['charged'] and after['pending_reservations']==0,
            'F4CACHE_NO_NEW_SHARED_WORK_OR_BUDGET')
        a.pending(db,now_ms=ctl.now())
    signal.alarm(0)
    print(json.dumps(dict(status='SAME_PREP_CACHED_QUALIFICATION_NO_MARKET',sha256=receipt['sha256'],
        full_upper_total=amended['full_upper_total'])))


if __name__=='__main__':begin()
