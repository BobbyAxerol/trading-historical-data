"""One explicitly approved additive PREP/source qualification, original ledgers.

The immutable base witness and its 5,000 CPU PREP remain untouched. Only the
original reserve/settle APIs add/close the exact supplemental offline hold.
No import performs IO or changes authority in a predecessor context.
"""
import hashlib
import json
import os
from tools.okx_overnight import f4prep_closeout as base,f4cached_witness as cached
from tools.okx_overnight import f4r_context as c,f_finish_budget as finite

DOC='OKX_F4_PRODUCER_CONTRACT_RECOVERY_PROPOSAL_20261123.md'
CARD_COMMIT='3718378'
PROPOSAL='75e1c9162a632c98dc667063c20a760f93eaa0fef1fee80919839f8ee7401653'
OWNER='Duyệt F4 PRODUCER-CONTRACT RECOVERY đúng card'
TABLE='f4_producer_contract_recovery_20261123'
EXTRA_TOKEN=hashlib.sha256(b'F4-PRODUCER-CONTRACT-20261123-ONE-OFFLINE-SUPPLEMENT').hexdigest()
EXTRA=finite.costs(cpu_millis=3000000,read_bytes=64*finite.GIB)
PRICING_PREP={k:base.PREP[k]+EXTRA[k] for k in EXTRA}
INCLUSIVE={k:base.INCLUSIVE[k]+EXTRA[k] for k in EXTRA}
NEW={k:base.NEW[k]+EXTRA[k] for k in EXTRA}
CAPS={k:base.RETAINED[k]+NEW[k] for k in EXTRA}
FINITE_CAPS={k:base.FINITE_CAPS[k]+EXTRA[k] for k in EXTRA}
STAGE_CAP=tuple(x+EXTRA[k] for k,x in zip(('cpu_millis','read_bytes','output_bytes'),base.STAGE_CAP))
WHOLE_CAPS={k:base.WHOLE_CAPS[k]+EXTRA[k] for k in EXTRA}
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
FAILURES=dict(cached.FAILURES,**{
    'action-create-intent.json':'54b451bf49230bdec20ce2315dbc76dd172b18eac8faa7710b6075a82b253f51',
    'action-create-result.json':'c65c48389604c11aef5d2c55666de4f0516da90953e956ae92f43bbe365934a8'})


def __getattr__(name):
    # Read-only delegation to the exact financial predecessor, not copied
    # globals, impersonated environment or a latest-authority search.
    return getattr(base,name)


def selected():return os.environ.get(c.KEY) in (c.PRODUCER_NAME,*c.REWINDOW_CONTEXTS)
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def expected():
    return dict(schema='HMD_F4_PRODUCER_CONTRACT_RECOVERY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,original_prep_token=base.TOKEN,original_prep_caps=base.PREP,
        supplemental_token=EXTRA_TOKEN,supplemental_caps=EXTRA,composite_prep=PRICING_PREP,
        first_epoch=base.FIRST,prep_end_epoch=base.PREP_END,deadline_epoch=base.DEADLINE,
        binding=base.BINDING,manifest_sha256=base.MANIFEST,finite_caps=FINITE_CAPS,
        f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,inclusive_caps=INCLUSIVE,
        native_numbers=[102,103],max_source_corrections=5,max_native_starts=15,
        max_matching_starts=10,max_create_only=4,max_actual_starts=32,
        failed_receipts=FAILURES,new_get_quota=0,new_output_quota=0,old_costs_reset=False)


def validate(body):
    want=expected();extra={'cached_sha256','source_commit','source_sha256','retained_sha256','plan_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4PRODUCER_EXACT_ADDITIVE_CARD_NO_RESET')
    for key in extra-{'source_commit'}:finite.digest(body[key])
    finite.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4PRODUCER_COMMITTED_SOURCE')
    return body


def authenticate(db,*,parent_sha256):
    finite.require(selected(),'F4PRODUCER_EXPLICIT_CONTEXT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4PRODUCER_ONE_IMMUTABLE_QUALIFICATION')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=65536
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4PRODUCER_RECORD_HASH')
    body=validate(json.loads(raw))
    finite.require(body['cached_sha256']==parent_sha256,'F4PRODUCER_AUTHENTIC_CACHED_PARENT')
    return body,pin


def authority(db):return base.authority(db)
def authenticated_deadline(db):return base.authenticated_deadline(db)


def pending(db,*,now_ms):
    value=base.pending(db,now_ms=now_ms)
    rows=db.execute("SELECT token,stage,kind,reserved,actual,gets,response FROM reservations WHERE state='PENDING'").fetchall()
    finite.require(len(rows)==2 and {v[0] for v in rows}=={base.TOKEN,EXTRA_TOKEN},
        'F4PRODUCER_ONLY_EXACT_TWO_PENDING_HOLDS')
    for token,stage,kind,reserved,actual,gets,response in rows:
        cap=base.PREP if token==base.TOKEN else EXTRA
        finite.require((stage,kind,actual)==('F4','PREP',None) and json.loads(reserved)==cap
            and 0<=gets<=cap['requests'] and 0<=response<=cap['response_bytes'],
            'F4PRODUCER_LIVE_HOLDS_NO_EXTRA_NETWORK')
    return value


def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or (token,stage,kind)!=(EXTRA_TOKEN,'F4','PREP'):return False
    authority(db);finite._meta(db,base.BINDING,now_ms)
    _,parent=base.base_witness(db);_,parent=cached.authenticate(db,parent_sha256=parent)
    body,_=authenticate(db,parent_sha256=parent)
    rows=db.execute("SELECT token,reserved,actual,gets,response FROM reservations WHERE state='PENDING'").fetchall()
    finite.require(budget==EXTRA and source_sha==body['source_sha256'] and len(rows)==1
        and rows[0][0]==base.TOKEN and json.loads(rows[0][1])==base.PREP
        and tuple(rows[0][2:])==(None,0,0),'F4PRODUCER_EXACT_ADDITIVE_RESERVE_ONLY')
    return True


def prep_holds(db):
    authority(db)
    row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(base.TOKEN,)).fetchone()
    finite.require(row is not None and row[0]==20 and 0<row[1]<=base.PREP['response_bytes'],
        'F4PRODUCER_ORIGINAL_RENEWAL_ONLY')
    return ((base.TOKEN,dict(base.PREP,requests=row[0],response_bytes=row[1])),(EXTRA_TOKEN,dict(EXTRA)))


def permits_successor(db,*,token,stage,kind,previous):
    if not base.permits_successor(db,token=token,stage=stage,kind=kind,previous=previous):return False
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(EXTRA_TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and json.loads(row[1])==EXTRA
        and tuple(row[2:])==(0,0),'F4PRODUCER_SUPPLEMENT_FULLY_SETTLED')
    return True


def effective_caps(db,previous):
    value=base.effective_caps(db,previous)
    return dict(FINITE_CAPS) if selected() and exists(db) else value


def effective_stages(db,previous):
    value=base.effective_stages(db,previous)
    return dict(value,F4=STAGE_CAP) if selected() and exists(db) else value


def plan():
    from tools.okx_overnight.f4prep_closeout_control import action,MIB,GIB
    extra={'producer_planning':action(300,2*GIB,64*MIB,1800),
        'producer_bootstrap':action(50,512*MIB,16*MIB,180),
        'freeze102':action(60,256*MIB,16*MIB,180),'native102':action(315,5*GIB//2,128*MIB,660),
        'freeze103':action(60,256*MIB,16*MIB,180),'native103':action(315,5*GIB//2,128*MIB,660),
        'finite_producer':action(630,16*GIB+64*MIB,392*MIB,1830),
        'ongoing_producer':action(930,24*GIB+64*MIB,392*MIB,2430),
        'create_producer':action(10,32*MIB,2*MIB,60)}
    actions=dict(cached.plan()['actions'],**extra)
    total={k:sum(v[k] for v in actions.values()) for k in ('cpu_millis','read_bytes','output_bytes')}
    finite.require(total==dict(cpu_millis=7550000,read_bytes=133613748224,output_bytes=3519021056)
        and all(total[k]<=PRICING_PREP[k] for k in total),'F4PRODUCER_COMPLETE_PLAN_FITS')
    return dict(schema='HMD_F4_PRODUCER_ACTION_PLAN_V1',actions=actions,full_upper_total=total,
        original_first_epoch=base.FIRST,prep_end_epoch=base.PREP_END,deadline_epoch=base.DEADLINE,
        no_missing_counter_refund=True)


def failed_proof(root):
    from tools.okx_overnight import f4commission_control as ctl
    cached.failed_proof(root)
    for name,pin in FAILURES.items():finite.require(ctl.sha(ctl.read(root/name,4*1024**2))==pin,
        'F4PRODUCER_EXACT_RETAINED_FAILURE')
    value=ctl.doc(root/'action-create-result.json')
    finite.require(value['status']=='STOP_RETAINED_NO_RETRY' and value['exit_code']==1,
        'F4PRODUCER_FAILED_CREATE_NOT_RELABELED')
    return dict(FAILURES)


def amended_plan(root):
    from tools.okx_overnight import f4commission_control as ctl
    raw=ctl.read(root/'producer-contract-action-plan.json')
    receipt=ctl.doc(root/'producer-contract-qualification.json');body=validate(receipt['authority'])
    finite.require(json.loads(raw)==plan() and ctl.sha(raw)==body['plan_sha256']
        and ctl.sha(finite.encoded(body))==receipt['sha256'],'F4PRODUCER_PLAN_AUTHENTIC')
    return body


def install(db,*,proposal_raw,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    finite.require(selected() and hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and base.FIRST*1000<=now_ms and now_ms+base.remaining(0)*1000<base.PREP_END*1000,
        'F4PRODUCER_CARD_COMPLETE_REMAINING_CLOCK')
    with finite.transaction(db):
        finite.require(not exists(db),'F4PRODUCER_ONE_AMENDMENT_ONLY')
        _,parent=base.base_witness(db);_,parent=cached.authenticate(db,parent_sha256=parent)
        base.closed_prep(db);meta=finite._meta(db,base.BINDING,now_ms,active=False)
        rows=db.execute("SELECT token,reserved,actual,gets,response FROM reservations WHERE state='PENDING'").fetchall()
        finite.require(meta[5] is None and len(rows)==1 and rows[0][0]==base.TOKEN
            and json.loads(rows[0][1])==base.PREP and tuple(rows[0][2:])==(None,0,0),
            'F4PRODUCER_SAME_UNSPENT_ORIGINAL_PREP_ONLY')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),cached_sha256=parent,source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256,
            plan_sha256=hashlib.sha256(finite.encoded(plan())).hexdigest()))
        pin=immutable_record(db,TABLE,body)
        finite.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,
            'F4PRODUCER_NO_FINANCIAL_ROW_MUTATION')
    return dict(authority=body,sha256=pin)


def begin():
    import resource,signal,subprocess
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
    enforce(memory_bytes=finite.GIB);resource.setrlimit(resource.RLIMIT_CPU,(45,50));signal.alarm(180)
    finite.require(selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_PRODUCER_CONTRACT_APPROVED')=='approved','F4PRODUCER_OWNER_APPROVED')
    root=c.context()['root'];repo=ctl.activation.REPO
    finite.require(not c.context()['stage'].exists() and not (root/'producer-contract-qualification.json').exists(),
        'F4PRODUCER_FRESH_CANDIDATE_NO_MARKET')
    card=ctl.read(repo/DOC);name='tools/okx_overnight/f4producer_contract.py';source=ctl.read(repo/name)
    commit=subprocess.check_output(['git','rev-parse','HEAD'],timeout=15).decode().strip()
    finite.require(ctl.sha(card)==PROPOSAL and subprocess.check_output(['git','show',CARD_COMMIT+':'+DOC],timeout=15)==card
        and subprocess.check_output(['git','show',commit+':'+name],timeout=15)==source,'F4PRODUCER_COMMITTED_CARD_SOURCE')
    facts=failed_proof(root)
    for rel in ('native-100-2g','native-101-1g','full-density-cached-witness/finite','full-density-cached-witness/ongoing'):
        previous=ctl.doc(root/rel/'inspect.json')
        value=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',previous['Id']],timeout=15))[0]
        finite.require(value['Id']==previous['Id'] and value['State']['Status']=='exited'
            and value['State']['Pid']==value['State']['ExitCode']==0 and not value['State']['OOMKilled']
            and value['RestartCount']==0,'F4PRODUCER_ACTUAL_OLD_TERMINALS')
        facts[rel+'/inspect.json']=ctl.sha(ctl.read(root/rel/'inspect.json'))
    old_created='2f35e9cdd9e821ef3c241ffbcd1707af7a3692df8eeacaa44499ce15884df18b'
    value=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',old_created],timeout=15))[0]
    finite.require(value['Id']==old_created and value['State']['Status']=='created'
        and value['State']['Pid']==0 and value['State']['StartedAt']=='0001-01-01T00:00:00Z'
        and value['RestartCount']==0 and not value['State']['OOMKilled'],'F4PRODUCER_OLD_CREATED_UNCHANGED')
    finite.require(ctl.sha(ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==base.MANIFEST,
        'F4PRODUCER_UNCHANGED_MANIFEST')
    health=base.health();host=ctl.activation.host();names=f4full_measure.preflight_names()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        before=shared.report(now_ms=ctl.now())
        finite.require(before['pending_reservations']==0 and before['stop_reason'] is None
            and before['historical_stop_acknowledged'],'F4PRODUCER_SHARED_ACK_QUIESCENT')
        from tools.okx_overnight import f4now_day
        f4now_day.authenticated(shared.db)
        receipt=install(db,proposal_raw=card,source_commit=commit,source_sha256=ctl.sha(source),
            retained_sha256=ctl.sha(finite.encoded(facts)),now_ms=ctl.now())
        exclusive_bytes(root/'producer-contract-approved-card.md',card)
        exclusive_bytes(root/'producer-contract-action-plan.json',finite.encoded(plan()))
        exclusive_json(root/'producer-contract-qualification.json',receipt)
        finite.reserve(db,binding=base.BINDING,token=EXTRA_TOKEN,stage='F4',kind='PREP',
            source_sha=ctl.sha(source),budget=EXTRA,now_ms=ctl.now())
        pending(db,now_ms=ctl.now())
        after=shared.report(now_ms=ctl.now())
        finite.require(after['charged']==before['charged'] and after['pending_reservations']==0,
            'F4PRODUCER_NO_NEW_SHARED_GRANT')
        exclusive_json(root/'producer-contract-preflight.json',dict(health=health,host=host,names=names,
            retained=facts,shared=before,provider_requests=0,full_upper_total=plan()['full_upper_total']))
    signal.alarm(0)
    print(json.dumps(dict(status='TWO_EXACT_PREP_HOLDS_NO_MARKET',sha256=receipt['sha256'])))


if __name__=='__main__':begin()
