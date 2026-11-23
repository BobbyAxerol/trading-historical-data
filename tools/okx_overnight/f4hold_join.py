"""One append-only qualification amendment; no financial or clock allocation.

Only the authenticated installed-network accounting hold may coexist with
the locked pre-Work metadata handoff. It is never provider/worker authority.
"""
import hashlib
import json
import os
from tools.okx_overnight import f4r_context as c,f4reschedule_authority as a
from tools.okx_overnight import f_finish_budget as f

DOC='OKX_F4_STAGE9_HOLD_JOIN_PROPOSAL_20261123.md'
CARD_COMMIT='cd8550c'
PROPOSAL='4853588dfc92d68e4e1094c90d5abe802ec4e05e19e616afa1747b4206b0e5b4'
OWNER='Duyệt F4 STAGE9 HOLD-JOIN đúng card'
TABLE='f4_stage9_hold_join_qualification_20261123'
TERMINALS={92:'39ddfbb5b73fcf3d556b3ecb89131a7d776a5d606317b33335dfed552792e160',
    94:'bb4312217b8223689048d79015d05710687d1ae90515bd41474847e44bce075d'}


def selected():return os.environ.get(c.KEY)==c.HOLD_JOIN_NAME


def expected():
    return dict(schema='HMD_F4_STAGE9_HOLD_JOIN_QUALIFICATION_V1',
        proposal_sha256=PROPOSAL,owner_approval=OWNER,parent_proposal_sha256=a.PROPOSAL,
        prep_token=a.TOKEN,prep_caps=a.PREP,first_epoch=a.FIRST,
        prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
        native_numbers=[96,97],retired_native_numbers=[91,93,95],
        max_source_corrections=2,max_native_starts=9,max_matching_starts=7,
        max_actual_starts=21,max_create_only=3,old_costs_reset=False,
        accounting_hold=dict(token=a.OBS_TOKEN,stage='F4',kind='PROBE',
            reserved=a.OBS_NETWORK,state='PENDING',actual=None,gets=0,response=0),
        exception='EXACT_AUTHENTICATED_PASSIVE_HOLD_ONLY_NO_PROVIDER_AUTHORITY')


def validate(value):
    want=expected();extra={'parent_authority_sha256','source_commit','source_sha256','retained_sha256'}
    f.require(type(value) is dict and set(value)==set(want)|extra
        and f.encoded({k:value[k] for k in want})==f.encoded(want),
        'F4HOLD_EXACT_APPROVED_QUALIFICATION_NOT_NEW_GRANT')
    for key in extra-{'source_commit'}:f.digest(value[key])
    commit=value['source_commit']
    f.require(type(commit) is str and len(commit)==40 and all(k in '0123456789abcdef' for k in commit),
        'F4HOLD_COMMITTED_SOURCE_IDENTITY')
    return value


def authenticate(db,*,parent_sha256):
    f.require(selected(),'F4HOLD_EXPLICIT_CONTEXT_ONLY')
    return historical(db,parent_sha256=parent_sha256)


def historical(db,*,parent_sha256):
    """Verify immutable history without selecting or reviving its authority."""
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    f.require(len(rows)==1,'F4HOLD_ONE_APPEND_ONLY_QUALIFICATION')
    raw,pin=rows[0]
    f.require(hashlib.sha256(raw.encode()).hexdigest()==pin,'F4HOLD_IMMUTABLE_QUALIFICATION')
    value=validate(json.loads(raw))
    f.require(value['parent_authority_sha256']==parent_sha256,'F4HOLD_ORIGINAL_RESCHEDULE_WITNESS')
    return value,pin


def finite_prework(db,*,source_sha,now_ms):
    """Caller holds the original finite read transaction until final settlement."""
    f.require(db.in_transaction,'F4HOLD_LOCKED_ORIGINAL_FINITE_SNAPSHOT')
    closeout=os.environ.get(c.KEY) in c.CLOSEOUT_CONTEXTS
    if not selected() and not closeout:
        f.require(db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==0,
            'F4AUDIT_NO_FINITE_WORK_IN_FLIGHT')
        return None
    policy=c.authority_module(os.environ[c.KEY]) if closeout else a
    f.digest(source_sha);policy.authority(db)
    # Installed root provenance is independently authenticated by the caller.
    # A settled finite ledger is historical provenance, not ongoing authority.
    # Keep binding/policy/nonbackdated clock AND stop checks after its expiry.
    meta=f._meta(db,policy.BINDING,now_ms,active=False)
    f.require(meta[5] is None,'F_STOPPED_RETAINED_LEDGER')
    # Unknown costs/status remain blocking, including outside the pending set.
    f.require(not db.execute("SELECT 1 FROM reservations WHERE state NOT IN ('PASS','FAILED','BLOCKED','PENDING') "
        "OR (state!='PENDING' AND actual IS NULL)").fetchone(),'F4HOLD_NO_UNKNOWN_FINITE_ACCOUNTING')
    pending=db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall()
    if not pending:return None
    f.require(len(pending)==1 and pending[0][0]==policy.OBS_TOKEN,'F4HOLD_NO_FINITE_WORK_IN_FLIGHT')
    # An unresolved finite hold still needs active finite authority; it must
    # never inherit the settled-provenance lifetime exception above.
    f._meta(db,policy.BINDING,now_ms)
    from tools.okx_overnight.f4commission_network import pending_observations
    f.require(pending_observations(db,source_sha=source_sha,required=True),
        'F4HOLD_INDEPENDENT_ORIGINAL_AUTHORITY_AND_SAME_QUALIFIED_SOURCE')
    # This is evidence only; it neither settles nor changes the reservation.
    return dict(token=policy.OBS_TOKEN,source_sha256=source_sha,provider_authority=False)


def retained(root):
    """Both actual PASS candidates retained; retired partners must be absent."""
    from tools.okx_overnight import f4commission_control as ctl
    evidence={}
    starts=list(root.glob('native-*-*g/native-start-intent.json'))
    f.require({p.parent.name for p in starts}<={
        'native-92-2g','native-94-2g','native-96-2g','native-97-1g'},'F4HOLD_RETIRED93_95_NO_START')
    for number in (92,94):
        folder=root/('native-%d-2g'%number)
        config=json.loads(ctl.read(folder/'config.json',4*1024**2));result=ctl.doc(folder/'result.json')
        actual=ctl.doc(folder/'inspect.json')
        f.require(result['status']=='PASS' and result['failure'] is None
            and not actual['State']['Running'] and actual['State']['Pid']==0
            and actual['State']['ExitCode']==0 and not actual['State']['OOMKilled']
            and actual['RestartCount']==0,'F4HOLD_BOTH_OLD_CANDIDATES_ACTUAL_PASS')
        f.require(config['attempt']==number and config['memory_gib']==2,
            'F4HOLD_OLD_PROFILES_UNCHANGED')
        for filename in ('config.json','result.json','inspect.json','launch.json','native-start-intent.json'):
            evidence[folder.name+'/'+filename]=ctl.sha(ctl.read(folder/filename,4*1024**2))
        if TERMINALS[number] is not None:
            f.require(evidence[folder.name+'/inspect.json']==TERMINALS[number],
                'F4HOLD_EXACT_OLD_TERMINAL')
    evidence['prep-correction.json']=ctl.sha(ctl.read(root/'prep-correction.json'))
    return evidence


def begin():
    """Append once inside the existing pending PREP; never re-admit/reserve."""
    import resource
    import signal
    import subprocess
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4r_authority import immutable_record
    from tools.okx_overnight.authority import exclusive_json,exclusive_bytes
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    f.require(selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_HOLD_JOIN_APPROVED')=='approved','F4HOLD_EXPLICIT_OWNER_APPROVAL')
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(ctl.now()+a.remaining(0,native=2)*1000<a.PREP_END*1000
        and not c.context()['stage'].exists()
        and not list(root.glob('full-density-*/*/intent.json'))
        and not list(root.glob('precreate*/create.json')),'F4HOLD_FULL_REMAINING_CLOCK_AND_NO_MARKET')
    card=ctl.read(repo/DOC);source=ctl.read(repo/'tools/okx_overnight/f4hold_join.py')
    commit=subprocess.check_output(['git','rev-parse','HEAD'],timeout=15).decode().strip()
    f.require(hashlib.sha256(card).hexdigest()==PROPOSAL
        and subprocess.check_output(['git','show',CARD_COMMIT+':'+DOC],timeout=15)==card
        and subprocess.check_output(['git','show',commit+':tools/okx_overnight/f4hold_join.py'],timeout=15)==source,
        'F4HOLD_CARD_AND_SOURCE_COMMITTED')
    evidence=retained(root)
    f.require(len(list(root.glob('native-*-*g/native-start-intent.json')))==2,
        'F4HOLD_FINAL_PAIR_UNUSED')
    for number in (92,94):
        previous=ctl.doc(root/('native-%d-2g/inspect.json'%number));cid=previous['Id']
        observed=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
        f.require(observed['Id']==cid and observed['State']['Status']=='exited'
            and observed['State']['Pid']==0 and observed['State']['ExitCode']==0
            and not observed['State']['OOMKilled'] and observed['RestartCount']==0,
            'F4HOLD_ACTUAL_OLD_CONTAINERS_TERMINAL')
    host=ctl.activation.host();health=a.health()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        # Do not call the new-context wrapper before its witness is installed.
        _,parent_sha=a.base_authority(db)
        state=shared.report(now_ms=ctl.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None
            and state['historical_stop_acknowledged'],'F4HOLD_SHARED_QUIESCENT_KEEP_ACK')
        with f.transaction(db):
            meta=f._meta(db,a.BINDING,ctl.now(),active=False)
            f.require(meta[5] is None,'F4HOLD_NO_FINITE_STOP')
            row=db.execute('SELECT token,stage,kind,state,reserved,actual,gets,response FROM reservations '
                "WHERE state='PENDING'").fetchall()
            f.require(len(row)==1 and tuple(row[0][:4])==(a.TOKEN,'F4','PREP','PENDING')
                and json.loads(row[0][4])==a.PREP and row[0][5] is None and row[0][6:]==(0,0)
                and not db.execute('SELECT 1 FROM reservations WHERE token IN (?,?)',
                    (a.WORKER_TOKEN,a.OBS_TOKEN)).fetchone(),'F4HOLD_SAME_PENDING_PREP_ZERO_GET_NO_MARKET')
            f.require(ctl.now()+a.remaining(0,native=2)*1000<a.PREP_END*1000,
                'F4HOLD_FRESH_FIXED_REMAINING_WALL')
            value=validate(dict(expected(),parent_authority_sha256=parent_sha,
                source_commit=commit,source_sha256=hashlib.sha256(source).hexdigest(),
                retained_sha256=hashlib.sha256(f.encoded(evidence)).hexdigest()))
            pin=immutable_record(db,TABLE,value)
        receipt=dict(authority=value,sha256=pin,retained=evidence,host=host,health=health,
            provider_requests=0,new_reservation=False,original_clock_reset=False)
        exclusive_bytes(root/'approved-hold-join.md',card)
        exclusive_json(root/'hold-join-qualification.json',receipt)
    signal.alarm(0)
    print(json.dumps(dict(status='HOLD_JOIN_QUALIFICATION_APPENDED_SAME_PREP',sha256=pin)))


if __name__=='__main__':begin()
