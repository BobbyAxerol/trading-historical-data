"""Exact60/61 argv recovery, preserving failed58 and forfeiting59."""
import hashlib
import json
import os
import resource
import sqlite3
import time
from tools.okx_overnight import f4gap_authority as a,f4gap_native_final as parent,f_finish_budget as f

DOC='OKX_F4_NATIVE_ARGV_RECOVERY_PROPOSAL_20261121.md'
COMMIT='dcf4e42'
PROPOSAL='fa28318b841602312356065389f253b84a2022bff20dceb110e0163a4b54c01f'
OWNER='Duyệt F4 NATIVE-ARGV RECOVERY đúng card.'
TABLE='f4_source_gap_native_argv_recovery_20261121'
PARENT='b83391f3c50d17a840bb5d099c3496bd58a56588dac4be43aff16320a33d2ad0'
FAILED='461e3a0ded664e1dd87cad121d0e608044daf02719643881ba97b68af26340ec'


def sha(raw):return hashlib.sha256(raw).hexdigest()


def expected(base_pin,parent_pin):
    return dict(schema='HMD_F4_NATIVE_ARGV_RECOVERY_V1',proposal_sha256=PROPOSAL,owner_approval=OWNER,
        parent_authority_sha256=base_pin,parent_native_count_sha256=parent_pin,
        failed58_sha256=FAILED,forfeited_attempts=[59],additional_native_pair=[60,61],
        max_native_starts=7,max_matching_starts=4,binding=a.BINDING,prep_token=a.TOKEN,
        probe_token=a.PROBE_TOKEN,worker_token=a.WORKER_TOKEN,prep_caps=a.PREP,
        first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
        manifest_sha256=a.MANIFEST,old_costs_reset=False,market_authority_changed=False)


def validate(value,base_pin,parent_pin):
    want=expected(base_pin,parent_pin)
    f.require(type(value) is dict and set(value)==set(want)|{'source_sha256','shared_prep_sha256'}
        and f.encoded({k:value[k] for k in want})==f.encoded(want),
        'F4ARGV_EXACT_PAIR_NO_BUDGET_CLOCK_PIN_OR_RETRY_RESET')
    for key in ('source_sha256','shared_prep_sha256'):f.digest(value[key])
    return value


def authority(db,*,base_pin=None):
    if base_pin is None:_,base_pin=a.authority(db)
    _,previous=parent.authority(db,base_pin=base_pin)
    f.require(previous==PARENT,'F4ARGV_EXACT_RETAINED_NATIVE_COUNT_PARENT')
    f.require(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone()
        is not None,'F4ARGV_RECOVERY_NOT_ACTIVATED')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    f.require(len(rows)==1,'F4ARGV_ONE_IMMUTABLE_RECOVERY')
    raw,pin=rows[0]
    f.require(type(raw) is str and len(raw.encode())<=16384 and sha(raw.encode())==pin,
        'F4ARGV_RECOVERY_RECORD_HASH')
    return validate(json.loads(raw),base_pin,previous),pin


def install(db,*,proposal_raw,source_sha256,shared_prep_sha256,now_ms):
    f.require(sha(proposal_raw)==PROPOSAL,'F4ARGV_EXACT_APPROVED_CARD')
    with f.transaction(db):
        _,base_pin=a.pending(db,now_ms=now_ms);_,previous=parent.authority(db,base_pin=base_pin)
        f.require(previous==PARENT and not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',
            (TABLE,)).fetchone() and db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall()
            ==[(a.TOKEN,)] and not db.execute('SELECT 1 FROM reservations WHERE token=?',
            (a.WORKER_TOKEN,)).fetchone(),'F4ARGV_SAME_PREP_NO_MARKET_OR_RECOVERY_REPLAY')
        value=validate(dict(expected(base_pin,previous),source_sha256=source_sha256,
            shared_prep_sha256=shared_prep_sha256),base_pin,previous)
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=pin)


def begin():
    from tools.okx_overnight import f4_production18 as p,f4r_context as c
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.authority import exclusive_json
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(29,30))
    f.require(os.getuid()==os.geteuid()==1000 and c.context()['name']==c.GAP_PIN_NAME
        and os.environ.get('PRIMUS_HMD_F4_NATIVE_ARGV_RECOVERY_APPROVED')=='approved'
        and not c.context()['stage'].exists(),'F4ARGV_EXPLICIT_APPROVAL_BEFORE_MARKET')
    raw=p.read(p.REPO/DOC)
    f.require(sha(raw)==PROPOSAL and p.command(['git','show',COMMIT+':'+DOC])==raw,
        'F4ARGV_IMMUTABLE_APPROVED_CARD_BYTES')
    name='tools/okx_overnight/f4gap_argv_authority.py';source=p.read(p.REPO/name)
    f.require(p.command(['git','show','HEAD:'+name])==source,'F4ARGV_COMMITTED_SOURCE')
    starts=list(p.ROOT.glob('native-*-*g/native-start-intent.json'))
    f.require(len(starts)==5 and {v.parent.name for v in starts}==
        set(parent.EVIDENCE[:4])|{'native-58-2g'} and not (p.ROOT/'native-59-1g').exists()
        and len(list(p.ROOT.glob('full-density-*/*/intent.json')))==2,
        'F4ARGV_FIVE_RETAINED_ATTEMPTS_TWO_MATCHINGS_NO59')
    failed=p.read(p.ROOT/'native-58-2g/result.json');v=json.loads(failed)
    f.require(sha(failed)==FAILED and v['status']=='STOP_RETAINED' and v['container_id'] is None
        and v['report'] is None and v['provider_requests']==v['market_worker_starts']==0
        and v['failure']==dict(type='OSError',reason="[Errno 7] Argument list too long: 'sudo'")
        and not (p.ROOT/'native-58-2g/launch.json').exists(),'F4ARGV_EXACT_PRE_EXEC_E2BIG_NO_CONTAINER')
    f.require(not p.command(['sudo','-n','docker','ps','-aq','--filter',
        'name=^/primus-hmd-f4-production18-native-58-2g$']).strip(),'F4ARGV_ACTUAL_DOCKER58_ABSENT')
    with sqlite3.connect((p.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        old,pin=parent.authority(db)
        f.require(pin==PARENT,'F4ARGV_EXACT_PARENT_COUNT')
    for folder in parent.EVIDENCE:
        path=p.ROOT/folder/('result.json' if folder.startswith('native-') else 'terminal.json')
        raw_old=p.read(path,8*1024**2);old_result=json.loads(raw_old)
        f.require(sha(raw_old)==old['previous_evidence'][folder] and old_result['status']=='PASS',
            'F4ARGV_ALL_OLD_TERMINALS_HASHED_UNCHANGED')
        actual=json.loads(p.command(['sudo','-n','docker','inspect',old_result['container_id']]))[0]
        s=actual['State']
        f.require(s['Status']=='exited' and not s['Running'] and not s['OOMKilled']
            and s['ExitCode']==s['Pid']==actual['RestartCount']==0,'F4ARGV_OLD_ACTUAL_CLEAN_TERMINALS')
    shared_raw=p.read(p.ROOT/'shared-prep-reservation.json');shared=json.loads(shared_raw)
    lease=shared['lease']
    with sqlite3.connect((p.activation.RUN/'f4-shared/ledger.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        rows=db.execute("SELECT id,kind,state,reserved FROM reservations WHERE state='PENDING'").fetchall()
    f.require(len(rows)==1 and tuple(rows[0][:3])==(lease['token'],'work','PENDING')
        and json.loads(rows[0][3])==lease['limits'] and shared['original_finite_prep_token']==a.TOKEN
        and all(lease['limits'][k]==a.PREP[k] for k in a.PREP),'F4ARGV_SAME_SINGLE_SHARED_PREP_NO_RESET')
    f.require(sha(p.read(p.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4ARGV_EXACT_ORIGINAL_APPROVED_READ_PIN')
    with sqlite3.connect((p.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,
            isolation_level=None) as db:
        before=f.status(db,binding=a.BINDING,now_ms=int(time.time()*1000))
        result=install(db,proposal_raw=raw,source_sha256=sha(source),shared_prep_sha256=sha(shared_raw),
            now_ms=int(time.time()*1000))
        after=f.status(db,binding=a.BINDING,now_ms=int(time.time()*1000))
        f.require(all(before[k]==after[k] for k in ('charged','pending','per_stage','new_worker_starts')),
            'F4ARGV_NO_DEBIT_START_OR_FINANCIAL_RESERVATION_RESET')
    exclusive_json(p.ROOT/'native-argv-recovery-authority.json',result)
    print(json.dumps(dict(status='NATIVE60_61_SAME_PREP_FAILED58_RETAINED_59_FORFEITED',
        sha256=result['sha256'],provider_requests=0,market_starts=0)))


if __name__=='__main__':begin()
