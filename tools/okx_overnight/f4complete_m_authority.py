"""Owner-approved additive measurement correction; no new financial hold."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4complete_authority as parent,f_finish_budget as finite

DOC='OKX_F4_COMPLETE_MEASUREMENT_CORRECTION_PROPOSAL_20261119.md'
CARD_COMMIT='5c6fc6c'
PROPOSAL='b137ef92cc5fea84d89de31f05d55e1ae35f792873cedd933ed7138cc7989a58'
OWNER='Duyệt và bạn làm tiếp nhs'
TABLE='f4complete_m_authority_20261119'
FIRST,PREP_END,DEADLINE=parent.FIRST,1795084200,parent.DEADLINE
TOKEN,WORKER_TOKEN,MANIFEST,BINDING=parent.TOKEN,parent.WORKER_TOKEN,parent.MANIFEST,parent.BINDING
PREP,NEW,CAPS,RETAINED,STAGE_CAP,PROFILES=parent.PREP,parent.NEW,parent.CAPS,parent.RETAINED,parent.STAGE_CAP,parent.PROFILES
MIB,GIB=1024**2,1024**3
PRIOR_PINS={
    'native-20-2g/result.json':'166b56693751dc8852c42e8bb82dea2c37ce9974348d75e986ceb26a49fd4807',
    'native-21-1g/result.json':'977826b458f023c643c28072377aa5f1d16035a3cf98ad25bb3a70239efc22ac',
    'whole-mode-measurement/result.json':'ccc773670f3f6f2cb4f09c609d78b47cbcb1d29fd29ba788981e9f8b4cb70323',
    'whole-mode-measurement/actual-unit.txt':'fd2c80c3583ed4849b28a0139339dd9400b8c35d2c3beae9ba981d4f56137ef5'}
INDEX=dict(path='crypto/okx/ohlcv/dataset=okx_daily_universe_v1/snapshot=20261114N2v1/index.sqlite',
    sha256='f2b87145d0b46eabe03fd80fb47e099b0990bc959415272c8629c435793243a4',bytes=135770112,
    dev=2048,ino=29497397,mtime_ns=1794595785010648508,ctime_ns=1794980859083690984)


def expected(parent_pin):
    return dict(schema='HMD_F4COMPLETE_M_ADDITIVE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,parent_authority_sha256=parent_pin,first_epoch=FIRST,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,prep_reservation=PREP,
        max_offline_starts=23,allowed_native_pairs=[[18,19],[20,21],[22,23]],actual_native_starts_max=5,
        measurement_starts_max=2,measurement_cpu_seconds=400,measurement_read_bytes=12*GIB,
        measurement_output_bytes=192*MIB,native_parent_output_bytes=8*MIB,
        retained_evidence=PRIOR_PINS,daily_index=INDEX,old_costs_reset=False,market_authority_changed=False)


def authority(db):
    _,pin=parent.authority(db)
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4COMPLETE_M_ONE_ADDITIVE_AUTHORITY')
    raw,digest=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and
        hashlib.sha256(raw.encode()).hexdigest()==digest,'F4COMPLETE_M_AUTHORITY_HASH')
    value=json.loads(raw);want=expected(pin)
    finite.require(set(value)==set(want)|{'source_sha256'} and
        all(value.get(k)==v for k,v in want.items()),'F4COMPLETE_M_EXACT_APPROVED_CARD')
    finite.digest(value['source_sha256']);return value,digest


def pending(db,*,now_ms):
    value,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4COMPLETE_M_SAME_PENDING_HOLD_FIXED_EXTENDED_PREP')
    return value,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4COMPLETE_M_APPROVED_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        finite.require(row is not None and tuple(row[:3])==('F4','PREP','PENDING')
            and json.loads(row[3])==PREP and db.execute(
                "SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4COMPLETE_M_NO_NEW_HOLD_NO_MARKET_RETRY')
        finite.digest(source_sha256)
        value=dict(expected(pin),source_sha256=source_sha256)
        digest=parent.parent.rm.r.immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=digest)


def retained(root):
    for name,pin in PRIOR_PINS.items():
        raw=(root/name).read_bytes()
        finite.require(len(raw)<=4*MIB and hashlib.sha256(raw).hexdigest()==pin,
            'F4COMPLETE_M_IMMUTABLE_OLD_MEASUREMENT_AND_NATIVE_RESULTS')
    for name in ('native-20-2g','native-21-1g'):
        result=json.loads((root/name/'result.json').read_bytes())
        finite.require(result['status']=='PASS' and result['failure'] is None,
            'F4COMPLETE_M_PRIOR_PASS_NOT_RELABELLED')
    failed=json.loads((root/'whole-mode-measurement/result.json').read_bytes())
    finite.require(failed['status']=='STOP_RETAINED' and failed['provider_requests']==0
        and failed['manifest_changed'] is False,'F4COMPLETE_M_ACTUAL_FAILED_MEASUREMENT_RETAINED')


def index_identity(storage):
    info=(storage/INDEX['path']).stat(follow_symlinks=False)
    finite.require((info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)==
        tuple(INDEX[k] for k in ('dev','ino','bytes','mtime_ns','ctime_ns')),
        'F4COMPLETE_M_EXACT_UNCHANGED_DAILY_INDEX')


def begin():
    from tools.okx_overnight import f_finish_activation as activation
    from tools.okx_overnight.authority import exclusive_json
    root=activation.RUN/'f4complete-20261119-v1'
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO
        and os.environ.get('PRIMUS_HMD_F4COMPLETE_M_APPROVED')=='approved','F4COMPLETE_M_EXPLICIT_APPROVAL')
    raw=(activation.REPO/DOC).read_bytes()
    finite.require(raw==subprocess.check_output(['git','show',CARD_COMMIT+':'+DOC]),
        'F4COMPLETE_M_ORIGINAL_APPROVED_CARD_COMMIT')
    source=(activation.REPO/'tools/okx_overnight/f4complete_m_authority.py').read_bytes()
    finite.require(source==subprocess.check_output(['git','show','HEAD:tools/okx_overnight/f4complete_m_authority.py']),
        'F4COMPLETE_M_SOURCE_COMMITTED')
    retained(root);index_identity(activation.PHYSICAL/'storage')
    finite.require(not (activation.RUN/'f4-stage-2').exists(),'F4COMPLETE_M_UNUSED_STAGE2')
    with sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        stamp=int(time.time()*1000);before=finite.status(db,binding=BINDING,now_ms=stamp)
        result=install(db,proposal_raw=raw,source_sha256=hashlib.sha256(source).hexdigest(),now_ms=stamp)
        after=finite.status(db,binding=BINDING,now_ms=stamp)
        finite.require(before==after,'F4COMPLETE_M_NO_ACCOUNTING_OR_POLICY_MUTATION')
    exclusive_json(root/'measurement-correction-authority.json',result)
    print(json.dumps(dict(status='F4COMPLETE_M_ADDITIVE_AUTHORITY_SAME_HOLD',sha256=result['sha256'],
        prep_end_epoch=PREP_END,provider_requests=0)))


if __name__=='__main__':begin()
