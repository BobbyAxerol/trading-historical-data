"""Approved M2: additive start rights, smaller measurement, SAME financial hold."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4complete_m_authority as parent,f_finish_budget as finite

DOC='OKX_F4_COMPLETE_M2_ARITHMETIC_PROPOSAL_20261119.md'
CARD_COMMIT='2d4a2f8'
PROPOSAL='11a399a96bb9300f935df695bf3c301c7de3d931e703ddeed3f0de4495429949'
OWNER='Duyệt nhé, bạn làm tiếp cho xong luôn đi'
TABLE='f4complete_m2_authority_20261119'
FIRST,PREP_END,DEADLINE=parent.FIRST,parent.PREP_END,parent.DEADLINE
TOKEN,WORKER_TOKEN,MANIFEST,BINDING=parent.TOKEN,parent.WORKER_TOKEN,parent.MANIFEST,parent.BINDING
PREP,NEW,CAPS,RETAINED,STAGE_CAP,PROFILES=parent.PREP,parent.NEW,parent.CAPS,parent.RETAINED,parent.STAGE_CAP,parent.PROFILES
MIB,GIB=1024**2,1024**3
INDEX=parent.INDEX
PRIOR_PINS={
    'native-22-2g/result.json':'24bd8d1f9f69bd7c1e3cb9b52a6f9b626805079c4a4c01ec193846713bf70ef7',
    'native-23-1g/result.json':'f356d922467bb9896ed95afde773afc7688f2613f84b0e10144570bac6352653'}


def expected(parent_pin):
    return dict(schema='HMD_F4COMPLETE_M2_ADDITIVE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,parent_authority_sha256=parent_pin,first_epoch=FIRST,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,prep_reservation=PREP,
        max_offline_starts=25,allowed_native_pairs=[[18,19],[20,21],[22,23],[24,25]],actual_native_starts_max=7,
        measurement_starts_max=2,measurement_cpu_seconds=150,measurement_read_bytes=8*GIB,
        measurement_output_bytes=192*MIB,native_parent_output_bytes=8*MIB,retained_evidence=PRIOR_PINS,
        prior_preflight_stop=dict(reason='F4COMPLETE_M_OLD_AND_MAX_NEW_PREP_DOES_NOT_FIT',
            model_read_bytes=26244342318,cap_read_bytes=25769803776,measurement_unit_started=False),
        daily_index=INDEX,old_costs_reset=False,market_authority_changed=False)


def authority(db):
    _,pin=parent.authority(db);rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4COMPLETE_M2_ONE_ADDITIVE_AUTHORITY')
    raw,digest=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and
        hashlib.sha256(raw.encode()).hexdigest()==digest,'F4COMPLETE_M2_AUTHORITY_HASH')
    value=json.loads(raw);want=expected(pin)
    finite.require(set(value)==set(want)|{'source_sha256'} and all(value.get(k)==v for k,v in want.items()),
        'F4COMPLETE_M2_EXACT_APPROVED_CARD')
    finite.digest(value['source_sha256']);return value,digest


def pending(db,*,now_ms):
    value,pin=authority(db);parent.pending(db,now_ms=now_ms);return value,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4COMPLETE_M2_APPROVED_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        _,pin=parent.pending(db,now_ms=now_ms)
        finite.require(db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4COMPLETE_M2_NO_NEW_HOLD_NO_MARKET_RETRY')
        finite.digest(source_sha256);value=dict(expected(pin),source_sha256=source_sha256)
        digest=parent.parent.parent.rm.r.immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=digest)


def retained(root):
    parent.retained(root)
    for name,pin in PRIOR_PINS.items():
        raw=(root/name).read_bytes()
        finite.require(len(raw)<=4*MIB and hashlib.sha256(raw).hexdigest()==pin,
            'F4COMPLETE_M2_RETAIN_BOTH_M_NATIVE_PASSES')
        value=json.loads(raw)
        finite.require(value['status']=='PASS' and value['failure'] is None,
            'F4COMPLETE_M2_NO_PASS_RELABEL')


def begin():
    from tools.okx_overnight import f_finish_activation as activation
    from tools.okx_overnight.authority import exclusive_json
    from tools.okx_overnight.f4complete_measurement_budget import preflight_m2
    root=activation.RUN/'f4complete-20261119-v1'
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO
        and os.environ.get('PRIMUS_HMD_F4COMPLETE_M2_APPROVED')=='approved','F4COMPLETE_M2_EXPLICIT_APPROVAL')
    raw=(activation.REPO/DOC).read_bytes()
    finite.require(raw==subprocess.check_output(['git','show',CARD_COMMIT+':'+DOC]),
        'F4COMPLETE_M2_ORIGINAL_APPROVED_CARD_COMMIT')
    path='tools/okx_overnight/f4complete_m2_authority.py';source=(activation.REPO/path).read_bytes()
    finite.require(source==subprocess.check_output(['git','show','HEAD:'+path]),'F4COMPLETE_M2_COMMITTED_SOURCE')
    finite.require(not (activation.RUN/'f4-stage-2').exists()
        and not (root/'whole-mode-measurement-m1').exists(),'F4COMPLETE_M2_UNUSED_MARKET_AND_MEASUREMENT')
    unit=subprocess.check_output(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4complete-measure-m1-20261119.service','-pLoadState'],timeout=20)
    finite.require(unit.strip()==b'LoadState=not-found','F4COMPLETE_M2_NO_ADOPTED_MEASUREMENT_UNIT')
    screened=preflight_m2(root,activation.PHYSICAL/'storage',before_native=True)
    with sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        stamp=int(time.time()*1000);before=finite.status(db,binding=BINDING,now_ms=stamp)
        result=install(db,proposal_raw=raw,source_sha256=hashlib.sha256(source).hexdigest(),now_ms=stamp)
        finite.require(before==finite.status(db,binding=BINDING,now_ms=stamp),
            'F4COMPLETE_M2_NO_ACCOUNTING_MUTATION')
    exclusive_json(root/'m2-authority.json',result);exclusive_json(root/'m2-necessary-preflight.json',screened)
    print(json.dumps(dict(status='F4COMPLETE_M2_ADDITIVE_SAME_PREP',sha256=result['sha256'],screen=screened)))


if __name__=='__main__':begin()
