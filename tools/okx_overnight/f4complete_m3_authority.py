"""Exact M3 grant: retain original PREP, append ONE separately funded hold."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

from tools.okx_overnight import f4complete_m2_authority as parent,f_finish_budget as finite

DOC='OKX_F4_COMPLETE_M3_TERMINAL_PROPOSAL_20261119.md'
CARD_COMMIT='1eaf1fd'
PROPOSAL='1ff6a8cd33de0b14dfc493bbe3a1d3299c68f1b81e2f56714b48b33a676559e8'
OWNER='Duyệt, bạn làm tiếp nhé'
TABLE='f4complete_m3_authority_20261119'
FIRST,PREP_END,DEADLINE=parent.FIRST,1795091400,parent.DEADLINE
TOKEN,WORKER_TOKEN,MANIFEST,BINDING=parent.TOKEN,parent.WORKER_TOKEN,parent.MANIFEST,parent.BINDING
EXTRA_TOKEN=hashlib.sha256(b'F4-COMPLETE-M3-20261119-ADDITIVE-PREP-ONCE').hexdigest()
MIB,GIB=1024**2,1024**3
EXTRA=finite.costs(cpu_millis=500000,read_bytes=12*GIB,output_bytes=256*MIB)
PREP={k:parent.PREP[k]+EXTRA[k] for k in EXTRA}
NEW,CAPS,RETAINED,STAGE_CAP,PROFILES=parent.NEW,parent.CAPS,parent.RETAINED,parent.STAGE_CAP,parent.PROFILES
INDEX=parent.INDEX
PRIOR_PINS={
    'native-24-2g/result.json':'5d7f72c8c8bd53a4495d75274d1b88eebbcb501ad438ac9fe174b01643495064',
    'native-25-1g/result.json':'0aece74a704995e9f44dc623237985d8094c5e8fad6847f43a9c7f76f4f79c64',
    'whole-mode-measurement-m1/result.json':'325ea7255185a28ccfa6685d76e99c7194379d286b8d31ee99777be511d8e184',
    'whole-mode-measurement-m1/actual-unit.txt':'62bae7f7f946e4aecccbd9e5338dea30daae5d91d3e66975ed280b29f4345d70'}
OLD_UNIT='primus-hmd-okx-f4complete-measure-m1-20261119.service'
OLD_INVOCATION='fc0490483866428f97f75b69ce0c424e'
OLD_MANAGER_CPU=44010490000


def expected(parent_pin):
    return dict(schema='HMD_F4COMPLETE_M3_ADDITIVE_HOLD_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,parent_authority_sha256=parent_pin,first_epoch=FIRST,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,prep_reservation=PREP,
        original_prep_token=TOKEN,original_prep_reservation=parent.PREP,
        extra_prep_token=EXTRA_TOKEN,extra_prep_reservation=EXTRA,max_offline_starts=27,
        allowed_native_pairs=[[18,19],[20,21],[22,23],[24,25],[26,27]],actual_native_starts_max=9,
        measurement_starts_max=3,measurement_cpu_seconds=150,measurement_read_bytes=8*GIB,
        measurement_output_bytes=192*MIB,native_parent_output_bytes=8*MIB,
        retained_evidence=PRIOR_PINS,prior_manager_unit=OLD_UNIT,prior_invocation=OLD_INVOCATION,
        prior_manager_cpu_nsec=OLD_MANAGER_CPU,old_costs_reset=False,market_authority_changed=False)


def authority(db):
    _,pin=parent.authority(db);rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4COMPLETE_M3_ONE_AUTHORITY')
    raw,digest=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and
        hashlib.sha256(raw.encode()).hexdigest()==digest,'F4COMPLETE_M3_RECORD_HASH')
    value=json.loads(raw);want=expected(pin)
    finite.require(set(value)==set(want)|{'source_sha256'} and all(value.get(k)==v for k,v in want.items()),
        'F4COMPLETE_M3_EXACT_OWNER_CARD')
    finite.digest(value['source_sha256']);return value,digest


def pending(db,*,now_ms):
    value,pin=authority(db);finite._meta(db,BINDING,now_ms)
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000,'F4COMPLETE_M3_FIXED_PREP_END')
    for token,budget in prep_holds():
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(token,)).fetchone()
        finite.require(row is not None and tuple(row[:3])==('F4','PREP','PENDING')
            and json.loads(row[3])==budget,'F4COMPLETE_M3_BOTH_ORIGINAL_AND_EXTRA_HOLDS')
    return value,pin


def prep_holds():return ((TOKEN,parent.PREP),(EXTRA_TOKEN,EXTRA))


def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if token!=EXTRA_TOKEN or (stage,kind)!=('F4','PREP') or budget!=EXTRA:return False
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name=?",(TABLE,)).fetchone():return False
    value,_=authority(db)
    rows=db.execute("SELECT token,stage,kind,reserved FROM reservations WHERE state='PENDING'").fetchall()
    return (source_sha==value['source_sha256'] and FIRST*1000<=now_ms<(PREP_END-180)*1000
        and len(rows)==1 and tuple(rows[0][:3])==(TOKEN,'F4','PREP')
        and json.loads(rows[0][3])==parent.PREP)


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4COMPLETE_M3_CARD_AND_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        finite.require(row is not None and tuple(row[:3])==('F4','PREP','PENDING')
            and json.loads(row[3])==parent.PREP and db.execute(
                "SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==1
            and not db.execute('SELECT 1 FROM reservations WHERE token IN (?,?)',
                (EXTRA_TOKEN,WORKER_TOKEN)).fetchone(),'F4COMPLETE_M3_NO_HOLD_REWRITE_NO_MARKET_RETRY')
        finite.digest(source_sha256);value=dict(expected(pin),source_sha256=source_sha256)
        digest=parent.parent.parent.parent.rm.r.immutable_record(db,TABLE,value)
    # Standard original reserve API owns limits/costs; no SQL cost rewrite.
    finite.reserve(db,binding=BINDING,token=EXTRA_TOKEN,stage='F4',kind='PREP',source_sha=source_sha256,
        budget=EXTRA,now_ms=now_ms,temp_peak_bytes=512*MIB)
    pending(db,now_ms=now_ms);return dict(authority=value,sha256=digest)


def checked_old_journal(rows):
    finite.require(type(rows) is list and 0<len(rows)<=32,'F4COMPLETE_M3_BOUNDED_PID1_JOURNAL')
    records=[v for v in rows if v.get('_PID')=='1' and v.get('_UID')=='0'
        and v.get('UNIT')==OLD_UNIT and v.get('INVOCATION_ID')==OLD_INVOCATION]
    cpu=[v for v in records if v.get('CPU_USAGE_NSEC')==str(OLD_MANAGER_CPU)]
    finite.require(len(cpu)==1 and any(v.get('MESSAGE_ID')=='7ad2d189f7e94e70a38c781354912448'
        for v in records),'F4COMPLETE_M3_REAL_PREDECESSOR_TERMINAL_COST')
    finite.require({v.get('_BOOT_ID') for v in records}=={'256e89c6ea8a4619bcf852181dd05cd5'},
        'F4COMPLETE_M3_EXACT_PREDECESSOR_BOOT')
    return OLD_MANAGER_CPU


def retained(root):
    parent.retained(root)
    for name,pin in PRIOR_PINS.items():
        raw=(root/name).read_bytes()
        finite.require(len(raw)<=4*MIB and hashlib.sha256(raw).hexdigest()==pin,
            'F4COMPLETE_M3_RETAIN_PASS_AND_PARENT_STOP')
    finite.require(not (root/'whole-mode-measurement-m1/terminal.json').exists(),
        'F4COMPLETE_M3_NO_RETROACTIVE_TERMINAL_PASS')
    return checked_old_journal(json.loads((root/'m3-predecessor-journal.json').read_bytes()))


def begin():
    from tools.okx_overnight import f_finish_activation as activation
    from tools.okx_overnight.authority import exclusive_json
    from tools.okx_overnight.f4complete_measurement_budget import preflight_m3
    root=activation.RUN/'f4complete-20261119-v1'
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd()==activation.REPO and
        os.environ.get('PRIMUS_HMD_F4COMPLETE_M3_APPROVED')=='approved','F4COMPLETE_M3_EXPLICIT_APPROVAL')
    raw=(activation.REPO/DOC).read_bytes()
    finite.require(raw==subprocess.check_output(['git','show',CARD_COMMIT+':'+DOC]),
        'F4COMPLETE_M3_IMMUTABLE_APPROVED_CARD')
    source_path='tools/okx_overnight/f4complete_m3_authority.py';source=(activation.REPO/source_path).read_bytes()
    finite.require(source==subprocess.check_output(['git','show','HEAD:'+source_path]),
        'F4COMPLETE_M3_SOURCE_ALREADY_COMMITTED')
    finite.require(not (activation.RUN/'f4-stage-2').exists() and
        not (root/'whole-mode-measurement-m2').exists(),'F4COMPLETE_M3_NO_ADOPTED_NEW_WORK')
    activation.host()
    journal=subprocess.check_output(['sudo','-n','journalctl','-u',OLD_UNIT,'-o','json','--no-pager',
        '--since','2026-11-19 09:35:00 UTC','--until','2026-11-19 09:39:00 UTC'],timeout=20)
    finite.require(0<len(journal)<=128*1024,'F4COMPLETE_M3_JOURNAL_BYTE_CAP')
    rows=[json.loads(line) for line in journal.splitlines()];checked_old_journal(rows)
    exclusive_json(root/'m3-predecessor-journal.json',rows)
    screened=preflight_m3(root,activation.PHYSICAL/'storage',before_native=True)
    with sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        result=install(db,proposal_raw=raw,source_sha256=hashlib.sha256(source).hexdigest(),now_ms=int(time.time()*1000))
    exclusive_json(root/'m3-authority.json',result);exclusive_json(root/'m3-necessary-preflight.json',screened)
    print(json.dumps(dict(status='M3_ONE_ADDITIVE_PREP_RESERVED_NO_MARKET',sha256=result['sha256'],screen=screened)))


if __name__=='__main__':begin()
