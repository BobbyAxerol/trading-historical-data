"""Explicit 700 PREP / starts6→7 successor; retain BOTH failed full debits.

No import action, replacement ledger, refund, clock renewal or market grant.
The immutable predecessor remains readable, but cannot authorize another start.
"""
import hashlib
import json
import os
import resource
import sqlite3
import time

from tools.okx_overnight import f4_production18 as packet
from tools.okx_overnight import f4_production18_recovery as old
from tools.okx_overnight import f4_production18_night as night
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight.authority import exclusive_json

TABLE='f4_native_pair700_20261119'
SCHEMA='HMD_F4_EXPLICIT_PAIR700_20261119_V1'
DOC='OKX_F4_OVERNIGHT_NATIVE_PAIR_RECOVERY_PROPOSAL_20261119.md'
PROPOSAL_SHA256='8373aa86ce1c1886641af2743b892da26ba86bb3d02353d4bda58f4cb23415f5'
OWNER='Duyệt gói 700 CPU-giây/5 GiB, hai lượt 6→7; giữ mọi giới hạn khác'
FAILED5='c6b45c32ddad35b279abf5685f7751e57d92dbebf8dbec6de31750ae21f3e507'
TOKEN=hashlib.sha256(b'F4-EXPLICIT-NATIVE-PAIR-700-STARTS6-7-ONCE').hexdigest()
PREP=finite.costs(cpu_millis=700000,read_bytes=5*finite.GIB,output_bytes=128*1024**2)


def sha(raw):return hashlib.sha256(raw).hexdigest()


def present(db):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(TABLE,)).fetchone())


def predecessor(db):
    value=old.authority(db)
    row=db.execute('SELECT stage,kind,state,reserved,actual FROM reservations WHERE token=?',
        (old.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:3])==('F4','PREP','BLOCKED')
        and json.loads(row[3])==json.loads(row[4])==old.PREP,
        'F4_PAIR700_OLD800_FULL_BLOCKED_NO_REFUND')
    return value,db.execute('SELECT sha256 FROM '+old.TABLE).fetchone()[0]


def validate(db,value):
    previous,pin=predecessor(db)
    finite.require(type(value) is dict and value.get('schema')==SCHEMA
        and value.get('owner_answer')==OWNER and value.get('proposal_sha256')==PROPOSAL_SHA256
        and value.get('binding')==previous['binding'] and value.get('old800_sha256')==pin
        and value.get('failed5_result_sha256')==FAILED5 and value.get('parent_token')==old.TOKEN
        and value.get('token')==TOKEN and value.get('prep')==PREP
        and value.get('first_corrective_epoch')==night.FIRST_CORRECTIVE
        and value.get('deadline_epoch')==night.DEADLINE and value.get('max_offline_starts')==7
        and value.get('profiles')==[[6,2],[7,1]] and value.get('old_costs_reset') is False
        and value.get('market_authority_changed') is False,
        'F4_PAIR700_EXACT_OWNER_PREDECESSOR_FAILED5_AND_UNCHANGED_CLOCK')
    finite.digest(value.get('source_sha256'))
    return value


def authority(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4_PAIR700_ONE_IMMUTABLE_RECORD')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and sha(raw.encode())==pin,
        'F4_PAIR700_RECORD_HASH')
    return validate(db,json.loads(raw))


def pending(db,*,now_ms):
    value=authority(db)
    finite.require(night.FIRST_CORRECTIVE*1000<=now_ms<(night.DEADLINE-180)*1000,
        'F4_PAIR700_ORIGINAL_FIXED_NIGHT_CUTOFF')
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:3])==('F4','PREP','PENDING')
        and json.loads(row[3])==PREP,'F4_PAIR700_ONE_ORIGINAL_PENDING_PREP')
    return value


def install(db,*,binding,source_sha256,proposal_raw,failed5_result_sha256,now_ms):
    finite.require(not present(db) and sha(proposal_raw)==PROPOSAL_SHA256
        and failed5_result_sha256==FAILED5
        and night.FIRST_CORRECTIVE*1000<=now_ms<(night.DEADLINE-180)*1000,
        'F4_PAIR700_EXACT_APPROVED_CARD_NO_REPLAY_OR_CLOCK_RESET')
    finite.digest(source_sha256)
    previous,pin=predecessor(db)
    state=finite.status(db,binding=binding,now_ms=now_ms)
    finite.require(binding==previous['binding'] and state['pending']==0
        and state['stop_reason'] is None and state['new_worker_starts']['F4']==0,
        'F4_PAIR700_NO_PENDING_UNKNOWN_OR_MARKET')
    stage=state['per_stage']['F4'];caps=state['effective_stage_caps']['F4']
    finite.require(all(stage[k]+PREP[k]<=v for k,v in zip(
        ('cpu_millis','read_bytes','output_bytes'),caps))
        and all(state['charged'][k]+PREP[k]<=finite.CAPS[k] for k in PREP),
        'F4_PAIR700_FITS_UNCHANGED_STAGE_AND_FINITE_TOTAL')
    finite.reserve(db,binding=binding,token=TOKEN,stage='F4',kind='PREP',
        source_sha=source_sha256,budget=PREP,now_ms=now_ms,temp_peak_bytes=512*1024**2)
    with finite.transaction(db):
        value=validate(db,dict(schema=SCHEMA,owner_answer=OWNER,proposal_sha256=PROPOSAL_SHA256,
            binding=binding,old800_sha256=pin,failed5_result_sha256=failed5_result_sha256,
            parent_token=old.TOKEN,token=TOKEN,prep=PREP,source_sha256=source_sha256,
            first_corrective_epoch=night.FIRST_CORRECTIVE,deadline_epoch=night.DEADLINE,
            max_offline_starts=7,profiles=[[6,2],[7,1]],old_costs_reset=False,
            market_authority_changed=False))
        raw=finite.encoded(value).decode();pin=sha(raw.encode())
        db.execute('CREATE TABLE '+TABLE+'(id INTEGER PRIMARY KEY CHECK(id=1),body TEXT NOT NULL,sha256 TEXT NOT NULL)')
        db.execute('INSERT INTO '+TABLE+' VALUES(1,?,?)',(raw,pin))
        for operation in ('INSERT','UPDATE','DELETE'):
            db.execute('CREATE TRIGGER '+TABLE+'_'+operation.lower()+' BEFORE '+operation+' ON '+TABLE+
                " BEGIN SELECT RAISE(ABORT,'F4_IMMUTABLE_PAIR700_APPROVAL'); END")
    return dict(authority=value,sha256=pin)


def begin():
    resource.setrlimit(resource.RLIMIT_CPU,(20,25))
    finite.require(os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_PAIR700_APPROVED')=='approved',
        'F4_PAIR700_EXPLICIT_OWNER_APPROVAL')
    base=packet.document(packet.ROOT/'authority.json')
    finite.require(base['first_preparation_epoch']==old.original.FIRST
        and base['deadline_epoch']==old.original.DEADLINE and base['token']==packet.TOKEN
        and base['budget']==old.original.PREP,'F4_PAIR700_ORIGINAL_AUTHORITY_UNCHANGED')
    proposal=packet.read(packet.REPO/DOC)
    head=packet.command(['git','rev-parse','HEAD']).decode().strip()
    name='tools/okx_overnight/f4_production19_pair.py';source=packet.read(packet.REPO/name)
    for member in (DOC,name):
        finite.require(packet.command(['git','show',head+':'+member])==packet.read(packet.REPO/member),
            'F4_PAIR700_COMMITTED_SOURCE_AND_APPROVED_PROPOSAL')
    raw=packet.read(packet.ROOT/'native-5-2g/result.json',16*1024**2);failed=json.loads(raw)
    actual=json.loads(packet.command(['sudo','-n','docker','inspect',failed['container_id']]))[0]
    finite.require(sha(raw)==FAILED5 and failed['status']=='STOP_RETAINED'
        and actual['Id']==failed['container_id'] and actual['State']['Status']=='exited'
        and actual['State']['Pid']==0 and actual['State']['ExitCode']==1
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0
        and all(not list(packet.ROOT.glob('native-%d-*/native-start-intent.json'%i)) for i in (6,7))
        and sha(packet.read(packet.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
            ==packet.MANIFEST,'F4_PAIR700_ACTUAL_FAILED5_NO_SUCCESSOR_START_OR_REPIN')
    with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',
            uri=True,isolation_level=None) as db:
        before=finite.status(db,binding=base['binding'],now_ms=int(time.time()*1000))
        predecessor(db)
        whole={k:base['whole_amended_before'][k]+before['charged'][k]
            -base['original_ledger_before']['charged'][k] for k in PREP}
        finite.require(all(whole[k]+PREP[k]<=packet.WHOLE_CAPS[k] for k in PREP),
            'F4_PAIR700_ALL_OLD_WHOLE_F_COSTS_PLUS700_FIT')
        exclusive_json(packet.ROOT/'pair700-intent.json',dict(source_commit=head,source_sha256=sha(source),
            failed5_result_sha256=sha(raw),old_state=before,budget=PREP,deadline_epoch=night.DEADLINE))
        result=install(db,binding=base['binding'],source_sha256=sha(source),proposal_raw=proposal,
            failed5_result_sha256=sha(raw),now_ms=int(time.time()*1000))
        after=finite.status(db,binding=base['binding'],now_ms=int(time.time()*1000))
    exclusive_json(packet.ROOT/'pair700-authority.json',result)
    exclusive_json(packet.ROOT/'pair700-ledger.json',after)
    print(json.dumps(dict(status='PAIR700_RESERVED_BOTH_OLD_PREPS_FULL_BLOCKED',
        sha256=result['sha256'],budget=PREP,deadline_epoch=night.DEADLINE)))


def close_failed():
    """Conservative full closeout only after every started new profile exited."""
    resource.setrlimit(resource.RLIMIT_CPU,(10,15))
    finite.require(os.getuid()==os.geteuid()==1000,'F4_PAIR700_BOBBY_CLOSEOUT')
    pins=[]
    for i in (6,7):
        for intent in packet.ROOT.glob('native-%d-*/native-start-intent.json'%i):
            raw=packet.read(intent.parent/'result.json',16*1024**2);result=json.loads(raw)
            actual=json.loads(packet.command(['sudo','-n','docker','inspect',result['container_id']]))[0]
            finite.require(actual['Id']==result['container_id'] and actual['State']['Status']=='exited'
                and actual['State']['Pid']==0 and not actual['State']['Running'],
                'F4_PAIR700_ALL_STARTED_PROFILES_ACTUALLY_TERMINAL')
            pins.append(sha(raw))
    with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',
            uri=True,isolation_level=None) as db:
        value=authority(db)
        finite.settle(db,binding=value['binding'],token=TOKEN,actual=PREP,
            outcome='BLOCKED',fault='PAIR700_STOP_RETAINED',now_ms=int(time.time()*1000),
            temp_peak_bytes=512*1024**2)
        state=finite.status(db,binding=value['binding'],now_ms=int(time.time()*1000))
    exclusive_json(packet.ROOT/'pair700-blocked-settlement.json',dict(status='FULL700_BLOCKED_RETAINED',
        actual=PREP,native_result_sha256=pins,original_ledger=state))
    print(json.dumps(dict(status='FULL700_BLOCKED_RETAINED',pending=state['pending'])))


if __name__=='__main__':
    import sys
    finite.require(sys.argv[1:] in ([],['close-failed']),'F4_PAIR700_EXACT_MODE')
    close_failed() if sys.argv[1:] else begin()
