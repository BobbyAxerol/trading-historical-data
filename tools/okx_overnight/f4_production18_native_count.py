"""Owner's count-only amendment in the SAME original pending F4 PREP.

No import-time writes or new reservation. The original max3 approval remains
immutable; this additive record authorizes only corrected offline starts3/4.
"""
import hashlib
import json
import os
import resource
import sqlite3
import time

from tools.okx_overnight import f4_production18 as packet
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_amendment as original
from tools.okx_overnight.authority import exclusive_json

TABLE='f4_native_count_amendment_20261118'
SCHEMA='HMD_F4_NATIVE_COUNT_ONLY_APPROVAL_20261118_V1'
DOC='OKX_F4_NATIVE_PREFLIGHT_CORRECTION_PROPOSAL_20261118.md'
PROPOSAL_SHA256='ff49c9ab931691cdb9f3b0002558308937b7fd40e97d2b16b366ffc9132a59ca'
OWNER='Duyệt riêng tổng 4 lượt offline, giữ mọi giới hạn khác'


def sha(raw):return hashlib.sha256(raw).hexdigest()


def validate(db,value):
    meta=db.execute('SELECT binding,policy FROM meta WHERE id=1').fetchone()
    old=db.execute('SELECT sha256 FROM '+original.TABLE+' WHERE id=1').fetchone()
    finite.require(type(value) is dict and value.get('schema')==SCHEMA
        and value.get('proposal_sha256')==PROPOSAL_SHA256 and value.get('owner_answer')==OWNER
        and meta is not None and tuple(meta)==(value.get('binding'),finite.policy_sha())
        and old is not None and old[0]==value.get('original_amendment_sha256')
        and value.get('parent_token')==packet.TOKEN
        and value.get('first_epoch')==original.FIRST and value.get('deadline_epoch')==original.DEADLINE
        and value.get('prep_budget')==original.PREP
        and value.get('old_max_offline_starts')==3 and value.get('max_offline_starts')==4
        and value.get('old_costs_reset') is False and value.get('market_authority_changed') is False,
        'F4_NATIVE_COUNT_EXACT_COUNT_ONLY_ORIGINAL_AUTHORITY')
    finite.digest(value.get('source_sha256'))
    pins=value.get('previous_results_sha256')
    finite.require(type(pins) is list and len(pins)==2,'F4_NATIVE_COUNT_RETAIN_BOTH_ORIGINAL_RESULTS')
    for pin in pins:finite.digest(pin)
    finite.require(finite.effective_stages(db)['F4']==original.STAGE_CAP,
        'F4_NATIVE_COUNT_ORIGINAL_STAGE_CAPS_UNCHANGED')
    return value


def effective_max(db):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(TABLE,)).fetchone():
        return 3
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4_NATIVE_COUNT_ONE_ADDITIVE_RECORD')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and sha(raw.encode())==pin,
        'F4_NATIVE_COUNT_RECORD_HASH')
    maximum=validate(db,json.loads(raw))['max_offline_starts']
    from tools.okx_overnight import f4_production19_pair as pair
    if pair.present(db):
        return pair.pending(db,now_ms=int(time.time()*1000))['max_offline_starts']
    from tools.okx_overnight import f4_production18_recovery as recovery
    if recovery.present(db):
        recovery.pending(db,now_ms=int(time.time()*1000))
        return recovery.authority(db)['max_offline_starts']
    return maximum


def install(db,*,binding,source_sha256,proposal_raw,previous_results_sha256,now_ms):
    finite.require(sha(proposal_raw)==PROPOSAL_SHA256
        and original.FIRST*1000<=now_ms<(original.DEADLINE-180)*1000,
        'F4_NATIVE_COUNT_EXACT_APPROVED_CARD_AND_OLD_CLOCK')
    with finite.transaction(db):
        finite.require(effective_max(db)==3,'F4_NATIVE_COUNT_NO_SECOND_EXTENSION')
        meta=finite._meta(db,binding,now_ms)
        pending=db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]
        starts=db.execute("SELECT count(*) FROM reservations WHERE stage='F4' AND kind='WORKER'").fetchone()[0]
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',
            (packet.TOKEN,)).fetchone()
        finite.require(pending==1 and meta[5] is None
            and starts==0 and row is not None
            and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==original.PREP,
            'F4_NATIVE_COUNT_SAME_PENDING_PREP_NOT_NEW_WORK')
        value=validate(db,dict(schema=SCHEMA,proposal_sha256=PROPOSAL_SHA256,owner_answer=OWNER,
            binding=binding,parent_token=packet.TOKEN,source_sha256=source_sha256,
            first_epoch=original.FIRST,deadline_epoch=original.DEADLINE,prep_budget=original.PREP,
            old_max_offline_starts=3,max_offline_starts=4,
            original_amendment_sha256=db.execute('SELECT sha256 FROM '+original.TABLE).fetchone()[0],
            previous_results_sha256=previous_results_sha256,old_costs_reset=False,market_authority_changed=False))
        raw=finite.encoded(value).decode();pin=sha(raw.encode())
        db.execute('CREATE TABLE '+TABLE+'(id INTEGER PRIMARY KEY CHECK(id=1),body TEXT NOT NULL,sha256 TEXT NOT NULL)')
        db.execute('INSERT INTO '+TABLE+' VALUES(1,?,?)',(raw,pin))
        for operation in ('INSERT','UPDATE','DELETE'):
            db.execute('CREATE TRIGGER '+TABLE+'_'+operation.lower()+' BEFORE '+operation+' ON '+TABLE+
                " BEGIN SELECT RAISE(ABORT,'F4_IMMUTABLE_NATIVE_COUNT_APPROVAL'); END")
    return dict(authority=value,sha256=pin)


def maximum():
    from tools.okx_overnight import f4r_context
    if packet.CONTEXT and packet.CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        a=f4r_context.authority_module(packet.CONTEXT['name'])
        with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
            a.pending(db,now_ms=int(time.time()*1000))
        return (141 if packet.CONTEXT['name']==f4r_context.METADATA_NAME else
            143 if packet.CONTEXT['name']==f4r_context.METADATA_CORRECTED_NAME else
            147 if packet.CONTEXT['name']==f4r_context.REENTRY_NAME else
            145 if packet.CONTEXT['name']==f4r_context.CLOSEOUT_28_NAME else
            139 if packet.CONTEXT['name']==f4r_context.DISK_NAME else
            137 if packet.CONTEXT['name']==f4r_context.EXACT_NAME else
            135 if packet.CONTEXT['name'] in f4r_context.CPU_REPAIR_CONTEXTS else
            133 if packet.CONTEXT['name'] in f4r_context.CPU_CONTEXTS else
            131 if packet.CONTEXT['name']==f4r_context.MIRROR_NAME else
            129 if packet.CONTEXT['name']==f4r_context.FASTPATH_NAME else
            127 if packet.CONTEXT['name']==f4r_context.DATED_RECOVERY_NAME else
            125 if packet.CONTEXT['name']==f4r_context.DATED_NAME else
            123 if packet.CONTEXT['name'] in f4r_context.CACHE_CONTEXTS else
            121 if packet.CONTEXT['name']==f4r_context.UTC_NAME else
            119 if packet.CONTEXT['name']==f4r_context.REPLACEMENT_NAME else
            117 if packet.CONTEXT['name']==f4r_context.BINDING_NAME else
            115 if packet.CONTEXT['name']==f4r_context.SINGLE_CORRECTED_NAME else
            113 if packet.CONTEXT['name']==f4r_context.SINGLE_NAME else
            111 if packet.CONTEXT['name']==f4r_context.WINDOW_CORRECTED_NAME else
            109 if packet.CONTEXT['name']==f4r_context.WINDOW_NAME else
            107 if packet.CONTEXT['name'] in f4r_context.REWINDOW_CONTEXTS else
            103 if packet.CONTEXT['name']==f4r_context.PRODUCER_NAME else
            101 if packet.CONTEXT['name']==f4r_context.CACHED_NAME else
            99 if packet.CONTEXT['name']==f4r_context.CLOSEOUT_NAME else
            97 if packet.CONTEXT['name']==f4r_context.HOLD_JOIN_NAME else
            95 if packet.CONTEXT['name'] in f4r_context.CLOCK_CONTEXTS else
            91 if packet.CONTEXT['name']==f4r_context.PINJOIN_NAME else
            89 if packet.CONTEXT['name']==f4r_context.COMMISSION_REQUAL_NAME else 87)
    if packet.CONTEXT and packet.CONTEXT['name'] in f4r_context.OFFLINE_CONTEXTS:
        f4guard_authority=f4r_context.authority_module(packet.CONTEXT['name'])
        with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
            f4guard_authority.pending(db,now_ms=int(time.time()*1000))
        return (83 if packet.CONTEXT['name']==f4r_context.UNION_CORRECTED_NAME else
            81 if packet.CONTEXT['name']==f4r_context.UNION_NAME else
            79 if packet.CONTEXT['name']==f4r_context.COST_NAME else
            77 if packet.CONTEXT['name']==f4r_context.VERIFIED_V2_NAME else
            71 if packet.CONTEXT['name']==f4r_context.NAME_NAME else
            69 if packet.CONTEXT['name']==f4r_context.ACK_NAME else 67)
    if packet.CONTEXT and packet.CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
        with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
            if packet.CONTEXT['name']==f4r_context.FIT_NAME:
                from tools.okx_overnight import f4fit_authority
                f4fit_authority.pending(db,now_ms=int(time.time()*1000))
                return 63
            from tools.okx_overnight import f4gap_authority
            f4gap_authority.pending(db,now_ms=int(time.time()*1000))
            if packet.CONTEXT['name']==f4r_context.GAP_ARGV_NAME:
                from tools.okx_overnight import f4gap_argv_authority
                f4gap_argv_authority.authority(db)
                return 61
            if packet.CONTEXT['name']==f4r_context.GAP_PIN_NAME:
                from tools.okx_overnight import f4gap_native_final
                f4gap_native_final.authority(db)
                return 59
        return 57
    with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        if packet.CONTEXT:
            from tools.okx_overnight import f4r_context
            recovery=f4r_context.authority_module(packet.CONTEXT['name'])
            value,_=recovery.authority(db)
            return value['max_offline_starts']
        return effective_max(db)


def begin():
    resource.setrlimit(resource.RLIMIT_CPU,(20,25))
    finite.require(os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_F4_OFFLINE4_APPROVED')=='approved',
        'F4_NATIVE_COUNT_EXPLICIT_OWNER_APPROVAL_REQUIRED')
    authority,before=packet.authority();raw=packet.read(packet.REPO/DOC)
    finite.require(sha(raw)==PROPOSAL_SHA256
        and packet.command(['git','show','7cc3df1:'+DOC])==raw,
        'F4_NATIVE_COUNT_IMMUTABLE_APPROVED_PROPOSAL')
    head=packet.command(['git','rev-parse','HEAD']).decode().strip()
    name='tools/okx_overnight/f4_production18_native_count.py'
    source=packet.read(packet.REPO/name)
    finite.require(packet.command(['git','show',head+':'+name])==source,
        'F4_NATIVE_COUNT_COMMITTED_IMPLEMENTATION')
    pins=[]
    for folder,status in (('native-1-2g','STOP_RETAINED'),('native-2-2g','PASS')):
        old=packet.read(packet.ROOT/folder/'result.json',16*1024**2);value=json.loads(old)
        finite.require(value['status']==status,'F4_NATIVE_COUNT_ORIGINAL_ACTUAL_RESULTS_RETAINED')
        actual=json.loads(packet.command(['sudo','-n','docker','inspect',value['container_id']]))[0]
        finite.require(actual['State']['Status']=='exited' and not actual['State']['Running']
            and not actual['State']['OOMKilled'] and actual['RestartCount']==0,
            'F4_NATIVE_COUNT_BOTH_PREVIOUS_NATIVE_CONTAINERS_ACTUALLY_TERMINAL')
        pins.append(sha(old))
    with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,
            isolation_level=None) as db:
        result=install(db,binding=authority['binding'],source_sha256=sha(source),
            proposal_raw=raw,previous_results_sha256=pins,now_ms=int(time.time()*1000))
        after=finite.status(db,binding=authority['binding'],now_ms=int(time.time()*1000))
        finite.require(all(after[k]==before[k] for k in ('charged','per_stage','pending','new_worker_starts')),
            'F4_NATIVE_COUNT_NO_COST_OR_START_RESET')
    exclusive_json(packet.ROOT/'offline-count-only-amendment.json',result)
    print(json.dumps(dict(status='OFFLINE_COUNT4_ORIGINAL_PREP_NO_NEW_BUDGET',sha256=result['sha256'],
        deadline_epoch=original.DEADLINE,market_starts=after['new_worker_starts']['F4'])))


if __name__=='__main__':begin()
