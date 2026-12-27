"""Owner-approved additive RM source preparation; never an import-time grant."""
import hashlib
import json

from tools.okx_overnight import f_finish_budget as finite, f4r_authority as r

DOC='OKX_F4_RM_BOUNDED_MODE_COMPLETION_PROPOSAL_20261119.md'
PROPOSAL='12d981fadfe0ed66cc245b0fc3969223e80a3faecd6f653ad8be03539350c73d'
OWNER='Duyệt bạn làm tiếp nhé'
TABLE='f4rm_authority_20261119'
SCHEMA='HMD_F4RM_APPROVED_BOUNDED_MODE_AUTHORITY_V1'
FIRST,DEADLINE,MANIFEST,BINDING=r.FIRST,r.DEADLINE,r.MANIFEST,r.BINDING
TOKEN=hashlib.sha256(b'F4-RM-20261119-BOUNDED-MODE-PREP-ONCE').hexdigest()
WORKER_TOKEN=r.WORKER_TOKEN  # The unconsumed original stage2 generation, not a third.
PREP=finite.costs(cpu_millis=1300000,read_bytes=10*finite.GIB,output_bytes=256*1024**2)
CAPS=finite.costs(cpu_millis=9500000,read_bytes=128*finite.GIB,
    output_bytes=25*finite.GIB//4,requests=4500,response_bytes=3*finite.GIB//2)
COMPLETION='3a61238b64eba4f60432bb74765710d2eaf701562bdcf6d8a7420573215335a9'
ACK='56534d51bb641fb9dbd3eafba24e3ab2314c8544728e8ff88027bd7e22f1f8c6'


def validate(db,value):
    parent,parent_pin=r.authority(db)
    finite.require(type(value) is dict and value.get('schema')==SCHEMA
        and value.get('proposal_sha256')==PROPOSAL and value.get('owner_approval')==OWNER
        and value.get('binding')==BINDING and value.get('parent_authority_sha256')==parent_pin
        and value.get('first_epoch')==FIRST and value.get('deadline_epoch')==DEADLINE
        and value.get('manifest_sha256')==MANIFEST and value.get('inclusive_caps')==CAPS
        and value.get('prep_reservation')==PREP and value.get('max_offline_starts')==13
        and value.get('parent_completion_sha256')==COMPLETION
        and value.get('historical_acknowledgement_sha256')==ACK
        and value.get('old_costs_reset') is False,'F4RM_EXACT_OWNER_ADDITIVE_AUTHORITY')
    finite.digest(value.get('source_sha256'))
    row=db.execute('SELECT stage,kind,state,fault,reserved,actual FROM reservations WHERE token=?',
        (r.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==('F4','PREP','BLOCKED','ONGOING_MODE_COST_NOT_QUALIFIED')
        and json.loads(row[4])==json.loads(row[5])==r.PREP,'F4RM_FULL_OLD_PREP_RETAINED')
    return value


def authority(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4RM_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and r.sha(raw.encode())==pin,
        'F4RM_AUTHORITY_HASH')
    return validate(db,json.loads(raw)),pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(type(proposal_raw) is bytes and r.sha(proposal_raw)==PROPOSAL
        and FIRST*1000<=now_ms<(DEADLINE-180)*1000,'F4RM_CARD_AND_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms)
        finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE type=? AND name=?',
            ('table',TABLE)).fetchone() and not db.execute(
            "SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4RM_NO_PENDING_OR_USED_STAGE2')
        _,parent=r.authority(db)
        value=validate(db,dict(schema=SCHEMA,proposal_sha256=PROPOSAL,owner_approval=OWNER,
            binding=BINDING,parent_authority_sha256=parent,first_epoch=FIRST,deadline_epoch=DEADLINE,
            manifest_sha256=MANIFEST,inclusive_caps=CAPS,prep_reservation=PREP,max_offline_starts=13,
            parent_completion_sha256=COMPLETION,historical_acknowledgement_sha256=ACK,
            source_sha256=source_sha256,old_costs_reset=False))
        pin=r.immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=pin)


def pending(db,*,now_ms):
    value,pin=authority(db)
    finite._meta(db,BINDING,now_ms)
    finite.require(now_ms<(DEADLINE-180)*1000,'F4RM_FIXED_END_NO_RENEWAL')
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:3])==('F4','PREP','PENDING')
        and json.loads(row[3])==PREP,'F4RM_ONLY_ORIGINAL_PENDING_PREP')
    return value,pin
