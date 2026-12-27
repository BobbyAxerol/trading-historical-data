"""Exact owner-approved matching name isolation; offline PREP only, never market."""
import hashlib
import json
from tools.okx_overnight import f4ack_authority as parent, f_finish_budget as finite

DOC='OKX_F4_MATCHING_NAME_ISOLATION_PROPOSAL_20261121.md'
CARD_COMMIT='a87ce4f'
PROPOSAL='d45ccf5b9acfbf2fe87d47722d54ea3738a3540a333dd7a1b96809140eb66b59'
OWNER='Duyệt: F4 MATCHING NAME-ISOLATION đúng card'
FIRST=1795249692
DEADLINE=PREP_END=FIRST+6000
ROOT_NAME='f4-matching-name-isolation-20261121-v1'
TABLE='f4_matching_name_offline_authority_20261121'
TOKEN=hashlib.sha256(b'F4-MATCHING-NAME-ISOLATION-20261121-OFFLINE-PREP-ONCE').hexdigest()
BINDING=parent.BINDING
MANIFEST=parent.MANIFEST
WORKER_TOKEN=None
WHOLE_CAPS=parent.WHOLE_CAPS
PREP=finite.costs(cpu_millis=2000000,read_bytes=32*finite.GIB,output_bytes=finite.GIB)
CLOSEOUT='b3f1e46af5414e7f430ff899f41b50121f97808c746a2134d0d0cdc2097f6ba7'


def expected():
    return dict(schema='HMD_F4_MATCHING_NAME_OFFLINE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,deadline_epoch=DEADLINE,
        prep_end_epoch=PREP_END,manifest_sha256=MANIFEST,prep_token=TOKEN,prep_caps=PREP,
        predecessor_closeout_sha256=CLOSEOUT,max_native_starts=2,max_matching_starts=2,
        market_starts=0,provider_requests=0,old_costs_reset=False)


def predecessor(db):
    _,pin=parent.authority(db)
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',
        (parent.TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='FAILED' and json.loads(row[1])==parent.PREP
        and row[2:]==(0,0),'F4NAME_PREDECESSOR_FULL_FAILED_PREP_RETAINED')
    return pin


def authority(db):
    pin=predecessor(db)
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4NAME_ONE_APPEND_ONLY_AUTHORITY')
    raw,digest=rows[0];body=json.loads(raw);want=expected()
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==digest and
        set(body)==set(want)|{'source_sha256','parent_authority_sha256'} and
        finite.encoded({k:body[k] for k in want})==finite.encoded(want) and
        body['parent_authority_sha256']==pin,'F4NAME_EXACT_CARD_AND_PREDECESSOR')
    finite.digest(body['source_sha256']);return body,digest


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row is not None and
        row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,'F4NAME_FIXED_OFFLINE_PREP')
    return body,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<(DEADLINE-5560)*1000,'F4NAME_EXACT_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4NAME_NO_PENDING_OR_REACTIVATION')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(expected(),source_sha256=finite.digest(source_sha256),parent_authority_sha256=pin)
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)
