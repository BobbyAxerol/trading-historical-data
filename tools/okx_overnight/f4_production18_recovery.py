"""Explicit owner-approved correction, SAME ledger/caps, no import action.

Old failed PREP is settled at its full reservation; a distinct correction is
reserved through the original API. Incomplete execution stays retained, never
retries/refunds. The additive immutable authority authenticates old receipts.
"""
import hashlib
import json
import os
import resource
import sqlite3
import time

from tools.okx_overnight import f4_production18 as packet
from tools.okx_overnight import f4_production18_night as night
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_amendment as original
from tools.okx_overnight.authority import exclusive_json

TABLE='f4_post_qualification_recovery_20261118'
SCHEMA='HMD_F4_EXPLICIT_CORRECTIVE_PREP_20261119_V1'
TOKEN=hashlib.sha256(b'F4-POST-QUALIFICATION-CORRECTION-800-ONCE').hexdigest()
PREP=finite.costs(cpu_millis=800000,read_bytes=5*finite.GIB,output_bytes=128*1024**2)
PROPOSAL_SHA256='433b66a023e432637289562d9acf7303924f2ccdec0b601c5306952e0124dcdf'


def sha(raw):return hashlib.sha256(raw).hexdigest()


def present(db):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(TABLE,)).fetchone())


def validate(db,value):
    from tools.okx_overnight import f4_production18_native_count as count
    meta=db.execute('SELECT binding,policy FROM meta WHERE id=1').fetchone()
    previous=db.execute('SELECT sha256 FROM '+count.TABLE+' WHERE id=1').fetchone()
    old=db.execute('SELECT stage,kind,state,reserved,actual FROM reservations WHERE token=?',
        (packet.TOKEN,)).fetchone()
    finite.require(type(value) is dict and value.get('schema')==SCHEMA
        and value.get('owner_quota')==night.OWNER_QUOTA
        and value.get('proposal_sha256')==PROPOSAL_SHA256
        and value.get('overnight_sha256')==night.DOC_SHA256
        and value.get('first_corrective_epoch')==night.FIRST_CORRECTIVE
        and value.get('deadline_epoch')==night.DEADLINE<original.DEADLINE
        and value.get('parent_token')==packet.TOKEN and value.get('token')==TOKEN
        and value.get('prep')==PREP and value.get('max_offline_starts')==6
        and value.get('old_costs_reset') is False and value.get('market_authority_changed') is False
        and meta is not None and tuple(meta)==(value.get('binding'),finite.policy_sha())
        and previous is not None and previous[0]==value.get('count4_sha256')
        and old is not None and tuple(old[:3])==('F4','PREP','BLOCKED')
        and json.loads(old[3])==json.loads(old[4])==original.PREP,
        'F4_RECOVERY_EXACT_OWNER_CARD_OLD_FULL_DEBIT_AND_ORIGINAL_LEDGER')
    finite.digest(value.get('source_sha256'))
    pins=value.get('previous_results_sha256')
    finite.require(type(pins) is list and len(pins)==4,'F4_RECOVERY_RETAIN_FOUR_ACTUAL_RESULTS')
    for pin in pins:finite.digest(pin)
    return value


def authority(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4_RECOVERY_ONE_IMMUTABLE_RECORD')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and sha(raw.encode())==pin,
        'F4_RECOVERY_RECORD_HASH')
    return validate(db,json.loads(raw))


def pending(db,*,now_ms):
    value=authority(db)
    finite.require(night.FIRST_CORRECTIVE*1000<=now_ms<(night.DEADLINE-180)*1000,
        'F4_RECOVERY_FIXED_OVERNIGHT_CUTOFF')
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:3])==('F4','PREP','PENDING')
        and json.loads(row[3])==PREP,'F4_RECOVERY_SAME_CORRECTIVE_PENDING_PREP')
    return value


def install(db,*,binding,source_sha256,proposal_raw,night_raw,previous_results_sha256,now_ms):
    from tools.okx_overnight import f4_production18_native_count as count
    finite.require(sha(proposal_raw)==PROPOSAL_SHA256 and sha(night_raw)==night.DOC_SHA256
        and night.FIRST_CORRECTIVE*1000<=now_ms<(night.DEADLINE-180)*1000,
        'F4_RECOVERY_EXACT_APPROVED_QUOTA_AND_NEW_FIXED_DEADLINE')
    finite.digest(source_sha256)
    finite.require(not present(db) and count.effective_max(db)==4,'F4_RECOVERY_NO_REPLAY_OR_SEVENTH_START')
    old_status=finite.status(db,binding=binding,now_ms=now_ms)
    old=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(packet.TOKEN,)).fetchone()
    finite.require(old_status['pending']==1 and old_status['stop_reason'] is None
        and old_status['new_worker_starts']['F4']==0 and old is not None
        and tuple(old[:3])==('F4','PREP','PENDING') and json.loads(old[3])==original.PREP,
        'F4_RECOVERY_ONLY_ORIGINAL_PENDING_PREP_NO_MARKET')
    # Validate evidence BEFORE any settlement. A failed validation cannot
    # strand the original reservation or create a new one.
    finite.require(type(previous_results_sha256) is list and len(previous_results_sha256)==4,
        'F4_RECOVERY_RETAIN_FOUR_ACTUAL_RESULTS')
    for pin in previous_results_sha256:finite.digest(pin)
    stage=old_status['per_stage']['F4'];caps=old_status['effective_stage_caps']['F4']
    finite.require(all(stage[k]+PREP[k]<=v for k,v in zip(
        ('cpu_millis','read_bytes','output_bytes'),caps))
        and all(old_status['charged'][k]+PREP[k]<=finite.CAPS[k] for k in PREP),
        'F4_RECOVERY_CORRECTION_FITS_UNCHANGED_STAGE_AND_ORIGINAL_TOTALS')
    finite.settle(db,binding=binding,token=packet.TOKEN,actual=original.PREP,
        outcome='BLOCKED',fault='POST_QUALIFICATION_CONTROLLER',now_ms=now_ms,
        temp_peak_bytes=512*1024**2)
    finite.reserve(db,binding=binding,token=TOKEN,stage='F4',kind='PREP',
        source_sha=source_sha256,budget=PREP,now_ms=now_ms,temp_peak_bytes=512*1024**2)
    with finite.transaction(db):
        value=validate(db,dict(schema=SCHEMA,owner_quota=night.OWNER_QUOTA,
            proposal_sha256=PROPOSAL_SHA256,overnight_sha256=night.DOC_SHA256,
            first_corrective_epoch=night.FIRST_CORRECTIVE,deadline_epoch=night.DEADLINE,
            binding=binding,parent_token=packet.TOKEN,token=TOKEN,prep=PREP,
            source_sha256=source_sha256,max_offline_starts=6,
            count4_sha256=db.execute('SELECT sha256 FROM '+count.TABLE).fetchone()[0],
            previous_results_sha256=previous_results_sha256,
            old_costs_reset=False,market_authority_changed=False))
        raw=finite.encoded(value).decode();pin=sha(raw.encode())
        db.execute('CREATE TABLE '+TABLE+'(id INTEGER PRIMARY KEY CHECK(id=1),body TEXT NOT NULL,sha256 TEXT NOT NULL)')
        db.execute('INSERT INTO '+TABLE+' VALUES(1,?,?)',(raw,pin))
        for operation in ('INSERT','UPDATE','DELETE'):
            db.execute('CREATE TRIGGER '+TABLE+'_'+operation.lower()+' BEFORE '+operation+' ON '+TABLE+
                " BEGIN SELECT RAISE(ABORT,'F4_IMMUTABLE_CORRECTION_APPROVAL'); END")
    return dict(authority=value,sha256=pin)


def begin():
    resource.setrlimit(resource.RLIMIT_CPU,(20,25))
    finite.require(os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_CORRECTION800_APPROVED')=='approved',
        'F4_RECOVERY_EXPLICIT800_AND_OVERNIGHT_OWNER_APPROVAL')
    before_authority,before=packet.authority()
    finite.require(not (packet.ROOT/'correction800-intent.json').exists(),
        'F4_RECOVERY_ONE_EXCLUSIVE_ACTIVATION_INTENT')
    proposal=packet.read(packet.REPO/'OKX_F4_POST_QUALIFICATION_RECOVERY_PROPOSAL_20261118.md')
    overnight=packet.read(packet.REPO/night.DOC)
    finite.require(sha(proposal)==PROPOSAL_SHA256 and sha(overnight)==night.DOC_SHA256,
        'F4_RECOVERY_CARDS_UNCHANGED')
    head=packet.command(['git','rev-parse','HEAD']).decode().strip()
    source=packet.read(packet.REPO/'tools/okx_overnight/f4_production18_recovery.py')
    for name in (night.DOC,'tools/okx_overnight/f4_production18_recovery.py',
            'tools/okx_overnight/f4_production18_night.py'):
        finite.require(packet.command(['git','show',head+':'+name])==packet.read(packet.REPO/name),
            'F4_RECOVERY_EXACT_COMMITTED_SOURCE_AND_APPROVAL')
    pins=[]
    for folder,status in (('native-1-2g','STOP_RETAINED'),('native-2-2g','PASS'),
            ('native-3-2g','PASS'),('native-4-1g','PASS')):
        raw=packet.read(packet.ROOT/folder/'result.json',16*1024**2);value=json.loads(raw)
        actual=json.loads(packet.command(['sudo','-n','docker','inspect',value['container_id']]))[0]
        finite.require(value['status']==status and actual['Id']==value['container_id']
            and actual['State']['Status']=='exited' and actual['State']['Pid']==0
            and not actual['State']['OOMKilled'] and actual['RestartCount']==0,
            'F4_RECOVERY_FOUR_PREVIOUS_NATIVE_STARTS_ACTUALLY_TERMINAL')
        pins.append(sha(raw))
    finite.require(sha(packet.read(packet.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
        ==packet.MANIFEST,'F4_RECOVERY_NO_MANIFEST_AUTOREPIN')
    # The original before snapshot already contains the complete old PREP.
    whole={k:before_authority['whole_amended_before'][k]+before['charged'][k]
        -before_authority['original_ledger_before']['charged'][k] for k in PREP}
    finite.require(all(whole[k]+PREP[k]<=packet.WHOLE_CAPS[k] for k in PREP),
        'F4_RECOVERY_ALL_OLD_WHOLE_F_COSTS_PLUS_CORRECTION_FIT')
    exclusive_json(packet.ROOT/'correction800-intent.json',dict(source_commit=head,
        source_sha256=sha(source),previous_results_sha256=pins,old_state=before,
        budget=PREP,overnight_sha256=night.DOC_SHA256,deadline_epoch=night.DEADLINE))
    with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',
            uri=True,isolation_level=None) as db:
        result=install(db,binding=before_authority['binding'],source_sha256=sha(source),
            proposal_raw=proposal,night_raw=overnight,previous_results_sha256=pins,
            now_ms=int(time.time()*1000))
        after=finite.status(db,binding=before_authority['binding'],now_ms=int(time.time()*1000))
    exclusive_json(packet.ROOT/'correction800-authority.json',result)
    exclusive_json(packet.ROOT/'correction800-ledger.json',after)
    print(json.dumps(dict(status='CORRECTION800_RESERVED_OLD_PREP_FULL_BLOCKED_NO_MARKET',
        sha256=result['sha256'],budget=PREP,deadline_epoch=night.DEADLINE)))


def close_failed():
    """Full conservative BLOCKED settlement after genuine terminal test failure.

    This only closes the existing correction; no new reservation/count/start.
    Never settle a running/unknown container from an assistant's status claim.
    """
    resource.setrlimit(resource.RLIMIT_CPU,(10,15))
    finite.require(os.getuid()==os.geteuid()==1000,'F4_RECOVERY_BOBBY_FAILED_CLOSEOUT')
    folder=packet.ROOT/'native-5-2g';raw=packet.read(folder/'result.json',16*1024**2)
    result=json.loads(raw)
    actual=json.loads(packet.command(['sudo','-n','docker','inspect',result['container_id']]))[0]
    finite.require(result['status']=='STOP_RETAINED' and result['failure'] is not None
        and result['provider_requests']==result['market_worker_starts']==0
        and result['report']['errors']+result['report']['failures']>0
        and actual['Id']==result['container_id'] and actual['State']['Status']=='exited'
        and actual['State']['Pid']==0 and actual['State']['ExitCode']==1
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0
        and not (packet.ROOT/'native-6-1g/native-start-intent.json').exists(),
        'F4_RECOVERY_GENUINE_TEST_FAILURE_TERMINAL_NO_SECOND_PROFILE_OR_MARKET')
    with sqlite3.connect((packet.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',
            uri=True,isolation_level=None) as db:
        value=pending(db,now_ms=int(time.time()*1000))
        finite.settle(db,binding=value['binding'],token=TOKEN,actual=PREP,
            outcome='BLOCKED',fault='NATIVE_TEST_FIXTURE',now_ms=int(time.time()*1000),
            temp_peak_bytes=512*1024**2)
        state=finite.status(db,binding=value['binding'],now_ms=int(time.time()*1000))
    closed=dict(status='FULL800_BLOCKED_RETAINED_NO_RETRY',actual=PREP,
        basis='FULL_RESERVED_CORRECTION_INCLUDES_ALL_PREP_FAILURE_AND_UNKNOWN_COST',
        native_result_sha256=sha(raw),container_id=result['container_id'],
        observed_native_cpu_seconds=result['report']['cpu_seconds'],
        observed_native_read_decode_bytes=result['report']['read_decode_bytes'],
        original_ledger=state,provider_requests=0,market_worker_starts=0)
    exclusive_json(packet.ROOT/'correction800-blocked-settlement.json',closed)
    print(json.dumps(dict(status=closed['status'],charged=PREP,pending=state['pending'],
        f4_market_starts=state['new_worker_starts']['F4'])))


if __name__=='__main__':
    import sys
    finite.require(sys.argv[1:] in ([],['close-failed']),'F4_RECOVERY_EXACT_MODE')
    close_failed() if sys.argv[1:] else begin()
