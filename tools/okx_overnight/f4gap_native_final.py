"""Count-only final58/59 approval in the SAME original source-gap PREP.

No import IO, new reservation, clock reset or further corrective pair.
"""
import hashlib
import json
import os
import resource
import sqlite3
import time

from tools.okx_overnight import f4gap_authority as a, f_finish_budget as f

DOC='OKX_F4_SOURCE_GAP_FINAL_PIN_QUALIFICATION_ADDENDUM_20261121.md'
COMMIT='5229f30'
PROPOSAL='cbc6c1a8b02131cd90014fbf54aa20baef3b37e144c809030aa4eb747db871b8'
OWNER='thêm native58/59 trong PREP cũ'
TABLE='f4_source_gap_final_native_20261121'
EVIDENCE=('native-54-2g','native-55-1g','native-56-2g','native-57-1g',
    'full-density-gap/finite','full-density-gap/ongoing')


def sha(raw):return hashlib.sha256(raw).hexdigest()


def expected(base_pin):
    return dict(schema='HMD_F4_SOURCE_GAP_FINAL_NATIVE_COUNT_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=base_pin,binding=a.BINDING,
        prep_token=a.TOKEN,probe_token=a.PROBE_TOKEN,worker_token=a.WORKER_TOKEN,
        prep_caps=a.PREP,first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
        manifest_sha256=a.MANIFEST,additional_native_pair=[58,59],max_native_starts=6,
        max_matching_starts=4,old_costs_reset=False,market_authority_changed=False)


def validate(value,base_pin):
    want=expected(base_pin)
    f.require(type(value) is dict and set(value)==set(want)|{'source_sha256','previous_evidence'}
        and f.encoded({k:value[k] for k in want})==f.encoded(want),
        'F4GAP_FINAL_EXACT_COUNT_ONLY_NO_BUDGET_CLOCK_OR_PIN_CHANGE')
    f.digest(value['source_sha256'])
    pins=value['previous_evidence']
    f.require(type(pins) is dict and set(pins)==set(EVIDENCE),'F4GAP_FINAL_ALL_SIX_OLD_TERMINALS')
    for pin in pins.values():f.digest(pin)
    return value


def authority(db,*,base_pin=None):
    if base_pin is None:_,base_pin=a.authority(db)
    f.require(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone()
        is not None,'F4GAP_FINAL_COUNT_NOT_APPROVED_IN_ORIGINAL_DB')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    f.require(len(rows)==1,'F4GAP_FINAL_ONE_IMMUTABLE_COUNT_RECORD')
    raw,pin=rows[0]
    f.require(type(raw) is str and len(raw.encode())<=16384 and sha(raw.encode())==pin,
        'F4GAP_FINAL_COUNT_RECORD_HASH')
    return validate(json.loads(raw),base_pin),pin


def install(db,*,proposal_raw,source_sha256,previous_evidence,now_ms):
    f.require(sha(proposal_raw)==PROPOSAL,'F4GAP_FINAL_AUTHENTIC_APPROVED_ADDENDUM')
    with f.transaction(db):
        _,base_pin=a.pending(db,now_ms=now_ms)
        rows=db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall()
        f.require(rows==[(a.TOKEN,)] and not db.execute('SELECT 1 FROM reservations WHERE token=?',
            (a.WORKER_TOKEN,)).fetchone() and not db.execute(
            'SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone(),
            'F4GAP_FINAL_SAME_SINGLE_PREP_NO_MARKET_OR_COUNT_RETRY')
        value=validate(dict(expected(base_pin),source_sha256=source_sha256,
            previous_evidence=previous_evidence),base_pin)
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=pin)


def begin():
    from tools.okx_overnight import f4_production18 as p, f4r_context as c
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.authority import exclusive_json
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(29,30))
    f.require(os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_FINAL_NATIVE_APPROVED')=='approved'
        and c.context()['name']==c.GAP_CORRECTED_NAME and not c.context()['stage'].exists(),
        'F4GAP_FINAL_EXPLICIT_COUNT_ONLY_APPROVAL_BEFORE_MARKET')
    raw=p.read(p.REPO/DOC)
    f.require(sha(raw)==PROPOSAL and p.command(['git','show',COMMIT+':'+DOC])==raw,
        'F4GAP_FINAL_IMMUTABLE_APPROVED_DOCUMENT')
    name='tools/okx_overnight/f4gap_native_final.py';source=p.read(p.REPO/name)
    f.require(p.command(['git','show','HEAD:'+name])==source,'F4GAP_FINAL_COMMITTED_IMPLEMENTATION')
    starts=list(p.ROOT.glob('native-*-*g/native-start-intent.json'))
    matching=list(p.ROOT.glob('full-density-*/*/intent.json'))
    f.require({v.parent.name for v in starts}==set(EVIDENCE[:4]) and len(starts)==4
        and {str(v.parent.relative_to(p.ROOT)) for v in matching}==set(EVIDENCE[4:])
        and len(matching)==2,'F4GAP_FINAL_EXACT_FOUR_NATIVE_TWO_MATCHING_USED')
    pins={}
    for folder in EVIDENCE:
        native=folder.startswith('native-');base=p.ROOT/folder
        old=p.read(base/('result.json' if native else 'terminal.json'),8*1024**2);v=json.loads(old)
        f.require(v['status']=='PASS' and v['provider_requests']==0,'F4GAP_FINAL_OLD_ACTUAL_PASS')
        if native:
            config=json.loads(p.read(base/'config.json'));report=v['report']
            f.require(v['failure'] is None and v['market_worker_starts']==0
                and report['tests_run']==config['params']['expected_tests']
                and report['skips']==report['failures']==report['errors']==0
                and v['source_zip_sha256']==config['source_zip_sha256'],
                'F4GAP_FINAL_OLD_NATIVE_ZERO_SKIP_FULL_SUITE')
        else:
            f.require(sha(p.read(base/'result.json',8*1024**2))==v['result_sha256']
                and sha(p.read(base/'inspect.json',2*1024**2))==v['inspect_sha256'],
                'F4GAP_FINAL_OLD_MATCHING_RECEIPT_HASHES')
        actual=json.loads(p.command(['sudo','-n','docker','inspect',v['container_id']]))[0]
        s=actual['State']
        f.require(actual['Id']==v['container_id'] and s['Status']=='exited' and not s['Running']
            and not s['OOMKilled'] and s['ExitCode']==s['Pid']==actual['RestartCount']==0,
            'F4GAP_FINAL_ALL_SIX_ACTUAL_EXIT0_NO_OOM_NO_RESTART')
        pins[folder]=sha(old)
    f.require(sha(p.read(p.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4GAP_FINAL_NO_EXTERNAL_REPIN')
    with sqlite3.connect((p.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,
            isolation_level=None) as db:
        before=f.status(db,binding=a.BINDING,now_ms=int(time.time()*1000))
        result=install(db,proposal_raw=raw,source_sha256=sha(source),previous_evidence=pins,
            now_ms=int(time.time()*1000))
        after=f.status(db,binding=a.BINDING,now_ms=int(time.time()*1000))
        f.require(all(before[k]==after[k] for k in ('charged','pending','per_stage','new_worker_starts')),
            'F4GAP_FINAL_NO_DEBIT_RESET_OR_NEW_RESERVATION')
    exclusive_json(p.ROOT/'final-native-count-amendment.json',result)
    print(json.dumps(dict(status='FINAL_NATIVE58_59_SAME_PREP_NO_NEW_BUDGET',sha256=result['sha256'],
        prep_end_epoch=a.PREP_END,provider_requests=0,market_starts=0)))


if __name__=='__main__':begin()
