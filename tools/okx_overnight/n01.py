"""Exact R4 wall-stop review and N01 reuse; no CLI or implicit runtime grant."""
from contextlib import closing
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import sqlite3

from collectors.okx.history_ingest import encoded
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_a1_gate import PINS,SOURCE_ZIP,observe_r4
from collectors.okx.nonbook_archive import encode_zip
from collectors.okx.nonbook_precision_resume import _order,_review_prefix
from collectors.okx.nonbook_t1 import INVENTORY,require
from collectors.okx.nonbook_t1_capture import PROFILES
from collectors.okx.nonbook_transport import CEILINGS,hex_id
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.supplement_plan import START,END
from tools.okx_overnight.authority import ACTIVATED,CAPS,DEADLINE,GIB,PACKET_SHA

FINAL_PINS={
 'recovery-r4-checkpoint.json':'eedd8de872b1f87462d41ee1146d24525573888bda00968a55ecc614908b5d8f',
 'recovery-r4-failure.json':'fa80a4828177adb7f9d6529f635ac73271bf97898dc3094216f71bd4a735dd43',
 'recovery-r4-progress.json':'8c0400534a07ac6019abeb148605820d57744628b11c1912828bb87ce8bedf94',
 'download/downloads.sqlite':'14c7a7ab4ed468571a6dc43bcc540a707767530aff0d4a145dde920e8594c0ee',
}
LEDGER_CAP=GIB  # Below approved2GiB ceiling; reserve rollback+Parquet in4GiB.
FILE_CAP=4*GIB


def docker_epoch(value):
    """Docker emits nanoseconds; host Python3.10 accepts microseconds only."""
    require(isinstance(value,str) and value.endswith('Z') and len(value)>=20,'N01_DOCKER_UTC_STAMP')
    body=value[:-1]
    if '.' in body:
        head,fraction=body.rsplit('.',1)
        require(fraction.isdigit() and 1<=len(fraction)<=9,'N01_DOCKER_FRACTION')
        body=head+'.'+fraction[:6].ljust(6,'0')
    return dt.datetime.fromisoformat(body+'+00:00').timestamp()


def review_r4(root,docker,*,guard):
    """Metadata/journal only. Worker separately hashes the complete prefix once."""
    observed=observe_r4(docker)
    require(observed['status']=='exited' and not any(observed[k] for k in
        ('running','oom_killed','dead','paused','restarting','error'))
        and observed['exit_code']==1 and observed['restart_count']==0,'N01_CLEAN_R4_TERMINAL')
    root=Path(root);used=0;docs={}
    for name,pin in {**{k:v for k,v in PINS.items() if not k.startswith('s1/')},**FINAL_PINS}.items():
        p=root/name
        require(p.resolve()==p and p.stat().st_size<=4*1024**2,'N01_EVIDENCE_SAFE_CAP')
        raw=p.read_bytes();used+=len(raw);guard()
        require(hashlib.sha256(raw).hexdigest()==pin and used<=32*1024**2,'N01_SETTLED_PIN')
        if name.endswith('.json'):docs[name]=json.loads(raw)
    require(sha(root/'recovery-r4-source.zip')==SOURCE_ZIP,'N01_R4_SOURCE')
    old=docs['registration.json'];reg=docs['recovery-r4-registration.json']
    fail=docs['recovery-r4-failure.json'];progress=docs['recovery-r4-progress.json']
    checkpoint=docs['recovery-r4-checkpoint.json'];refs=checkpoint['files']
    tasks={t['logical_file_key']:t for t in old['tasks']}
    order=old['pilot_file_keys']+[k for k in tasks if k not in old['pilot_file_keys']]
    require(len(tasks)==len(set(order))==248 and len(refs)==168
        and checkpoint['status']=='PRIVATE_FILES_COMMITTED'
        and [r['logical_file_key'] for r in refs]==order[:168]
        and all(r['conflicting_revisions']==0 for r in refs),'N01_COMPLETE168_ORDER')
    first=docs['recovery-r3-checkpoint.json']['files']
    strip=lambda rows:[{k:v for k,v in row.items() if k!='reused'} for row in rows]
    require(len(first)==158 and strip(refs[:158])==strip(first),'N01_OLD_PREFIX_PRESERVED')
    require(fail['reason']=='T1_WALL_FINALIZATION_RESERVE' and fail['error_type']=='QualificationError'
        and fail['status']=='STOPPED_RETAINED_NO_AUTOMATIC_RETRY' and fail['completed_files']==168
        and fail['raw_deleted']==0 and fail['consumer_released'] is False
        and fail['total_cpu_seconds_charged']==16478.423125999998
        and progress['total_cpu_seconds_charged']<=fail['total_cpu_seconds_charged'],'N01_ALLOWLIST_WALL_STOP')
    finish=docker_epoch(observed['finished_at'])
    start=docker_epoch(observed['started_at'])
    require(reg['deadline_epoch']-60<=finish<=reg['deadline_epoch']+5
        and 0<finish-start<=18005 and progress['deadline_epoch']==reg['deadline_epoch'],'N01_TERMINAL_CLOCK')
    ledger=root/'download/downloads.sqlite'
    require(not any(Path(str(ledger)+suffix).exists() for suffix in ('-wal','-journal')),'N01_LEDGER_QUIESCENT')
    binding=hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=PINS['registration.json'],
        inventory=INVENTORY,tasks=tasks,limits=dict(CEILINGS,interval_seconds=1.01),
        deadline=old['deadline_epoch'],clock_domain=old['clock_domain']))).hexdigest()
    with closing(sqlite3.connect(ledger.as_uri()+'?mode=ro&immutable=1',uri=True,timeout=0)) as db:
        db.execute('PRAGMA query_only=ON')
        require(db.execute('SELECT binding FROM meta').fetchall()==[(binding,)],'N01_IMMUTABLE_JOURNAL_BINDING')
        saved={k:(spec,state) for k,spec,state in db.execute('SELECT k,spec,state FROM tasks')}
        require(set(saved)==set(tasks) and all(saved[k][0]==encoded(t).decode() for k,t in tasks.items())
            and all(saved[r['logical_file_key']][1]=='CAPTURED' for r in refs)
            and all(state in ('CAPTURED','PENDING') for _,state in saved.values()),'N01_JOURNAL_STATES')
        network=dict(attempts=db.execute('SELECT count(*) FROM attempts').fetchone()[0],
            charged_bytes=db.execute('SELECT coalesce(sum(reserved),0) FROM attempts').fetchone()[0],
            crosscheck_attempts=db.execute("SELECT count(*) FROM attempts WHERE purpose='rest_crosscheck'").fetchone()[0],
            captured_files=sum(state=='CAPTURED' for _,state in saved.values()))
    require(network==dict(attempts=177,charged_bytes=375836283,crosscheck_attempts=8,captured_files=169),
        'N01_SETTLED_NETWORK')
    guard();require(sha(ledger)==FINAL_PINS['download/downloads.sqlite'],'N01_LEDGER_DRIFT')
    return dict(status='R4_WALL_TERMINAL_METADATA_VERIFIED_NOT_PAYLOAD_ACCEPTANCE',
        source_pins={k:v for k,v in PINS.items() if not k.startswith('s1/')},final_pins=FINAL_PINS,
        observed=observed,completed_files=168,network=network,read_charged_bytes=used,
        prior_cpu_seconds_charged=math.ceil(fail['total_cpu_seconds_charged'])+1,
        measured_terminal_cpu_seconds=fail['total_cpu_seconds_charged'],terminal_finished_epoch=finish)


def amendment(*,activation_sha256,review,overhead_cpu_seconds):
    require(hex_id(activation_sha256) and review['final_pins']==FINAL_PINS
        and review['completed_files']==168 and review['prior_cpu_seconds_charged']==16480,'N01_AMENDMENT_PREDECESSOR')
    require(type(overhead_cpu_seconds) is int and 0<=overhead_cpu_seconds<=1200,'N01_ACCOUNTED_OVERHEAD')
    return dict(schema='t1-n01-completion-amendment-v1',status='OWNER_APPROVED_N01_A1',
        proposal_sha256=PACKET_SHA,activation_sha256=activation_sha256,
        activation_epoch=ACTIVATED,deadline_epoch=min(ACTIVATED+28800,DEADLINE),
        original_deadline_epoch=1794468479.2531164,original_registration_sha256=PINS['registration.json'],
        inventory_sha256=INVENTORY,terminal_review=review,prior_cpu_seconds_charged=16480+overhead_cpu_seconds,
        overhead_cpu_seconds_charged=overhead_cpu_seconds,cpu_count=2,memory_bytes=2*GIB,swap_bytes=0,
        total_cpu_seconds=60000,total_get=600,total_response_bytes=2*GIB,total_rest_crosschecks=24,
        total_output_bytes=48*GIB,complete_prefix_read_cap_bytes=64*GIB,
        per_file_ledger_cap_bytes=LEDGER_CAP,per_file_output_cap_bytes=FILE_CAP,
        old_budgets_reset=False,raw_deleted=0,scope_unchanged=True,publication_allowed=False)


def validate_amendment(original_deadline,document,*,packet_sha256,inventory_sha256,now):
    expected=amendment(activation_sha256=document['activation_sha256'],review=document['terminal_review'],
        overhead_cpu_seconds=document['overhead_cpu_seconds_charged'])
    require(document==expected and packet_sha256==PINS['registration.json'] and inventory_sha256==INVENTORY
        and original_deadline==expected['original_deadline_epoch'] and type(now) in (int,float)
        and math.isfinite(now) and ACTIVATED<=now<expected['deadline_epoch']-60,'N01_AMENDMENT_AUTHORITY')
    return expected['deadline_epoch']


def review_prefix(root,plan,*,guard):
    return _review_prefix(root,plan,checkpoint_sha256=FINAL_PINS['recovery-r4-checkpoint.json'],
        qualification_sha256=PINS['recovery-r2-qualification.json'],guard=guard,expected_files=168,
        read_cap=64*GIB,checkpoint_name='recovery-r4-checkpoint.json',ignore_reused=True)


def continue_prefix(root,plan,review,ledger,urls,*,guard,opener,observed_ms,emit,encoder=encode_zip):
    order=_order(plan);root=Path(root);target=root/'numeric-n01-a1'
    require(review['status']=='VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and review['checkpoint_sha256']==FINAL_PINS['recovery-r4-checkpoint.json']
        and len(review['files'])==168 and review['execution_approved'] is False,'N01_REVIEW_REQUIRED')
    refs=[dict(r,reused=True) for r in review['files']];items={i['logical_file_key']:i for i in plan['files']}
    guard(True);target.mkdir(exist_ok=False)
    def checkpoint():
        atomic_json(root/'n01-a1-checkpoint.json',dict(status='PRIVATE_FILES_COMMITTED',files=refs,
            prior_checkpoint_sha256=review['checkpoint_sha256'],**ledger.summary()))
    checkpoint()
    for key in order[len(refs):]:
        guard(True);item=items[key];raw_receipt=ledger.capture(key,urls[key],opener=opener)
        used=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        cap=min(FILE_CAP,CAPS['N01']['output_bytes']-used-64*1024**2)
        require(cap>2*LEDGER_CAP+8*1024**2,'N01_FILE_OUTPUT_RESERVE')
        output=target/key
        result=encoder(root/'download'/raw_receipt['path'],dict(item,content_sha256=raw_receipt['content_sha256']),
            output,PROFILES[item['module']],start_ms=START,end_ms=END,observed_ms=observed_ms,
            guard=guard,output_cap=cap,numeric_profile=NONBOOK_NUMERIC_PROFILE,
            ledger_cap_bytes=LEDGER_CAP,ledger_profile='OWNER_APPROVED_N01_20261113',sqlite_cache_kib=32768)
        refs.append(dict(logical_file_key=key,candidate_relative=str(output.relative_to(root)),reused=False,
            report_sha256=sha(output/'candidate.json'),rows=result['selected_rows'],parts=len(result['parts']),
            duplicates=result['same_value_duplicate_rows'],conflicting_revisions=result['conflicting_revision_rows']))
        require(result['conflicting_revision_rows']==0,'N01_SOURCE_CONFLICT_BLOCKS_PROGRESS')
        checkpoint();emit(dict(status='N01_FILE_COMMITTED',completed_files=len(refs),**ledger.summary()))
    return refs
