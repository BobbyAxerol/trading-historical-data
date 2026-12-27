"""Explicit known B2→A1 metadata binding; retained failures are NEVER success."""
import hashlib
import json
import math
from pathlib import Path
import sqlite3

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import INVENTORY,require
from collectors.okx.nonbook_transport import CEILINGS
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import b2_authority as b
from tools.okx_overnight.n01 import docker_epoch

GENERATION='n01-b2'
CID='e529783773448a0fcdf739851d2951430ba7faac4c0d07dacb6a99bd577d290a'
REG_SHA='b14532239261c4fe518f0444be5b6e4494cf2c9f6f3ae414e743d345a81695e9'
SOURCE_SHA='e877c8b0dfd8b12695be9237b9945834b6cba83c7c8564ebefe4650cf0091c37'
AMEND_SHA='cc221f618229a1b765c2f5e85060a0527fb6053178b900c716338ff07052b815'


def read(path,pin=None):
    path=Path(path)
    require(path.resolve()==path and path.is_file() and path.stat().st_size<=4*1024**2,
        'N02_B2_BOUNDED_PHYSICAL_METADATA')
    raw=path.read_bytes();digest=hashlib.sha256(raw).hexdigest()
    require(pin is None or digest==pin,'N02_B2_METADATA_PIN:'+path.name)
    return json.loads(raw),digest


def terminal(actual,reg,launch,*,image):
    from tools.okx_overnight.b2_control import docker_argv
    h,s,c=actual['HostConfig'],actual['State'],actual['Config']
    require(actual['Id']==launch['container_id']==CID and actual['Image']==image
        and actual['RestartCount']==0 and h['RestartPolicy']['Name']=='no'
        and h['NanoCpus']==2*10**9 and h['Memory']==h['MemorySwap']==2*b.GIB
        and h['PidsLimit']==128 and h['ReadonlyRootfs'] is True and h['CapDrop']==['ALL']
        and h['SecurityOpt']==['no-new-privileges'] and c['User']=='1000:1000'
        and c['Entrypoint']==['python'] and c['Cmd']==docker_argv(SOURCE_SHA)[-4:],
        'N02_EXACT_APPROVED_B2_CONTAINER')
    require(not any(s[k] for k in ('OOMKilled','Dead','Paused','Restarting','Error')),'N02_B2_UNCLEAN_WRITER')
    if s['Running']:
        require(s['Status']=='running','N02_B2_RUNNING_STATE')
        return dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT',capture_generation=GENERATION,
            payload_read_bytes=0,execution_approved=False)
    require(s['Status']=='exited' and s['ExitCode']==0,'N02_B2_ACTUAL_CLEAN_EXIT_REQUIRED')
    start,finish=map(docker_epoch,(s['StartedAt'],s['FinishedAt']))
    amended=reg['amendment']
    require(amended['activation_epoch']<=start<=finish<=amended['deadline_epoch']
        and finish-start<=14400,'N02_B2_LIFETIME_WITHIN_APPROVED_CLOCK')
    return dict(status='N01_CLEAN_EXIT_VERIFY248_NEXT',capture_generation=GENERATION,
        container_id=CID,started_epoch=start,finished_epoch=finish,payload_read_bytes=0,execution_approved=False)


def completed(result,checkpoint,original,observed,reg):
    require(observed['status']=='N01_CLEAN_EXIT_VERIFY248_NEXT'
        and observed['capture_generation']==GENERATION,'N02_B2_NO_PROGRESS_AS_SUCCESS')
    refs=result['files'];order=original['pilot_file_keys']+[t['logical_file_key'] for t in original['tasks']
        if t['logical_file_key'] not in original['pilot_file_keys']]
    require(result['status']=='N01-B2_ALL248_PRIVATE_REQUIRES_ACTUAL_CLEAN_EXIT'
        and checkpoint['status']=='PRIVATE_FILES_COMMITTED' and checkpoint['generation']==GENERATION
        and refs==checkpoint['files'] and len(refs)==len(set(order))==248
        and [v['logical_file_key'] for v in refs]==order,'N02_B2_EXACT_ORDERED248')
    require(all(type(v['rows']) is int and v['rows']>=0 and type(v['parts']) is int and v['parts']>=0
        and v['conflicting_revisions']==0 and v['reused'] is (i<183)
        and (i<183 or v['candidate_relative']=='numeric-n01-b2/'+v['logical_file_key'])
        for i,v in enumerate(refs)),'N02_B2_ORDER_NAMESPACE_COUNTS')
    require(all(type(result[k]) in (int,float) and math.isfinite(result[k]) and lo<=result[k]<=hi
        for k,lo,hi in [('total_cpu_seconds_charged',33400,60000),('read_bytes_charged',65*b.GIB,128*b.GIB),
            ('all_output_bytes',b.OUTPUT_DEBIT,48*b.GIB),('http_attempts',192,600),
            ('response_charged_bytes',687610927,2*b.GIB)])
        and result['captured_files']==248 and result['raw_deleted']==0
        and result['consumer_released'] is False and result['prior_budgets_reset'] is False
        and result['manifest_unchanged'] is True and result['a1_executed'] is False
        and result['later_n_deadline_extended'] is False,'N02_B2_SETTLED_COSTS_NOT_RESET')
    return dict(status='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE',capture_generation=GENERATION,files=248,
        rows=sum(v['rows'] for v in refs),parts=sum(v['parts'] for v in refs),observed=observed,
        capture_total_cpu_seconds=result['total_cpu_seconds_charged'],payload_read_bytes=0,
        acceptance_activated=False,consumer_released=False,execution_approved=False)


def verify(root,run,actual,*,image):
    root,run=Path(root),Path(run)
    reg,_=read(run/'n01-b2-registration.json',REG_SHA)
    require(sha(run/'n01-b2-source.zip')==reg['source_zip_sha256']==SOURCE_SHA
        and sha(run/'n01-b2-amendment.json')==reg['amendment_sha256']==AMEND_SHA,
        'N02_B2_FROZEN_SOURCE_AMENDMENT')
    b.validate_amendment(1794468479.2531164,reg['amendment'],packet_sha256=b.ORIGINAL,
        inventory_sha256=INVENTORY,now=reg['amendment']['activation_epoch'])
    launch,_=read(run/'n01-b2-container.json')
    observed=terminal(actual,reg,launch,image=image)
    if observed['status'].startswith('WAIT_'):return observed
    require(not (run/'n01-b2-failure.json').exists(),'N02_RETAIN_FAILED_B2_NO_ACCEPTANCE')
    for name,pin in b.B1_PINS.items():
        require(sha(run/name)==pin,'N02_RETAIN_OLD_B1_EVIDENCE:'+name)
    original,_=read(root/'registration.json',b.ORIGINAL)
    result,result_pin=read(run/'n01-b2-result.json')
    checkpoint,checkpoint_pin=read(root/'n01-b2-checkpoint.json')
    require(result['registration_sha256']==REG_SHA and result['checkpoint_sha256']==checkpoint_pin
        and sha(run/'n01-b2-prefix-review.json')==result['prefix_review_sha256'],'N02_B2_RESULT_LINKS')
    ready=completed(result,checkpoint,original,observed,reg)
    pilot,pilot_pin=read(run/'n01-b2-pilot.json')
    candidate,candidate_pin=read(root/'numeric-n01-b2'/result['files'][183]['logical_file_key']/'candidate.json')
    require(pilot['status']=='B2_FULL184_PILOT_AND_FIT_PASS_BEFORE_CHECKPOINT'
        and pilot['candidate_sha256']==candidate_pin==result['files'][183]['report_sha256']
        and pilot['fit']['status']=='ESTIMATED_REMAINING64_FIT_NOT_COVERAGE_PROOF'
        and candidate['ledger_commit_mode']=='archive_eof' and candidate['ledger_eof_commits']==1
        and candidate['raw_sha256']==pilot['raw_sha256']
        and candidate['expanded_bytes']==528771268,'N02_B2_FULL184_PILOT_LINK')
    b.pilot_fence(pilot['before'],pilot['after'])
    require(pilot['process_rchar_delta']<=8*candidate['expanded_bytes']+256*1024**2,'N02_B2_PILOT_IO')
    journal=root/'download/downloads.sqlite'
    require(not any(Path(str(journal)+s).exists() for s in ('-journal','-wal')),'N02_B2_SETTLED_JOURNAL')
    tasks={t['logical_file_key']:t for t in original['tasks']}
    binding=hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=b.ORIGINAL,inventory=INVENTORY,
        tasks=tasks,limits=dict(CEILINGS,interval_seconds=1.01),deadline=original['deadline_epoch'],
        clock_domain=original['clock_domain']))).hexdigest()
    db=sqlite3.connect(journal.as_uri()+'?mode=ro&immutable=1',uri=True)
    try:
        rows=db.execute('SELECT k,spec,state FROM tasks').fetchall()
        require(db.execute('SELECT binding FROM meta').fetchall()==[(binding,)]
            and len(rows)==248 and all(s=='CAPTURED' for _,_,s in rows)
            and {k:s for k,s,_ in rows}=={k:encoded(v).decode() for k,v in tasks.items()},'N02_B2_ORIGINAL_JOURNAL_BINDING')
        require(db.execute('SELECT count(*),sum(reserved) FROM attempts').fetchone()==
            (result['http_attempts'],result['response_charged_bytes']) and db.execute(
            "SELECT count(*) FROM attempts WHERE purpose='rest_crosscheck'").fetchone()[0]==8,'N02_B2_NETWORK_RECONCILIATION')
    finally:db.close()
    return dict(ready,result_sha256=result_pin,checkpoint_sha256=checkpoint_pin,journal_sha256=sha(journal),
        capture_registration_sha256=REG_SHA,capture_source_zip_sha256=SOURCE_SHA,pilot_sha256=pilot_pin,
        runtime_writes=0,next_gate='BIND_FINAL_SIZES_AND_INCLUDED_FULL_PIPELINE_PILOT')
