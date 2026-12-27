"""Read-only S1/T1 completion/size planning, never acceptance or authority.

While R3 is running, read bounded receipts ONLY, not market payload or private
SQLite. A stopped/partial/failed writer can never become an accepted release.
Exact final payload hashes/footers/reconciliation/benchmark are later checks.
"""
import datetime as dt
import hashlib
import json
import math
from pathlib import Path

from .history_ingest import encoded
from .nonbook_recovery import decode_receipt
from .nonbook_r3 import R2_PINS,PRIOR_CPU,r3_cmd
from .nonbook_t1 import require

MIB=1024**2
R3_ID='492b0d2b356084f1bb2e3123e75411f418ce0c01b949bc8d522bf012806256a8'
PINS={
 'registration.json':'763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf',
 'recovery-r3-registration.json':'35af64593864ba20b4c486256deb666422a9ffb2a45f0a99a3fc62b226070eaf',
 'recovery-r3-source.zip':'4ebad161173f8722b1bac6361989a6dfab49e58f44d1eab8034b9b34df9de1cf',
 'recovery-r3-deadline-amendment.json':'f2125ff62829f2eaca58a1694d705564e65f72dae4b86e70b7f072b9e53fb0ab',
 'recovery-r2-checkpoint.json':R2_PINS['recovery-r2-checkpoint.json'],
 'recovery-r2-qualification.json':R2_PINS['recovery-r2-qualification.json'],
}


def observation(document):
    """Sanitize and bind actual worker configuration; never include environment."""
    state,host,config=document['State'],document['HostConfig'],document['Config']
    require(document['Id']==R3_ID and document['RestartCount']==0
        and document['Image']=='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
        and host['RestartPolicy']['Name']=='no' and host['NanoCpus']==2000000000
        and host['Memory']==host['MemorySwap']==2147483648 and host['PidsLimit']==128
        and host['ReadonlyRootfs'] is True and host['CapDrop']==['ALL']
        and host['SecurityOpt']==['no-new-privileges'] and config['User']=='1000:1000'
        and config['Entrypoint']==['python']
        and config['Cmd']==r3_cmd(PINS['recovery-r3-source.zip']), 'NONBOOK_COMPLETION_EXACT_R3')
    return dict(container_id=document['Id'],running=state['Running'],exit_code=state['ExitCode'],
        oom_killed=state['OOMKilled'],restart_count=0,finished_at=state['FinishedAt'])


def inspect_completion(root,observed,*,now,guard,pins=None,read_cap=32*MIB):
    """Bounded metadata only; caller supplies independently verified observation.

    ``pins`` is an explicit trusted-test seam, not a CLI option or latest-pin
    fallback. The operator entry point always uses the immutable defaults.
    No globbing for orphan success, no raw/Parquet reads, no journal or writes.
    """
    root=Path(root).absolute();trusted=PINS if pins is None else pins;used=0
    require(root.resolve()==root and type(read_cap) is int and 0<read_cap<=32*MIB,
        'NONBOOK_COMPLETION_ROOT_CAP')
    require(observed['container_id']==R3_ID and type(observed['running']) is bool
        and type(observed['oom_killed']) is bool and observed['restart_count']==0,
        'NONBOOK_COMPLETION_OBSERVATION')
    def read(name,*,optional=False):
        nonlocal used
        path=root/name
        require(not Path(name).is_absolute() and '..' not in Path(name).parts
            and path.resolve()==path,'NONBOOK_COMPLETION_PATH')
        if optional and not path.exists():return None
        require(path.is_file() and path.stat().st_size<=4*MIB,'NONBOOK_COMPLETION_RECEIPT_CAP')
        length=path.stat().st_size
        require(used+length<=read_cap,'NONBOOK_COMPLETION_READ_CAP')
        raw=path.read_bytes();used+=len(raw);guard()
        require(len(raw)==length and used<=read_cap,'NONBOOK_COMPLETION_CHANGED')
        if name in trusted:require(hashlib.sha256(raw).hexdigest()==trusted[name],'NONBOOK_COMPLETION_PIN')
        return decode_receipt(raw) if name.endswith('.json') else None
    for name in trusted:read(name)
    # Parsed receipt rereads are explicitly charged, never hidden by a cache.
    original=read('registration.json');reg=read('recovery-r3-registration.json')
    prior=read('recovery-r2-checkpoint.json');qualification=read('recovery-r2-qualification.json')
    checkpoint=read('recovery-r3-checkpoint.json',optional=True)
    progress=read('recovery-r3-progress.json',optional=True) or {}
    failure=read('recovery-r3-failure.json',optional=True)
    result=read('recovery-r3-result.json',optional=True)
    tasks={i['logical_file_key']:i for i in original['tasks']}
    pilot=original['pilot_file_keys'];order=pilot+[k for k in tasks if k not in pilot]
    require(len(tasks)==248 and len(order)==len(set(order))==248 and len(pilot)==8,
        'NONBOOK_COMPLETION_EXACT_INVENTORY')
    refs=checkpoint['files'] if checkpoint else []
    require((not refs and checkpoint is None) or (checkpoint['status']=='PRIVATE_FILES_COMMITTED'
        and 87<=len(refs)<=248 and [r['logical_file_key'] for r in refs]==order[:len(refs)]),
        'NONBOOK_COMPLETION_PREFIX')
    require(len(prior['files'])==87 and qualification['status']=='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS'
        and qualification['numeric']==prior['files'][:8],'NONBOOK_COMPLETION_PILOT')
    groups={}
    for key,item in tasks.items():
        group='/'.join(item[k] for k in ('module','inst_type','scope'))
        groups.setdefault(group,dict(expected_files=0,completed_files=0,rows=0,parts=0))['expected_files']+=1
    for ref in refs:
        item=tasks[ref['logical_file_key']];group='/'.join(item[k] for k in ('module','inst_type','scope'))
        require(all(type(ref[k]) is int and ref[k]>=0 for k in ('rows','parts','duplicates','conflicting_revisions'))
            and ref['conflicting_revisions']==0,'NONBOOK_COMPLETION_COUNTS_OR_CONFLICT')
        group=groups[group];group['completed_files']+=1;group['rows']+=ref['rows'];group['parts']+=ref['parts']
    rows=sum(r['rows'] for r in refs);old_rows=sum(r['rows'] for r in prior['files'])
    cpu=progress.get('total_cpu_seconds_charged',PRIOR_CPU)
    require(type(cpu) in (int,float) and math.isfinite(cpu) and cpu>=PRIOR_CPU,'NONBOOK_COMPLETION_CPU')
    new_rows=rows-old_rows;elapsed_cpu=cpu-PRIOR_CPU
    rate=elapsed_cpu/new_rows if new_rows>0 else None
    scenario=0
    for ref in qualification['numeric']:
        item=tasks[ref['logical_file_key']];group=groups['/'.join(item[k] for k in ('module','inst_type','scope'))]
        scenario+=(group['expected_files']-group['completed_files'])*ref['rows']
    stage=('WAITING_FOR_CLEAN_SOURCE_COMPLETION' if observed['running'] else
        'BLOCKED_TERMINAL_PARTIAL_RETAIN_ALL')
    if not observed['running'] and not observed['oom_killed'] and observed['exit_code']==0 and not failure:
        require(result is not None and len(refs)==248 and result['files']==refs
            and result['status']=='T1_ALL248_PRIVATE_NUMERIC_CANDIDATES'
            and result['consumer_released'] is False and result['raw_deleted']==0
            and result['prior_budgets_reset'] is False and result['manifest_unchanged'] is True
            and type(result['total_cpu_seconds_charged']) in (int,float)
            and math.isfinite(result['total_cpu_seconds_charged'])
            and PRIOR_CPU<=result['total_cpu_seconds_charged']<=5000
            and type(result['http_attempts']) is int and 96<=result['http_attempts']<=600
            and type(result['response_charged_bytes']) is int
            and 34090219<=result['response_charged_bytes']<=2*1024**3
            and result['captured_files']==248,'NONBOOK_COMPLETION_TERMINAL_PROOF')
        finished=dt.datetime.fromisoformat(observed['finished_at'].replace('Z','+00:00')).timestamp()
        require(reg['deadline_epoch']-5400<=finished<=reg['deadline_epoch']+5,
            'NONBOOK_COMPLETION_TERMINAL_DEADLINE')
        stage='READY_FOR_BOUNDED_ACCEPTANCE_NOT_YET_ACCEPTED'
    # Never inspect data or receipts currently being written by the converter.
    return dict(status=stage,observed=observed,completed_files=len(refs),expected_files=248,
        rows=rows,parts=sum(r['parts'] for r in refs),groups=groups,
        deadline_epoch=reg['deadline_epoch'],remaining_wall_seconds=max(0,reg['deadline_epoch']-now),
        total_cpu_seconds_charged=cpu,cpu_seconds_remaining=max(0,5000-cpu),
        progress_updated_at=progress.get('updated_at'),
        scenario=dict(basis='ONE_PINNED_PILOT_DAY_PER_GROUP_NOT_A_FORECAST',
            remaining_rows_if_pilot_days_repeat=scenario,
            observed_cpu_seconds_per_million_new_rows=rate*1e6 if rate is not None else None,
            remaining_cpu_if_current_rate_and_pilot_days_repeat=rate*scenario if rate is not None else None,
            costs_include_inflight_work_so_rate_is_not_an_exact_per_row_measure=True,
            is_budget_or_completion_promise=False),
        terminal_failure=failure,metadata_read_charged_bytes=used,payload_read_bytes=0,
        runtime_writes=0,network_requests=0,source_accepted=False,consumer_released=False,
        budgets_reset=False,raw_deleted=0,
        next_gate=('BIND_FINAL_INPUT_HASHES_AND_FINITE_ACCEPTANCE_BENCHMARK_PACKET'
            if stage.startswith('READY_') else 'KEEP_CURRENT_APPROVED_WORKER_NO_NEW_BATCH_OR_RETRY'))
