"""Read-only V02 status, never a launcher/retry/release or live full audit."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

ROOT=Path('/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261113-v02-v1')
NAME='primus-hmd-okx-venue-v02-20261113-v1'
RECOVERY_NAME='primus-hmd-okx-venue-v02r-20261113-v1'
RECOVERY2_NAME='primus-hmd-okx-venue-v02r2-20261113-v1'


def disposition(*,heartbeat,result,now):
    if result is not None:return result['status']
    if heartbeat is None:return 'NO_HEARTBEAT_NOT_PROOF_OF_RUNNING'
    return 'FRESH_HEARTBEAT_NOT_FULL_ACCEPTANCE' if 0<=now-heartbeat['at_epoch']<=15 else 'STALE_HEARTBEAT_CHECK_CONTAINER'


def document(root,name,optional=False):
    path=root/name
    if optional and not path.exists():return None
    if path.is_symlink() or path.stat().st_size>2*1024**2:raise ValueError('unsafe status metadata')
    return json.loads(path.read_bytes())


def recovery_status(root,now,generation='recovery-r'):
    if generation not in ('recovery-r','recovery-r2'):raise ValueError('unknown recovery generation')
    recovery=root/generation
    if not (recovery/'registration.json').exists():return None
    if recovery.is_symlink():raise ValueError('unsafe recovery folder')
    registration=document(recovery,'registration.json')
    heartbeat=document(recovery,'heartbeat.json',True);result=document(recovery,'result.json',True)
    quarantine=recovery/'quarantine'
    blocked=[]
    if quarantine.exists():
        if quarantine.is_symlink():raise ValueError('unsafe quarantine folder')
        paths=sorted(quarantine.glob('*.json'))
        if len(paths)>626:raise ValueError('quarantine metadata cap')
        for path in paths:
            entry=document(quarantine,path.name)
            blocked.append({key:entry[key] for key in ('binding','series','conflicting_rows',
                'cursor_unchanged','consumer_released')})
    return dict(generation=generation,status=disposition(heartbeat=heartbeat,result=result,now=now),result=result,
        heartbeat=heartbeat,budget=document(recovery,'budget.json',True),
        progress=document(recovery,'progress.json',True),prefix_audit=document(recovery,'prefix-audit.json',True),
        pending_recovered=document(recovery,'pending-recovered.json',True),
        quarantined=blocked,deadline_epoch=registration['deadline_epoch'],
        source_zip_sha256=registration['source_zip_sha256'],runtime_writes=0,new_get=0)


def recovery_history(root,now):
    """Fixed generations only: preserve predecessor evidence; never glob latest."""
    return [status for generation in ('recovery-r','recovery-r2')
        if (status:=recovery_status(root,now,generation)) is not None]


def check(root=ROOT,*,now=None,docker=False):
    now=time.time() if now is None else now
    registration=document(root,'registration.json');budget=document(root,'budget.json',True)
    progress=document(root,'progress.json',True);heartbeat=document(root,'heartbeat.json',True)
    result=document(root,'result.json',True);inventory=document(root,'inventory.json',True)
    report=dict(status=disposition(heartbeat=heartbeat,result=result,now=now),budget=budget,
        result=result,progress=progress,caps=registration['caps'],
        activation_vietnam=dt.datetime.fromtimestamp(registration['activation_ms']/1000,dt.timezone(dt.timedelta(hours=7))).isoformat(),
        deadline_vietnam=dt.datetime.fromtimestamp(registration['deadline_epoch'],dt.timezone(dt.timedelta(hours=7))).isoformat(),
        source_zip_sha256=registration['source_zip_sha256'],
        selected_instruments={k:v['selected'] for k,v in inventory['registries'].items()} if inventory else None,
        history_complete=False,historical_pit_proved=False,consumer_released=False,runtime_writes=0,new_get=0)
    history=recovery_history(root,now);recovery=history[-1] if history else None
    if recovery is not None:
        report['original_terminal_status']=report['status']
        report['recovery_history']=history
        report['recovery']=recovery;report['status']=recovery['status']
        report['journal_metadata_basis']='CURRENT_SHARED_JOURNAL_NOT_ORIGINAL_TERMINAL_COUNTS'
    database=root/'journal/journal.sqlite'
    if database.exists():
        if database.is_symlink():raise ValueError('unsafe journal database')
        with sqlite3.connect('file:'+str(database)+'?mode=ro',uri=True,timeout=1) as db:
            db.row_factory=sqlite3.Row
            # Small journal metadata only. No market Parquet/raw payload reads.
            report['series_by_kind']=[dict(row) for row in db.execute('''
                SELECT json_extract(w.request,'$.kind') kind,COUNT(DISTINCT w.binding) series,
                  COUNT(p.ordinal) pages,COALESCE(SUM(p.written),0) written,
                  COALESCE(SUM(p.unchanged),0) unchanged,COALESCE(SUM(p.revisions),0) revisions,
                  MIN(CASE WHEN p.written>0 THEN p.min_ms END) first_source_ms,
                  MAX(CASE WHEN p.written>0 THEN p.max_ms END) last_source_ms
                FROM windows w LEFT JOIN pages p USING(binding) GROUP BY kind ORDER BY kind''')]
            report['terminal_statuses']=[dict(row) for row in db.execute(
                'SELECT status,COUNT(*) series FROM windows GROUP BY status ORDER BY status')]
    logical=allocated=files=0
    for base,folders,names in os.walk(root,followlinks=False):
        for name in [*folders,*names]:
            path=Path(base)/name
            if path.is_symlink():raise ValueError('unsafe output link')
        for name in names:
            path=Path(base)/name
            try:stat=path.stat()
            except FileNotFoundError:
                if name.endswith('.tmp'):continue
                raise
            logical+=stat.st_size;allocated+=stat.st_blocks*512;files+=1
            if files>50000:raise ValueError('metadata walk file cap')
    report['output']=dict(logical_bytes=logical,allocated_bytes=allocated,files=files)
    report['disk']={}
    for name,path in [('volume',root),('vda1',Path('/srv/primus/historical-market-data/logs'))]:
        stat=os.statvfs(path);report['disk'][name]=dict(available_bytes=stat.f_bavail*stat.f_frsize,free_inodes=stat.f_favail)
    if docker:
        doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',NAME],text=True,timeout=10))[0]
        report['container']=dict(running=doc['State']['Running'],exit_code=doc['State']['ExitCode'],
            oom_killed=doc['State']['OOMKilled'],restart_count=doc['RestartCount'],
            cpus=doc['HostConfig']['NanoCpus']/1e9,memory_bytes=doc['HostConfig']['Memory'],
            memory_swap_bytes=doc['HostConfig']['MemorySwap'])
        if recovery is not None:
            name=RECOVERY2_NAME if recovery['generation']=='recovery-r2' else RECOVERY_NAME
            doc=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',name],text=True,timeout=10))[0]
            report['recovery']['container']=dict(running=doc['State']['Running'],exit_code=doc['State']['ExitCode'],
                oom_killed=doc['State']['OOMKilled'],restart_count=doc['RestartCount'],
                cpus=doc['HostConfig']['NanoCpus']/1e9,memory_bytes=doc['HostConfig']['Memory'],
                memory_swap_bytes=doc['HostConfig']['MemorySwap'])
    return report


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--docker',action='store_true')
    args=parser.parse_args();print(json.dumps(check(docker=args.docker),sort_keys=True))
