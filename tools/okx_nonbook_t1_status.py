"""Read-only bounded T1 checkpoint/accounting; no payload scan, GET or resume."""
import datetime as dt
import json
from pathlib import Path
import sqlite3
import time

ROOT=Path('/srv/primus/historical-market-data/state/okx_historical/phase_h06_nonbook/20261112-T1-v1')


def read(name):
    p=ROOT/name
    if not p.exists():return None
    if p.is_symlink() or p.stat().st_size>4*1024**2:raise RuntimeError('unsafe bounded T1 status input')
    return json.loads(p.read_bytes())


def main():
    registration=read('registration.json')
    if registration is None:
        print(json.dumps(dict(status='NOT_REGISTERED',network_requests=0,runtime_writes=0)));return
    attempt=('r4' if read('recovery-r4-registration.json') else 'r3' if read('recovery-r3-registration.json') else
        'r2' if read('recovery-r2-registration.json') else 'r1')
    prefix='recovery-'+attempt
    recovery=read(f'{prefix}-registration.json')
    if recovery:
        progress=read(f'{prefix}-progress.json') or {}
        checkpoint=read(f'{prefix}-checkpoint.json') or {}
        done=read(f'{prefix}-result.json');failure=read(f'{prefix}-failure.json')
        qualification=read(f'{prefix}-qualification.json') or {}
        if attempt in {'r3','r4'}:qualification=read('recovery-r2-qualification.json') or {}
    else:
        progress=read('capture-progress.json') or read('progress.json') or {}
        checkpoint=read('capture-checkpoint.json') or {}
        done=read('capture-result.json');failure=read('capture-failure.json') or read('failure.json')
        qualification=read('pilot-qualification.json') or {}
    status=(done or failure or progress).get('status','REGISTERED_NOT_PROVEN_RUNNING')
    files=checkpoint.get('files',[])
    counts={}
    for ref in files:
        item=next(t for t in registration['tasks'] if t['logical_file_key']==ref['logical_file_key'])
        group='/'.join(item[k] for k in ('module','inst_type','scope'))
        entry=counts.setdefault(group,dict(files=0,rows=0,parts=0,duplicates=0,conflicting_revisions=0))
        entry['files']+=1
        for key in ('rows','parts','duplicates','conflicting_revisions'):entry[key]+=ref[key]
    ledger=ROOT/'download/downloads.sqlite'
    network={}
    if ledger.exists():
        if ledger.is_symlink():raise RuntimeError('unsafe T1 ledger')
        with sqlite3.connect(f'file:{ledger}?mode=ro',uri=True,timeout=0.1) as db:
            attempts,charged,actual,unknown=db.execute('SELECT count(*),coalesce(sum(reserved),0),coalesce(sum(actual),0),sum(actual IS NULL) FROM attempts').fetchone()
            network=dict(attempts=attempts,charged_bytes=charged,known_actual_bytes=actual,
                unknown_or_conservatively_charged_attempts=unknown,
                captured_files=db.execute("SELECT count(*) FROM tasks WHERE state='CAPTURED'").fetchone()[0])
    zone=dt.timezone(dt.timedelta(hours=7))
    active_deadline=(recovery or registration)['deadline_epoch']
    result=dict(status=status,progress_is_not_live_container_proof=True,progress_updated_at=progress.get('updated_at'),
        attempt=prefix if recovery else 'original-capture',
        numerical_files=len(files),expected_files=248,groups=counts,network=network,
        pilot_schema_units_overlap_pass=qualification.get('status')=='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS',
        wall_seconds_remaining=max(0,active_deadline-time.time()),
        original_deadline_vn=dt.datetime.fromtimestamp(registration['deadline_epoch'],zone).isoformat(),
        effective_deadline_vn=dt.datetime.fromtimestamp(active_deadline,zone).isoformat(),
        accounted_output_bytes_last_sample=progress.get('output_bytes'),failure=failure,
        consumer_released=False,raw_deleted=0,budgets_reset=False,source_output=str(ROOT))
    print(json.dumps(result,sort_keys=True,indent=2))


if __name__=='__main__':main()
