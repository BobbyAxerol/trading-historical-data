"""Finite offline numeric pilot on six existing RAW30 archives, no new fetches."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
BASE = RUNTIME/'state/okx_historical/phase_h03_numeric30'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
NAME = 'primus-hmd-okx-numeric30-pilot'
MANIFEST_SHA = '7227a1b09fb53a0ef6599afe5c9a8f82d643e748491b1b42d87d8b36de330ac1'
INVENTORY_SHA = 'e11882e63158274407964966ea5e4702e57070887578793897501aba73498120'


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def run():
    if os.environ.get('PRIMUS_HMD_OKX_NUMERIC30_APPROVED') != 'approved':
        raise SystemExit('requires exact owner-approved numeric30 gate')
    if os.getuid() != 1000 or Path.cwd().resolve() != REPO:
        raise SystemExit('Bobby/exact checkout required')
    if subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip() != 'feat/option-ingestion':
        raise SystemExit('wrong branch')
    inventory = RUNTIME/'state/okx_historical/phase_h09_raw30/20261005-20261103/inventory.json'
    if digest(inventory) != INVENTORY_SHA:
        raise SystemExit('RAW30 inventory changed')
    inputs = [x for x in json.loads(inventory.read_text())['files'] if x['day'] == '2026-11-01']
    if len(inputs) != 6 or len({x['product'] for x in inputs}) != 6 or not all(x['status'] == 'CAPTURED' for x in inputs):
        raise SystemExit('expected exactly six captured existing archives')
    # Small files first, then active instruments; no cherry-picking profitable days.
    inputs.sort(key=lambda x:x['raw_bytes'])
    monitor = json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_text())
    age = (dt.datetime.now(dt.timezone.utc)-dt.datetime.fromisoformat(monitor['updated_at'])).total_seconds()
    if age > 180 or monitor['status'] != 'pass' or monitor.get('blocked_checks'):
        raise SystemExit('monitor health failure')
    if digest(RUNTIME/'storage/_primus_metadata/release_manifest.json') != MANIFEST_SHA:
        raise SystemExit('manifest changed; never restore it')
    if shutil.disk_usage(RUNTIME).free < 115*1024**3:
        raise SystemExit('pilot needs 105GiB floor +10GiB budget')
    os.umask(0o027)
    BASE.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        for path in (BASE/'pilot.lock', RUNTIME/'state/okx_historical/phase_h03_estimate/pilot.lock',
                     RUNTIME/'state/okx_historical/phase_h09_raw30/batch.lock',
                     RUNTIME/'state/okx_historical/phase_h02/metadata.lock',
                     RUNTIME/'state/locks/maintenance__single_heavy.lock'):
            handle = stack.enter_context(path.open('a'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        job = BASE/('run-'+dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ'))
        job.mkdir(exist_ok=False)
        previous = [json.loads(p.read_text()) for p in BASE.glob('run-*/packet.json')]
        # Completed exact outputs survive a parser-cap stop. Rehash them,
        # never re-encode the five good archives or adopt a partial footer.
        adopted={}
        for result_path in BASE.glob('run-*/*/result.json'):
            doc=json.loads(result_path.read_text());product=doc.get('raw',{}).get('product')
            item=next((x for x in inputs if x['product']==product),None)
            if item is None or doc.get('raw')!=item or doc.get('status')!='EXACT_NUMERIC_TRANSPORT_VALIDATED_NOT_REPLAY_RELEASED':
                raise SystemExit('unexpected candidate result; review before resume')
            if product in adopted:raise SystemExit('multiple completed revisions; no implicit selection')
            adopted[product]=dict(result_relative_path=str(result_path.relative_to(RUNTIME/'state/okx_historical')),
                                  result_sha256=digest(result_path))
        spent_cpu_upper=0.0
        for old in BASE.glob('run-*/packet.json'):
            failure=old.parent/'failure.json'
            if not failure.exists():continue
            completed=[json.loads(p.read_text()) for p in old.parent.glob('*/result.json')]
            elapsed=max(0,failure.stat().st_mtime-dt.datetime.fromisoformat(json.loads(old.read_text())['started_at']).timestamp())
            # Exact completed process CPU + conservative2CPU wall bound for
            # the unreported partial/startup. Never reset consumed CPU budget.
            spent_cpu_upper+=sum(x['cpu_seconds'] for x in completed)+2*max(0,elapsed-sum(x['seconds'] for x in completed))
        spent_expanded = sum(json.loads(p.read_text()).get('expanded_bytes',0) for p in BASE.glob('run-*/failure.json'))
        first_started = min([p['started_at'] for p in previous] + [dt.datetime.now(dt.timezone.utc).isoformat()])
        remaining_wall = 3600 - int((dt.datetime.now(dt.timezone.utc)-dt.datetime.fromisoformat(first_started)).total_seconds())
        used_output = sum(p.stat().st_size for p in BASE.rglob('*') if p.is_file())
        remaining_cpu=3300-math.ceil(spent_cpu_upper)
        if remaining_wall <= 0 or remaining_cpu<=0 or spent_expanded >= 16*1024**3 or used_output >= 10*1024**3:
            raise SystemExit('cumulative pilot budget exhausted, no reset')
        argv = ['sudo','-n','docker','run','--rm','--pull','never','--name',NAME,'--network','none',
                '--read-only','--cap-drop','ALL','--pids-limit','128','--cpus','2',
                '--memory','4g','--memory-swap','4g','--user','1000:1000',
                '--tmpfs','/tmp:rw,noexec,nosuid,size=128m',
                '--mount',f'type=bind,src={RUNTIME}/state/okx_historical,dst=/input,readonly',
                '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
                '--mount',f'type=bind,src={job},dst=/output',
                '-e','PRIMUS_HMD_OKX_NUMERIC30_APPROVED=approved','--entrypoint','python','-i',IMAGE,'-B','-']
        worker = REPO/'collectors/okx/numeric_archive.py'
        packet = {'mode':'PILOT_EXISTING_RAW_ONLY','inputs':inputs,'input_root':str(RUNTIME/'state/okx_historical'),
                  'source_sha256':digest(worker),'runner_sha256':digest(__file__), 'inventory_sha256':INVENTORY_SHA,
                  'git_head':subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
                  'dirty_diff_sha256':hashlib.sha256(subprocess.check_output(['git','diff','--binary'])).hexdigest(),
                  'image':IMAGE,'argv':argv,'free_bytes_before':shutil.disk_usage(RUNTIME).free,
                  'accepted_manifest_sha256':MANIFEST_SHA,'started_at':dt.datetime.now(dt.timezone.utc).isoformat(),
                  'limits':{'cpu':2,'memory_bytes':4*1024**3,'wall_seconds':remaining_wall,'cpu_seconds':remaining_cpu,
                            'expanded_bytes':16*1024**3-spent_expanded,'output_bytes':10*1024**3-used_output},
                  'prior_expanded_bytes':spent_expanded,'prior_output_bytes':used_output,'first_started_at':first_started,
                  'prior_cpu_seconds_upper_bound':spent_cpu_upper,'adopted':adopted,
                  'network_requests':0,'canonical_writes':False,'raw_pruning':False,
                  'scope':'six existing 2026-11-01 archives, 4 finite numeric/codec variants; no normalization of more dates yet'}
        with (job/'packet.json').open('x') as stream:
            json.dump(packet,stream,indent=2,sort_keys=True);stream.flush();os.fsync(stream.fileno())
        print('NUMERIC30_JOB='+str(job),flush=True)
        with worker.open('rb') as source, (job/'worker.log').open('xb') as log:
            proc = subprocess.Popen(argv,stdin=source,stdout=log,stderr=subprocess.STDOUT)
            try:
                code=proc.wait(timeout=3660)
            except subprocess.TimeoutExpired:
                subprocess.run(['sudo','-n','docker','stop','--timeout','10',NAME],check=False)
                raise SystemExit('pilot timed out; raw and candidates preserved')
        print('NUMERIC30_EXIT='+str(code),flush=True)
        if code:
            raise SystemExit(code)


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pilot-approved',action='store_true',required=True)
    parser.parse_args()
    run()
