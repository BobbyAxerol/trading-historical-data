"""One owner-approved r4 monitor-stop recovery, retaining ORIGINAL finite budget.

No generic restart, image build, release, deadline renewal or raw deletion.
--check is read-only; --run-approved exclusively registers one frozen r5.
"""
import argparse
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
sys.path.insert(0,str(REPO))
from tools import run_okx_liquidity_20261111 as old
from collectors.okx.core30 import monitor_health

MANIFEST='506121fc3aafbeed7ef75e67e05b0606c6d99a92061ee7267d585d1a7b57319f'
SOURCE='436194e13af808a220d3be6ff5b60d21235ec0ed2183c7d7d9297db1e50d9581'
RESULT='2b4acdbbf707a420f9274d66c2a50c85460c5b85036e1a0c4f1e5c9afe13cc0e'
CID='2e0d3cc582073ee41de928f626c237836f39646d53df0fe30c1f4965d3e03114'


def validate(state,result,meta,counts,packet,now):
    expected=['candle_history: Stop: fresh passing Discord monitor required',
              'live_rest: Stop: fresh passing Discord monitor required']
    if (state['Status']!='exited' or state['ExitCode']!=1 or state['OOMKilled'] or
            state['Running'] or state['Restarting'] or state['Paused'] or
            result['status']!='STOPPED_RETAINED' or result['errors']!=expected or
            result['remaining_unmaterialized']!=4519 or
            counts!={'requests':13933,'records':1407540,'parts':5470} or
            meta['started']!=1794388074.7068925 or meta['network_charged']!=112907896 or
            meta['ws_connections']!=5 or not meta['probe_adopted'] or
            result['requests']!={'rfq':851,'candles':12558,'live':524} or
            now>=meta['started']+packet['history_seconds']):
        raise ValueError('exact settled monitor failure/accounting/deadline proof required')


def main():
    p=argparse.ArgumentParser();g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--check',action='store_true');g.add_argument('--run-approved',action='store_true');a=p.parse_args()
    if os.getuid()!=1000 or Path.cwd().resolve()!=REPO:
        raise SystemExit('exact Bobby checkout only')
    root=old.OUTPUT;authority=old.RUNTIME/'storage/_primus_metadata/release_manifest.json'
    if old.sha(authority)!=MANIFEST or not monitor_health(old.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']:
        raise SystemExit('published L pin and fresh passing health required')
    subprocess.run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],check=True)
    prior=json.loads((root/'registration-rfq-overlap-r4.json').read_text())
    inspected=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',old.NAME+'-r4'],timeout=20))[0]
    result=json.loads((root/'result.json').read_text())
    with sqlite3.connect('file:'+str(root/'ledger.sqlite')+'?mode=ro',uri=True) as db:
        meta={k:json.loads(v) for k,v in db.execute('SELECT k,v FROM meta')}
        counts={t:db.execute('SELECT count(*) FROM '+t).fetchone()[0] for t in ('requests','records','parts')}
        parts=list(db.execute('SELECT path,sha,bytes FROM parts'))
    packet=json.loads((REPO/'configs/liquidity_pilot/eth_20261111.packet.json').read_text())
    validate(inspected['State'],result,meta,counts,packet,time.time())
    argv=json.loads((root/'argv-rfq-overlap-r4.json').read_text())
    if (inspected['Id']!=CID or inspected['Image']!=old.IMAGE or
            prior['packet']!=packet or old.sha(root/'source-rfq-overlap-r4.zip')!=SOURCE or
            old.sha(root/'result.json')!=RESULT or
            inspected['Config']['Cmd']!=argv[argv.index(old.IMAGE)+1:]):
        raise SystemExit('exact source/launch/result identity required')
    host=inspected['HostConfig']
    if (host['NanoCpus']!=10**9 or host['Memory']!=1073741824 or host['MemorySwap']!=1073741824 or
            host['PidsLimit']!=128 or host['RestartPolicy']['Name']!='no' or not host['ReadonlyRootfs'] or
            inspected['Config']['User']!='1000:1000'):
        raise SystemExit('resource/security profile drift')
    expected_mounts={'/output':(str(root),True),'/log':(str(old.LOGS),True),'/probe':(str(old.PROBE),False),
        '/monitor':(str(old.RUNTIME/'state/monitoring'),False),
        '/volume-identity.json':('/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json',False)}
    if {v['Destination']:(v['Source'],v['RW']) for v in inspected['Mounts']}!=expected_mounts:
        raise SystemExit('mount drift')
    with zipfile.ZipFile(root/'source-rfq-overlap-r4.zip') as z:
        for name,path in old.SOURCES.items():
            if name!='worker.py' and z.read(name)!=(REPO/path).read_bytes():
                raise SystemExit('unreviewed source change: '+name)
    facts=dict(status='PREFLIGHT_PASS_NOT_STARTED',counts=counts,pending=4519,
        manifest_sha256=MANIFEST,retained_started=meta['started'],retained_network_charge=meta['network_charged'],
        history_deadline_ms=int((meta['started']+packet['history_seconds'])*1000),
        live_deadline_ms=int((meta['started']+packet['live_seconds'])*1000),raw_deleted=0)
    if a.check:
        print(json.dumps(facts,sort_keys=True));return
    if os.getenv('PRIMUS_HMD_LIQUIDITY_MONITOR_R5_APPROVED')!='approved':
        raise SystemExit('owner-approved exact monitor r5 recovery required')
    marker=root/'registration-monitor-r5.json'
    if marker.exists():raise SystemExit('r5 already registered; no retry')
    # All accepted parts: integrity check before source/ledger reuse, no conversion.
    for relative,digest,size in parts:
        path=root/relative
        if not path.resolve().is_relative_to((root/'parquet').resolve()) or path.stat().st_size!=size or old.sha(path)!=digest:
            raise SystemExit('accepted part integrity changed')
    if old.sha(authority)!=MANIFEST:raise SystemExit('authority drift before launch')
    frozen=io.BytesIO()
    with zipfile.ZipFile(frozen,'w',zipfile.ZIP_DEFLATED) as z:
        for target,path in old.SOURCES.items():z.writestr(target,(REPO/path).read_bytes())
    registration=dict(prior,created_at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),
        source_zip_sha256=hashlib.sha256(frozen.getvalue()).hexdigest(),
        source_sha256={p:old.sha(REPO/p) for p in old.SOURCES.values()},
        runner_sha256=old.sha(__file__),recovery=dict(kind='EXACT_MONITOR_STOP_CHECKPOINT_RESUME',
            initial_container_id=CID,prior_source_sha256=SOURCE,prior_result_sha256=RESULT,
            ledger_before_sha256=old.sha(root/'ledger.sqlite'),request_count=counts['requests'],
            retained_started=meta['started'],retained_network_charge=meta['network_charged'],
            no_budget_reset=True,all_parts_integrity_pass=len(parts)))
    os.umask(0o077)
    # Exclusive registration precedes launch; failed launches are not auto-retried.
    with marker.open('x') as f:json.dump(registration,f,sort_keys=True);f.flush();os.fsync(f.fileno())
    with (root/'source-monitor-r5.zip').open('xb') as f:f.write(frozen.getvalue());f.flush();os.fsync(f.fileno())
    retained=root/'retained/monitor-r4';retained.mkdir(exist_ok=False)
    for name in ('result.json','progress.json'):shutil.copyfile(root/name,retained/name)
    bootstrap=("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        "p=Path('/output/source-monitor-r5.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=="+
        repr(registration['source_zip_sha256'])+";zipfile.ZipFile(p).extractall('/tmp/source');"
        "sys.path.insert(0,'/tmp/source');runpy.run_path('/tmp/source/worker.py',run_name='__main__')")
    argv[argv.index('--name')+1]=old.NAME+'-r5'
    argv[argv.index('HMD_LIQUIDITY_ATTEMPT=rfq-overlap-r4')]='HMD_LIQUIDITY_ATTEMPT=monitor-r5'
    argv[-1]=bootstrap
    with (root/'argv-monitor-r5.json').open('x') as f:json.dump(argv,f)
    launch=subprocess.run(argv,capture_output=True,text=True,timeout=25)
    with (root/'launch-monitor-r5.json').open('x') as f:
        json.dump(dict(exit_code=launch.returncode,container_id=launch.stdout.strip(),stderr=launch.stderr[:3000]),f)
    if launch.returncode:raise SystemExit('launch failed; retain registration, no automatic retry')
    print(json.dumps(dict(facts,status='STARTED_NOT_COMPLETE',name=old.NAME+'-r5',container_id=launch.stdout.strip())))


if __name__=='__main__':main()
