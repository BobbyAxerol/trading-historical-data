"""Project-only lifecycle for exact existing containers; active mount first.

No image recreation, entrypoint/env mutation, global Docker change or secrets
in registry. Docker automatic restart is replaced only for this fixed list.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time

CONTROL=Path('/etc/primus-hmd-volume')
RUNTIME=Path('/srv/primus/historical-market-data')
PREFIX='primus-historical-market-data-'
SERVICES=('vn30f1m-vndirect-1m-1','binance-futures-metrics-5m-ethusdt-1',
    'binance-futures-metrics-5m-1','b0-discord-monitor-1',
    'maintenance-vn-daily-live-1','maintenance-vn30-stitch-live-1',
    'maintenance-binance-daily-live-1','binance-orderbook-expanded-1h-1',
    'binance-usdm-quarterly-next-1m-1','crypto-1m-core-live-1','binance-spot-1m-1',
    'crypto-1m-live-1','binance-usdm-quarterly-1m-1','vn30f1m-vndirect-1','vn-daily-1')
NAMES=tuple(PREFIX+n for n in SERVICES)


def digest(doc):
    return hashlib.sha256(json.dumps(doc,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def docker(*args,timeout=30):
    return subprocess.check_output(['/usr/bin/docker',*args],text=True,timeout=timeout)


def inspect_all():return json.loads(docker('inspect',*NAMES))


def active():
    subprocess.run(['/usr/bin/python3','-I','-B',str(CONTROL/'guard.py'),
                    '--require-active'],check=True,stdout=subprocess.DEVNULL,timeout=15)


def trusted_registry():
    path=CONTROL/'containers.json'
    for p in (path,*path.parents):
        s=p.stat()
        if p.is_symlink() or s.st_uid or s.st_mode&0o022:
            raise RuntimeError('root-protected non-symlink registry required')
    doc=json.loads(path.read_text())
    if set(doc)!=set(NAMES):raise RuntimeError('exact15-service registry required')
    return doc


def validate(info,entry,allow_original=False):
    if (info['Id']!=entry['id'] or info['Image']!=entry['image']
            or digest(info['Config'])!=entry['config_sha256']):
        raise RuntimeError('container/image/config drift: '+info['Name'])
    valid=[entry['guarded_host_sha256']]
    if allow_original:valid.append(entry['original_host_sha256'])
    host=info['HostConfig']
    if digest(host) in valid:return
    # Docker restore may materialize absent DNS overrides as empty arrays.
    # Reconstruct ONLY those three nulls, then require the ENTIRE original
    # pinned HostConfig hash. Never accept/repin arbitrary current settings.
    restored=dict(host)
    for key in ('Dns','DnsOptions','DnsSearch'):
        if restored.get(key) == []:restored[key]=None
    if digest(restored) not in valid:
        raise RuntimeError('unexpected host config drift: '+info['Name'])


def verify_patch(name,entry):
    expected=entry.get('patches')
    if not expected:return
    program=("import hashlib,json,pathlib;print(json.dumps({n:hashlib.sha256("
        "pathlib.Path('/app',n).read_bytes()).hexdigest() for n in "+repr(list(expected))+"},sort_keys=True))")
    actual=json.loads(docker('exec',name,'python','-I','-B','-c',program))
    if actual!=expected:raise RuntimeError('container-preserved heartbeat patch changed: '+name)


def snapshot():
    if os.environ.get('PRIMUS_HMD_CHECKPOINT_VOLUME_20261110_APPROVED')!='approved':
        raise RuntimeError('exact owner packet required')
    doc={}
    for info in inspect_all():
        name=info['Name'].lstrip('/')
        if not info['State']['Running'] or info['State']['OOMKilled'] or info['Config']['User']!='1000:1000':
            raise RuntimeError('running non-root baseline required: '+name)
        host=json.loads(json.dumps(info['HostConfig']))
        host['RestartPolicy']=dict(Name='no',MaximumRetryCount=0)
        mount=[m for m in info['Mounts'] if m['Source']==str(RUNTIME/'storage')]
        if len(mount)!=1:raise RuntimeError('exact canonical storage bind required')
        entry=dict(id=info['Id'],image=info['Image'],config_sha256=digest(info['Config']),
            original_host_sha256=digest(info['HostConfig']),guarded_host_sha256=digest(host),
            original_restart=info['HostConfig']['RestartPolicy'],storage_destination=mount[0]['Destination'])
        job={'maintenance-vn-daily-live-1':'vn_daily','maintenance-binance-daily-live-1':'binance_daily'}.get(name[len(PREFIX):])
        if job:
            artifact=RUNTIME/'releases/maintenance-heartbeat/20261110-container-preserving'/job/'artifact.json'
            a=json.loads(artifact.read_text())
            entry['patches']={n:a['files_sha256'][n] for n in
                ('collectors/common/locks.py','collectors/data_health_maintenance.py')}
            verify_patch(name,entry)
        doc[name]=entry
    p=CONTROL/'containers.json'
    with p.open('x') as f:json.dump(doc,f,sort_keys=True,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())
    os.chmod(p,0o644)
    print('PINNED_EXISTING_CONTAINERS',len(doc),flush=True)


def stop_all(registry,allow_original=False):
    infos=inspect_all()
    for info in infos:validate(info,registry[info['Name'].lstrip('/')],allow_original)
    running=[x['Name'].lstrip('/') for x in infos if x['State']['Running']]
    if running:
        # -1 disables Docker's eventual SIGKILL. Outer timeout cancels only
        # this CLI, never escalates the signal on the application container.
        docker('stop','--signal','SIGINT','--timeout','-1',*running,timeout=90)
    for info in inspect_all():
        if info['State']['Running'] or info['State']['OOMKilled']:
            raise RuntimeError('unclean service stop: '+info['Name'])


def disable_restart():
    registry=trusted_registry()
    for info in inspect_all():
        name=info['Name'].lstrip('/');validate(info,registry[name],True)
        if info['State']['Running']:raise RuntimeError('stop before restart-policy transition')
    docker('update','--restart','no',*NAMES)
    for info in inspect_all():validate(info,registry[info['Name'].lstrip('/')])


def start_all(registry):
    active()  # Absolutely no Docker start before the UUID/both binds pass.
    infos=inspect_all()
    for info in infos:validate(info,registry[info['Name'].lstrip('/')])
    for info in sorted(infos,key=lambda x:'b0-discord-monitor' not in x['Name']):
        name=info['Name'].lstrip('/')
        if not info['State']['Running']:
            active();docker('start',name)
    time.sleep(1)
    for info in inspect_all():
        name=info['Name'].lstrip('/');entry=registry[name];validate(info,entry)
        if not info['State']['Running']:raise RuntimeError('service failed to restart: '+name)
        p=Path('/proc')/str(info['State']['Pid'])/'root'/entry['storage_destination'].lstrip('/')
        if not os.path.samefile(p,RUNTIME/'storage'):
            raise RuntimeError('container still bound to original filesystem: '+name)
        verify_patch(name,entry)
    receipt=RUNTIME/'state/volume_migration/20261110/checkpoint-first/lifecycle-started.json'
    temp=receipt.with_name(receipt.name+'.new')
    with temp.open('w') as f:
        json.dump(dict(at=dt.datetime.now(dt.timezone.utc).isoformat(),
            status='SAME_CONTAINERS_REBOUND',containers=len(registry),
            registry_sha256=digest(registry),storage_device=(RUNTIME/'storage').stat().st_dev),f)
        f.flush();os.fsync(f.fileno())
    os.replace(temp,receipt)


def supervise():
    stopping=False
    def request_stop(signum,frame):
        nonlocal stopping
        stopping=True
    signal.signal(signal.SIGTERM,request_stop)
    signal.signal(signal.SIGINT,request_stop)
    registry=trusted_registry()
    try:
        start_all(registry)
        while not stopping:
            for _ in range(15):
                if stopping:break
                time.sleep(1)
            if stopping:break
            active()
            infos=inspect_all()
            for info in infos:
                name=info['Name'].lstrip('/');validate(info,registry[name])
                if not info['State']['Running']:
                    active();docker('start',name)
    finally:
        stop_all(registry)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=('snapshot','stop','disable-docker-restart','supervise','start'))
    args=p.parse_args()
    if os.getuid()!=0:raise SystemExit('project root lifecycle required')
    if args.action=='snapshot':snapshot()
    elif args.action=='stop':stop_all(trusted_registry(),True)
    elif args.action=='disable-docker-restart':disable_restart()
    elif args.action=='start':start_all(trusted_registry())
    else:supervise()


if __name__=='__main__':main()
