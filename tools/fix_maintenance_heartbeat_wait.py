"""Fixed Nov10 two-service deployment, no image builds or source bind mounts."""
import argparse
import ast
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
ROOT=RUNTIME/'releases/maintenance-heartbeat/20261110-container-preserving'
SERVICES={
 'vn_daily':('maintenance-vn-daily-live','sha256:6c969586f48e36050f83f9f844accb8587fae7cda51e1cd0be42a87fccf51ca8','65f3d96d64c8483eaa2350f7b8775a812970e05aec74bc7ac857f500e31a9df3'),
 'binance_daily':('maintenance-binance-daily-live','sha256:2dad212f89ed65cb5f87e9120391841ae552f0d480c76cffae16519c43da5c55','497b5ef67d687d78d35dd4a96d6872bed50280097a727665b164f1c6493cf016')}
OLD_LOCK_SHA='4510b88092e558beb26b5dbe65bba5ee5bd8fe20bdaf10d3cb72efbadde09df6'
OLD='''                heartbeat.beat(activity="running")
                lock = "maintenance/vn30_cycle" if args.job == "vn30_stitch" else "maintenance/single_heavy"
                with FileLock(lock):
                    result = jobs[args.job](logger, heartbeat)'''
NEW='''                lock = "maintenance/vn30_cycle" if args.job == "vn30_stitch" else "maintenance/single_heavy"
                with maintenance_lock(heartbeat, lock):
                    heartbeat.beat(activity="running")
                    result = jobs[args.job](logger, heartbeat)'''

def sha(body): return hashlib.sha256(body).hexdigest()
def docker(*args,**kwargs):return subprocess.run(['sudo','-n','docker',*args],check=kwargs.pop('check',True),**kwargs)
def write_once(path,body):
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():
        if path.read_bytes()!=body:raise RuntimeError('immutable artifact differs: '+str(path))
    else:
        with path.open('xb') as stream:stream.write(body);stream.flush();os.fsync(stream.fileno())
def js(value):return (json.dumps(value,indent=2,sort_keys=True)+'\n').encode()

def copy_modules(container,files):
    buffer=io.BytesIO()
    with tarfile.open(fileobj=buffer,mode='w') as archive:
        for name,body in files.items():
            item=tarfile.TarInfo(name);item.size=len(body);item.mode=0o644;item.uid=item.gid=1000
            archive.addfile(item,io.BytesIO(body))
    docker('cp','-',container+':/app',input=buffer.getvalue(),capture_output=True)

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--deploy',action='store_true');args=parser.parse_args()
    if (os.getuid()!=1000 or Path.cwd().resolve()!=REPO
            or os.environ.get('PRIMUS_HMD_HEARTBEAT_RECOVERY_20261110_APPROVED')!='approved'):
        raise SystemExit('fixed owner-approved recovery required')
    os.umask(0o027)
    template=(REPO/'collectors/data_health_maintenance.py').read_text()
    helper=next(node for node in ast.parse(template).body if isinstance(node,ast.FunctionDef) and node.name=='maintenance_lock')
    helper=ast.get_source_segment(template,helper)+'\n\n'
    results={}
    for job,(service,image,baseline) in SERVICES.items():
        directory=ROOT/job;container='primus-historical-market-data-'+service+'-1'
        actual=docker('inspect','--format','{{.Image}}',container,capture_output=True,text=True).stdout.strip()
        if actual!=image:raise RuntimeError('unexpected maintenance image '+service)
        directory.mkdir(parents=True,exist_ok=True)
        if not (directory/'artifact.json').exists():
            code=docker('exec',container,'python','-B','-c',"from pathlib import Path;print(Path('/app/collectors/data_health_maintenance.py').read_text(),end='')",capture_output=True).stdout
            if sha(code)!=baseline:raise RuntimeError('image module baseline mismatch')
            lock_code=docker('exec',container,'python','-B','-c',"from pathlib import Path;print(Path('/app/collectors/common/locks.py').read_text(),end='')",capture_output=True).stdout
            if sha(lock_code)!=OLD_LOCK_SHA:raise RuntimeError('lock baseline mismatch')
            write_once(directory/'original-data_health_maintenance.py',code)
            write_once(directory/'original-locks.py',lock_code)
            text=code.decode()
            if text.count(OLD)!=1:raise RuntimeError('ambiguous maintenance patch anchor')
            text=text.replace(OLD,NEW).replace('def validate_ohlcv(',helper+'def validate_ohlcv(',1)
            files={'collectors/__init__.py':b'from pkgutil import extend_path\n__path__=extend_path(__path__,__name__)\n',
                   'collectors/common/__init__.py':b'from pkgutil import extend_path\n__path__=extend_path(__path__,__name__)\n',
                   'collectors/common/locks.py':(REPO/'collectors/common/locks.py').read_bytes(),
                   'collectors/data_health_maintenance.py':text.encode(),'tests/__init__.py':b''}
            for name in ('test_maintenance_lock_wait.py','test_b0_operational_status.py','test_data_health_maintenance.py'):
                files['tests/'+name]=(REPO/'tests'/name).read_bytes()
            buffer=io.BytesIO()
            with zipfile.ZipFile(buffer,'w',compression=zipfile.ZIP_DEFLATED) as archive:
                for name,body in sorted(files.items()):
                    info=zipfile.ZipInfo(name,(1980,1,1,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED
                    archive.writestr(info,body)
            write_once(directory/'code.zip',buffer.getvalue())
            write_once(directory/'artifact.json',js(dict(job=job,image=image,baseline_module_sha256=baseline,
                baseline_lock_sha256=OLD_LOCK_SHA,zip_sha256=sha(buffer.getvalue()),
                files_sha256={n:sha(b) for n,b in files.items()})))
            write_once(directory/'bootstrap.py',(REPO/'tools/maintenance_heartbeat_bootstrap.py').read_bytes())
        bootstrap='/app/releases/'+str((directory/'bootstrap.py').relative_to(RUNTIME/'releases'))
        command=['exec',container,'python','-B','-c',
                 'import resource,runpy,sys;resource.setrlimit(resource.RLIMIT_CPU,(120,120));sys.argv=sys.argv[1:];runpy.run_path(sys.argv[0],run_name="__main__")',
                 bootstrap,'--check']
        result=docker(*command,capture_output=True,text=True,timeout=120,check=False)
        log=directory/('test-repeat.log' if (directory/'test.log').exists() else 'test.log')
        write_once(log,(result.stdout+result.stderr).encode())
        if result.returncode:
            print(result.stdout+result.stderr,flush=True);result.check_returncode()
        metadata=json.loads((directory/'artifact.json').read_text())
        results[job]=dict(tests='PASS',artifact_sha256=sha((directory/'artifact.json').read_bytes()),
                          zip_sha256=metadata['zip_sha256'],image=image)
        print(service,'offline tests PASS',flush=True)
    write_once(ROOT/'tests-pass.json',js(results))
    if not args.deploy:return
    from datetime import datetime,timezone
    monitor=json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_text())
    if (monitor['status']!='pass' or monitor.get('blocked_checks') or
            (datetime.now(timezone.utc)-datetime.fromisoformat(monitor['updated_at'])).total_seconds()>180):
        raise RuntimeError('fresh healthy monitor required before two-service update')
    for job,(service,image,baseline) in SERVICES.items():
        container='primus-historical-market-data-'+service+'-1';directory=ROOT/job
        with zipfile.ZipFile(directory/'code.zip') as archive:
            files={name:archive.read(name) for name in ('collectors/common/locks.py','collectors/data_health_maintenance.py')}
        originals={'collectors/common/locks.py':(directory/'original-locks.py').read_bytes(),
                   'collectors/data_health_maintenance.py':(directory/'original-data_health_maintenance.py').read_bytes()}
        observed=docker('exec',container,'python','-B','-c',
            'import hashlib,json;from pathlib import Path;print(json.dumps({p:hashlib.sha256(Path("/app",p).read_bytes()).hexdigest() for p in '+repr(list(files))+'}))',capture_output=True,text=True)
        if json.loads(observed.stdout)!={name:sha(body) for name,body in originals.items()}:
            raise RuntimeError('maintenance source changed before deployment')
        docker('stop','--time','30',container,timeout=45,capture_output=True)
        try:
            copy_modules(container,files)
        except BaseException:
            copy_modules(container,originals);docker('start',container,capture_output=True);raise
        docker('start',container,capture_output=True,timeout=30)
        observed=docker('exec',container,'python','-B','-c',
            'import hashlib,json;from pathlib import Path;print(json.dumps({p:hashlib.sha256(Path("/app",p).read_bytes()).hexdigest() for p in '+repr(list(files))+'}))',capture_output=True,text=True)
        if json.loads(observed.stdout)!={name:sha(body) for name,body in files.items()}:
            raise RuntimeError('post-deploy module hash mismatch')
        actual=docker('inspect','--format','{{.Image}}',container,capture_output=True,text=True).stdout.strip()
        if actual!=image:raise RuntimeError('image identity must not change')
        print('DEPLOYED_ONLY',service,'same container/image',image,flush=True)
    write_once(ROOT/'deployed.json',js(dict(status='DEPLOYED_TWO_DAILY_ONLY',services=results)))

if __name__=='__main__':main()
