"""Owner-approved finite optimization of SAME60, never a reset/new backfill.

Old source/grants/readers stay untouched. --probe must use primus-build as
Bobby. --prepare/--activate/--run are exact project-root operations.
"""
import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
ROOT=RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
NAME='derivative-optimization-20261111-v2'
FOLDER=ROOT/NAME
OWNERSHIP_RECOVERY=FOLDER/'bootstrap-ownership-recovery1'
BASE=Path('/etc/primus-hmd-volume/resume.py')
BASE_SHA='66ffe4a98c1b6b1b89431896e9dfdddbc81a71ba0a66f81f458c3fb21db1a3ae'
OLD_SHA='8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83'
NEW_SOURCE_SHA='15379ada8f0f316ee1831d2ae5c49b509ecc9f1e52b337b95eb7f5688f194fcf'
R_OLD='37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde'
R_NEW='a8c8ab8efda86c767728eafb8429aa40f8bffba9a46a88c25893f41013588c49'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
DEADLINE=dt.datetime(2026,11,12,12,tzinfo=dt.timezone.utc).timestamp()
sys.path.insert(0,str(REPO))
from collectors.okx.numeric_archive import sha,atomic_json


def require(condition,message):
    if not condition:raise RuntimeError(message)


def once(path,body,*,owner=0):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():require(path.read_bytes()==body,'immutable artifact differs: '+str(path))
    else:
        with path.open('xb') as f:f.write(body);f.flush();os.fsync(f.fileno())
    if os.geteuid()==0:os.chown(path,owner,1000);os.chmod(path,0o640)


def json_bytes(value):return (json.dumps(value,sort_keys=True,indent=2)+'\n').encode()


def load_base():
    require(sha(BASE)==BASE_SHA,'original controller changed')
    spec=importlib.util.spec_from_file_location('frozen_optimizer_controller',BASE)
    saved=sys.argv;sys.argv=[str(BASE),'run']
    try:
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    finally:sys.argv=saved
    return module


def prepare():
    base=load_base();ledger=base.output_ledger(ROOT)
    receipt=json.loads((ROOT/'attempt-result.json').read_text())
    require(ledger.state['status']=='STOPPED' and ledger.state['attempts']==12
        and len(ledger.state['completed'])==22 and receipt==dict(attempt=12,success=False,
            expanded_bytes=93747558400,error='ArchiveError: monitor blocked for300s: MONITORED_CONTROLS_BLOCKED'),
        'exact settled attempt12 health stop required')
    launch=json.loads((ROOT/'volume-launch-attempt-12.json').read_text())
    info=base.inspect(launch['container'])
    require(not info['State']['Running'] and not info['State']['OOMKilled'] and info['State']['ExitCode']==1,
            'cleanly accounted old worker required')
    require(launch['source_sha256']==OLD_SHA and sha(ROOT/'checkpoint-orchestration-20261110/source.zip')==OLD_SHA,
            'old source proof changed')
    FOLDER.mkdir(exist_ok=True);os.chown(FOLDER,0,1000);os.chmod(FOLDER,0o750)
    for n in ('ledger.json','attempt-result.json','volume-launch-attempt-12.json'):
        once(FOLDER/('prior-'+n),(ROOT/n).read_bytes())
    once(FOLDER/'prior-worker-state.json',json_bytes(info['State']))
    with zipfile.ZipFile(ROOT/'checkpoint-orchestration-20261110/source.zip') as z:
        files={n:z.read(n) for n in z.namelist()}
    additions=['collectors/okx/derivative_fastpath.py','tests/test_okx_derivative_fastpath.py',
        'tools/benchmark_okx_derivative_fastpath.py']
    for n in additions:files[n]=(REPO/n).read_bytes()
    b=io.BytesIO()
    with zipfile.ZipFile(b,'w',zipfile.ZIP_DEFLATED) as z:
        for n,body in sorted(files.items()):
            zi=zipfile.ZipInfo(n,(1980,1,1,0,0,0));zi.compress_type=zipfile.ZIP_DEFLATED;z.writestr(zi,body)
    once(FOLDER/'source.zip',b.getvalue())
    once(FOLDER/'source.json',json_bytes(dict(sha256=sha(FOLDER/'source.zip'),prior_sha256=OLD_SHA,
        added_modules=additions,old_zip_members_byte_identical=True)))
    bootstrap=(ROOT/'checkpoint-orchestration-20261110/bootstrap.py').read_text()
    bootstrap=bootstrap.replace("output/'checkpoint-orchestration-20261110/source.json'","output/'"+NAME+"/source.json'")
    bootstrap=bootstrap.replace("output/'checkpoint-orchestration-20261110/source.zip'","output/'"+NAME+"/source.zip'")
    bootstrap=bootstrap.replace("'tests.test_okx_checkpoint_leases'];r=","'tests.test_okx_checkpoint_leases','tests.test_okx_derivative_fastpath'];r=")
    needle="from collectors.okx.derivative_batch import run_batch;run_batch('/output',attempt="
    bootstrap=bootstrap.replace(needle,"from collectors.okx.derivative_fastpath import install;install(parallel=__import__('json').loads(open('/output/"+NAME+"/grant.json').read())['parallel']);from collectors.okx.derivative_batch import run_batch;run_batch('/output',attempt=")
    marker="subprocess.run([python,'-I','-B','-c',program],check=True,timeout=120)"
    bootstrap=bootstrap.replace(marker,marker+"\n        subprocess.run([python,'-I','-B',str(source/'tools/benchmark_okx_derivative_fastpath.py'),'--root','/output','--output','/check/benchmark','--input-root','/input'],check=True,timeout=500)")
    require(NAME+'/source.zip' in bootstrap and 'derivative_fastpath import install' in bootstrap
        and 'tests.test_okx_derivative_fastpath' in bootstrap and 'benchmark_okx' in bootstrap,'bootstrap replacement mismatch')
    compile(bootstrap,'optimized_bootstrap','exec');once(FOLDER/'bootstrap.py',bootstrap.encode())
    check=FOLDER/'check';check.mkdir(exist_ok=True);os.chown(check,1000,1000);os.chmod(check,0o750)
    print(json.dumps(dict(status='OPTIMIZATION_PREPARED',source_sha256=sha(FOLDER/'source.zip'))))


def probe():
    require(os.getuid()==1000,'probe must run as Bobby')
    require('/primus.slice/primus-build.slice/primus-build-' in Path('/proc/self/cgroup').read_text(),
            'probe requires installed primus-build launcher, no bypass')
    name='primus-hmd-okx-optimization-check-20261111-v2'
    packet=json.loads((ROOT/'packet.json').read_text())
    with ExitStack() as stack:
        for path in sorted(packet['locks']):
            f=stack.enter_context(Path(path).open('r+'));fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        args=['sudo','-n','docker','run','-d','--name',name,'--pull','never','--restart','no',
            '--network','none','--read-only','--user','1000:1000','--cap-drop','ALL',
            '--security-opt','no-new-privileges','--cpus','2','--memory','2g','--memory-swap','2g',
            '--pids-limit','128','--tmpfs','/tmp:rw,exec,nosuid,size=768m',
            '-e','PYTHONDONTWRITEBYTECODE=1','-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1']
        for src,dest,ro in [(ROOT,'/output',True),(FOLDER/'check','/check',False),
            (RUNTIME/'state/okx_historical','/input',True),
            (RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse','/wheelhouse',True)]:
            args+=['--mount',f'type=bind,src={src},dst={dest}'+(',readonly' if ro else '')]
        args+=['--entrypoint','python',IMAGE,'-I','-B','/output/'+NAME+'/bootstrap.py','check']
        started=time.monotonic();subprocess.run(args,check=True,timeout=30);last_cpu=0
        while True:
            info=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',name],text=True,timeout=15))[0]
            if not info['State']['Running']:break
            pid=info['State']['Pid']
            program="from pathlib import Path; p=Path('/proc/"+str(pid)+"/cgroup'); r=p.read_text().split(':',2)[2].strip(); print((Path('/sys/fs/cgroup')/r.lstrip('/')/'cpu.stat').read_text())"
            usage=subprocess.check_output(['sudo','-n','python3','-I','-B','-c',program],text=True,timeout=10)
            last_cpu=int(dict(line.split() for line in usage.splitlines())['usage_usec'])/1e6
            if last_cpu>585 or time.monotonic()-started>580:
                subprocess.run(['sudo','-n','docker','stop','--time','0',name],check=True,timeout=20)
                raise RuntimeError('finite isolated probe stopped; preserve evidence, no production start')
            time.sleep(1)
        log=subprocess.check_output(['sudo','-n','docker','logs',name],text=True,timeout=15)
        once(FOLDER/'check/probe.log',log.encode(),owner=1000)
        tests=json.loads((FOLDER/'check/result.json').read_text())
        benchmark=json.loads((FOLDER/'check/benchmark/result.json').read_text())
        require(info['State']['ExitCode']==0 and not info['State']['OOMKilled'] and tests.get('passed')
            and tests.get('skipped')==0 and benchmark.get('status')=='BOUNDED_EQUIVALENCE_BENCHMARK_PASS',
            'exact matching-source tests/benchmark required')
        proof=dict(status='MATCHING_SOURCE_OPTIMIZATION_PROBE_PASS',source_sha256=sha(FOLDER/'source.zip'),
            bootstrap_sha256=sha(FOLDER/'bootstrap.py'),tests=tests,benchmark_sha256=sha(FOLDER/'check/benchmark/result.json'),
            container=name,image=IMAGE,exit_code=0,oom=False,wall_seconds=time.monotonic()-started,
            sampled_cpu_seconds=last_cpu,conservative_cpu_debit=600,conservative_wall_debit=600,
            conservative_expanded_debit=256*1024**2)
        once(FOLDER/'check/probe.json',json_bytes(proof),owner=1000);print(json.dumps(proof),flush=True)


def volume_only():
    require(time.time()<DEADLINE,'original deadline expired')
    subprocess.run(['/usr/bin/python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],
        stdout=subprocess.DEVNULL,check=True,timeout=15)


def probe_exit_proof(info,tests,benchmark):
    """Attest a completed isolated probe; never invent a CPU measurement."""
    state=info['State'];host=info['HostConfig'];config=info['Config']
    name='primus-hmd-okx-optimization-check-20261111-v2'
    require(info['Name']=='/'+name and info['Image']==IMAGE
        and state['Status']=='exited' and not state['Running'] and not state['OOMKilled']
        and not state.get('Dead') and state['ExitCode']==0 and not state.get('Error'),
        'exact clean completed probe required')
    require(config['User']=='1000:1000' and config['Entrypoint']==['python']
        and info['Args']==['-I','-B','/output/'+NAME+'/bootstrap.py','check']
        and host['NanoCpus']==2_000_000_000 and host['Memory']==2*1024**3
        and host['MemorySwap']==2*1024**3 and host['PidsLimit']==128
        and host['NetworkMode']=='none' and host['ReadonlyRootfs']
        and host['CapDrop']==['ALL'] and host['SecurityOpt']==['no-new-privileges']
        and host['RestartPolicy']['Name']=='no'
        and host['Tmpfs']=={'/tmp':'rw,exec,nosuid,size=768m'},'probe isolation/resource drift')
    expected={(str(ROOT),'/output',False),(str(FOLDER/'check'),'/check',True),
        (str(RUNTIME/'state/okx_historical'),'/input',False),
        (str(RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse'),'/wheelhouse',False)}
    require(all(x['Type']=='bind' for x in info['Mounts']) and
        {(x['Source'],x['Destination'],x['RW']) for x in info['Mounts']}==expected,
        'probe mount scope drift')
    def docker_utc(value):
        require(value.endswith('Z'),'Docker UTC timestamp required')
        stamp,_,fraction=value[:-1].partition('.')
        require(not fraction or fraction.isdigit() and len(fraction)<=9,'invalid Docker fractional seconds')
        # System Python3.10 rejects Docker nanoseconds; preserve microseconds
        # explicitly without depending on3.11's broader fromisoformat parser.
        return dt.datetime.strptime(stamp,'%Y-%m-%dT%H:%M:%S').replace(tzinfo=dt.timezone.utc,
            microsecond=int((fraction+'000000')[:6]))
    started=docker_utc(state['StartedAt']);finished=docker_utc(state['FinishedAt'])
    seconds=(finished-started).total_seconds()
    require(0<seconds<=600 and tests.get('passed') is True and tests.get('tests')==76
        and tests.get('failures')==tests.get('errors')==tests.get('skipped')==0,
        'finite76zero-skip source tests required')
    require(benchmark.get('status')=='BOUNDED_EQUIVALENCE_BENCHMARK_PASS'
        and benchmark['expanded_read_bytes']<=256*1024**2
        and benchmark['files_rewritten']==benchmark['new_provider_requests']==0
        and benchmark['shared_manifest_written'] is False
        and {x['family'] for x in benchmark['samples']}=={'ETH-USD-futureschain','ETH-USD-optionchain'}
        and all(x['rows']==100000 and x['all_groups_equal'] and x['all_native_audits_equal']
            and x['exact_parquet_bytes_equal'] for x in benchmark['samples']),
        'exact finite equivalence benchmark missing')
    return dict(status='MATCHING_SOURCE_OPTIMIZATION_PROBE_PASS',container=name,image=IMAGE,
        exit_code=0,oom=False,tests=tests,wall_seconds=seconds,
        receipt_kind='POST_EXIT_CONTAINER_ATTESTATION',continuous_supervisor_receipt_available=False,
        sampled_cpu_seconds=None,conservative_cpu_debit=600,conservative_wall_debit=600,
        conservative_expanded_debit=256*1024**2)


def settle_probe():
    """Read existing successful container only. No test launch or data reread."""
    require(sha(FOLDER/'source.zip')==NEW_SOURCE_SHA,'exact tested source changed')
    with zipfile.ZipFile(FOLDER/'source.zip') as new, \
         zipfile.ZipFile(ROOT/'checkpoint-orchestration-20261110/source.zip') as old:
        require(all(new.read(n)==old.read(n) for n in old.namelist()),'old frozen module differs')
        for n in json.loads((FOLDER/'source.json').read_text())['added_modules']:
            require(new.read(n)==(REPO/n).read_bytes(),'tested optimization source differs: '+n)
    info=json.loads(subprocess.check_output(['/usr/bin/docker','inspect',
        'primus-hmd-okx-optimization-check-20261111-v2'],text=True,timeout=15))[0]
    tests=json.loads((FOLDER/'check/result.json').read_text())
    benchmark=json.loads((FOLDER/'check/benchmark/result.json').read_text())
    proof=probe_exit_proof(info,tests,benchmark)
    proof.update(source_sha256=sha(FOLDER/'source.zip'),bootstrap_sha256=sha(FOLDER/'bootstrap.py'),
        benchmark_sha256=sha(FOLDER/'check/benchmark/result.json'),attested_at=dt.datetime.now(dt.timezone.utc).isoformat())
    log=subprocess.check_output(['/usr/bin/docker','logs',proof['container']],
        text=True,stderr=subprocess.STDOUT,timeout=15)
    require('Ran 76 tests' in log and 'BOUNDED_EQUIVALENCE_BENCHMARK_PASS'==benchmark['status'],
        'completed matching log required')
    for p in (FOLDER/'check').rglob('*'):
        require(not p.is_symlink(),'unexpected probe evidence symlink')
    require(sum(p.stat().st_size for p in (FOLDER/'check').rglob('*') if p.is_file())<128*1024**2,
        'probe retained-output ceiling exceeded')
    once(FOLDER/'check/probe.log',log.encode())
    once(FOLDER/'check/probe.json',json_bytes(proof))
    # Freeze these completed exact evidence files, not production/raw data.
    for p in [FOLDER/'check',*sorted((FOLDER/'check').rglob('*'))]:
        os.chown(p,0,1000);os.chmod(p,0o750 if p.is_dir() else 0o640)
    print(json.dumps(proof),flush=True)


def r_pin_proof(previous,current,audit):
    from collectors.okx.checkpoint_orchestration import metadata_pin
    require(hashlib.sha256(previous).hexdigest()==R_OLD
        and hashlib.sha256(current).hexdigest()==R_NEW,'only exact owner-approved R pin pair admitted')
    require(metadata_pin(previous,current,audit)==R_NEW,'R metadata-only proof failed')
    return dict(status='OWNER_APPROVED_R_MANIFEST_PIN_20261111',previous_sha256=R_OLD,
        manifest_sha256=R_NEW,changed_fields=['binance_daily_matrix.audit_sha256','updated_at'],
        scope_budget_deadline_unchanged=True,canonical_manifest_written=False)


def approve_r_pin():
    require(os.environ.get('PRIMUS_HMD_OKX_R_MANIFEST_PIN_20261111_APPROVED')==R_NEW,
        'exact owner-approved R manifest pin required')
    previous=(ROOT/'manifest-read-pin-20261110/manifest.json').read_bytes()
    current=(RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes()
    audit=(RUNTIME/'state/audits/binance_daily_matrix_phase_e.json').read_bytes()
    proof=r_pin_proof(previous,current,audit)
    for name,body in [('r-prior-manifest.json',previous),('r-approved-manifest.json',current),('r-audit.json',audit)]:
        once(FOLDER/name,body)
    proof['pins']={n:sha(FOLDER/n) for n in ('r-prior-manifest.json','r-approved-manifest.json','r-audit.json')}
    once(FOLDER/'r-manifest-pin.json',json_bytes(proof))
    print(json.dumps(proof),flush=True)


def validate_grant():
    grant=json.loads((FOLDER/'grant.json').read_text())
    for name,expected in grant['pins'].items():require(sha(FOLDER/name)==expected,'optimization proof changed: '+name)
    require(grant['prior_source_sha256']==OLD_SHA and grant['no_scope_budget_change'] is True,
        'optimization authority drift')
    return grant


def activate():
    base=load_base();base.active();ledger=base.refresh_pin()
    require(sha(ROOT/'ledger.json')==sha(FOLDER/'prior-ledger.json'),'settled checkpoint drift')
    proof=json.loads((FOLDER/'check/probe.json').read_text())
    require(proof['status']=='MATCHING_SOURCE_OPTIMIZATION_PROBE_PASS'
        and proof['source_sha256']==sha(FOLDER/'source.zip')
        and proof['bootstrap_sha256']==sha(FOLDER/'bootstrap.py')
        and proof['benchmark_sha256']==sha(FOLDER/'check/benchmark/result.json'),'probe/source mismatch')
    tests=json.loads((FOLDER/'check/result.json').read_text())
    require(tests['passed'] and not tests['skipped'],'zero-skip matching-source tests required')
    bench=json.loads((FOLDER/'check/benchmark/result.json').read_text())
    samples=bench['samples'];serial=sum(x['seconds']['serial'] for x in samples)
    pipeline=sum(x['seconds']['pipeline'] for x in samples);baseline=sum(x['seconds']['baseline'] for x in samples)
    parallel=pipeline<serial
    require(baseline/min(serial,pipeline)>=1.10,'no measured improvement; retain old worker')
    # Conservatively charge the ENTIRE finite probe ceiling, not just sampled
    # CPU. Use original begin/finish API; never reset prior spend/checkpoints.
    ledger.begin();attempt=ledger.state['attempts']
    receipt=dict(attempt=attempt,success=False,error='OWNER_APPROVED_OPTIMIZATION_PROBE_SETTLED',
        expanded_bytes=ledger.state['expanded_bytes']+256*1024**2)
    atomic_json(ROOT/'attempt-result.json',receipt)
    ledger.finish(cpu_seconds=600,wall_seconds=600,expanded_bytes=receipt['expanded_bytes'],success=False)
    atomic_json(ROOT/'progress.json',dict(status='STOPPED',attempt=attempt,completed=22,total=60,
        phase='OPTIMIZATION_PROBE_SETTLED',updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
    once(FOLDER/'probe-debited-ledger.json',(ROOT/'ledger.json').read_bytes())
    grant=dict(status='OWNER_APPROVED_SAME60_OPTIMIZATION_20261111',prior_source_sha256=OLD_SHA,
        source_sha256=sha(FOLDER/'source.zip'),no_scope_budget_change=True,parallel=parallel,
        measured_speedup=baseline/min(serial,pipeline),monitor_wait_seconds=660,
        pins={n:sha(FOLDER/n) for n in ('source.zip','source.json','bootstrap.py','prior-ledger.json',
            'prior-attempt-result.json','prior-volume-launch-attempt-12.json','check/probe.json',
            'check/result.json','check/benchmark/result.json','probe-debited-ledger.json')})
    once(FOLDER/'grant.json',json_bytes(grant));print(json.dumps(grant),flush=True)


def restore_collector_metadata_owner():
    # atomic_json called by root creates root-owned replacements. ONLY these
    # three collector-owned mutable files; protected grants remain root-owned.
    for name in ('ledger.json','attempt-result.json','progress.json'):
        path=ROOT/name
        require(path.is_file() and not path.is_symlink(),'exact collector metadata required')
        os.chown(path,1000,1000);os.chmod(path,0o640)


def settle_bootstrap_ownership():
    """One exact pre-begin launch failure, not recovery of an unclean ledger."""
    base=load_base();base.active();ledger=base.output_ledger(ROOT)
    require(sha(ROOT/'ledger.json')==sha(FOLDER/'probe-debited-ledger.json')
        and ledger.state['status']=='STOPPED' and ledger.state['attempts']==13
        and len(ledger.state['completed'])==22,'exact unchanged probe-debited checkpoint required')
    launch=json.loads((ROOT/'volume-launch-attempt-14.json').read_text())
    name='primus-hmd-okx-derivatives30-volume-20261110-a14';info=base.inspect(name)
    state=info['State']
    require(launch['container']==name and launch['source_sha256']==NEW_SOURCE_SHA
        and info['Image']==IMAGE and not state['Running'] and not state['OOMKilled']
        and state['ExitCode']==1 and info['Config']['User']=='1000:1000'
        and info['Args']==['-I','-B','/output/'+NAME+'/bootstrap.py','run'],
        'exact failed pre-begin source/worker required')
    # This launch lasted0.314s. Bound2CPU by whole seconds+one second margin;
    # the conservative30CPU/30wall debit exceeds this bound.
    started=dt.datetime.strptime(state['StartedAt'][:19],'%Y-%m-%dT%H:%M:%S')
    finished=dt.datetime.strptime(state['FinishedAt'][:19],'%Y-%m-%dT%H:%M:%S')
    require(0<=(finished-started).total_seconds()<10
        and info['HostConfig']['NanoCpus']==2_000_000_000,'finite failed-launch bound required')
    log=subprocess.check_output(['/usr/bin/docker','logs',name],text=True,stderr=subprocess.STDOUT,timeout=15)
    require("PermissionError: [Errno 13] Permission denied: '/output/ledger.json'" in log
        and 'ledger=output_ledger(output);remaining=ledger.begin()' in log,
        'specific pre-begin permission failure required')
    OWNERSHIP_RECOVERY.mkdir(exist_ok=True);os.chown(OWNERSHIP_RECOVERY,0,1000);os.chmod(OWNERSHIP_RECOVERY,0o750)
    for n in ('ledger.json','attempt-result.json','progress.json','volume-launch-attempt-14.json'):
        once(OWNERSHIP_RECOVERY/('prior-'+n),(ROOT/n).read_bytes())
    once(OWNERSHIP_RECOVERY/'worker-state.json',json_bytes(state))
    once(OWNERSHIP_RECOVERY/'worker.log',log.encode())
    prior=dict(ledger.state);ledger.begin();require(ledger.state['attempts']==14,'exact next debit attempt required')
    receipt=dict(attempt=14,success=False,error='OPTIMIZATION_BOOTSTRAP_PERMISSION_FAILURE_SETTLED',
        expanded_bytes=prior['expanded_bytes'])
    atomic_json(ROOT/'attempt-result.json',receipt)
    ledger.finish(cpu_seconds=30,wall_seconds=30,expanded_bytes=prior['expanded_bytes'],success=False)
    atomic_json(ROOT/'progress.json',dict(status='STOPPED',attempt=14,completed=22,total=60,
        phase='BOOTSTRAP_OWNERSHIP_FIXED',updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
    restore_collector_metadata_owner()
    once(OWNERSHIP_RECOVERY/'settled-ledger.json',(ROOT/'ledger.json').read_bytes())
    proof=dict(status='BOOTSTRAP_OWNERSHIP_FIXED_AND_FAILED_LAUNCH_SETTLED',prior_attempt=13,
        settled_attempt=14,completed=22,added_cpu_seconds=30,added_wall_seconds=30,added_expanded_bytes=0,
        completed_parts_changed=False,new_provider_requests=0,canonical_manifest_written=False,
        pins={n:sha(OWNERSHIP_RECOVERY/n) for n in ('prior-ledger.json','prior-attempt-result.json',
            'prior-progress.json','prior-volume-launch-attempt-14.json','worker-state.json','worker.log','settled-ledger.json')})
    once(OWNERSHIP_RECOVERY/'proof.json',json_bytes(proof));print(json.dumps(proof),flush=True)


def run(config,expected):
    require(sha(config)==expected,'root optimizer config changed')
    cfg=json.loads(Path(config).read_text())
    require(sha(__file__)==cfg['controller_sha256'] and sha(FOLDER/'grant.json')==cfg['grant_sha256'],
        'reviewed controller/grant changed')
    for name,digest in cfg['pins'].items():require(sha(name)==digest,'root optimizer input changed: '+name)
    grant=validate_grant();base=load_base();base.active()
    require(sha(ROOT/'ledger.json')==cfg['resume_ledger_sha256'],'activation checkpoint changed')
    # Keep the original controller loop/accounting/serialization; override only
    # this new worker's frozen path and already-validated source preparation.
    original_refresh=base.refresh_pin;original_folder=base.FOLDER
    base.FOLDER=FOLDER;base.NAME=NAME
    base.activate_grant=lambda:validate_grant()
    def refresh_read_pin():
        # Keep the EXISTING delegated Binance audit-only pin chain in its
        # original folder; this does not authorize repinning publisher R.
        base.FOLDER=original_folder
        try:return original_refresh()
        finally:base.FOLDER=FOLDER
    base.refresh_pin=refresh_read_pin
    transport=Path('/etc/primus-hmd-volume/controller-recovery-20261111.py')
    spec=importlib.util.spec_from_file_location('pinned_hmd_read_transport',transport)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    # A healthy active worker can itself wait fail-closed for a transient alert.
    # Supervision reads must not abort merely because that same alert is active.
    base.docker=lambda *a:module.docker_read(*a,guard=volume_only)
    base.run()


def optimized_stop_source(original):
    """New source location, ORIGINAL cooperative pause grant identity."""
    body=original.replace('checkpoint-orchestration-20261110',NAME)
    needle="(r/(name+'.json')).read_bytes()"
    require(body.count(needle)==1,'exact original cooperative grant lookup required')
    body=body.replace(needle,"(r/'checkpoint-orchestration-20261110.json').read_bytes()")
    compile(body,'optimized_cooperative_stop','exec')
    return body


def deploy():
    """Exact existing project units only; source tests/bench must precede this."""
    grant=validate_grant();base=load_base();base.active()
    recovery=json.loads((OWNERSHIP_RECOVERY/'proof.json').read_text())
    require(recovery['status']=='BOOTSTRAP_OWNERSHIP_FIXED_AND_FAILED_LAUNCH_SETTLED'
        and sha(ROOT/'ledger.json')==sha(OWNERSHIP_RECOVERY/'settled-ledger.json'),'activation ledger changed')
    for n,digest in recovery['pins'].items():require(sha(OWNERSHIP_RECOVERY/n)==digest,'bootstrap recovery evidence changed')
    require(not (RUNTIME/'state/okx_historical/phase_h10_derivative_release/activation.json').exists(),
        'R already activated; do not schedule another publisher')
    rpin=json.loads((FOLDER/'r-manifest-pin.json').read_text())
    require(rpin['status']=='OWNER_APPROVED_R_MANIFEST_PIN_20261111'
        and rpin['previous_sha256']==R_OLD and rpin['manifest_sha256']==R_NEW
        and sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==R_NEW,
        'exact approved R pin changed')
    for n,digest in rpin['pins'].items():require(sha(FOLDER/n)==digest,'R pin evidence changed')
    control=Path('/etc/primus-hmd-volume/optimizer-20261111-r1.py')
    stop=Path('/etc/primus-hmd-volume/optimizer-stop-20261111-r1.py')
    once(control,(REPO/'tools/optimize_okx_derivatives30_20261111.py').read_bytes())
    stop_body=optimized_stop_source(Path('/etc/primus-hmd-volume/resume-stop.py').read_text())
    once(stop,stop_body.encode())
    cfg=dict(controller_sha256=sha(control),grant_sha256=sha(FOLDER/'grant.json'),
        resume_ledger_sha256=sha(OWNERSHIP_RECOVERY/'settled-ledger.json'),
        owner_approved=True,scope='SAME60_OPTIMIZATION_NO_NEW_DATA',
        pins={str(p):sha(p) for p in (BASE,Path('/etc/primus-hmd-volume/controller-recovery-20261111.py'),
            stop,FOLDER/'source.zip',FOLDER/'bootstrap.py',FOLDER/'r-manifest-pin.json',
            OWNERSHIP_RECOVERY/'proof.json',OWNERSHIP_RECOVERY/'settled-ledger.json',
            ROOT/'checkpoint-orchestration-20261110/source.zip')})
    cfg_path=Path('/etc/primus-hmd-volume/optimizer-20261111-r1.json');once(cfg_path,json_bytes(cfg))
    # Root-owned queue-v2 is an explicit source amendment. Preserve all112old
    # pins/artifacts. Only reviewed predicate and EXPLICITLY approved metadata
    # pin change; never a mutable latest-manifest refresh.
    previous=RUNTIME/'state/okx_historical/phase_h10_r_pending/20261111-r-v1/config.json'
    queue=previous.parent.parent/'20261111-r-optimization-v3';queue.mkdir(exist_ok=True)
    os.chown(queue,0,1000);os.chmod(queue,0o750)
    old=json.loads(previous.read_text());changed=[]
    allowed=str(REPO/'tools/release_okx_derivatives30.py')
    authority=str(RUNTIME/'storage/_primus_metadata/release_manifest.json')
    for path,digest in old['pins'].items():
        if sha(path)!=digest:
            require(path in (allowed,authority),'unrelated R pin drift: '+path);changed.append(path)
    require(set(changed)=={allowed,authority} and old['pins'][authority]==R_OLD,
        'exact R source+approved manifest amendment required')
    spec=importlib.util.spec_from_file_location('reviewed_r_source',REPO/'tools/release_okx_derivatives30.py')
    release=importlib.util.module_from_spec(spec);spec.loader.exec_module(release)
    require(release.PRIOR_SHA==R_NEW,'R publisher must use exact approved prior pin')
    source,hashes=release.sources();once(queue/'source.zip',source)
    new=dict(old);new['pins']=dict(old['pins'])
    new['pins'][allowed]=sha(allowed)
    new['pins'][authority]=R_NEW
    new['pins'].update({str(REPO/n):digest for n,digest in hashes.items()})
    for path in (cfg_path,control,stop,FOLDER/'grant.json',FOLDER/'r-manifest-pin.json',
            Path('/etc/primus-hmd-volume/optimizer-20261111.json'),OWNERSHIP_RECOVERY/'proof.json',
            REPO/'tools/optimize_okx_derivatives30_20261111.py',
            REPO/'tests/test_hmd_converter_optimization.py',queue/'source.zip'):
        new['pins'][str(path)]=sha(path)
    new.update(source_zip_sha256=hashlib.sha256(source).hexdigest(),
        optimization_amendment=dict(previous_config_sha256=sha(previous),changed_old_pins=changed,
            grant_sha256=sha(FOLDER/'grant.json'),r_pin_proof_sha256=sha(FOLDER/'r-manifest-pin.json'),
            scope_and_limits_unchanged=True))
    once(queue/'config.json',json_bytes(new))
    dropin=Path('/etc/systemd/system/primus-hmd-derivatives30-volume-20261110.service.d/20261111-z-optimization-r1.conf')
    text='[Service]\nEnvironment=PRIMUS_HMD_OKX_OPTIMIZATION_20261111_APPROVED=approved\nExecStart=\n'
    text+=f'ExecStart=/usr/bin/python3 -I -B {control} run --config {cfg_path} --config-sha256 {sha(cfg_path)}\n'
    text+=f'ExecStop=\nExecStop=/usr/bin/python3 -I -B {stop}\n'
    once(dropin,text.encode())
    subprocess.run(['systemctl','daemon-reload'],check=True,timeout=30)
    subprocess.run(['systemctl','start','primus-hmd-derivatives30-volume-20261110.service'],check=True,timeout=30)
    # Same existing finite R waiter, not a publisher retry; no R activation yet.
    subprocess.run(['systemctl','reset-failed','primus-hmd-okx-native-r-20261111.service'],check=False)
    argv=['systemd-run','--unit=primus-hmd-okx-native-r-20261111.service','--uid=1000','--gid=1000',
        '--property=CPUQuota=50%','--property=MemoryMax=1G','--property=MemorySwapMax=0',
        '--property=TasksMax=128','--property=Restart=no','--property=WorkingDirectory='+str(REPO),
        '--setenv=PRIMUS_HMD_OKX_DERIVATIVE_RELEASE_APPROVED=approved',
        '/usr/bin/python3','-I','-B',str(REPO/'tools/wait_okx_derivatives30_release_20261111.py'),
        str(queue/'config.json'),sha(queue/'config.json')]
    subprocess.run(argv,check=True,timeout=30)
    once(FOLDER/'deployment-r1.json',json_bytes(dict(status='OPTIMIZED_CONTROLLER_AND_R_WAITER_STARTED',
        source_sha256=grant['source_sha256'],parallel=grant['parallel'],config_sha256=sha(cfg_path),
        r_config_sha256=sha(queue/'config.json'),canonical_manifest_written=False,new_provider_requests=0)))
    print(json.dumps(dict(status='OPTIMIZED_CONTROLLER_AND_R_WAITER_STARTED',parallel=grant['parallel'])),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('action',choices=('prepare','probe','settle-probe','approve-r-pin','activate','settle-bootstrap-ownership','deploy','run'))
    p.add_argument('--config');p.add_argument('--config-sha256');a=p.parse_args()
    require(os.environ.get('PRIMUS_HMD_OKX_OPTIMIZATION_20261111_APPROVED')=='approved','exact owner optimization approval required')
    if a.action=='probe':return probe()
    require(os.geteuid()==0,'root project control operation required')
    os.umask(0o027)
    if a.action=='prepare':prepare()
    elif a.action=='settle-probe':settle_probe()
    elif a.action=='approve-r-pin':approve_r_pin()
    elif a.action=='activate':activate()
    elif a.action=='settle-bootstrap-ownership':settle_bootstrap_ownership()
    elif a.action=='deploy':deploy()
    else:run(a.config,a.config_sha256)


if __name__=='__main__':main()
