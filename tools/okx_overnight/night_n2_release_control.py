"""N203: frozen offline preparation -> native-user gates -> exact additive CAS.

Only three accepted venue branches qualify. The non-book fit refusal remains
blocked. No fetch, image build, user-environment install, retry or raw cleanup.
"""
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import io
import json
import math
import os
from pathlib import Path
import pwd
import resource
import subprocess
import tarfile
import time

from collectors.okx.numeric_archive import sha, atomic_json, sync_dir
from collectors.okx.history_ingest import encoded
from collectors.okx.core30 import monitor_health
from storage_manifest import write_release_manifest, validate_accepted_release_manifest
from tools.okx_overnight import night_n2 as n, a1_meter as meter
from tools.okx_overnight import n03_bundle as bundle, n03_acl as acl, n03_package as package
from tools.okx_overnight import n03_shadow as shadow
from tools.okx_overnight import night_n2_release_data as data
from tools.okx_overnight.night_n2_release_worker import TESTS, fixture_program
from tools.okx_overnight.n02_tests import normal_slot, inspect
from tools.okx_overnight.authority import exclusive_json, exclusive_bytes, host_admission
from tools.okx_overnight.night_n2_observe import ACTIVATION_SHA
from tools.run_okx_nonbook_t1_20261112 import IMAGE, IDENTITY, LEASES

PRIOR = n.RUN/'n203-v2'
OUT = n.RUN/'n203-v3'
PREP_STARTED = 1794593400  #18:10UTC lower bound before first N203 contract review.
DEADLINE = min(PREP_STARTED+3600, n.DEADLINE)
SLICE = 'primus-build-n2release.slice'
CG = Path('/sys/fs/cgroup/primus.slice/primus-build.slice')/SLICE
PHYSICAL = Path('/mnt/primus_market_data_01/primus/historical-market-data')
WHEELHOUSE = n.RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse'
MINUTE = n.RUNTIME/'state/okx_historical/phase_venue_compat/20261113-v03r1-v1'
ACCEPTED = n.RUN/'n202-v2'
VERSION = '0.1.0rc12'
NAME = 'primus-hmd-okx-n2-20261114-n203-a2'
MANIFEST = n.RUNTIME/'storage/_primus_metadata/release_manifest.json'


def source():
    _, draft = bundle.source(n.REPO, version=VERSION, extra_roots=(
        'tools/okx_overnight/night_n2_release_control.py',
        'tools/okx_overnight/night_n2_release_worker.py',
        'tests/test_okx_n2_release_finalizer.py',
        'tests/liquidity_pilot/__init__.py',
        'collectors/okx/liquidity_pilot/liquidity_parquet.py',
        'collectors/okx/liquidity_pilot/reader_candidate.py',
        *[name.replace('.', '/')+'.py' for name in TESTS]))
    names = sorted(draft['source_sha256'])
    # Read ONLY these committed code assets in one local Git operation. Dirty
    # README/collector changes owned by other work never enter the bundle.
    raw = subprocess.check_output(['git','archive','--format=tar','HEAD','--',*names])
    files = {}
    with tarfile.open(fileobj=io.BytesIO(raw)) as archive:
        for member in archive:
            if member.isdir(): continue
            n.require(member.isfile() and member.name in names and member.size<=n.MIB,
                      'N203_COMMITTED_CODE_ASSET_ONLY')
            files[member.name]=archive.extractfile(member).read()
    n.require(set(files)==set(names), 'N203_COMMITTED_SOURCE_CLOSURE_COMPLETE')
    return bundle.pack(files,version=VERSION)


def inputs():
    result = json.loads((ACCEPTED/'result.json').read_bytes())
    completed = json.loads((ACCEPTED/'completion.json').read_bytes())
    core = json.loads((n.RUN/'v04-independent-v1/completion.json').read_bytes())
    core_result = json.loads((n.RUN/'v04/v04-result.json').read_bytes())
    n.require(sha(ACCEPTED/'result.json')==completed['result_sha256']==
        '23b07e88e7b4f13e33f7e0cc56767e157b9d43458b61cef5a8c94e7a07242aac'
        and sha(n.RUN/'v04/v04-result.json')==core['result_sha256']==
        'f6eb476875831706196a452df3aa0f2b35f32e881143d2a887401303efbde8c2'
        and result['status']=='ACCEPTED_SUBSET_WITH_DECLARED_EXCLUSIONS'
        and result['benchmark_status']=='N202_PRIVATE_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLIC_ENDPOINT'
        and sha(ACCEPTED/'private-index.sqlite')==result['private_index']['sha256']
        and sha(MINUTE/'journal/journal.sqlite')==core_result['journal_sha256'],
        'N203_EXACT_ACTUAL_ACCEPTED_BRANCH_PINS')
    for cid in (completed['container_id'],core['terminal']['container_id']):
        actual=inspect(cid)
        n.require(actual['State']['Status']=='exited' and actual['State']['ExitCode']==0
            and not actual['State']['OOMKilled'] and actual['RestartCount']==0, 'N203_ACTUAL_ACCEPTED_TERMINALS')
    return dict(n202_result_sha256=completed['result_sha256'],core5_result_sha256=core['result_sha256'],
        private_index_sha256=result['private_index']['sha256'],minute_journal_sha256=core_result['journal_sha256'],
        excluded_ids=sorted(record['symbol'] for record in result['exclusions']))


def mounts():
    return ((PHYSICAL,str(n.RUNTIME),False),(n.RUNTIME/'state/monitoring','/monitor',True),
        (n.RUNTIME/'state/locks','/locks',False),(n.RUNTIME/'logs','/local-check',True),
        (OUT,'/out',False),(OUT/'source.zip','/source.zip',True),(PRIOR/'work','/previous-work',True),
        (n.RUN/'activation.json','/activation.json',True),(OUT/'manifest-before.json','/storage-before.json',True),
        (ACCEPTED,'/r2accepted',True),(MINUTE,'/minute',True),(WHEELHOUSE,'/wheelhouse',True),
        (IDENTITY,'/identity.json',True),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',True),
        *[(p,f'/lease-{i}.lock',False) for i,p in enumerate(LEASES)])


def bootstrap(pin):
    return ('import hashlib,sys,os,zipfile;from pathlib import Path;'
        "p=Path('/source.zip');"+f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(p);names=z.namelist();assert len(names)==len(set(names));'
        "assert all(not Path(k).is_absolute() and '..' not in Path(k).parts and '\\\\' not in k for k in names);"
        'assert sum(i.file_size for i in z.infolist())<=4194304;'
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        'from tools.okx_overnight.night_n2_release_worker import main;main()')


def argv(pin):
    command=['sudo','-n','docker','run','-d','--pull','never','--name',NAME,'--restart','no',
        '--read-only','--network','none','--cgroup-parent',SLICE,'--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1','--memory','2g','--memory-swap','2g',
        '--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,noexec,size=32m',
        '--log-opt','max-size=2m','--log-opt','max-file=2','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1','-e','TMPDIR=/out/_scratch']
    for p,target,ro in mounts():command+=['--mount',f'type=bind,src={p},dst={target}'+(',readonly' if ro else '')]
    return command+['--entrypoint','python',IMAGE,'-I','-B','-c',bootstrap(pin)]


def worker_identity(actual,reg,cid):
    h,s,cfg=actual['HostConfig'],actual['State'],actual['Config']
    n.require(actual['Id']==cid and actual['Image']==IMAGE and actual['RestartCount']==0
        and h['NanoCpus']==10**9 and h['Memory']==h['MemorySwap']==2*n.GIB and h['PidsLimit']==128
        and h['ReadonlyRootfs'] and h['NetworkMode']=='none' and h['CgroupParent']==SLICE
        and h['CapDrop']==['ALL'] and h['SecurityOpt']==['no-new-privileges']
        and h['RestartPolicy']['Name']=='no' and cfg['User']=='1000:1000'
        and cfg['Cmd']==['-I','-B','-c',bootstrap(reg['source_zip_sha256'])]
        and {(m['Source'],m['Destination'],not m['RW']) for m in actual['Mounts'] if m['Type']=='bind'}
            =={(str(p),t,ro) for p,t,ro in mounts()}, 'N203_ACTUAL_EXACT_WORKER')
    n.require(not any(s[k] for k in ('OOMKilled','Dead','Paused','Restarting','Error')), 'N203_UNCLEAN_HARD_STOP')
    return s


def probe_program(mode,prepared):
    wheel=str(n.RUNTIME/'storage'/prepared['wheel']['path'])
    config=dict(mode=mode,wheel=wheel,pin=prepared['wheel']['sha256'],root=str(n.RUNTIME/'storage'),
        entries=prepared['entries'],private=str(n.RUN),deadline=DEADLINE)
    return '''import os,sys,json,hashlib,errno,pwd,sqlite3,datetime as dt,resource,time
from pathlib import Path
c=%r
assert time.time()<c['deadline']-60
user=pwd.getpwuid(os.getuid()).pw_name
assert user in ('bobby','thanhvuong') and str(Path.cwd())=='/home/'+user+'/pool_alpha'
assert set(line.split(':')[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:])=={'lo'}
assert hashlib.sha256(Path(c['wheel']).read_bytes()).hexdigest()==c['pin']
import importlib.metadata
versions={k:importlib.metadata.version(k) for k in ('duckdb','pandas','pyarrow')}
assert versions=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
sys.path.insert(0,c['wheel'])
import data_loader
assert data_loader.__file__.startswith(c['wheel']+'/')
root=Path(c['root']);queries=[];denials=[]
for entry in c['entries']:
 ref=entry['release_index_reference'];release=root/ref['path']
 assert hashlib.sha256(release.read_bytes()).hexdigest()==ref['sha256']
 doc=json.loads(release.read_bytes());index=root/doc['index']['path']
 assert hashlib.sha256(index.read_bytes()).hexdigest()==doc['index']['sha256']
 with sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1',uri=True) as db:
  sample=root/db.execute('SELECT path FROM parts LIMIT 1').fetchone()[0]
 with sample.open('rb') as stream:assert stream.read(4)==b'PAR1'
 if user=='thanhvuong':
  for p in (sample,index,release,Path(c['wheel'])):
   try:fd=os.open(p,os.O_WRONLY|os.O_NONBLOCK)
   except PermissionError as exc:assert exc.errno==errno.EACCES;denials.append(str(p))
   else:os.close(fd);raise AssertionError('reader unexpectedly writable')
if user=='thanhvuong':
 try:list(Path(c['private']).iterdir())
 except PermissionError as exc:assert exc.errno==errno.EACCES
 else:raise AssertionError('private state unexpectedly accessible')
if c['mode']=='endpoint':
 from data_loader import CryptoOKX1m,OKXFuturesMetrics5m,OKXDailyMatrix,CryptoBinance1m
 for cls in (CryptoOKX1m,OKXFuturesMetrics5m,OKXDailyMatrix):
  r=cls(storage_root=root);cov=r.coverage('ETH-USDT-SWAP');q=dict(start_ms=cov['first_ms'],end_ms=cov['last_ms']+1,max_rows=16,max_bytes=262144)
  a=r.page('ETH-USDT-SWAP',**q);assert a['rows']>0
  if a['cursor']:
   b=r.page('ETH-USDT-SWAP',**q,cursor=a['cursor']);assert b['rows']>0 and b['table']['time'][0].as_py()>a['table']['time'][-1].as_py()
  assert not cov['source_history_complete']
  queries.append(dict(dataset_id=r.DATASET_ID,rows=cov['rows'],snapshot_id=r.snapshot_id,page_rows=a['rows']))
 m=OKXDailyMatrix(storage_root=root);cov=m.coverage('ETH-USDT-SWAP');stamp=dt.datetime.fromtimestamp(cov['last_ms']/1000,dt.timezone.utc).isoformat()
 features=m.load_features(['open','high','low','close','volume','quote_volume'],symbols=['ETH-USDT-SWAP'],start_date=stamp,end_date=stamp)
 assert len(features)==6 and all(len(v)==1 for v in features.values())
 try:m.load('close',symbols=['ETH-USDT-SWAP'],start_date=stamp,end_date=stamp,universe='core5_usdt_swap',strict_pit=True)
 except ValueError:pass
 else:raise AssertionError('PIT incorrectly accepted')
 bars=CryptoOKX1m(storage_root=root);cov=bars.coverage('ETH-USDT-SWAP');start=dt.datetime.fromtimestamp(cov['first_ms']/1000,dt.timezone.utc);end=start+dt.timedelta(minutes=59)
 result=bars.load_resampled('ETH-USDT-SWAP',timeframe='15min',start_date=start,end_date=end,columns='full');assert len(result)==4
print(json.dumps(dict(status='ACTUAL_N2_USER_'+c['mode'].upper()+'_PASS',user=user,uid=os.getuid(),gid=os.getgid(),groups=sorted(os.getgroups()),codec_versions=versions,queries=queries,denied_write_count=len(denials),environment_changed=False,cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime)))
''' % config


def native(name,mode,code,*,reg,guard):
    user=reg['users'][name];unit=NAME+'-'+mode+'-'+name
    command=['sudo','-n','systemd-run','--unit='+unit,'--wait','--pipe','--collect',
        '--uid='+str(user['uid']),'--gid='+str(user['gid']),'--working-directory=/home/'+name+'/pool_alpha',
        '--property=Slice='+SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec=120',
        '--property=Restart=no','--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes',
        '--property=CapabilityBoundingSet=','--property=AmbientCapabilities=',
        '--property=ProtectSystem=strict','--property=ReadOnlyPaths=/home/'+name+'/pool_alpha',
        '--property=ReadWritePaths='+str(n.RUNTIME/'storage')+' '+str(OUT/'_scratch'),
        '--property=SupplementaryGroups='+' '.join(map(str,user['groups'])),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '--setenv=OMP_NUM_THREADS=1','--setenv=TMPDIR='+str(OUT/'_scratch'),
        '/home/'+name+'/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    exclusive_json(OUT/(mode+'-'+name+'-command.json'),dict(argv=command,source_sha256=hashlib.sha256(code.encode()).hexdigest()))
    began=time.monotonic()
    with (OUT/(mode+'-'+name+'.stdout')).open('xb') as out,(OUT/(mode+'-'+name+'.stderr')).open('xb') as err:
        process=subprocess.Popen(command,stdin=subprocess.DEVNULL,stdout=out,stderr=err)
        while process.poll() is None:
            guard();n.require(time.monotonic()-began<135,'N203_NATIVE_FINITE_CLIENT_WAIT');time.sleep(.5)
    n.require(process.returncode==0,'N203_NATIVE_USER_PROBE_FAILED:'+mode+':'+name)
    log=OUT/(mode+'-'+name+'.stdout');n.require(log.stat().st_size<=2*n.MIB,'N203_NATIVE_LOG_CAP')
    result=json.loads(log.read_bytes().splitlines()[-1])
    if mode!='fixtures':
        n.require(result['uid']==user['uid'] and result['gid']==user['gid'] and result['groups']==user['groups']
            and result['environment_changed'] is False and (name!='thanhvuong' or result['denied_write_count']>=12),
            'N203_ACTUAL_NATIVE_USER_AND_DENIALS')
    else:n.require(result['failures']==result['errors']==result['skipped']==0,'N203_NATIVE_INSTALLED_WHEEL_REGRESSION')
    exclusive_json(OUT/(mode+'-'+name+'-receipt.json'),result);return result


def settled_debit(reg, prepared):
    """Controller handoff keeps all worker cost, including conservative reserves."""
    n.require(reg['worker_start_ordinal']==2
        and prepared['status']=='N203_PRIVATE_PREPARATION_PASS_NOT_PUBLICATION',
        'N203_FINALIZER_ACTUAL_PREPARATION_REQUIRED')
    measured=prepared['resources']['cpu_seconds_charged']
    n.require(n.finite(measured) and reg['cpu_debit']<=measured<3490,
              'N203_FINALIZER_NO_RESET_OR_EXHAUSTED_CPU')
    return math.ceil(measured)+100


def run(*, finalize_only=False):
    normal_slot();reg=json.loads((OUT/'registration.json').read_bytes());n.validate_activation(json.loads((n.RUN/'activation.json').read_bytes()),now=time.time())
    own=Path(Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]).name
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own,'CPUQuota=25%',
        'MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,timeout=15)
    resource.setrlimit(resource.RLIMIT_CPU,(240,250))
    for command in (['sudo','-n','systemctl','set-property','--runtime',SLICE,'CPUQuota=100%',
        'MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0','TasksMax=128'],['sudo','-n','systemctl','start',SLICE]):
        subprocess.run(command,check=True,timeout=20)
    expected={'cpu.max':'100000 100000','memory.max':str(2*n.GIB),'memory.swap.max':'0','pids.max':'128'}
    n.require(all((CG/k).read_text().strip()==v for k,v in expected.items())
        and (CG.parent/'cpu.max').read_text().strip()=='300000 100000'
        and int((CG.parent/'memory.max').read_text())==8*n.GIB
        and int((CG.parent/'memory.current').read_text())+2*n.GIB<=8*n.GIB,'N203_SHARED_AND_PHASE_CAPS')
    start_cpu=int(dict(line.split() for line in (CG/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    continuing=finalize_only and (OUT/'finalizer-admission.json').exists()
    expected_manifest=reg['manifest_sha256'];logical=8*n.GIB if continuing else 0
    prepared=None;cpu_debit=reg['cpu_debit'];last_guard=-float('inf')
    if finalize_only:
        prepared=json.loads((OUT/'prepared.json').read_bytes())
        cpu_debit=settled_debit(reg,prepared)
    def guard():
        nonlocal last_guard
        n.require(time.time()<DEADLINE-60,'N203_ORIGINAL_DEADLINE_ALWAYS')
        if prepared:n.require(prepared['resources']['read_bytes_charged']+logical<128*n.GIB-8*n.MIB,'N203_TOTAL_READ_CAP')
        if time.monotonic()-last_guard<1:return
        normal_slot();host_admission(bulk=OUT,local=n.RUNTIME/'logs',headroom=False)
        n.require(time.time()<DEADLINE-60 and sha(MANIFEST)==expected_manifest
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==n.BOOT
            and sha(IDENTITY)==reg['identity_sha256'] and sha('/etc/primus-hmd-volume/policy.json')==reg['policy_sha256']
            and monitor_health(n.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'N203_FRESH_CONTROLLER_GUARDS')
        stats=dict(line.split() for line in (CG/'cpu.stat').read_text().splitlines())
        allocation=meter.allocation(OUT)
        n.require(cpu_debit+int(stats['usage_usec'])/1e6-start_cpu<3540
            and int(dict(line.split() for line in (CG/'memory.events').read_text().splitlines())['oom_kill'])==0
            and allocation['output_bytes']+reg['output_debit']<n.GIB-8*n.MIB
            and allocation['temp_bytes']<=n.GIB,'N203_PHASE_TOTALS_NO_OOM')
        last_guard=time.monotonic()
    def charge(count):
        nonlocal logical
        logical+=count;guard()
    try:
        guard();n.require(inputs()=={k:reg[k] for k in ('n202_result_sha256','core5_result_sha256',
            'private_index_sha256','minute_journal_sha256','excluded_ids')},'N203_FRESH_SETTLED_PINS')
        if finalize_only:
            previous=json.loads((OUT/'controller-stop.json').read_bytes())
            n.require(previous['reason']=='A1_METER_IMMUTABLE_FILE_DISAPPEARED'
                and previous['manifest_sha256']==reg['manifest_sha256']
                and sha(OUT/'source.zip')==reg['source_zip_sha256']
                and not (OUT/'cas-receipt.json').exists(),'N203_EXACT_PRE_PUBLIC_CONTROLLER_HANDOFF')
            cid=json.loads((OUT/'launch.json').read_bytes())['container_id']
            actual=inspect(cid);state=worker_identity(actual,reg,cid)
            n.require(state['Status']=='exited' and state['ExitCode']==0,
                'N203_SAME_WORKER_ACTUAL_CLEAN_TERMINAL_NOT_RETRY')
            if continuing:
                stopped=json.loads((OUT/'finalizer-stop.json').read_bytes())
                n.require(stopped['error_type']=='KeyboardInterrupt'
                    and stopped['manifest_sha256']==reg['manifest_sha256']
                    and not (OUT/'finalizer-resume-admission.json').exists(),
                    'N203_ONE_SETTLED_GRACEFUL_METADATA_CONTINUATION_ONLY')
            exclusive_json(OUT/('finalizer-resume-admission.json' if continuing else 'finalizer-admission.json'),dict(epoch=time.time(),container_id=cid,
                prepared_sha256=sha(OUT/'prepared.json'),retained_cpu_debit=cpu_debit,
                retained_read_bytes_charged=prepared['resources']['read_bytes_charged'],
                retained_finalizer_read_reservation_bytes=8*n.GIB if continuing else 0,
                source_zip_sha256=reg['source_zip_sha256'],worker_starts_total=2,
                additional_worker_starts=0,same_deadline_epoch=DEADLINE))
        else:
            command=argv(reg['source_zip_sha256']);exclusive_json(OUT/'worker-command.json',dict(argv=command))
            cid=subprocess.check_output(command,text=True,timeout=45).strip()
            exclusive_json(OUT/'launch.json',dict(container_id=cid,launched_epoch=time.time()))
        while True:
            actual=inspect(cid);state=worker_identity(actual,reg,cid)
            if not state['Running']:break
            guard();time.sleep(10)
        if (OUT/'actual-terminal.json').exists():
            old_terminal=json.loads((OUT/'actual-terminal.json').read_bytes())
            n.require(old_terminal['Id']==actual['Id'] and old_terminal['State']==actual['State'],
                'N203_REUSE_SAME_SETTLED_TERMINAL')
        else:exclusive_json(OUT/'actual-terminal.json',actual)
        logs=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=20)
        n.require(len(logs)<=8*n.MIB,'N203_WORKER_LOG_CAP')
        if (OUT/'container.log').exists():n.require((OUT/'container.log').read_bytes()==logs,'N203_REUSE_SETTLED_LOG')
        else:exclusive_bytes(OUT/'container.log',logs)
        n.require(state['Status']=='exited' and state['ExitCode']==0,'N203_PRIVATE_WORKER_ACTUAL_EXIT_ZERO')
        prepared=json.loads((OUT/'prepared.json').read_bytes())
        n.require(prepared['status']=='N203_PRIVATE_PREPARATION_PASS_NOT_PUBLICATION'
            and prepared['registration_sha256']==sha(OUT/'registration.json'),'N203_ACTUAL_PREPARATION_PIN')
        guard();probes={}
        # Real installed-target regression with the declared consumer codecs24,
        # using Bobby's existing interpreter without changing his environment.
        fixture_code=fixture_program(PRIOR/'work/installed',OUT/'source.zip','24.0.0')
        if continuing:
            receipt=json.loads((OUT/'fixtures-bobby-receipt.json').read_bytes())
            command=json.loads((OUT/'fixtures-bobby-command.json').read_bytes())
            n.require(command['source_sha256']==hashlib.sha256(fixture_code.encode()).hexdigest()
                and receipt['failures']==receipt['errors']==receipt['skipped']==0
                and receipt['tests']==103 and receipt['codec_versions']==
                    {'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'},
                'N203_REUSE_MATCHING_ACTUAL_COMPLETED_CONSUMER_FIXTURES')
            probes['fixtures-bobby']=receipt
        else:
            charge(4*n.GIB)
            probes['fixtures-bobby']=native('bobby','fixtures',fixture_code,reg=reg,guard=guard)
        with ExitStack() as stack:
            for path in [n.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES]:
                handle=stack.enter_context(open(path,'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            storage=PHYSICAL/'storage';candidate=PHYSICAL/OUT.relative_to(n.RUNTIME)/'work/shadow'
            # SAME physical parent mapping; never link across bind-mount IDs.
            for dataset in (data.DAILY_ID,data.METRICS_ID,data.OHLCV_ID):
                folder=candidate/data.prefix(dataset);target=storage/data.prefix(dataset)
                n.require(not target.exists() or continuing and target.is_dir() and not target.is_symlink(),
                    'N203_NEW_OR_EXACT_UNPUBLISHED_PARTIAL_SNAPSHOT_ONLY')
                parents=[];node=target
                while not node.exists():parents.append(node);node=node.parent
                for node in reversed(parents):node.mkdir(mode=0o750);acl.grant_read(node,guard=guard)
                for file in sorted(folder.iterdir()):
                    n.require(file.is_file() and not file.is_symlink(),'N203_PUBLIC_IMMUTABLE_REGULAR_FILE')
                    before=file.stat();shadow.content(file,sha(file),before=before,guard=guard,charge=charge)
                    if (target/file.name).exists():
                        n.require(continuing and file.samefile(target/file.name),
                            'N203_REUSE_EXACT_SAME_INODE_UNPUBLISHED_LINK')
                    else:shadow.link(file,before,target/file.name)
                    acl.grant_read(target/file.name,guard=guard)
                    post=(target/file.name).stat();shadow.content(target/file.name,sha(file),before=post,guard=guard,charge=charge)
                sync_dir(target)
            for name in ('bobby','thanhvuong'):
                charge(4*n.GIB);probes['acl-'+name]=native(name,'acl',probe_program('acl',prepared),reg=reg,guard=guard)
            proposed=json.loads((OUT/'work/shadow/_primus_metadata/release_manifest.json').read_bytes())
            old=json.loads((OUT/'manifest-before.json').read_bytes())
            n.require(proposed['datasets'][:-3]==old['datasets'] and len(proposed['datasets'])==len(old['datasets'])+3
                and {e['dataset_id'] for e in proposed['datasets'][-3:]}=={data.DAILY_ID,data.METRICS_ID,data.OHLCV_ID}
                and all(proposed[k]==v for k,v in old.items() if k not in {'updated_at','datasets','storage'})
                and proposed['storage']==dict(old['storage'],supported_loader_contract_versions=
                    old['storage']['supported_loader_contract_versions']+[data.CONTRACT]),'N203_EXACT_THREE_ENTRY_ALLOWLIST_DIFF')
            guard();lock=stack.enter_context(open(n.RUNTIME/'state/locks/manifest__storage_release.lock','a+'))
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            n.require(sha(MANIFEST)==expected_manifest,'N203_CAS_EXPECTED_MANIFEST')
            write_release_manifest(storage,proposed);expected_manifest=sha(MANIFEST)
            exclusive_json(OUT/'cas-receipt.json',dict(previous_sha256=reg['manifest_sha256'],manifest_sha256=expected_manifest,
                added_datasets=[e['dataset_id'] for e in prepared['entries']],epoch=time.time()))
            for name in ('bobby','thanhvuong'):
                charge(4*n.GIB);probes['endpoint-'+name]=native(name,'endpoint',probe_program('endpoint',prepared),reg=reg,guard=guard)
        guard();allocation=meter.allocation(OUT)
        exclusive_json(OUT/'completion.json',dict(status='N203_THREE_VENUE_DATASETS_PUBLIC_NATIVE_USERS_PASS',
            manifest_sha256=expected_manifest,previous_manifest_sha256=reg['manifest_sha256'],
            entries=prepared['entries'],wheel=prepared['wheel'],probes=probes,
            cpu_seconds_charged=cpu_debit+int(dict(line.split() for line in (CG/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-start_cpu,
            read_bytes_charged=prepared['resources']['read_bytes_charged']+logical,
            output_bytes_charged=allocation['output_bytes']+reg['output_debit'],temp_bytes=allocation['temp_bytes'],
            consumer_released=True,nonbook_released=False,user_environments_changed=False,network_requests=0,raw_deleted=0))
    except BaseException as exc:
        atomic_json(OUT/('finalizer-resume-stop.json' if continuing else 'finalizer-stop.json' if finalize_only else 'controller-stop.json'),dict(status='N203_STOPPED_RETAIN_ALL_NO_AUTOMATIC_RETRY_OR_ROLLBACK',
            reason=str(exc)[:240],error_type=type(exc).__name__,epoch=time.time(),manifest_sha256=sha(MANIFEST),
            original_manifest_sha256=reg['manifest_sha256'],network_requests=0,raw_deleted=0));raise


def install():
    n.require(os.environ.get(n.APPROVAL_ENV)==n.OWNER_REPLY and os.getuid()==1000
        and not OUT.exists() and time.time()<DEADLINE-600,'N203_OWNER_NEW_SCOPE_AND_REMAINING_TIME')
    activation=json.loads((n.RUN/'activation.json').read_bytes());n.validate_activation(activation,now=time.time())
    n.require(sha(n.RUN/'activation.json')==ACTIVATION_SHA and sha(MANIFEST)==n.MANIFEST,'N203_OWNER_MANIFEST_PINS')
    previous=json.loads((PRIOR/'registration.json').read_bytes())
    launch=json.loads((PRIOR/'launch.json').read_bytes());actual=inspect(launch['container_id'])
    failure=json.loads((PRIOR/'failure.json').read_bytes())
    n.require(actual['Id']=='5558d2c0eed81e92b37dae5c4b002cb50d3bf25769ed0bd6460380ba90a2ca05'
        and actual['State']['Status']=='exited' and actual['State']['ExitCode']==1
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0
        and previous['worker_start_ordinal']==1 and not (PRIOR/'prepared.json').exists()
        and sha(PRIOR/'source.zip')=='92ad939f8a065aff01bdfc390eb78e16af438dbc19b37dc9e1e716f54c695a7f'
        and failure['reason']=='N03_PACKAGE_CHILD_FAILED_RETAIN_LOG',
        'N203_ONE_SETTLED_TECHNICAL_CORRECTIVE_ONLY')
    evidence=inputs()
    before=MANIFEST.read_bytes();package.new_reader_version(json.loads(before),VERSION)
    subprocess.run(['sudo','-n','/usr/bin/python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],check=True,timeout=30)
    host_admission(bulk=n.RUN,local=n.RUNTIME/'logs',headroom=True)
    raw,pins=source();users={}
    n.require(pins['reader_sha256']==previous['reader_sha256'],'N203_REUSE_EXACT_COMPLETED_READER_CODE')
    wheel=PRIOR/'work/wheel'/f'primus_historical_market_data-{VERSION}-py3-none-any.whl'
    for relative,pin in pins['reader_sha256'].items():
        n.require(sha(PRIOR/'work/installed'/relative)==pin,'N203_COMPLETED_INSTALLED_TARGET_PIN')
    for name in ('bobby','thanhvuong'):
        user=pwd.getpwnam(name);users[name]=dict(uid=user.pw_uid,gid=user.pw_gid,groups=sorted(os.getgrouplist(name,user.pw_gid)))
    n.require(users['bobby']['uid']==1000 and users['thanhvuong']['uid']==1001
        and 996 in users['thanhvuong']['groups'],'N203_EXISTING_REAL_USERS_ONLY')
    OUT.mkdir(mode=0o750);(OUT/'_scratch').mkdir(mode=0o750)
    exclusive_json(OUT/'bootstrap-predecessor.json',dict(prior_source_sha256=sha(PRIOR/'source.zip'),
        prior_worker_starts=1,reason='COLLECTOR_CODEC_ASSERTION_AND_ZIP_FIXTURE_NAMESPACE',
        previous_terminal=actual['State'],previous_failure=failure,
        native_pretest=dict(tests=84,failures=0,errors=1,skips=0,cpu_seconds=2.608,
            error='ZIP_FIXTURE_NAMESPACE_NOT_PACKAGED',read_reservation_bytes=4*n.GIB),
        retained_cpu_plus_new_preparation_debit=500,
        retained_read_plus_new_preparation_debit=20*n.GIB,
        completed_wheel_reused_without_rebuild=True,stage_clock_and_caps_not_reset=True))
    exclusive_bytes(OUT/'source.zip',raw);exclusive_bytes(OUT/'manifest-before.json',before)
    exclusive_json(OUT/'registration.json',dict(stage='N203',**pins,**evidence,
        activation_sha256=ACTIVATION_SHA,source_zip_sha256=sha(OUT/'source.zip'),manifest_sha256=n.MANIFEST,
        identity_sha256=sha(IDENTITY),policy_sha256=sha('/etc/primus-hmd-volume/policy.json'),
        phase_started_epoch=PREP_STARTED,deadline_epoch=DEADLINE,caps=n.CAPS['N203'],
        cpu_debit=500,read_debit=20*n.GIB,
        output_debit=64*n.MIB+meter.allocation(PRIOR)['output_bytes'],
        users=users,worker_start_ordinal=2,reuse_wheel_sha256=sha(wheel),
        consumer_released=False,network_requests=0,raw_deleted=0))
    code=('import hashlib,sys;from pathlib import Path;'+f'p=Path({str(OUT/"source.zip")!r});'
        f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={sha(OUT/"source.zip")!r};'
        'sys.path.insert(0,str(p));from tools.okx_overnight.night_n2_release_control import run;run()')
    command=['sudo','-n','systemd-run','--unit=primus-hmd-okx-n2-n203-20261114-a2.service','--uid=bobby','--gid=bobby',
        '--slice=primus-build.slice','--property=CPUQuota=25%','--property=MemoryMax=256M','--property=MemorySwapMax=0',
        '--property=TasksMax=64','--property=Restart=no','--property=RuntimeMaxSec='+str(int(DEADLINE-time.time()+30)),
        '--property=WorkingDirectory='+str(n.REPO),'/usr/local/bin/primus-build','--',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    exclusive_json(OUT/'controller-command.json',dict(argv=command));subprocess.run(command,check=True,timeout=30)
    print(json.dumps(dict(status='N203_NORMAL_ADMISSION_REQUESTED_NOT_PUBLISHED',deadline_epoch=DEADLINE,members=len(pins['source_sha256']))))


if __name__=='__main__':install()
