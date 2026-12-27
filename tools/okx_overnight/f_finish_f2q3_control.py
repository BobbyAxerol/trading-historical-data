"""One publication-only controller. No data-worker factory or retry path.

Full packet is reserved nonrefundably. Fresh native tests, entire shard hashes,
actual terminal/profile, user ACL/query receipts and exact one-dataset CAS
are independent gates. Old runtime/ledgers/source maps stay immutable.
"""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import time
import zipfile

from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from collectors.okx.snapshot_catalog import project_advance
from loaders.okx_venue import OHLCV_ID,CONTRACT
from storage_manifest import read_release_manifest,write_release_manifest
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight import f_finish_f2q3_context as c
from tools.okx_overnight import f_finish_f2q3_publish as publication
from tools.okx_overnight import f_finish_f2q3_probe as probe
from tools.okx_overnight import f_finish_f2q3_package as fixtures
from tools.okx_overnight import f_finish_f2m_control as prior
from tools.okx_overnight import f_finish_f2m_release as release
from tools.okx_overnight import f_finish_f2_package as package
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight.authority import exclusive_json,exclusive_bytes,host_admission
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.run_okx_nonbook_t1_20261112 import LEASES,IDENTITY

PREP_NAME='primus-hmd-okx-f2q3-prep-20261117'
TESTS=(*package.READER_TESTS,'tests.test_okx_finish_f2p','tests.test_okx_owned_child_v2','tests.test_okx_finish_f2q3')


def source():
    readers=['data_loader.py','storage_manifest.py']+[p.relative_to(a.REPO).as_posix()
        for d in ('loaders','primus') for p in sorted((a.REPO/d).rglob('*.py'))]
    aliases=[p.relative_to(a.REPO).as_posix() for p in sorted(
        (a.REPO/'collectors/okx/liquidity_pilot').glob('*.py'))]
    roots=[*readers,*aliases,'tools/okx_overnight/f_finish_f2q3_control.py',
        'tools/okx_overnight/f_finish_f2p_control.py',
        *[name.replace('.','/')+'.py' for name in TESTS]]
    return pack(closure(a.REPO,roots))


def candidate_config():
    raw,pins=source()
    return dict(schema='HMD_F2Q3_FROZEN_EXECUTION_V1',authority_sha256=c.AUTHORITY,
        first_prep_epoch=c.FIRST,deadline_epoch=c.DEADLINE,caps=c.CAPS,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,
        old_result_sha256=c.RESULT,manifest_sha256=c.MANIFEST,container_id=c.CID,
        fixture_modules=list(TESTS),fixture_minimum=42,max_data_worker_starts=0,
        max_publication_starts=1,max_user_probe_starts=4,old_budgets_reset=False)


def checked_config():
    raw=a.read(c.CONFIG);value=json.loads(raw)
    require(value==candidate_config(),'F2Q3_EXACT_SOURCE_CONFIG_NO_REPIN')
    committed=subprocess.check_output(['git','show','HEAD:'+c.CONFIG.relative_to(a.REPO).as_posix()],cwd=a.REPO,timeout=20)
    require(raw==committed,'F2Q3_SEPARATELY_COMMITTED_CONFIGURATION')
    return value


def inspect(cid):
    raw=subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=20)
    require(0<len(raw)<=256*c.MIB//1024,'F2Q3_BOUNDED_EXACT_INSPECTION')
    actual=json.loads(raw)[0];require(actual['Id']==cid,'F2Q3_FULL_CID_ONLY');return actual


def old_inputs():
    actual=inspect(c.CID)
    reg=json.loads(a.read(c.OLD/'control/worker-registration.json'))
    reg=dict(reg,registration_sha256=sha(c.OLD/'control/worker-registration.json'),
        result_sha256=c.RESULT,actual_terminal_sha256=sha(c.OLD/'control/actual-terminal.json'))
    require(sha(c.OLD/'out/result.json')==c.RESULT,'F2Q3_REUSE_EXACT_SUCCESSFUL_RESULT')
    result=json.loads(a.read(c.OLD/'out/result.json'))
    release.settled_result(reg,result,actual,cid=c.CID,now=time.time())
    require(a.document(c.OLD/'completion.json')['reservation_settled'] is True
        and a.document(c.OLD/'completion.json')['consumer_released'] is False,
        'F2Q3_PRIOR_FAILURE_AND_FULL_SETTLEMENT_RETAINED')
    return reg,result,actual


def probe_report(value,params):
    require(value['status']=='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION'
        and value['username']==params['username'] and value['mode']==params['mode']
        and all(value[k]==params[k] for k in ('uid','gid','groups'))
        and value['codec_versions']==probe.CODECS
        and value['artifact_sha256']==params['artifact_reference']['sha256']
        and value['snapshot_sha256']==params['snapshot_reference']['sha256']
        and value['own_pool']=='/home/'+params['username']+'/pool_alpha'
        and value['own_venv']==value['own_pool']+'/.venv'
        and value['environment_changed'] is value['manifest_changed'] is False
        and value['network_requests']==value['raw_deleted']==0
        and value['native_write_and_private_denials_tested'] is (params['username']=='thanhvuong')
        and value['private_state_probe_path']==str(probe.PRIVATE),'F2Q3_GENUINE_OWN_USER_QUERY_AND_DENIALS')
    expected=dict(unit=probe.NAME+params['mode']+'-'+params['username']+'.service',
        phase_cgroup=probe.CGROUP,aggregate_cpus=1,aggregate_memory_bytes=2*c.GIB,
        network_interfaces=['lo'],all_capabilities_dropped=True,no_new_privileges=True,swap_bytes=0)
    require(value['security']==expected and len(value['queries'])==6,'F2Q3_ACTUAL_USER_KERNEL_RECEIPTS')
    for observed,case in zip(value['queries'],params['cases']):
        require(observed['case']==case and observed['rows']==min(32,case['expected_rows'])
            and observed['cursor_resumed'] is (case['expected_rows']>16)
            and isinstance(observed['sha256'],str) and len(observed['sha256'])==64,'F2Q3_ALL_QUERY_CASES')
    require(0<=value['cpu_seconds']<=100 and 0<=value['wall_seconds']<=110
        and 0<=value['read_rchar_bytes']<=4*c.GIB,'F2Q3_BOUNDED_ACTUAL_USER_COSTS')
    return value


def stage_links(result, *, guard):
    """Same physical mount, controller only; no cross-bind copy fallback."""
    shadow=c.ROOT/'shadow';old=c.OLD/'out/public-layout-shadow'
    require(not shadow.exists(),'F2Q3_NEW_PRIVATE_CANDIDATE_NAMES_ONLY')
    shadow.mkdir(mode=0o700)
    ref=result['old_preserving_public_layout']['index'];index=old/ref['path']
    require(index.stat().st_size==ref['bytes'] and sha(index)==ref['sha256'],'F2Q3_PINNED_EXISTING_UNION_INDEX')
    expected=release.verify_index(index,result['old_preserving_public_layout']['series'],guard=guard)['parts']
    count=0
    for part in package.index_rows(index,guard=guard):
        guard();src=old/part['path'];before=src.lstat();target=shadow/part['path']
        require(src.resolve()==src and src.is_file() and not src.is_symlink()
            and before.st_uid==1000 and before.st_size==part['bytes']
            and before.st_dev==shadow.stat().st_dev,'F2Q3_INDEXED_OWNED_SAME_VOLUME_PAYLOAD')
        target.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        os.link(src,target);count+=1
    target=shadow/ref['path'];target.parent.mkdir(parents=True,exist_ok=True,mode=0o700);os.link(index,target)
    require(count==expected,'F2Q3_ALL_INDEXED_LINKS_CONSERVED')
    exclusive_json(c.ROOT/'control/staged-links.json',dict(parts=count,payload_copied=False,
        payload_converted=False,index_sha256=ref['sha256'],requires_fresh_full_hash_and_readback=True))


def prepare():
    require(os.getuid()==1000 and Path.cwd().resolve()==a.REPO,'F2Q3_PREP_OWNER_CWD')
    normal_slot();auth=c.authority(a.read(c.PACKET/'authority.json'),now=time.time())
    c.accounting(a.read(c.PACKET/'predecessor-accounting.json'),auth['predecessor_accounting_sha256'])
    config=checked_config();raw,pins=source();proof=committed_source(a.REPO,raw,pins)
    prior.immutable_predecessors();old_inputs();prior.clean_prior();a.host()
    require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==c.MANIFEST,'F2Q3_PREP_UNCHANGED_MANIFEST')
    for name in ('source','prep','control','publication'):(c.ROOT/name).mkdir(mode=0o700)
    for name in ('prep/_tmp','publication/_tmp'):(c.ROOT/name).mkdir(mode=0o700)
    exclusive_bytes(c.ROOT/'source.zip',raw)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(c.ROOT/'source')
    exclusive_json(c.ROOT/'config.json',config);exclusive_json(c.ROOT/'source-proof.json',proof)
    # Matching wheel source/canonical pins validated; this program imports no
    # source reader before wheel-first fixture execution in the native unit.
    previous=read_release_manifest(a.PHYSICAL/'storage')
    entry=next(item for item in previous['datasets'] if item['dataset_id']==OHLCV_ID)
    wheel=a.PHYSICAL/'storage'/entry['reader_artifact_reference']['path']
    require(sha(wheel)==entry['reader_artifact_reference']['sha256'],'F2Q3_PREP_EXISTING_READER_SHA')
    program=fixtures.reader_program(wheel,c.ROOT/'source',tests=TESTS)
    bootstrap="""import hashlib,json,os,resource,signal,sys,time
from pathlib import Path
root=Path(%r);deadline=%r;started=time.time()
relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
assert relative.endswith('/%s.service')
group=Path('/sys/fs/cgroup'+relative)
assert {k:(group/k).read_text().strip() for k in ('cpu.max','memory.max','memory.swap.max','pids.max')}=={'cpu.max':'100000 100000','memory.max':'2147483648','memory.swap.max':'0','pids.max':'128'}
assert {line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}=={'lo'}
status=Path('/proc/self/status').read_text()
assert 'NoNewPrivs:\t1' in status and 'CapEff:\t0000000000000000' in status and 'CapBnd:\t0000000000000000' in status
assert time.time()<deadline-120 and hashlib.sha256((root/'source.zip').read_bytes()).hexdigest()==%r
config=json.loads((root/'config.json').read_bytes())
for name,pin in config['source_sha256'].items():assert hashlib.sha256((root/'source'/name).read_bytes()).hexdigest()==pin
resource.setrlimit(resource.RLIMIT_CPU,(500,510));resource.setrlimit(resource.RLIMIT_FSIZE,(16777216,16777216))
signal.alarm(max(1,int(min(600,deadline-time.time()-120))))
code=%r
try:
    sys.path.insert(0,str(root/'source'))
    from tools.okx_overnight import f_finish_f2q3_package as exact
    from tools.okx_overnight import f_finish_f2q3_context as context
    from storage_manifest import read_release_manifest
    previous=read_release_manifest('/mnt/primus_market_data_01/primus/historical-market-data/storage')
    entry=next(x for x in previous['datasets'] if x['dataset_id']=='okx_ohlcv_1m_v1')
    private=root/'prep/work';private.mkdir(mode=0o700)
    logical=[0]
    def charged(kind,size):
        logical[0]+=size
        assert logical[0]<context.PREP['read_bytes']
    def guarded():
        assert time.time()<deadline-120
    exact.reader_regression('/mnt/primus_market_data_01/primus/historical-market-data/storage',
        root/'source',private,{'reader':{'reference':entry['reader_artifact_reference']}},
        guard=guarded,charge=charged,tests=%r,read_reserve=512*1024**2)
    raise SystemExit(0)
except SystemExit as exc:
    usage=resource.getrusage(resource.RUSAGE_SELF);reads=int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0])
    assert usage.ru_utime+usage.ru_stime<550 and reads+logical[0]<=context.PREP['read_bytes']
    report=dict(status='F2Q3_MATCHING_NATIVE_PREP_PASS' if exc.code==0 else 'F2Q3_MATCHING_NATIVE_PREP_FAIL',exit_code=exc.code,cpu_seconds=usage.ru_utime+usage.ru_stime,read_rchar_bytes=reads,peak_rss_kib=usage.ru_maxrss,unit_cgroup=relative,wall_seconds=time.time()-started,source_zip_sha256=%r)
    with (root/'prep/result.json').open('x') as out:json.dump(report,out);out.flush();os.fsync(out.fileno())
    raise
""" % (str(c.ROOT),c.DEADLINE,PREP_NAME,config['source_zip_sha256'],program,TESTS,config['source_zip_sha256'])
    command=['sudo','-n','systemd-run','--unit='+PREP_NAME,'--wait','--pipe','--collect','--uid=1000','--gid=1000',
        '--working-directory='+str(c.ROOT/'source'),'--property=Slice=primus-build.slice',
        '--property=CPUQuota=100%','--property=MemoryMax=2G','--property=MemorySwapMax=0','--property=TasksMax=128',
        '--property=RuntimeMaxSec=600','--property=TimeoutStopSec=10','--property=KillMode=control-group',
        '--property=Restart=no','--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes',
        '--property=CapabilityBoundingSet=','--property=AmbientCapabilities=','--property=ProtectSystem=strict',
        '--property=ReadWritePaths='+str(c.ROOT/'prep'),'--setenv=TMPDIR='+str(c.ROOT/'prep/_tmp'),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',bootstrap]
    exclusive_json(c.ROOT/'prep/start.json',dict(argv=command,started_epoch=time.time()))
    with (c.ROOT/'prep/native.log').open('xb') as out:
        result=subprocess.run(command,stdout=out,stderr=subprocess.STDOUT,timeout=620)
    require(result.returncode==0 and a.document(c.ROOT/'prep/result.json')['status']=='F2Q3_MATCHING_NATIVE_PREP_PASS',
        'F2Q3_PREP_MATCHING_NATIVE_FULL_FIXTURE_GATE')
    exclusive_json(c.ROOT/'prep/settlement.json',dict(status='PASS',debit=c.PREP,
        actual_native=a.document(c.ROOT/'prep/result.json'),conservative_prep_includes_all_source_failures=True))
    print(json.dumps(a.document(c.ROOT/'prep/settlement.json')))


def run():
    require(os.getuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get('PRIMUS_HMD_F2Q3_APPROVED')=='approved','F2Q3_ACTUAL_OWNER_CWD_APPROVAL')
    normal_slot();config=checked_config();auth=c.authority(a.read(c.PACKET/'authority.json'),now=time.time())
    c.accounting(a.read(c.PACKET/'predecessor-accounting.json'),auth['predecessor_accounting_sha256'])
    require(a.document(c.ROOT/'prep/settlement.json')['status']=='PASS'
        and a.document(c.ROOT/'prep/result.json')['source_zip_sha256']==config['source_zip_sha256'],
        'F2Q3_FRESH_MATCHING_PREP_PASS_BEFORE_PUBLICATION')
    prior.immutable_predecessors();reg,result,actual=old_inputs();facts=prior.clean_prior();a.host()
    host_admission(bulk=c.ROOT,local=a.RUNTIME/'logs',headroom=False)
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=8*c.GIB,'F2Q3_ADMISSION_8G')
    own=meter.own_cgroup();require(own.name.startswith('primus-build-') and own.name.endswith('.scope'),'F2Q3_NORMAL_OWN_SCOPE')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own.name,
        'CPUQuota=25%','MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,capture_output=True,timeout=20)
    require((own/'cpu.max').read_text().strip()=='25000 100000'
        and (own/'memory.max').read_text().strip()==str(256*c.MIB),'F2Q3_ACTUAL_CONTROLLER_CAPS')
    exclusive_json(c.ROOT/'control/start.json',dict(started_epoch=time.time(),authority_sha256=c.AUTHORITY,
        source_zip_sha256=config['source_zip_sha256'],max_publication_starts=1))
    expected_manifest=c.MANIFEST;pin=None;logical=0;last=-float('inf');last_actual=-float('inf')
    cpu_start=time.process_time();phase=None;baseline=0;published=False;failure=None;probes={}
    from tools.okx_overnight.f_finish_f2m_monitor import MonitorPause,EventJournal
    health=MonitorPause(a.RUNTIME/'state/monitoring/discord_monitor.json',persist=EventJournal(c.ROOT/'control/monitor-events'))
    def stop(*_):raise TimeoutError('F2Q3_CONTROLLER_FINITE_STOP')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    resource.setrlimit(resource.RLIMIT_CPU,(980,990));signal.alarm(max(1,int(c.DEADLINE-time.time()-60)))
    def hard(force=False):
        nonlocal last,last_actual,logical,facts
        require(time.time()<c.DEADLINE-60 and time.process_time()-cpu_start<950,'F2Q3_CONTROL_CLOCK_CPU')
        if not force and time.monotonic()-last<10:return
        last=time.monotonic();reads=meter.process_io()['rchar']+logical
        require(reads<c.CONTROL['read_bytes'],'F2Q3_CONTROL_ALL_RCHAR_PLUS_READ_DEBITS')
        from tools.okx_overnight import f_finish_f2m_metadata as metadata
        own_metadata=metadata.allocation_many([c.ROOT/'source',c.ROOT/'control'])+metadata.direct_files(c.ROOT)
        require(own_metadata<=c.CONTROL['output_bytes'],'F2Q3_CONTROLLER_METADATA_OUTPUT_CAP')
        require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==expected_manifest,
            'F2Q3_CONTROL_NO_EXTERNAL_MANIFEST_REPIN')
        require(Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id']
            and sha(IDENTITY)==reg['identity_sha256']
            and sha('/etc/primus-hmd-volume/policy.json')==reg['policy_sha256'],'F2Q3_CONTROL_BOOT_IDENTITY_POLICY')
        host_admission(bulk=c.ROOT,local=a.RUNTIME/'logs',headroom=False)
        if time.monotonic()-last_actual>=60:
            a.host();facts=prior.clean_prior();release.settled_result(reg,result,inspect(c.CID),cid=c.CID,now=time.time())
            logical+=64*c.MIB;last_actual=time.monotonic()
        if phase is not None:
            used=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-baseline
            require(0<=used<1800,'F2Q3_ALL_PUBLICATION_AND_FOUR_USERS_CPU')
        atomic_json(c.ROOT/'control/progress.json',dict(epoch=time.time(),read_bytes_charged=reads,
            cpu_seconds=time.process_time()-cpu_start,manifest_sha256=expected_manifest,consumer_released=False))
        atomic_json(c.ROOT/'control/guard.json',dict(facts,epoch=time.time(),actual_f2_clean_terminal=True,
            publication_registration_sha256=pin))
    last_health=-float('inf')
    def guard(force=False):
        nonlocal last_health
        hard(force)
        if force or time.monotonic()-last_health>=10:
            health.wait(hard_guard=lambda:hard(True));last_health=time.monotonic()
    def charge(kind,size):
        nonlocal logical
        require(kind=='read_bytes' and type(size) is int and size>=0,'F2Q3_CONTROLLER_METADATA_ONLY_READ')
        logical+=size;guard()
    try:
        with ExitStack() as stack:
            for path in (a.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                handle=stack.enter_context(path.open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(True);stage_links(result,guard=guard)
            exclusive_json(c.ROOT/'control/actual-terminal.json',actual)
            subprocess.run(['sudo','-n','systemctl','start',probe.SLICE],check=True,capture_output=True,timeout=20)
            subprocess.run(['sudo','-n','systemctl','set-property','--runtime',probe.SLICE,
                'CPUQuota=100%','MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0','TasksMax=128'],check=True,capture_output=True,timeout=20)
            phase=Path('/sys/fs/cgroup'+probe.CGROUP)
            require('populated 0' in (phase/'cgroup.events').read_text(),'F2Q3_PUBLICATION_SLICE_EMPTY')
            baseline=int(dict(line.split() for line in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
            oom=int(dict(line.split() for line in (phase/'memory.events').read_text().splitlines())['oom_kill'])
            pubreg=publication.registration(dict(schema='HMD_F2Q3_PACKAGE_V1',authority_sha256=c.AUTHORITY,
                source_zip_sha256=config['source_zip_sha256'],source_sha256=config['source_sha256'],
                worker_registration_sha256=reg['registration_sha256'],result_sha256=c.RESULT,
                actual_terminal_sha256=sha(c.ROOT/'control/actual-terminal.json'),manifest_sha256=c.MANIFEST,
                deadline_epoch=c.DEADLINE,phase_cpu_start_seconds=baseline,caps=c.PACKAGE),now=time.time())
            exclusive_json(c.ROOT/'publication/registration.json',pubreg);pin=sha(c.ROOT/'publication/registration.json');guard(True)
            def owned(command,name):
                guard(True);log=c.ROOT/'publication'/(name+'.log')
                exclusive_json(c.ROOT/'publication'/(name+'-start.json'),dict(argv=command,started_epoch=time.time()))
                with log.open('xb') as out:
                    process=subprocess.Popen(command,stdout=out,stderr=subprocess.STDOUT)
                    try:
                        while process.poll() is None:guard();time.sleep(1)
                        require(process.returncode==0,'F2Q3_OWN_NATIVE_UNIT_EXIT_ZERO')
                        require(int(dict(line.split() for line in (phase/'memory.events').read_text().splitlines())['oom_kill'])==oom,
                            'F2Q3_NATIVE_PHASE_NO_OOM')
                    finally:
                        if process.poll() is None:
                            subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],timeout=20,check=False,capture_output=True)
                            process.wait(timeout=15)
                require(log.stat().st_size<=2*c.MIB,'F2Q3_OWN_LOG_CAP');guard(True);return log.read_bytes()
            owned(publication.native_argv(pin,pubreg,now=time.time()),publication.NAME)
            prepared=a.document(c.ROOT/'publication/prepared.json')
            require(prepared['status']=='F2Q3_NATIVE_PACKAGE_PASS_NOT_RELEASE'
                and prepared['publication_registration_sha256']==pin
                and prepared['source_zip_sha256']==config['source_zip_sha256']
                and prepared['predecessor_result_sha256']==c.RESULT,'F2Q3_GENUINE_NEW_PACKAGE_RECEIPT')
            lock=stack.enter_context((a.RUNTIME/'state/locks/manifest__storage_release.lock').open('a+'))
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);guard(True)
            folder=c.ROOT/'shadow'/package.PREFIX;public=a.PHYSICAL/'storage'/package.PREFIX
            require(folder.resolve()==folder and public.resolve()==public and not public.exists()
                and public.parent.is_dir() and public.parent.stat().st_dev==folder.stat().st_dev,
                'F2Q3_PHYSICAL_SAME_MOUNT_RENAME_ONLY')
            os.rename(folder,public);sync_dir(public.parent)
            witness=c.ROOT/'publication/post-acl.jsonl'
            package.witnesses_unchanged(public,witness,prepared['post_acl'],guard=guard,charge=charge)
            proposed=a.document(c.ROOT/'publication/work/proposed-manifest.json')
            samples=[]
            with sqlite3.connect((public/'index.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True) as index:
                for sid, in index.execute('SELECT id FROM series ORDER BY id'):
                    samples.append(index.execute('SELECT path FROM parts WHERE series_id=? ORDER BY first_ms LIMIT 1',(sid,)).fetchone()[0])
            files=[str(probe.STORAGE/path) for path in (prepared['reader']['reference']['path'],
                package.PREFIX+'/release.json',package.PREFIX+'/index.sqlite',package.PREFIX+'/snapshots.jsonl',
                package.PREFIX+'/qualification.json','_primus_metadata/release_manifest.json',*samples)]
            directories=[str(probe.STORAGE),str(probe.STORAGE/'_primus_metadata'),str(probe.STORAGE/package.PREFIX)]
            probe_source=a.read(c.ROOT/'source/tools/okx_overnight/f_finish_f2q3_probe.py',65536)
            publication_reads=prepared['measured']['read_bytes_charged']+64*c.MIB
            for mode in ('shadow','post'):
                if mode=='post':
                    guard(True);package.witnesses_unchanged(public,witness,prepared['post_acl'],guard=guard,charge=charge)
                    previous=read_release_manifest(a.PHYSICAL/'storage')
                    expected=project_advance(previous,dataset_id=OHLCV_ID,contract=CONTRACT,
                        expected_current_sha256=reg['old_ohlcv_reference']['sha256'],next_reference=prepared['snapshot_reference'],
                        catalog_reference=prepared['catalogue_reference'],catalog_evidence=prepared['catalogue_evidence'],stamp=proposed['updated_at'])
                    require(expected==proposed and sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==expected_manifest,
                        'F2Q3_EXACT_ONE_DATASET_CAS')
                    write_release_manifest(a.PHYSICAL/'storage',proposed)
                    expected_manifest=sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json');published=True
                    exclusive_json(c.ROOT/'publication/cas.json',dict(previous_sha256=c.MANIFEST,manifest_sha256=expected_manifest))
                require(prior.users()==reg['users'],'F2Q3_USER_GROUPS_UNCHANGED')
                for user in ('bobby','thanhvuong'):
                    publication_reads+=4*c.GIB
                    require(publication_reads<=c.PACKAGE['read_bytes'],'F2Q3_ALL_PROBE_READ_ALLOWANCES_INCLUDED')
                    params=dict(mode=mode,username=user,**reg['users'][user],deadline_epoch=c.DEADLINE,
                        artifact_reference=prepared['reader']['reference'],snapshot_reference=prepared['snapshot_reference'],
                        manifest_sha256=prepared['proposed_manifest_sha256'],canonical_manifest_sha256=expected_manifest,
                        shadow_root=str(probe.STORAGE/package.PREFIX/'_reader_shadow'),cases=prepared['cases'],
                        public_files=files,public_directories=directories)
                    raw=owned(probe.native_argv(params,probe_source,
                        source_sha256=config['source_sha256']['tools/okx_overnight/f_finish_f2q3_probe.py'],now=time.time()),
                        probe.NAME+mode+'-'+user)
                    report=probe_report(json.loads(raw.splitlines()[-1]),params)
                    exclusive_json(c.ROOT/'publication'/(mode+'-'+user+'-receipt.json'),report);probes[mode+'-'+user]=report
            guard(True)
            exclusive_json(c.ROOT/'publication/released.json',dict(status='F2Q3_ACTUAL_BOTH_USERS_RELEASE_PASS',
                manifest_sha256=expected_manifest,snapshot_reference=prepared['snapshot_reference'],probes=probes,
                source_proof_verified=True,consumer_released=True,published_reader=prepared['reader'],
                predecessor_result_sha256=c.RESULT,authority_sha256=c.AUTHORITY,publication_read_debit=publication_reads))
    except BaseException as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:300])
    finally:
        signal.alarm(0)
        exclusive_json(c.ROOT/'settlement.json',dict(status='PASS' if failure is None else 'FAILED',
            authority_sha256=c.AUTHORITY,reservation_sha256=sha(c.PACKET/'reservation.json'),
            debit=c.CAPS,settled_epoch=time.time(),nonrefundable_full_packet=True,global_packet_root=str(c.PACKET),
            all_attempts_share_one_reservation=True,
            historical_reservations_immutable=True,old_budgets_reset=False))
        exclusive_json(c.ROOT/'completion.json',dict(status='F2Q3_RELEASE_ACTUAL_BOTH_USERS_PASS' if failure is None
            else 'F2Q3_STOP_RETAINED_NOT_FULL_RELEASE',failure=failure,published_manifest=published,
            consumer_released=failure is None,finished_epoch=time.time(),reservation_debit=c.CAPS,
            historical_reservations_immutable=True,old_budgets_reset=False,provider_gets=0,raw_deleted=0))
    return 0 if failure is None else 1


def main():
    parser=argparse.ArgumentParser();parser.add_argument('mode',choices=('config','prep','run'))
    args=parser.parse_args()
    if args.mode=='config':print(json.dumps(candidate_config(),indent=2,sort_keys=True));return 0
    if args.mode=='prep':prepare();return 0
    return run()


if __name__=='__main__':raise SystemExit(main())
