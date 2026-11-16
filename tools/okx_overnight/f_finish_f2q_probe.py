"""Additive publication-only real-user F2-P probe; no private imports or writes.

Native execution is by the finite approved controller, each user's OWN venv,
an exact1CPU/2GiB offline unit within the SAME1CPU/2GiB publication slice.
Pure config/security fixtures do not prove those actual observations.
"""
from decimal import Decimal
import errno
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import pwd
import re
import resource
import signal
import sys
import time

GIB=1024**3
STORAGE=Path('/srv/primus/historical-market-data/storage')
PREFIX='crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=F2-20261115-v1'
PRIVATE=STORAGE.parent/'state/okx_historical/phase_f_finish/20261116-F2-M-v1/worker-1/control/worker-registration.json'
DEADLINE=1795341038
SLICE='primus-build-hmdf2release.slice'
CGROUP='/primus.slice/primus-build.slice/'+SLICE
NAME='primus-hmd-okx-f2q-20261117-pub-'
CODECS={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
NUMERIC=('open','high','low','close','volume','quote_volume','volume_native','volume_ccy')


def require(ok,reason):
    if not ok:raise ValueError(reason)


def integer(value,low,high):return type(value) is int and low<=value<=high


def public(value,*,directory=False):
    require(isinstance(value,str) and 0<len(value)<=1024 and '\\' not in value,
        'F2_PROBE_BOUNDED_PUBLIC_PATH')
    path=Path(value)
    require(path.is_absolute() and str(path)==value and '..' not in path.parts
        and (STORAGE in path.parents or directory and path==STORAGE),
        'F2_PROBE_ONLY_CANONICAL_STORAGE_PATHS')
    return path


def config(params,*,now):
    require(type(params) is dict and set(params)=={'mode','username','uid','gid','groups','deadline_epoch',
        'artifact_reference','snapshot_reference','manifest_sha256','canonical_manifest_sha256',
        'shadow_root','cases','public_files','public_directories'},'F2_PROBE_EXACT_FIELDS')
    require(params['mode'] in {'shadow','post'} and params['username'] in {'bobby','thanhvuong'}
        and integer(params['uid'],1,2**31-1) and integer(params['gid'],1,2**31-1)
        and isinstance(params['groups'],list) and params['groups']==sorted(set(params['groups']))
        and params['gid'] in params['groups'] and all(integer(n,1,2**31-1) for n in params['groups'])
        and (params['username']!='thanhvuong' or 996 in params['groups']),
        'F2_PROBE_EXACT_REAL_USER_AND_GROUPS')
    require(type(params['deadline_epoch']) in (int,float) and math.isfinite(params['deadline_epoch'])
        and now<params['deadline_epoch']-60<=DEADLINE-60,'F2_PROBE_FIXED_F_DEADLINE')
    for key,fields in (('artifact_reference',{'path','sha256','version'}),('snapshot_reference',{'path','sha256'})):
        ref=params[key]
        require(isinstance(ref,dict) and set(ref)==fields
            and isinstance(ref['path'],str) and len(ref['path'])<=512 and '\\' not in ref['path']
            and Path(ref['path']).as_posix()==ref['path'] and not Path(ref['path']).is_absolute()
            and '..' not in Path(ref['path']).parts,'F2_PROBE_EXACT_PUBLIC_REFERENCE')
    artifact=params['artifact_reference'];snapshot=params['snapshot_reference']
    require(re.fullmatch(r'0\.1\.0rc[0-9]+',artifact['version']) is not None
        and Path(artifact['path']).name==f"primus_historical_market_data-{artifact['version']}-py3-none-any.whl"
        and snapshot['path']==PREFIX+'/release.json','F2_PROBE_EXISTING_WHEEL_AND_EXACT_NEW_SNAPSHOT')
    for value in (artifact['sha256'],snapshot['sha256'],params['manifest_sha256'],params['canonical_manifest_sha256']):
        require(isinstance(value,str) and re.fullmatch('[0-9a-f]{64}',value) is not None,'F2_PROBE_EXACT_HASH')
    require(params['shadow_root']==str(STORAGE/PREFIX/'_reader_shadow'),'F2_PROBE_ONLY_NEW_PUBLIC_SHADOW')
    files=params['public_files'];directories=params['public_directories']
    require(isinstance(files,list) and 7<=len(files)<=32 and len(set(files))==len(files)
        and isinstance(directories,list) and 3<=len(directories)<=32 and len(set(directories))==len(directories),
        'F2_PROBE_BOUNDED_FILES_DIRECTORIES')
    required={str(STORAGE/relative) for relative in (artifact['path'],snapshot['path'],
        PREFIX+'/index.sqlite',PREFIX+'/snapshots.jsonl',PREFIX+'/qualification.json',
        '_primus_metadata/release_manifest.json')}
    require(required<=set(files),'F2_PROBE_WHEEL_MANIFEST_METADATA_AND_SAMPLE_PAYLOAD_REQUIRED')
    for value in files:
        path=public(value)
        require(value in required or str(path).startswith(str(STORAGE/PREFIX)+'/')
            and path.suffix=='.parquet','F2_PROBE_EXPLICIT_GENERATION_FILES_ONLY')
    require(any(value.endswith('.parquet') for value in files),'F2_PROBE_EXISTING_PAYLOAD_SAMPLE_REQUIRED')
    require({str(STORAGE),str(STORAGE/'_primus_metadata'),str(STORAGE/PREFIX)}<=set(directories),
        'F2_PROBE_CANONICAL_AND_GENERATION_DIRECTORY_DENIALS')
    for value in directories:
        path=public(value,directory=True)
        require(path in (STORAGE,STORAGE/'_primus_metadata',STORAGE/PREFIX)
            or STORAGE/PREFIX in path.parents,'F2_PROBE_ONLY_GENERATION_SUBDIRECTORIES')
    cases=params['cases'];require(isinstance(cases,list) and len(cases)==6,'F2_PROBE_EXACT_SIX_QUERY_CASES')
    for case in cases:
        require(type(case) is dict and set(case)=={'symbol','start_ms','end_ms','coverage_rows','expected_rows'}
            and case['symbol'] in {c+'-USDT-SWAP' for c in ('BTC','ETH','SOL','BNB','DOGE')}
            and integer(case['start_ms'],0,2**63-1) and integer(case['end_ms'],1,2**63-1)
            and 0<case['end_ms']-case['start_ms']<=3600000
            and case['start_ms']%60000==case['end_ms']%60000==0
            and integer(case['coverage_rows'],1,2**63-1)
            and integer(case['expected_rows'],1,60)
            and case['expected_rows']==(case['end_ms']-case['start_ms'])//60000,
            'F2_PROBE_EXACT_COMPLETE_BOUNDED_CASE')
    require({case['symbol'] for case in cases}=={c+'-USDT-SWAP' for c in ('BTC','ETH','SOL','BNB','DOGE')}
        and sum(case['symbol']=='ETH-USDT-SWAP' for case in cases)==2
        and len({(case['symbol'],case['start_ms'],case['end_ms']) for case in cases})==6,
        'F2_PROBE_ALL_OLD_PRODUCTS_AND_ETH_TAIL')
    return STORAGE/artifact['path']


def security(params,*,relative,status,interfaces,own,phase,parent):
    expected=CGROUP+'/'+NAME+params['mode']+'-'+params['username']+'.service'
    limits={'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
    require(relative==expected and status.get('NoNewPrivs')=='1'
        and all(status.get(key)=='0000000000000000' for key in ('CapEff','CapPrm','CapBnd','CapAmb'))
        and interfaces=={'lo'} and own==phase==limits
        and parent=={'cpu.max':'300000 100000','memory.max':str(8*GIB)},
        'F2_PROBE_ACTUAL_UNIT_SHARED_CAPS_AND_OFFLINE_KERNEL_SECURITY')
    return dict(unit=relative.rsplit('/',1)[1],phase_cgroup=CGROUP,aggregate_cpus=1,
        aggregate_memory_bytes=2*GIB,network_interfaces=['lo'],all_capabilities_dropped=True,
        no_new_privileges=True,swap_bytes=0)


def observe_security(params):
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    status={key:value.strip() for key,value in (line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())}
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    root=Path('/sys/fs/cgroup')
    def values(path,keys):return {key:(path/key).read_text().strip() for key in keys}
    keys=('cpu.max','memory.max','memory.swap.max','pids.max')
    return security(params,relative=relative,status=status,interfaces=interfaces,
        own=values(root/relative.lstrip('/'),keys),phase=values(root/CGROUP.lstrip('/'),keys),
        parent=values(root/Path(CGROUP).parent.as_posix().lstrip('/'),('cpu.max','memory.max')))


def bounded(path,maximum):
    require(path.resolve()==path and path.is_file() and 0<path.stat().st_size<=maximum,'F2_PROBE_PHYSICAL_FILE_BOUND')
    before=path.stat();raw=path.read_bytes();after=path.stat()
    require((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns)==
        (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns),'F2_PROBE_FILE_CHANGED')
    return raw


def deny_write(path):
    try:fd=os.open(path,os.O_WRONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    except OSError as exc:
        require(exc.errno in {errno.EACCES,errno.EPERM},'F2_PROBE_NATIVE_ACL_DENIAL_NOT_RO_MOUNT_OR_MISSING')
        return
    os.close(fd);raise ValueError('F2_PROBE_READER_UNEXPECTEDLY_WRITABLE')


def run(params):
    started=time.monotonic();cpu=time.process_time()
    def reads():return int(Path('/proc/self/io').read_text().split('rchar:')[1].split()[0])
    before_read=reads();artifact=config(params,now=time.time());user=params['username'];pool=Path('/home')/user/'pool_alpha'
    require(os.getuid()==os.geteuid()==params['uid']==pwd.getpwnam(user).pw_uid
        and os.getgid()==params['gid'] and sorted({*os.getgroups(),os.getgid()})==params['groups']
        and Path.cwd()==pool and Path(sys.prefix)==pool/'.venv','F2_PROBE_ACTUAL_OWN_USER_POOL_VENV_GROUPS')
    isolation=observe_security(params);versions={name:importlib.metadata.version(name) for name in CODECS}
    require(versions==CODECS,'F2_PROBE_UNCHANGED_EXISTING_NATIVE_CODEC_CONTRACT')
    def guard():
        require(time.time()<params['deadline_epoch']-60 and time.monotonic()-started<110
            and time.process_time()-cpu<100 and reads()-before_read<=4*GIB,'F2_PROBE_FINITE_ACTUAL_COSTS')
    guard();require(hashlib.sha256(bounded(artifact,2*1024**2)).hexdigest()==params['artifact_reference']['sha256'],
        'F2_PROBE_EXACT_EXISTING_PUBLISHED_WHEEL')
    canonical=STORAGE/'_primus_metadata/release_manifest.json'
    require(hashlib.sha256(bounded(canonical,4*1024**2)).hexdigest()==params['canonical_manifest_sha256'],
        'F2_PROBE_CANONICAL_MANIFEST_EXPECTED_BEFORE_OR_AFTER_CAS')
    root=Path(params['shadow_root']) if params['mode']=='shadow' else STORAGE
    raw=bounded(root/'_primus_metadata/release_manifest.json',4*1024**2)
    require(hashlib.sha256(raw).hexdigest()==params['manifest_sha256'],'F2_PROBE_EXACT_PROPOSED_OR_PUBLIC_MANIFEST')
    entry=next(value for value in json.loads(raw)['datasets'] if value['dataset_id']=='okx_ohlcv_1m_v1')
    require(entry['release_index_reference']==params['snapshot_reference']
        and entry['reader_artifact_reference']==params['artifact_reference'],'F2_PROBE_NO_ARTIFACT_UPGRADE_OR_POINTER_DRIFT')
    for value in params['public_files']:
        guard();path=Path(value)
        require(path.resolve()==path and path.is_file(),'F2_PROBE_REAL_PUBLIC_FILE_READ')
        with path.open('rb') as stream:require(bool(stream.read(64)),'F2_PROBE_NONEMPTY_PUBLIC_FILE')
        if user=='thanhvuong':deny_write(path)
    if user=='thanhvuong':
        for value in params['public_directories']:
            require(Path(value).is_dir() and not os.access(value,os.W_OK|os.X_OK),'F2_PROBE_READER_DIRECTORY_WRITE_DENIED')
        try:
            with PRIVATE.open('rb') as stream:stream.read(1)
        except OSError as exc:require(exc.errno in {errno.EACCES,errno.EPERM},'F2_PROBE_PRIVATE_DENIAL_NOT_MISSING')
        else:raise ValueError('F2_PROBE_PRIVATE_STATE_READABLE')
    sys.path.insert(0,str(artifact));import data_loader
    from data_loader import CryptoOKX1m
    from primus.historical_market_data import CryptoOKX1m as namespaced
    import loaders.okx_venue as implementation
    require(CryptoOKX1m is namespaced and data_loader.__file__.startswith(str(artifact)+'/')
        and implementation.__file__.startswith(str(artifact)+'/'),'F2_PROBE_ONLY_EXACT_WHEEL_CODE_NOT_CHECKOUT')
    reader=CryptoOKX1m(storage_root=root,snapshot_id=params['snapshot_reference']['sha256']);queries=[]
    for case in params['cases']:
        guard();coverage=reader.coverage(case['symbol'])
        require(coverage['rows']==case['coverage_rows'] and coverage['source_history_complete'] is False,
            'F2_PROBE_EXACT_SERIES_COVERAGE_NOT_FALSE_FULL_HISTORY')
        query=dict(start_ms=case['start_ms'],end_ms=case['end_ms'],max_rows=16,max_bytes=262144)
        first=reader.page(case['symbol'],**query);pages=[first]
        if first['cursor'] is not None:
            pages.append(reader.page(case['symbol'],**query,cursor=first['cursor']))
            try:reader.page(case['symbol'],**dict(query,end_ms=query['end_ms']+1),cursor=first['cursor'])
            except ValueError:pass
            else:raise ValueError('F2_PROBE_CURSOR_QUERY_MISMATCH_ACCEPTED')
        stamps=[];digest=hashlib.sha256()
        for page in pages:
            require(page['snapshot_id']==reader.snapshot_id and integer(page['rows'],1,16)
                and page['rows']==page['table'].num_rows and page['bytes']==page['table'].get_total_buffer_size()
                and 0<page['bytes']<=262144 and page['read_bytes']<=64*1024**2,'F2_PROBE_OWNED_PAGE_AND_IO_BOUNDS')
            for row in page['table'].to_pylist():
                require(row['symbol']==case['symbol'] and row['venue']=='OKX' and row['market']=='SWAP'
                    and row['interval']=='1m' and case['start_ms']<=row['time']<case['end_ms']
                    and row['known_from_ms']>=row['time']+60000
                    and all(isinstance(row[key],Decimal) and row[key].is_finite() for key in NUMERIC)
                    and (not stamps or stamps[-1]<row['time']),'F2_PROBE_EXACT_NATIVE_DECIMAL_CAUSAL_ORDER')
                stamps.append(row['time']);raw=json.dumps(row,default=str,sort_keys=True,separators=(',',':')).encode()
                digest.update(len(raw).to_bytes(8,'big'));digest.update(raw)
        require(len(stamps)==min(32,case['expected_rows']),'F2_PROBE_EXACT_FIRST_TWO_PAGES_CONSERVATION')
        queries.append(dict(case=case,rows=len(stamps),cursor_resumed=len(pages)==2,sha256=digest.hexdigest()))
    guard()
    return dict(status='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION',username=user,mode=params['mode'],
        uid=os.getuid(),gid=os.getgid(),groups=sorted({*os.getgroups(),os.getgid()}),security=isolation,
        codec_versions=versions,own_pool=str(pool),own_venv=sys.prefix,queries=queries,
        artifact_sha256=params['artifact_reference']['sha256'],snapshot_sha256=reader.snapshot_id,
        cpu_seconds=time.process_time()-cpu,wall_seconds=time.monotonic()-started,
        read_rchar_bytes=reads()-before_read,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        private_state_probe_path=str(PRIVATE),
        environment_changed=False,native_write_and_private_denials_tested=user=='thanhvuong',
        network_requests=0,manifest_changed=False,raw_deleted=0)


def native_argv(params,source,*,source_sha256,now):
    config(params,now=now)
    require(type(source) is bytes and 0<len(source)<=65536 and hashlib.sha256(source).hexdigest()==source_sha256,
        'F2_PROBE_PINNED_FROZEN_SOURCE_ONLY')
    argument=json.dumps(params,sort_keys=True,separators=(',',':'))
    require(len(argument.encode())<=16384,'F2_PROBE_JSON_ARGUMENT_BOUND')
    code="namespace={'__name__':'_frozen_f2_user_probe'};exec(compile("+repr(source.decode())+",'<frozen-F2-probe>','exec'),namespace);namespace['main']()"
    user=params['username'];pool='/home/'+user+'/pool_alpha';name=NAME+params['mode']+'-'+user
    return ['sudo','-n','systemd-run','--unit='+name,'--wait','--pipe','--collect',
        '--uid='+str(params['uid']),'--gid='+str(params['gid']),'--working-directory='+pool,
        '--property=Slice='+SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec=120',
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=AmbientCapabilities=','--property=ProtectSystem=strict','--property=ReadOnlyPaths='+pool,
        '--property=ReadWritePaths='+str(STORAGE),'--property=SupplementaryGroups='+' '.join(map(str,params['groups'])),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        pool+'/.venv/bin/python','-I','-B','-c',code,argument]


def main():
    require(len(sys.argv)==2 and len(sys.argv[1].encode())<=16384,'F2_PROBE_ONLY_BOUNDED_JSON')
    def stop(*_):raise TimeoutError('F2_PROBE_FINITE_WALL_STOP')
    signal.signal(signal.SIGALRM,stop);signal.alarm(120)
    try:print(json.dumps(run(json.loads(sys.argv[1])),sort_keys=True))
    finally:signal.alarm(0)


if __name__=='__main__':main()


