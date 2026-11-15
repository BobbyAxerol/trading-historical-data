"""Finite N03 actual-user probe, NOT release/install/transport authority.

Run as each real Linux user from THEIR own pool_alpha/venv. The approved
controller supplies the pinned public wheel, snapshot and bounded cases.
No checkout/private code on sys.path, no writes/SQL/HTTP/fallback. Write-deny
tests open an existing file O_WRONLY only: close immediately without writing
if permissions are unexpectedly broad, then fail. Never create probe files.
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
import stat
import sys
import time

MIB=1024**2
STORAGE=Path('/srv/primus/historical-market-data/storage')
PRIVATE=Path('/srv/primus/historical-market-data/state/okx_historical/phase_n_overnight/20261113-N-v1/activation.json')
DEADLINE=1794582000
PHASE_CGROUP='/primus.slice/primus-build.slice/primus-build-n03.slice'
P1_DEADLINE=1794960000  #18Nov2026 00:00UTC; not a renewed N03 deadline.
P1_CGROUP='/primus.slice/primus-build.slice/primus-build-hmddr1release.slice'
P1_NAME='primus-hmd-okx-dr1-release-20261114-p1-'
P1_PRIVATE=STORAGE.parent/'state/okx_historical/phase_h10_dr1_release/20261114-P1-v1/registration.json'
DR3_DEADLINE=1794960000  #18Nov2026 00:00UTC; independent finite successor only.
DR3_CGROUP='/primus.slice/primus-build.slice/primus-build-hmddr3release.slice'
DR3_NAME='primus-hmd-okx-dr3-release-20261114-p1-'
DR3_PRIVATE=STORAGE.parent/'state/okx_historical/phase_h10_dr3_release/20261114-P1-v1/registration.json'
NUMERIC=('native_rate','predicted_rate_retrospective','lending_rate','open','high','low','close',
    'volume','volume_ccy','volume_quote','price','quantity')


def require(ok,reason):
    if not ok:raise ValueError(reason)


def integer(value,low,high):return type(value) is int and low<=value<=high


def execution_settings(name='N03'):
    """Explicit finite profiles only; selecting one is NOT execution authority."""
    require(name in {'N03','DR1-P1','DR3-P1','A1-COMPLETE'},'N03_PROBE_UNKNOWN_EXECUTION_PROFILE')
    if name=='A1-COMPLETE':
        # Standalone stdlib-only frozen code runs in the real user's venv.
        # Fixed successor constants, not imports from private operator state.
        prefix='primus-hmd-okx-a1-complete-20261115-pub-'
        return dict(deadline=1794902769,
            cgroup='/primus.slice/primus-build.slice/primus-build-hmda1complete.slice',
            private=STORAGE.parent/'state/okx_historical/phase_h06_acceptance/20261115-A1-COMPLETE-v1/registration.json',
            unit_prefix=re.escape(prefix),unit_name=prefix,
            status='ACTUAL_A1_COMPLETE_USER_PROBE_PASS_NOT_PUBLICATION')
    if name=='N03':
        return dict(deadline=DEADLINE,cgroup=PHASE_CGROUP,private=PRIVATE,
            unit_prefix=r'primus-hmd-okx-n-20261113-n03-(a1|a2)-',
            status='ACTUAL_USER_PROBE_PASS_NOT_N03_COMPLETION')
    if name=='DR3-P1':
        return dict(deadline=DR3_DEADLINE,cgroup=DR3_CGROUP,private=DR3_PRIVATE,
            unit_prefix=re.escape(DR3_NAME),unit_name=DR3_NAME,
            status='ACTUAL_DR3_P1_USER_PROBE_PASS_NOT_PUBLICATION')
    return dict(deadline=P1_DEADLINE,cgroup=P1_CGROUP,private=P1_PRIVATE,
        unit_prefix=re.escape(P1_NAME),status='ACTUAL_DR1_P1_USER_PROBE_PASS_NOT_PUBLICATION')


def unit_pattern(params,execution_profile='N03'):
    settings=execution_settings(execution_profile)
    return re.escape(settings['cgroup'])+'/'+settings['unit_prefix']+params['mode']+'-'+params['username']+r'\.service'


def config(params,*,now,execution_profile='N03'):
    settings=execution_settings(execution_profile)
    fields={'mode','username','uid','deadline_epoch','artifact','artifact_sha256',
        'snapshot_sha256','public_files','public_directories','cases'}
    if execution_profile=='A1-COMPLETE' and params.get('mode')=='acl':fields.add('shadow_root')
    require(type(params) is dict and set(params)==fields,'N03_PROBE_EXACT_FIELDS')
    require(params['mode'] in {'acl','endpoint'} and params['username'] in {'bobby','thanhvuong'}
        and integer(params['uid'],1,2**31-1),'N03_PROBE_ACTUAL_USER_IDENTITY')
    require(type(params['deadline_epoch']) in (int,float) and math.isfinite(params['deadline_epoch'])
        and now<params['deadline_epoch']-60<=settings['deadline']-60,'N03_PROBE_FIXED_PHASE_DEADLINE')
    for key in ('artifact_sha256','snapshot_sha256'):
        require(isinstance(params[key],str) and re.fullmatch('[0-9a-f]{64}',params[key]) is not None,'N03_PROBE_EXACT_ARTIFACT_SNAPSHOT_PINS')
    def public(value):
        require(isinstance(value,str) and 0<len(value)<=768,'N03_PROBE_PUBLIC_PATH')
        path=Path(value)
        require(path.is_absolute() and str(path)==value and '..' not in path.parts
            and str(path).startswith(str(STORAGE)+'/crypto/okx/nonbook_history/version=v1/snapshot='),
            'N03_PROBE_ONLY_NEW_DATASET_PUBLIC_PATHS')
        return path
    artifact=public(params['artifact'])
    require(re.fullmatch(r'primus_historical_market_data-0\.1\.0rc[0-9]+-py3-none-any\.whl',artifact.name)
        is not None,'N03_PROBE_VERSIONED_PUBLIC_READER')
    require(type(params['public_files']) is list and 5<=len(params['public_files'])<=8
        and len(set(params['public_files']))==len(params['public_files'])
        and params['artifact'] in params['public_files'],'N03_PROBE_EXPLICIT_PUBLIC_FILES')
    manifest=STORAGE/'_primus_metadata/release_manifest.json'
    for value in params['public_files']:
        if value!=str(manifest):require(public(value).parent==artifact.parent,'N03_PROBE_SAME_RELEASE_PREFIX')
    require({str(artifact),str(artifact.parent/'release.json'),str(artifact.parent/'index.sqlite'),str(manifest)}
        <=set(params['public_files']) and any(re.fullmatch('part-[0-9]{8}\\.parquet',Path(value).name)
            for value in params['public_files']),'N03_PROBE_WHEEL_DESCRIPTOR_INDEX_PAYLOAD_AND_MANIFEST_REQUIRED')
    require(type(params['public_directories']) is list and 3<=len(params['public_directories'])<=4,
        'N03_PROBE_EXPLICIT_PUBLIC_DIRECTORIES')
    require({str(STORAGE),str(manifest.parent),str(artifact.parent)}<=set(params['public_directories']),
        'N03_PROBE_CANONICAL_METADATA_AND_SNAPSHOT_DIRECTORY_DENIALS_REQUIRED')
    for value in params['public_directories']:
        if value not in {str(STORAGE),str(manifest.parent)}:
            require(public(value)==artifact.parent,'N03_PROBE_SAME_RELEASE_DIRECTORY')
    cases=params['cases']
    shadow=execution_profile=='A1-COMPLETE' and params['mode']=='acl'
    if shadow:
        require(public(params['shadow_root'])==artifact.parent/'_reader_shadow',
            'COMPLETE_PROBE_ONLY_SAME_SNAPSHOT_SHADOW')
    require(type(cases) is list and (1<=len(cases)<=8 if params['mode']=='endpoint' or shadow else not cases),
        'N03_PROBE_BOUNDED_CASES')
    seen=set()
    for case in cases:
        require(type(case) is dict and set(case)=={'kind','instrument','bar','start_ms','end_ms','coverage_rows'},
            'N03_PROBE_EXACT_QUERY_FIELDS')
        require(case['kind'] in {'trades','bars','mark'} and isinstance(case['instrument'],str)
            and 0<len(case['instrument'])<=160
            and (case['bar'] is None if case['kind']=='trades' else case['bar']=='1m')
            and integer(case['start_ms'],0,2**63-1) and integer(case['end_ms'],1,2**63-1)
            and 0<case['end_ms']-case['start_ms']<=86400000
            and integer(case['coverage_rows'],1,2**63-1),'N03_PROBE_NATIVE_BOUNDED_QUERY')
        key=(case['kind'],case['instrument'],case['bar'])
        require(key not in seen,'N03_PROBE_DUPLICATE_CASE');seen.add(key)
    return artifact


def deny_file_write(path):
    """A real EACCES/EPERM, not a read-only probe mount or a missing file."""
    require(path.is_file() and not path.is_symlink(),'N03_PROBE_EXISTING_FILE_FOR_WRITE_DENIAL')
    try:fd=os.open(path,os.O_WRONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    except OSError as exc:
        require(exc.errno in {errno.EACCES,errno.EPERM},'N03_PROBE_WRITE_DENIAL_NOT_NATIVE_ACL')
        return
    os.close(fd);require(False,'N03_PROBE_PUBLIC_FILE_UNEXPECTEDLY_WRITABLE')


def page_values(page,case,*,snapshot_sha256):
    require(page['snapshot_id']==snapshot_sha256 and integer(page['rows'],1,16)
        and page['table'].num_rows==page['rows'] and 0<page['bytes']<=256*1024
        and page['table'].get_total_buffer_size()==page['bytes'],'N03_PROBE_PAGE_PIN_ROWS_OWNED_BYTES')
    values=page['table'].to_pylist();keys=[]
    for row in values:
        require(row['venue']=='OKX' and row['instrument']==case['instrument']
            and row['series_kind']==case['kind'] and (row['bar'] or None)==case['bar']
            and type(row['event_ts_ms']) is int and type(row['known_from_ms']) is int
            and case['start_ms']<=row['event_ts_ms']<case['end_ms']
            and row['known_from_ms']>=row['event_ts_ms'] and row['capacity_observed'] is False,
            'N03_PROBE_NATIVE_IDENTITY_HALF_OPEN_KNOWLEDGE')
        require(all(row.get(key) is None or isinstance(row[key],Decimal) for key in NUMERIC),
            'N03_PROBE_EXACT_DECIMAL_NO_FLOAT')
        require((row['trade_id'] is None or isinstance(row['trade_id'],str)
            and re.fullmatch('[0-9]{1,128}',row['trade_id']) is not None)
            and isinstance(row['event_key'],str) and re.fullmatch('[0-9a-f]{64}',row['event_key']) is not None,
            'N03_PROBE_EXACT_TEXT_TRADE_ID_AND_EVENT_KEY')
        trade=str(int(row['trade_id'] or '0'));key=(row['event_ts_ms'],len(trade),trade,row['event_key'])
        require(not keys or key>keys[-1],'N03_PROBE_ORDER_DUPLICATE');keys.append(key)
    return keys


def command(params,source_bytes,*,source_sha256,execution_profile='N03'):
    """Pure argv for a reviewed frozen probe; never read a private script as user.

    No login shell/.bashrc, shell interpolation, pip or environment rewrite.
    chdir happens AFTER sudo switches to that actual user, so Bobby does not
    need to traverse Thanhvuong's private home. -I keeps the inherited cwd/
    PYTHONPATH from substituting checkout modules for the pinned wheel.
    """
    config(params,now=time.time(),execution_profile=execution_profile)
    require(type(source_bytes) is bytes and 0<len(source_bytes)<=65536
        and hashlib.sha256(source_bytes).hexdigest()==source_sha256,'N03_PROBE_FROZEN_SOURCE_PIN')
    pool=Path('/home')/params['username']/'pool_alpha'
    code='import os;os.chdir('+repr(str(pool))+')\n'
    if execution_profile=='N03':code+=source_bytes.decode('utf-8')
    else:
        # Frozen stdlib-only probe code, not an import from operator state or
        # a mutable checkout. Suppress its old __main__ entrypoint and call
        # the explicit new profile; never renew the old N03 clock implicitly.
        code+="namespace={'__name__':'_primus_frozen_user_probe'}\n"
        code+='exec(compile('+repr(source_bytes.decode('utf-8'))+",'<frozen-probe>','exec'),namespace)\n"
        code+="namespace['main'](execution_profile="+repr(execution_profile)+")\n"
    argument=json.dumps(params,sort_keys=True,separators=(',',':'))
    require(len(argument.encode())<=16384,'N03_PROBE_BOUNDED_JSON_ARGUMENT')
    return ['sudo','-n','-u',params['username'],'--',str(pool/'.venv/bin/python'),'-I','-B','-c',code,argument]


def io_read():return int(Path('/proc/self/io').read_text().split('rchar:')[1].split()[0])


def security(params,*,relative,status,interfaces,own,phase,parent,execution_profile='N03'):
    """Actual caller observations, never a substitute synthetic user PASS."""
    settings=execution_settings(execution_profile)
    require(re.fullmatch(unit_pattern(params,execution_profile),relative) is not None,
        'N03_PROBE_ACTUAL_FINITE_PHASE_UNIT_CGROUP')
    require(status.get('NoNewPrivs')=='1'
        and all(status.get(key)=='0000000000000000' for key in ('CapEff','CapPrm','CapBnd','CapAmb')),
        'N03_PROBE_REAL_NO_NEW_PRIVILEGES_AND_ALL_CAPS_DROPPED')
    require(interfaces=={'lo'},'N03_PROBE_ACTUAL_NETWORK_NAMESPACE_OFFLINE')
    limits={'cpu.max':'100000 100000','memory.max':str(2*1024**3),'memory.swap.max':'0','pids.max':'128'}
    require(own==phase==limits and parent=={'cpu.max':'300000 100000','memory.max':str(8*1024**3)},
        'N03_PROBE_ONE_CPU_TWO_GIB_AGGREGATE_NO_MULTIPLIED_UNITS')
    return dict(status='ACTUAL_NATIVE_UNIT_AND_AGGREGATE_SECURITY_VERIFIED',unit=relative.rsplit('/',1)[1],
        phase_cgroup=settings['cgroup'],aggregate_cpus=1,aggregate_memory_bytes=2*1024**3,
        swap_bytes=0,network_interfaces=['lo'],no_new_privileges=True,all_capabilities_dropped=True)


def observe_security(params,*,execution_profile='N03'):
    settings=execution_settings(execution_profile);phase_cgroup=settings['cgroup']
    text=Path('/proc/self/cgroup').read_text().splitlines()
    require(len(text)==1 and text[0].startswith('0::'+phase_cgroup+'/'),
        'N03_PROBE_ACTUAL_PHASE_CGROUP_REQUIRED')
    relative=text[0].split('::',1)[1]
    require(re.fullmatch(unit_pattern(params,execution_profile),relative) is not None,'N03_PROBE_EXACT_OWN_UNIT_PATH')
    root=Path('/sys/fs/cgroup')
    def limits(path,keys):return {key:(path/key).read_text().strip() for key in keys}
    status={key:value.strip() for key,value in (line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())}
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}
    keys=('cpu.max','memory.max','memory.swap.max','pids.max')
    return security(params,relative=relative,status=status,interfaces=interfaces,
        own=limits(root/relative.lstrip('/'),keys),phase=limits(root/phase_cgroup.lstrip('/'),keys),
        parent=limits(root/Path(phase_cgroup).parent.as_posix().lstrip('/'),('cpu.max','memory.max')),
        execution_profile=execution_profile)


def run(params,*,execution_profile='N03'):
    started=time.monotonic();cpu_started=time.process_time();reads_started=io_read()
    settings=execution_settings(execution_profile)
    artifact=config(params,now=time.time(),execution_profile=execution_profile)
    user=params['username'];pool=Path('/home')/user/'pool_alpha'
    require(os.getuid()==os.geteuid()==params['uid']==pwd.getpwnam(user).pw_uid
        and Path.cwd().resolve()==pool and Path(sys.prefix)==pool/'.venv',
        'N03_PROBE_OWN_LINUX_USER_POOL_AND_VENV')
    if user=='thanhvuong':require(996 in {*os.getgroups(),os.getgid()},'N03_PROBE_EXISTING_READER_GROUP_REQUIRED')
    isolation=observe_security(params,execution_profile=execution_profile)
    versions={name:importlib.metadata.version(name) for name in ('duckdb','pandas','pyarrow')}
    require(versions=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'},'N03_PROBE_EXISTING_USER_DEPENDENCIES_MATCH_CONTRACT')
    def guard():
        require(time.time()<params['deadline_epoch']-60 and time.monotonic()-started<110
            and time.process_time()-cpu_started<100,'N03_PROBE_FINITE_PHASE_CPU_WALL')
        require(io_read()-reads_started<=4*1024**3,'N03_PROBE_CONSERVATIVE4GIB_READ_BOUND')
    guard()
    require(artifact.resolve()==artifact and artifact.is_file() and 0<artifact.stat().st_size<=2*MIB,
        'N03_PROBE_BOUNDED_PHYSICAL_WHEEL')
    require(hashlib.sha256(artifact.read_bytes()).hexdigest()==params['artifact_sha256'],'N03_PROBE_WHEEL_SHA256')
    for value in params['public_files']:
        guard();path=Path(value)
        require(path.resolve()==path and stat.S_ISREG(path.lstat().st_mode),'N03_PROBE_PHYSICAL_PUBLIC_FILE')
        with path.open('rb') as stream:require(bool(stream.read(64)),'N03_PROBE_ACTUAL_PUBLIC_FILE_READ')
        if user=='thanhvuong':deny_file_write(path)
    if user=='thanhvuong':
        for value in params['public_directories']:
            require(Path(value).is_dir() and not os.access(value,os.W_OK|os.X_OK),'N03_PROBE_PUBLIC_DIRECTORY_WRITE_DENIED')
        try:
            with settings['private'].open('rb') as stream:stream.read(1)
        except OSError as exc:require(exc.errno in {errno.EACCES,errno.EPERM},'N03_PROBE_PRIVATE_DENIAL_NOT_MISSING_PATH')
        else:require(False,'N03_PROBE_PRIVATE_STATE_UNEXPECTEDLY_READABLE')
    results=[];module=None
    if params['mode']=='endpoint' or (execution_profile=='A1-COMPLETE' and params['mode']=='acl'):
        sys.path.insert(0,str(artifact))
        import data_loader
        from data_loader import OkxNonbookHistory
        from primus.historical_market_data import OkxNonbookHistory as namespaced
        import loaders.okx_nonbook as implementation
        require(OkxNonbookHistory is namespaced and data_loader.__file__.startswith(str(artifact)+'/')
            and implementation.__file__.startswith(str(artifact)+'/'),'N03_PROBE_NEW_WHEEL_NOT_OLD_INSTALLED_READER')
        module=data_loader.__file__
        root=Path(params['shadow_root']) if params.get('shadow_root') else STORAGE
        reader=OkxNonbookHistory(storage_root=root,snapshot_id=params['snapshot_sha256'])
        require(reader.snapshot_id==params['snapshot_sha256'],'N03_PROBE_PUBLIC_RELEASE_PIN')
        for case in params['cases']:
            guard();query={key:case[key] for key in ('kind','instrument','bar')}
            coverage=reader.coverage(**query);require(coverage['rows']==case['coverage_rows'],'N03_PROBE_EXACT_INDEX_COVERAGE')
            query.update(start_ms=case['start_ms'],end_ms=case['end_ms'],max_rows=16,max_bytes=256*1024)
            first=reader.page(**query);keys=page_values(first,case,snapshot_sha256=params['snapshot_sha256'])
            resumed=False
            if first['cursor'] is not None:
                second=reader.page(**query,cursor=first['cursor'])
                following=page_values(second,case,snapshot_sha256=params['snapshot_sha256'])
                require(following[0]>keys[-1] and not set(keys)&set(following),'N03_PROBE_CURSOR_RESUME_NO_DUPLICATE')
                resumed=True
                try:reader.page(**dict(query,end_ms=case['end_ms']+1),cursor=first['cursor'])
                except ValueError:pass
                else:require(False,'N03_PROBE_CURSOR_QUERY_MISMATCH_ACCEPTED')
            guard();results.append(dict(kind=case['kind'],instrument=case['instrument'],bar=case['bar'],
                coverage_rows=coverage['rows'],page_rows=first['rows'],page_bytes=first['bytes'],cursor_resumed=resumed))
    guard()
    return dict(status=settings['status'],mode=params['mode'],username=user,uid=os.getuid(),
        gid=os.getgid(),groups=sorted({*os.getgroups(),os.getgid()}),security=isolation,codec_versions=versions,
        own_pool=str(pool),own_venv=sys.prefix,module=module,queries=results,
        reader_snapshot_sha256=params['snapshot_sha256'],artifact_sha256=params['artifact_sha256'],
        native_write_and_private_denials_tested=user=='thanhvuong',wall_seconds=time.monotonic()-started,
        cpu_seconds=time.process_time()-cpu_started,read_rchar_bytes=io_read()-reads_started,
        process_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        environment_changed=False,network_requests=0,manifest_changed=False,raw_deleted=0)


def main(*,execution_profile='N03'):
    require(len(sys.argv)==2 and len(sys.argv[1].encode())<=16384,'N03_PROBE_BOUNDED_JSON_ARGUMENT')
    def stop(*_):raise TimeoutError('N03_PROBE_WALL_STOP')
    signal.signal(signal.SIGALRM,stop);signal.alarm(120)
    try:print(json.dumps(run(json.loads(sys.argv[1]),execution_profile=execution_profile),sort_keys=True))
    finally:signal.alarm(0)


if __name__=='__main__':main()
