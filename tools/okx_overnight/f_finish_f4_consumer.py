"""Finite installed-user six-family probes, never publication authority.

Reuse the exact original F3 installed-wheel authenticator without changing
its module/global state. The host freezes BOTH sources and collects actual
unit exit/profile/costs. A supplied success/config cannot grant CAS or timer.
"""
from datetime import datetime, timezone
from contextlib import closing
from decimal import Decimal
import errno
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import pwd
import resource
import signal
import sys
import time

MIB, GIB = 1024**2, 1024**3
STORAGE = Path('/srv/primus/historical-market-data/storage')
FINISH = 1795341038
IDS = ('okx_ohlcv_1m_v1', 'okx_futures_metrics_5m_v1', 'okx_daily_universe_v1',
    'okx_core_history_v1', 'okx_rfq_public_executions_v1', 'okx_nitro_market_history_v1')
CPU, WALL, READ, DECODE = 45, 90, 768*MIB, 128*MIB
ONGOING_QUERY = 'HMD_F4_ONGOING_INSTALLED_QUERY_WORK_V1'
FINITE_QUERY = 'HMD_F4_AUTHENTICATED_FINITE_INSTALLED_QUERY_V1'
# A read-only projection of the already approved stage9 clock, not a grant.
# Only ActualUsers, after fresh authority AND pending-WORKER authentication,
# may attach this envelope. Legacy/default and ongoing clocks stay separate.
STAGE9_FIRST,STAGE9_END = 1795331851,1795417200
STAGE9_TOKEN = 'a2aa2d7b4c4120f22bd3dee78caa6ded4c04fb38594cb600279450b4341d2119'


def require(ok, reason):
    if not ok: raise ValueError(reason)


def pin(value):
    require(type(value) is str and len(value) == 64 and set(value) <= set('0123456789abcdef'),
        'F4_USER_EXACT_SHA256')
    return value


def digest(raw): return hashlib.sha256(raw).hexdigest()


def config(p, *, now):
    fields = {'username', 'uid', 'gid', 'groups', 'venv',
        'mode', 'cycle', 'manifest_sha256', 'canonical_manifest_sha256', 'references',
        'artifact_reference', 'reader_artifact_references', 'deadline_epoch',
        'probe_source_sha256', 'authenticator_sha256'}
    require(type(p) is dict and set(p) in (fields, fields | {'ongoing_work'}, fields | {'finite_work'}),
        'F4_USER_EXACT_CONFIG')
    uid = {'bobby': 1000, 'thanhvuong': 1001}.get(p['username'])
    require(uid is not None and type(p['uid']) is type(p['gid']) is int
        and p['uid'] == p['gid'] == uid and type(p['groups']) is list
        and p['groups'] == sorted(set(p['groups'])) and uid in p['groups']
        and all(type(v) is int and v > 0 for v in p['groups'])
        and (uid != 1001 or 996 in p['groups'])
        and p['venv'] in ({'.venv', '.venv-hmd-reader'} if uid == 1000 else {'.venv'}),
        'F4_USER_ONLY_THREE_EXISTING_OWN_ENVIRONMENTS')
    require(p['mode'] in {'baseline', 'shadow', 'post'}
        and type(p['deadline_epoch']) in (int, float) and math.isfinite(p['deadline_epoch'])
        and now < p['deadline_epoch']-30, 'F4_USER_BOUNDED_EXACT_QUERY_CLOCK')
    if 'finite_work' in p:
        authority=p['finite_work']
        require(type(authority) is dict and set(authority)=={'schema','stage',
            'authority_sha256','card_sha256','activation_binding','finite_token',
            'source_zip_sha256','cycle','first_epoch','hard_end_epoch','query_deadline_epoch'}
            and authority['schema']==FINITE_QUERY and authority['stage']=='f4-stage-9'
            and p['mode'] in {'shadow','post'} and authority['cycle']==p['cycle']
            and type(authority['first_epoch']) is type(authority['hard_end_epoch']) is int
            and authority['first_epoch']==STAGE9_FIRST and authority['hard_end_epoch']==STAGE9_END
            and authority['finite_token']==STAGE9_TOKEN
            and type(authority['query_deadline_epoch']) in (int,float)
            and authority['query_deadline_epoch']==p['deadline_epoch']
            and STAGE9_FIRST<=now<p['deadline_epoch']-30
            and p['deadline_epoch']<=STAGE9_END,
            'F4_USER_AUTHENTICATED_FIXED_STAGE9_FINITE_QUERY_NOT_NEW_AUTHORITY')
        for key in ('authority_sha256','card_sha256','activation_binding',
                'finite_token','source_zip_sha256','cycle'):pin(authority[key])
    elif 'ongoing_work' not in p:
        require(p['deadline_epoch'] <= FINISH, 'F4_USER_ORIGINAL_FINITE_CLOCK')
    else:
        authority = p['ongoing_work']
        require(type(authority) is dict and set(authority) == {'schema',
            'commissioning_certificate_sha256', 'accepted_control_sha256', 'daily_work_token',
            'source_zip_sha256', 'work_started_ms', 'work_deadline_ms', 'service_mode', 'cycle'}
            and authority['schema'] == ONGOING_QUERY and p['mode'] in {'shadow', 'post'}
            and authority['service_mode'] in {'eth-rest', 'venue'}
            and authority['cycle'] == p['cycle']
            and all(type(authority[key]) is int for key in ('work_started_ms', 'work_deadline_ms'))
            and authority['work_started_ms'] <= now*1000 < authority['work_deadline_ms']
            and authority['work_started_ms']//86400000 == int(now*1000)//86400000
            and authority['work_deadline_ms'] <= (int(now*1000)//86400000+1)*86400000-60000
            and p['deadline_epoch'] == authority['work_deadline_ms']/1000,
            'F4_USER_DISTINCT_ONGOING_DAY_WORK_NOT_FINITE_CLOCK_OR_GRANT')
        for key in ('commissioning_certificate_sha256', 'accepted_control_sha256',
                'daily_work_token', 'source_zip_sha256', 'cycle'): pin(authority[key])
    for key in ('cycle', 'manifest_sha256', 'canonical_manifest_sha256',
            'probe_source_sha256', 'authenticator_sha256'): pin(p[key])
    refs=p['references'];artifact=p['artifact_reference']
    require(type(refs) is dict and set(refs) == set(IDS), 'F4_USER_ALL_SIX_PINNED_FAMILIES')
    for value in refs.values():
        require(type(value) is dict and set(value) == {'path', 'sha256'}, 'F4_USER_EXACT_RELEASE_REFERENCE')
        relative(value['path']);pin(value['sha256'])
    require(type(artifact) is dict and set(artifact) == {'path', 'sha256', 'version'}
        and artifact['version'] == '0.1.0rc13', 'F4_USER_UNCHANGED_QUALIFIED_READER')
    relative(artifact['path']);pin(artifact['sha256'])
    artifacts=p['reader_artifact_references']
    require(type(artifacts) is dict and set(artifacts) == set(IDS), 'F4_USER_ALL_HISTORICAL_READER_PINS')
    for ref in artifacts.values():
        require(type(ref) is dict and set(ref) == {'path','sha256','version'}
            and ref['version'] in {'0.1.0rc9','0.1.0rc12','0.1.0rc13'}, 'F4_USER_EXACT_QUALIFIED_HISTORICAL_READER')
        relative(ref['path']);pin(ref['sha256'])
    name='primus-hmd-okx-f4-user-'+p['cycle'][:16]+'-'+p['mode']+'-'+p['username']
    if p['venv'] == '.venv-hmd-reader': name += '-reader'
    root=STORAGE/('crypto/okx/reader_qualification/f4-'+p['cycle']+'/_reader_shadow') if p['mode']=='shadow' else STORAGE
    return root, name


def relative(value):
    require(type(value) is str and 0 < len(value) <= 1024 and str(Path(value)) == value
        and not Path(value).is_absolute() and not any(n in {'.', '..'} for n in value.split('/'))
        and '\\' not in value and '\x00' not in value, 'F4_USER_ONLY_CANONICAL_RELATIVE_PATH')
    return value


def document(root, ref, original):
    path=root/relative(ref['path']);raw=original['bounded'](path,4*MIB)
    require(digest(raw) == pin(ref['sha256']), 'F4_USER_PINNED_PUBLIC_METADATA')
    return json.loads(raw)


def selector(root, dataset, body, *, reader=None):
    """Read only fixed public index metadata, never mutable/private journals."""
    if dataset == IDS[3]:
        profiles=[v for v in body['series'] if v.get('kind') == 'index'
            and v.get('identity') == 'ETH-USD' and v.get('bar') == '1m']
        require(1 <= len(profiles) <= 32, 'F4_USER_REAL_INDEX_PROFILES_REQUIRED')
        profile=max(profiles,key=lambda v:v['last_event_ms']);at=profile['last_event_ms']
        return dict(kind='index',identity='ETH-USD',start_ms=at,end_ms=at+1,
            filters={k:profile[k] for k in ('bar','price_role')})
    ref=body['index'];path=root/relative(ref['path'])
    require(path.resolve() == path and path.is_file() and not path.is_symlink()
        and path.stat().st_size == ref['bytes'] and path.stat().st_size <= 256*MIB,
        'F4_USER_BOUNDED_PHYSICAL_PUBLIC_INDEX')
    require(reader is not None and reader.index == path and reader.release == body,
        'F4_USER_ORIGINAL_AUTHENTICATED_SDK_BEFORE_INDEX_SQL')
    # Construct the original installed SDK BEFORE this nomination SELECT: its
    # constructor authenticates the descriptor/index SHA, and _db checks the
    # same inode/signature again. Never inspect an unverified SQLite file.
    with closing(reader._db()) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        if dataset in IDS[:3]:
            rows=db.execute('SELECT market,first_ms,last_ms FROM series WHERE instrument=?',
                ('ETH-USDT-SWAP',)).fetchall()
            require(len(rows) == 1 and rows[0][0] == 'SWAP', 'F4_USER_EXACT_EXISTING_ETH_SWAP_SERIES')
            step={IDS[0]:60000,IDS[1]:300000,IDS[2]:86400000}[dataset]
            return dict(instrument='ETH-USDT-SWAP',start_ms=max(rows[0][1],rows[0][2]-step),end_ms=rows[0][2]+step)
        query=('rfq_package','ETH_PACKAGE','') if dataset == IDS[4] else (
            'nitro_candle','ETH-USDT_ETH-USDT-SWAP','1m')
        rows=db.execute('SELECT first_ms,last_ms FROM series WHERE dataset=? AND instrument=? AND bar=?',query).fetchall()
        require(len(rows) == 1, 'F4_USER_EXACT_EXISTING_LIQUIDITY_SERIES')
        start=rows[0][1] if dataset == IDS[4] else max(rows[0][0],rows[0][1]-60000)
        out=dict(dataset=query[0],instrument=query[1],start_ms=start,end_ms=rows[0][1]+1)
        if query[2]:out['bar']=query[2]
        return out


def exact(value):
    if isinstance(value, Decimal):
        require(value.is_finite(), 'F4_USER_NONFINITE_NATIVE_DECIMAL')
        return {'decimal':str(value)}
    if type(value) is dict:return {k:exact(v) for k,v in value.items()}
    if type(value) is list:return [exact(v) for v in value]
    require(type(value) in {str,int,bool,type(None)}, 'F4_USER_NO_FLOAT_FINANCIAL_COERCION')
    return value


def gap_coverage(reader,body,instrument):
    """Verify the installed V1 API exposes separate intervals, not MAX(time)."""
    gaps=body['quality'].get('historical_gaps',{})
    if not gaps:return None
    require(type(gaps) is dict and instrument in gaps,'F4_USER_PUBLIC_GAP_CATALOGUE')
    gap=gaps[instrument];value=reader.coverage(instrument)
    require(value['source_history_complete'] is False
        and value['continuous_between_intervals'] is False
        and value['source_disposition']=='SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS'
        and value['quality']==body['quality'],'F4_USER_INSTALLED_READER_HONEST_GAP_QUALITY')
    intervals=value['intervals'];start,end=gap['start_ms'],gap['end_ms']
    require(type(start) is type(end) is int and start<end
        and gap['source_disposition']=='SOURCE_UNRESOLVED' and gap['eof'] is False
        and any(i['end_ms']==start for i in intervals)
        and any(i['start_ms']==end and i['missing']==0 and i['observed']==i['expected'] for i in intervals)
        and all(i['end_ms']<=start or i['start_ms']>=end for i in intervals),
        'F4_USER_INSTALLED_READER_MUST_NOT_BRIDGE_SOURCE_GAP')
    return dict(source_history_complete=False,continuous_between_intervals=False,
        source_disposition=value['source_disposition'],gap=gap,intervals=intervals)


def public_acl_files(params):
    """ACL checks use the canonical RW view, not a read-only shadow mount.

    Shadow queries still use the proposed manifest in the unit-private view.
    The publisher must place only its NEW inactive prefixes before pre-CAS
    probes. Read-only bind EROFS is deliberately not accepted as ACL proof.
    """
    return list(dict.fromkeys([STORAGE/'_primus_metadata/release_manifest.json',
        STORAGE/relative(params['artifact_reference']['path']),
        *[STORAGE/relative(params['references'][key]['path']) for key in IDS]]))


def page_probe(reader, request, guard):
    """Two owned rows vs actual one-row cancellation/cursor, no eager history."""
    def page(count, cursor=None):
        guard();value=reader.page(**request,max_rows=count,max_bytes=MIB,cursor=cursor)
        table=value['table'];require(table.num_rows <= count and table.get_total_buffer_size() <= MIB,
            'F4_USER_BOTH_OWNED_ROW_AND_BUFFER_BOUNDS')
        return table.to_pylist(),value['cursor']
    baseline,_=page(2);first,cursor=page(1)
    require(first and baseline and 1 <= len(first) <= len(baseline) <= 2, 'F4_USER_REAL_POSITIVE_PAYLOAD_REQUIRED')
    resumed=[]
    if cursor is not None:
        require(type(cursor) is str and 0 < len(cursor) <= 8192, 'F4_USER_BOUNDED_NATIVE_CURSOR')
        resumed,_=page(1,cursor)
        changed=dict(request,end_ms=request['end_ms']+1)
        try:reader.page(**changed,max_rows=1,max_bytes=MIB,cursor=cursor)
        except ValueError as exc:require('cursor' in str(exc).lower(), 'F4_USER_WRONG_QUERY_REJECTION_CAUSE')
        else:require(False, 'F4_USER_CURSOR_QUERY_MUTATION_ACCEPTED')
    require(first+resumed == baseline, 'F4_USER_EXACT_CURSOR_RESUME_PREFIX')
    return baseline,dict(rows=len(baseline),cursor_resumed=cursor is not None,
        cursor_not_needed=cursor is None,range_is_complete_history=False)


def run(params, authenticator_source):
    start=time.monotonic();cpu=time.process_time();root,name=config(params,now=time.time())
    require(type(authenticator_source) is bytes and 0 < len(authenticator_source) <= 65536
        and digest(authenticator_source) == params['authenticator_sha256'], 'F4_USER_FROZEN_ORIGINAL_AUTHENTICATOR')
    original={'__name__':'_frozen_original_f3_authenticator'}
    exec(compile(authenticator_source,'<frozen-original-F3-authenticator>','exec'),original)
    pool=Path('/home')/params['username']/'pool_alpha'
    require(os.getuid() == os.geteuid() == params['uid'] == pwd.getpwnam(params['username']).pw_uid
        and os.getgid() == params['gid'] and sorted({*os.getgroups(),os.getgid()}) == params['groups']
        and Path.cwd() == pool and Path(sys.prefix) == pool/params['venv'], 'F4_USER_ACTUAL_OWN_IDENTITY_ENVIRONMENT')
    relative_cgroup=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    require(relative_cgroup == '/primus.slice/primus-build.slice/'+name+'.service', 'F4_USER_EXACT_OWN_UNIT_CGROUP')
    cg=Path('/sys/fs/cgroup')/relative_cgroup.lstrip('/')
    require(all((cg/key).read_text().strip() == value for key,value in {
        'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}.items())
        and (cg.parent/'cpu.max').read_text().strip() == '300000 100000'
        and (cg.parent/'memory.max').read_text().strip() == str(8*GIB), 'F4_USER_ACTUAL_SHARED_CPU_MEMORY_SWAP_LIMITS')
    status=dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    require(status['NoNewPrivs'].strip() == '1' and all(status[k].strip() == '0000000000000000'
        for k in ('CapEff','CapPrm','CapBnd','CapAmb')) and interfaces == {'lo'}, 'F4_USER_ACTUAL_OFFLINE_DROPPED_PRIVILEGES')
    def reads():return int(Path('/proc/self/io').read_text().split('rchar:')[1].split()[0])
    before=reads()
    def guard():
        require(time.time() < params['deadline_epoch']-30 and time.monotonic()-start < WALL-15
            and time.process_time()-cpu < CPU-5 and reads()-before+DECODE < READ,
            'F4_USER_FINITE_CPU_READ_DECODE_WALL_STOP')
        require(dict(line.split() for line in (cg/'memory.events').read_text().splitlines())['oom_kill'] == '0',
            'F4_USER_ACTUAL_NO_OOM')
    guard();manifest=original['bounded'](STORAGE/'_primus_metadata/release_manifest.json',4*MIB)
    require(digest(manifest) == params['canonical_manifest_sha256'], 'F4_USER_CANONICAL_PREIMAGE_UNCHANGED')
    raw=original['bounded'](root/'_primus_metadata/release_manifest.json',4*MIB)
    require(digest(raw) == params['manifest_sha256'], 'F4_USER_PINNED_VIEW_MANIFEST')
    entries={e['dataset_id']:e for e in json.loads(raw)['datasets']}
    for dataset in IDS:
        require(entries[dataset]['release_index_reference'] == params['references'][dataset]
            and entries[dataset]['reader_artifact_reference'] == params['reader_artifact_references'][dataset],
            'F4_USER_ALL_SIX_RELEASE_AND_HISTORICAL_READER_PINS')
    artifact=STORAGE/params['artifact_reference']['path']
    require(digest(original['bounded'](artifact,2*MIB)) == params['artifact_reference']['sha256'], 'F4_USER_EXISTING_PUBLIC_WHEEL_HASH')
    site,pins=original['installed_reader'](artifact,params['artifact_reference']['version'])
    codecs={key:importlib.metadata.version(key) for key in original['CODECS']}
    require(codecs == original['CODECS'], 'F4_USER_UNCHANGED_CODEC_VERSIONS')
    from data_loader import (CryptoOKX1m, OKXFuturesMetrics5m, OKXDailyMatrix,
        OkxMarketHistory, HistoricalRfqExecutions, HistoricalNitroHistory)
    classes=(CryptoOKX1m,OKXFuturesMetrics5m,OKXDailyMatrix,OkxMarketHistory,HistoricalRfqExecutions,HistoricalNitroHistory)
    results=[];public_files=public_acl_files(params)
    for dataset,cls in zip(IDS,classes):
        guard();body=document(root,params['references'][dataset],original)
        reader=cls(storage_root=root)
        request=selector(root,dataset,body,reader=reader)
        coverage=gap_coverage(reader,body,request['instrument']) if dataset in IDS[:3] else None
        if dataset == IDS[3]:
            stamp=lambda n:datetime.fromtimestamp(n/1000,timezone.utc).isoformat()
            iterator=reader.iter_batches(kind=request['kind'],identities=[request['identity']],
                start_date=stamp(request['start_ms']),end_date=stamp(request['end_ms']),end_exclusive=True,
                snapshot_id=params['references'][dataset]['sha256'],target_bytes=65536,check_val=True,**request['filters'])
            try:
                batch=next(iterator,None);require(batch is not None and batch.num_rows == 1
                    and batch.get_total_buffer_size() <= 65536, 'F4_USER_EXACT_ONE_INDEX_EVENT_BOUND')
                rows=batch.to_pylist();require(next(iterator,None) is None, 'F4_USER_ONE_EVENT_QUERY_NOT_EXTRA_ROWS')
            finally:iterator.close()
            paging=dict(rows=1,cursor_not_applicable=True)
        else:rows,paging=page_probe(reader,request,guard)
        time_key='time' if dataset in IDS[:3] else 'event_ts_ms'
        require(all(type(r[time_key]) is int and request['start_ms'] <= r[time_key] < request['end_ms'] for r in rows),
            'F4_USER_EXACT_HALF_OPEN_TIME_RANGE')
        encoded=json.dumps(exact(rows),sort_keys=True,separators=(',',':')).encode()
        require(len(encoded) <= 2*MIB, 'F4_USER_RETAINED_SMALL_QUERY_PROOF')
        results.append(dict(dataset_id=dataset,request=request,sha256=digest(encoded),**paging,
            **(dict(gap_coverage=coverage) if coverage is not None else {})))
    guard();require(original['installed_reader'](artifact,params['artifact_reference']['version']) == (site,pins),
        'F4_USER_INSTALLED_CODE_CHANGED_DURING_QUERY')
    require(digest(original['bounded'](STORAGE/'_primus_metadata/release_manifest.json',4*MIB))
        == params['canonical_manifest_sha256'], 'F4_USER_CANONICAL_CHANGED_DURING_QUERY')
    if params['username'] == 'thanhvuong':
        for path in public_files:original['deny_write'](path)
        private=STORAGE.parent/'state/okx_historical/phase_f_finish/20261115-F-v1/activation.json'
        try:
            fd=os.open(private,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        except OSError as exc:require(exc.errno in {errno.EACCES,errno.EPERM}, 'F4_USER_PRIVATE_STATE_NATIVE_ACCESS_DENIAL')
        else:os.close(fd);require(False, 'F4_USER_PRIVATE_STATE_WAS_READABLE')
    guard()
    return dict(status='F4_ACTUAL_INSTALLED_SIX_FAMILY_QUERY_REQUIRES_HOST_TERMINAL',
        mode=params['mode'],username=params['username'],venv=params['venv'],manifest_sha256=params['manifest_sha256'],
        results=results,codec_versions=codecs,installed_code_sha256=pins,actual_cgroup=relative_cgroup,
        cpu_seconds=time.process_time()-cpu,wall_seconds=time.monotonic()-start,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cgroup_cpu_seconds=int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6,
        actual_oom_kills=0,
        read_decode_charged_bytes=reads()-before+DECODE,decode_reserve_bytes=DECODE,
        actual_reader_acl_denials=params['username']=='thanhvuong',environment_changed=False,
        provider_requests=0,consumer_released=False,commissioned=False)


def native_argv(params, source, original_source, *, now, proposed_path=None):
    root,name=config(params,now=now)
    require(type(source) is bytes and 0 < len(source) <= 65536
        and digest(source) == params['probe_source_sha256'] and type(original_source) is bytes
        and 0 < len(original_source) <= 65536 and digest(original_source) == params['authenticator_sha256'],
        'F4_USER_TWO_EXACT_FROZEN_SOURCES')
    require((params['mode']=='shadow') == (proposed_path is not None), 'F4_USER_EXPLICIT_SHADOW_ONLY_MANIFEST_BIND')
    if proposed_path is not None:
        path=Path(proposed_path);base=Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1')
        require(path.is_absolute() and path.resolve() == path and path.is_file()
            and path.is_relative_to(base) and path.name == 'proposed-manifest.json', 'F4_USER_ONLY_OWN_PHYSICAL_PROPOSED_MANIFEST')
    code=("scope={'__name__':'_frozen_f4_consumer'};exec(compile("+repr(source.decode())+
        ",'<frozen-F4-consumer>','exec'),scope);scope['main']("+repr(original_source)+")")
    require(len(code.encode()) <= 128*1024, 'F4_USER_BOUNDED_FROZEN_UNIT_COMMAND')
    pool='/home/'+params['username']+'/pool_alpha'
    argv=['sudo','-n','systemd-run','--unit='+name,'--wait','--pipe','--collect',
        '--uid='+str(params['uid']),'--gid='+str(params['gid']),'--working-directory='+pool,
        '--property=Slice=primus-build.slice','--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec='+str(WALL),
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=AmbientCapabilities=','--property=ProtectSystem=strict','--property=ReadOnlyPaths='+pool,
        '--property=ReadWritePaths='+str(STORAGE),'--property=SupplementaryGroups='+' '.join(map(str,params['groups'])),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1']
    if params['mode']=='shadow':
        argv+=['--property=BindReadOnlyPaths='+str(STORAGE)+':'+str(root)+' '+str(proposed_path)+':'+str(root/'_primus_metadata/release_manifest.json')]
    return argv+[pool+'/'+params['venv']+'/bin/python','-I','-B','-c',code,json.dumps(params,sort_keys=True,separators=(',',':'))]


def main(original_source):
    require(len(sys.argv) == 2 and len(sys.argv[1].encode()) <= 16384, 'F4_USER_ONE_BOUNDED_CONFIG')
    def stop(*_):raise TimeoutError('F4_USER_FINITE_WALL_STOP')
    signal.signal(signal.SIGALRM,stop);signal.alarm(WALL)
    resource.setrlimit(resource.RLIMIT_CPU,(CPU,CPU+5))
    try:print(json.dumps(run(json.loads(sys.argv[1]),original_source),sort_keys=True))
    finally:signal.alarm(0)
