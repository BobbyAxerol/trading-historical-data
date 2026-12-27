"""Frozen real-user F3 queries; no launch, installation or publication on import.

Only stdlib until the new public wheel is authenticated. Shadow roots are
private UNIT bind mounts, never a copied lake, global mount or state access.
The host controller must attest actual unit terminal/costs and compare all
four user/view receipts before claiming publication.
"""
from datetime import datetime,timezone
from decimal import Decimal,localcontext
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
import sysconfig
import time
import zipfile

MIB,GIB=1024**2,1024**3
STORAGE=Path('/srv/primus/historical-market-data/storage')
PREFIX='crypto/okx/reader_qualification/version=v1/snapshot=20261115F3v1'
SHADOW=STORAGE/PREFIX/'_reader_shadow'
PRIVATE=STORAGE.parent/'state/okx_historical/phase_f_finish/20261117-F3Y-v1/certification-1/control/registration.json'
SLICE='primus-build-hmdf3release.slice'
CGROUP='/primus.slice/primus-build.slice/'+SLICE
NAME='primus-hmd-okx-f3y-20261117-user-'
CORE='fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e'
BOOK='30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84'
CODECS={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
DEADLINE=1794933916.0
READ_CAP=16*GIB
DECODE_RESERVE=GIB
CPU_CAP=200
WALL_CAP=600


def require(ok,reason):
    if not ok:raise ValueError(reason)


def sha(value):return hashlib.sha256(value).hexdigest()


def pin(value):
    require(type(value) is str and len(value)==64 and set(value)<=set('0123456789abcdef'),
        'F3_USER_EXACT_SHA256')
    return value


def stamp(value):return datetime.fromtimestamp(value/1000,timezone.utc).isoformat()


def bounded(path,maximum,*,allow_empty=False):
    path=Path(path);before=path.stat(follow_symlinks=False)
    require(path.resolve()==path and not path.is_symlink() and path.is_file()
        and (0 if allow_empty else 1)<=before.st_size<=maximum,'F3_USER_PHYSICAL_BOUNDED_INPUT')
    raw=path.read_bytes();after=path.stat(follow_symlinks=False)
    key=lambda st:(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
    require(len(raw)==before.st_size and key(before)==key(after),'F3_USER_INPUT_CHANGED')
    return raw


def config(params,*,now):
    require(type(params) is dict and set(params)=={'mode','username','uid','gid','groups',
        'deadline_epoch','artifact_reference','manifest_sha256','canonical_manifest_sha256',
        'reference_checks','negative_checks','noon','midnight','replay','public_files'},
        'F3_USER_EXACT_CONFIGURATION')
    user=params['username'];uid={'bobby':1000,'thanhvuong':1001}.get(user)
    require(uid is not None and params['uid']==params['gid']==uid
        and type(params['groups']) is list and params['groups']==sorted(set(params['groups']))
        and uid in params['groups'] and all(type(n) is int and n>0 for n in params['groups'])
        and (user!='thanhvuong' or 996 in params['groups']) and params['mode'] in {'shadow','post'},
        'F3_USER_EXACT_EXISTING_IDENTITIES_AND_VIEW')
    require(type(params['deadline_epoch']) in (int,float) and math.isfinite(params['deadline_epoch'])
        and now<params['deadline_epoch']-60<=DEADLINE-60,'F3_USER_FIXED_DEADLINE')
    ref=params['artifact_reference']
    require(type(ref) is dict and set(ref)=={'path','sha256','version'}
        and type(ref['version']) is str and ref['version'].startswith('0.1.0rc')
        and ref['version'][len('0.1.0rc'):].isdigit()
        and ref['path']==PREFIX+'/primus_historical_market_data-'+ref['version']+'-py3-none-any.whl',
        'F3_USER_EXACT_NEW_PUBLIC_READER')
    for value in (ref['sha256'],params['manifest_sha256'],params['canonical_manifest_sha256']):pin(value)
    checks=params['reference_checks'];negative=params['negative_checks']
    require(type(checks) is list and len(checks)==6 and type(negative) is list and len(negative)==3,
        'F3_USER_BOTH_DISJOINT_INDEX_GRIDS_AND_NEGATIVE_COVERAGE')
    for row in checks:
        require(type(row) is dict and set(row)=={'as_of_ms','event_ms','known_ms','price'}
            and type(row['as_of_ms']) is type(row['event_ms']) is type(row['known_ms']) is int
            and row['event_ms']+1==row['known_ms']==row['as_of_ms'] and row['as_of_ms']%60000==0
            and type(row['price']) is str and Decimal(row['price']).is_finite()
            and Decimal(row['price'])>0,'F3_USER_EXACT_PAST_CONFIRMED_REFERENCE')
    require(all(type(at) is int and at>=0 for at in negative),'F3_USER_NEGATIVE_ASOFS')
    noon=params['noon'];mid=params['midnight'];replay=params['replay']
    require(type(noon) is dict and set(noon)=={'start_ms','end_ms','instruments','selected'}
        and noon['start_ms']==1791201600000 and noon['end_ms']==1791252000000
        and type(noon['instruments']) is list and len(set(noon['instruments']))==2
        and all(type(n) is str and n.startswith('ETH-USD-') and len(n)<=128 for n in noon['instruments'])
        and type(noon['selected']) is int and 1<=noon['selected']<=8192,
        'F3_USER_FIRST_DAY_ORIGINAL_INSIDE_OUTSIDE_PAIR')
    require(mid==dict(instrument='ETH-USD-261009-2050-C',start_ms=1791244800000,
        end_ms=1791244860000,bootstrap_preroll_days=1),'F3_USER_REAL_PAST_MIDNIGHT_BOOTSTRAP')
    require(type(replay) is dict and set(replay)=={'instrument','start_ms','end_ms'}
        and replay['instrument']==noon['instruments'][0]
        and type(replay['start_ms']) is type(replay['end_ms']) is int
        and 1791158400000<=replay['start_ms']<replay['end_ms']<=1791244800000
        and replay['end_ms']-replay['start_ms']<=60000,'F3_USER_BOUNDED_NATIVE_REPLAY')
    files=params['public_files']
    required={str(STORAGE/ref['path']),str(STORAGE/PREFIX/'qualification.json'),
        str(STORAGE/'_primus_metadata/release_manifest.json')}
    require(type(files) is list and 5<=len(files)<=24 and len(files)==len(set(files))
        and required<=set(files) and any(name.endswith('.parquet') for name in files),
        'F3_USER_PUBLIC_METADATA_AND_ORIGINAL_PAYLOAD_DENIALS')
    for name in files:
        path=Path(name)
        require(type(name) is str and str(path)==name and path.is_absolute()
            and '..' not in path.parts and '\\' not in name and STORAGE in path.parents,
            'F3_USER_ONLY_EXACT_CANONICAL_PATHS')
    return STORAGE/ref['path']


def kernel(params):
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    root=Path('/sys/fs/cgroup');own=root/relative.lstrip('/');phase=root/CGROUP.lstrip('/')
    expected=CGROUP+'/'+NAME+params['mode']+'-'+params['username']+'.service'
    limits={'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
    require(relative==expected and all((path/key).read_text().strip()==value
        for path in (own,phase) for key,value in limits.items())
        and (phase.parent/'cpu.max').read_text().strip()=='300000 100000'
        and (phase.parent/'memory.max').read_text().strip()==str(8*GIB),'F3_USER_ACTUAL_AGGREGATE_CGROUP')
    status=dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
    require(status['NoNewPrivs'].strip()=='1' and all(status[k].strip()=='0000000000000000'
        for k in ('CapEff','CapPrm','CapBnd','CapAmb')) and interfaces=={'lo'},
        'F3_USER_ACTUAL_NO_NETWORK_PRIVILEGES_OR_SWAP')
    return dict(cgroup=relative,private_network=True,capabilities_dropped=True,no_new_privileges=True,
        aggregate_cpu=1,aggregate_memory_bytes=2*GIB,swap_bytes=0)


def deny_write(path):
    try:fd=os.open(path,os.O_WRONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    except OSError as exc:
        require(exc.errno in {errno.EACCES,errno.EPERM},'F3_USER_NATIVE_ACL_NOT_MISSING_OR_RO_MOUNT');return
    os.close(fd);raise ValueError('F3_USER_UNEXPECTED_WRITE_PERMISSION')


def selection(value,*,at,held,end,selected=None,midnight=False):
    require(value.get('status')=='NATIVE_ID_ATM_SELECTION_NOT_FACTOR_OR_FILL_CERTIFICATION'
        and value.get('policy')=='atm20_native_identity'
        and value.get('reference_snapshot_id')==CORE and value.get('book_snapshot_id')==BOOK
        and value.get('as_of_ms')==at and value.get('book_payload_bytes_read')==0
        and value.get('historical_factor_vintages') is False
        and value.get('economic_conversion') is False
        and value.get('automatic_executable_full_chain') is False,'F3_USER_NATIVE_SELECTION_BINDINGS')
    rows=value.get('instruments');ref=value.get('reference',{})
    require(type(rows) is list and len(rows)<=8192 and len({row['instrument'] for row in rows})==len(rows)
        and ref.get('event_ms')==at-1 and ref.get('bar_open_ms')==at-60000 and ref.get('known_ms')==at
        and ref.get('availability')=='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION',
        'F3_USER_PAST_INDEX_AND_BOUNDED_UNIQUE_SELECTION')
    with localcontext() as context:
        context.prec=90;price=Decimal(ref['price']);low,high=price*Decimal('.8'),price*Decimal('1.2')
        for row in rows:
            require(row['first_observed_ms']<=at<row['nominal_expiry_ms']
                and row['entry_eligible'] is (low<=Decimal(row['strike'])<=high)
                and row['held_pin'] is (row['instrument'] in held)
                and row.get('identity_basis')=='PAST_ARCHIVE_PRESENCE_AND_NATIVE_ID_NOT_HISTORICAL_FACTOR_VINTAGE'
                and row.get('reference_event_ms')==at-1 and row.get('reference_known_ms')==at,
                'F3_USER_NO_FUTURE_MEMBERS_OR_CORRIDOR_EXIT_FORCE_CLOSE')
    require(selected is None or sum(row['entry_eligible'] for row in rows)==selected,
        'F3_USER_NATIVE_INDEPENDENT_PERIOD_ORACLE_COUNT')
    for i,name in enumerate(held):
        matches=[row for row in rows if row['instrument']==name];proof=value.get('held_coverage',{}).get(name,{})
        require(len(matches)==1 and proof.get('status')=='QUALIFIED_NATIVE_REPLAY_INVENTORY_PREFLIGHT'
            and proof.get('start_ms')==at and proof.get('end_ms')==end
            and proof.get('source_days')==(end-1)//86400000-at//86400000+1
            and proof.get('payload_rehashed') is False
            and proof.get('quote_freshness_through_interval_proven') is False
            and proof.get('venue_sequence_continuity') is False
            and proof.get('integrity_and_freshness_checked_at_payload_read') is True
            and proof.get('bootstrap_preroll_days')==(1 if midnight else 0)
            and matches[0]['entry_eligible'] is (False if midnight else i==0),
            'F3_USER_REAL_HELD_INSIDE_OUTSIDE_AND_MIDNIGHT_PREROLL')
    return sha(json.dumps(value,sort_keys=True,separators=(',',':')).encode())


def cases(native):
    """Project tiny queries from the actual native result, NOT its host gate."""
    require(native.get('status')=='F3_REFERENCE_POLICY_HELD_REPLAY_CANDIDATE_NOT_EXECUTION_ATTESTATION'
        and native.get('reference_snapshot_sha256')==CORE and native.get('book_snapshot_sha256')==BOOK,
        'F3_USER_MATCHING_NATIVE_CASE_INPUT')
    reference=native['reference'];intervals=reference['intervals']
    require(reference['rows']==53282 and len(intervals)==2
        and len(native['held'])==30 and len(native['payload'])==3,'F3_USER_COMPLETE_NATIVE_CASE_INPUT')
    first=native['held'][0];day=native['period']['day_reports'][0]
    selected=[row['selected'] for row in day['reader_comparisons'] if row['as_of_ms']==first['start_ms']]
    require(len(selected)==1,'F3_USER_NATIVE_NOON_COUNT_WITNESS')
    noon={key:first[key] for key in ('start_ms','end_ms','instruments')};noon['selected']=selected[0]
    midnight={key:native['midnight_held'][key] for key in
        ('instrument','start_ms','end_ms','bootstrap_preroll_days')}
    return dict(reference_checks=[row for item in intervals for row in item['reader_checks']],
        negative_checks=[row['as_of_ms'] for row in reference['negative_coverage_probes']],
        noon=noon,midnight=midnight,replay={key:native['payload'][0][key]
            for key in ('instrument','start_ms','end_ms')})


def replay_pages(root,case,guard):
    from loaders.okx_replay import HistoricalOrderBook
    from loaders.okx_archive import OkxArchiveError
    request=dict(venue='OKX',instruments=[case['instrument']],start_date=stamp(case['start_ms']),
        end_date=stamp(case['end_ms']),end_exclusive=True,depth=100,check_val=True,
        target_bytes=65536,snapshot_id=BOOK)
    def page(after=None,maximum=1):
        guard()
        with HistoricalOrderBook(storage_root=root).open_replay(**request,after=after) as reader:
            iterator=reader.iter_batches(max_rows=maximum)
            try:
                batch=next(iterator,None)
                if batch is None:return [],None
                require(0<batch.num_rows<=maximum and batch.get_total_buffer_size()<=65536,
                    'F3_USER_BOUNDED_NATIVE_REPLAY_BUFFER')
                metadata=batch.schema.metadata or {}
                require(metadata.get(b'quantity_unit')==b'CONTRACTS' and metadata.get(b'price_ccy')==b'ETH'
                    and metadata.get(b'economic_conversion')==b'false'
                    and metadata.get(b'source_time_semantics')==b'ARCHIVE_PUSH_TIME','F3_USER_NATIVE_REPLAY_UNITS')
                rows=batch.to_pylist();cursor=reader.continuation
            finally:iterator.close()
        guard();return rows,cursor
    baseline,_=page(maximum=2);first,cursor=page()
    require(first and type(cursor) is str and 0<len(cursor)<=8192,'F3_USER_POSITIVE_REAL_CURSOR')
    resumed,_=page(after=cursor)
    require(first+resumed==baseline,'F3_USER_EXACT_CANCEL_RESUME_PREFIX')
    changed=dict(request,end_date=stamp(case['end_ms']+1));guard()
    try:
        with HistoricalOrderBook(storage_root=root).open_replay(**changed,after=cursor) as reader:
            next(reader.iter_batches(max_rows=1),None)
    except OkxArchiveError as exc:require('invalid derivative continuation' in str(exc),'F3_USER_CURSOR_WRONG_FAILURE')
    else:require(False,'F3_USER_CURSOR_QUERY_MISMATCH_ACCEPTED')
    for row in baseline:
        require(row['instrument']==case['instrument'] and case['start_ms']<=row['event_ts_ms']<case['end_ms']
            and len(row['bids'])<=100 and len(row['asks'])<=100,'F3_USER_EXACT_NATIVE_REPLAY_RANGE')
    return dict(rows=len(baseline),sha256=sha(json.dumps(baseline,sort_keys=True,separators=(',',':')).encode()),
        cursor_resumed=True,cursor_query_mismatch_rejected=True,whole_window_claimed=False)


def installed_reader(artifact,version):
    """Authenticate default site-packages code, NEVER prepend the new wheel.

    Caller already authenticated the public wheel/hash. This is also checked
    after queries, including every code member, not merely one import/version.
    """
    site=Path(sysconfig.get_path('purelib'))
    require(site.resolve()==site and Path(sys.prefix) in site.parents
        and importlib.metadata.version('primus-historical-market-data')==version,
        'F3_USER_ACTUAL_INSTALLED_VERSION_AND_OWN_SITE_PACKAGES')
    pins={}
    with zipfile.ZipFile(artifact) as archive:
        for item in archive.infolist():
            if not item.filename.endswith('.py'):continue
            relative=Path(item.filename)
            require(not relative.is_absolute() and '..' not in relative.parts
                and item.file_size<=2*MIB,'F3_USER_SAFE_WHEEL_CODE_MEMBER')
            expected=sha(archive.read(item));actual=sha(bounded(site/relative,2*MIB,allow_empty=True))
            require(actual==expected,'F3_USER_INSTALLED_CODE_DIFFERS_FROM_QUALIFIED_WHEEL')
            pins[item.filename]=expected
    require(len(pins)==25,'F3_USER_ALL_QUALIFIED_READER_CODE_MEMBERS')
    return site,pins


def run(params,*,installed=False,venv='.venv'):
    started=time.monotonic();cpu=time.process_time()
    def reads():return int(Path('/proc/self/io').read_text().split('rchar:')[1].split()[0])
    before=reads();artifact=config(params,now=time.time());user=params['username'];pool=Path('/home')/user/'pool_alpha'
    require(type(installed) is bool
        and venv in ({'.venv','.venv-hmd-reader'} if user=='bobby' else {'.venv'})
        and (installed or venv=='.venv') and (not installed or params['mode']=='post'),
        'F3_USER_ONLY_APPROVED_DEFAULT_IMPORT_ENVIRONMENTS_AFTER_PUBLICATION')
    require(os.getuid()==os.geteuid()==params['uid']==pwd.getpwnam(user).pw_uid
        and os.getgid()==params['gid'] and sorted({*os.getgroups(),os.getgid()})==params['groups']
        and Path.cwd()==pool and Path(sys.prefix)==pool/venv,'F3_USER_ACTUAL_OWN_USER_POOL_AND_VENV')
    security=kernel(params);versions={name:importlib.metadata.version(name) for name in CODECS}
    require(versions==CODECS,'F3_USER_UNCHANGED_EXISTING_NATIVE_DEPENDENCIES')
    def guard():
        require(time.time()<params['deadline_epoch']-60 and time.monotonic()-started<WALL_CAP-30
            and time.process_time()-cpu<CPU_CAP-30 and reads()-before+DECODE_RESERVE<READ_CAP,
            'F3_USER_FIXED_CPU_READ_DECODE_WALL_STOP')
    guard();require(sha(bounded(artifact,2*MIB))==params['artifact_reference']['sha256'],'F3_USER_NEW_WHEEL_HASH')
    canonical=STORAGE/'_primus_metadata/release_manifest.json'
    require(sha(bounded(canonical,4*MIB))==params['canonical_manifest_sha256'],'F3_USER_ACTUAL_CANONICAL_PREIMAGE')
    root=SHADOW if params['mode']=='shadow' else STORAGE
    require(sha(bounded(root/'_primus_metadata/release_manifest.json',4*MIB))==params['manifest_sha256'],
        'F3_USER_EXACT_PRIVATE_SHADOW_OR_PUBLISHED_MANIFEST')
    document=json.loads(bounded(root/'_primus_metadata/release_manifest.json',4*MIB))
    for name,snapshot in (('okx_core_history_v1',CORE),('okx_eth_coin_derivatives_v1',BOOK)):
        entry=next(v for v in document['datasets'] if v['dataset_id']==name)
        require(entry['release_index_reference']['sha256']==snapshot
            and entry['reader_artifact_reference']==params['artifact_reference'],'F3_USER_ORIGINAL_SNAPSHOTS_NEW_READER')
    for name in params['public_files']:
        guard();path=Path(name)
        require(path.resolve()==path and path.is_file(),'F3_USER_REAL_PUBLIC_INPUT')
        with path.open('rb') as stream:require(bool(stream.read(64)),'F3_USER_PUBLIC_INPUT_READABLE')
        if user=='thanhvuong':deny_write(path)
    if user=='thanhvuong':
        for path in (STORAGE,STORAGE/'_primus_metadata',STORAGE/PREFIX):
            require(path.is_dir() and not os.access(path,os.W_OK|os.X_OK),'F3_USER_READER_DIRECTORY_DENIAL')
        try:
            with PRIVATE.open('rb') as stream:stream.read(1)
        except OSError as exc:require(exc.errno in {errno.EACCES,errno.EPERM},'F3_USER_PRIVATE_DENIAL_NOT_MISSING')
        else:require(False,'F3_USER_PRIVATE_STATE_ACCESSIBLE')
    require(not any(n.split('.')[0] in {'data_loader','storage_manifest','loaders','primus'} for n in sys.modules),
        'F3_USER_FRESH_PROCESS_NO_PRELOADED_OLD_READER')
    installed_pins=None
    if installed:reader_root,installed_pins=installed_reader(artifact,params['artifact_reference']['version'])
    else:reader_root=artifact;sys.path.insert(0,str(artifact))
    import data_loader
    from loaders.okx_history import OkxMarketHistory,OkxHistoryUnavailable
    from loaders.okx_options import HistoricalOptionChain
    from primus.historical_market_data import HistoricalOptionChain as named
    require(data_loader.HistoricalOptionChain is HistoricalOptionChain is named,'F3_USER_STABLE_PUBLIC_IMPORTS')
    market=OkxMarketHistory(storage_root=root);chain=HistoricalOptionChain(storage_root=root);references=[]
    for row in params['reference_checks']:
        guard();value=market.index_asof(instrument='ETH-USD',as_of=stamp(row['as_of_ms']),snapshot_id=CORE)
        require(value.get('snapshot_id')==CORE and value.get('event_ms')==row['event_ms']
            and value.get('known_ms')==row['known_ms'] and value.get('bar_open_ms')==row['as_of_ms']-60000
            and value.get('availability')=='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION'
            and value.get('publication_lag_ms')==0 and Decimal(value['price'])==Decimal(row['price']),
            'F3_USER_REFERENCE_MATCHES_NATIVE_FULL_GRID_ORACLE');references.append(value)
    for at in params['negative_checks']:
        guard()
        try:market.index_asof(instrument='ETH-USD',as_of=stamp(at),snapshot_id=CORE)
        except OkxHistoryUnavailable as exc:require('OUTSIDE_ACCEPTED_CORE_HISTORY_COVERAGE' in str(exc),'F3_USER_COVERAGE_NOT_OTHER_ERROR')
        else:require(False,'F3_USER_SYNTHETIC_INDEX_BRIDGE_OR_FORWARD_FILL')
    hashes=[]
    for mode in ('noon','midnight'):
        case=params[mode];held=case['instruments'] if mode=='noon' else [case['instrument']]
        guard();value=chain.select_asof(venue='OKX',underlying='ETH',settlement_scope='coin',
            as_of=stamp(case['start_ms']),held_instruments=held,hold_end=stamp(case['end_ms']),
            reference_snapshot_id=CORE,book_snapshot_id=BOOK,check_val=True)
        hashes.append(selection(value,at=case['start_ms'],held=held,end=case['end_ms'],
            selected=case.get('selected'),midnight=mode=='midnight'))
    replay=replay_pages(root,params['replay'],guard)
    modules={name:getattr(value,'__file__',None) for name,value in sys.modules.items()
        if name in {'data_loader','storage_manifest'} or name.split('.')[0] in {'loaders','primus'}}
    require(modules and all(type(path) is str and path.startswith(str(reader_root)+'/') for path in modules.values()),
        'F3_USER_ALL_READERS_FROM_EXACT_QUALIFIED_WHEEL_OR_OWN_SITE_NOT_CHECKOUT')
    if installed:
        require(installed_reader(artifact,params['artifact_reference']['version'])==(reader_root,installed_pins),
            'F3_USER_INSTALLED_READER_CHANGED_DURING_REAL_QUERIES')
    guard();require(sha(bounded(canonical,4*MIB))==params['canonical_manifest_sha256'],'F3_USER_MANIFEST_UNCHANGED')
    return dict(status='ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL',username=user,mode=params['mode'],
        uid=os.getuid(),gid=os.getgid(),groups=sorted({*os.getgroups(),os.getgid()}),security=security,
        own_pool=str(pool),own_venv=sys.prefix,codec_versions=versions,reader_modules=modules,
        import_source='INSTALLED_SITE_PACKAGES' if installed else 'QUALIFIED_PUBLIC_WHEEL',
        installed_code_sha256=installed_pins,
        artifact_reference=params['artifact_reference'],references=references,selection_sha256=hashes,replay=replay,
        read_decode_charged_bytes=reads()-before+DECODE_RESERVE,decode_reserve_bytes=DECODE_RESERVE,
        cpu_seconds=time.process_time()-cpu,wall_seconds=time.monotonic()-started,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        environment_changed=False,manifest_changed=False,consumer_released=False,
        actual_native_acl_denials=user=='thanhvuong',network_requests=0,raw_deleted=0)


def native_argv(params,source,*,source_sha256,proposed_path,now,installed=False,venv='.venv'):
    config(params,now=now)
    require(type(source) is bytes and 0<len(source)<=65536 and sha(source)==pin(source_sha256),
        'F3_USER_FROZEN_SOURCE_REQUIRED')
    proposed=Path(proposed_path)
    physical=Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3Y-v1/certification-1/publication/proposed-manifest.json')
    require(proposed==physical,'F3_USER_ONLY_OWN_PREPARED_MANIFEST_BIND')
    argument=json.dumps(params,sort_keys=True,separators=(',',':'))
    require(len(argument.encode())<=16384,'F3_USER_BOUNDED_SOURCE_ARGUMENT')
    user=params['username'];pool='/home/'+user+'/pool_alpha';name=NAME+params['mode']+'-'+user
    require(type(installed) is bool and venv in ({'.venv','.venv-hmd-reader'} if user=='bobby' else {'.venv'})
        and (installed or venv=='.venv') and (not installed or params['mode']=='post'),
        'F3_USER_INSTALLED_ONLY_POST_RELEASE_OWN_APPROVED_VENV')
    entry="scope['installed_main']("+repr(venv)+")" if installed else "scope['main']()"
    code="scope={'__name__':'_frozen_f3_user_probe'};exec(compile("+repr(source.decode())+",'<frozen-F3-user>','exec'),scope);"+entry
    command=['sudo','-n','systemd-run','--unit='+name,'--wait','--pipe','--collect',
        '--uid='+str(params['uid']),'--gid='+str(params['gid']),'--working-directory='+pool,
        '--property=Slice='+SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec='+str(WALL_CAP),
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=AmbientCapabilities=','--property=ProtectSystem=strict','--property=ReadOnlyPaths='+pool,
        '--property=ReadWritePaths='+str(STORAGE),'--property=SupplementaryGroups='+' '.join(map(str,params['groups'])),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1']
    if params['mode']=='shadow':
        command+=['--property=BindReadOnlyPaths='+str(STORAGE)+':'+str(SHADOW)+' '+str(proposed)+':'+str(SHADOW/'_primus_metadata/release_manifest.json')]
    return command+[pool+'/'+venv+'/bin/python','-I','-B','-c',code,argument]


def main(*,installed=False,venv='.venv'):
    require(len(sys.argv)==2 and len(sys.argv[1].encode())<=16384,'F3_USER_ONE_FINITE_JSON_ARGUMENT')
    def stop(*_):raise TimeoutError('F3_USER_FINITE_WALL_STOP')
    signal.signal(signal.SIGALRM,stop);signal.alarm(WALL_CAP)
    resource.setrlimit(resource.RLIMIT_CPU,(CPU_CAP,CPU_CAP+5))
    try:print(json.dumps(run(json.loads(sys.argv[1]),installed=installed,venv=venv),sort_keys=True))
    finally:signal.alarm(0)


def installed_main(venv):return main(installed=True,venv=venv)


if __name__=='__main__':main()
