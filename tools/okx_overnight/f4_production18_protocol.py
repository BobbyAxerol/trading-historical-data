"""Python3.10-safe root metadata protocol; no producer/activation imports.

Pure renderers/validators only. Importing these never opens a ledger, starts
a process, qualifies a profile or permits installation/publication.
"""
from pathlib import Path
from collectors.okx.venue_bars import require
from tools.okx_overnight import n04_budget as daily,n2_services

MIB=1024**2
CONFIG_SCHEMA='HMD_F4_ONGOING_RUNTIME_CONFIG_V1'
FRONTIER_SCHEMA='HMD_F4_ONGOING_FRONTIER_V1'
COMPLETION_RESERVE=daily.costs(cpu_millis=1000,read_bytes=4*MIB,output_bytes=65536)
ROOT_FINALIZATION_RESERVE=daily.costs(cpu_millis=10000,read_bytes=64*MIB,output_bytes=MIB)
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'


def checked_config(body):
    keys={'schema','source_zip_sha256','accepted_control_sha256',
        'commissioning_certificate_sha256','activation_binding','scope_sha256',
        'growth_baseline_sha256','manifest_sha256','work_limits'}
    from tools.okx_overnight import f4r_context
    extra={'finish_now_mode_prices'} if __import__('os').environ.get(f4r_context.KEY) in f4r_context.NOW_CONTEXTS else set()
    require(type(body) is dict and keys<=set(body)<=keys|extra and body['schema']==CONFIG_SCHEMA,
        'F4_ONGOING_COORDINATOR_EXACT_PROTECTED_RUNTIME_CONFIG')
    for key in keys-{'schema','work_limits'}:daily.identifier(body[key])
    if 'finish_now_mode_prices' in body:
        from tools.okx_overnight import f4now_day
        f4now_day.checked_prices(body['finish_now_mode_prices'],body['work_limits'])
    require(type(body['work_limits']) is dict and set(body['work_limits'])==set(n2_services.MODES),
        'F4_ONGOING_COORDINATOR_THREE_EXACT_PROFILE_RESERVATIONS')
    for mode,limits in body['work_limits'].items():
        require(type(limits) is dict and daily.costs(**limits)==limits
            and all(limits[k]<=daily.CAPS[k] for k in daily.CAPS)
            and limits['requests']==limits['response_bytes']==0
            and limits['cpu_millis']>60000 and limits['read_bytes']>512*MIB
            and limits['output_bytes']>MIB
            and 120000<limits['wall_millis']<=n2_services.transaction_wall_seconds(mode)*1000,
            'F4_ONGOING_COORDINATOR_CAP_BACKED_INCLUSIVE_WORK_LIMITS')
    return body


def checked_frontier(body,config):
    keys={'schema','initial_manifest_sha256','current_manifest_sha256','previous_cycle',
        'publication_sha256','settlement_sha256','certificate_sha256'}
    from tools.okx_overnight.f4full_anchor import enabled
    extra={'metadata_anchor_sha256'} if enabled() else set()
    require(type(body) is dict and keys<=set(body)<=keys|{'mode_rotation'}|extra and body['schema']==FRONTIER_SCHEMA
        and body['initial_manifest_sha256']==config['manifest_sha256']
        and body['certificate_sha256']==config['commissioning_certificate_sha256'],
        'F4_ONGOING_COORDINATOR_ROOT_ACCEPTED_FRONTIER_NOT_PRIVATE_LATEST')
    for key in ('initial_manifest_sha256','current_manifest_sha256','certificate_sha256'):
        daily.identifier(body[key])
    if 'metadata_anchor_sha256' in body:daily.identifier(body['metadata_anchor_sha256'])
    if body['previous_cycle'] is None:
        require(body['publication_sha256'] is body['settlement_sha256'] is None
            and (body['current_manifest_sha256']==body['initial_manifest_sha256']
                or 'metadata_anchor_sha256' in body),
            'F4_ONGOING_COORDINATOR_FIRST_ROOT_FRONTIER_EXACT_SEED')
    else:
        for key in ('previous_cycle','publication_sha256','settlement_sha256'):daily.identifier(body[key])
    if 'mode_rotation' in body:
        from tools.okx_overnight import f4rm_rotation as rotation
        rotation.state(body['mode_rotation'])
        if body['previous_cycle'] is None:
            require(body['mode_rotation']==rotation.empty(),'F4RM_INITIAL_FRONTIER_CANNOT_SKIP_TASKS')
    return body


def native_profile_paths(packet_root,*,finite_name='native-6-2g',ongoing_name='native-7-1g'):
    require(all(type(name) is str and Path(name).name==name and name not in {'.','..'}
        for name in (finite_name,ongoing_name)),'F4_PROTOCOL_EXPLICIT_PROFILE_BASENAMES')
    return dict(finite=str(Path(packet_root)/finite_name),ongoing=str(Path(packet_root)/ongoing_name))


def native_bootstrap(pin,params):
    from tools.okx_overnight.f4r_context import expanded_cap
    # Preserve every execution ID without crossing Linux MAX_ARG_STRLEN.
    # Compression changes transport only, never the suite or its exact hash.
    import base64,hashlib,json,zlib
    payload=json.dumps(params,sort_keys=True,separators=(',',':')).encode()
    assert len(payload)<=1024**2,'F4_NATIVE_PARAMETER_DOCUMENT_CAP'
    packed=base64.b85encode(zlib.compress(payload,9)).decode()
    digest=hashlib.sha256(payload).hexdigest()
    return ('import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        'raw=Path("/source.zip").read_bytes();'
        f'assert hashlib.sha256(raw).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();'
        f'assert len(names)==len(set(names)) and sum(i.file_size for i in z.infolist())<={expanded_cap(params.get("execution_context",""))};'
        'assert all(not Path(n).is_absolute() and ".." not in Path(n).parts and "\\\\" not in n for n in names);'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f4_production18_native import inside;'
        'import base64,json,zlib;d=zlib.decompressobj();'
        f'params_raw=d.decompress(base64.b85decode({packed!r}),1048577);'
        'assert len(params_raw)<=1048576 and d.eof and not d.unconsumed_tail and not d.unused_data;'
        f'assert hashlib.sha256(params_raw).hexdigest()=={digest!r};'
        f'sys.exit(inside({pin!r},json.loads(params_raw)))')


def frozen_bootstrap(pin,relative,registration_pin):
    from tools.okx_overnight import f4r_context
    return ['-I','-B','-c',
        f4r_context.prefix()+'import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        'raw=Path("/source.zip").read_bytes();'
        f'assert hashlib.sha256(raw).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(io.BytesIO(raw));n=z.namelist();'
        f'assert len(n)==len(set(n)) and sum(i.file_size for i in z.infolist())<={f4r_context.expanded_cap()};'
        'assert all(not Path(v).is_absolute() and ".." not in Path(v).parts and "\\\\" not in v for v in n);'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f_finish_f4_cycle import execute;'
        f'execute({relative!r},{registration_pin!r})']


def ongoing_bootstrap(relative,registration_pin):
    """Identical host launch/root audit command, preserving explicit context."""
    from tools.okx_overnight import f4r_context
    return ['-I','-B','-c',f4r_context.prefix()+
        "import sys;sys.path.insert(0,'/source.zip');from tools.okx_overnight."
        "f_finish_f4_cycle import execute_ongoing;execute_ongoing("+repr(relative)+','+repr(registration_pin)+')']


def system_metadata_bootstrap(source,pin,*,context_name=None):
    """Actual system interpreter imports only the exact authenticated ZIP."""
    from tools.okx_overnight import f4r_context
    require(context_name in (None,f4r_context.NAME,f4r_context.RM_NAME,*f4r_context.FULL_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS),
        'F4_PROTOCOL_EXACT_METADATA_CONTEXT')
    selected=('os.environ["PRIMUS_HMD_F4_CONTEXT"]='+repr(context_name)
        if context_name else 'os.environ.pop("PRIMUS_HMD_F4_CONTEXT",None)')
    return '\n'.join((
        'import hashlib,importlib,io,json,os,resource,sys,zipfile;from pathlib import Path',
        selected,
        'resource.setrlimit(resource.RLIMIT_CPU,(5,6))',
        'resource.setrlimit(resource.RLIMIT_AS,(268435456,268435456))',
        f'p=Path({str(source)!r});assert p.is_file() and 0<p.stat().st_size<=4194304',
        f'raw=p.read_bytes();assert hashlib.sha256(raw).hexdigest()=={pin!r}',
        'z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist()',
        'assert len(names)==len(set(names)) and sum(n.file_size for n in z.infolist())<='+str(
            __import__('tools.okx_overnight.f4r_context',fromlist=['expanded_cap']).expanded_cap(context_name or '')),
        'assert all(not Path(n).is_absolute() and ".." not in Path(n).parts for n in names)',
        'sys.path.insert(0,str(p))',
        'names=("f4_production18_protocol","f4_production18_install",'
        '"f_finish_f4_user_host","f_finish_f4_publish","f_finish_f4_schedule",'
        '"f_finish_f4_worker","f_finish_f4_host_cycle","f_finish_f4_ongoing_worker",'
        '"f4_production18_bounds")',
        '[importlib.import_module("tools.okx_overnight."+n) for n in names]',
        'forbidden=("pandas","pyarrow","duckdb","tomllib",'
        '"tools.okx_overnight.f_finish_f2_control",'
        '"tools.okx_overnight.f4_production18_native",'
        '"tools.okx_overnight.f4_production18_control",'
        '"tools.okx_overnight.f4_production18_runtime",'
        '"tools.okx_overnight.f4_production18_ongoing")',
        'assert not any(n in sys.modules for n in forbidden)',
        'from tools.okx_overnight import f4_production18_protocol as p',
        'assert p.__file__.startswith(str(sys.path[0])+"/")',
        'limits=p.daily.costs(cpu_millis=100000,read_bytes=1073741824,output_bytes=4194304,wall_millis=240000)',
        'cfg={k:"a"*64 for k in ("source_zip_sha256","accepted_control_sha256",'
        '"commissioning_certificate_sha256","activation_binding","scope_sha256",'
        '"growth_baseline_sha256","manifest_sha256")}',
        'cfg.update(schema=p.CONFIG_SCHEMA,work_limits={m:dict(limits) for m in p.n2_services.MODES})',
        'assert p.checked_config(cfg) is cfg',
        'print(json.dumps(dict(status="FROZEN_SYSTEM_METADATA_PASS_NOT_COMMISSIONING",'
        f'source_zip_sha256={pin!r},version=list(sys.version_info[:2]),imports=len(names))))',
    ))
