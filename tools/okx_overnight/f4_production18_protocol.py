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
    require(type(body) is dict and set(body)==keys and body['schema']==CONFIG_SCHEMA,
        'F4_ONGOING_COORDINATOR_EXACT_PROTECTED_RUNTIME_CONFIG')
    for key in keys-{'schema','work_limits'}:daily.identifier(body[key])
    require(type(body['work_limits']) is dict and set(body['work_limits'])==set(n2_services.MODES),
        'F4_ONGOING_COORDINATOR_THREE_EXACT_PROFILE_RESERVATIONS')
    for mode,limits in body['work_limits'].items():
        require(type(limits) is dict and daily.costs(**limits)==limits
            and all(limits[k]<=daily.CAPS[k] for k in daily.CAPS)
            and limits['requests']==limits['response_bytes']==0
            and limits['cpu_millis']>60000 and limits['read_bytes']>512*MIB
            and limits['output_bytes']>MIB
            and 120000<limits['wall_millis']<=n2_services.worker_profile(mode)['wall_seconds']*1000,
            'F4_ONGOING_COORDINATOR_CAP_BACKED_INCLUSIVE_WORK_LIMITS')
    return body


def checked_frontier(body,config):
    keys={'schema','initial_manifest_sha256','current_manifest_sha256','previous_cycle',
        'publication_sha256','settlement_sha256','certificate_sha256'}
    require(type(body) is dict and set(body)==keys and body['schema']==FRONTIER_SCHEMA
        and body['initial_manifest_sha256']==config['manifest_sha256']
        and body['certificate_sha256']==config['commissioning_certificate_sha256'],
        'F4_ONGOING_COORDINATOR_ROOT_ACCEPTED_FRONTIER_NOT_PRIVATE_LATEST')
    for key in ('initial_manifest_sha256','current_manifest_sha256','certificate_sha256'):
        daily.identifier(body[key])
    if body['previous_cycle'] is None:
        require(body['publication_sha256'] is body['settlement_sha256'] is None
            and body['current_manifest_sha256']==body['initial_manifest_sha256'],
            'F4_ONGOING_COORDINATOR_FIRST_ROOT_FRONTIER_EXACT_SEED')
    else:
        for key in ('previous_cycle','publication_sha256','settlement_sha256'):daily.identifier(body[key])
    return body


def native_profile_paths(packet_root,*,finite_name='native-3-2g',ongoing_name='native-4-1g'):
    require(all(type(name) is str and Path(name).name==name and name not in {'.','..'}
        for name in (finite_name,ongoing_name)),'F4_PROTOCOL_EXPLICIT_PROFILE_BASENAMES')
    return dict(finite=str(Path(packet_root)/finite_name),ongoing=str(Path(packet_root)/ongoing_name))


def native_bootstrap(pin,params):
    return ('import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        'raw=Path("/source.zip").read_bytes();'
        f'assert hashlib.sha256(raw).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(io.BytesIO(raw));names=z.namelist();'
        'assert len(names)==len(set(names)) and sum(i.file_size for i in z.infolist())<=4194304;'
        'assert all(not Path(n).is_absolute() and ".." not in Path(n).parts and "\\\\" not in n for n in names);'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f4_production18_native import inside;'
        f'sys.exit(inside({pin!r},{params!r}))')


def frozen_bootstrap(pin,relative,registration_pin):
    return ['-I','-B','-c',
        'import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        'raw=Path("/source.zip").read_bytes();'
        f'assert hashlib.sha256(raw).hexdigest()=={pin!r};'
        'z=zipfile.ZipFile(io.BytesIO(raw));n=z.namelist();'
        'assert len(n)==len(set(n)) and sum(i.file_size for i in z.infolist())<=4194304;'
        'assert all(not Path(v).is_absolute() and ".." not in Path(v).parts and "\\\\" not in v for v in n);'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f_finish_f4_cycle import execute;'
        f'execute({relative!r},{registration_pin!r})']
