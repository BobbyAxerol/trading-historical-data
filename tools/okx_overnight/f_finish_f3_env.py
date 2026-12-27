"""Pure HMD-only uv plans, not installation or publication authority.

Use only after native/user qualification, within the original pending F3
lease/deadline/finalization caps and ordinary build slot. Apply the returned
changes with apply_patch. No arbitrary TOML writer or dependency sync.
"""
from copy import deepcopy
import csv
import hashlib
import io
from pathlib import Path
import posixpath
import re
import tomllib
import zipfile

NAME='primus-historical-market-data'
VERSION='0.1.0rc13'
FILENAME='primus_historical_market_data-'+VERSION+'-py3-none-any.whl'
PUBLIC=Path('/srv/primus/historical-market-data/storage/crypto/okx/reader_qualification/version=v1/snapshot=20261115F3v1')
MIB=1024**2
NATIVE={'duckdb':'==1.5.5','pandas':'==2.3.3','pyarrow':'==24.0.0'}
FINALIZATION=dict(cpu_seconds=4000,read_bytes=56*1024**3,output_bytes=16*MIB,wall_seconds=6300)


def require(ok,reason):
    if not ok:raise ValueError(reason)


def sha(raw):return hashlib.sha256(raw).hexdigest()


def pool(user):
    require(user in {'bobby','thanhvuong'},'F3_ENV_ONLY_TWO_APPROVED_USERS')
    return Path('/home')/user/'pool_alpha'


def wheel_reference(ref):
    require(type(ref) is dict and set(ref)=={'path','sha256','version'}
        and ref['version']==VERSION and ref['path']==str(PUBLIC/FILENAME)
        and type(ref['sha256']) is str and re.fullmatch('[0-9a-f]{64}',ref['sha256']),
        'F3_ENV_EXACT_QUALIFIED_PUBLIC_CODE_WHEEL')
    return ref


def replace_one(raw,old,new):
    require(raw.count(old)==1,'F3_ENV_AMBIGUOUS_OR_MISSING_EXACT_REPLACEMENT')
    return raw.replace(old,new,1)


def plan(project_raw,lock_raw,*,user,wheel):
    """Preserve text formatting and ALL non-HMD parsed fields/dependencies."""
    root=pool(user);wheel_reference(wheel)
    require(type(project_raw) is type(lock_raw) is bytes and 0<len(project_raw)<=64*1024
        and 0<len(lock_raw)<=2*MIB,'F3_ENV_BOUNDED_ORIGINAL_PROJECT_LOCK')
    project=tomllib.loads(project_raw.decode());lock=tomllib.loads(lock_raw.decode())
    require(type(lock.get('package')) is list,'F3_ENV_ORIGINAL_UV_LOCK_PACKAGES')
    targets=[v for v in lock['package'] if v.get('name')==NAME]
    require(len(targets)==1,'F3_ENV_ONE_EXISTING_HMD_LOCK_PACKAGE')
    old=targets[0];version=old.get('version','')
    require(re.fullmatch(r'0\.1\.0rc[0-9]+',version) and version!=VERSION,
        'F3_ENV_EXPECTED_OLD_READER_NOT_ALREADY_UPDATED_OR_OTHER_LINE')
    old_name='primus_historical_market_data-'+version+'-py3-none-any.whl'
    old_path=str(root/'wheels'/old_name);new_path=wheel['path']
    require(old.get('source')=={'path':old_path}
        and old.get('dependencies')==[{'name':n} for n in NATIVE]
        and old.get('metadata')=={'requires-dist':[{'name':n,'specifier':v} for n,v in NATIVE.items()]}
        and len(old.get('wheels',[]))==1 and old['wheels'][0].get('filename')==old_name,
        'F3_ENV_ONLY_OLD_OWN_READER_WITH_SAME_NATIVE_REQUIREMENTS')
    old_wheel=old['wheels'][0]
    require(set(old_wheel)=={'filename','hash'} and re.fullmatch('sha256:[0-9a-f]{64}',old_wheel['hash']),
        'F3_ENV_EXACT_ORIGINAL_WHEEL_LOCK_HASH')
    dependencies=project['project']['dependencies'];old_dep=NAME+' @ file://'+old_path
    require(dependencies.count(old_dep)==1
        and sum(str(v).startswith(NAME) for v in dependencies)==1,'F3_ENV_ONE_DIRECT_HMD_REQUIREMENT')
    new_dep=NAME+' @ file://'+new_path
    wanted_project=deepcopy(project)
    wanted_project['project']['dependencies'][dependencies.index(old_dep)]=new_dep
    proposed_project=replace_one(project_raw,old_dep.encode(),new_dep.encode())
    wanted_lock=deepcopy(lock);new=next(v for v in wanted_lock['package'] if v.get('name')==NAME)
    new.update(version=VERSION,source={'path':new_path},wheels=[{'filename':FILENAME,'hash':'sha256:'+wheel['sha256']}])
    references=0
    for package in wanted_lock['package']:
        for entry in package.get('metadata',{}).get('requires-dist',[]):
            if entry.get('name')==NAME:
                require(entry=={'name':NAME,'path':old_path},'F3_ENV_NO_ALTERNATE_HMD_SOURCE_OR_CONSTRAINT')
                entry['path']=new_path;references+=1
    require(references>=1 and lock_raw.count(old_path.encode())==references+1,
        'F3_ENV_ALL_AND_ONLY_DECLARED_HMD_PATH_REFERENCES')
    proposed_lock=lock_raw.replace(old_path.encode(),new_path.encode())
    marker=('[[package]]\nname = "'+NAME+'"\n').encode()
    require(proposed_lock.count(marker)==1,'F3_ENV_EXACT_ONE_HMD_PACKAGE_TEXT_BLOCK')
    begin=proposed_lock.index(marker);end=proposed_lock.find(b'\n[[package]]',begin+len(marker))
    if end<0:end=len(proposed_lock)
    block=proposed_lock[begin:end]
    block=replace_one(block,('version = "'+version+'"').encode(),('version = "'+VERSION+'"').encode())
    block=replace_one(block,('filename = "'+old_name+'"').encode(),('filename = "'+FILENAME+'"').encode())
    block=replace_one(block,('hash = "'+old_wheel['hash']+'"').encode(),('hash = "sha256:'+wheel['sha256']+'"').encode())
    proposed_lock=proposed_lock[:begin]+block+proposed_lock[end:]
    require(tomllib.loads(proposed_project.decode())==wanted_project
        and tomllib.loads(proposed_lock.decode())==wanted_lock,'F3_ENV_NON_HMD_GRAPH_OR_PROJECT_DRIFT')
    changes=[]
    for name,before,after in (('pyproject.toml',project_raw,proposed_project),('uv.lock',lock_raw,proposed_lock)):
        changes.append(dict(path=str(root/name),before_sha256=sha(before),after_sha256=sha(after),
            before_bytes=before,after_bytes=after))
    return dict(status='F3_HMD_ONLY_TOML_PLAN_NOT_APPLIED_OR_INSTALL_AUTHORITY',user=user,
        old_version=version,new_version=VERSION,artifact_reference=wheel,changes=changes,
        other_packages=len(lock['package'])-1,non_hmd_graph_unchanged=True,environment_changed=False)


def install_argv(*,user,venv,wheel):
    root=pool(user);wheel_reference(wheel)
    require(venv in ({'.venv','.venv-hmd-reader'} if user=='bobby' else {'.venv'}),
        'F3_ENV_ONLY_EXISTING_APPROVED_CONSUMER_VENVS')
    return [str(root/'.tools/uv-0.12.0/uv'),'pip','install','--no-deps','--offline',
        '--no-index','--no-build','--no-cache','--no-python-downloads',
        '--python',str(root/venv/'bin/python'),wheel['path']]


def lock_check_argv(user):
    root=pool(user)
    return [str(root/'.tools/uv-0.12.0/uv'),'lock','--check','--offline','--no-index',
        '--no-python-downloads','--directory',str(root)]


def record_names(raw):
    require(type(raw) is bytes and len(raw)<=4*MIB,'F3_ENV_BOUNDED_DISTRIBUTION_RECORD')
    names=[]
    for row in csv.reader(io.StringIO(raw.decode())):
        require(len(row)==3 and row[0] and '\\' not in row[0] and not row[0].startswith('/'),
            'F3_ENV_VALID_RELATIVE_INSTALLED_RECORD')
        # Resolve aliases too: ./data_loader.py or x/../data_loader.py must
        # not evade an ownership collision. Keep legitimate bin entrypoints.
        names.append(posixpath.normpath(row[0]))
    require(len(names)==len(set(names)),'F3_ENV_DUPLICATE_DISTRIBUTION_RECORD_PATH')
    return names


def collision_check(wheel_raw,*,other_records,existing_files,old_reader_files):
    """Check supplied real-site inventories before --no-deps; no install IO."""
    require(type(wheel_raw) is bytes and 0<len(wheel_raw)<=2*MIB,'F3_ENV_BOUNDED_CODE_ONLY_WHEEL')
    with zipfile.ZipFile(io.BytesIO(wheel_raw)) as archive:
        members=archive.infolist();incoming={m.filename for m in members if not m.is_dir()}
        require(len(members)<=128 and sum(m.file_size for m in members)<=8*MIB
            and all(not n.startswith('/') and '..' not in Path(n).parts and '\\' not in n
                and posixpath.normpath(n)==n
                and not any(part.endswith('.data') for part in n.split('/')) for n in incoming),
            'F3_ENV_SAFE_CODE_ONLY_WHEEL_PATHS')
        require(len(incoming)==sum(not m.is_dir() for m in members),'F3_ENV_DUPLICATE_WHEEL_MEMBER')
    others={name for raw in other_records for name in record_names(raw)}
    require(not (incoming|set(old_reader_files))&others,'F3_ENV_READER_COLLIDES_WITH_ANOTHER_DISTRIBUTION')
    require(not (incoming&set(existing_files))-set(old_reader_files),'F3_ENV_UNOWNED_EXISTING_PATH_COLLISION')
    return dict(status='F3_NO_SUPPLIED_DISTRIBUTION_COLLISION_NOT_INSTALLATION_PROOF',members=len(incoming))


def compare_dependencies(before,after):
    """Metadata/RECORD snapshot equality, NOT a full dependency payload hash."""
    require(type(before) is type(after) is dict and NAME in before and NAME in after,
        'F3_ENV_ACTUAL_BEFORE_AFTER_DISTRIBUTION_INVENTORIES')
    require({k:v for k,v in before.items() if k!=NAME}=={k:v for k,v in after.items() if k!=NAME},
        'F3_ENV_UNRELATED_DISTRIBUTION_CHANGED')
    require(after[NAME].get('version')==VERSION,'F3_ENV_ACTUAL_INSTALLED_READER_VERSION')
    return dict(non_hmd_metadata_records_unchanged=True,other_distributions=len(before)-1,
        installed_reader_version=VERSION,whole_dependency_payloads_hashed=False)


def finalization_fit(reg,completion,*,now):
    """No new lease/clock: reserve room inside SAME finalization allowance.

    Supplied receipts must be authenticated by the host before this pure
    arithmetic gate. Three default-import probes have 1000CPU/16GiB/1800s
    each; installation, metadata, uv checks and retained errors fit the rest.
    """
    import math
    require(type(now) in (int,float) and math.isfinite(now)
        and completion.get('status')=='F3_PENDING_QUALIFIED_CODE_ONLY_ENV_FINALIZATION'
        and completion.get('failure') is None
        and completion.get('published_manifest') is completion.get('actual_terminal_known') is True
        and completion.get('original_reservation_pending') is True
        and completion.get('reservation_settled') is completion.get('existing_environments_upgraded') is False
        and completion.get('phase_deadline_epoch')==reg['deadline_epoch']
        and reg['phase_started_epoch']<=completion['finished_epoch']<=now,
        'F3_ENV_ONLY_ORIGINAL_PENDING_CLEAN_QUALIFIED_PHASE')
    caps=reg['caps'];cpu=completion.get('publication_cpu_seconds')
    reads=completion.get('publication_read_reserved_bytes')
    require(type(cpu) in (int,float) and math.isfinite(cpu) and cpu>=0
        and type(reads) is int and reads==64*1024**3,
        'F3_ENV_RETAIN_ALL_ORIGINAL_PUBLICATION_CHARGES')
    require(cpu+FINALIZATION['cpu_seconds']<=caps['finalization_cpu_seconds']
        and reads+FINALIZATION['read_bytes']<=caps['finalization_read_bytes']
        and now+FINALIZATION['wall_seconds']+60<reg['deadline_epoch'],
        'F3_ENV_WHOLE_REMAINING_FINALIZATION_DOES_NOT_FIT_NO_CLOCK_OR_QUOTA_RESET')
    return dict(status='F3_ENV_REMAINING_ORIGINAL_FINALIZATION_FIT_NOT_START_AUTHORITY',
        remaining_reserve=FINALIZATION,original_deadline_epoch=reg['deadline_epoch'],
        old_publication_cpu_seconds=cpu,old_publication_read_reserved_bytes=reads,
        original_reservation_pending=True,new_reservation=False)
