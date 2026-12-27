"""F3 code-only reader artifact; no runtime, user install or publication grant.

Reuse the pinned offline backend and wheel auditor. The original committed
project remains unchanged (including frozen A1/F2 inputs); ONLY a new private
build copy receives a new version. Source/provenance/actual execution gates
are the finite controller's responsibilities, not inferred from a ZIP.
"""
import copy
import hashlib
from pathlib import Path
import re
import sys
import tomllib

from collectors.okx.venue_bars import require
from tools.okx_overnight import n03_artifact as artifact,n03_bundle as bundle
from tools.okx_overnight import n03_package as package
from tools.okx_overnight import f_finish_owned_child_v2 as owned

MIB=1024**2


def inputs(files,*,previous,version):
    """Pure deterministic transformation of already frozen code/assets.

    Caller supplies committed asset bytes, NOT an unrelated dirty README or
    mutable checkout glob. Generated fixtures do not attest that prerequisite.
    The returned input hashes intentionally distinguish the original project
    blob from its explicitly version-only transformed private copy.
    """
    require(type(files) is dict and set(bundle.ASSETS)<=files.keys()
        and 0<len(files)<=1024 and all(type(raw) is bytes for raw in files.values())
        and sum(map(len,files.values()))<=4*MIB,'F3_ARTIFACT_BOUNDED_FROZEN_INPUTS')
    package.new_reader_version(previous,version)
    original=files['pyproject.toml']
    require(0<len(original)<=65536,'F3_ARTIFACT_BOUNDED_ORIGINAL_PROJECT')
    parsed=tomllib.loads(original.decode('utf-8'))
    old=parsed.get('project',{}).get('version')
    bundle.validate_project(original,version=old)
    # Validate every source path/asset BEFORE transforming or building anything.
    _,old_pins=bundle.pack(files,version=old)
    rewritten,count=re.subn(rb'(?m)^version = "0\.1\.0rc[0-9]+"$',
        b'version = "'+version.encode('ascii')+b'"',original)
    require(count==1,'F3_ARTIFACT_ONE_EXPLICIT_PROJECT_VERSION_LINE')
    expected=copy.deepcopy(parsed);expected['project']['version']=version
    require(bundle.validate_project(rewritten,version=version)==expected,
        'F3_ARTIFACT_VERSION_ONLY_NO_DEPENDENCY_OR_PACKAGE_CHANGE')
    prepared=dict(files,**{'pyproject.toml':rewritten})
    raw,pins=bundle.pack(prepared,version=version)
    require(pins['reader_sha256']==old_pins['reader_sha256']
        and all(prepared[name]==body for name,body in files.items() if name!='pyproject.toml'),
        'F3_ARTIFACT_READER_AND_OTHER_ASSET_BYTES_UNCHANGED')
    provenance=dict(status='F3_REVIEWED_INPUTS_NOT_WHEEL_QUALIFICATION',
        original_source_sha256=old_pins['source_sha256'],source_sha256=pins['source_sha256'],
        reader_sha256=pins['reader_sha256'],version=version,original_version=old,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),
        transformed_paths=['pyproject.toml'],transformation='PRIVATE_PROJECT_VERSION_ONLY',
        checkout_changed=False,user_environment_changed=False,consumer_released=False)
    return prepared,raw,provenance


def build(files,*,previous,version,expected_input_sha256,wheelhouse,work,guard,charge):
    """Build/audit ONE private wheel inside an independently admitted worker.

    No launch, network, install, existing runtime reuse or manifest write.
    Native/pinned-wheel/real-user tests and fresh CAS remain separate gates.
    """
    guard()
    prepared,raw,proof=inputs(files,previous=previous,version=version)
    require(proof['source_zip_sha256']==expected_input_sha256,
        'F3_ARTIFACT_EXACT_FROZEN_BUILD_INPUTS')
    target=Path(work);house=Path(wheelhouse)
    require(target.is_absolute() and target.resolve()==target and not target.exists()
        and target.parent.is_dir() and house.is_absolute() and house.resolve()==house
        and house.is_dir(),'F3_ARTIFACT_NEW_PHYSICAL_PRIVATE_WORK')
    # A finite controller owns the approved output device and enclosing lease.
    target.mkdir(mode=0o750);temporary=target/'_tmp';temporary.mkdir(mode=0o750)
    source=target/'build-source';source.mkdir(mode=0o750)
    for name in (*bundle.ASSETS,*sorted(proof['reader_sha256'])):
        guard();charge(len(prepared[name]));package.write_new(source/name,prepared[name])
    backend=artifact.extract_backend(house,prepared['requirements-build.lock'],target/'backend',
        guard=guard,charge=charge)
    wheels=target/'wheel';wheels.mkdir(mode=0o750)
    code=('import sys;sys.path.insert(0,'+repr(str(target/'backend'))+
        ');import setuptools.build_meta as b;print(b.build_wheel('+repr(str(wheels))+'))')
    cost=owned.child([sys.executable,'-I','-S','-B','-c',code],target/'build.log',
        cwd=source,tmp=temporary,guard=guard,charge=charge,timeout=120,read_reserve=512*MIB)
    wheel=wheels/f'primus_historical_market_data-{version}-py3-none-any.whl'
    audit=artifact.audit_wheel(wheel,reader_pins=proof['reader_sha256'],version=version,
        guard=guard,charge=charge)
    guard()
    return dict(status='F3_PRIVATE_CODE_ONLY_WHEEL_BUILT_NOT_NATIVE_QUALIFIED_OR_RELEASED',
        wheel=str(wheel),audit=audit,backend=backend,build_cost=cost,provenance=proof,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),
        consumer_released=False,user_environment_changed=False,network_requests=0,
        actual_kernel_attested=False,native_policy_passed=False,raw_deleted=0)
