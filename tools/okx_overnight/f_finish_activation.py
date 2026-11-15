"""One F metadata activation and read-only status, never a worker launcher.

Freeze source/config in separate commits first. A1 is inspected, not adopted,
signalled or restarted. Runtime writes are only new private F control records.
"""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

REPO = Path('/srv/primus/src/historical-market-data')
PHYSICAL = Path('/mnt/primus_market_data_01/primus/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
RUN = PHYSICAL/'state/okx_historical/phase_f_finish/20261115-F-v1'
A1 = PHYSICAL/'state/okx_historical/phase_h06_acceptance/20261115-A1-COMPLETE-v1'
A1_CID = '60fff3e7adf735e67d780497908a5a34140a89f86ab8d727abdd0d1ea21a6c7d'
A1_UNIT = 'primus-hmd-okx-a1-complete-20261115.service'
CONFIG = REPO/'configs/okx_finish_f_20261115.json'
PACKET = REPO/'OKX_FINISH_F_APPROVED_PACKET_20261115.md'
ROOTS = ['tools/okx_overnight/f_finish_activation.py',
         'tools/okx_overnight/f_finish_budget.py',
         'tests/test_okx_finish_f_activation.py', 'tests/test_okx_finish_f_budget.py']


def read(path, maximum=4*1024**2):
    path = Path(path)
    f.require(path.is_absolute() and path.resolve() == path and not path.is_symlink(),
              'F_PHYSICAL_CONTROL_PATH')
    before = path.stat()
    # Frozen package __init__.py members can legitimately be empty.
    f.require(0 <= before.st_size <= maximum, 'F_BOUNDED_CONTROL')
    raw = path.read_bytes(); after = path.stat()
    f.require((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns)
        == (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns),
        'F_CONTROL_CHANGED_DURING_READ')
    return raw


def document(path):
    return json.loads(read(path))


def source():
    return pack(closure(REPO, ROOTS))


def candidate_config():
    raw, pins = source()
    return dict(schema='HMD_OKX_FINISH_F_ACTIVATION_V1', policy=f.policy(),
        policy_sha256=f.policy_sha(), packet_sha256=hashlib.sha256(read(PACKET)).hexdigest(),
        source_zip_sha256=hashlib.sha256(raw).hexdigest(), source_sha256=pins,
        source_members=len(pins), baseline_manifest_sha256=f.BASELINE,
        a1_registration_sha256=hashlib.sha256(read(A1/'registration.json')).hexdigest(),
        a1_container_id=A1_CID, a1_unit=A1_UNIT, worker_launch_authority=False)


def validate_config(value, expected):
    # JSON encodes immutable allocation tuples as arrays, never as a new policy.
    f.require(f.encoded(value) == f.encoded(expected), 'F_EXACT_SEPARATE_SOURCE_CONFIG')


def a1_disposition(actual, unit, completion):
    """Classify supplied actual facts; caller still owns their authentication."""
    f.require(actual.get('Id') == A1_CID and type(actual.get('RestartCount')) is int
        and actual['RestartCount'] == 0, 'F_EXACT_A1_ID_NO_RESTART')
    host = actual['HostConfig']; state = actual['State']
    f.require(host['NanoCpus'] == 2000000000 and host['Memory'] == 4*f.GIB
        and host['MemorySwap'] == 4*f.GIB and host['ReadonlyRootfs'] is True
        and host['NetworkMode'] == 'none', 'F_UNCHANGED_ACTUAL_A1_PROFILE')
    f.require(all(type(state[k]) is bool for k in ('Running', 'OOMKilled', 'Dead', 'Restarting', 'Paused'))
        and type(state['ExitCode']) is type(state['Pid']) is int,
        'F_EXACT_ACTUAL_A1_STATE')
    if state['OOMKilled'] or state['Dead'] or state['Restarting'] or state['Paused']:
        return 'BLOCKED_A1_UNSAFE_NO_NEW_START'
    if state['Running']:
        f.require(state['Status'] == 'running' and state['Pid'] > 0
            and unit['MainPID'] > 0 and unit['ActiveState'] == 'active',
            'F_LIVE_A1_AND_CONTROLLER_FACTS')
        return 'WAIT_A1_ACTUAL_RUNNING'
    if state['Status'] != 'exited' or state['ExitCode'] != 0 or state['Pid'] != 0 or state.get('Error'):
        return 'BLOCKED_A1_FAILED_NO_NEW_START'
    if unit['MainPID'] > 0 or unit['ActiveState'] in {'active','activating','deactivating'}:
        return 'WAIT_A1_CONTROLLER_PUBLICATION'
    if completion is None:
        return 'BLOCKED_A1_TERMINAL_RECEIPT_MISSING'
    passed = (completion.get('status') == 'COMPLETE_RELEASE_ACTUAL_BOTH_USERS_PASS'
        and completion.get('failure') is None and completion.get('full_starts') == 1
        and completion.get('consumer_released') is True
        and isinstance(completion.get('result'), dict)
        and completion['result'].get('manifest_sha256'))
    return 'A1_REPORTED_RELEASE_REQUIRES_PREDECESSOR_AUTHENTICATION' if passed else 'BLOCKED_A1_NOT_RELEASED'


def observe_a1():
    raw = subprocess.check_output(['sudo','-n','docker','inspect',A1_CID], timeout=20)
    f.require(len(raw) <= 2*1024**2, 'F_BOUNDED_ACTUAL_DOCKER_INSPECTION')
    inspected = json.loads(raw)
    f.require(len(inspected) == 1, 'F_ONE_EXACT_A1_INSPECTION')
    actual = inspected[0]
    raw = subprocess.check_output(['sudo','-n','systemctl','show',A1_UNIT,
        '-p','MainPID','-p','ActiveState','-p','SubState'], text=True, timeout=20)
    unit = dict(line.split('=',1) for line in raw.splitlines())
    unit['MainPID'] = int(unit['MainPID'])
    completion = document(A1/'completion.json') if (A1/'completion.json').is_file() else None
    disposition = a1_disposition(actual,unit,completion)
    progress = document(A1/'full/progress.json')
    return dict(status=disposition, observed_epoch=time.time(), container_id=A1_CID,
        actual_state=actual['State'], restart_count=actual['RestartCount'], unit=unit,
        worker_progress=progress, completion=completion,
        new_full_starts_authorized=0, predecessor_authenticated=False,
        no_signal_or_restart_performed=True)


def frozen_a1():
    reg = document(A1/'registration.json'); source_pin = reg['source_zip_sha256']
    f.require(hashlib.sha256(read(A1/'source.zip')).hexdigest() == source_pin,
              'F_A1_FROZEN_ZIP_UNCHANGED')
    for name, expected in reg['source_sha256'].items():
        path = Path(name)
        f.require(not path.is_absolute() and '..' not in path.parts, 'F_FROZEN_MEMBER_PATH')
        f.require(hashlib.sha256(read(A1/'source'/path)).hexdigest() == expected
            and hashlib.sha256(read(REPO/path)).hexdigest() == expected,
            'F_A1_FROZEN_AND_CHECKOUT_MEMBERS_UNCHANGED')
    return dict(source_zip_sha256=source_pin, source_members=len(reg['source_sha256']),
                checkout_and_frozen_members_unchanged=True)


def host():
    f.require(os.getuid() == os.geteuid() == 1000 and Path.cwd().resolve() == REPO,
              'F_BOBBY_PHYSICAL_PROJECT')
    raw = subprocess.check_output(['sudo','-n','/usr/bin/python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'], timeout=20)
    guard = json.loads(raw)
    f.require(guard.get('status') == 'ACTIVE_BINDINGS_VERIFIED', 'F_ACTIVE_EXACT_VOLUME')
    facts = {}
    for name, path, floor in (('volume',PHYSICAL,305*f.GIB), ('root',Path('/'),105*f.GIB)):
        stat = os.statvfs(path)
        f.require(stat.f_bavail*stat.f_frsize >= floor and stat.f_favail >= 100000,
                  'F_DISK_AND_INODE_FLOORS')
        facts[name] = dict(available_bytes=stat.f_bavail*stat.f_frsize, free_inodes=stat.f_favail)
    return dict(guard=guard, filesystems=facts,
        boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip())


def register():
    f.require(os.environ.get('PRIMUS_HMD_FINISH_F_20261115_APPROVED') == 'approved',
              'F_EXPLICIT_OWNER_APPROVAL_FLAG')
    f.require(f.ACTIVATED <= time.time() < f.DEADLINE-60 and not RUN.exists(),
              'F_ONE_ACTIVATION_FIXED_CLOCK')
    config = candidate_config()
    validate_config(document(CONFIG), config)
    f.require(subprocess.check_output(['git','show','HEAD:configs/'+CONFIG.name]) == read(CONFIG),
              'F_CONFIG_COMMITTED_BEFORE_REGISTRATION')
    source_raw, pins = source()
    for name, expected in pins.items():
        f.require(hashlib.sha256(subprocess.check_output(['git','show','HEAD:'+name])).hexdigest() == expected,
                  'F_EVERY_SOURCE_MEMBER_COMMITTED')
    f.require(subprocess.check_output(['git','show','HEAD:'+PACKET.name]) == read(PACKET),
              'F_AUTHORITY_PACKET_COMMITTED')
    facts, frozen, a1 = host(), frozen_a1(), observe_a1()
    manifest = read(PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    f.require(hashlib.sha256(manifest).hexdigest() == f.BASELINE, 'F_INITIAL_MANIFEST_NOT_EXTERNAL_REPIN')
    binding = hashlib.sha256(read(CONFIG)).hexdigest()
    RUN.mkdir(parents=True,mode=0o700)
    db = sqlite3.connect(RUN/'budget.sqlite',isolation_level=None)
    try:
        now = int(time.time()*1000); f.create(db,binding=binding,now_ms=now)
        token = hashlib.sha256(b'F0-FIRST-PREP-RETAINED-RESERVE').hexdigest()
        debit = f.costs(cpu_millis=300000,read_bytes=64*1024**2,output_bytes=8*1024**2)
        f.reserve(db,binding=binding,token=token,stage='F0',kind='PREP',
            source_sha=config['source_zip_sha256'],budget=debit,now_ms=now)
        activation = dict(schema='HMD_OKX_FINISH_F_ACTIVATION_RECORD_V1',
            owner_approval=f.APPROVAL, first_preparation_epoch=f.ACTIVATED,
            deadline_epoch=f.DEADLINE,registered_epoch=time.time(),config=config,
            config_sha256=binding,actual_host=facts,unchanged_a1=frozen,a1_observation=a1,
            old_budgets_reset=False,worker_started=False,consumer_released=False,
            updater_commissioned=False,provider_requests=0,raw_deleted=0)
        exclusive_bytes(RUN/'source.zip',source_raw)
        exclusive_bytes(RUN/'source-config.json',read(CONFIG))
        exclusive_bytes(RUN/'baseline-manifest.json',manifest)
        exclusive_json(RUN/'activation.json',activation)
        f.settle(db,binding=binding,token=token,actual=debit,outcome='PASS',now_ms=int(time.time()*1000))
        report = f.status(db,binding=binding,now_ms=int(time.time()*1000))
        exclusive_json(RUN/'activation-budget.json',report)
    finally:
        db.close()
    print(json.dumps(dict(status='F_REGISTERED_METADATA_ONLY',run=str(RUN),
        a1_status=a1['status'],deadline_epoch=f.DEADLINE,budget=report,
        worker_started=False,updater_commissioned=False),ensure_ascii=False))


def status():
    activation = document(RUN/'activation.json')
    config_raw = read(RUN/'source-config.json')
    binding = hashlib.sha256(config_raw).hexdigest()
    f.require(binding == activation['config_sha256']
        and hashlib.sha256(read(RUN/'source.zip')).hexdigest() == activation['config']['source_zip_sha256'],
        'F_REGISTERED_SOURCE_CONFIG_UNCHANGED')
    db = sqlite3.connect((RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True,isolation_level=None)
    try:
        db.execute('PRAGMA query_only=ON')
        value = f.status(db,binding=binding,now_ms=int(time.time()*1000))
    finally:
        db.close()
    return dict(budget=value,a1=observe_a1(),worker_started_by_status=False,
                updater_started_by_status=False)
