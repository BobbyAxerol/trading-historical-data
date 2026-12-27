"""Independent publication context; authenticates, never repeats native PASS."""
import hashlib
import json
import subprocess
import time
from pathlib import Path
from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f3v_host as oldhost,f_finish_f3v_release as oldrelease
from tools.okx_overnight import f_finish_f3x_budget as budget,f_finish_f3x_runtime as runtime
from tools.okx_overnight import f_finish_f2_control as c2,f3u_predecessor as frozen
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_bundle import closure,pack

MIB,GIB=1024**2,1024**3
CONFIG=a.REPO/'configs/okx_finish_f3x_20261117.json'
TOKEN=budget.TOKEN
RESERVATION=budget.RESERVATION
CONTROLLER=oldhost.CONTROLLER
VERSION='0.1.0rc13'
CID='b15a3e5df284d34b47a79c4b1e2f27608e5b9096ba74d130a2052c9f4f644339'
MANIFEST='9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1'
TESTS=('tests.test_okx_finish_f3x_projection','tests.test_okx_finish_f3x_probe',
       'tests.test_okx_finish_f3x_release','tests.test_okx_finish_f3x_host',
       'tests.test_okx_finish_f3_env','tests.test_okx_f3_env_native','tests.test_okx_finish_f3_artifact')

def source():
    roots=['tools/okx_overnight/'+n+'.py' for n in ('f_finish_f3x_control','f_finish_f3x_host',
        'f_finish_f3x_prep','f3x_env_host','f3x_dispatch')]
    roots += [n.replace('.','/')+'.py' for n in TESTS]
    return pack(closure(a.REPO,roots))

def candidate_config():
    raw,pins=source()
    require(0<len(raw)<=4*MIB and len(pins)<=512,'F3X_BOUNDED_COMPLETE_SOURCE')
    return dict(schema='HMD_F3X_PUBLICATION_ONLY_CONFIG_V1',authority_sha256=budget.AUTHORITY,
        accounting_sha256=budget.SNAPSHOT,source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,
        source_members=len(pins),tests=list(TESTS),expected_tests=58,deadline_epoch=budget.DEADLINE,
        approval_epoch=budget.APPROVAL,reservation=RESERVATION,prep=budget.PREP,controller_caps=CONTROLLER,
        max_data_worker_starts=0,max_closeout_attempts=1,canonical_sha256=MANIFEST,native_container_id=CID,
        native_source_sha256='af424e7b9071db85ca660e2485dd346591cb84303ef23dd7db7975f7dd83335a',
        wheel_sha256='f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20',
        no_fetch=True,no_build=True,no_raw_delete=True,no_timer=True,no_push_merge=True)

def checked_config():
    raw=a.read(CONFIG);config=json.loads(raw)
    require(f.encoded(config)==f.encoded(candidate_config()),'F3X_EXACT_SOURCE_CONFIG')
    committed_source(a.REPO,*source())
    require(subprocess.check_output(['git','show','HEAD:'+CONFIG.relative_to(a.REPO).as_posix()],cwd=a.REPO,timeout=20)==raw,
        'F3X_SEPARATE_CONFIG_ALREADY_COMMITTED')
    frozen.frozen_configs();return config

def retained_native():
    """Fresh actual CID terminal + authenticated original PASS, no worker start."""
    witness=budget.predecessors();root=budget.NATIVE
    reg=a.document(root/'control/registration.json');actual=c2.inspect(CID)
    saved=a.document(root/'control/actual-terminal.json')
    require(actual['Id']==saved['Id']==CID and actual['State']==saved['State']
        and actual['Image']==saved['Image'] and actual['RestartCount']==saved['RestartCount']==0,
        'F3X_FRESH_ACTUAL_NATIVE_TERMINAL_NOT_RECEIPT_ONLY')
    native_raw=a.read(root/'out/native-result.json');native=json.loads(native_raw)
    settlement=oldrelease.settled_native(reg,registration_pin=sha(root/'control/registration.json'),
        result=a.document(root/'out/result.json'),native=native,native_raw=native_raw,
        kernel=a.document(root/'out/kernel.json'),actual=actual,container_id=CID,now=time.time())
    require(settlement==a.document(root/'control/native-settlement.json'),'F3X_IDENTICAL_ACTUAL_NATIVE_SETTLEMENT')
    inside=Path(a.document(root/'out/private-wheel.json')['wheel'])
    require(inside.is_relative_to('/output') and '..' not in inside.parts,'F3X_EXACT_RETAINED_WHEEL_PATH')
    wheel=root/'out'/inside.relative_to('/output')
    require(sha(wheel)=='f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20',
        'F3X_QUALIFIED_EXISTING_WHEEL_NO_REBUILD')
    from tools.okx_overnight import f_finish_f3x_release as release
    from tools.okx_overnight import f_finish_f3w_budget as old
    saved=a.read(old.ROOT/'closeout-1/publication/prepared.json')
    require(hashlib.sha256(saved).hexdigest()==release.SAVED_PREPARED_SHA,'F3X_EXACT_ACTUAL_CASES_PIN')
    release.preflight_cases(native,json.loads(saved)['cases'])
    return reg,native,settlement,wheel,actual

def registration(config,native_reg):
    now=time.time();require(budget.APPROVAL<=now<budget.DEADLINE-120,'F3X_FIXED_APPROVAL_WINDOW')
    return dict(schema='HMD_F3X_PUBLICATION_CONTEXT_NOT_NATIVE_WORKER_V1',finite_token=TOKEN,
        phase_started_epoch=budget.APPROVAL,original_first_prep_epoch=budget.FIRST,
        deadline_epoch=budget.DEADLINE,source_zip_sha256=config['source_zip_sha256'],source_sha256=config['source_sha256'],
        caps=dict(finalization_cpu_seconds=9000,finalization_read_bytes=128*GIB),
        manifest_sha256=MANIFEST,native_container_id=CID,
        native_registration_sha256=sha(budget.NATIVE/'control/registration.json'),
        **{k:native_reg[k] for k in ('boot_id','storage_identity','identity_sha256','policy_sha256')})

def cap_controller():return oldhost.cap_controller()
def controller_costs(**kwargs):return oldhost.controller_costs(**kwargs)

def host_health(reg,*,expected_manifest,check_monitor=True):
    oldhost.host_health(reg,expected_manifest=expected_manifest,check_monitor=False)
    if check_monitor:
        from tools.okx_overnight.f_finish_f2m_monitor import MonitorPause,EventJournal
        MonitorPause(a.RUNTIME/'state/monitoring/discord_monitor.json',
            persist=EventJournal(runtime.RUN/'control/monitor-events')).wait(
                hard_guard=lambda:host_health(reg,expected_manifest=expected_manifest,check_monitor=False))
