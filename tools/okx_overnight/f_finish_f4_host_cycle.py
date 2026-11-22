"""Fresh actual-host terminal gate for the ORIGINAL six-family F4 cycle.

Not a launcher, admission grant, native audit replacement or publisher. An
admitted controller calls this AFTER run_one, under the SAME pending finite
WORKER and shared-day WORK lease. It independently collects Docker facts;
an old/supplied green receipt cannot satisfy the gate. No import side effects.
"""
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import time

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import f_finish_f4_meter as dual
from tools.okx_overnight import f_finish_f4_supervisor as supervisor
from tools.okx_overnight import f_finish_f4_worker as worker
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight.f4_metadata_number import native_number

MIB=1024**2


def database(db,expected):
    rows=db.execute('PRAGMA database_list').fetchall()
    require(len(rows)==1 and rows[0][1]=='main' and Path(rows[0][2])==expected,
        'F4_HOST_CYCLE_ORIGINAL_PHYSICAL_DB_NOT_GENERATED_OR_ALIAS')
    node=expected.lstat()
    require(expected.resolve()==expected and not expected.is_symlink() and expected.is_file()
        and node.st_nlink==1 and 0<node.st_size<=256*MIB,
        'F4_HOST_CYCLE_EXISTING_UNALIASED_LEDGER')


def envelope(result,terminal,reg,*,registration_pin,cid):
    """Content only; authenticate() MUST collect actual Docker/profile itself."""
    require(type(result) is type(terminal) is dict
        and terminal.get('status')=='F4_SUBSTAGE_ACTUAL_CLEAN_TERMINAL_NOT_COMMISSIONING'
        and terminal.get('container_id')==cid and terminal.get('mode')==reg['mode']
        and terminal.get('registration_sha256')==registration_pin
        and terminal.get('result')==result and terminal.get('commissioned') is False
        and terminal.get('permanent_updater') is False,
        'F4_HOST_CYCLE_EXACT_ORIGINAL_TERMINAL_AND_RESULT')
    require(result.get('status')=='F4_SIX_FAMILY_PRIVATE_CYCLE_REQUIRES_HOST_ACCEPTANCE'
        and result.get('mode')==reg['mode'] and result.get('container_id')==cid
        and result.get('cycle')==reg['cycle_sha256']
        and result.get('registration_sha256')==registration_pin
        and result.get('source_zip_sha256')==reg['source_zip_sha256']
        and all(result.get(k) is False for k in
            ('consumer_released','accepted_frontier_advanced','commissioned')),
        'F4_HOST_CYCLE_ORIGINAL_EXECUTED_SOURCE_NOT_RELEASE')
    reason='F4_HOST_CYCLE_ACTUAL_COST_BASIS_BOTH_LEASES_REMAIN_PENDING'
    try:cpu=native_number(terminal.get('cpu_seconds_upper_bound'),reason=reason)
    except ValueError:require(False,reason)
    require(type(cpu) in (int,float) and math.isfinite(cpu) and cpu>0
        and terminal.get('cpu_basis')=='LAST_ACTUAL_ONE_CPU_SAMPLE_PLUS_ELAPSED_NOT_FAKE_FINAL_COUNTER'
        and terminal.get('daily_work_settlement_required') is True
        and terminal.get('whole_f4_settlement_required') is True,
        'F4_HOST_CYCLE_ACTUAL_COST_BASIS_BOTH_LEASES_REMAIN_PENDING')


def authenticate(folder,*,source,command,registration_pin,db,shared,guard,charge):
    """Collect actual facts once; leave native/user/CAS/settlement gates intact.

    Fixed physical roots are deliberate: generated fixtures can test content
    helpers, but cannot inject a storage path, inspect callback or green
    attestation to turn those fixtures into actual host/source acceptance.
    """
    from tools.okx_overnight import f4r_context
    normal_slot();guard();root=Path(profile.CONTROL);folder=Path(folder)
    require(folder.is_absolute() and folder.resolve()==folder and folder.is_dir()
        and folder.is_relative_to(root),'F4_HOST_CYCLE_OWN_ORIGINAL_PHYSICAL_FOLDER')
    relative=folder.relative_to(root).as_posix()
    require(relative in {stage+'/'+m for stage in f4r_context.live_stage_names()
        for m in ('canary','scheduled')},
        'F4_HOST_CYCLE_ONLY_ORIGINAL_LIVE_SUBSTAGE')
    pins={}
    def read(name,maximum,pin=None):
        guard();raw=worker.bounded(folder/name,maximum);charge('read_bytes',len(raw))
        digest=hashlib.sha256(raw).hexdigest()
        require(pin is None or digest==pin,'F4_HOST_CYCLE_FROZEN_INPUT_DRIFT')
        pins[name]=digest
        return strict_json(raw)
    now=time.time();reg=read('registration.json',65536,registration_pin)
    worker.registration(reg,relative=relative,now=now)
    database(db,root/'budget.sqlite');database(shared.db,root/'f4-shared/ledger.sqlite')
    require(shared.binding==dual.binding(reg['activation_binding'],reg['scope_sha256'])
        and shared.policy==dual.policy(reg['scope_sha256']), 'F4_HOST_CYCLE_ORIGINAL_DUAL_BINDING')
    supervisor.lease(db,activation=reg['activation_binding'],token=reg['finite_token'],
        source_pin=reg['source_zip_sha256'],now_ms=int(now*1000))
    worker.work_lease(shared,reg,now_ms=int(now*1000))
    source=Path(source);profile.mount_map(str(source))
    raw=worker.pinned(source,reg['source_zip_sha256'],4*MIB);charge('read_bytes',len(raw))
    read('request-plan.json',4*MIB,reg['request_plan_sha256'])
    launch=read('container.json',65536);cid=launch['container_id']
    kernel=read('kernel.json',128*1024)
    terminal=read('terminal.json',64*MIB);result=read('result.json',32*MIB)
    envelope(result,terminal,reg,registration_pin=registration_pin,cid=cid)
    actual=supervisor.inspect_same(cid,guard=guard)
    require(supervisor.state(actual,cid=cid)=='EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT',
        'F4_HOST_CYCLE_FRESH_ACTUAL_EXIT_NOT_STORED_GREEN')
    profile.check_execution(actual,kernel,mode=reg['mode'],container_id=cid,command=command,
        source_zip_sha256=reg['source_zip_sha256'],source=str(source),
        host_namespaces=reg['host_namespaces'],terminal=True)
    finished=datetime.fromisoformat(actual['State']['FinishedAt'].removesuffix('Z')+'+00:00').timestamp()
    require(kernel.get('registration_sha256')==registration_pin
        and reg['phase_started_epoch']<=kernel['collected_epoch_ns']/1e9<=finished
        and finished<=terminal['finished_epoch']<=now<reg['deadline_epoch'],
        'F4_HOST_CYCLE_ACTUAL_ORIGINAL_CLOCK_AND_KERNEL')
    read('cycle/input-proof.json',16*MIB,result['input_proof_sha256'])
    canonical=Path(profile.PHYSICAL)/'storage/_primus_metadata/release_manifest.json'
    raw=worker.pinned(canonical,reg['manifest_sha256'],4*MIB);charge('read_bytes',len(raw))
    guard()
    # Recheck BOTH pending admissions and every frozen input AFTER actual
    # observation, not by settling/re-reserving a successful finite WORKER.
    supervisor.lease(db,activation=reg['activation_binding'],token=reg['finite_token'],
        source_pin=reg['source_zip_sha256'],now_ms=int(time.time()*1000))
    worker.work_lease(shared,reg,now_ms=int(time.time()*1000))
    for name,pin in pins.items():
        raw=worker.pinned(folder/name,pin,64*MIB);charge('read_bytes',len(raw));guard()
    receipt=dict(status='F4_FRESH_ACTUAL_HOST_CYCLE_AUTHENTICATED_NOT_PUBLICATION',
        container_id=cid,mode=reg['mode'],cycle=reg['cycle_sha256'],receipt_sha256=pins,
        source_zip_sha256=reg['source_zip_sha256'],actual_terminal=actual,
        native_audits_basis='EXACT_EXECUTED_FROZEN_ORIGINAL_CYCLE_NOT_SUPPLIED_NATIVE_BOOLEAN',
        original_finite_worker_still_pending=True,shared_day_work_still_pending=True,
        actual_users_tested=False,consumer_released=False,updater_commissioned=False)
    charge('output_bytes',256*1024);exclusive_json(folder/'host-terminal-authentication.json',receipt)
    return receipt
