"""Read-only interlock for the registered manifest-pinned V06-SA1 R1.

An active queue is a real pending reader, not an invented container ID. A
stopped/failed audit can be quiescent without certifying its data. No process,
queue, worker, budget, manifest or journal is changed by this observer.
"""
import hashlib
import re
import stat
import subprocess

from collectors.okx.catalog import strict_json
from collectors.okx.nonbook_t1 import require
from collectors.okx.venue_page_acceptance import _identity
from tools.okx_overnight import v06_audit_runtime as audit
from tools.run_okx_nonbook_t1_20261112 import IMAGE

REGISTRATION = '97c7bb9b627be0ddd6242bc85237f1b0c4beeff66e235633e5cab9e8630db438'
ZIP = 'd9d92b79daa43e667e311e712855eb80ced52693c44ed3153c125cf3ba24a26a'
MIB = 1024**2
ACTIVE = {'active','activating','deactivating','reloading'}


def quiescent(holders):
    """Legacy holders retain behavior; a pending queue must also be clear."""
    return not holders['running_container_ids'] and not holders.get('pending_manifest_stages', [])


def decision(registration_raw, zip_raw, unit, ids, *, launch_raw=None,
             worker_raw=None, actual=None):
    """Pure bounded evidence check; actual observation belongs to observe()."""
    require(type(registration_raw) is bytes and len(registration_raw) <= 128*1024
        and hashlib.sha256(registration_raw).hexdigest() == REGISTRATION
        and type(zip_raw) is bytes and len(zip_raw) <= 4*MIB
        and hashlib.sha256(zip_raw).hexdigest() == ZIP, 'DR3_NEW_HOLDER_AUTHENTIC_REGISTRATION_ZIP')
    reg = audit.control_json(registration_raw)
    require(reg['source_zip_sha256'] == ZIP and reg['manifest_sha256'] == audit.MANIFEST
        and reg['packet'] == 'V06-SOURCE-AUDIT-R1-20261114'
        and reg['caps'] == audit.CAPS and reg['max_starts'] == 1 and reg['retries'] == 0
        and reg['prior_queue']['registration_sha256'] == audit.OLD_REG_PIN
        and reg['prior_queue']['charged_resources'] == audit.PRIOR,
        'DR3_NEW_HOLDER_EXACT_REGISTERED_STAGE')
    require(isinstance(unit, dict) and unit.get('Id') == audit.UNIT
        and unit.get('ActiveState') in ACTIVE|{'inactive','failed'}
        and isinstance(unit.get('MainPID'), str) and unit['MainPID'].isdigit()
        and (unit['MainPID'] == '0' if unit['ActiveState'] in {'inactive','failed'} else True),
        'DR3_NEW_HOLDER_ACTUAL_SERVICE_DOCUMENT')
    require(isinstance(ids, list) and len(ids) <= 1
        and all(isinstance(value,str) and re.fullmatch('[0-9a-f]{64}',value) for value in ids),
        'DR3_NEW_HOLDER_EXACT_NAME_QUERY')
    launch = audit.control_json(launch_raw) if launch_raw is not None else None
    worker = audit.control_json(worker_raw) if worker_raw is not None else None
    if launch is not None:
        require(isinstance(launch, dict) and launch.get('container_id') in ids,
            'DR3_NEW_HOLDER_RECORDED_HANDLE_MISSING_OR_REPLACED')
    running = []
    if ids:
        require(worker is not None and isinstance(actual, dict),
            'DR3_NEW_HOLDER_REAL_PROFILE_AND_WORKER_REGISTRATION_REQUIRED')
        extra = {'worker_started_epoch','worker_deadline_epoch'}
        require(set(worker) == set(reg)|extra and all(worker[k] == v for k,v in reg.items())
            and type(worker['worker_started_epoch']) in (int,float)
            and type(worker['worker_deadline_epoch']) in (int,float)
            and reg['registered_epoch'] <= worker['worker_started_epoch'] < worker['worker_deadline_epoch']
            <= audit.DEADLINE
            # The frozen controller takes two adjacent clock samples. This
            # observation tolerance does not extend its pinned hard deadline.
            and worker['worker_deadline_epoch']-worker['worker_started_epoch']
                < audit.CAPS['worker_wall_seconds']+1,
            'DR3_NEW_HOLDER_ORIGINAL_REGISTRATION_PROJECTION')
        # Identity/command/mounts, not a fabricated clean execution profile.
        # A terminal OOM/nonzero exit may be quiescent, never accepted data.
        config, state = actual.get('Config', {}), actual.get('State', {})
        expected_mounts = {(str(p),target,not readonly) for p,target,readonly in audit.bindings()}
        require(actual.get('Id') == ids[0] and actual.get('Name') == '/'+audit.NAME
            and actual.get('Image') == IMAGE and actual.get('RestartCount') == 0
            and config.get('User') == '1000:1000' and config.get('Entrypoint') == ['python']
            and config.get('Cmd') == audit.bootstrap(ZIP,hashlib.sha256(worker_raw).hexdigest())
            and {(m['Source'],m['Destination'],m['RW']) for m in actual.get('Mounts',[])
                if m.get('Type') == 'bind'} == expected_mounts
            and type(state.get('Running')) is bool,
            'DR3_NEW_HOLDER_EXACT_OWNED_CONTAINER_IDENTITY')
        if state['Running']:
            running = ids
        else:
            require(state.get('Status') == 'exited' and state.get('Pid') == 0
                and type(state.get('ExitCode')) is int, 'DR3_NEW_HOLDER_ACTUAL_TERMINAL_REQUIRED')
    else:
        require(actual is None and (worker is None or unit['ActiveState'] in ACTIVE),
            'DR3_NEW_HOLDER_UNSETTLED_START_WITHOUT_ACTUAL_HANDLE')
    pending = bool(running or unit['ActiveState'] in ACTIVE)
    return dict(status='WAIT_V06_SOURCE_AUDIT_MANIFEST_PIN' if pending else
        'V06_SOURCE_STAGE_QUIESCENT_NOT_DATA_ACCEPTANCE',
        pending_manifest_stages=[audit.UNIT] if pending else [],
        running_container_ids=running, service_active=unit['ActiveState'] in ACTIVE,
        controller_pid=int(unit['MainPID']), audit_container_id=ids[0] if ids else None,
        data_accepted=False, publication_authorized=False, manifest_changed=False,
        worker_started=False, runtime_changed=False)


def _read(relative, maximum, *, optional=False):
    path = audit.RUN/relative
    if optional and not path.exists():
        require(not path.is_symlink(), 'DR3_NEW_HOLDER_NO_DANGLING_METADATA_SYMLINK')
        return None
    require(path.resolve() == path and not path.is_symlink(), 'DR3_NEW_HOLDER_PHYSICAL_METADATA')
    before = path.stat(follow_symlinks=False)
    require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= maximum,
        'DR3_NEW_HOLDER_BOUNDED_METADATA')
    with path.open('rb') as stream: raw = stream.read(maximum+1)
    require(len(raw) == before.st_size
        and _identity(before) == _identity(path.stat(follow_symlinks=False)),
        'DR3_NEW_HOLDER_METADATA_CHANGED')
    return raw


def observe():
    """Only specific systemd/name/ID inspection and <=1MiB immutable metadata.

    No original capture DB/Parquet, payload hashes, logs, process env or state
    writes. Observation errors fail closed; none are treated as termination.
    """
    # The preserved predecessor MUST still be stopped with zero starts. Do
    # not forget it merely because the new generation has a different name.
    audit.prior_queue()
    registration = _read('control/registration.json',128*1024)
    source = _read('source.zip',MIB)
    launch = _read('launch.json',64*1024,optional=True)
    worker = _read('control/worker-registration.json',128*1024,optional=True)
    text = subprocess.check_output(['systemctl','show',audit.UNIT,
        '--property=Id,ActiveState,SubState,MainPID'],timeout=20)
    require(0 < len(text) <= 4096, 'DR3_NEW_HOLDER_BOUNDED_SERVICE_INSPECTION')
    unit = dict(line.split('=',1) for line in text.decode().splitlines())
    names = subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=^/'+audit.NAME+'$','--format','{{.ID}}'],timeout=20)
    require(len(names) <= 130, 'DR3_NEW_HOLDER_BOUNDED_EXACT_NAME_INSPECTION')
    ids = names.decode().splitlines(); actual = None
    require(len(ids) <= 1 and all(re.fullmatch('[0-9a-f]{64}',v) for v in ids),
        'DR3_NEW_HOLDER_EXACT_REGISTERED_CONTAINER_NAME')
    if ids:
        raw = subprocess.check_output(['sudo','-n','docker','inspect',ids[0]],timeout=20)
        require(0 < len(raw) <= 128*1024, 'DR3_NEW_HOLDER_BOUNDED_ACTUAL_INSPECTION')
        values = strict_json(raw)
        require(isinstance(values,list) and len(values) == 1, 'DR3_NEW_HOLDER_ONE_ACTUAL_INSPECTION')
        actual = values[0]
    result = decision(registration,source,unit,ids,launch_raw=launch,worker_raw=worker,actual=actual)
    require(_read('control/registration.json',128*1024) == registration
        and _read('launch.json',64*1024,optional=True) == launch
        and _read('control/worker-registration.json',128*1024,optional=True) == worker,
        'DR3_NEW_HOLDER_OBSERVATION_METADATA_STABLE')
    return result


def combine(holders, observation):
    """Add a real pending-stage gate without inventing worker IDs/PASS."""
    require(isinstance(holders,dict) and isinstance(observation,dict)
        and observation.get('status') in {'WAIT_V06_SOURCE_AUDIT_MANIFEST_PIN',
            'V06_SOURCE_STAGE_QUIESCENT_NOT_DATA_ACCEPTANCE'}, 'DR3_NEW_HOLDER_EXPLICIT_OBSERVATION')
    pending = sorted(set(holders.get('pending_manifest_stages',[])
        +observation['pending_manifest_stages']))
    return dict(holders, running_container_ids=sorted(set(holders['running_container_ids']
        +observation['running_container_ids'])), pending_manifest_stages=pending,
        v06_source_stage=observation, manifest_write_allowed=False)
