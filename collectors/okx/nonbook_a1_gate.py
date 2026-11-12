"""Read-only A1 readiness for the exact R4-S worker, never execution authority.

Do not reuse the older R3-only completion checker after R4. No market payload,
private SQLite, live candidate receipts, globbed success, retry or publication.
The caller still owns fresh mount/health/lease checks before actual acceptance.
"""
import datetime as dt
import hashlib
import math
from pathlib import Path

from .nonbook_recovery import decode_receipt
from .nonbook_r4 import amendment, r4_cmd
from .nonbook_t1 import require

MIB = 1024**2
R4_ID = '88087f553fae9a059764115fa239ef0ebe457d09debaa42c7691996c5d0c38e4'
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
SOURCE_ZIP = '865aef6d0b4e17e66f770e40a27f7eb95b0d4cf0d178e8876f888475a04acbaf'
MANIFEST = '185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a'
POLICY = '40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
PINS = {
    'registration.json': '763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf',
    'recovery-r4-registration.json': 'f7f60b07be353a36536fc53a720c10794dccb53c48307b8dbe14a74cf559df9c',
    'recovery-r4-launch.json': '3dade56544e6d63aca61b097c45b17d96dd65b277ecb0c336fe1727b2c964686',
    'recovery-r4-deadline-amendment.json': '78a209b69965041760615198730354d155712fbb16010e42d281bf114c50a758',
    'recovery-r3-checkpoint.json': '3d0cec63ea7e246ea7f4971fcf4fb4fef9fc761bb436917711e6ef02e202780f',
    'recovery-r2-qualification.json': 'e53e5e0533c3f4162ffd39e4ef01db0a4245521a1dda6f2b6091be4addef53d6',
    's1/result.json': '8cc9e9a142d66944ab80d3289a285991a8ade162d0ff12b4dc50cded00a3aec6',
}


def _number(value, low, high):
    return type(value) in (int, float) and math.isfinite(value) and low <= value <= high


def _stamp(text):
    value = dt.datetime.fromisoformat(text.replace('Z', '+00:00'))
    require(value.tzinfo is not None, 'A1_AWARE_TERMINAL_TIME')
    return value.timestamp()


def observe_r4(document):
    """Sanitize exact Docker identity/security/config; never return its Env."""
    state, host, config = document['State'], document['HostConfig'], document['Config']
    require(document['Id'] == R4_ID and document['Image'] == IMAGE
        and type(document['RestartCount']) is int and document['RestartCount'] == 0
        and host['RestartPolicy']['Name'] == 'no' and host['NanoCpus'] == 2000000000
        and host['Memory'] == host['MemorySwap'] == 2147483648 and host['PidsLimit'] == 128
        and host['ReadonlyRootfs'] is True and host['CapDrop'] == ['ALL']
        and host['SecurityOpt'] == ['no-new-privileges'] and config['User'] == '1000:1000'
        and config['Entrypoint'] == ['python'] and config['Cmd'] == r4_cmd(SOURCE_ZIP),
        'A1_EXACT_R4_OBSERVATION')
    require(all(type(state[k]) is bool for k in ('Running', 'OOMKilled', 'Dead', 'Paused', 'Restarting')),
        'A1_DOCKER_STATE_TYPES')
    return dict(container_id=document['Id'], running=state['Running'], status=state['Status'],
        exit_code=state['ExitCode'], oom_killed=state['OOMKilled'], restart_count=document['RestartCount'],
        dead=state['Dead'], paused=state['Paused'], restarting=state['Restarting'],
        error=bool(state['Error']), started_at=state['StartedAt'], finished_at=state['FinishedAt'])


def inspect_a1_readiness(root, s1_root, observed, *, guard, manifest_sha256, policy_sha256,
                         read_cap=32*MIB, trusted_pins=None):
    """Metadata-only, zero-write check. A READY report is NOT acceptance PASS.

    trusted_pins is solely a synthetic fixture seam, never a CLI/latest option.
    Actual final receipt hashes are emitted only after exact clean writer exit;
    while running, no candidate payload/ledger or mutable result is opened.
    """
    root, s1_root = Path(root).absolute(), Path(s1_root).absolute()
    require(root.resolve() == root and s1_root.resolve() == s1_root
        and type(read_cap) is int and 0 < read_cap <= 32*MIB, 'A1_PHYSICAL_ROOT_READ_CAP')
    pins = PINS if trusted_pins is None else trusted_pins
    require(set(pins) == set(PINS) and manifest_sha256 == MANIFEST and policy_sha256 == POLICY,
        'A1_AUTHORITY_PINS')
    used, bound = 0, {}

    def read(name, *, optional=False):
        nonlocal used
        relative = name[3:] if name.startswith('s1/') else name
        base = s1_root if name.startswith('s1/') else root
        path = base/relative
        require(not Path(relative).is_absolute() and '..' not in Path(relative).parts
            and path.resolve() == path, 'A1_METADATA_PATH')
        if optional and not path.exists():
            return None
        require(path.is_file() and path.stat().st_size <= 4*MIB, 'A1_METADATA_FILE_CAP')
        signature = lambda: tuple(getattr(path.stat(), key) for key in
            ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns'))
        before = signature()
        require(used+before[2] <= read_cap, 'A1_METADATA_READ_CAP')
        raw = path.read_bytes();used += len(raw);guard()
        require(len(raw) == before[2] and signature() == before, 'A1_METADATA_CHANGED')
        digest = hashlib.sha256(raw).hexdigest()
        require(name not in pins or digest == pins[name], 'A1_METADATA_PIN')
        bound[name] = dict(sha256=digest, signature=before)
        return decode_receipt(raw)

    guard()
    docs = {name: read(name) for name in pins}
    original, reg = docs['registration.json'], docs['recovery-r4-registration.json']
    launch, amended = docs['recovery-r4-launch.json'], docs['recovery-r4-deadline-amendment.json']
    require(launch['container_id'] == observed['container_id'] == R4_ID
        and launch['restart'] is False and reg['source_zip_sha256'] == SOURCE_ZIP
        and reg['sqlite_repair'] is True and reg['old_budgets_reset'] is False
        and reg['raw_deleted'] == 0 and reg['deadline_amendment'] == amended
        and amended == amendment(amended['activation_epoch'], amended['terminal_review'])
        and reg['deadline_epoch'] == amended['deadline_epoch']
        and reg['prior_cpu_seconds_charged'] == amended['prior_cpu_seconds_charged'] == 4298
        and original['manifest_sha256'] == manifest_sha256 and original['policy_sha256'] == policy_sha256,
        'A1_R4_REGISTERED_AUTHORITY')
    tasks = original['tasks'];pilot = original['pilot_file_keys']
    keys = [item['logical_file_key'] for item in tasks]
    order = pilot+[key for key in keys if key not in pilot]
    require(len(tasks) == len(set(keys)) == len(set(order)) == 248
        and len(pilot) == len(set(pilot)) == 8 and set(pilot) <= set(keys), 'A1_EXACT_INVENTORY')
    checkpoint = read('recovery-r4-checkpoint.json', optional=True)
    files = [] if checkpoint is None else checkpoint['files']
    require(checkpoint is None or (checkpoint['status'] == 'PRIVATE_FILES_COMMITTED'
        and 158 <= len(files) <= 248 and [ref['logical_file_key'] for ref in files] == order[:len(files)]),
        'A1_ORDERED_COMMITTED_PREFIX')
    strip = lambda refs: [{k:v for k,v in ref.items() if k != 'reused'} for ref in refs]
    old = docs['recovery-r3-checkpoint.json']
    require(old['status'] == 'PRIVATE_FILES_COMMITTED' and len(old['files']) == 158
        and (not files or strip(files[:158]) == strip(old['files'])), 'A1_PRESERVED158_PREFIX')
    for ref in files:
        require(all(type(ref[key]) is int and ref[key] >= 0
            for key in ('rows', 'parts', 'duplicates', 'conflicting_revisions'))
            and ref['conflicting_revisions'] == 0, 'A1_PREFIX_COUNTS_OR_REVISION')
    qualified = docs['recovery-r2-qualification.json']
    require(qualified['status'] == 'ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS'
        and qualified['consumer_released'] is False and qualified['raw_deleted'] == 0
        and len(qualified['proofs']) == 8
        and [p['logical_file_key'] for p in qualified['proofs']] == order[:8]
        and (not files or strip(qualified['numeric']) == strip(files[:8])), 'A1_EIGHT_QUALIFIED_PINS')
    s1 = docs['s1/result.json']
    require(s1['status'] == 'FINITE_S1_CAPTURE_FINISHED_WITH_EXPLICIT_COVERAGE'
        and not s1['errors'] and s1['manifest_unchanged'] is True
        and s1['consumer_released'] is False and s1['raw_deleted'] == 0,
        'A1_S1_TERMINAL_INPUT')
    require(all(type(observed[k]) is bool for k in ('running', 'oom_killed', 'dead', 'paused', 'restarting', 'error'))
        and type(observed['exit_code']) is int and type(observed['restart_count']) is int,
        'A1_OBSERVED_STATE_TYPES')
    status = 'WAITING_FOR_248_AND_CLEAN_R4_EXIT'
    result = None
    if not observed['running']:
        status = 'BLOCKED_TERMINAL_RETAIN_ALL_NO_RETRY'
        clean = (observed['status'] == 'exited' and observed['exit_code'] == 0
            and not any(observed[k] for k in ('oom_killed', 'dead', 'paused', 'restarting', 'error'))
            and observed['restart_count'] == 0)
        if clean and not (root/'recovery-r4-failure.json').exists():
            result = read('recovery-r4-result.json')
            require(len(files) == 248 and result['status'] == 'T1_ALL248_PRIVATE_NUMERIC_CANDIDATES'
                and result['files'] == files and result['captured_files'] == 248
                and result['consumer_released'] is False and result['raw_deleted'] == 0
                and result['prior_budgets_reset'] is False and result['manifest_unchanged'] is True
                and _number(result['total_cpu_seconds_charged'], 4298, 20000)
                and _number(result['wall_seconds_this_attempt'], 0, 18000)
                and type(result['http_attempts']) is int and 167 <= result['http_attempts'] <= 600
                and type(result['response_charged_bytes']) is int
                and 163310309 <= result['response_charged_bytes'] <= 2*1024**3,
                'A1_FULL_RESULT_AND_TOTAL_BUDGET')
            require(amended['activation_epoch'] <= _stamp(observed['started_at'])
                    <= amended['activation_epoch']+60
                and _stamp(observed['started_at']) <= _stamp(observed['finished_at'])
                    <= amended['deadline_epoch']+5, 'A1_ACTUAL_CAPTURE_LIFETIME')
            for proof in qualified['proofs']:
                name = 'overlap-'+proof['logical_file_key']+'.json'
                read(name)
                require(bound[name]['sha256'] == proof['overlap_sha256'], 'A1_OVERLAP_PIN')
            status = 'READY_TO_BIND_A1_INPUTS_NOT_ACCEPTANCE_PASS'
    groups = {}
    by_key = {task['logical_file_key']: task for task in tasks}
    for ref in files:
        item = by_key[ref['logical_file_key']]
        group = '/'.join(item[k] for k in ('module', 'inst_type', 'scope'))
        entry = groups.setdefault(group, dict(files=0, rows=0, parts=0))
        for name, value in (('files', 1), ('rows', ref['rows']), ('parts', ref['parts'])):
            entry[name] += value
    return dict(status=status, completed_files=len(files), expected_files=248, groups=groups,
        observed=observed, metadata_read_charged_bytes=used, final_inputs=bound if result else None,
        payload_read_bytes=0, runtime_writes=0, network_requests=0, budgets_reset=False,
        acceptance_activated=False, source_accepted=False, consumer_released=False, raw_deleted=0,
        next_gate=('A1_INCLUDED_MEASUREMENT_THEN_FULL_ACCEPTANCE_IF_COSTS_FIT'
            if status.startswith('READY_') else 'KEEP_CURRENT_APPROVED_R4_NO_EXTRA_BATCH'))
