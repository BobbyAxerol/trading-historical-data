"""ONE R4; explicit pinned SQLite amendment is separate from CPU/time grant."""
from contextlib import closing
import datetime as dt
import hashlib
import math
from pathlib import Path
import sqlite3

from .history_ingest import encoded
from .nonbook_completion import PINS as R3_PINS, R3_ID, observation
from .nonbook_recovery import decode_receipt
from .nonbook_r3 import NETWORK, PRIOR_CPU, R2_PINS
from .nonbook_t1 import INVENTORY, require
from .nonbook_transport import CEILINGS, hex_id
from .numeric_archive import sha

MIB = 1024**2
TOTAL_CPU = 20000
FINAL_NAMES = ('recovery-r3-checkpoint.json', 'recovery-r3-failure.json', 'recovery-r3-progress.json')
REASONS = {'T1_TOTAL_CPU_FINALIZATION_RESERVE', 'T1_WALL_FINALIZATION_RESERVE', 'T1_R3 absolute deadline'}
SQLITE_REASON = 'NONBOOK_LEDGER_SQLITE_FULL; preserve partials'
SQLITE_FINAL_PINS = {
    'recovery-r3-checkpoint.json': '3d0cec63ea7e246ea7f4971fcf4fb4fef9fc761bb436917711e6ef02e202780f',
    'recovery-r3-failure.json': 'f7778a8bc379ce71236b7405cf7c63fae05192f6ffd31ae56a87a64c37b845c7',
    'recovery-r3-progress.json': '1176e3be5a509946607176c1ebbe09789dab0dc7ab8915460a4378669ef8a506',
}
SQLITE_NEXT_KEY = 'b39017902dfaee02c1bc5792e3cc54ff8e141e8e8bf8e7b0d35eb8e0c7490ac4'
SQLITE_NETWORK = dict(attempts=167, charged_bytes=163310309, crosscheck_attempts=8, captured_files=159)
SQLITE_CPU = 4296.305797
SQLITE_FINISHED = 1794487536.578332
SQLITE_CAP = 512*MIB


def observe_terminal(document):
    actual = observation(document)
    state = document['State']
    require(actual['running'] is False and actual['oom_killed'] is False
        and type(actual['exit_code']) is int and actual['exit_code'] == 1
        and state['Status'] == 'exited' and state['Error'] == ''
        and not state['Dead'] and not state['Paused'] and not state['Restarting'],
        'T1_R4_ONLY_CLEAN_STOPPED_R3')
    return actual


def _valid_review(review):
    require(set(review) == {'status','source_pins','final_pins','ledger_sha256','completed_files',
            'terminal_cpu_seconds','prior_cpu_seconds_charged','finalization_cpu_reserve_seconds',
            'failure_reason','read_charged_bytes','network','terminal_finished_epoch'}
        and review['status'] == 'R4_TERMINAL_METADATA_VERIFIED_NOT_PAYLOAD_ACCEPTANCE'
        and review['source_pins'] == R3_PINS
        and set(review['final_pins']) == set(FINAL_NAMES)
        and all(hex_id(v) for v in review['final_pins'].values())
        and hex_id(review['ledger_sha256'])
        and type(review['completed_files']) is int and 87 <= review['completed_files'] < 248
        and type(review['terminal_cpu_seconds']) in (int, float)
        and math.isfinite(review['terminal_cpu_seconds'])
        and PRIOR_CPU <= review['terminal_cpu_seconds'] <= 5000
        and type(review['prior_cpu_seconds_charged']) is int
        # One additional second conservatively covers receipt fsync/exit CPU.
        and review['prior_cpu_seconds_charged'] == math.ceil(review['terminal_cpu_seconds']) + 1
        and type(review['finalization_cpu_reserve_seconds']) is int
        and review['finalization_cpu_reserve_seconds'] == 1
        and type(review['read_charged_bytes']) is int and 0 < review['read_charged_bytes'] <= 32*MIB
        and type(review['terminal_finished_epoch']) in (int,float)
        and math.isfinite(review['terminal_finished_epoch']) and review['terminal_finished_epoch'] > 1794483037
        and review['failure_reason'] in REASONS | {SQLITE_REASON}, 'T1_R4_TERMINAL_REVIEW_AUTHORITY')
    if review['failure_reason'] == SQLITE_REASON:
        require(review['final_pins'] == SQLITE_FINAL_PINS and review['completed_files'] == 158
            and review['terminal_cpu_seconds'] == SQLITE_CPU
            and review['terminal_finished_epoch'] == SQLITE_FINISHED
            and review['network'] == SQLITE_NETWORK, 'T1_R4_SQLITE_EXACT_SETTLED_FAILURE')
    net = review['network']
    require(set(net) == set(NETWORK) and all(type(v) is int for v in net.values())
        and NETWORK['attempts'] <= net['attempts'] < 600
        and NETWORK['charged_bytes'] <= net['charged_bytes'] < 2*1024**3
        and net['crosscheck_attempts'] == NETWORK['crosscheck_attempts'] <= 24
        and review['completed_files'] <= net['captured_files'] <= 248,
        'T1_R4_CUMULATIVE_NETWORK_COSTS')


def amendment(activation_epoch, review):
    _valid_review(review)
    require(type(activation_epoch) in (int, float) and math.isfinite(activation_epoch)
        and activation_epoch >= review['terminal_finished_epoch'], 'T1_R4_ACTIVATION_TIME')
    document = dict(schema='t1-r4-completion-amendment-v1', status='OWNER_APPROVED_ONE_T1_R4_5H_20261112',
        original_registration_sha256=R3_PINS['registration.json'], inventory_sha256=INVENTORY,
        original_deadline_epoch=1794468479.2531164,
        previous_deadline_amendment_sha256=R3_PINS['recovery-r3-deadline-amendment.json'],
        terminal_review=review, activation_epoch=activation_epoch, deadline_epoch=activation_epoch+18000,
        prior_cpu_seconds_charged=review['prior_cpu_seconds_charged'],
        http_attempts_charged=review['network']['attempts'],
        response_bytes_charged=review['network']['charged_bytes'],
        rest_crosschecks_charged=review['network']['crosscheck_attempts'],
        old_budgets_reset=False, raw_deleted=0, extra_retries=0, cpu_count=2,
        memory_bytes=2*1024**3, swap_bytes=0, total_cpu_seconds=TOTAL_CPU,
        total_get=600, total_rest_crosschecks=24, total_response_bytes=2*1024**3,
        total_output_bytes=12*1024**3, complete_prefix_read_cap_bytes=16*1024**3,
        scope_unchanged=True, publication_allowed=False)
    if review['failure_reason'] == SQLITE_REASON:
        document.update(sqlite_repair=True, per_file_ledger_cap_bytes=SQLITE_CAP,
            per_file_output_cap_bytes=1536*MIB,
            repair_approval='OWNER_APPROVED_ONE_T1_R4_SQLITE_20261112')
    return document


def validate_amendment(original_deadline, document, *, packet_sha256, inventory_sha256, now):
    require(isinstance(document, dict) and 'activation_epoch' in document and 'terminal_review' in document,
        'T1_R4_AMENDMENT_SHAPE')
    expected = amendment(document['activation_epoch'], document['terminal_review'])
    require(encoded(document) == encoded(expected) and original_deadline == expected['original_deadline_epoch']
        and packet_sha256 == expected['original_registration_sha256'] and inventory_sha256 == INVENTORY
        and type(now) in (int, float) and math.isfinite(now)
        and expected['activation_epoch'] <= now < expected['deadline_epoch']-10,
        'T1_R4_AMENDMENT_AUTHORITY')
    return expected['deadline_epoch']


def r4_cmd(zip_sha):
    require(hex_id(zip_sha), 'T1_R4_SOURCE_SHA')
    bootstrap = ("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        "p=Path('/output/recovery-r4-source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={zip_sha!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/nonbook_t1_r4_worker.py',run_name='__main__')")
    return ['-I', '-B', '-c', bootstrap]


def review_terminal(root, original, observed, *, guard, read_cap=32*MIB, sqlite_repair=False):
    """Bind the exact R3 final receipts once, not an arbitrary latest checkpoint.

    No raw/Parquet/market SQLite read. Caller has independently inspected the
    exact stopped container and holds all five source locks. Worker rechecks
    this same frozen review BEFORE opening the original transport journal.
    """
    require(type(sqlite_repair) is bool, 'T1_R4_SQLITE_EXPLICIT_MODE')
    root = Path(root).absolute();used = 0;docs = {};final_pins = {}
    require(root.resolve() == root and type(read_cap) is int and 0 < read_cap <= 32*MIB, 'T1_R4_PHYSICAL_ROOT_CAP')
    require(observed['container_id'] == R3_ID and observed['running'] is False
        and observed['oom_killed'] is False and observed['exit_code'] == 1
        and observed['restart_count'] == 0, 'T1_R4_TERMINAL_OBSERVATION')
    require(not (root/'recovery-r3-result.json').exists(), 'T1_R4_NO_SUCCESS_RETRY')
    for name in [*R3_PINS, *FINAL_NAMES]:
        path = root/name
        require(path.resolve() == path and path.is_file() and path.stat().st_size <= 4*MIB,
            'T1_R4_EVIDENCE_PATH_CAP')
        length = path.stat().st_size
        require(used+length <= read_cap, 'T1_R4_METADATA_READ_CAP')
        raw = path.read_bytes();used += len(raw);guard()
        pin = hashlib.sha256(raw).hexdigest()
        require(len(raw) == length and (name not in R3_PINS or pin == R3_PINS[name]),
            'T1_R4_PRIOR_EVIDENCE_PIN')
        if name in FINAL_NAMES:final_pins[name] = pin
        if name.endswith('.json'):docs[name] = decode_receipt(raw)
    require(encoded(original) == encoded(docs['registration.json']), 'T1_R4_ORIGINAL_PACKET')
    fail = docs['recovery-r3-failure.json'];progress = docs['recovery-r3-progress.json']
    checkpoint = docs['recovery-r3-checkpoint.json'];reg = docs['recovery-r3-registration.json']
    refs = checkpoint['files'];old = docs['recovery-r2-checkpoint.json']['files']
    pilot = original['pilot_file_keys'];tasks = {t['logical_file_key']:t for t in original['tasks']}
    order = pilot + [k for k in tasks if k not in pilot]
    if sqlite_repair:
        require(final_pins == SQLITE_FINAL_PINS and len(refs) == 158
            and order[158] == SQLITE_NEXT_KEY and fail['reason'] == SQLITE_REASON,
            'T1_R4_SQLITE_EXACT_PINNED_INPUTS')
    strip = lambda items:[{k:v for k,v in r.items() if k != 'reused'} for r in items]
    require(len(tasks) == len(order) == len(set(order)) == 248 and len(pilot) == 8
        and checkpoint['status'] == 'PRIVATE_FILES_COMMITTED' and 87 <= len(refs) < 248
        and [r['logical_file_key'] for r in refs] == order[:len(refs)]
        and len(old) == 87 and strip(refs[:87]) == strip(old), 'T1_R4_EXACT_COMMITTED_PREFIX')
    allowed = {SQLITE_REASON} if sqlite_repair else REASONS
    require(fail['status'] == 'STOPPED_RETAINED_NO_AUTOMATIC_RETRY' and fail['reason'] in allowed
        and fail['error_type'] == ('TimeoutError' if fail['reason'] == 'T1_R3 absolute deadline' else 'QualificationError')
        and fail['completed_files'] == len(refs) and fail['raw_deleted'] == 0
        and fail['consumer_released'] is False, 'T1_R4_ONLY_CPU_TIME_STOP')
    cpu = fail['total_cpu_seconds_charged']
    require(type(cpu) in (int, float) and math.isfinite(cpu) and PRIOR_CPU <= cpu <= 5000
        and type(progress['total_cpu_seconds_charged']) in (int, float)
        and math.isfinite(progress['total_cpu_seconds_charged'])
        and PRIOR_CPU <= progress['total_cpu_seconds_charged'] <= cpu
        and progress['deadline_epoch'] == reg['deadline_epoch']
        and (fail['reason'] != 'T1_TOTAL_CPU_FINALIZATION_RESERVE' or cpu >= 4990),
        'T1_R4_FINAL_CPU_ACCOUNTING')
    finished = dt.datetime.fromisoformat(observed['finished_at'].replace('Z', '+00:00')).timestamp()
    require(reg['deadline_epoch']-5400 <= finished <= reg['deadline_epoch']+5
        and (sqlite_repair or fail['reason'] == 'T1_TOTAL_CPU_FINALIZATION_RESERVE'
            or finished >= reg['deadline_epoch']-11),
        'T1_R4_TERMINAL_CLOCK')
    path = root/'download/downloads.sqlite'
    require(path.resolve() == path and path.is_file() and path.stat().st_size <= 8*MIB
        and not any(Path(str(path)+s).exists() for s in ('-wal', '-journal')), 'T1_R4_QUIESCENT_LEDGER')
    used += 3*path.stat().st_size
    require(used <= read_cap, 'T1_R4_METADATA_READ_CAP')
    ledger_sha = sha(path)
    binding = hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=R3_PINS['registration.json'],
        inventory=INVENTORY,tasks=tasks,limits=dict(CEILINGS,interval_seconds=1.01),
        deadline=original['deadline_epoch'],clock_domain=original['clock_domain']))).hexdigest()
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1',uri=True,timeout=0)) as db:
        db.execute('PRAGMA query_only=ON')
        require(db.execute('SELECT binding FROM meta').fetchall() == [(binding,)], 'T1_R4_OLD_LEDGER_BINDING')
        saved = {k:(spec,state) for k,spec,state in db.execute('SELECT k,spec,state FROM tasks')}
        require(set(saved) == set(tasks) and all(saved[k][0] == encoded(t).decode() for k,t in tasks.items())
            and all(saved[r['logical_file_key']][1] == 'CAPTURED' for r in refs), 'T1_R4_LEDGER_COMPLETED')
        # A guard during the NEXT transport call may retain a charged partial
        # or sealed raw. Never adopt IN_FLIGHT/REVIEW_REQUIRED as clean success.
        next_key = order[len(refs)]
        require(all(state in {'CAPTURED', 'PENDING'} or
            (k == next_key and state in {'RAW_FSYNCED', 'FAILED_RETAINED'}) for k,(_,state) in saved.items()),
            'T1_R4_LEDGER_TASK_STATE')
        network = dict(attempts=db.execute('SELECT count(*) FROM attempts').fetchone()[0],
            charged_bytes=db.execute('SELECT coalesce(sum(reserved),0) FROM attempts').fetchone()[0],
            crosscheck_attempts=db.execute("SELECT count(*) FROM attempts WHERE purpose='rest_crosscheck'").fetchone()[0],
            captured_files=sum(state == 'CAPTURED' for _,state in saved.values()))
    guard();require(sha(path) == ledger_sha, 'T1_R4_LEDGER_CHANGED')
    result = dict(status='R4_TERMINAL_METADATA_VERIFIED_NOT_PAYLOAD_ACCEPTANCE', source_pins=R3_PINS.copy(),
        final_pins=final_pins, ledger_sha256=ledger_sha, network=network, completed_files=len(refs),
        terminal_cpu_seconds=cpu, prior_cpu_seconds_charged=math.ceil(cpu)+1,
        finalization_cpu_reserve_seconds=1, failure_reason=fail['reason'], read_charged_bytes=used,
        terminal_finished_epoch=finished)
    _valid_review(result)
    return result


def require_authority(registration, original, *, now):
    from .nonbook_deadline import amendment_sha
    doc = registration['deadline_amendment']
    deadline = validate_amendment(original['deadline_epoch'], doc,
        packet_sha256=R3_PINS['registration.json'], inventory_sha256=INVENTORY, now=now)
    require(registration['status'] == 'OWNER_APPROVED_ONE_RETRY_T1_R4'
        and registration['review'] == doc['terminal_review']
        and registration['prior_cpu_seconds_charged'] == doc['prior_cpu_seconds_charged']
        and registration['deadline_epoch'] == deadline
        and registration['original_deadline_epoch'] == original['deadline_epoch']
        and registration['deadline_amendment_sha256'] == amendment_sha(doc)
        and registration['old_budgets_reset'] is False and registration['raw_deleted'] == 0,
        'T1_R4_REGISTRATION_AUTHORITY')
    require(registration.get('sqlite_repair', False) is doc.get('sqlite_repair', False),
        'T1_R4_SQLITE_REGISTRATION_MODE')


def unused(root):
    names = ['numeric-recovery-v4', *['recovery-r4-'+n for n in
        ('deadline-amendment.json', 'source.zip', 'registration.json', 'argv.json', 'launch.json',
         'checkpoint.json', 'result.json', 'failure.json', 'review.json', 'progress.json', 'monitor.json')]]
    require(not any((Path(root)/n).exists() or (Path(root)/n).is_symlink() for n in names), 'T1_R4_ALREADY_USED')
