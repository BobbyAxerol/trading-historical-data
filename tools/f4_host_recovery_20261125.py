"""Host-only approved recovery. Never add this file to the qualified worker ZIP.

No import-time IO, authority, patching or third-party imports. The stopped
Work closeout uses the ORIGINAL ledger API with the REAL current clock.
It deliberately refuses after the original wall upper rather than teaching
the old ledger an unqualified stopped-clock exception.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

REPO = Path('/srv/primus/src/historical-market-data')
CONTROL = Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1')
PACKET = CONTROL/'f4-utc-cache-prefreeze-20261125-v1'
STAGE = CONTROL/'f4-stage-9'
RECOVERY = PACKET/'host-prestart-recovery'
DOC = 'OKX_F4_HOST_PRESTART_RECOVERY_20261125.md'
CARD_COMMIT = '03a3bef'
PROPOSAL = 'ce2ff59935b75526c22b0c468d107f0f2b1cdccc7bfd322a00481506229604dd'
OWNER = 'Duyệt hết nhé'
MODULE = 'tools/f4_host_recovery_20261125.py'
TABLE = 'f4_host_prestart_recovery_20261125'
UNIT = 'primus-hmd-okx-f4-cache-prefreeze-commissioning-20261125.service'
WORK = '1265fbe7f521884ca2b1d7e5cc4ffad32aa94f672d1506104fbc149101e390f8'
WORKER = 'a2aa2d7b4c4120f22bd3dee78caa6ded4c04fb38594cb600279450b4341d2119'
ZIP = '760d7bcb5cc9e9fe916b3a5bf03771be14209bbf2a49449a4052d29415c07825'
FAILURE = '463daa11b2513af920229339beadd048709f8cacce0436ad158b13330bd79c39'
MANIFEST = 'f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52'
PREP_END = 1795654800  # 26-Nov 01:00UTC. Never start+one hour.
NOT_BEFORE = 1795651200  # 26-Nov 00:00UTC.
DEADLINE = 1795935908
FIRST = 1795331851
TOKEN = hashlib.sha256(b'F4-HOST-PRESTART-RECOVERY-20261125-ONE-PREP').hexdigest()
PREP = dict(cpu_millis=3600000, read_bytes=52*1024**3,
            output_bytes=5*1024**3//2, requests=20, response_bytes=16*1024**2)
WORK_LIMIT = dict(cpu_millis=2619070, read_bytes=46246200432,
    output_bytes=2264924160, requests=0, response_bytes=0, wall_millis=8134204)
WORKER_LIMIT = dict(cpu_millis=10045468, read_bytes=193555977780,
    output_bytes=8071938048, requests=3110, response_bytes=1162611750)
FINITE_CAPS = dict(cpu_millis=260700000, read_bytes=4575213912064,
    output_bytes=202400333824, requests=4000, response_bytes=17179869184)
WHOLE_CAPS = dict(cpu_millis=418700000, read_bytes=8636105490432,
    output_bytes=348429221888, requests=4500, response_bytes=17179869184)
STAGE_CAP = (186700000, 3405909065728, 133680857088)


def require(value, reason):
    if not value:
        raise RuntimeError(reason)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False, allow_nan=False).encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path, cap=4*1024**2):
    require(path.resolve() == path and not path.is_symlink(), 'HOST_RECOVERY_PHYSICAL_FILE')
    with path.open('rb') as stream:
        raw = stream.read(cap+1)
    require(len(raw) <= cap, 'HOST_RECOVERY_BOUNDED_READ')
    return raw


def call(argv):
    return subprocess.run(argv, cwd=REPO, check=True, capture_output=True,
                          timeout=20).stdout


def terminal(value, *, now_ms):
    require(set(value) == {'ActiveState', 'MainPID', 'ExecMainStatus', 'NRestarts',
        'Result', 'ExecMainExitTimestamp', 'ExecStart', 'InvocationID'}, 'HOST_RECOVERY_EXACT_UNIT_FIELDS')
    require((value['ActiveState'], value['MainPID'], value['ExecMainStatus'],
        value['NRestarts'], value['Result']) == ('failed', '0', '1', '0', 'exit-code'),
        'HOST_RECOVERY_ACTUAL_FAILED_TERMINAL')
    require('/usr/bin/python3 -B -m tools.okx_overnight.f4cache_prefreeze_control commissioning'
        in value['ExecStart'] and len(value['InvocationID']) == 32,
        'HOST_RECOVERY_EXACT_FAILED_COMMAND')
    end = int(datetime.strptime(value['ExecMainExitTimestamp'],
        '%a %Y-%m-%d %H:%M:%S UTC').replace(tzinfo=timezone.utc).timestamp()*1000)
    require(end == 1795612454000 and end <= now_ms, 'HOST_RECOVERY_PINNED_TERMINAL_CLOCK')
    return end


def stopped_row(row, *, now_ms, terminal_ms):
    require(row['id'] == WORK and row['kind'] == 'work' and row['state'] == 'PENDING'
        and row['actual'] is None and json.loads(row['reserved']) == WORK_LIMIT
        and row['started_ms'] == 1795612446778 and row['deadline_ms'] == 1795620520982
        and row['day'] == 20782 and row['ordinal'] == 0
        and row['item'] == ZIP
        and row['cycle'] == '88e23200bad1a6bb08f3fd0163eb1dcba667bb15f070a8e2e53eedb09ea6e74c',
        'HOST_RECOVERY_EXACT_PENDING_SHARED_WORK')
    # FULL upper, including old wall, not a backdated settlement or refund.
    require(row['started_ms'] <= terminal_ms <= now_ms
        <= row['started_ms']+WORK_LIMIT['wall_millis']
        < (row['day']+1)*86400000, 'HOST_RECOVERY_REAL_CLOCK_MUST_FIT_ORIGINAL_FULL_WALL')
    return dict(WORK_LIMIT)


def worker_row(row):
    require(row is not None and row[0:4] == ('F4', 'WORKER', ZIP, 'PENDING')
        and json.loads(row[4]) == WORKER_LIMIT and row[5:] == (None, 0, 0, None),
        'HOST_RECOVERY_SAME_UNUSED_FINITE_WORKER')
    return row


def tree_manifest(root, *, cap=16*1024**2):
    require(root.is_dir() and root.resolve() == root, 'HOST_RECOVERY_PHYSICAL_FAILED_DIRECTORY')
    total, entries = 0, []
    for path in sorted(root.rglob('*')):
        node = path.lstat()
        require(not path.is_symlink(), 'HOST_RECOVERY_NO_RETAINED_SYMLINK')
        item = dict(path=path.relative_to(root).as_posix(), device=node.st_dev,
                    inode=node.st_ino, size=node.st_size, mtime_ns=node.st_mtime_ns)
        if path.is_file():
            total += node.st_size
            require(total <= cap, 'HOST_RECOVERY_FAILED_METADATA_CAP')
            item['sha256'] = sha(read(path, cap))
        else:
            require(path.is_dir(), 'HOST_RECOVERY_ONLY_METADATA_FILES_DIRECTORIES')
        entries.append(item)
    return entries


def retain_rename(source, target, witness):
    require(source.exists() and not target.exists() and source.resolve() == source
        and target.parent.resolve() == target.parent and not source.is_symlink(),
        'HOST_RECOVERY_EXCLUSIVE_PHYSICAL_RENAME')
    require(source.stat().st_dev == target.parent.stat().st_dev,
            'HOST_RECOVERY_SAME_VOLUME_RENAME')
    before = source.stat()
    from tools.okx_overnight.authority import exclusive_json
    exclusive_json(witness, dict(source=str(source), target=str(target),
        device=before.st_dev, inode=before.st_ino, deletion=False, payload_copy=False))
    os.rename(source, target)
    for path in {source.parent, target.parent}:
        fd = os.open(path, os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)
    require((target.stat().st_dev, target.stat().st_ino) == (before.st_dev, before.st_ino),
            'HOST_RECOVERY_RENAME_PRESERVES_PHYSICAL_OBJECT')


def close_stopped(shared, *, evidence, now_ms, growth_bytes):
    """Authenticated host stopped-proof path; delegate ALL writes to old API.

    Only valid while the REAL settlement clock still fits the original upper.
    If it no longer fits, REFUSE without a row write. No stopped-wall override.
    """
    end = terminal(evidence['terminal'], now_ms=now_ms)
    require(evidence['failure_sha256'] == FAILURE and evidence['no_worker'] is True
        and evidence['work_token'] == WORK, 'HOST_RECOVERY_AUTHENTICATED_PRESTART_FAILURE')
    row = shared.db.execute('SELECT * FROM reservations WHERE id=?', (WORK,)).fetchone()
    actual = stopped_row(row, now_ms=now_ms, terminal_ms=end)
    return shared.settle(WORK, actual=actual, growth_bytes=growth_bytes, now_ms=now_ms)


def expected():
    from tools.okx_overnight import f_finish_budget as f
    return dict(schema='HMD_F4_HOST_PRESTART_RECOVERY_AUTHORITY_V1',
        proposal_sha256=PROPOSAL, owner_approval=OWNER, original_policy_sha256=f.policy_sha(),
        first_epoch=FIRST, prep_end_epoch=PREP_END, deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST, worker_token=WORKER, worker_zip_sha256=ZIP,
        token=TOKEN, prep_cap=PREP, finite_caps=FINITE_CAPS, whole_caps=WHOLE_CAPS,
        stage_cap=list(STAGE_CAP), stopped_shared_work=WORK,
        failed_cost_full=WORK_LIMIT, new_native_matching_create_starts=0,
        old_costs_reset=False, worker_generation_changed=False)


def authority(db):
    from tools.okx_overnight import f4cache_prefreeze as parent
    from tools.okx_overnight.f4calendar_window import _record
    body, pin = _record(db, TABLE)
    want = expected()
    require(all(body.get(k) == v for k, v in want.items())
        and set(body) == set(want)|{'parent_sha256', 'source_commit', 'source_sha256',
            'failure_evidence_sha256', 'worker_row_sha256'}, 'HOST_RECOVERY_EXACT_OWNER_AUTHORITY')
    require(body['parent_sha256'] == parent.authority(db)[1], 'HOST_RECOVERY_NINE_WITNESSES_RETAINED')
    for key in ('source_sha256', 'failure_evidence_sha256', 'worker_row_sha256'):
        require(type(body[key]) is str and len(body[key]) == 64, 'HOST_RECOVERY_EXACT_PIN')
    return body, pin


@contextmanager
def financial_adapter():
    """Explicit HOST-only extension of old APIs; unchanged worker ZIP.

    It accepts ONLY this new exact PREP beside the original unused WORKER.
    Every unrelated context/hold delegates to the original implementation.
    No clocks, row totals, source qualification or stops are bypassed.
    """
    from tools.okx_overnight import f_finish_budget as f, f4cache_authority as cache
    from tools.okx_overnight import f4r_context as context
    require(os.environ.get(context.KEY) == context.PREFREEZE_NAME, 'HOST_RECOVERY_EXPLICIT_CONTEXT')
    old_caps, old_stages, old_permit = f.effective_caps, f.effective_stages, cache.permits_extra_hold
    def caps(db):
        prior = old_caps(db)
        if not db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (TABLE,)).fetchone(): return prior
        authority(db)
        return dict(FINITE_CAPS)
    def stages(db):
        prior = old_stages(db)
        if not db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (TABLE,)).fetchone(): return prior
        authority(db)
        return dict(prior, F4=STAGE_CAP)
    def permit(db, **kw):
        if kw['token'] != TOKEN: return old_permit(db, **kw)
        body, _ = authority(db)
        require(kw['stage'] == 'F4' and kw['kind'] == 'PREP' and kw['budget'] == PREP
            and kw['source_sha'] == body['source_sha256']
            and FIRST*1000 <= kw['now_ms'] < PREP_END*1000, 'HOST_RECOVERY_EXACT_ADDITIVE_PREP')
        pending = db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall()
        require(pending == [(WORKER,)], 'HOST_RECOVERY_NO_FOREIGN_PENDING')
        return True
    f.effective_caps, f.effective_stages, cache.permits_extra_hold = caps, stages, permit
    try: yield
    finally:
        f.effective_caps, f.effective_stages, cache.permits_extra_hold = old_caps, old_stages, old_permit


def prepare():
    # SAME process check, before ANY commissioning imports or ledger writes.
    from tools.check_f4_host_runtime_20261125 import check_runtime
    runtime = check_runtime()
    from tools.okx_overnight import f4r_context as c
    require(os.environ.get(c.KEY) == c.PREFREEZE_NAME
        and os.environ.get('PRIMUS_HMD_F4_HOST_RECOVERY_APPROVED') == 'approved'
        and os.getuid() == os.geteuid() == 1000, 'HOST_RECOVERY_OWNER_CONTEXT')
    from tools.okx_overnight.f4_host_profile import enforce
    profile = enforce(memory_bytes=1024**3)
    import resource
    import signal
    resource.setrlimit(resource.RLIMIT_CPU, (55, 60)); signal.alarm(180)
    from tools.okx_overnight import f_finish_budget as f, f4cache_prefreeze as parent
    from tools.okx_overnight import f4r_stop, n04_budget as daily
    from tools.okx_overnight.f4_production18_control import qualified_source
    from tools.okx_overnight.authority import exclusive_bytes, exclusive_json
    from tools.okx_overnight.f4r_authority import immutable_record
    now = lambda: int(time.time()*1000)
    require(time.time() < PREP_END and not RECOVERY.exists(), 'HOST_RECOVERY_ONE_UNUSED_INTENT')
    card, source = read(REPO/DOC), read(REPO/MODULE)
    commit = call(['git', 'rev-parse', 'HEAD']).decode().strip()
    require(sha(card) == PROPOSAL and call(['git', 'show', CARD_COMMIT+':'+DOC]) == card
        and call(['git', 'show', commit+':'+MODULE]) == source, 'HOST_RECOVERY_COMMITTED_CARD_SOURCE')
    native = qualified_source()
    require(native['source_zip_sha256'] == ZIP, 'HOST_RECOVERY_UNCHANGED_QUALIFIED_WORKER')
    from tools.okx_overnight import f4commission_control as commissioning
    host, health = commissioning.activation.host(), parent.health()
    manifest = Path('/mnt/primus_market_data_01/primus/historical-market-data/storage/_primus_metadata/release_manifest.json')
    require(sha(read(manifest)) == MANIFEST, 'HOST_RECOVERY_NO_REPIN')
    fields = ['ActiveState','MainPID','ExecMainStatus','NRestarts','Result',
              'ExecMainExitTimestamp','ExecStart','InvocationID']
    observed = dict(line.split('=',1) for line in call(['sudo','-n','systemctl','show',UNIT,
        *['--property='+v for v in fields]]).decode().splitlines())
    terminal(observed, now_ms=now())
    ids = call(['sudo','-n','docker','ps','-a','--filter',
        'name=primus-hmd-okx-f4-commission-stage9-','--format','{{.ID}}']).decode().split()
    require(len(ids) == 1, 'HOST_RECOVERY_NO_ACTUAL_CANARY_OR_SCHEDULED_CONTAINER')
    actual = json.loads(call(['sudo','-n','docker','inspect',ids[0]]))[0]
    require(actual['Name'] == '/primus-hmd-okx-f4-commission-stage9-canary-gap-precreate'
        and actual['State']['Status'] == 'created' and actual['State']['Pid'] == 0
        and actual['State']['StartedAt'] == '0001-01-01T00:00:00Z'
        and actual['RestartCount'] == 0, 'HOST_RECOVERY_CREATE_ONLY_NEVER_STARTED')
    failed = STAGE/'canary'
    require(sha(read(failed/'failure-final-cost.json')) == FAILURE
        and set(p.name for p in failed.iterdir()) == {'failure-final-cost.json','wire'}
        and not list((failed/'wire').iterdir()), 'HOST_RECOVERY_FAILURE_BEFORE_REGISTRATION_OR_GET')
    files = tree_manifest(failed)
    origin = CONTROL/'f4-shared/canonical-origin-stage9.json'
    origin_raw = read(origin)
    worker_sql = ('SELECT stage,kind,source_sha,state,reserved,actual,gets,response,fault '
                  'FROM reservations WHERE token=?')
    db = sqlite3.connect((CONTROL/'budget.sqlite').as_uri()+'?mode=rw', uri=True,
                         isolation_level=None, timeout=0)
    db.execute('PRAGMA synchronous=FULL')
    try:
        parent.authority(db); f._meta(db, parent.BINDING, now())
        old_rows = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        before = worker_row(db.execute(worker_sql, (WORKER,)).fetchone())
        require(db.execute("SELECT token FROM reservations WHERE state='PENDING'").fetchall()
            == [(WORKER,)], 'HOST_RECOVERY_EXACT_ORIGINAL_PENDING_SET')
        charged, local = f._totals(db), f._totals(db, 'F4')
        whole = commissioning.whole(dict(charged=charged))
        for used, caps in ((charged, FINITE_CAPS), (whole, WHOLE_CAPS),
                (local, dict(zip(('cpu_millis','read_bytes','output_bytes'), STAGE_CAP)))):
            require(all(used[k]+PREP[k] <= v for k,v in caps.items()),
                    'HOST_RECOVERY_ALL_OLD_PLUS_RESERVED_PIPELINE_AND_NEW_PREP_FIT')
        with daily.DailyLedger(CONTROL/'f4-shared/ledger.sqlite', binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY, now_ms=now()) as shared:
            report = shared.report(now_ms=now())
            require(report['stop_reason'] is None and report['historical_stop_acknowledged']
                and report['pending_reservations'] == 1, 'HOST_RECOVERY_LIVE_ACK_NO_NEW_STOP')
            row = dict(shared.db.execute('SELECT * FROM reservations WHERE id=?', (WORK,)).fetchone())
            stopped_row(row, now_ms=now(), terminal_ms=terminal(observed, now_ms=now()))
            RECOVERY.mkdir(mode=0o700)
            exclusive_bytes(RECOVERY/'approved-card.md', card)
            evidence = dict(terminal=observed, failure_sha256=FAILURE, no_worker=True,
                work_token=WORK, work_row=row, finite_worker_row_sha256=sha(encoded(before)),
                failed_tree=files, canonical_origin_sha256=sha(origin_raw),
                config_sha256=sha(read(PACKET/'production-config.json')),
                observed_ms=now(), runtime=runtime, profile=profile, host=host, health=health,
                original_rows_sha256=sha(encoded(old_rows)),
                original_reserved_pipeline_included=True,
                accounting_before=dict(charged=charged, f4=local, whole=whole),
                source_commit=commit, source_sha256=sha(source),
                owner_approval=OWNER, approved_card_sha256=PROPOSAL)
            exclusive_json(RECOVERY/'intent.json', evidence)
            result = close_stopped(shared, evidence=evidence, now_ms=now(),
                                   growth_bytes=report['growth_highwater_bytes'])
            exclusive_json(RECOVERY/'shared-full-settlement.json', dict(result=result,
                charged=dict(WORK_LIMIT), no_refund=True, real_current_clock=True))
        with f.transaction(db):
            require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone(),
                    'HOST_RECOVERY_NO_SECOND_AUTHORITY')
            body = dict(expected(), parent_sha256=parent.authority(db)[1], source_commit=commit,
                source_sha256=sha(source), failure_evidence_sha256=sha(encoded(evidence)),
                worker_row_sha256=sha(encoded(before)))
            pin = immutable_record(db, TABLE, body)
        exclusive_json(RECOVERY/'authority.json', dict(authority=body, sha256=pin))
        with financial_adapter():
            f.reserve(db, binding=parent.BINDING, token=TOKEN, stage='F4', kind='PREP',
                source_sha=sha(source), budget=PREP, now_ms=now(), temp_peak_bytes=4*1024**3)
            status = f.status(db, binding=parent.BINDING, now_ms=now())
        require(worker_row(db.execute(worker_sql, (WORKER,)).fetchone()) == before,
                'HOST_RECOVERY_ORIGINAL_WORKER_BYTE_UNCHANGED')
        require(db.execute('SELECT * FROM reservations WHERE token!=? ORDER BY rowid',
                           (TOKEN,)).fetchall() == old_rows,
                'HOST_RECOVERY_ALL_PRIOR_FINITE_ROWS_BYTE_UNCHANGED')
        retain_rename(failed, RECOVERY/'failed-canary', RECOVERY/'canary-rename-intent.json')
        require(tree_manifest(RECOVERY/'failed-canary') == files, 'HOST_RECOVERY_FAILED_BYTES_RETAINED')
        retain_rename(origin, RECOVERY/'failed-canonical-origin.json', RECOVERY/'origin-rename-intent.json')
        require(read(RECOVERY/'failed-canonical-origin.json') == origin_raw, 'HOST_RECOVERY_ORIGIN_BYTES_RETAINED')
        exclusive_json(RECOVERY/'completion.json', dict(status='RECOVERY_PREP_RESERVED_OLD_WORKER_UNCHANGED',
            finite=status, shared_work_full_debited=True, failed_paths_preserved=True,
            renewal_requests=0, market_starts=0, updater_commissioned=False,
            not_before_epoch=NOT_BEFORE, prep_end_epoch=PREP_END, deadline_epoch=DEADLINE))
    finally:
        db.close(); signal.alarm(0)
    print(json.dumps(dict(status='RECOVERY_PREP_RESERVED_OLD_WORKER_UNCHANGED',
        recovery=str(RECOVERY), requests=0, starts=0)))


if __name__ == '__main__':
    import sys
    require(sys.argv[1:] == ['prepare'], 'HOST_RECOVERY_EXACT_PREPARE_ACTION')
    prepare()
