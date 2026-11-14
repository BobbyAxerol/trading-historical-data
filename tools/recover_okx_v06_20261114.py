"""Exactly one separately approved V06-R recovery; no fourth start or retry."""
import argparse
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time
import unittest

from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_native_rest import MinuteRequest
from collectors.okx.venue_source_recovery import settled_failure_witness
from tools import okx_v06_contract as c
from tools import okx_v06_recovery_contract as grant
from tools import run_okx_venue_v06_20261114 as launch

CONTROL = c.RUN/'attempt-3'
NAME = c.UNIT+'-capture-3'
EXTRA = ['tools/recover_okx_v06_20261114.py', 'tests/test_okx_v06_recovery.py',
    'tests/test_okx_venue_source_recovery.py']
TESTS = launch.TINY_TESTS+['tests.test_okx_v06_retry',
    'tests.test_okx_v06_recovery', 'tests.test_okx_venue_source_recovery']
CHANGED = {'tools/okx_v06_worker.py', 'tools/run_okx_venue_v06_20261114.py',
    'collectors/okx/venue_full_capture.py'}


def retained_checkpoint_check(root, *, cap=2*c.GIB):
    """Hash each stopped committed page ONCE, bounded, not full acceptance."""
    used = pages = rows = 0
    root = Path(root)
    for kind in ('minute', 'metrics'):
        base = root/'capture'/kind
        path = base/'journal.sqlite'
        require(path.resolve() == path.absolute() and path.is_file()
            and not path.with_name('journal.sqlite-wal').exists(),
            'V06_R_PHYSICAL_CHECKPOINTED_SQLITE_REQUIRED')
        used += path.stat().st_size*2
        require(used <= cap, 'V06_R_TWO_GIB_HASH_READ_CAP')
        before = path.stat()
        with sqlite3.connect('file:'+str(path)+'?mode=ro&immutable=1', uri=True) as db:
            require(db.execute('PRAGMA quick_check').fetchall() == [('ok',)],
                'V06_R_SQLITE_QUICK_CHECK')
            for raw_path, raw_sha, part_path, part_sha, written in db.execute(
                    'SELECT raw_path,raw_sha,part_path,part_sha,written FROM pages'):
                pages += 1
                require(pages <= 150000 and type(written) is int and written >= 0,
                    'V06_R_FINITE_PAGE_AND_ROW_COUNTS')
                rows += written
                for name, pin in ((raw_path, raw_sha), (part_path, part_sha)):
                    if name is None:
                        require(pin is None, 'V06_R_NULL_PART_PIN')
                        continue
                    require(isinstance(name, str) and re.fullmatch(
                        r'[a-f0-9]{64}/page-[0-9]{6}\.(json|parquet)', name),
                        'V06_R_RELATIVE_COMMITTED_PAGE')
                    member = base/name
                    require(member.resolve() == member.absolute() and member.is_file(),
                        'V06_R_PHYSICAL_COMMITTED_MEMBER')
                    original = member.stat()
                    used += original.st_size
                    require(used <= cap, 'V06_R_TWO_GIB_HASH_READ_CAP')
                    require(sha(member) == pin and identity(member.stat()) == identity(original),
                        'V06_R_COMMITTED_HASH_OR_IDENTITY_DRIFT')
        require(identity(path.stat()) == identity(before), 'V06_R_JOURNAL_DRIFT')
    return dict(status='STOPPED_COMMITTED_PREFIX_HASHES_PASS', pages=pages,
        retained_written_rows=rows, read_bytes_upper_bound=used, read_cap_bytes=cap,
        full_acceptance=False, source_history_complete=False)


def identity(value):
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def witness(root):
    root = Path(root)
    def bounded(relative, cap):
        path = root/relative
        require(path.resolve() == path.absolute() and path.is_file()
            and path.stat().st_size <= cap, 'V06_R_BOUNDED_PHYSICAL_WITNESS')
        value = path.read_bytes()
        require(len(value) <= cap, 'V06_R_WITNESS_GREW')
        return value
    raw = bounded('transport/responses/003950.json', 16384)
    body = bounded('transport/responses/003950.body.json', 2*c.MIB-1)
    receipt = json.loads(raw)
    with sqlite3.connect('file:'+str(root/'capture/minute/journal.sqlite')+
            '?mode=ro&immutable=1', uri=True) as db:
        db.row_factory = sqlite3.Row
        state = dict(db.execute('SELECT * FROM windows WHERE binding=?',
            (receipt['checkpoint']['binding'],)).fetchone())
    request = MinuteRequest(**json.loads(state['request']))
    plan = json.loads((root/'plan.json').read_bytes())
    capture_plan = {key: plan[key] for key in ('minute', 'metrics', 'authority_sha256')}
    return settled_failure_witness(receipt_raw=raw, body_raw=body,
        budget=json.loads((root/'transport/budget.json').read_bytes()), request=request,
        journal_state=state, plan_sha256=hashlib.sha256(encoded(capture_plan)).hexdigest())


def preflight():
    facts = launch.host()
    previous = c.RUN/'attempt-2'
    require(not CONTROL.exists(), 'V06_R_ONE_USE_CONTROL_ALREADY_CONSUMED')
    for path, pin in ((previous/'registration.json', grant.PREDECESSOR_REG),
            (previous/'result.json', grant.PREDECESSOR_RESULT),
            (c.RUN/'transport/budget.json', grant.PREDECESSOR_BUDGET)):
        require(path.is_file() and not path.is_symlink() and path.stat().st_size <= 2*c.MIB
            and sha(path) == pin, 'V06_R_EXACT_PREDECESSOR_METADATA')
    old = json.loads((previous/'registration.json').read_bytes())
    result = json.loads((previous/'result.json').read_bytes())
    costs = grant.carry_costs(old, result, now=time.time())
    actual = launch.inspect(c.UNIT+'-capture-2')
    launch.verify_profile(actual, old['source_zip_sha256'], control=previous, attempt=2)
    require(actual['Id'] == '2808f8a241ab06ec3f4efbc03712fc218cc1156ede776a188bbd1cb733fee376'
        and actual['State']['Status'] == 'exited' and not actual['State']['Running']
        and actual['State']['ExitCode'] == 1 and actual['State']['FinishedAt'],
        'V06_R_EXACT_ACTUAL_STOPPED_PREDECESSOR')
    first = json.loads((c.RUN/'registration.json').read_bytes())
    require(sha(c.RUN/'source.zip') == first['source_zip_sha256']
        and sha(previous/'source.zip') == old['source_zip_sha256']
        and sha(c.RUN/'plan.json') == old['plan_sha256']
        and c.digest(json.loads((c.RUN/'authority.json').read_bytes())) == old['authority_sha256']
        and facts['boot_id'] == old['boot_id']
        and c.RUN.stat().st_dev == old['output_device']
        and json.loads((c.RUN/'transport/budget.json').read_bytes()) == result['budget'],
        'V06_R_IMMUTABLE_SOURCE_PLAN_AUTHORITY_BOOT_BUDGET')
    proof = witness(c.RUN)
    require(proof['symbol'] == 'ETH-USD-260821' and proof['source_eof'] is False,
        'V06_R_EXACT_FAILED_CONTRACT_ONLY')
    return facts, old, result, costs, proof


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument('--check', action='store_true')
    modes.add_argument('--run-approved-recovery', action='store_true')
    args = parser.parse_args()
    facts, old, result, costs, proof = preflight()
    if args.check:
        print(json.dumps(dict(status='V06_R_METADATA_PREFLIGHT_PASS_NOT_STARTED',
            costs=costs, source_witness=proof, host=facts, checkpoint_hashes_checked=False)))
        return
    require(os.environ.get(grant.APPROVAL) == 'approved', 'V06_R_DISTINCT_OWNER_APPROVAL')
    packet = subprocess.check_output(['git', 'show',
        grant.PROPOSAL_COMMIT+':OKX_V06_EXECUTION_20261114.md'], timeout=20)
    require(hashlib.sha256(packet).hexdigest() == grant.PROPOSAL_SHA,
        'V06_R_PINNED_APPROVED_PROPOSAL')
    started_cpu = time.process_time()
    with (c.RUN/'capture-writer.lock').open('a+') as lease:
        fcntl.flock(lease, fcntl.LOCK_EX|fcntl.LOCK_NB)
        checkpoint = retained_checkpoint_check(c.RUN)
        body, pins = launch.sources(EXTRA)
        require(set(old['pins']) <= set(pins) and all(pins[name] == pin or name in CHANGED
            for name, pin in old['pins'].items()), 'V06_R_NO_UNRELATED_PREDECESSOR_SOURCE_CHANGE')
        output = io.StringIO()
        tested = unittest.TextTestRunner(stream=output).run(
            unittest.defaultTestLoader.loadTestsFromNames(TESTS))
        require(tested.wasSuccessful() and not tested.skipped
            and time.process_time()-started_cpu < 180, 'V06_R_MATCHING_TINY_FIXTURES_AND_PREP_CPU')
        require(launch.sources(EXTRA)[1] == pins, 'V06_R_SOURCE_UNCHANGED_AFTER_TEST')
        fresh, _, _, fresh_costs, fresh_proof = preflight()
        require(fresh_costs == costs and fresh_proof == proof, 'V06_R_PREFLIGHT_UNCHANGED')
        os.umask(0o027)
        CONTROL.mkdir(mode=0o750, exist_ok=False)
        def save(name, value):
            exclusive_file(CONTROL/name, json.dumps(value, sort_keys=True).encode())
        pin = hashlib.sha256(body).hexdigest()
        exclusive_file(CONTROL/'source.zip', body)
        reg = dict(old, **costs)
        reg.update(source_zip_sha256=pin, pins=pins, host_admission=fresh,
            source_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
            tests=dict(tests_run=tested.testsRun, skipped=0, output=output.getvalue(),
                full_legacy_suite_run=False), owner_reply='Duyệt nhé',
            approved_recovery_proposal_commit=grant.PROPOSAL_COMMIT)
        grant.validate_grant(reg)
        save('registration.json', reg)
        save('retained-checkpoint-check.json', checkpoint)
        save('retained-source-witness.json', proof)
        argv = launch.command(pin, control=CONTROL, name=NAME, attempt=3, settled_recovery=True)
        save('capture-start-3.json', dict(command=argv, at_epoch=time.time(),
            max_total_starts=3, no_further_retry=True, costs=costs))
    # Release our lease immediately before starting the worker, which takes the
    # same lease before any startup diagnostic or provider IO. No auto-retry.
    cid = subprocess.check_output(argv, text=True, timeout=30).strip()
    save('container.json', dict(container_id=cid))
    began = time.monotonic()
    while time.monotonic()-began < 50:
        actual = launch.inspect(cid)
        profile = launch.verify_profile(actual, pin, control=CONTROL, attempt=3, settled_recovery=True)
        if (CONTROL/'kernel.json').exists() and (CONTROL/'startup-diagnostic.json').exists():
            kernel = json.loads((CONTROL/'kernel.json').read_bytes())
            diagnostic = json.loads((CONTROL/'startup-diagnostic.json').read_bytes())
            require(kernel['status'] == 'ACTUAL_KERNEL_PROFILE_PASS'
                and diagnostic['status'] == 'ONE_PAGE_STARTUP_DIAGNOSTIC_PASS'
                and diagnostic['exact_parquet_readback'], 'V06_R_ACTUAL_STARTUP_PASS')
            require(actual['State']['Running'], 'V06_R_STARTUP_STOPPED_NO_FOURTH_START')
            save('host-profile.json', dict(profile, kernel=kernel, startup_diagnostic=diagnostic))
            save('host-admitted.json', dict(profile_pass=True, container_id=cid,
                registration_sha256=sha(CONTROL/'registration.json'), source_zip_sha256=pin))
            print(json.dumps(dict(status='V06_R_ADMITTED_PRIVATE_BACKGROUND', container_id=cid,
                reused=checkpoint, costs=costs, retained_gets=result['budget']['attempts'],
                deadline_epoch=c.DEADLINE, consumer_released=False)), flush=True)
            return
        require(actual['State']['Running'], 'V06_R_STARTUP_STOPPED_NO_FOURTH_START')
        time.sleep(1)
    raise TimeoutError('V06_R_HOST_ADMISSION_TIMEOUT_NO_GET')


if __name__ == '__main__':
    main()
