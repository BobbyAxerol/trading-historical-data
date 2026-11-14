"""Exactly one V06 technical retry; reuse all data, clock and cumulative costs."""
import argparse
import hashlib
import io
import json
import math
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
from tools import okx_v06_contract as c
from tools import run_okx_venue_v06_20261114 as launch

APPROVAL = 'PRIMUS_HMD_OKX_V06_CORRECTIVE_RETRY_APPROVED'
CONTROL = c.RUN/'attempt-2'
NAME = c.UNIT+'-capture-2'
ALLOW_CHANGED = {'collectors/okx/venue_full_capture.py',
    'tools/okx_v06_worker.py', 'tools/run_okx_venue_v06_20261114.py',
    'tests/test_okx_venue_full_capture.py', 'tests/test_okx_v06_worker.py'}
EXTRA = ['tools/retry_okx_v06_20261114.py', 'tests/test_okx_v06_retry.py']


def retained_checkpoint_check(root):
    """Small stopped-checkpoint SHA probe, not acceptance or a lake audit."""
    used, pages, rows = 0, 0, 0
    for kind in ('minute', 'metrics'):
        base = Path(root)/'capture'/kind
        path = base/'journal.sqlite'
        require(path.is_file() and not path.is_symlink()
            and not path.with_name('journal.sqlite-wal').exists(),
            'V06_RETRY_CLEAN_CHECKPOINTED_SQLITE_REQUIRED')
        used += path.stat().st_size*2
        require(used <= 48*c.MIB, 'V06_RETRY_SMALL_CHECKPOINT_READ_CAP')
        with sqlite3.connect('file:'+str(path)+'?mode=ro&immutable=1', uri=True) as db:
            require(db.execute('PRAGMA quick_check').fetchall() == [('ok',)],
                'V06_RETRY_CHECKPOINT_SQLITE_QUICK_CHECK')
            for raw_path, raw_sha, part_path, part_sha, written in db.execute(
                    'SELECT raw_path,raw_sha,part_path,part_sha,written FROM pages'):
                pages += 1; rows += written
                require(pages <= 1000, 'V06_RETRY_SMALL_RETAINED_PAGE_CAP')
                for name, pin in ((raw_path,raw_sha), (part_path,part_sha)):
                    if name is None:
                        require(pin is None, 'V06_RETRY_NULL_PART_CONSISTENCY')
                        continue
                    require(isinstance(name,str) and re.fullmatch(
                        r'[a-f0-9]{64}/page-[0-9]{6}\.(json|parquet)',name),
                        'V06_RETRY_RETAINED_RELATIVE_PATH')
                    member = base/name
                    require(not member.is_symlink() and member.resolve() == member.absolute()
                        and member.is_file(), 'V06_RETRY_RETAINED_PHYSICAL_MEMBER')
                    used += member.stat().st_size
                    require(used <= 48*c.MIB and sha(member) == pin,
                        'V06_RETRY_RETAINED_HASH_AND_READ_CAP')
    return dict(status='SMALL_STOPPED_CHECKPOINT_HASHES_PASS', pages=pages,
        retained_written_rows=rows, read_bytes_upper_bound=used,
        full_acceptance=False)


def carry_costs(reg, result, *, now):
    """The narrowly identified scheduling bug, never data/schema/quota failure."""
    require(reg['caps'] == c.CAPS and reg['capture_start_number'] == 1
        and reg['max_capture_starts'] == 2 and reg['deadline_epoch'] == c.DEADLINE
        and reg['started_epoch'] == c.STARTED and now < c.DEADLINE-120,
        'V06_ONE_CORRECTIVE_RETRY_SAME_DEADLINE_CAPS')
    require(result['failure'] == dict(type='ValueError', code='sleep length must be non-negative')
        and result['status'] == 'V06_STOPPED_RETAIN_ALL_NOT_RELEASED'
        and result['source_zip_sha256'] == reg['source_zip_sha256']
        and result['plan_sha256'] == reg['plan_sha256']
        and result['authority_sha256'] == reg['authority_sha256']
        and result['deadline_epoch'] == reg['deadline_epoch']
        and result['canonical_writes'] == result['raw_deleted'] == 0
        and result['consumer_released'] is False, 'V06_ALLOWLISTED_CLEAN_TECHNICAL_FAILURE')
    budget = result['budget']
    require(budget['pending'] is None and budget['delivery'] is None
        and budget['reserved_bytes'] == 0 and budget['authority_sha256'] == reg['authority_sha256'],
        'V06_NO_UNKNOWN_REQUEST_RESET')
    observed = result['final_observed_resources']
    cpu = max(observed['kernel_cpu_seconds'], observed['process_cpu_seconds'])
    reads = observed['process_io']['rchar']
    require(math.isfinite(cpu) and 0 <= cpu < c.CAPS['cpu_seconds']-1000
        and type(reads) is int and 0 <= reads < c.CAPS['read_bytes']-c.GIB,
        'V06_RETRY_ACTUAL_PRIOR_COSTS_REQUIRED')
    return dict(capture_start_number=2,
        prior_attempt_cpu_debit=math.ceil(cpu), prior_attempt_read_debit=reads,
        prep_cpu_debit=reg['prep_cpu_debit']+60,
        prep_read_debit=reg['prep_read_debit']+64*c.MIB,
        retry_of_source_zip_sha256=reg['source_zip_sha256'])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-approved-retry', required=True, action='store_true')
    parser.parse_args()
    facts = launch.host()
    require(os.environ.get(APPROVAL) == 'approved' and not CONTROL.exists(),
        'V06_APPROVED_ONE_USE_RETRY_ONLY')
    old = json.loads((c.RUN/'registration.json').read_bytes())
    result = json.loads((c.RUN/'result.json').read_bytes())
    costs = carry_costs(old, result, now=time.time())
    actual = launch.inspect(c.NAME)
    launch.verify_profile(actual, old['source_zip_sha256'])
    require(actual['State']['Status'] == 'exited' and not actual['State']['Running']
        and actual['State']['ExitCode'] == 1 and actual['State']['FinishedAt'],
        'V06_FIRST_WORKER_MUST_BE_ACTUALLY_STOPPED')
    require(sha(c.RUN/'source.zip') == old['source_zip_sha256']
        and sha(c.RUN/'plan.json') == old['plan_sha256']
        and c.digest(json.loads((c.RUN/'authority.json').read_bytes())) == old['authority_sha256']
        and facts['boot_id'] == old['boot_id']
        and json.loads((c.RUN/'transport/budget.json').read_bytes()) == result['budget'],
        'V06_SAME_AUTHORITY_PLAN_CHECKPOINT_BUDGET')
    checkpoint = retained_checkpoint_check(c.RUN)
    body, pins = launch.sources(EXTRA)
    require(set(old['pins']) <= set(pins) and set(pins)-set(old['pins']) <= set(EXTRA)
        and all(pins[name] == pin or name in ALLOW_CHANGED for name, pin in old['pins'].items()),
        'V06_RETRY_NO_UNRELATED_SOURCE_OR_PLAN_CHANGE')
    output = io.StringIO()
    before = time.process_time()
    tested = unittest.TextTestRunner(stream=output).run(
        unittest.defaultTestLoader.loadTestsFromNames(launch.TINY_TESTS+['tests.test_okx_v06_retry']))
    require(tested.wasSuccessful() and not tested.skipped and time.process_time()-before < 10,
        'V06_RETRY_MATCHING_TINY_FIXTURES_PASS')
    require(launch.sources(EXTRA)[1] == pins, 'V06_RETRY_SOURCE_UNCHANGED_AFTER_TEST')
    os.umask(0o027)
    CONTROL.mkdir(mode=0o750, exist_ok=False)
    def save(name, value):
        exclusive_file(CONTROL/name, json.dumps(value, sort_keys=True).encode())
    pin = hashlib.sha256(body).hexdigest()
    exclusive_file(CONTROL/'source.zip', body)
    tests = dict(tests_run=tested.testsRun, skipped=0, output=output.getvalue(),
        full_legacy_suite_run=False)
    reg = dict(old, **costs)
    reg.update(source_zip_sha256=pin, pins=pins, tests=tests,
        source_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
        host_admission=facts, first_result_sha256=sha(c.RUN/'result.json'),
        first_registration_sha256=sha(c.RUN/'registration.json'),
        retained_transport_budget_sha256=sha(c.RUN/'transport/budget.json'))
    save('registration.json', reg)
    save('retained-checkpoint-check.json', checkpoint)
    argv = launch.command(pin, control=CONTROL, name=NAME, attempt=2)
    save('capture-start-2.json', dict(command=argv, at_epoch=time.time(),
        max_total_starts=2, no_further_retry=True, costs=costs))
    cid = subprocess.check_output(argv, text=True, timeout=30).strip()
    save('container.json', dict(container_id=cid))
    began = time.monotonic()
    while time.monotonic()-began < 50:
        actual = launch.inspect(cid)
        profile = launch.verify_profile(actual, pin, control=CONTROL, attempt=2)
        if (CONTROL/'kernel.json').exists() and (CONTROL/'startup-diagnostic.json').exists():
            kernel = json.loads((CONTROL/'kernel.json').read_bytes())
            diagnostic = json.loads((CONTROL/'startup-diagnostic.json').read_bytes())
            require(kernel['status'] == 'ACTUAL_KERNEL_PROFILE_PASS'
                and diagnostic['status'] == 'ONE_PAGE_STARTUP_DIAGNOSTIC_PASS'
                and diagnostic['exact_parquet_readback'], 'V06_RETRY_ACTUAL_STARTUP_PASS')
            save('host-profile.json', dict(profile, kernel=kernel, startup_diagnostic=diagnostic))
            save('host-admitted.json', dict(profile_pass=True, container_id=cid,
                registration_sha256=sha(CONTROL/'registration.json'), source_zip_sha256=pin))
            print(json.dumps(dict(status='V06_CORRECTIVE_RETRY_ADMITTED_SAME_CHECKPOINT',
                container_id=cid, control=str(CONTROL), retained_gets=result['budget']['attempts'],
                deadline_epoch=reg['deadline_epoch'], costs=costs, consumer_released=False)), flush=True)
            return
        require(actual['State']['Running'], 'V06_RETRY_STARTUP_STOPPED_NO_THIRD_START')
        time.sleep(1)
    raise TimeoutError('V06_RETRY_HOST_ADMISSION_TIMEOUT_NO_GET')


if __name__ == '__main__':
    main()
