"""HOST-only resource admission; never part of the 552-member worker ZIP.

One supplementary wait, not a native/market retry or a numerical work grant.
Original authority, first memory epoch, reservation rows and receipts persist.
"""
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

DOC = 'OKX_F4_RESOURCE_WAIT_SUPPLEMENT_PROPOSAL_20261126.md'
CARD = '783174cd445a6a2458cb400d840a71e9c7803b72a0aa0bf6117965eeecad1de9'
MODULE = 'tools/f4_resource_wait_20261126.py'
TEST = 'tests/test_f4_resource_wait_20261126.py'
TABLE = 'f4_resource_wait_supplement_20261126'
AUTHORITY = '7fa8196676aab7cef0771ff4d303441c8a04fe21d2afa959c460513060891749'
ZIP = '9a241c4adcbab3d03f5549ffc4089b120261d1df5b6f9b2b3c27763d65a35c3f'
CONFIG = '0cdbb9063cbfe7bf1a56b8ee9c0e86fcef15f24da3e5aa3f2755195f6af20ca6'
IDS = 'e92a8c118521e846157779cb37a796ac03cbd4a43060903ca26f4b003d694814'
PREP_END, WALL, WAIT_CAP, OLD_WAIT, RAM_WALL = 1795708800, 10800, 3600, 1792, 900
GIB = 1024**3
REPO = Path('/srv/primus/src/historical-market-data')


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(raw): return hashlib.sha256(raw).hexdigest()


def read(path, cap=4*1024**2):
    with Path(path).open('rb') as stream:
        raw = stream.read(cap+1)
    require(len(raw) <= cap, 'WAIT_BOUNDED_METADATA')
    return raw


def doc(path): return json.loads(read(path))


def remaining(charges):
    require(type(charges) is list and all(type(x) is int and x >= 0 for x in charges),
            'WAIT_EXACT_NONNEGATIVE_UPPERS')
    value = WAIT_CAP - OLD_WAIT - sum(charges)
    require(value >= 0, 'WAIT_CUMULATIVE_CAP')
    return value


def clock(now):
    require(type(now) in (int, float) and math.isfinite(now) and now + WALL < PREP_END,
            'WAIT_FULL_REMAINDER_INSIDE_SAME_FIXED_PREP_END')


def samples(previous, now, available):
    require(type(now) in (int, float) and math.isfinite(now)
            and type(available) is int and available >= 0, 'WAIT_REAL_KERNEL_SAMPLE')
    require(not previous or now > previous[-1]['epoch'], 'WAIT_MONOTONIC_SAMPLE_CLOCK')
    if available < 8*GIB:
        return []
    if previous and now-previous[-1]['epoch'] < 15:
        return previous
    return (previous + [dict(epoch=now, bytes=available)])[-3:]


def fresh(values, now):
    return (type(values) is list and len(values) == 3
            and all(type(x) is dict and set(x) == {'epoch', 'bytes'}
                    and type(x['bytes']) is int and x['bytes'] >= 8*GIB
                    and type(x['epoch']) in (int, float) and math.isfinite(x['epoch']) for x in values)
            and all(values[i+1]['epoch']-values[i]['epoch'] >= 15 for i in range(2))
            and 0 <= now-values[-1]['epoch'] <= 60)


def policy():
    from tools.okx_overnight import f4fastpath as a, f4r_context as c
    require(a.selected() and os.getuid() == os.geteuid() == 1000
            and os.environ.get('PRIMUS_HMD_F4_RESOURCE_WAIT_APPROVED') == 'approved', 'WAIT_EXPLICIT_OWNER')
    return a, c.context()['root']


def committed():
    require(sha(read(REPO/DOC)) == CARD, 'WAIT_IMMUTABLE_APPROVED_CARD')
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=REPO, timeout=10).decode().strip()
    for name in (DOC, MODULE, TEST):
        require(subprocess.check_output(['git', 'show', head+':'+name], cwd=REPO, timeout=10)
                == read(REPO/name), 'WAIT_COMMITTED_HOST_ONLY_SOURCE')
    return head


def pins(root):
    require(sha(read(root/'native-128-2g/config.json')) == CONFIG
            and sha(read(root/'native-128-2g/source.zip')) == ZIP, 'WAIT_EXACT_UNUSED_NATIVE128_PINS')
    config = doc(root/'native-128-2g/config.json')
    from tools.okx_overnight.f_finish_budget import encoded
    require(len(config['source_sha256']) == 552 and config['params']['expected_tests'] == 1665
            and sha(encoded(config['params']['expected_test_ids'])) == IDS
            and MODULE not in config['source_sha256'] and TEST not in config['source_sha256'],
            'WAIT_FROZEN_SUITE_UNCHANGED_HOST_ADAPTER_EXCLUDED')


@contextmanager
def records():
    from tools.okx_overnight import f4commission_control as ctl, f4r_stop, n04_budget as daily
    db = ctl.original_db()
    try:
        with daily.DailyLedger(ctl.SHARED/'ledger.sqlite', binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY, now_ms=ctl.now()) as shared:
            yield db, shared
    finally:
        db.close()


def unchanged_rows(db):
    from tools.okx_overnight.f_finish_budget import encoded
    return sha(encoded(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()))


def paired_authority(a, primary, shared, *, now_ms):
    # Financial ancestry is authenticated ONLY in its original financial DB.
    # The shared ledger intentionally mirrors the exact fastpath record, not
    # every financial predecessor table (same contract as fastpath.begin).
    body, pin = a.pending(primary, now_ms=now_ms)
    require(pin == AUTHORITY and a.parent._record(shared, a.TABLE) == (body, pin),
            'WAIT_SAME_BOTH_AUTHORITIES')
    return body, pin


def activate():
    from tools.okx_overnight import f_finish_budget as f
    from tools.okx_overnight.f4r_authority import immutable_record
    from tools.okx_overnight.authority import exclusive_json
    a, root = policy(); clock(time.time()); head = committed(); pins(root)
    folder = root/'resource-wait-supplement'
    require(not folder.exists() and not (root/'STOP.json').exists()
            and not (root/'action-native_a-intent.json').exists(), 'WAIT_ONE_UNUSED_ADMISSION_NO_NATIVE')
    retained = doc(root/'resource-admission-retained.json')
    require(retained['ordinary_slot_and_memory_wait_charged_upper_seconds'] == OLD_WAIT
            and retained['provider_requests'] == retained['native_starts'] == retained['market_starts'] == 0,
            'WAIT_EXACT_OLD_DEBIT_NO_RESET')
    first_raw = read(root/'memory-wait-first.json')
    first = json.loads(first_raw)
    with records() as (db, shared):
        body, pin = paired_authority(a, db, shared.db, now_ms=int(time.time()*1000))
        shared_state = shared.report(now_ms=int(time.time()*1000))
        require(shared_state['pending_reservations'] == 0 and shared_state['stop_reason'] is None,
                'WAIT_SHARED_QUIESCENT')
        before = [unchanged_rows(target) for target in (db, shared.db)]
        value = dict(schema='HMD_F4_HOST_RESOURCE_WAIT_SUPPLEMENT_V1', proposal_sha256=CARD,
            owner_approval='Duyệt hết nhé', authority_sha256=AUTHORITY, source_zip_sha256=ZIP,
            source_commit=head, host_source_sha256=sha(read(REPO/MODULE)),
            source_test_sha256=sha(read(REPO/TEST)), retained_admission_sha256=sha(read(root/'resource-admission-retained.json')),
            first_memory_epoch=first['epoch'], first_memory_sha256=sha(first_raw),
            old_wait_charged_seconds=OLD_WAIT, total_wait_cap_seconds=WAIT_CAP,
            remaining_wait_upper_seconds=remaining([]), qualification_wall_upper_seconds=WALL,
            one_idle_ram_attempt_wall_seconds=RAM_WALL, prep_end_epoch=PREP_END,
            original_hard_end_epoch=a.DEADLINE, new_work_grants=0, reservation_rows_sha256=before,
            retained_pre_activation_bootstrap_unit='primus-hmd-f4-resource-wait-20261126.service',
            retained_pre_activation_bootstrap_cpu_nanoseconds=615652000,
            prior_supplementary_ram_attempts=0,
            activated_epoch=time.time())
        folder.mkdir(mode=0o700)
        exclusive_json(folder/'activation-intent.json', value)
        hashes = []
        for target in (db, shared.db):
            with f.transaction(target):
                hashes.append(immutable_record(target, TABLE, value))
        require(hashes[0] == hashes[1] and before == [unchanged_rows(x) for x in (db, shared.db)],
                'WAIT_APPEND_ONLY_BOTH_NO_RESERVATION_CHANGE')
        exclusive_json(folder/'authority.json', dict(authority=value, sha256=hashes[0]))
    return folder


def authenticated():
    a, root = policy(); folder = root/'resource-wait-supplement'
    receipt = doc(folder/'authority.json'); value = receipt['authority']
    require(value['proposal_sha256'] == CARD and value['authority_sha256'] == AUTHORITY
            and value['total_wait_cap_seconds'] == WAIT_CAP and value['old_wait_charged_seconds'] == OLD_WAIT
            and value['qualification_wall_upper_seconds'] == WALL and value['new_work_grants'] == 0,
            'WAIT_EXACT_APPROVED_SUPPLEMENT')
    from tools.okx_overnight.f_finish_budget import encoded
    require(sha(encoded(value)) == receipt['sha256'] and sha(read(REPO/MODULE)) == value['host_source_sha256']
            and sha(read(root/'memory-wait-first.json')) == value['first_memory_sha256'],
            'WAIT_SOURCE_AND_OLD_ORIGIN_UNCHANGED')
    with records() as (db, shared):
        for target in (db, shared.db):
            require(a.parent._record(target, TABLE) == (value, receipt['sha256']), 'WAIT_BOTH_EXACT_WITNESSES')
        a.pending(db, now_ms=int(time.time()*1000))
        require(value['reservation_rows_sha256'] == [unchanged_rows(x) for x in (db, shared.db)],
                'WAIT_ALL_OLD_AND_NEW_FINANCIAL_ROWS_UNCHANGED')
    return a, root, folder


def available():
    return next(int(line.split()[1])*1024 for line in Path('/proc/meminfo').read_text().splitlines()
                if line.startswith('MemAvailable:'))


class Wait:
    def __init__(self, folder): self.folder = folder

    def charges(self):
        return [doc(path)['wait_seconds_upper'] for path in sorted(self.folder.glob('wait-*.json'))]

    def debit(self, seconds, reason):
        from tools.okx_overnight.authority import exclusive_json
        upper = math.ceil(seconds); old = self.charges()
        remaining(old + [upper])
        exclusive_json(self.folder/('wait-%04d.json' % len(old)), dict(wait_seconds_upper=upper,
            reason=reason, old_charged_seconds=OLD_WAIT, epoch=time.time()))

    def sleep(self, seconds, reason):
        clock(time.time()); self.debit(seconds, reason); time.sleep(seconds)


def child(name, ticket):
    from tools.okx_overnight.n02_tests import normal_slot
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.authority import exclusive_json
    normal_slot()
    a, root = policy(); folder = root/'resource-wait-supplement'
    # Mark command entry immediately after actual normal-slot verification;
    # even a later preflight failure consumes this action, never a busy retry.
    exclusive_json(folder/('admitted-'+name+'.json'), dict(epoch=time.time(), normal_slot=True))
    enforce()
    a, root, folder = authenticated(); clock(time.time()); pins(root)
    require(name in ('native_a', 'freeze_b', 'native_b', 'finite', 'ongoing', 'create'), 'WAIT_EXACT_CHILD')
    require(type(ticket) is str and ticket.isascii() and ticket.isdecimal()
            and len(ticket) == 4, 'WAIT_EXPLICIT_IMMUTABLE_TICKET')
    if name.startswith('native_'):
        values = doc(folder/('ready-'+name+'-'+ticket+'.json'))['samples']
        require(fresh(values, time.time()) and available() >= 8*GIB, 'WAIT_FRESH_RAM_AT_REAL_SLOT')
        original = doc(root/'memory-wait-first.json')['epoch']
        exclusive_json(root/('memory-'+name+'.json'), dict(native=name, samples=values,
            first_wait_epoch=original, end_epoch=doc(folder/'attempt-intent.json')['ram_end_epoch'],
            no_idle_slot=True, supplementary_authority_sha256=doc(folder/'authority.json')['sha256']))
    from tools.okx_overnight.f4rewindow_control import run
    run(name)


def run_action(name, waiter, values):
    from tools.okx_overnight.authority import exclusive_json
    a, root, folder = authenticated()
    require(not (folder/('admitted-'+name+'.json')).exists(), 'WAIT_NO_RETRY_ADMITTED_ACTION')
    require(remaining(waiter.charges()) >= 30, 'WAIT_FULL_LAUNCHER_ADMISSION_UPPER_FITS')
    ticket = '%04d' % len(waiter.charges())
    if name.startswith('native_'):
        require(fresh(values, time.time()), 'WAIT_ONLY_FRESH_REAL_RAM_TICKET')
        exclusive_json(folder/('ready-'+name+'-'+ticket+'.json'), dict(samples=values, epoch=time.time()))
    started = time.monotonic()
    with (folder/('launcher-'+name+'-%04d.log' % len(waiter.charges()))).open('xb') as log:
        process = subprocess.Popen(['/usr/local/bin/primus-build', '--', '/usr/bin/python3', '-B',
            '-m', 'tools.f4_resource_wait_20261126', 'child', name, ticket], cwd=REPO,
            stdout=log, stderr=subprocess.STDOUT)
        admitted = folder/('admitted-'+name+'.json')
        while process.poll() is None and not admitted.exists():
            if time.monotonic()-started >= 30:
                # Only our still-unadmitted launcher is terminable here.
                # Never terminate an admitted worker with the idle clock.
                if not admitted.exists():
                    process.terminate(); process.wait(timeout=5)
                waiter.debit(30, 'ordinary-launcher-admission-timeout-'+name)
                raise ValueError('WAIT_NORMAL_LAUNCHER_ADMISSION_TIMEOUT')
            time.sleep(.1)
        waiter.debit(time.monotonic()-started, 'ordinary-launcher-admission-'+name)
        if not admitted.exists():
            code = process.wait(timeout=5)
            require(code == 75, 'WAIT_PRE_ADMISSION_FAILURE_NO_RETRY')
            return False
        # Once the ordinary slot admits real work, its original watchdogs apply.
        # Never put an idle timeout around an active native or matching worker.
        code = process.wait()
    exclusive_json(folder/('completed-'+name+'.json'), dict(exit_code=code, epoch=time.time()))
    require(code == 0 and doc(root/('action-'+name+'-result.json'))['status'] == 'PASS',
            'WAIT_ACTUAL_ACTION_FAILED_RETAIN_NO_RETRY')
    return True


def drive():
    from tools.okx_overnight.a1_meter import own_cgroup
    from tools.okx_overnight.authority import exclusive_json
    cg = own_cgroup()
    require('primus-build-' not in str(cg) and (cg/'cpu.max').read_text().strip() == '25000 100000'
            and (cg/'memory.max').read_text().strip() == str(512*1024**2)
            and (cg/'memory.swap.max').read_text().strip() == '0', 'WAIT_ACTUAL_IDLE_PROFILE')
    # The parent retains its 29s soft stop, but the allowed hard ceiling must
    # survive exec into already-approved native/matching resource watchdogs.
    resource.setrlimit(resource.RLIMIT_CPU, (29, 6000))
    folder = activate(); a, root, _ = authenticated(); waiter = Wait(folder)
    first = time.time(); ram_end = min(first + RAM_WALL, PREP_END-WALL)
    exclusive_json(folder/'attempt-intent.json', dict(epoch=first, ram_end_epoch=ram_end,
        max_idle_ram_attempts=1, max_total_wait_seconds=WAIT_CAP, provider_requests=0))
    try:
        for name in ('native_a', 'freeze_b', 'native_b', 'finite', 'ongoing', 'create'):
            values = []
            while True:
                authenticated(); clock(time.time())
                if name == 'native_b':
                    cfg = sha(read(root/'native-129-1g/config.json'))
                    journal = subprocess.check_output(['git', 'show', 'HEAD:'+a.EXECUTION_DOC], cwd=REPO, timeout=10)
                    if cfg.encode() not in journal:
                        require(time.time() < ram_end, 'WAIT_ONE_RAM_ATTEMPT_FIXED_END')
                        waiter.sleep(15, 'separate-native129-config-pin-commit'); continue
                if name.startswith('native_'):
                    require(time.time() < ram_end, 'WAIT_ONE_RAM_ATTEMPT_FIXED_END')
                    values = samples(values, time.time(), available())
                    if not fresh(values, time.time()):
                        waiter.sleep(15, 'fresh-three-kernel-ram-samples-'+name); continue
                if run_action(name, waiter, values): break
                waiter.sleep(15, 'ordinary-slot-busy-no-work-started')
        exclusive_json(folder/'qualification-result.json', dict(status='ACTUAL_OFFLINE_CHAIN_PASS_READY_HOST_COMMISSION',
            epoch=time.time(), total_wait_charged_upper_seconds=OLD_WAIT+sum(waiter.charges()),
            remaining_wait_upper_seconds=remaining(waiter.charges()), provider_requests=0))
        print(json.dumps(doc(folder/'qualification-result.json')), flush=True)
    except BaseException as error:
        exclusive_json(folder/'STOP.json', dict(status='STOP_RETAINED_NO_AUTOMATIC_RETRY',
            error_type=type(error).__name__, message=str(error)[:2048], epoch=time.time(),
            total_wait_charged_upper_seconds=OLD_WAIT+sum(waiter.charges())))
        raise


if __name__ == '__main__':
    if sys.argv[1:] == ['drive']: drive()
    elif len(sys.argv) == 4 and sys.argv[1] == 'child': child(sys.argv[2], sys.argv[3])
    else: raise ValueError('WAIT_EXACT_HOST_ONLY_COMMAND')
