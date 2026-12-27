"""Verified Dec 1 audit and retained closeout receipts, before any new GO."""
import fcntl
import json
import os
import sqlite3
import stat
import time
from contextlib import closing
from pathlib import Path

from tools.okx_overnight import f4_daily_audit as audit, f4closeout28_control as closeout
from tools.okx_overnight import f4dated_control as io, f4reentry as a, f4r_context as c
from tools.okx_overnight import f_finish_budget as f

MODULE = 'tools/okx_overnight/f4reentry_control.py'
OLD = c.CONTROL / a.parent.ROOT_NAME
CONTROLLER = c.CONTROL / (a.parent.ROOT_NAME + '-controller')
PINNED = {
    'source.zip': '7a2051ea1f73e0b85f7ed94f47bc1e04e59ea4e509e3eb058afd2b8d63da33a0',
    'config.json': '0837af57acab0182606a44cd45b96a7329550e4393c44f5a07a1aba4909f1424',
    'result.json': 'fa2b96ba0ee6ece1ac07c08aac136fdca532c8d88b7fd1e4ef751adfcbe16d36',
}
FIRST_STOP = '46c595b9f27cd13595b63f50e7e58cafed9f26179f674871eaed1af2a822a38f'


def matching_preflight(current):
    """Exercise the matching guard's exact two inputs before any offline start."""
    from tools.okx_overnight.f4guard_measure import require_prep_hold

    previous = io.read(c.CONTROL/'f4-source-gap-recovery-20261120-v1/read-manifest.json')
    diff = a.bridge(previous, current)
    ledger = c.CONTROL/'budget.sqlite'
    with closing(sqlite3.connect(ledger.as_uri()+'?mode=ro', uri=True, timeout=0)) as db:
        db.execute('PRAGMA query_only=ON')
        require_prep_hold(db, policy=a, context_name=c.REENTRY_NAME)
    return diff


def locked_transition(*, bound=True):
    from tools.okx_overnight import f_finish_activation as activation
    manifest = activation.PHYSICAL / 'storage/_primus_metadata/release_manifest.json'
    with open(audit.MANIFEST_LOCK, 'rb', opener=lambda path, flags: os.open(path, flags | os.O_NOFOLLOW)) as lock:
        f.require(stat.S_ISREG(os.fstat(lock.fileno()).st_mode), 'F4REENTRY_ORIGINAL_MANIFEST_LOCK')
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        current = io.read(manifest)
        previous = a.baseline(current)
        source = Path(audit.AUDIT_PATH).resolve(strict=True)
        node = source.stat()
        f.require(stat.S_ISREG(node.st_mode) and node.st_nlink == 1
                  and not node.st_mode & 0o022 and node.st_size <= audit.AUDIT_CAP,
                  'F4REENTRY_PROTECTED_INDEPENDENT_AUDIT')
        raw = io.read(source)
        evidence = a.read_handoff(previous, current, raw, now_ms=int(time.time()*1000), bound=bound)
        if bound:
            f.require(matching_preflight(current) == evidence['diff'], 'F4REENTRY_MATCHING_BOOTSTRAP_PRECHECK')
        return previous, current, raw, evidence


def retained(*, check_docker=True):
    f.require(io.sha(io.read(CONTROLLER / 'STOP.json')) == a.STOP_PIN and
              io.sha(io.read(CONTROLLER / 'native_b-pre-GO-resource-STOP-retained.json')) == FIRST_STOP,
              'F4REENTRY_BOTH_STOP_RECEIPTS_UNCHANGED')
    paths = list(CONTROLLER.glob('*-wait-debit.json'))
    charges = [closeout.doc(path)['wait_seconds_upper'] for path in paths]
    f.require(all(type(v) is int and v >= 0 for v in charges) and sum(charges) == 228
              and a.parent.RETAINED_WAIT + sum(charges) == a.RETAINED_WAIT, 'F4REENTRY_ALL_WAIT_RETAINED')
    posts = {p.name: closeout.doc(p)['upper'] for p in OLD.glob('action-*-intent.json')}
    f.require(set(posts) == {'action-freeze_a-intent.json', 'action-native_a-intent.json',
                            'action-freeze_b-intent.json'}, 'F4REENTRY_OLD_ONLY_THREE_PREP_ACTIONS')
    upper = {k: sum(v[k] for v in posts.values()) for k in ('cpu_millis', 'read_bytes', 'output_bytes')}
    f.require(upper == dict(cpu_millis=435000, read_bytes=2415919104, output_bytes=176160768),
              'F4REENTRY_RETAIN_ALL_POSTED_PREP_CHARGES')
    f.require(not (OLD / 'native-145-1g/native-start-intent.json').exists()
              and not (OLD / 'commission-intent.json').exists(), 'F4REENTRY_NO_PREVIOUS_SECOND_PROFILE_OR_COMMISSION')
    native = OLD / 'native-144-2g'
    for name, pin in PINNED.items():
        f.require(io.sha(io.read(native / name)) == pin, 'F4REENTRY_RETAINED_NATIVE_' + name)
    result = closeout.doc(native / 'result.json')
    f.require(result['status'] == 'PASS' and result['failure'] is None
              and result['provider_requests'] == 0, 'F4REENTRY_RETAINED_ACTUAL_OFFLINE_PASS')
    if check_docker:
        f.digest(result['container_id'])
        actual = json.loads(io.call(['sudo', '-n', 'docker', 'inspect', result['container_id']]))[0]
        state = actual['State']
        f.require(actual['Id'] == result['container_id'] and state['Status'] == 'exited' and
                  state['Pid'] == state['ExitCode'] == actual['RestartCount'] == 0 and
                  not state['OOMKilled'], 'F4REENTRY_RETAINED_NATIVE_TERMINAL')
    return dict(stopped_sha256=a.STOP_PIN, first_stop_sha256=FIRST_STOP, retained_wait_seconds=a.RETAINED_WAIT,
                retained_native=PINNED, retained_prep=upper, old_native_provider_requests=0,
                old_market_started=False, native_145_started=False, retained_only_not_new_qualification=True)


def begin():
    closeout.begin(policy=a, retained_check=retained, transition=locked_transition, module=MODULE)
