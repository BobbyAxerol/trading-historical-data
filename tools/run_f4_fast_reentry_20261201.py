"""One fixed production chain; called by a one-shot systemd calendar unit.

An unadmitted slot/RAM deferral carries its measured wait and may still
proceed. An admitted action never retries. It does not hold the ordinary
slot while binding configuration, waiting, or issuing local pin commits.
"""
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from tools import f4_cpu_chain_20261126 as chain
from tools.okx_overnight import f4reentry as a, f4reentry_control as verify
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes

MODULE = 'tools/run_f4_fast_reentry_20261201.py'
UNIT = 'primus-hmd-okx-f4-reentry-dispatch-20261201.service'
BRANCH = 'feat/option-ingestion'
PIN = 'tools/okx_overnight/f4reentry_audit_pin.py'
RENEWAL = 'configs/okx_f4_fast_reentry_host_renewal_20261201.json'
GENERATED = (PIN, a.EXECUTION_DOC, RENEWAL)


def git(*args):
    return subprocess.check_output(['git', *args], cwd=chain.REPO, timeout=20)


def aligned():
    f.require(git('symbolic-ref', '--short', 'HEAD').decode().strip() == BRANCH,
              'F4REENTRY_EXACT_PROJECT_BRANCH')


def generated_commit(changes, *, message):
    f.require(set(changes) <= set(GENERATED) and changes, 'F4REENTRY_EXACT_GENERATED_PATHS')
    aligned()
    for name, raw in changes.items():
        path = chain.REPO/name
        f.require(type(raw) is bytes and 0 < len(raw) <= 65536 and path.resolve() == path
                  and not git('status', '--porcelain', '--', name).strip(), 'F4REENTRY_CLEAN_GENERATED_PATH')
        if not path.exists():
            exclusive_bytes(path, raw)
        else:
            f.require(name == a.EXECUTION_DOC and git('show', 'HEAD:'+name) == path.read_bytes(),
                      'F4REENTRY_ONLY_APPEND_COMMITTED_EXECUTION_DOC')
            start = path.read_bytes()
            f.require(raw.startswith(start) and raw != start, 'F4REENTRY_EXECUTION_APPEND_ONLY')
            fd, temporary = tempfile.mkstemp(dir=path.parent, prefix='.f4-reentry-doc-')
            temporary = Path(temporary)
            try:
                with os.fdopen(fd, 'wb') as stream:
                    stream.write(raw)
                    os.fchmod(stream.fileno(), 0o644)
                    stream.flush()
                    os.fsync(stream.fileno())
                f.require(path.read_bytes() == start, 'F4REENTRY_EXECUTION_DOC_CAS')
                os.replace(temporary, path)
            finally:
                if temporary.exists():
                    temporary.unlink()
    git('add', '--', *changes)
    git('diff', '--cached', '--check', '--', *changes)
    git('commit', '--only', '-m', message, '--', *changes)
    f.require(all(git('show', 'HEAD:'+k) == v for k, v in changes.items()), 'F4REENTRY_SEPARATE_PINS_COMMITTED')


def bind_initial_pin():
    _, current, source, result = verify.locked_transition(bound=False)
    pin, audit_pin = chain.sha(current), chain.sha(source)
    f.digest(pin); f.digest(audit_pin)
    f.require(result['source_audit_status'] == 'pass' and result['source_audit_sha256'] == audit_pin,
              'F4REENTRY_VERIFIED_INDEPENDENT_AUDIT_PIN')
    generated_commit({PIN: (
        '"""Generated F4 read-only pin from the verified Dec 1 audit."""\n'
        f'MANIFEST = {pin!r}\nAUDIT = {audit_pin!r}\n').encode()},
        message='ops(okx): pin independently verified Dec 1 F4 read snapshot')
    return pin, audit_pin


def child(*args, timeout=30):
    return subprocess.run([chain.PYTHON, '-B', *args], cwd=chain.REPO, check=False, timeout=timeout)


def action(name):
    wait_num = 0
    market = name == 'commission'
    while True:
        a.clock(time.time(), initial=name=='begin' and not chain.ROOT.exists())
        remaining = (a.DEADLINE if market else a.PREP_END) - time.time()
        f.require(remaining > 0, 'F4REENTRY_ACTION_CLOCK')
        result = child('-m', 'tools.f4_cpu_chain_20261126', 'closeout', name, timeout=remaining)
        if result.returncode == 0:
            return
        if result.returncode != 75:
            raise RuntimeError(f'F4REENTRY_{name}_FAILED_NO_RETRY_{result.returncode}')
        # Refusal/slot races can only repeat before action, Docker, or GO.
        f.require(not (chain.FOLDER/(name+'-entry.json')).exists() and
                  not (chain.FOLDER/(name+'-queue-result.json')).exists() and
                  not (chain.FOLDER/'STOP.json').exists(), 'F4REENTRY_PREFLIGHT_ONLY_DEFER')
        seconds = min(10, chain.wait_remaining(chain.charges())-1)
        f.require(seconds > 0, 'F4REENTRY_PRE_GO_CUMULATIVE_WAIT_EXHAUSTED')
        current = time.monotonic()
        time.sleep(seconds)
        wait_num += 1
        chain.put(chain.FOLDER/f'{name}-dispatcher-{wait_num}-wait-debit.json',
                  dict(wait_seconds_upper=math.ceil(time.monotonic()-current), go=False, epoch=time.time()))
        chain.wait_remaining(chain.charges())


def record_profile(slot, pin, audit_pin):
    index = 0 if slot=='a' else 1
    name = ('native-146-2g', 'native-147-1g')[index]
    folder = chain.ROOT/name
    raw = chain.read(folder/'config.json')
    cfg = json.loads(raw)
    zip_pin = chain.sha(chain.read(folder/'source.zip'))
    ids_pin = cfg['params']['expected_test_ids_sha256']
    f.digest(zip_pin); f.digest(ids_pin)
    f.require(zip_pin == cfg['source_zip_sha256'] and len(cfg['params']['expected_test_ids']) >= 1792,
              'F4REENTRY_EXACT_FROZEN_PROFILE_AND_RETAINED_INVENTORY')
    fields = (f'\n## Frozen {name}\n\n- Config SHA256: `{chain.sha(raw)}`.\n'
              f'- ZIP SHA256: `{zip_pin}`.\n- Test IDs SHA256: `{ids_pin}`.\n'
              f'- Test inventory: {len(cfg["params"]["expected_test_ids"])}.\n'
              '- Freeze is not evidence of an actual container PASS.\n').encode()
    if slot=='a':
        text = (f'# F4 re-entry execution — 1 December 2026 UTC\n\n'
                f'Approved card: [F4 fast re-entry]({a.DOC}).\n'
                f'Read pin: `{pin}`; independent audit: `{audit_pin}`.\n').encode()
        generated_commit({a.EXECUTION_DOC: text+fields}, message='docs(okx): seal F4 native 146 source and config')
    else:
        first = chain.doc(chain.ROOT/'native-146-2g/config.json')
        f.require(first['source_zip_sha256'] == zip_pin and
                  first['params']['expected_test_ids_sha256'] == ids_pin, 'F4REENTRY_IDENTICAL_NATIVE_PAIR')
        text = chain.read(chain.REPO/a.EXECUTION_DOC)
        config_cmd = ('import sys;from tools.f4_dated_renewal_20261126 import candidate;'
                      'from tools.okx_overnight.f_finish_budget import encoded;'
                      'sys.stdout.buffer.write(encoded(candidate(sys.argv[1]))+b"\\n")')
        renewal = subprocess.check_output([chain.PYTHON, '-B', '-c', config_cmd, zip_pin],
                  cwd=chain.REPO, timeout=25)
        value = json.loads(renewal)
        f.require(value['read_manifest_sha256']==pin and value['max_gets']==20 and
                  value['executable_source_zip_sha256']==zip_pin and len(value['requests'])==20,
                  'F4REENTRY_ORIGINAL_HOST_GET_CONFIG')
        generated_commit({a.EXECUTION_DOC: text+fields, RENEWAL: renewal},
            message='docs(okx): seal F4 native 147 and original HOST renewal config')


def main():
    chain.owner()
    f.require(len(sys.argv)==1 and os.environ.get('INVOCATION_ID') and not chain.FOLDER.exists()
              and not chain.ROOT.exists(), 'F4REENTRY_UNUSED_SCHEDULED_CONTROLLER')
    a.clock(time.time(), initial=True); aligned()
    f.require(git('show', 'HEAD:'+MODULE) == chain.read(chain.REPO/MODULE),
              'F4REENTRY_COMMITTED_DISPATCHER')
    pin, audit_pin = bind_initial_pin()
    for name in chain.ACTIONS:
        action(name)
        if name in ('freeze_a', 'freeze_b'):
            record_profile(name[-1], pin, audit_pin)
    print(json.dumps(dict(status='F4_ACTUAL_CANARY_PASS_FOLLOW_LAUNCHED',
        full_commissioning_not_yet_proven=True, root=str(chain.ROOT))), flush=True)


if __name__ == '__main__':
    main()
