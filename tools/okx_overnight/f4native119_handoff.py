"""One approved external handoff; never imported into the frozen native closure.

No import-time IO. This helper cannot freeze, retry, renew, publish or fetch.
Its only operational exec is the existing native_b through primus-build.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time

MIB, GIB = 1024**2, 1024**3
FIRST, SOURCE_END, WAIT_END = 1795595868, 1795596468, 1795597200
PREP_END, HARD_END, REMAINING = 1795604708, 1795935908, 6950
ROOT = Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-replacement-window-20261125-v1')
REPO = Path('/srv/primus/src/historical-market-data')
DOC = 'OKX_F4_REPLACEMENT_EXECUTION_20261125.md'
MODULE = 'tools/okx_overnight/f4native119_handoff.py'
TEST = 'tests/test_okx_f4native119_handoff.py'
SEPARATOR = b'\n## Native119 handoff approved'
PROPOSAL = '91129739db79fbc8d2049d53eba33c802a9f165ea0f27f1ac757fd3f55c27192'
OLD_CLOCK = 'e76f4b771fbbc12c0e924c6af6a8e7fcaee1338778afb0edfa11193125999d1d'
AUTHORITY = 'e48121c183d5d9949b1e38f62efb093f05f94ff3e9fd86cfd2d4d67644c322a1'
ZIP = '83e84c6fc09a611c031fbcccd5e39952616541496a42284f5f59032c65429a23'
IDS = '230fdfc932919483683bd227c538cb6bec9ad3238f47e36c6b18563731046eb5'
CONFIG118 = '8cbd1e706747d752861b07ad23c3617b88770e46f060a26facd085c110ee0489'
READ = 0


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read(path, cap=8*MIB):
    global READ
    path = Path(path)
    require(path.is_file() and not path.is_symlink(), 'regular immutable file required')
    require(path.stat().st_size <= cap, 'bounded read')
    raw = path.read_bytes()
    READ += len(raw)
    require(READ <= 64*MIB, 'handoff full read cap')
    return raw


def doc(path):
    return json.loads(read(path))


def clock(now, *, preparing=False):
    require(type(now) in (int, float) and FIRST <= now < WAIT_END,
            'fixed approval clock expired; no reset')
    require(now + REMAINING < PREP_END, 'FULL remaining path must fit')
    if preparing:
        require(now < SOURCE_END, 'new source preparation expired')


def prices():
    total = (5935+60, 78534148096+64*MIB, 2252341248+8*MIB)
    require(total == (5995, 78601256960, 2260729856), 'exact inclusive debit')
    require(all(a <= b for a, b in zip(total, (6000, 128*GIB, 4*GIB))),
            'same allocation; no sixth hold')
    return total


def memory_valid(samples, now):
    return (len(samples) == 3 and all(s['bytes'] >= 8*GIB for s in samples)
            and all(samples[i+1]['epoch']-samples[i]['epoch'] >= 15 for i in range(2))
            and 0 <= now-samples[-1]['epoch'] <= 60)


def terminal(value):
    state = value['State']
    return (state['Status'] == 'exited' and state['Pid'] == state['ExitCode'] == 0
            and not state['OOMKilled'] and value['RestartCount'] == 0)


def exclusive(path, value):
    raw = (json.dumps(value, sort_keys=True, indent=2)+'\n').encode()
    require(len(raw) < 128*1024, 'bounded receipt')
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'wb') as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def authenticate():
    clock(time.time())
    prices()
    require(os.getuid() == os.geteuid() == 1000
            and os.environ.get('PRIMUS_HMD_F4_NATIVE119_HANDOFF_APPROVED') == 'approved'
            and os.environ.get('PRIMUS_HMD_F4_CONTEXT') == 'F4_REPLACEMENT_WINDOW_METADATA_20261125',
            'exact owner approval and replacement context')
    card = read(REPO/DOC)
    require(SEPARATOR in card and sha(card.split(SEPARATOR, 1)[0]) == PROPOSAL,
            'approved proposal bytes unchanged')
    require(sha(read(ROOT/'memory-wait-first.json')) == OLD_CLOCK,
            'expired original memory clock unchanged')
    authority = doc(ROOT/'authority.json')
    canonical = json.dumps(authority['authority'], sort_keys=True, separators=(',', ':'),
                           ensure_ascii=False, allow_nan=False).encode()
    require(authority['sha256'] == sha(canonical) == AUTHORITY, 'same authenticated authority receipt')
    require(not (ROOT/'STOP.json').exists()
            and not (ROOT/'action-native_b-intent.json').exists()
            and not (ROOT.parent/'f4-stage-9').exists(), 'no STOP/retry/market')
    require(doc(ROOT/'action-native_a-result.json')['status'] == 'PASS', '118 parent PASS')
    old_config_raw = read(ROOT/'native-118-2g/config.json')
    require(sha(old_config_raw) == CONFIG118, '118 immutable config')
    old = doc(ROOT/'native-118-2g/result.json')
    require(old['status'] == 'PASS' and old['source_zip_sha256'] == ZIP, '118 terminal PASS')
    actual = json.loads(subprocess.check_output(
        ['sudo', '-n', 'docker', 'inspect', old['container_id']], timeout=15))[0]
    require(actual['Id'] == old['container_id'] and terminal(actual), 'actual118 terminal')
    raw = read(ROOT/'native-119-1g/config.json')
    config = json.loads(raw)
    params = config['params']
    require((config['attempt'], config['memory_gib'], config['deadline_epoch']) == (119, 1, HARD_END)
            and config['source_zip_sha256'] == ZIP
            and params['expected_tests'] == 1473 and params['expected_test_ids_sha256'] == IDS
            and len(config['source_sha256']) == 511
            and config['source_sha256'] == json.loads(old_config_raw)['source_sha256'],
            'same frozen119 candidate')
    require(doc(ROOT/'action-freeze_b-result.json')['status'] == 'PASS', 'normal freeze_b PASS')
    require(sha(read(ROOT/'native-119-1g/source.zip')) == ZIP, 'same ZIP')
    for name, pin in config['source_sha256'].items():
        require(not Path(name).is_absolute() and '..' not in Path(name).parts,
                'relative closure member')
        require(sha(read(REPO/name)) == pin, 'all511 local members unchanged')
    require(MODULE not in config['source_sha256'] and TEST not in config['source_sha256'],
            'external helper outside frozen closure')
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=REPO, timeout=5).decode().strip()
    require(head != config['source_commit'] and all(pin.encode() in card for pin in (sha(raw), ZIP, IDS)),
            'separate119 config pin commit required')
    for name in (MODULE, TEST, DOC):
        committed = subprocess.check_output(['git', 'show', head+':'+name], cwd=REPO, timeout=5)
        require(committed == read(REPO/name), 'exact committed external helper/test/docs')
    prepared = int(subprocess.check_output(['git', 'log', '-1', '--format=%ct', '--', MODULE, TEST],
                                         cwd=REPO, timeout=5))
    require(FIRST <= prepared < SOURCE_END, 'external source committed in fixed ten-minute preparation')
    from tools.okx_overnight import f4replacement as policy
    require(policy.remaining(time.time(), native=1) == REMAINING
            and policy.PREP_END == PREP_END and policy.DEADLINE == HARD_END,
            'FULL original remaining path and clocks authenticated')
    return dict(config119_sha256=sha(raw), committed_head=head, proposal_sha256=PROPOSAL,
                original_memory_clock_sha256=OLD_CLOCK, authority_sha256=AUTHORITY)


def memory_run():
    resource.setrlimit(resource.RLIMIT_CPU, (29, 630))
    clock(time.time())
    relative = Path('/proc/self/cgroup').read_text().strip()
    require(relative.startswith('0::') and '\n' not in relative, 'actual unified cgroup')
    cg = Path('/sys/fs/cgroup'+relative[3:])
    require('primus-build-' not in str(cg)
            and (cg/'cpu.max').read_text().strip() == '25000 100000'
            and (cg/'memory.max').read_text().strip() == str(512*MIB)
            and (cg/'memory.swap.max').read_text().strip() == '0', 'actual bounded idle profile')
    facts = authenticate()
    receipt = ROOT/'native119-handoff-continuation.json'
    require(not receipt.exists() and not (ROOT/'memory-native_b.json').exists(), 'one handoff only')
    exclusive(receipt, dict(facts, schema='HMD_NATIVE119_EXTERNAL_HANDOFF_V1',
              owner_approval='Duyệt hết nhé', first_epoch=FIRST, source_end_epoch=SOURCE_END,
              wait_end_epoch=WAIT_END, prep_end_epoch=PREP_END, hard_end_epoch=HARD_END,
              full_debit_cpu_seconds=60, full_debit_read_bytes=64*MIB,
              full_debit_output_bytes=8*MIB, old_costs_reset=False, no_sixth_hold=True))
    samples = []
    signal.alarm(max(1, int(WAIT_END-time.time())))
    while time.time() < WAIT_END:
        clock(time.time())
        memory = next(int(s.split()[1])*1024 for s in Path('/proc/meminfo').read_text().splitlines()
                      if s.startswith('MemAvailable:'))
        samples = (samples+[dict(epoch=time.time(), bytes=memory)])[-3:] if memory >= 8*GIB else []
        if memory_valid(samples, time.time()):
            clock(time.time())
            require(sha(read(ROOT/'memory-wait-first.json')) == OLD_CLOCK, 'old clock unchanged')
            exclusive(ROOT/'memory-native_b.json', dict(native='native_b', samples=samples,
                      first_wait_epoch=doc(ROOT/'memory-wait-first.json')['epoch'],
                      end_epoch=WAIT_END, no_idle_slot=True,
                      continuation_receipt_sha256=sha(read(receipt))))
            signal.alarm(0)
            resource.setrlimit(resource.RLIMIT_CPU, (600, 630))
            os.execv('/usr/local/bin/primus-build', ['/usr/local/bin/primus-build', '--',
                     '/usr/bin/python3', '-B', '-m', 'tools.okx_overnight.f4rewindow_control', 'native_b'])
        time.sleep(min(15, max(.01, WAIT_END-time.time())))
    raise ValueError('approved handoff wait expired; retain all evidence')


if __name__ == '__main__':
    require(sys.argv[1:] == ['memory-run'], 'one exact external action')
    memory_run()
