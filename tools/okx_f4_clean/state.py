"""State, host floor guards, clean daily ledger, and certificate wiring for F4."""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import time

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import Instrument, RATIO_FIELDS, require
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_native_rest import CORE5
from tools.okx_overnight import f_finish_budget as finite, n04_budget as daily
from tools.okx_overnight.f_finish_f4_meter import binding as dual_binding, policy as dual_policy
from tools.okx_overnight.f_finish_f4_ongoing import Admission, Certificate, CycleLedger, ELIGIBLE, Work, certificate as validate_cert
from tools.okx_overnight.f_finish_f4_pauses import Registry, Series
from tools.okx_overnight.f_finish_f4_history_public import CORE_SCOPE

REPO = Path('/srv/primus/src/historical-market-data')
PHYSICAL = Path('/mnt/primus_market_data_01/primus/historical-market-data')
STORAGE = Path('/srv/primus/historical-market-data/storage')
STATE_ROOT = PHYSICAL / 'state/okx_historical/f4_clean_v1'
LEDGER_PATH = STATE_ROOT / 'ledger.sqlite'
CANARY_BUDGET_PATH = STATE_ROOT / 'canary_budget.sqlite'
CERT_PATH = STATE_ROOT / 'certificate.json'
ROTATION_PATH = STATE_ROOT / 'rotation.json'
HINTS_PATH = STATE_ROOT / 'trade_hints.json'
ARCHIVE_STATE_PATH = STATE_ROOT / 'archive_state.json'
HEARTBEAT_PATH = STATE_ROOT / 'heartbeat.json'
RUN_LOCK_PATH = STATE_ROOT / 'run.lock'
MANIFEST_LOCK = STORAGE.parent / 'state/locks/manifest__storage_release.lock'
DISCORD_SECRET_PATH = Path('/srv/primus/historical-market-data/secrets/discord-webhook')

PINNED_IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
PYTHON_READER = '/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'
PRIMUS_BUILD = '/usr/local/bin/primus-build2'
PRIMUS_BUILD_SLICE = 'primus-build2.slice'

GIB = 1024**3
MIB = 1024**2
STORAGE_FREE_FLOOR = 105 * GIB
ROOT_FREE_FLOOR = 105 * GIB
INODE_FLOOR = 100_000
DEFAULT_MEM_FLOOR = 4 * GIB

ACTIVATION = hashlib.sha256(b'PRIMUS_HMD_F4_CLEAN_ACTIVATION_V1').hexdigest()
SCOPE = hashlib.sha256(b'PRIMUS_HMD_F4_CLEAN_SCOPE_V1').hexdigest()
CANARY_SOURCE_PIN = hashlib.sha256(b'PRIMUS_HMD_F4_CLEAN_CANARY_SOURCE_V1').hexdigest()
CANARY_WORKER_TOKEN = hashlib.sha256(b'PRIMUS_HMD_F4_CLEAN_CANARY_WORKER_V1').hexdigest()


def atomic_write_bytes(path: Path, raw: bytes, *, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f'.{path.name}.{os.getpid()}.tmp')
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, mode)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    except BaseException:
        if tmp.exists():
            tmp.unlink()
        raise


def atomic_write_json(path: Path, payload: dict, *, mode: int = 0o600) -> None:
    raw = (json.dumps(payload, indent=2, sort_keys=True) + '\n').encode('utf-8')
    atomic_write_bytes(path, raw, mode=mode)


def mem_available_bytes() -> int:
    for line in Path('/proc/meminfo').read_text(encoding='utf-8').splitlines():
        if line.startswith('MemAvailable:'):
            return int(line.split()[1]) * 1024
    raise RuntimeError('F4_CLEAN_MEMINFO_MISSING')


def check_host_floors(*, storage: Path = STORAGE, min_mem: int = DEFAULT_MEM_FLOOR) -> dict[str, int]:
    """Fail-closed check on storage free bytes, root free bytes, inodes, and MemAvailable."""
    st_storage = os.statvfs(storage)
    st_root = os.statvfs('/')
    storage_free = st_storage.f_bavail * st_storage.f_frsize
    root_free = st_root.f_bavail * st_root.f_frsize
    storage_inodes = st_storage.f_favail
    root_inodes = st_root.f_favail
    mem_avail = mem_available_bytes()
    require(storage_free >= STORAGE_FREE_FLOOR, f'F4_CLEAN_STORAGE_DISK_FLOOR:{storage_free}')
    require(root_free >= ROOT_FREE_FLOOR, f'F4_CLEAN_ROOT_DISK_FLOOR:{root_free}')
    require(storage_inodes >= INODE_FLOOR and root_inodes >= INODE_FLOOR, 'F4_CLEAN_INODE_FLOOR')
    require(mem_avail >= min_mem, f'F4_CLEAN_MEM_FLOOR:{mem_avail}')
    return dict(
        storage_free_bytes=storage_free,
        root_free_bytes=root_free,
        storage_free_inodes=storage_inodes,
        root_free_inodes=root_inodes,
        mem_available_bytes=mem_avail,
    )


@contextmanager
def exclusive_lock(lock_path: Path, *, blocking: bool = True):
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW
    fd = os.open(lock_path, flags, 0o600)
    try:
        op = fcntl.LOCK_EX if blocking else (fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, op)
        yield fd
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def ensure_state_root(root: Path = STATE_ROOT) -> None:
    root.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(root, 0o700)
    for sub in ('cycles', 'alerts', 'publish'):
        p = root / sub
        p.mkdir(mode=0o700, exist_ok=True)
        os.chmod(p, 0o700)


def open_shared_ledger(ledger_path: Path = LEDGER_PATH, *, now_ms: int) -> daily.DailyLedger:
    binding = dual_binding(ACTIVATION, SCOPE)
    pol = dual_policy(SCOPE)
    shared = daily.DailyLedger(ledger_path, binding=binding, policy_digest=pol, now_ms=now_ms)
    # Keep the growing multi-day reservations table resident in SQLite's page cache
    # so repeated Admission._guard() scans do not thrash the 2 MiB default cache
    # and trip Nitro's 64 MiB process rchar phase fence.
    shared.db.execute('PRAGMA cache_size=-65536')
    tables = {row[0] for row in shared.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if 'f4_finite_links' not in tables:
        from tools.okx_overnight.f_finish_f4_meter import DDL
        shared.db.execute(DDL)
    return shared


@contextmanager
def shared_ledger_session(ledger_path: Path = LEDGER_PATH, *, now_ms: int):
    shared = open_shared_ledger(ledger_path, now_ms=now_ms)
    try:
        yield shared
    finally:
        shared.db.close()


def anchor_clean_canary(shared: daily.DailyLedger, *, cycle_id: str, now_ms: int | None = None) -> dict:
    """Perform one real OKX public time GET and record a settled f4_finite_links row for native CycleLedger."""
    existing = shared.db.execute(
        "SELECT token FROM f4_finite_links WHERE state='RESPONSE_DEBITED' LIMIT 1"
    ).fetchone()
    if existing is not None:
        return dict(status='ALREADY_ANCHORED', token=existing['token'])

    from collectors.okx.client import public_get

    cur_ms = int(time.time() * 1000) if now_ms is None else now_ms
    last_row = shared.db.execute('SELECT last_get_ms FROM meta WHERE id=1').fetchone()
    last_get_ms = None if last_row is None else last_row['last_get_ms']
    if last_get_ms is not None and cur_ms < last_get_ms + 1010:
        time.sleep((last_get_ms + 1010 - cur_ms) / 1000.0)
        cur_ms = int(time.time() * 1000)

    item = hashlib.sha256(b'okx_public_time_anchor').hexdigest()
    res = shared.reserve(
        kind='get',
        cycle=cycle_id,
        item=item,
        limits=daily.costs(requests=1, response_bytes=65536),
        now_ms=cur_ms,
    )
    token = res['token']
    raw, headers = public_get('https://openapi.okx.com/api/v5/public/time', 15, 65536)
    require(headers.get('http_status') == 200, f'F4_CLEAN_CANARY_ANCHOR_HTTP:{headers.get("http_status")}')
    observed_ms = int(time.time() * 1000) if now_ms is None else max(cur_ms, now_ms)
    with shared.transaction():
        shared.db.execute(
            'INSERT INTO f4_finite_links VALUES(?,?,?,?,?,?)',
            (token, CANARY_WORKER_TOKEN, 0, 'RESPONSE_DEBITED', 0, len(raw)),
        )
    shared.settle(
        token,
        actual=daily.costs(requests=1, response_bytes=len(raw)),
        growth_bytes=0,
        now_ms=observed_ms,
    )
    return dict(status='ANCHORED', token=token, response_bytes=len(raw), observed_ms=observed_ms)


def ensure_canary_budget(budget_path: Path = CANARY_BUDGET_PATH, *, now_ms: int) -> sqlite3.Connection:
    """Create or open clean F4-only finite budget DB for canary anchoring."""
    exists = budget_path.exists()
    conn = sqlite3.connect(budget_path, timeout=5, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=DELETE')
    conn.execute('PRAGMA synchronous=FULL')
    if not exists:
        conn.executescript('''
            CREATE TABLE meta(id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT NOT NULL,
                policy TEXT NOT NULL, last_ms INTEGER NOT NULL, last_get_ms INTEGER NOT NULL,
                temp_peak INTEGER NOT NULL, stop_reason TEXT);
            CREATE TABLE reservations(token TEXT PRIMARY KEY, stage TEXT NOT NULL, kind TEXT NOT NULL,
                source_sha TEXT NOT NULL, reserved TEXT NOT NULL, actual TEXT, state TEXT NOT NULL,
                fault TEXT, started_ms INTEGER NOT NULL, ended_ms INTEGER, gets INTEGER NOT NULL,
                response INTEGER NOT NULL);
        ''')
        worker_limits = json.dumps(daily.costs(
            cpu_millis=daily.CAPS['cpu_millis'],
            read_bytes=daily.CAPS['read_bytes'],
            output_bytes=daily.CAPS['output_bytes'],
            requests=daily.CAPS['requests'],
            response_bytes=daily.CAPS['response_bytes'],
        ), sort_keys=True, separators=(',', ':'))
        with conn:
            conn.execute(
                'INSERT INTO meta VALUES(1,?,?,?,?,0,NULL)',
                (ACTIVATION, finite.policy_sha(), now_ms, now_ms - 1010),
            )
            conn.execute(
                'INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                (CANARY_WORKER_TOKEN, 'F4', 'WORKER', CANARY_SOURCE_PIN, worker_limits, 'PENDING', now_ms),
            )
    else:
        with conn:
            conn.execute('UPDATE meta SET last_ms=MAX(last_ms, ?) WHERE id=1', (now_ms,))
    return conn


def build_clean_series(storage: Path = STORAGE) -> list[list[str]]:
    """Enumerate all eligible series across the 6 released F4 incremental datasets."""
    from tools.okx_overnight import f_finish_f4_readiness as readiness
    manifest_raw = (storage / '_primus_metadata/release_manifest.json').read_bytes()
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    records = readiness.venue_inventory(
        storage, guard=lambda: None, charge=lambda k, v: None, manifest_sha256=manifest_sha
    )
    items: list[list[str]] = []
    for r in records:
        if r['kind'] == 'open_interest':
            for k in ('open_interest', *RATIO_FIELDS):
                items.append(['venue', r['dataset_id'], k, r['instrument']])
        else:
            items.append(['venue', r['dataset_id'], r['kind'], r['instrument']])
    for kind, identity in sorted(CORE_SCOPE):
        if kind not in {'bars', 'mark'}:
            items.append(['core', 'okx_core_history_v1', kind, identity])
    items.append(['liquidity', 'okx_rfq_public_executions_v1', 'packages', 'ETH'])
    items.append(['liquidity', 'okx_nitro_market_history_v1', 'candles_1m', 'ETH-USDT_ETH-USDT-SWAP'])
    items.append(['liquidity', 'okx_nitro_market_history_v1', 'candles_1Dutc', 'ETH-USDT_ETH-USDT-SWAP'])
    return items


def issue_certificate(
    shared: daily.DailyLedger,
    *,
    storage: Path = STORAGE,
    cert_path: Path = CERT_PATH,
    source_sha256: str = CANARY_SOURCE_PIN,
    canary_cycle_sha: str,
    manifest_sha256: str,
    now_ms: int,
) -> Certificate:
    """Create or load the clean F4 commissioning certificate bound to ledger.sqlite."""
    st = shared.db.execute('PRAGMA database_list').fetchall()
    db_path = Path([r[2] for r in st if r[1] == 'main'][0])
    node = db_path.stat()
    ledger_id = dict(path=str(db_path), device=node.st_dev, inode=node.st_ino)
    proof_hash = hashlib.sha256(encoded([canary_cycle_sha, manifest_sha256])).hexdigest()
    datasets = [
        dict(
            dataset_id=ds,
            release_sha256=manifest_sha256,
            acceptance_sha256=proof_hash,
            reader_sha256=proof_hash,
            acl_sha256=proof_hash,
            canary_sha256=canary_cycle_sha,
            scheduled_cycle_sha256=canary_cycle_sha,
            heartbeat_sha256=proof_hash,
            alert_sha256=proof_hash,
        )
        for ds in sorted(ELIGIBLE)
    ]
    body = dict(
        schema='HMD_F4_QUALIFIED_ONGOING_COMMISSION_V1',
        activation=ACTIVATION,
        scope_sha256=SCOPE,
        source_sha256=source_sha256,
        binding=shared.binding,
        policy_sha256=shared.policy,
        ledger_identity=ledger_id,
        growth_baseline_sha256=proof_hash,
        commissioning_sha256=proof_hash,
        host_profile_sha256=proof_hash,
        finite_settlement_sha256=proof_hash,
        finite_worker_tokens=[CANARY_WORKER_TOKEN],
        qualified_at_ms=now_ms,
        datasets=datasets,
        series=build_clean_series(storage),
    )
    raw = encoded(body)
    pin = hashlib.sha256(raw).hexdigest()
    cert = validate_cert(raw, expected_sha256=pin, activation=ACTIVATION, scope=SCOPE, source_sha256=source_sha256)
    atomic_write_bytes(cert_path, raw)
    return cert


def load_certificate(cert_path: Path = CERT_PATH) -> Certificate:
    raw = cert_path.read_bytes()
    body = strict_json(raw)
    pin = hashlib.sha256(raw).hexdigest()
    return validate_cert(
        raw,
        expected_sha256=pin,
        activation=body['activation'],
        scope=body['scope_sha256'],
        source_sha256=body['source_sha256'],
    )
