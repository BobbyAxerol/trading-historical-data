"""Checkpoint SQLite store, 6-group catalog spec, and shared host floor helpers for clean F5."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3
import time

from tools.okx_f4_clean.state import (
    DEFAULT_MEM_FLOOR,
    GIB,
    INODE_FLOOR,
    MANIFEST_LOCK,
    MIB,
    PHYSICAL,
    PINNED_IMAGE,
    PRIMUS_BUILD,
    PRIMUS_BUILD_SLICE,
    PYTHON_READER,
    REPO,
    ROOT_FREE_FLOOR,
    STORAGE,
    STORAGE_FREE_FLOOR,
    atomic_write_bytes,
    atomic_write_json,
    check_host_floors,
    exclusive_lock,
)

PHYSICAL_STORAGE = PHYSICAL / 'storage'
STATE_ROOT = PHYSICAL / 'state/okx_historical/f5_clean_v1'
RAW_ROOT = STATE_ROOT / 'raw'
NORM_ROOT = STATE_ROOT / 'normalized'
PUBLISH_ROOT = STATE_ROOT / 'publish'
DB_PATH = STATE_ROOT / 'checkpoint.sqlite'
LOCK_PATH = STATE_ROOT / 'run.lock'
LATEST_PATH = STATE_ROOT / 'latest_summary.json'

CORE_DATASET_ID = 'okx_orderbook_v1'
DERIV_DATASET_ID = 'okx_eth_coin_derivatives_v1'


@dataclass(frozen=True)
class GroupSpec:
    name: str
    dataset_id: str
    inst_type: str
    query_key: str
    query_value: str
    family_kind: str  # 'core30' or 'derivative'


GROUPS: tuple[GroupSpec, ...] = (
    GroupSpec('BETH-ETH', CORE_DATASET_ID, 'SPOT', 'instIdList', 'BETH-ETH', 'core30'),
    GroupSpec('ETH-USDT', CORE_DATASET_ID, 'SPOT', 'instIdList', 'ETH-USDT', 'core30'),
    GroupSpec('ETH-USD-SWAP', CORE_DATASET_ID, 'SWAP', 'instFamilyList', 'ETH-USD', 'core30'),
    GroupSpec('ETH-USDT-SWAP', CORE_DATASET_ID, 'SWAP', 'instFamilyList', 'ETH-USDT', 'core30'),
    GroupSpec('ETH-USD-futureschain', DERIV_DATASET_ID, 'FUTURES', 'instFamilyList', 'ETH-USD', 'derivative'),
    GroupSpec('ETH-USD-optionchain', DERIV_DATASET_ID, 'OPTION', 'instFamilyList', 'ETH-USD', 'derivative'),
)
GROUP_MAP: dict[str, GroupSpec] = {g.name: g for g in GROUPS}
CORE_GROUPS: tuple[str, ...] = tuple(g.name for g in GROUPS if g.family_kind == 'core30')
DERIV_GROUPS: tuple[str, ...] = tuple(g.name for g in GROUPS if g.family_kind == 'derivative')


def ensure_state_root(root: Path = STATE_ROOT) -> None:
    root.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(root, 0o700)
    for sub in ('raw', 'normalized', 'publish', 'logs'):
        p = root / sub
        p.mkdir(mode=0o700, exist_ok=True)
        os.chmod(p, 0o700)


@contextmanager
def checkpoint_session(db_path: Path = DB_PATH):
    db_path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=15, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=DELETE')
    conn.execute('PRAGMA synchronous=FULL')
    conn.executescript('''
        CREATE TABLE IF NOT EXISTS backfill_items(
            day TEXT NOT NULL,
            group_name TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            status TEXT NOT NULL,
            raw_path TEXT,
            raw_bytes INTEGER,
            raw_sha256 TEXT,
            norm_dir TEXT,
            parquet_bytes INTEGER,
            rows INTEGER,
            wall_sec REAL,
            cpu_sec REAL,
            peak_rss_kib INTEGER,
            error TEXT,
            updated_ms INTEGER NOT NULL,
            PRIMARY KEY (day, group_name)
        );
    ''')
    try:
        yield conn
    finally:
        conn.close()


def ensure_day_items(conn: sqlite3.Connection, days: list[str], groups: tuple[GroupSpec, ...] = GROUPS) -> None:
    now_ms = int(time.time() * 1000)
    with conn:
        for day in days:
            for g in groups:
                conn.execute(
                    '''INSERT OR IGNORE INTO backfill_items
                       (day, group_name, dataset_id, status, updated_ms)
                       VALUES (?, ?, ?, 'PENDING', ?)''',
                    (day, g.name, g.dataset_id, now_ms),
                )


def update_item(
    conn: sqlite3.Connection,
    day: str,
    group_name: str,
    *,
    status: str,
    raw_path: str | None = None,
    raw_bytes: int | None = None,
    raw_sha256: str | None = None,
    norm_dir: str | None = None,
    parquet_bytes: int | None = None,
    rows: int | None = None,
    wall_sec: float | None = None,
    cpu_sec: float | None = None,
    peak_rss_kib: int | None = None,
    error: str | None = None,
) -> None:
    now_ms = int(time.time() * 1000)
    fields = {'status': status, 'updated_ms': now_ms}
    optional = {
        'raw_path': raw_path,
        'raw_bytes': raw_bytes,
        'raw_sha256': raw_sha256,
        'norm_dir': norm_dir,
        'parquet_bytes': parquet_bytes,
        'rows': rows,
        'wall_sec': None if wall_sec is None else float(wall_sec),
        'cpu_sec': None if cpu_sec is None else float(cpu_sec),
        'peak_rss_kib': peak_rss_kib,
        'error': error,
    }
    for k, v in optional.items():
        if v is not None or (status != 'FAILED' and k == 'error'):
            fields[k] = v
    assignments = ', '.join(f'{k}=?' for k in fields)
    params = [*fields.values(), day, group_name]
    with conn:
        conn.execute(f'UPDATE backfill_items SET {assignments} WHERE day=? AND group_name=?', params)
