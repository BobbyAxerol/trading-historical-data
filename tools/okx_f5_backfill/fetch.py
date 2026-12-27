"""OKX Module-4 catalog lookup and atomic verified raw archive downloader."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import time
import urllib.parse
from urllib.request import Request, urlopen

from collectors.okx.client import public_get
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import require
from tools.okx_f5_backfill.state import RAW_ROOT, GroupSpec, atomic_write_json

CATALOG_URL = 'https://www.okx.com/api/v5/public/market-data-history'


def day_timestamp_ms(day: str) -> int:
    d = dt.date.fromisoformat(day)
    return int(dt.datetime(d.year, d.month, d.day, tzinfo=dt.timezone.utc).timestamp() * 1000)


def catalog_query(group: GroupSpec, day: str) -> dict[str, str]:
    ts = str(day_timestamp_ms(day))
    return {
        'module': '4',
        'instType': group.inst_type,
        group.query_key: group.query_value,
        'dateAggrType': 'daily',
        'begin': ts,
        'end': ts,
    }


def resolve_archive_entry(group: GroupSpec, day: str) -> dict:
    url = CATALOG_URL + '?' + urllib.parse.urlencode(catalog_query(group, day))
    raw, headers = public_get(url, 20, 1024**2)
    require(headers.get('http_status') == 200, f'F5_CATALOG_HTTP:{group.name}:{day}:{headers.get("http_status")}')
    payload = json.loads(raw.decode('utf-8'))
    require(payload.get('code') == '0', f'F5_CATALOG_CODE:{group.name}:{day}:{payload.get("code")}')
    data = payload.get('data') or []
    details = data[0].get('details', []) if data else []
    group_details = details[0].get('groupDetails', []) if details else []
    require(len(group_details) == 1, f'F5_CATALOG_FILE_COUNT:{group.name}:{day}:{len(group_details)}')
    entry = group_details[0]
    require(isinstance(entry.get('url'), str) and entry['url'].startswith('https://')
            and isinstance(entry.get('filename'), str) and entry['filename'].endswith('.tar.gz'),
            f'F5_CATALOG_INVALID_ENTRY:{group.name}:{day}')
    return entry


def fetch_raw_archive(group: GroupSpec, day: str, *, raw_root: Path = RAW_ROOT) -> dict:
    """Download one OKX Module-4 daily tar.gz atomically and retain raw + receipt."""
    dest_dir = raw_root / group.name / day
    dest_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    receipt_path = dest_dir / 'raw-receipt.json'
    if receipt_path.is_file():
        existing = json.loads(receipt_path.read_text(encoding='utf-8'))
        fpath = Path(existing['raw_path'])
        if fpath.is_file() and fpath.stat().st_size == existing['raw_bytes'] and sha(fpath) == existing['raw_sha256']:
            return existing

    entry = resolve_archive_entry(group, day)
    filename = Path(entry['filename']).name
    target = dest_dir / filename
    tmp = dest_dir / f'.{filename}.{os.getpid()}.part'

    started = time.monotonic()
    req = Request(entry['url'], headers={'User-Agent': 'primus-hmd-f5-backfill/1'})
    hasher = hashlib.sha256()
    total = 0
    try:
        with urlopen(req, timeout=180) as resp:
            require(200 <= int(resp.status) < 300, f'F5_RAW_DOWNLOAD_HTTP:{group.name}:{day}:{resp.status}')
            with tmp.open('wb') as out:
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    out.write(chunk)
                    hasher.update(chunk)
                    total += len(chunk)
                out.flush()
                os.fsync(out.fileno())
        os.chmod(tmp, 0o440)
        os.replace(tmp, target)
    except BaseException:
        if tmp.exists():
            tmp.unlink()
        raise

    require(total > 0, f'F5_RAW_EMPTY:{group.name}:{day}')
    digest = hasher.hexdigest()
    receipt = {
        'status': 'RAW_VERIFIED_RETAINED',
        'day': day,
        'product': group.name,
        'dataset_id': group.dataset_id,
        'inst_type': group.inst_type,
        'filename': filename,
        'source_url': entry['url'],
        'declared_size_mb': entry.get('sizeMB'),
        'raw_path': str(target),
        'raw_bytes': total,
        'raw_sha256': digest,
        'logical_file_key': hashlib.sha256(f'{day}:{group.name}'.encode('utf-8')).hexdigest(),
        'fetch_seconds': round(time.monotonic() - started, 3),
        'fetched_at_ms': int(time.time() * 1000),
    }
    atomic_write_json(receipt_path, receipt)
    return receipt
