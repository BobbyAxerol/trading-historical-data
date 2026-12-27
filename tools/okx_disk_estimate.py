"""Offline, isolated sizing experiment; NOT an order-book decoder or release writer."""
import argparse
import datetime as dt
import fcntl
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import tarfile
import time

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
MANIFEST_SHA = '7227a1b09fb53a0ef6599afe5c9a8f82d643e748491b1b42d87d8b36de330ac1'
GIB = 1024**3
RESERVE = 105*GIB
OUTPUT_CAP = 10*GIB
EXPANDED_CAP = 10*GIB
BATCH_BYTES = 8*1024**2
MAX_LINE = 4*1024**2
NAME = 'primus-hmd-okx-disk-estimate'
SAMPLES = [
    ('BETH-ETH', '2025-01-02', 'c6a940f1143749f1120aeb4c0e2ee9d07766a4b455cc2883e0253478683871a6', False),
    ('ETH-USDT', '2026-11-01', '91e7fbfc62c17ac6a24d29bc2c6ae70bde3c78b76c4fba3935d4348a038019bb', False),
    ('ETH-USDT-SWAP', '2026-11-01', 'd31015ef2adaf1016f592bbdea63619cd122175bb8b4a4fdc8f1343ef5c6134d', False),
    ('ETH-USD-SWAP', '2026-11-01', '429e6520c51ae541203aeb8c783cc544ffa74478dcc14b4b5b1b2c2d529fd31c', False),
    ('ETH-USD-FUTURES', '2026-11-01', '4aed8571b213d7680995e3b978a7f025a6db6db032400527808af946f80752aa', False),
    ('ETH-USD-OPTION', '2026-11-01', '552caa150da010669b656343def094eaa1e5747404bcd94c754cab79ce2919a6', False),
    ('BETH-ETH', '2026-11-01', '8704ef6dc208a30edaf8da55d597441a432fd8f372b01d67a4bbfe5a03b22971', True),
    ('ETH-USD-OPTION', '2025-01-02', '76bacf5eb4c73230db0665077cf6e09f3e1bdf2640b0ba256c9e7fc553322274', True),
]


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024**2), b''):
            h.update(block)
    return h.hexdigest()


def sample_path(root, item):
    folder = 'b3-samples-20261105T142748040840Z' if item[3] else 'samples-20261105T133627799659Z'
    return root/folder/'raw'/(item[2]+'.tar.gz')


def dump(path, value):
    # New isolated evidence only; no overwrite of existing reports.
    with Path(path).open('x') as f:
        json.dump(value, f, indent=2, sort_keys=True)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())


def validate_record(row):
    if set(row) != {'instId', 'action', 'ts', 'asks', 'bids'}:
        raise ValueError('unknown message fields')
    if not isinstance(row['instId'], str) or row['action'] not in ('snapshot', 'update'):
        raise ValueError('unknown instrument/action')
    if not isinstance(row['ts'], str) or str(int(row['ts'])) != row['ts']:
        raise ValueError('noncanonical timestamp string')
    for side in ('asks', 'bids'):
        if not isinstance(row[side], list):
            raise ValueError('side is not a list')
        for level in row[side]:
            if not isinstance(level, list) or len(level) != 3 or not all(isinstance(x, str) for x in level):
                raise ValueError('level must contain exactly three strings')
    return row


def run_approved():
    if os.environ.get('PRIMUS_HMD_OKX_DISK_ESTIMATE_APPROVED') != 'approved':
        raise SystemExit('requires exact offline-estimate owner gate')
    if Path.cwd().resolve() != REPO or os.getuid() != 1000:
        raise SystemExit('run as Bobby in exact project checkout')
    if subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip() != 'feat/option-ingestion':
        raise SystemExit('wrong branch')
    manifest = RUNTIME/'storage/_primus_metadata/release_manifest.json'
    if sha(manifest) != MANIFEST_SHA:
        raise SystemExit('accepted manifest changed; re-review')
    health = json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_text())
    age = (dt.datetime.now(dt.timezone.utc)-dt.datetime.fromisoformat(health['updated_at'])).total_seconds()
    if health.get('status') != 'pass' or not 0 <= age <= 180 or health.get('blocked_checks') != ['expected_heartbeats']:
        raise SystemExit('monitor changed outside the existing reviewed expected_heartbeats exception')
    raw = RUNTIME/'state/okx_historical/phase_h02'
    for item in SAMPLES:
        if sha(sample_path(raw, item)) != item[2]:
            raise SystemExit('input archive hash mismatch')
    if shutil.disk_usage(RUNTIME).free < RESERVE+OUTPUT_CAP:
        raise SystemExit('insufficient pilot disk reserve')
    if os.statvfs(RUNTIME).f_favail < 100000:
        raise SystemExit('insufficient inodes')
    # Only project names/status are inspected, not other applications or env.
    ps = subprocess.check_output(['sudo', '-n', 'docker', 'ps', '--format', '{{.Names}}'], text=True).splitlines()
    heavy = [n for n in ps if n.startswith('primus-historical-market-data-phase-') or n == NAME]
    if heavy:
        raise SystemExit('potential concurrent heavy job: '+repr(heavy))
    base = RUNTIME/'state/okx_historical/phase_h03_estimate'
    base.mkdir(mode=0o750, exist_ok=True)
    with (base/'pilot.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        stamp = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        out = base/('run-'+stamp)
        out.mkdir(mode=0o750)
        source = Path(__file__).read_bytes()
        argv = ['sudo', '-n', 'docker', 'run', '--rm', '-i', '--pull', 'never', '--name', NAME,
                '--network', 'none', '--read-only', '--user', '1000:1000', '--cap-drop', 'ALL',
                '--security-opt', 'no-new-privileges', '--cpus', '2', '--memory', '4g',
                '--memory-swap', '4g', '--pids-limit', '128',
                '--tmpfs', '/tmp:rw,noexec,nosuid,size=64m',
                '--mount', f'type=bind,src={raw},dst=/input,readonly',
                '--mount', f'type=bind,src={out},dst=/output',
                '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OMP_NUM_THREADS=2',
                '--entrypoint', 'python', IMAGE, '-B', '-', '--worker']
        dump(out/'packet.json', {
            'gate': 'OWNER_REQUEST_RETEST_ESTIMATE_ONLY_2026_11_07',
            'approval': 'Bạn test lại và báo cáo con số estimate cho tôi nhé',
            'action': 'offline exact-message encoding and disk estimate; not H03 acceptance',
            'source_sha256': hashlib.sha256(source).hexdigest(),
            'git_head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
            'dirty_diff_sha256': hashlib.sha256(subprocess.check_output(['git', 'diff', '--binary'])).hexdigest(),
            'argv': argv, 'image': IMAGE, 'workdir': str(REPO),
            'source_delivery': 'reviewed standalone worker through stdin; no source bind',
            'input_hashes': [x[2] for x in SAMPLES], 'archive_count': 8,
            'requests': 0, 'network': 'none', 'raw_deletion': False,
            'canonical_writes': False, 'accepted_manifest_sha256': MANIFEST_SHA,
            'limits': {'cpu': 2, 'memory_bytes': 4*GIB, 'wall_seconds': 1800,
                       'cpu_seconds': 1500, 'expanded_bytes_total': EXPANDED_CAP,
                       'output_bytes_total': OUTPUT_CAP, 'reserve_bytes': RESERVE,
                       'batch_input_bytes': BATCH_BYTES, 'max_line_bytes': MAX_LINE},
            'free_bytes_before': shutil.disk_usage(RUNTIME).free,
            'monitor': {k: health.get(k) for k in ('status', 'operational_status', 'blocked_checks', 'updated_at')},
            'locks': str(base/'pilot.lock'), 'concurrency': 'one offline pilot; existing live tails untouched',
            'stop': 'cap/schema/hash/roundtrip failure stops; retain partial candidates and all raw',
            'resume': 'no automatic resume/budget reset; explicit review if incomplete',
            'validation': 'raw SHA, gzip EOF/CRC, all message fields, physical cursor, Arrow IPC row-group digests, footer/count',
            'non_goals': ['qualified state replay', 'numeric normalization acceptance', 'ATM filtering', 'consumer release'],
        })
        print('PILOT_OUTPUT='+str(out), flush=True)
        try:
            with (out/'worker.log').open('x') as log:
                proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT)
                try:
                    proc.communicate(source, timeout=1800)
                except subprocess.TimeoutExpired:
                    subprocess.run(['sudo', '-n', 'docker', 'stop', '--time', '10', NAME], check=False)
                    proc.kill()
                    proc.wait()
                    raise
            if proc.returncode:
                raise RuntimeError(f'worker exited {proc.returncode}; inspect isolated worker.log')
        finally:
            dump(out/'host_after.json', {'manifest_sha256': sha(manifest),
                 'free_bytes_after': shutil.disk_usage(RUNTIME).free,
                 'manifest_unchanged': sha(manifest) == MANIFEST_SHA})
        print((out/'report.json').read_text(), flush=True)


def worker():
    import pyarrow as pa
    import pyarrow.parquet as pq
    import duckdb
    resource.setrlimit(resource.RLIMIT_CPU, (1500, 1530))
    pa.set_cpu_count(2)
    pa.set_io_thread_count(1)
    start = time.monotonic()
    root, out = Path('/input'), Path('/output')
    schema = pa.schema([
        ('member_ordinal', pa.int32()), ('row_ordinal', pa.int64()),
        ('instId', pa.string()), ('action', pa.string()), ('event_time_ms', pa.int64()),
        *[(side, pa.list_(pa.struct([('price', pa.string()), ('quantity', pa.string()),
                                    ('order_count', pa.string())]))) for side in ('asks', 'bids')],
    ])

    def table_for(rows):
        cols = [pa.array([r[i] for r in rows], type=schema[i].type) for i in range(5)]
        for side in (5, 6):
            offsets, prices, quantities, counts = [0], [], [], []
            for r in rows:
                for p, q, n in r[side]:
                    prices.append(p); quantities.append(q); counts.append(n)
                offsets.append(len(prices))
            struct = pa.StructArray.from_arrays([pa.array(x, type=pa.string()) for x in
                                                (prices, quantities, counts)], names=['price', 'quantity', 'order_count'])
            cols.append(pa.ListArray.from_arrays(pa.array(offsets, type=pa.int32()), struct))
        return pa.Table.from_arrays(cols, schema=schema)

    def digest(table):
        table = table.cast(schema).combine_chunks()
        stream = pa.BufferOutputStream()
        with pa.ipc.new_stream(stream, schema) as w:
            w.write_table(table, max_chunksize=table.num_rows)
        return hashlib.sha256(stream.getvalue()).hexdigest()

    # Actual nested-array roundtrip smoke before processing any source archive.
    tiny = [(0, 0, 'TEST', 'snapshot', 1, [['0', '0', '0']], []),
            (0, 1, 'TEST', 'update', 2, [], [['1.000000000000000001', '2', '3']])]
    expected = table_for(tiny)
    buf = pa.BufferOutputStream()
    pq.write_table(expected, buf, compression='zstd', compression_level=3)
    assert digest(expected) == digest(pq.read_table(pa.BufferReader(buf.getvalue())))
    results, total_expanded, peak_output = [], 0, 0

    class Counted(io.RawIOBase):
        def __init__(self, source):
            self.source = source
            self.count = 0
        def readable(self):
            return True
        def read(self, size=-1):
            nonlocal total_expanded
            data = self.source.read(min(size if size >= 0 else 1024**2, 1024**2))
            self.count += len(data)
            total_expanded += len(data)
            if total_expanded > EXPANDED_CAP:
                raise RuntimeError('expanded-byte ceiling')
            return data

    for item in SAMPLES:
        tick, cpu = time.monotonic(), time.process_time()
        path = sample_path(root, item)
        if sha(path) != item[2]:
            raise RuntimeError('raw hash changed')
        pending = out/(item[0]+'-'+item[1]+'.partial.parquet')
        final = pending.with_name(pending.name.replace('.partial', ''))
        rows, byte_count, expected_groups, members = [], 0, [], []
        counts = {'snapshot': 0, 'update': 0}
        levels = {'asks': 0, 'bids': 0}
        lo, hi, row_count = None, None, 0
        writer = pq.ParquetWriter(pending, schema, compression='zstd', compression_level=3,
                                 use_dictionary=True, write_statistics=True, version='2.6')

        def flush():
            nonlocal byte_count, peak_output
            if not rows:
                return
            if shutil.disk_usage(out).free < RESERVE:
                raise RuntimeError('free-disk reserve')
            tab = table_for(rows)
            expected_groups.append((tab.num_rows, digest(tab)))
            writer.write_table(tab, row_group_size=tab.num_rows)
            rows.clear()
            byte_count = 0
            used = sum(p.stat().st_size for p in out.iterdir() if p.is_file())
            peak_output = max(peak_output, used)
            if used > OUTPUT_CAP:
                raise RuntimeError('output ceiling')

        try:
            with gzip.open(path, 'rb') as gz:
                counted = Counted(gz)
                with tarfile.open(fileobj=counted, mode='r|') as archive:
                    for mi, member in enumerate(archive):
                        if not member.isfile() or not member.name.endswith('.data'):
                            raise RuntimeError('unexpected archive member')
                        members.append({'ordinal': mi, 'name': member.name, 'bytes': member.size})
                        content = archive.extractfile(member)
                        ri = 0
                        while True:
                            line = content.readline(MAX_LINE+1)
                            if not line:
                                break
                            if len(line) > MAX_LINE:
                                raise RuntimeError('line ceiling')
                            record = validate_record(json.loads(line))
                            stamp = int(record['ts'])
                            lo = stamp if lo is None else min(lo, stamp)
                            hi = stamp if hi is None else max(hi, stamp)
                            counts[record['action']] += 1
                            for side in levels:
                                levels[side] += len(record[side])
                            rows.append((mi, ri, record['instId'], record['action'], stamp,
                                         record['asks'], record['bids']))
                            byte_count += len(line)
                            ri += 1; row_count += 1
                            if byte_count >= BATCH_BYTES:
                                flush()
                # tar EOF can precede gzip EOF. Drain to verify complete gzip CRC.
                while counted.read(1024**2):
                    pass
            flush()
        finally:
            writer.close()
        file = pq.ParquetFile(pending)
        if file.metadata.num_rows != row_count or file.num_row_groups != len(expected_groups):
            raise RuntimeError('footer count mismatch')
        for gi, (n, expected_sha) in enumerate(expected_groups):
            tab = file.read_row_group(gi, use_threads=False)
            if tab.num_rows != n or digest(tab) != expected_sha:
                raise RuntimeError('logical Arrow roundtrip mismatch')
        with pending.open('rb') as durable:
            os.fsync(durable.fileno())
        pending.rename(final)
        result = {'product': item[0], 'day': item[1], 'raw_sha256': item[2],
                  'raw_bytes': path.stat().st_size, 'expanded_bytes': counted.count,
                  'parquet_bytes': final.stat().st_size, 'parquet_sha256': sha(final),
                  'rows': row_count, 'actions': counts, 'levels': levels,
                  'members': members, 'row_groups': len(expected_groups),
                  'group_logical_sha256': [s for n, s in expected_groups],
                  'min_event_ms': lo, 'max_event_ms': hi,
                  'wall_seconds': time.monotonic()-tick, 'cpu_seconds': time.process_time()-cpu,
                  'roundtrip': 'all Arrow IPC row-group digests equal', 'gzip_crc': 'full EOF pass'}
        results.append(result)
        dump(out/(item[0]+'-'+item[1]+'.json'), result)
        print(json.dumps({k: result[k] for k in ('product', 'day', 'raw_bytes', 'expanded_bytes',
                                                'parquet_bytes', 'rows', 'wall_seconds')}), flush=True)
    peak = Path('/sys/fs/cgroup/memory.peak')
    report = {'status': 'PASS_ENCODING_ONLY_NOT_REPLAY', 'results': results,
              'encoding': 'exact lexical price/quantity/count strings in nested columns; timestamp exact int64',
              'codec': 'ZSTD level 3; dictionary enabled; source-byte-bounded row groups',
              'environment': {'python': sys.version, 'pyarrow': pa.__version__, 'duckdb': duckdb.__version__},
              'expanded_bytes_total': total_expanded, 'wall_seconds': time.monotonic()-start,
              'cpu_seconds': time.process_time(), 'max_rss_kib': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
              'cgroup_memory_peak_bytes': int(peak.read_text()) if peak.exists() else None,
              'peak_output_bytes_before_footer': peak_output,
              'output_bytes_total': sum(p.stat().st_size for p in out.iterdir() if p.is_file()),
              'scope_limits': ['not qualified state reconstruction', 'no option ATM filter',
                               'no full-state L100 materialization', 'no production numeric schema decision',
                               'no raw pruning or canonical/manifest writes', 'no bulk capacity certification']}
    dump(out/'report.json', report)
    print('PASS_ENCODING_ONLY_NOT_REPLAY', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-approved', action='store_true')
    parser.add_argument('--worker', action='store_true')
    args = parser.parse_args()
    if args.worker and not args.run_approved:
        worker()
    elif args.run_approved and not args.worker:
        run_approved()
    else:
        parser.error('choose exactly one mode')
