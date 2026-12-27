"""ONE owner-approved 24-GET native-volume/lifecycle probe, not V03 retry.

Independent finite accounting. No archive download, conversion, manifest or
consumer writes, automatic retries or lifecycle override. --check does no GET.
"""
import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import time
from urllib.parse import urlencode
import zipfile

from collectors.okx.catalog import QualificationError
from collectors.okx.client import decode_envelope, public_get
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.venue_bars import DAY, MINUTE, Instrument, normalize_candle, require
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_source_audit import compare_native_minute, decimal_fits

BASE = Path('/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat')
ROOT = BASE / '20261113-source-proof-v1'
KEY = 'c6290c24c6a91c3ef5542c543ed094e412febf5c8c6fe8348abed77b8c193427'
MIB = 1024**2


def plans(quarantines):
    """24 exact requests, never a moving latest-history or expanding ID scope."""
    rows = [dict(kind='registry', path='/api/v5/public/instruments', params=dict(instType=k))
            for k in ('SPOT', 'SWAP', 'FUTURES')]
    def bars(kind, symbol, target, bar):
        duration = MINUTE if bar == '1m' else DAY
        rows.append(dict(kind=kind, target_ms=target, path='/api/v5/market/history-candles',
            params=dict(instId=symbol, bar=bar, limit='3',
                        after=str(target + 3 * duration), before=str(target - 1))))
    for kind, target in [('old_native_1m', 1688140800000), ('recent_native_1m', 1794268800000)]:
        for base in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE'):
            bars(kind, base + '-USDT-SWAP', target, '1m')
    by_id = {q['request']['instrument']['inst_id']: q for q in quarantines}
    for symbol in ('BTC-USDT', 'ETH-USDT'):
        bars('spot_prelisting_daily', symbol, by_id[symbol]['first_conflict_ms'], '1Dutc')
    delivery = sorted(q for q in by_id if by_id[q]['request']['instrument']['inst_type'] == 'FUTURES')
    require(len(delivery) == 4, 'VENUE_PROBE_EXACT_FOUR_DELIVERY_CONFLICTS')
    for kind in ('delivery_prelisting_daily', 'delivery_postlisting_daily'):
        for symbol in delivery:
            evidence = by_id[symbol]
            target = evidence['first_conflict_ms'] if kind.startswith('delivery_pre') else (
                (evidence['listed_ms'] // DAY + 1) * DAY)
            bars(kind, symbol, target, '1Dutc')
    bars('prearchive_native_1m', 'BTC-USDT-SWAP', 1577836800000, '1m')
    require(len(rows) == 24, 'VENUE_PROBE_EXACT24')
    return rows


def retained_inputs():
    path = BASE / '20261113-v02-v1/recovery-r2/coverage.json'
    require(path.resolve() == path and path.stat().st_size <= MIB, 'VENUE_PROBE_PINNED_INPUT')
    raw = path.read_bytes()
    coverage = json.loads(raw)
    require(len(coverage['quarantined']) == 70 and coverage['consumer_released'] is False,
            'VENUE_PROBE_RETAINED70')
    cache = BASE / f'20261113-v03-v1/transport/cache/{KEY}.json'
    require(cache.resolve() == cache and cache.stat().st_size <= MIB, 'VENUE_PROBE_CACHE_INPUT')
    ref = json.loads(cache.read_bytes())
    relative = Path(ref['path'])
    require(not relative.is_absolute() and '..' not in relative.parts, 'VENUE_PROBE_SAFE_ARCHIVE_PATH')
    archive = BASE / '20261113-v03-v1/transport' / relative
    require(archive.resolve() == archive and archive.stat().st_size == ref['bytes'] <= 2 * MIB
            and sha(archive) == ref['sha256'], 'VENUE_PROBE_RETAINED_ZIP_HASH')
    samples = []
    with zipfile.ZipFile(archive) as source:
        require(len(source.infolist()) == 1 and source.infolist()[0].file_size <= 8 * MIB,
                'VENUE_PROBE_SAMPLE_MEMBER_CAP')
        with source.open(source.infolist()[0]) as member:
            reader = csv.DictReader(io.TextIOWrapper(member, encoding='utf-8-sig'))
            for _ in range(3):
                samples.append(next(reader))
    return coverage, samples, dict(coverage_sha256=hashlib.sha256(raw).hexdigest(),
        archive_sha256=ref['sha256'], archive_bytes=ref['bytes'],
        archive_sample_only_not_full_crc_audit=True)


def run():
    require(os.environ.get('PRIMUS_HMD_OKX_SOURCE_PROBE_20261113_APPROVED') == 'approved',
            'VENUE_PROBE_SEPARATE_OWNER_APPROVAL_REQUIRED')
    os.umask(0o027)
    os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
    resource.setrlimit(resource.RLIMIT_AS, (512 * MIB, 512 * MIB))
    resource.setrlimit(resource.RLIMIT_CPU, (28, 30))
    def stop(signum, *_):
        raise TimeoutError('VENUE_SOURCE_PROBE_WALL_OR_CPU_CAP')
    signal.signal(signal.SIGALRM, stop)
    signal.signal(signal.SIGXCPU, stop)
    signal.alarm(115)
    started, used, reserved, attempts, last = time.monotonic(), 0, 0, 0, -float('inf')
    coverage, samples, pins = retained_inputs()
    requests = plans(coverage['quarantined'])
    require(ROOT.parent.resolve() == ROOT.parent and not ROOT.exists(), 'VENUE_SOURCE_PROBE_ONE_USE')
    ROOT.mkdir(mode=0o750)
    authority = dict(status='OWNER_APPROVED_ONE_FINITE_SOURCE_PROBE_NOT_BACKFILL',
        source_sha256=sha(Path(__file__)), requests=requests, inputs=pins,
        attempts_cap=24, wall_seconds_cap=120, cpu_seconds_cap=30, cpus=1,
        memory_bytes_cap=512 * MIB, response_bytes_cap=8 * MIB, output_bytes_cap=16 * MIB,
        spacing_seconds=1.01, old_quotas_reused=False, consumer_released=False)
    exclusive_file(ROOT / 'authority.json', encoded(authority))
    results, registries, failure = [], {}, None
    try:
        for index, request in enumerate(requests, 1):
            require(attempts < 24 and time.monotonic() - started < 108
                    and used + 2 * MIB <= 8 * MIB, 'VENUE_SOURCE_PROBE_FINITE_CAP')
            time.sleep(max(0, 1.01 - (time.monotonic() - last)))
            reserved = 2 * MIB
            exclusive_file(ROOT / f'attempt-{index:02d}.json', encoded(dict(request=request,
                response_reserved_bytes=reserved, at_epoch=time.time())))
            attempts += 1
            last = time.monotonic()
            raw, headers = public_get('https://www.okx.com' + request['path'] + '?' + urlencode(
                request['params']), timeout=min(8, 110 - (last - started)), max_bytes=reserved)
            used += len(raw)
            exclusive_file(ROOT / f'response-{index:02d}.json', raw)
            reserved = 0
            require(headers['http_status'] == 200, 'VENUE_SOURCE_PROBE_HTTP_FAILURE')
            data = decode_envelope(raw)
            pin = hashlib.sha256(raw).hexdigest()
            observed = int(time.time() * 1000)
            result = dict(request=request, response_sha256=pin, bytes=len(raw), rows=len(data),
                empty_means_eof=False, historical_pit_proved=False)
            if request['kind'] == 'registry':
                registries[request['params']['instType']] = {r['instId']: r for r in data}
            else:
                symbol = request['params']['instId']
                kind = 'SWAP' if symbol.endswith('-SWAP') else 'FUTURES' if symbol.rsplit('-', 1)[-1].isdigit() else 'SPOT'
                record = registries[kind].get(symbol)
                require(record is not None, 'VENUE_PROBE_ID_NOT_IN_CURRENT_REGISTRY')
                base, quote = symbol.split('-')[:2]
                # Explicitly diagnostic: do NOT clear a listing guard to ingest
                # these rows. Collect native raw evidence and label conflicts.
                interval = MINUTE if request['params']['bar'] == '1m' else DAY
                inst = Instrument(symbol, kind, base, quote,
                    expiry_ms=int(record['expTime']) if kind == 'FUTURES' else None,
                    listed_ms=int(record['listTime']))
                for original in data:
                    try:
                        normalized = normalize_candle(original, inst, interval=request['params']['bar'],
                            observed_ms=observed, source_sha256=pin)
                        require(normalized is not None, 'VENUE_PROBE_CONFIRMED_ONLY')
                    except QualificationError as exc:
                        if str(exc) != 'OKX_PRE_LISTING_ROW':
                            raise
                        require(inst.expiry_ms is None or int(original[0]) < inst.expiry_ms,
                                'OKX_POST_EXPIRY_ROW')
                    require(all(decimal_fits(v, 18 if i < 4 or interval == DAY else 24)
                        for i, v in enumerate(original[1:8])), 'VENUE_PROBE_DECIMAL_OVERFLOW')
                stamps = [int(r[0]) for r in data]
                require(len(set(stamps)) == len(stamps) and len(data) <= 3
                        and all(request['target_ms'] <= t < request['target_ms'] + 3 * interval for t in stamps),
                        'VENUE_PROBE_OUTSIDE_EXACT_WINDOW')
                result.update(first_ms=min(stamps) if stamps else None, last_ms=max(stamps) if stamps else None,
                    listed_ms=int(record['listTime']),
                    prelisting_rows=sum(t + interval <= int(record['listTime']) for t in stamps),
                    native_volume_fields_present=all(len(r) == 9 and all(
                        isinstance(v, str) and v.strip().casefold() not in {'', 'none', 'null'} for v in r[5:8]) for r in data)
                    if data else False)
                if request['kind'] == 'old_native_1m' and symbol == 'BTC-USDT-SWAP':
                    lookup = {int(r[0]): r for r in data}
                    result['archive_comparison'] = [compare_native_minute(sample, lookup[int(sample['open_time'])],
                        inst, observed_ms=observed, source_sha256=pin) for sample in samples
                        if int(sample['open_time']) in lookup]
            results.append(result)
            atomic_json(ROOT / 'progress.json', dict(attempts=attempts, response_bytes=used, results=results))
    except Exception as exc:
        failure = dict(type=type(exc).__name__, message=str(exc)[:240])
    finally:
        signal.alarm(0)
        report = dict(status='SOURCE_PROBE_CAPTURED_NOT_HISTORY_ACCEPTANCE' if failure is None else 'SOURCE_PROBE_STOPPED_RETAIN_ALL',
            failure=failure, results=results, attempts=attempts, response_bytes=used,
            unknown_reserved_bytes=reserved, response_charged_bytes=used + reserved,
            elapsed_seconds=time.monotonic() - started, cpu_seconds=time.process_time(),
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            old_quotas_reused=False, backfill_restarted=False, consumer_released=False,
            canonical_writes=0, raw_deleted=0, history_complete=False)
        atomic_json(ROOT / 'result.json', report)
    print(json.dumps({k: v for k, v in report.items() if k != 'results'}, sort_keys=True))
    if failure:
        raise SystemExit(1)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check', action='store_true')
    group.add_argument('--run-approved', action='store_true')
    args = parser.parse_args()
    if args.check:
        coverage, _, pins = retained_inputs()
        print(json.dumps(dict(requests=plans(coverage['quarantined']), inputs=pins,
            network_requests=0, runtime_writes=0)))
    else:
        run()
