"""Reproducible, scope-weighted scenarios from the completed offline sizing pilot."""
import datetime as dt
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path

BASE = Path('/srv/primus/historical-market-data/state/okx_historical')
RUN = BASE/'phase_h03_estimate/run-20261107T091344421826Z'
CATALOG = BASE/'phase_h02/b3-metadata-20261105T142210421175Z/report.json'
MAP = {'ETH-USDT': ('SPOT', 'ETH-USDT'), 'BETH-ETH': ('SPOT', 'BETH-ETH'),
       'ETH-USDT-SWAP': ('SWAP', 'ETH-USDT'), 'ETH-USD-SWAP': ('SWAP', 'ETH-USD'),
       'ETH-USD-FUTURES': ('FUTURES', 'ETH-USD'), 'ETH-USD-OPTION': ('OPTION', 'ETH-USD')}
D = Decimal


def scenarios(files, samples):
    """Ratios are weighted by each scope's bytes, never averaged globally."""
    result = []
    for product, (kind, scope) in MAP.items():
        selected = [s for s in samples if s['product'] == product]
        recent = next(s for s in selected if s['day'] == '2026-11-01')
        amounts = [D(s['parquet_bytes'])/D(s['raw_bytes']) for s in selected]
        raw = sum((D(f['estimated_size_mb'])*1048576 for f in files
                   if (f['inst_type'], f['scope']) == (kind, scope)), D(0))
        ratio = D(recent['parquet_bytes'])/D(recent['raw_bytes'])
        result.append(dict(product=product, raw_bytes=raw, recent_ratio=ratio,
                           parquet_recent_profile_bytes=raw*ratio,
                           sensitivity_min_bytes=raw*min(amounts),
                           sensitivity_max_bytes=raw*max(amounts)))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--partial-budget-stop', action='store_true',
                        help='verified expanded-byte cap stop; never include incomplete Parquet')
    args = parser.parse_args()
    if args.partial_budget_stop:
        if (RUN/'report.json').exists():
            raise SystemExit('completed report exists; do not override it')
        after = json.loads((RUN/'host_after.json').read_text())
        if not after['manifest_unchanged']:
            raise SystemExit('manifest changed; review required')
        if not (RUN/'worker.log').read_text().rstrip().endswith('RuntimeError: expanded-byte ceiling'):
            raise SystemExit('not the reviewed expanded-byte cap stop')
        completed = [json.loads(p.read_text()) for p in RUN.glob('*.json')
                     if p.name.startswith(tuple(MAP))]
        if len(completed) != 7 or not all(s.get('roundtrip') == 'all Arrow IPC row-group digests equal'
                                         for s in completed):
            raise SystemExit('requires exactly seven fully validated per-archive results')
        report = dict(status='PARTIAL_7_VERIFIED_OLD_OPTION_EXPANDED_BYTE_CAP_STOP', results=completed)
        report_sha = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                      for p in RUN.glob('*.json') if p.name.startswith(tuple(MAP))}
    else:
        report = json.loads((RUN/'report.json').read_text())
        if report['status'] != 'PASS_ENCODING_ONLY_NOT_REPLAY' or len(report['results']) != 8:
            raise SystemExit('requires all eight completed encoding results')
        report_sha = hashlib.sha256((RUN/'report.json').read_bytes()).hexdigest()
    files = json.loads(CATALOG.read_text())['inventory']['files']
    full = scenarios(files, report['results'])
    windows = []
    last = dt.date(2026, 11, 3)
    for days in (14, 30, 60, 90):
        first = last-dt.timedelta(days=days-1)
        subset = [f for f in files if first <= dt.datetime.fromtimestamp(
            f['bucket_ms']/1000, dt.timezone.utc).date() <= last]
        rows = scenarios(subset, report['results'])
        raw = sum((x['raw_bytes'] for x in rows), D(0))
        normalized = sum((x['parquet_recent_profile_bytes'] for x in rows), D(0))
        windows.append(dict(days=days, start=str(first), end=str(last), raw_bytes=raw,
                            parquet_bytes=normalized, retain_raw_plus_parquet_bytes=raw+normalized,
                            sensitivity_min_bytes=sum((x['sensitivity_min_bytes'] for x in rows), D(0)),
                            sensitivity_max_bytes=sum((x['sensitivity_max_bytes'] for x in rows), D(0))))
    unit_checks = []
    for s in report['results']:
        kind, scope = MAP[s['product']]
        f = next(f for f in files if (f['inst_type'], f['scope']) == (kind, scope)
                 and dt.datetime.fromtimestamp(f['bucket_ms']/1000, dt.timezone.utc).date().isoformat() == s['day'])
        difference_mib = abs(D(s['raw_bytes'])/1048576-D(f['estimated_size_mb']))
        unit_checks.append(dict(product=s['product'], day=s['day'],
                                provider_size_mb=f['estimated_size_mb'], actual_bytes=s['raw_bytes'],
                                difference_if_MiB=difference_mib,
                                matches_MiB_rounded_2dp=difference_mib <= D('.005')))
    value = dict(
        status='SCENARIOS_NOT_CAPACITY_CERTIFICATION',
        source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        catalog_sha256=hashlib.sha256(CATALOG.read_bytes()).hexdigest(),
        pilot_status=report['status'], pilot_report_sha256=report_sha,
        missing_2025_profiles=[p for p in MAP if not any(s['product'] == p and s['day'].startswith('2025-')
                                                       for s in report['results'])],
        catalog_unit_inference='MiB supported by actual captured archive sizes; not vendor guarantee',
        unit_checks=unit_checks, full_scope=full, recent_windows=windows,
        raw_full_bytes=sum((x['raw_bytes'] for x in full), D(0)),
        parquet_full_recent_profile_bytes=sum((x['parquet_recent_profile_bytes'] for x in full), D(0)),
        parquet_full_profile_sensitivity_min_bytes=sum((x['sensitivity_min_bytes'] for x in full), D(0)),
        parquet_full_profile_sensitivity_max_bytes=sum((x['sensitivity_max_bytes'] for x in full), D(0)),
        nonoption_full_recent_profile_bytes=sum((x['parquet_recent_profile_bytes'] for x in full if x['product'] != 'ETH-USD-OPTION'), D(0)),
        largest_catalog_archive_MiB=max(D(f['estimated_size_mb']) for f in files),
        limitations=['few days, not a confidence interval or worst-case bound',
                     'missing_2025_profiles lists groups without fully verified early samples',
                     'profile sensitivity only spans completed samples, not all historical uncertainty',
                     'full native depth; not final typed/checkpointed L100 layout',
                     'full option chain, no point-in-time ATM filtering',
                     'excludes derived/checkpoint/index/revision growth, download time and future days',
                     'raw retention unchanged; rolling-prune scenarios require separate approval'])
    with (RUN/'forecast.v2.json').open('x') as f:
        json.dump(value, f, indent=2, default=str)
        f.write('\n')
    print(json.dumps(value, indent=2, default=str))


if __name__ == '__main__':
    main()
