"""Read-only exact S1 window audit through the pinned public rc10 wheel."""
import collections
import datetime as dt
import hashlib
import json
from pathlib import Path
import resource
import sys
import time


def main():
    root = Path("/srv/primus/historical-market-data/storage")
    wheel = root / "crypto/okx/core_history/version=v1/snapshot=20261112QRv1/primus_historical_market_data-0.1.0rc10-py3-none-any.whl"
    digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    manifest = root / "_primus_metadata/release_manifest.json"
    pin = "185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a"
    if (digest(manifest) != pin or digest(wheel) !=
            "879e5fb3459a9c2d8ccd68fb2d093d847c98d88706628f707f2de9c21f186d19"):
        raise RuntimeError("read authority or public wheel drift")
    sys.path.insert(0, str(wheel))
    from data_loader import OkxMarketHistory
    import data_loader
    if not data_loader.__file__.startswith(str(wheel)):
        raise RuntimeError("not the exact published wheel")
    reader = OkxMarketHistory(storage_root=root)
    start, end = 1791158400000, 1793750400000
    stamp = lambda value: dt.datetime.fromtimestamp(value / 1000, dt.timezone.utc).isoformat()
    started = time.monotonic()
    results = []
    specs = [
        ("index", ["ETH-USD"], dict(bar="1m"), 60000),
        ("funding", ["ETH-USD-SWAP", "ETH-USDT-SWAP"], dict(series_kind="settlement"), 28800000),
        ("borrow", ["ETH", "USDT"], dict(rate_role="public_borrow", native_rate_basis="ANNUAL",
            product_scope="public_savings_borrow_reference"), 3600000),
    ]
    for kind, names, filters, step in specs:
        for name in names:
            count, first, last, bad = 0, None, None, 0
            gaps = collections.Counter()
            for batch in reader.iter_batches(kind=kind, identities=[name], start_date=stamp(start),
                    end_date=stamp(end), end_exclusive=True, target_bytes=65536, **filters):
                for row in batch.to_pylist():
                    event = row["event_ts_ms"]
                    bad += int(row["known_from_ms"] < event or row["capacity_observed"] is not False)
                    if last is not None:
                        gaps[event - last] += 1
                    if first is None:
                        first = event
                    last = event
                    count += 1
            if not (count == (end - start) // step and first == start and last == end - step
                    and all(delta == step for delta in gaps) and bad == 0):
                raise RuntimeError((kind, name, count, first, last, dict(gaps), bad))
            results.append(dict(kind=kind, identity=name, rows=count, first_ms=first, last_ms=last,
                expected_step_ms=step, observed_gap_counts=dict(gaps), invalid_causal_rows=bad,
                requested_window_complete=True, full_source_history_complete=False))
    if digest(manifest) != pin:
        raise RuntimeError("manifest changed during read-only audit")
    print(json.dumps(dict(status="REQUESTED_30DAY_READ_ONLY_REUSE_AUDIT_PASS", series=results,
        module=data_loader.__file__, manifest_sha256=pin, start_ms=start, end_ms=end,
        note="source model known time, not observed publication or account borrow capacity",
        wall_seconds=time.monotonic() - started,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss), sort_keys=True))


if __name__ == "__main__":
    main()
