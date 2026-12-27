"""Owner-approved incremental non-Deribit maintenance; no broad backfill."""
from __future__ import annotations

import argparse
import hashlib
import os
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

from collectors.common.config import load_yaml
from collectors.common.env import data_root
from collectors.common.locks import FileLock
from collectors.common.logging import setup_logging
from collectors.common.manifest import Heartbeat, JsonState, Manifest, sleep_with_heartbeat, utc_now_iso
from collectors.common.retry import SlidingWindowRateLimiter
from collectors.common.storage import PartitionedParquetStore, release_unused_memory, write_partition_file

JOBS = ("btc_oi", "vn30_stitch", "binance_daily", "vn_daily")
VN_COLUMNS = ["time", "symbol", "open", "high", "low", "close", "volume", "source", "source_symbol", "quality_flags", "ingested_at"]


def maintenance_lock(heartbeat, name: str):
    """Report liveness while serialized, without declaring data work complete."""
    def waiting(elapsed):
        prior = heartbeat.state.read()
        status = "error" if prior.get("status") == "error" else "sleeping"
        values = dict(activity="waiting_for_lock", lock_name=name,
                      waited_seconds=round(elapsed, 3))
        if status == "error":
            values["error_type"] = prior.get("error_type", "previous_cycle_error")
        heartbeat.beat(status=status, **values)
    return FileLock(name, on_wait=waiting, poll_seconds=30, timeout_seconds=108000)


def validate_ohlcv(frame: pd.DataFrame) -> None:
    import numpy as np
    if frame.empty:
        raise ValueError("empty OHLCV partition")
    if frame[["time", "symbol"]].isna().any().any() or frame.duplicated(["symbol", "time"]).any():
        raise ValueError("null or duplicate OHLCV keys")
    a = frame[["open", "high", "low", "close", "volume"]].to_numpy(dtype=float)
    if not np.isfinite(a).all() or (a < 0).any():
        raise ValueError("invalid OHLCV numeric values")
    if ((frame.high < frame[["open", "low", "close"]].max(axis=1)) | (frame.low > frame[["open", "high", "close"]].min(axis=1))).any():
        raise ValueError("invalid OHLC bounds")


def merge_vn_month(raw: pd.DataFrame, tail: pd.DataFrame, cutoff: pd.Timestamp, repairs: pd.DataFrame | None = None) -> pd.DataFrame:
    """Raw archive wins globally through cutoff; provider tail follows it."""
    frames = []
    for frame in (raw, tail.loc[pd.to_datetime(tail.time) > cutoff] if not tail.empty else tail):
        if frame.empty:
            continue
        frame = frame.copy()
        frame["time"] = pd.to_datetime(frame.time)
        frame["source_symbol"] = "VN30F1M"
        if "quality_flags" not in frame:
            frame["quality_flags"] = ""
        frames.append(frame[VN_COLUMNS])
    if repairs is not None and not repairs.empty:
        repairs = repairs.copy()
        repairs["time"] = pd.to_datetime(repairs.time)
        present = set(pd.concat(frames).time) if frames else set()
        repairs = repairs[~repairs.time.isin(present)]
        if len(repairs):
            frames.append(repairs[VN_COLUMNS])
    if not frames:
        return pd.DataFrame(columns=VN_COLUMNS)
    merged = pd.concat(frames, ignore_index=True).sort_values("time").reset_index(drop=True)
    validate_ohlcv(merged)
    return merged


def stitch_vn30(logger, heartbeat) -> dict:
    root = data_root() / "vn/futures"
    raw_root = root / "1m/symbol=VN30F1M"
    tail_root = root / "continuous/1m/symbol=VN30F1M/source=vndirect_dchart/version=v1"
    output = root / "continuous/1m/symbol=VN30F1M/version=v1"
    repair_root = root / "continuous/1m/_repair_inputs/symbol=VN30F1M/version=v1"
    raw_files = sorted(raw_root.rglob("part.parquet"))
    if not raw_files:
        raise RuntimeError("accepted raw VN30 archive is missing")
    cutoff = max(pd.Timestamp(pq.ParquetFile(p).metadata.row_group(i).column(0).statistics.max)
                 for p in raw_files for i in range(pq.ParquetFile(p).metadata.num_row_groups))
    state = JsonState("maintenance/vn30_stitch_partitions.json")
    prior = state.read()
    changed = 0
    inventory = {}
    with FileLock("maintenance/vn30_stitch"):
        inputs = defaultdict(dict)
        for label, files in (("raw", raw_files), ("tail", sorted(tail_root.rglob("part.parquet"))), ("repair", sorted(repair_root.rglob("part.parquet")))):
            for p in files:
                key = "/".join(p.parts[-3:-1])
                inputs[key][label] = p
        for key, paths in sorted(inputs.items()):
            target = output / key / "part.parquet"
            identity = {k: [p.stat().st_size, p.stat().st_mtime_ns] for k, p in paths.items()}
            identity["cutoff"] = cutoff.isoformat()
            old = prior.get(key, {})
            if old.get("identity") == identity and target.is_file():
                inventory[key] = old
                continue
            raw = pd.read_parquet(paths["raw"]) if "raw" in paths else pd.DataFrame()
            tail = pd.read_parquet(paths["tail"]) if "tail" in paths else pd.DataFrame()
            repairs = pd.read_parquet(paths["repair"]) if "repair" in paths else pd.DataFrame()
            merged = merge_vn_month(raw, tail, cutoff, repairs)
            if merged.empty:
                continue
            write_partition_file(merged, target)
            # Verify the published page data, not just its footer.
            persisted = pd.read_parquet(target)
            validate_ohlcv(persisted)
            inventory[key] = {"identity": identity, "rows": len(persisted), "first": str(persisted.time.min()), "latest": str(persisted.time.max())}
            changed += 1
            heartbeat.beat(partition=key)
            del raw, tail, repairs, merged, persisted
            release_unused_memory()
        state.write(inventory)
    result = {"status": "pass", "raw_cutoff": str(cutoff), "policy": "raw_archive_through_cutoff_then_vndirect; no synthetic bars", "partitions": len(inventory), "changed_partitions": changed, "rows": sum(v["rows"] for v in inventory.values()), "first": min(v["first"] for v in inventory.values()), "latest": max(v["latest"] for v in inventory.values()), "output": str(output), "inputs_preserved": True}
    logger.info("VN30 stitched result %s", result)
    return result


def repair_btc_oi(logger, heartbeat) -> dict:
    from collectors.binance_futures_metrics_5m import (STORE_PARTS, VISION_BASE_URL, NUMERIC_METRIC_COLUMNS, _download_vision_key, _vision_key, append_metrics, audit_symbol, fetch_rest_metrics_tail, _closed_5m_until)
    store = PartitionedParquetStore(STORE_PARTS)
    before = 0
    required_times = set()
    for p in store.files({"symbol": "BTCUSDT"}):
        f = pd.read_parquet(p, columns=["time", "source", "sum_open_interest", "sum_open_interest_value"])
        missing = f[["sum_open_interest", "sum_open_interest_value"]].isna().any(axis=1)
        before += int(missing.sum())
        required_times.update(pd.to_datetime(f.loc[missing, "time"]).tolist())
    unresolved = set(required_times)
    repaired = 0
    failures = []
    for day in sorted({t.normalize() for t in required_times}):
        try:
            key = _vision_key("BTCUSDT", day)
            _, archive = _download_vision_key(key=key, symbol="BTCUSDT", contract_type="PERPETUAL", vision_base_url=VISION_BASE_URL)
            wanted = [t for t in unresolved if t.normalize() == day]
            patch = archive.loc[archive.time.isin(wanted)].dropna(subset=["sum_open_interest", "sum_open_interest_value"])
            if not patch.empty:
                append_metrics(store, patch, "BTCUSDT")
                unresolved.difference_update(pd.to_datetime(patch.time).tolist())
                repaired += len(patch)
            heartbeat.beat(day=str(day.date()), repaired=repaired)
        except Exception as exc:
            failures.append({"day": str(day.date()), "error_type": type(exc).__name__})
            logger.exception("BTC OI repair failed for %s", day.date())
    # Today's Vision file may not be published yet. Retry only unresolved
    # timestamps inside the native REST retention window; never fill values.
    end = _closed_5m_until()
    for day in sorted({t.normalize() for t in unresolved if t >= (end - pd.Timedelta(days=29)).tz_localize(None)}):
        try:
            rest = fetch_rest_metrics_tail("BTCUSDT", contract_type="PERPETUAL", start=day.tz_localize("UTC"), end=min((day + pd.Timedelta(days=1, minutes=-5)).tz_localize("UTC"), end), logger=logger)
            patch = rest.loc[rest.time.isin(unresolved)].dropna(subset=NUMERIC_METRIC_COLUMNS)
            if not patch.empty:
                append_metrics(store, patch, "BTCUSDT")
                unresolved.difference_update(pd.to_datetime(patch.time).tolist())
                repaired += len(patch)
            heartbeat.beat(day=str(day.date()), repaired=repaired, source="rest_fallback")
        except Exception as exc:
            failures.append({"day": str(day.date()), "error_type": type(exc).__name__, "source": "rest"})
            logger.exception("BTC OI REST recovery failed for %s", day.date())
    audit = audit_symbol(store, "BTCUSDT", effective_start=pd.Timestamp("2020-09-01"), expected_end=pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(days=1))
    JsonState("audits/crypto_binance_futures_metrics_5m_BTCUSDT.json").write({"updated_at": utc_now_iso(), **audit})
    if audit.get("status") not in {"pass", "pass_with_documented_source_gaps"}:
        raise RuntimeError("BTC metrics structural audit failed")
    result = {"status": "pass" if not unresolved else "requires_repair", "missing_oi_before": before, "rows_repaired": repaired, "unresolved_times": [str(t) for t in sorted(unresolved)], "request_errors": failures, "audit_status": audit["status"]}
    logger.info("BTC OI recovery %s", result)
    return result


def audit_matrix(folder: Path) -> dict:
    import numpy as np
    frames = {feature: pd.read_parquet(folder / f"{feature}.parquet") for feature in ("open", "high", "low", "close", "volume")}
    close = frames["close"]
    for feature, frame in frames.items():
        if not frame.index.equals(close.index) or not frame.columns.equals(close.columns) or frame.index.has_duplicates:
            raise RuntimeError(f"matrix axes differ: {feature}")
        values = frame.to_numpy(dtype=float)
        if np.isinf(values).any() or (values[np.isfinite(values)] < 0).any():
            raise RuntimeError(f"invalid matrix values: {feature}")
    o, h, l, c = [frames[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close")]
    complete = np.isfinite(o) & np.isfinite(h) & np.isfinite(l) & np.isfinite(c)
    if (((h < np.maximum.reduce([o, l, c])) | (l > np.minimum.reduce([o, h, c]))) & complete).any():
        raise RuntimeError("matrix OHLC bounds failed")
    return {"status": "pass", "rows": len(close), "symbols": len(close.columns), "first": str(close.index.min()), "latest": str(close.index.max()), "features": list(frames), "hashes": {k: hashlib.sha256((folder / f"{k}.parquet").read_bytes()).hexdigest() for k in frames}}


def refresh_binance(logger, heartbeat) -> dict:
    from collectors.binance_daily_matrix import run_pipeline
    report = run_pipeline("2020-01-01", logger, top_n=400, overlap_days=5, min_history_days=365, phase_e_audit=True)
    if not report or report["status"] != "pass":
        raise RuntimeError("Binance matrix source audit failed")
    return audit_matrix(data_root() / "crypto/binance_daily_matrix")


def refresh_vn(logger, heartbeat) -> dict:
    from collectors.vn_daily import run_symbol, _effective_end_date, audit_configured_symbols
    from collectors.vn_daily_universe import configured_equity_symbols, configured_external_symbols, build_universe_report
    from collectors.vn_daily_matrix import build_matrix
    config = load_yaml("symbols.vn_daily.yml")
    symbols = configured_equity_symbols(config)
    end = _effective_end_date()
    progress = JsonState("maintenance/vn_daily_progress.json")
    previous = progress.read()
    done = previous.get("done", {}) if previous.get("end") == end else {}
    limiter = SlidingWindowRateLimiter(max_calls=config["max_calls_per_minute"], period_seconds=60)
    errors = []
    for symbol in symbols:
        if symbol in done:
            continue
        try:
            result = run_symbol(symbol, start_default=config["backfill_start"], end=end, limiter=limiter, logger=logger)
            if result == "empty_response":
                errors.append({"symbol": symbol, "error_type": "EmptyProviderResponse"})
            else:
                done[symbol] = result
            progress.write({"end": end, "done": done, "updated_at": utc_now_iso()})
            heartbeat.beat(symbol=symbol, completed_symbols=len(done), total_symbols=len(symbols))
        except Exception as exc:
            errors.append({"symbol": symbol, "error_type": type(exc).__name__})
            logger.exception("VN daily update failed: %s", symbol)
        logger.info("VN daily progress %s/%s", len(done), len(symbols))
    audit = audit_configured_symbols(symbols, progress=lambda symbol, completed, total: heartbeat.beat(activity="raw_audit", symbol=symbol, audited_symbols=completed, total_symbols=total))
    build_universe_report(equity_symbols=symbols, external_symbols=configured_external_symbols(config), as_of_date=end, write=True)
    build_matrix(logger=logger)
    matrix = audit_matrix(data_root() / "vn/equity/daily_matrix")
    return {"status": "pass" if not errors and audit["status"] == "pass" else "requires_repair", "requested_end": end, "configured_symbols": len(symbols), "completed_symbols": len(done), "outcomes": dict(done), "errors": errors, "matrix": matrix, "raw_audit_status": audit["status"]}


def publish_references(job: str) -> None:
    """Update affected source references; leave all Deribit contracts intact."""
    from storage_manifest import read_release_manifest, write_release_manifest
    ids = {"vn30_stitch": ("vn_derivatives_continuous",), "binance_daily": ("binance_daily_matrix",), "vn_daily": ("vn_stock_daily", "vn_daily_matrix"), "btc_oi": ("binance_metrics_orderbook",)}[job]
    with FileLock("manifest/storage_release"):
        manifest = read_release_manifest(data_root())
        for dataset in manifest["datasets"]:
            if dataset["dataset_id"] in ids:
                ref = f"state/maintenance/{job}.json"
                refs = dataset["source_report_reference"].split("; ")
                if ref not in refs:
                    dataset["source_report_reference"] = "; ".join(refs + [ref])
                if job == "binance_daily":
                    path = JsonState("audits/binance_daily_matrix_phase_e.json").path
                    dataset["audit_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        manifest["updated_at"] = utc_now_iso()
        write_release_manifest(data_root(), manifest)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", choices=JOBS, required=True)
    parser.add_argument("--mode", choices=("once", "live"), required=True)
    args = parser.parse_args()
    if args.job == "btc_oi" and args.mode != "once":
        parser.error("BTC OI repair is a one-shot only")
    approval = f"PRIMUS_HMD_MAINTENANCE_{args.job.upper()}_{args.mode.upper()}_APPROVED"
    if os.getenv(approval) != "approved":
        parser.error("missing job/mode-specific maintenance approval")
    service = f"maintenance_{args.job}"
    logger = setup_logging(service)
    heartbeat = Heartbeat(service)
    evidence = JsonState(f"maintenance/{args.job}.json")
    jobs = {"btc_oi": repair_btc_oi, "vn30_stitch": stitch_vn30, "binance_daily": refresh_binance, "vn_daily": refresh_vn}
    last_day = evidence.read().get("run_local_day")
    while True:
        now = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
        schedule = "08:10" if args.job == "binance_daily" else "16:35"
        due = args.mode == "once" or args.job == "vn30_stitch" or (now.strftime("%H:%M") >= schedule and last_day != now.strftime("%Y-%m-%d"))
        if args.job == "vn_daily" and args.mode == "live":
            from collectors.vn_daily import _effective_end_date
            due = now.strftime("%H:%M") >= schedule and evidence.read().get("requested_end") != _effective_end_date()
        if due:
            try:
                lock = "maintenance/vn30_cycle" if args.job == "vn30_stitch" else "maintenance/single_heavy"
                with maintenance_lock(heartbeat, lock):
                    heartbeat.beat(activity="running")
                    result = jobs[args.job](logger, heartbeat)
                result.update(job=args.job, updated_at=utc_now_iso(), run_local_day=now.strftime("%Y-%m-%d"))
                evidence.write(result)
                if result["status"] != "pass":
                    raise RuntimeError(f"maintenance {args.job} requires repair; see durable evidence")
                if args.mode == "once" or args.job == "binance_daily":
                    publish_references(args.job)
                heartbeat.beat(status="ok")
                last_day = now.strftime("%Y-%m-%d")
            except Exception as exc:
                logger.exception("Maintenance cycle failed")
                heartbeat.beat(status="error", error_type=type(exc).__name__)
                if evidence.read().get("status") != "requires_repair":
                    evidence.write({"status": "requires_repair", "job": args.job, "updated_at": utc_now_iso(), "error_type": type(exc).__name__})
                if args.mode == "once":
                    raise
        if args.mode == "once":
            break
        sleep_with_heartbeat(heartbeat, 60)


if __name__ == "__main__":
    main()
