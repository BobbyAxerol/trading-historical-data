"""Native-source-only repair of the owner's existing non-spot scopes.

No historical REST snapshot fabrication, forward fill, symbol expansion,
legacy import or Deribit operation. Every attempted archive has a proof record.
"""
from __future__ import annotations

import argparse
import hashlib
import time
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import requests

from collectors.common.env import data_root
from collectors.common.locks import FileLock
from collectors.common.logging import setup_logging
from collectors.common.manifest import Heartbeat, JsonState, utc_now_iso
from collectors.common.storage import PartitionedParquetStore, write_partition_file


def connection():
    return duckdb.connect(config={"threads": 2, "memory_limit": "512MB", "temp_directory": "/tmp", "preserve_insertion_order": False})


def scan(store, symbol, step):
    files = [str(p) for p in store.files({"symbol": symbol})]
    if not files:
        raise ValueError(f"missing accepted input for {symbol}")
    with connection() as c:
        c.from_parquet(files, hive_partitioning=False, union_by_name=True).project("time").create_view("bars")
        gaps = c.execute(f"""WITH x AS (SELECT time,lag(time) OVER(ORDER BY time) AS p FROM bars)
            SELECT p+INTERVAL '{step} minutes' AS first_missing,
              time-INTERVAL '{step} minutes' AS last_missing,
              date_diff('minute',p,time)//{step}-1 AS missing_buckets
            FROM x WHERE date_diff('minute',p,time)>{step} ORDER BY time""").fetchall()
        summary = c.execute("SELECT count(*),min(time),max(time),count(*)-count(DISTINCT time) FROM bars").fetchone()
    if summary[3]:
        raise ValueError(f"duplicate canonical timestamps for {symbol}")
    return {"rows": summary[0], "first": str(summary[1]), "latest": str(summary[2]), "gap_count": len(gaps),
            "missing_buckets": sum(int(g[2]) for g in gaps),
            "gaps": [{"start": str(a), "end": str(b), "missing_buckets": int(n)} for a, b, n in gaps]}


def gap_days(summary):
    result = set()
    for gap in summary["gaps"]:
        result.update(d.strftime("%Y-%m-%d") for d in pd.date_range(pd.Timestamp(gap["start"]).normalize(), pd.Timestamp(gap["end"]).normalize()))
    return result


def patch_metrics(existing, native, columns):
    """Only fill absent cells at the SAME timestamp; preserve every valid cell."""
    from collectors.binance_futures_metrics_5m import coalesce_metric_rows
    return coalesce_metric_rows(existing,native,columns)


def apply_native(store, symbol, native, *, metrics=False):
    """Read/merge/write under the same lock used by the existing live writer."""
    from collectors.binance_futures_metrics_5m import NUMERIC_METRIC_COLUMNS, DATASET as METRICS
    from collectors.binance_orderbook_snapshot_1h import DATASET as BOOK
    rows = values = 0
    with FileLock(f"{METRICS if metrics else BOOK}/{symbol}"):
        native = native.copy()
        native["time"] = pd.to_datetime(native["time"])
        for _, page in native.groupby([native.time.dt.year, native.time.dt.month]):
            path = store._partition_path(page.time.iloc[0], {"symbol": symbol})
            existing = pd.read_parquet(path) if path.exists() else page.iloc[:0].copy()
            if metrics:
                out, changed, filled = patch_metrics(existing, page, NUMERIC_METRIC_COLUMNS)
            else:
                new = page[~page.time.isin(existing.time)]
                out = pd.concat([existing, new], ignore_index=True).sort_values("time")
                changed, filled = len(new), 0
            if changed:
                if out.duplicated(["symbol", "time"]).any():
                    raise ValueError("native repair would create duplicate keys")
                write_partition_file(out, path)
            rows += changed
            values += filled
    return rows, values


def request_archive(session, key):
    url = "https://data.binance.vision/" + key
    for attempt in range(3):
        response = session.get(url, timeout=(10, 45))
        if response.status_code == 404:
            return None, {"url": url, "http_status": 404, "availability": "archive_not_found"}
        if response.status_code == 429 or response.status_code >= 500:
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
                continue
        response.raise_for_status()
        content = response.content
        return content, {"url": url, "http_status": response.status_code, "sha256": hashlib.sha256(content).hexdigest()}
    raise RuntimeError("native archive retries exhausted")


def repair_binance(logger, heartbeat):
    from collectors.binance_futures_metrics_5m import STORE_PARTS as MS, NUMERIC_METRIC_COLUMNS, read_vision_metrics_zip, audit_symbol
    from collectors.binance_orderbook_snapshot_1h import STORE_PARTS as BS, read_vision_book_depth_zip
    from collectors.common.config import load_yaml
    state = JsonState("maintenance/native_gap_binance.json")
    progress = JsonState("maintenance/native_gap_binance_progress.json")
    checkpoint = progress.read() or {"proofs": {}}
    session = requests.Session()
    config = load_yaml("symbols.binance_orderbook_snapshot.yml")
    reports = []
    errors = []
    for kind, symbols, parts, step in (("metrics", ("BTCUSDT", "ETHUSDT"), MS, 5), ("orderbook", ("BTCUSDT", "BTCUSDT_260925", "BTCUSDT_261225"), BS, 60)):
        store = PartitionedParquetStore(parts)
        for symbol in symbols:
            before = scan(store, symbol, step)
            days = gap_days(before)
            null_counts = None
            if kind == "metrics":
                files = [str(p) for p in store.files({"symbol": symbol})]
                nullable = " OR ".join(f"{col} IS NULL" for col in NUMERIC_METRIC_COLUMNS)
                with connection() as c:
                    days.update(str(row[0]) for row in c.execute(f"SELECT DISTINCT CAST(time AS DATE) FROM read_parquet(?,hive_partitioning=false) WHERE {nullable}", [files]).fetchall())
                # Boundary observations can be stored in the preceding archive.
                days.update((pd.Timestamp(g["start"]) - pd.Timedelta(days=1)).strftime("%Y-%m-%d") for g in before["gaps"] if pd.Timestamp(g["start"]).hour == 0)
            closed = (pd.Timestamp.now(tz="UTC").normalize() - pd.Timedelta(days=1)).strftime("%Y-%m-%d")
            days = sorted(day for day in days if before["first"][:10] <= day <= closed)
            if len(days) > 800:
                raise ValueError("repair scope exceeds reviewed per-symbol bound")
            changed_rows = changed_values = 0
            for index, day in enumerate(days):
                tag = f"{kind}/{symbol}/{day}"
                previous = checkpoint["proofs"].get(tag)
                if previous and previous.get("complete"):
                    continue
                key = f"data/futures/um/daily/{'metrics' if kind == 'metrics' else 'bookDepth'}/{symbol}/{symbol}-{'metrics' if kind == 'metrics' else 'bookDepth'}-{day}.zip"
                try:
                    content, proof = request_archive(session, key)
                    proof.update(symbol=symbol, day=day, checked_at=utc_now_iso())
                    if content is not None:
                        if kind == "metrics":
                            native = read_vision_metrics_zip(content, symbol=symbol, contract_type="PERPETUAL", source="binance_vision_usdm_metrics")
                        else:
                            native = read_vision_book_depth_zip(content, symbol=symbol, contract_type="PERPETUAL" if symbol == "BTCUSDT" else "CURRENT_QUARTER", percent_bands=config["percent_bands"], primary_band=config["primary_feature_band"], source="binance_vision_usdm_bookDepth")
                            required=["primary_bid_depth","primary_ask_depth","primary_q_bid_depth","primary_q_ask_depth"]
                            native=native.dropna(subset=required)
                            if len(native) and (not np.isfinite(native[required].to_numpy(dtype=float)).all() or (native[required]<0).any().any()):
                                raise ValueError("invalid native orderbook depth")
                            if symbol=="BTCUSDT_261225":
                                native.loc[native.time<pd.Timestamp("2026-09-25 08:00"),"contract_type"]="NEXT_QUARTER"
                        native = native[(native.time >= pd.Timestamp(before["first"])) & (native.time <= pd.Timestamp(before["latest"]))]
                        proof["normalized_native_rows"] = len(native)
                        changed, filled = apply_native(store, symbol, native, metrics=kind == "metrics") if len(native) else (0, 0)
                        proof.update(rows_changed=changed, cells_filled=filled, availability="native_archive_checked")
                        changed_rows += changed
                        changed_values += filled
                    proof["complete"] = True
                    checkpoint["proofs"][tag] = proof
                    progress.write(checkpoint)
                except Exception as exc:
                    errors.append({"target": tag, "error_type": type(exc).__name__})
                    logger.error("Native source repair failed %s: %s", tag, type(exc).__name__)
                heartbeat.beat(symbol=symbol, kind=kind, completed=index+1, total=len(days))
                if (index+1) % 20 == 0:
                    logger.info("Native repair %s %s %s/%s changed=%s cells=%s", kind, symbol, index+1, len(days), changed_rows, changed_values)
            after = scan(store, symbol, step)
            if kind == "metrics":
                audit = audit_symbol(store, symbol, effective_start=pd.Timestamp(before["first"]).normalize(), expected_end=pd.Timestamp(before["latest"]).normalize())
                JsonState(f"audits/crypto_binance_futures_metrics_5m_{symbol}.json").write({**audit, "updated_at": utc_now_iso()})
                null_counts = audit["nullable_metric_values"]
                if audit["status"] not in {"pass", "pass_with_documented_source_gaps"}:
                    raise ValueError("post-repair metrics integrity audit failed")
            JsonState(f"audits/native_gap_{kind}_{symbol}.json").write({**after, "updated_at": utc_now_iso(), "source_proof_reference": str(progress.path)})
            reports.append({"kind": kind, "symbol": symbol, "before": before, "after": after, "rows_changed": changed_rows, "cells_filled": changed_values, "native_days_checked": len(days), "nullable_metric_values": null_counts})
            state.write({"status": "running", "reports": reports, "errors": errors, "updated_at": utc_now_iso()})
    remaining = sum(r["after"]["missing_buckets"] for r in reports)
    status = "requires_repair" if errors else "pass_with_verified_source_gaps" if remaining or any(any((r["nullable_metric_values"] or {}).values()) for r in reports) else "pass"
    state.write({"status": status, "reports": reports, "errors": errors, "updated_at": utc_now_iso(), "spot_touched": False, "deribit_touched": False,
                 "note": "Remaining buckets/cells have no valid same-timestamp value in checked native archives; no forward-fill or historical REST snapshot substitution."})
    publish_reference("state/maintenance/native_gap_binance.json", ("binance_metrics_orderbook",))
    if errors:
        raise RuntimeError("native repair has unresolved request/parse errors")


def repair_metrics_rest(logger, heartbeat):
    """Owner-approved BTC/ETH native REST recovery, bounded to 29 days."""
    from collectors.binance_futures_metrics_5m import STORE_PARTS, DATASET, sync_rest_tail, audit_symbol, recent_metrics_quality, _closed_5m_until
    from collectors.common.manifest import Manifest
    store=PartitionedParquetStore(STORE_PARTS)
    manifest=Manifest(DATASET)
    state=JsonState("maintenance/native_gap_metrics_rest.json")
    end=_closed_5m_until()
    lower=end-pd.Timedelta(days=29)
    reports=[]
    for symbol in ("BTCUSDT","ETHUSDT"):
        before=scan(store,symbol,5)
        heartbeat.beat(symbol=symbol,activity="rest_recovery",window_days=29)
        changed=sync_rest_tail(symbol=symbol,contract_type="PERPETUAL",store=store,manifest=manifest,
            rest_tail_days=29,rest_overlap_hours=29*24,logger=logger)
        after=scan(store,symbol,5)
        recent=recent_metrics_quality(store,symbol,start=lower,end=end)
        audit=audit_symbol(store,symbol,effective_start=pd.Timestamp(before["first"]).normalize(),
            expected_end=(end-pd.Timedelta(days=1)).tz_convert(None).normalize())
        if audit["status"] not in {"pass","pass_with_documented_source_gaps"}:
            raise RuntimeError("post-REST metrics structural audit failed")
        JsonState(f"audits/{DATASET}_{symbol}.json").write({**audit,"updated_at":utc_now_iso()})
        older=sum(g["missing_buckets"] for g in after["gaps"] if pd.Timestamp(g["end"])<lower.tz_convert(None))
        report={"symbol":symbol,"before":before,"after":after,"rows_changed":changed,
            "rows_added":after["rows"]-before["rows"],"recent":recent,"outside_rest_retention_buckets":older,
            "nullable_metric_values":audit["nullable_metric_values"],"structural_audit_status":audit["status"]}
        reports.append(report)
        state.write({"status":"running","reports":reports,"updated_at":utc_now_iso()})
    state.write({"status":"pass_with_verified_source_gaps","reports":reports,"updated_at":utc_now_iso(),
        "window_start":str(lower),"window_end":str(end),"symbols":["BTCUSDT","ETHUSDT"],
        "spot_touched":False,"deribit_touched":False,
        "retention_source":"https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data#open-interest-statistics",
        "archive_proofs":"state/maintenance/native_gap_binance_progress.json",
        "policy":"Native data only. The remaining 2020-2025 gaps predate REST retention and were absent in checked native archives; no synthetic values."})
    publish_reference("state/maintenance/native_gap_metrics_rest.json",("binance_metrics_orderbook",))


def publish_reference(reference, ids):
    from storage_manifest import read_release_manifest, write_release_manifest
    with FileLock("manifest/storage_release"):
        manifest = read_release_manifest(data_root())
        for dataset in manifest["datasets"]:
            if dataset["dataset_id"] in ids and reference not in dataset["source_report_reference"].split("; "):
                dataset["source_report_reference"] += "; " + reference
        manifest["updated_at"] = utc_now_iso()
        write_release_manifest(data_root(), manifest)


def vn_overlap_proof(existing, candidate):
    """No price conversion: require compatible native units and recent OHLC."""
    if existing.empty:
        return {"status": "pass", "policy": "new source-native history; adapter units reviewed separately"}
    cols = ["time", "open", "high", "low", "close"]
    overlap = existing[cols].merge(candidate[cols], on="time", suffixes=("_old", "_new")).sort_values("time").tail(5)
    if len(overlap) < 3:
        return {"status": "blocked", "reason": "fewer than three overlap bars", "overlap_rows": len(overlap)}
    relative = []
    for field in cols[1:]:
        relative.extend(((overlap[field+"_new"] - overlap[field+"_old"]).abs() / overlap[field+"_old"].abs().clip(lower=1e-8)).tolist())
    maximum = max(relative)
    return {"status": "pass" if maximum <= 0.01 else "blocked", "overlap_rows": len(overlap), "max_relative_ohlc_difference": float(maximum),
            "median_close_ratio": float((overlap.close_new / overlap.close_old).median()), "policy": "preserve existing bars; native-source insert only; no scaling"}


def repair_vn_coverage(logger, heartbeat):
    from collectors.vn_daily import fetch_symbol, ConfirmedSourceNoData, _effective_end_date, audit_configured_symbols, DATASET
    from collectors.data_health_maintenance import validate_ohlcv, audit_matrix
    from collectors.vn_daily_matrix import build_matrix
    from collectors.vn_daily_universe import configured_equity_symbols, configured_external_symbols, build_universe_report
    from collectors.common.config import load_yaml
    from collectors.common.retry import SlidingWindowRateLimiter
    from collectors.common.manifest import Manifest
    accepted = JsonState("maintenance/acceptance_2026-10-12.json").read()["vn_equity"]
    symbols = sorted({item["symbol"] for item in accepted["older_provider_coverage"]} | set(accepted["source_no_data"]))
    if len(symbols) != 38:
        raise ValueError("unexpected VN source-repair scope")
    end = _effective_end_date()
    store = PartitionedParquetStore(["vn", "equity", "1d"], partition="year")
    state = JsonState("maintenance/native_gap_vn_coverage.json")
    previous = state.read()
    reports = previous.get("reports", {}) if previous.get("requested_end") == end else {}
    overrides = JsonState("maintenance/vn_daily_source_overrides.json")
    approved = overrides.read()
    limiter = SlidingWindowRateLimiter(max_calls=15, period_seconds=60)
    errors = []
    for index, symbol in enumerate(symbols):
        if reports.get(symbol, {}).get("complete"):
            continue
        files = store.files({"symbol": symbol})
        existing = pd.concat([pd.read_parquet(p) for p in files], ignore_index=True) if files else pd.DataFrame()
        start = (pd.Timestamp(existing.time.max()) - pd.Timedelta(days=30)).strftime("%Y-%m-%d") if len(existing) else "2016-01-01"
        report = {"symbol": symbol, "requested_start": start, "requested_end": end, "source": "vnstock_kbs", "checked_at": utc_now_iso()}
        try:
            native = fetch_symbol(symbol, start, end, limiter=limiter, source="vnstock_kbs")
            if native.empty:
                raise ValueError("unconfirmed empty KBS response")
            validate_ohlcv(native)
            if native.duplicated(["symbol", "time"]).any():
                raise ValueError("duplicate native KBS bars")
            proof = vn_overlap_proof(existing, native)
            report.update(overlap_proof=proof, native_rows=len(native), native_latest=str(native.time.max()), normalized_sha256=hashlib.sha256(native.drop(columns=["ingested_at"]).to_json(orient="split", date_format="iso").encode()).hexdigest())
            if proof["status"] != "pass":
                report.update(status="blocked_overlap", rows_added=0, complete=True)
            else:
                new = native[~native.time.isin(existing.time)] if len(existing) else native
                if len(new):
                    store.append(new, time_col="time", dedupe_cols=["symbol", "time"], attrs={"symbol": symbol}, lock_name=f"{DATASET}/{symbol}")
                    Manifest(DATASET).update_symbol(symbol, latest_time=str(max(existing.time.max(), native.time.max()) if len(existing) else native.time.max()), source="vnstock_kbs", source_availability="available", last_error=None, source_no_data_at=None, source_no_data_reason=None, last_success_at=utc_now_iso())
                    approved[symbol] = {"status": "approved", "source": "vnstock_kbs", "overlap_proof": proof, "evidence": "state/maintenance/native_gap_vn_coverage.json", "approved_at": utc_now_iso()}
                    overrides.write(approved)
                report.update(status="repaired" if len(new) else "same_native_coverage", rows_added=len(new), complete=True)
        except ConfirmedSourceNoData:
            report.update(status="confirmed_source_no_data", rows_added=0, complete=True)
        except Exception as exc:
            report.update(status="request_or_validation_error", error_type=type(exc).__name__, complete=False)
            errors.append(symbol)
            logger.error("KBS coverage probe failed %s: %s", symbol, type(exc).__name__)
        reports[symbol] = report
        state.write({"status": "running", "requested_end": end, "reports": reports, "errors": errors, "updated_at": utc_now_iso()})
        heartbeat.beat(symbol=symbol, completed=index+1, total=len(symbols))
        logger.info("VN native coverage %s %s added=%s (%s/%s)", symbol, report["status"], report.get("rows_added",0), index+1,len(symbols))
    config=load_yaml("symbols.vn_daily.yml")
    configured=configured_equity_symbols(config)
    audit=audit_configured_symbols(configured, progress=lambda symbol,n,total:heartbeat.beat(activity="raw_audit",symbol=symbol,completed=n,total=total))
    if audit["status"] != "pass":
        raise ValueError("VN post-source-repair structural audit failed")
    build_universe_report(equity_symbols=configured, external_symbols=configured_external_symbols(config), as_of_date=end,write=True)
    build_matrix(logger=logger)
    matrix=audit_matrix(data_root()/"vn/equity/daily_matrix")
    remaining={s:r for s,r in reports.items() if r["status"]!="repaired"}
    state.write({"status":"requires_repair" if errors else "pass_with_source_availability_limits" if remaining else "pass", "requested_end":end,"reports":reports,"errors":errors,"matrix":matrix,"raw_audit_status":audit["status"],"updated_at":utc_now_iso()})
    publish_reference("state/maintenance/native_gap_vn_coverage.json",("vn_stock_daily","vn_daily_matrix"))
    if errors:
        raise RuntimeError("VN coverage repair has unconfirmed source/validation errors")


def vn30_candidates():
    root = data_root()/"vn/futures/continuous"
    with connection() as c:
        c.from_parquet(str(root/"1m/symbol=VN30F1M/version=v1/year=*/month=*/part.parquet"),hive_partitioning=False).project("time").create_view("minute")
        c.from_parquet(str(root/"1d/symbol=VN30F1M/source=vndirect_dchart/version=v1/year=*/part.parquet"),hive_partitioning=False).project("time,volume").create_view("daily")
        candidates=c.execute("""WITH days AS (
          SELECT DISTINCT time::DATE AS day FROM daily WHERE time>='2018-01-02'
          AND volume>0 AND time::DATE <= (SELECT max(time::DATE) FROM minute)), expected AS (
          SELECT day,unnest(generate_series(day+INTERVAL '9 hours',day+INTERVAL '11 hours 29 minutes',INTERVAL '1 minute')) AS stamp FROM days
          UNION ALL SELECT day,unnest(generate_series(day+INTERVAL '13 hours',day+INTERVAL '14 hours 29 minutes',INTERVAL '1 minute')) FROM days)
          SELECT stamp FROM expected WHERE stamp NOT IN(SELECT time FROM minute) ORDER BY stamp""").fetchall()
        whole_days=c.execute("""SELECT time::DATE FROM daily WHERE time>='2018-01-02' AND volume>0
          AND time::DATE <= (SELECT max(time::DATE) FROM minute)
          AND time::DATE NOT IN(SELECT DISTINCT time::DATE FROM minute) ORDER BY time""").fetchall()
    return pd.DatetimeIndex([row[0] for row in candidates]), [str(row[0]) for row in whole_days]


def vn30_proof_reusable(proof, *, dnse_enabled):
    """A VNDIRECT proof must not suppress a newly available DNSE source."""
    return bool(proof.get("complete") and (not dnse_enabled or proof.get("dnse_status") == "native_rows"))


def repair_vn30(logger,heartbeat):
    import os
    from collectors.providers.vndirect_dchart_derivatives import VndirectDChartProvider
    from collectors.data_health_maintenance import VN_COLUMNS, validate_ohlcv, stitch_vn30
    before,whole=vn30_candidates()
    periods=sorted(set(before.strftime("%Y-%m")))
    if len(periods)>60:
        raise ValueError("VN30 repair exceeds reviewed monthly-window bound")
    state=JsonState("maintenance/native_gap_vn30_audit.json")
    previous=state.read()
    reports=previous.get("proofs",{})
    for report in reports.values():
        for proof in report.get("overlap_proofs",[]):
            proof["policy"]="preserve existing bars; native-source insert only; no scaling"
    provider=VndirectDChartProvider(timeout=30)
    repairs=PartitionedParquetStore(["vn","futures","continuous","1m","_repair_inputs"])
    source_enabled=bool(os.getenv("DNSE_API_KEY") and os.getenv("DNSE_API_SECRET_KEY"))
    dnse_blocked=None
    added=0
    errors=[]
    for index,period in enumerate(periods):
        if vn30_proof_reusable(reports.get(period,{}),dnse_enabled=source_enabled):
            continue
        start=pd.Timestamp(period+"-01")
        end=start+pd.offsets.MonthEnd()+pd.Timedelta(hours=23,minutes=59)
        target=before[before.strftime("%Y-%m")==period]
        native_result=provider.fetch(start=start,end=end,resolution="1m")
        report={"requested_start":str(start),"requested_end":str(end),"vndirect_status":native_result.status,"vndirect_http_status":native_result.http_status,"candidate_buckets":len(target),"checked_at":utc_now_iso()}
        frames=[]
        if native_result.status=="success":
            native=native_result.data.copy()
            native["time"]=native.time.dt.tz_localize(None)
            frames.append(native)
        elif native_result.status!="no_data":
            errors.append({"period":period,"source":"vndirect","status":native_result.status})
        if source_enabled and dnse_blocked is None:
            from collectors.vn_intraday_dnse import fetch_ohlc
            try:
                native=fetch_ohlc("VN30F1M",start,end,resolution="1",asset_type="derivative")
                report["dnse_status"]="native_rows" if len(native) else "empty_response_not_confirmed_absence"
                report["dnse_rows"]=len(native)
                if len(native):frames.append(native)
            except Exception as exc:
                status=getattr(getattr(exc,"response",None),"status_code",None)
                report.update(dnse_status=type(exc).__name__,dnse_http_status=status)
                if status in {401,403} or type(exc).__name__=="RuntimeError":
                    dnse_blocked={"error_type":type(exc).__name__,"http_status":status}
                else:
                    errors.append({"period":period,"source":"dnse","error_type":type(exc).__name__})
        else:
            report["dnse_status"]="source_access_blocked" if dnse_blocked else "credentials_not_in_approved_runtime"
        with connection() as c:
            existing=c.execute("SELECT time,open,high,low,close FROM read_parquet(?,hive_partitioning=false) WHERE time>=? AND time<=?",[str(data_root()/"vn/futures/continuous/1m/symbol=VN30F1M/version=v1/year=*/month=*/part.parquet"),start,end]).df()
        count=0
        for native in frames:
            native=native[(native.time>=start)&(native.time<=end)].copy()
            if native.empty:continue
            native["symbol"]="VN30F1M"
            native["source_symbol"]="VN30F1M"
            native["quality_flags"]="CONTINUOUS_ALIAS;NATIVE_GAP_RECOVERY"
            validate_ohlcv(native)
            proof=vn_overlap_proof(existing,native)
            report.setdefault("overlap_proofs",[]).append({"source":str(native.source.iloc[0]),**proof})
            if proof["status"]!="pass":continue
            new=native[native.time.isin(target)&~native.time.isin(existing.time)]
            if len(new):
                repairs.append(new[VN_COLUMNS],time_col="time",dedupe_cols=["symbol","time"],attrs={"symbol":"VN30F1M","version":"v1"},lock_name="maintenance/vn30_repair_inputs")
                count+=len(new)
                target=target[~target.isin(new.time)]
        prior_count=int(reports.get(period,{}).get("rows_recovered",0))
        report.update(rows_recovered=prior_count+count,rows_recovered_this_run=count,complete=native_result.status in {"success","no_data"})
        reports[period]=report
        added+=count
        heartbeat.beat(period=period,completed=index+1,total=len(periods),rows_recovered=added)
        state.write({"status":"running","proofs":reports,"updated_at":utc_now_iso()})
        logger.info("VN30 source verification %s/%s period=%s recovered=%s",index+1,len(periods),period,count)
    stitch=stitch_vn30(logger,heartbeat)
    JsonState("maintenance/vn30_stitch.json").write({**stitch,"updated_at":utc_now_iso()})
    after,whole_after=vn30_candidates()
    per_day={str(day.date()):int(sum(after.normalize()==day)) for day in sorted(set(after.normalize()))}
    state.write({"status":"requires_repair" if errors else "pass_with_source_availability_limits" if len(after) else "pass",
      "before_candidate_buckets":len(before),"before_whole_missing_days":whole,"after_candidate_buckets":len(after),
      "initial_before_candidate_buckets":previous.get("initial_before_candidate_buckets",previous.get("before_candidate_buckets",len(before))),
      "rows_recovered_total_from_proofs":sum(int(r.get("rows_recovered",0)) for r in reports.values()),
      "after_whole_missing_days":whole_after,"candidate_buckets_by_day":per_day,"rows_recovered_this_run":added,
      "proofs":reports,"errors":errors,"dnse_access_blocked":dnse_blocked,"updated_at":utc_now_iso(),
      "policy":"Observed positive-volume VNDIRECT daily dates; conservative 09:00-11:29 and 13:00-14:29 local minute grid only. Sparse/no-trade minute candidates are not automatically confirmed missing trades; whole missing positive-volume days are coverage holes. No auction, overnight, weekend or synthetic minute assumptions.",
      "original_inputs_preserved":True})
    publish_reference("state/maintenance/native_gap_vn30_audit.json",("vn_derivatives_continuous",))
    if errors:raise RuntimeError("VN30 repair has unresolved source request errors")


def main():
    import os
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", choices=("binance", "vn_coverage", "vn30_audit", "metrics_rest"), required=True)
    args = parser.parse_args()
    if os.getenv(f"PRIMUS_HMD_NATIVE_GAP_{args.job.upper()}_APPROVED") != "approved":
        parser.error("missing exact native-gap repair approval")
    logger = setup_logging("native_gap_" + args.job)
    heartbeat = Heartbeat("native_gap_" + args.job)
    heartbeat.beat(activity="waiting_for_maintenance_lock")
    logger.info("Waiting for shared maintenance lock; native-only job=%s",args.job)
    with FileLock("maintenance/single_heavy"):
        heartbeat.beat(activity="running")
        if args.job == "binance":
            repair_binance(logger, heartbeat)
        elif args.job == "vn_coverage":
            repair_vn_coverage(logger,heartbeat)
        elif args.job == "metrics_rest":
            repair_metrics_rest(logger,heartbeat)
        else:
            repair_vn30(logger,heartbeat)
    heartbeat.beat(status="ok")


if __name__ == "__main__":
    main()
