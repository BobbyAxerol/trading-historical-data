"""Free public on-chain & DeFi historical data collectors (DefiLlama, CoinMetrics Community, BTC/ETH network)."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .common import (
    DAY_MS,
    MACRO_ONCHAIN_META_ROOT,
    ONCHAIN_ROOT,
    HttpSession,
    atomic_write_json,
    atomic_write_parquet,
    check_disk_floor,
    date_to_utc_ms,
    ms_to_iso_date,
)

REQUIRED_STABLE_SYMBOLS = ("USDT", "USDC", "DAI", "USDe", "FDUSD", "PYUSD", "TUSD", "FRAX", "USDS")
STABLE_CHAINS = (
    "Ethereum",
    "Tron",
    "Solana",
    "BSC",
    "Arbitrum",
    "Base",
    "Polygon",
    "Avalanche",
    "Optimism",
    "Sui",
)
TVL_CHAINS = (
    "Ethereum",
    "Solana",
    "BSC",
    "Arbitrum",
    "Base",
    "Tron",
    "Avalanche",
    "Polygon",
    "Sui",
    "Optimism",
    "Hyperliquid L1",
    "Bitcoin",
)
COINMETRICS_ASSETS = ("btc", "eth", "sol", "doge", "xrp", "ada", "link", "avax", "ltc", "trx")

FLAGSHIP_PROTOCOL_KEYWORDS = (
    "ethereum",
    "solana",
    "hyperliquid",
    "uniswap",
    "aave",
    "lido",
    "raydium",
    "jito",
    "sky",
    "makerdao",
    "ethena",
    "pendle",
    "aerodrome",
    "pancakeswap",
    "gmx",
    "dydx",
    "morpho",
    "compound",
    "curve",
    "pump",
    "jupiter",
    "meteora",
    "tron",
    "base",
    "bsc",
)

YIELD_POOL_TARGETS = (
    ("lido", "Ethereum", "STETH"),
    ("rocket-pool", "Ethereum", "RETH"),
    ("ethena-usde", "Ethereum", "SUSDE"),
    ("ethena", "Ethereum", "SUSDE"),
    ("aave-v3", "Ethereum", "USDT"),
    ("aave-v3", "Ethereum", "USDC"),
    ("aave-v3", "Ethereum", "WETH"),
    ("aave-v3", "Ethereum", "WBTC"),
    ("aave-v3", "Arbitrum", "USDC"),
    ("aave-v3", "Base", "USDC"),
    ("compound-v3", "Ethereum", "USDC"),
    ("compound-v3", "Ethereum", "USDT"),
    ("compound-v3", "Ethereum", "WETH"),
    ("morpho-v1", "Ethereum", "USDC"),
    ("morpho-blue", "Ethereum", "USDC"),
    ("morpho-v1", "Ethereum", "WETH"),
    ("sky-lending", "Ethereum", "SUSDS"),
    ("makerdao", "Ethereum", "SDAI"),
    ("spark", "Ethereum", "SDAI"),
    ("jito", "Solana", "JITOSOL"),
    ("jito-liquid-staking", "Solana", "JITOSOL"),
    ("kamino-lend", "Solana", "USDC"),
)

STABLE_SCHEMA = pa.schema(
    [
        ("scope", pa.string()),
        ("symbol", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("circulating_usd", pa.float64()),
        ("net_inflow_1d_usd", pa.float64()),
    ]
)

TVL_SCHEMA = pa.schema(
    [
        ("chain", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("tvl_usd", pa.float64()),
    ]
)

FUNDAMENTALS_SCHEMA = pa.schema(
    [
        ("protocol_slug", pa.string()),
        ("protocol_name", pa.string()),
        ("category", pa.string()),
        ("metric", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("value_usd", pa.float64()),
    ]
)

YIELDS_SCHEMA = pa.schema(
    [
        ("pool_id", pa.string()),
        ("project", pa.string()),
        ("chain", pa.string()),
        ("symbol", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("tvl_usd", pa.float64()),
        ("apy", pa.float64()),
        ("apy_base", pa.float64()),
        ("apy_reward", pa.float64()),
    ]
)

COINMETRICS_SCHEMA = pa.schema(
    [
        ("asset", pa.string()),
        ("metric", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("value", pa.float64()),
        ("is_derived", pa.bool_()),
    ]
)

NETWORK_SCHEMA = pa.schema(
    [
        ("metric", pa.string()),
        ("date", pa.string()),
        ("timestamp_ms", pa.int64()),
        ("known_from_ms", pa.int64()),
        ("value", pa.float64()),
        ("source", pa.string()),
    ]
)


def _finite_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def _floor_utc_day_ms(ts_ms: int) -> int:
    return (int(ts_ms) // DAY_MS) * DAY_MS


def _parse_stable_chart(payload: list[dict[str, Any]], *, scope: str, symbol: str) -> list[dict[str, Any]]:
    by_day: dict[int, float] = {}
    for row in payload:
        try:
            raw_ts = int(float(row["date"])) * 1000
        except (KeyError, TypeError, ValueError):
            continue
        day_ms = _floor_utc_day_ms(raw_ts)
        usd_block = row.get("totalCirculatingUSD") or row.get("totalCirculating") or {}
        val = _finite_float(usd_block.get("peggedUSD"))
        if val is None or val < 0:
            continue
        by_day[day_ms] = val

    out: list[dict[str, Any]] = []
    prev_val: float | None = None
    for day_ms in sorted(by_day):
        val = by_day[day_ms]
        inflow = None if prev_val is None else (val - prev_val)
        out.append(
            {
                "scope": scope,
                "symbol": symbol,
                "date": ms_to_iso_date(day_ms),
                "timestamp_ms": day_ms,
                "known_from_ms": day_ms + DAY_MS,
                "circulating_usd": val,
                "net_inflow_1d_usd": inflow,
            }
        )
        prev_val = val
    return out


def sync_defillama_stablecoins(http: HttpSession, *, out_root: Path = ONCHAIN_ROOT) -> dict[str, Any]:
    check_disk_floor()
    catalog = http.get_json("https://stablecoins.llama.fi/stablecoins?includePrices=true")
    pegged = catalog.get("peggedAssets", [])
    usd_pegged = [
        p
        for p in pegged
        if p.get("pegType") == "peggedUSD" and _finite_float((p.get("circulating") or {}).get("peggedUSD")) is not None
    ]
    usd_pegged.sort(key=lambda p: float((p.get("circulating") or {}).get("peggedUSD") or 0.0), reverse=True)

    selected: dict[str, dict[str, Any]] = {}
    seen_symbols: set[str] = set()
    for p in usd_pegged[:15]:
        sym_u = str(p.get("symbol") or "").upper()
        if sym_u and sym_u not in seen_symbols:
            selected[str(p["id"])] = p
            seen_symbols.add(sym_u)
    req_upper = {s.upper() for s in REQUIRED_STABLE_SYMBOLS}
    # usd_pegged is sorted desc by circulating mcap, so first match per symbol is the canonical flagship coin.
    for p in usd_pegged:
        sym_u = str(p.get("symbol") or "").upper()
        if sym_u in req_upper and sym_u not in seen_symbols:
            selected[str(p["id"])] = p
            seen_symbols.add(sym_u)

    asset_rows: list[dict[str, Any]] = []
    all_chart = http.get_json("https://stablecoins.llama.fi/stablecoincharts/all")
    asset_rows.extend(_parse_stable_chart(all_chart, scope="asset", symbol="ALL"))

    selected_meta: list[dict[str, Any]] = []
    for asset_id, info in sorted(selected.items(), key=lambda kv: str(kv[1].get("symbol"))):
        sym = str(info["symbol"])
        chart = http.get_json(f"https://stablecoins.llama.fi/stablecoincharts/all?stablecoin={asset_id}", allow_404=True)
        if not chart:
            continue
        parsed = _parse_stable_chart(chart, scope="asset", symbol=sym)
        asset_rows.extend(parsed)
        selected_meta.append({"id": asset_id, "symbol": sym, "name": info.get("name"), "rows": len(parsed)})

    chain_rows: list[dict[str, Any]] = []
    for chain in STABLE_CHAINS:
        chart = http.get_json(f"https://stablecoins.llama.fi/stablecoincharts/{chain}", allow_404=True)
        if not chart:
            continue
        chain_rows.extend(_parse_stable_chart(chart, scope="chain", symbol=chain))

    asset_path = out_root / "defillama_stablecoins_daily.parquet"
    chain_path = out_root / "defillama_stablecoin_chains_daily.parquet"
    asset_bytes = atomic_write_parquet(pa.Table.from_pylist(asset_rows, schema=STABLE_SCHEMA), asset_path)
    chain_bytes = atomic_write_parquet(pa.Table.from_pylist(chain_rows, schema=STABLE_SCHEMA), chain_path)
    return {
        "assets": len(selected_meta) + 1,
        "asset_rows": len(asset_rows),
        "asset_bytes": asset_bytes,
        "chain_rows": len(chain_rows),
        "chain_bytes": chain_bytes,
        "selected_assets": selected_meta,
    }


def _parse_data_chart(
    points: list[Any],
    *,
    slug: str,
    name: str,
    category: str,
    metric: str,
) -> list[dict[str, Any]]:
    by_day: dict[int, float] = {}
    for pt in points:
        if not isinstance(pt, (list, tuple)) or len(pt) < 2:
            continue
        try:
            day_ms = _floor_utc_day_ms(int(float(pt[0])) * 1000)
        except (TypeError, ValueError):
            continue
        val = _finite_float(pt[1])
        if val is None or val < 0:
            continue
        by_day[day_ms] = val
    return [
        {
            "protocol_slug": slug,
            "protocol_name": name,
            "category": category,
            "metric": metric,
            "date": ms_to_iso_date(day_ms),
            "timestamp_ms": day_ms,
            "known_from_ms": day_ms + DAY_MS,
            "value_usd": val,
        }
        for day_ms, val in sorted(by_day.items())
    ]


def sync_defillama_tvl_fees_dex(
    http: HttpSession,
    *,
    out_root: Path = ONCHAIN_ROOT,
    meta_root: Path = MACRO_ONCHAIN_META_ROOT,
) -> dict[str, Any]:
    check_disk_floor()
    tvl_rows: list[dict[str, Any]] = []
    all_tvl = http.get_json("https://api.llama.fi/v2/historicalChainTvl")
    for chain, payload in [("ALL", all_tvl)]:
        by_day: dict[int, float] = {}
        for row in payload or []:
            val = _finite_float(row.get("tvl"))
            if val is None or val < 0:
                continue
            by_day[_floor_utc_day_ms(int(row["date"]) * 1000)] = val
        for day_ms, val in sorted(by_day.items()):
            tvl_rows.append(
                {
                    "chain": chain,
                    "date": ms_to_iso_date(day_ms),
                    "timestamp_ms": day_ms,
                    "known_from_ms": day_ms + DAY_MS,
                    "tvl_usd": val,
                }
            )
    for chain in TVL_CHAINS:
        encoded = chain.replace(" ", "%20")
        payload = http.get_json(f"https://api.llama.fi/v2/historicalChainTvl/{encoded}", allow_404=True)
        if not isinstance(payload, list):
            continue
        by_day = {}
        for row in payload:
            val = _finite_float(row.get("tvl"))
            if val is None or val < 0:
                continue
            by_day[_floor_utc_day_ms(int(row["date"]) * 1000)] = val
        for day_ms, val in sorted(by_day.items()):
            tvl_rows.append(
                {
                    "chain": chain,
                    "date": ms_to_iso_date(day_ms),
                    "timestamp_ms": day_ms,
                    "known_from_ms": day_ms + DAY_MS,
                    "tvl_usd": val,
                }
            )

    tvl_bytes = atomic_write_parquet(
        pa.Table.from_pylist(tvl_rows, schema=TVL_SCHEMA), out_root / "defillama_chain_tvl_daily.parquet"
    )

    fees_ov = http.get_json(
        "https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true"
    )
    dex_ov = http.get_json(
        "https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true"
    )

    def _pick_protocols(overview: dict[str, Any], limit: int = 25) -> list[dict[str, Any]]:
        protos = overview.get("protocols", [])
        protos_sorted = sorted(protos, key=lambda p: float(p.get("total30d") or 0.0), reverse=True)
        picked: dict[str, dict[str, Any]] = {}
        for p in protos_sorted[:limit]:
            slug = p.get("slug")
            if slug:
                picked[str(slug)] = p
        for p in protos_sorted:
            slug = str(p.get("slug") or "")
            low = slug.lower()
            if slug and any(kw == low or low.startswith(kw + "-") for kw in FLAGSHIP_PROTOCOL_KEYWORDS):
                if float(p.get("total30d") or 0.0) > 100_000 and len(picked) < 35:
                    picked[slug] = p
        return list(picked.values())

    fee_protos = _pick_protocols(fees_ov, limit=25)
    dex_protos = _pick_protocols(dex_ov, limit=20)
    fund_rows: list[dict[str, Any]] = []
    registry: dict[str, Any] = {"fees_protocols": [], "dex_protocols": []}

    from .common import PublicApiError

    def _safe_llama_summary(url: str) -> dict[str, Any] | None:
        try:
            doc = http.get_json(url, allow_404=True)
            return doc if isinstance(doc, dict) else None
        except PublicApiError as exc:
            if "HTTP 400" in str(exc) and "not found" in str(exc).lower():
                return None
            raise

    for p in fee_protos:
        slug = str(p["slug"])
        name = str(p.get("name") or slug)
        cat = str(p.get("category") or "")
        fees_doc = _safe_llama_summary(f"https://api.llama.fi/summary/fees/{slug}?dataType=dailyFees")
        if fees_doc and fees_doc.get("totalDataChart"):
            fund_rows.extend(_parse_data_chart(fees_doc["totalDataChart"], slug=slug, name=name, category=cat, metric="daily_fees"))
        rev_doc = _safe_llama_summary(f"https://api.llama.fi/summary/fees/{slug}?dataType=dailyRevenue")
        if rev_doc and rev_doc.get("totalDataChart"):
            fund_rows.extend(_parse_data_chart(rev_doc["totalDataChart"], slug=slug, name=name, category=cat, metric="daily_revenue"))
        registry["fees_protocols"].append({"slug": slug, "name": name, "category": cat, "total30d": p.get("total30d")})

    for p in dex_protos:
        slug = str(p["slug"])
        name = str(p.get("name") or slug)
        cat = str(p.get("category") or "Dexs")
        dex_doc = _safe_llama_summary(f"https://api.llama.fi/summary/dexs/{slug}?dataType=dailyVolume")
        if dex_doc and dex_doc.get("totalDataChart"):
            fund_rows.extend(_parse_data_chart(dex_doc["totalDataChart"], slug=slug, name=name, category=cat, metric="daily_dex_volume"))
        registry["dex_protocols"].append({"slug": slug, "name": name, "category": cat, "total30d": p.get("total30d")})

    fund_bytes = atomic_write_parquet(
        pa.Table.from_pylist(fund_rows, schema=FUNDAMENTALS_SCHEMA),
        out_root / "defillama_protocol_fundamentals_daily.parquet",
    )
    atomic_write_json(meta_root / "defillama_registry.json", registry)
    return {
        "tvl_rows": len(tvl_rows),
        "tvl_bytes": tvl_bytes,
        "fundamentals_rows": len(fund_rows),
        "fundamentals_bytes": fund_bytes,
        "fee_protocols": len(registry["fees_protocols"]),
        "dex_protocols": len(registry["dex_protocols"]),
    }


def sync_defillama_yields(
    http: HttpSession,
    *,
    out_root: Path = ONCHAIN_ROOT,
    meta_root: Path = MACRO_ONCHAIN_META_ROOT,
) -> dict[str, Any]:
    check_disk_floor()
    pools_resp = http.get_json("https://yields.llama.fi/pools")
    pools = pools_resp.get("data", []) if isinstance(pools_resp, dict) else []

    chosen: dict[str, dict[str, Any]] = {}
    for proj, chain, sym in YIELD_POOL_TARGETS:
        matches = [
            p
            for p in pools
            if str(p.get("project") or "").lower() == proj.lower()
            and str(p.get("chain") or "").lower() == chain.lower()
            and str(p.get("symbol") or "").upper() == sym.upper()
            and _finite_float(p.get("tvlUsd")) is not None
        ]
        if not matches:
            continue
        matches.sort(key=lambda p: float(p.get("tvlUsd") or 0.0), reverse=True)
        best = matches[0]
        chosen[str(best["pool"])] = best

    rows: list[dict[str, Any]] = []
    reg_list: list[dict[str, Any]] = []
    for pool_id, info in sorted(chosen.items(), key=lambda kv: (kv[1].get("project", ""), kv[1].get("symbol", ""))):
        chart = http.get_json(f"https://yields.llama.fi/chart/{pool_id}", allow_404=True)
        pts = chart.get("data", []) if isinstance(chart, dict) else []
        by_day: dict[int, dict[str, Any]] = {}
        for pt in pts:
            ts_str = pt.get("timestamp")
            if not ts_str:
                continue
            try:
                day_ms = date_to_utc_ms(str(ts_str)[:10])
            except ValueError:
                continue
            apy = _finite_float(pt.get("apy"))
            tvl = _finite_float(pt.get("tvlUsd"))
            if apy is None and tvl is None:
                continue
            by_day[day_ms] = {
                "pool_id": pool_id,
                "project": str(info.get("project") or ""),
                "chain": str(info.get("chain") or ""),
                "symbol": str(info.get("symbol") or ""),
                "date": ms_to_iso_date(day_ms),
                "timestamp_ms": day_ms,
                "known_from_ms": day_ms + DAY_MS,
                "tvl_usd": tvl,
                "apy": apy,
                "apy_base": _finite_float(pt.get("apyBase")),
                "apy_reward": _finite_float(pt.get("apyReward")),
            }
        rows.extend(by_day[d] for d in sorted(by_day))
        reg_list.append(
            {
                "pool_id": pool_id,
                "project": info.get("project"),
                "chain": info.get("chain"),
                "symbol": info.get("symbol"),
                "tvl_usd": info.get("tvlUsd"),
                "rows": len(by_day),
            }
        )

    size_bytes = atomic_write_parquet(
        pa.Table.from_pylist(rows, schema=YIELDS_SCHEMA), out_root / "defillama_yields_daily.parquet"
    )
    atomic_write_json(meta_root / "yield_pools_registry.json", {"pools": reg_list})
    return {"pools": len(reg_list), "rows": len(rows), "bytes": size_bytes}


def select_coinmetrics_free_1d(catalog_data: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Return {asset: sorted list of community=True 1d metric names}."""
    out: dict[str, list[str]] = {}
    for item in catalog_data:
        asset = str(item.get("asset") or "").lower()
        if not asset:
            continue
        free_metrics: list[str] = []
        for m in item.get("metrics", []):
            name = str(m.get("metric") or "")
            if not name:
                continue
            if any(f.get("frequency") == "1d" and f.get("community") is True for f in m.get("frequencies", [])):
                free_metrics.append(name)
        if free_metrics:
            out[asset] = sorted(set(free_metrics))
    return out


def derive_cap_real_usd(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Compute CapRealUSD_derived = CapMrktCurUSD / CapMVRVCur (marked is_derived=True)."""
    by_key: dict[tuple[str, int], dict[str, float]] = {}
    for r in rows:
        if r["metric"] in ("CapMrktCurUSD", "CapMVRVCur") and r["value"] is not None:
            by_key.setdefault((r["asset"], r["timestamp_ms"]), {})[r["metric"]] = float(r["value"])
    derived: list[dict[str, Any]] = []
    for (asset, ts_ms), vals in sorted(by_key.items()):
        mc = vals.get("CapMrktCurUSD")
        mvrv = vals.get("CapMVRVCur")
        if mc is not None and mvrv is not None and mc > 0 and mvrv > 0:
            ratio = mc / mvrv
            if math.isfinite(ratio):
                derived.append(
                    {
                        "asset": asset,
                        "metric": "CapRealUSD_derived",
                        "date": ms_to_iso_date(ts_ms),
                        "timestamp_ms": ts_ms,
                        "known_from_ms": ts_ms + DAY_MS,
                        "value": ratio,
                        "is_derived": True,
                    }
                )
    return derived


def sync_coinmetrics_community(http: HttpSession, *, out_root: Path = ONCHAIN_ROOT) -> dict[str, Any]:
    check_disk_floor()
    assets_q = ",".join(COINMETRICS_ASSETS)
    catalog = http.get_json(f"https://community-api.coinmetrics.io/v4/catalog/assets?assets={assets_q}")
    free_map = select_coinmetrics_free_1d(catalog.get("data", []))

    all_rows: dict[tuple[str, str, int], dict[str, Any]] = {}
    summary_assets: dict[str, Any] = {}
    for asset in sorted(free_map):
        metrics = free_map[asset]
        asset_count = 0
        # Chunk metrics <= 10 per query so URLs and pages stay bounded and clean.
        for i in range(0, len(metrics), 10):
            chunk = metrics[i : i + 10]
            url: str | None = (
                "https://community-api.coinmetrics.io/v4/timeseries/asset-metrics"
                f"?assets={asset}&metrics={','.join(chunk)}&frequency=1d&page_size=10000"
            )
            while url:
                payload = http.get_json(url)
                for item in payload.get("data", []):
                    t_str = item.get("time")
                    if not t_str:
                        continue
                    ts_ms = date_to_utc_ms(str(t_str)[:10])
                    for m in chunk:
                        val = _finite_float(item.get(m))
                        if val is None:
                            continue
                        all_rows[(asset, m, ts_ms)] = {
                            "asset": asset,
                            "metric": m,
                            "date": ms_to_iso_date(ts_ms),
                            "timestamp_ms": ts_ms,
                            "known_from_ms": ts_ms + DAY_MS,
                            "value": val,
                            "is_derived": False,
                        }
                        asset_count += 1
                url = payload.get("next_page_url")
        summary_assets[asset] = {"metrics": len(metrics), "rows": asset_count}

    rows_list = [all_rows[k] for k in sorted(all_rows)]
    derived = derive_cap_real_usd(rows_list)
    rows_list.extend(derived)
    rows_list.sort(key=lambda r: (r["asset"], r["metric"], r["timestamp_ms"]))

    size_bytes = atomic_write_parquet(
        pa.Table.from_pylist(rows_list, schema=COINMETRICS_SCHEMA),
        out_root / "coinmetrics_community_1d.parquet",
    )
    return {"assets": summary_assets, "raw_and_derived_rows": len(rows_list), "derived_capreal_rows": len(derived), "bytes": size_bytes}


def sync_btc_eth_network(http: HttpSession, *, out_root: Path = ONCHAIN_ROOT) -> dict[str, Any]:
    check_disk_floor()
    btc_by_key: dict[tuple[str, str, int], dict[str, Any]] = {}

    def _put_btc(source: str, metric: str, raw_ts_s: int | float, raw_val: Any) -> None:
        val = _finite_float(raw_val)
        if val is None or val < 0:
            return
        ts_ms = _floor_utc_day_ms(int(raw_ts_s) * 1000)
        btc_by_key[(source, metric, ts_ms)] = {
            "metric": metric,
            "date": ms_to_iso_date(ts_ms),
            "timestamp_ms": ts_ms,
            "known_from_ms": ts_ms + DAY_MS,
            "value": val,
            "source": source,
        }

    mp_hash = http.get_json("https://mempool.space/api/v1/mining/hashrate/all", allow_404=True)
    if isinstance(mp_hash, dict):
        for r in mp_hash.get("hashrates", []):
            _put_btc("mempool_space", "hashrate_h_s", r.get("timestamp", 0), r.get("avgHashrate"))
        for r in mp_hash.get("difficulty", []):
            _put_btc("mempool_space", "difficulty", r.get("time", 0), r.get("difficulty"))

    mp_diff = http.get_json("https://mempool.space/api/v1/mining/difficulty-adjustments/all", allow_404=True)
    if isinstance(mp_diff, list):
        for item in mp_diff:
            if isinstance(item, list) and len(item) >= 4:
                _put_btc("mempool_space", "difficulty_adjustment_ratio", item[0], item[3])

    mp_fees = http.get_json("https://mempool.space/api/v1/mining/blocks/fees/all", allow_404=True)
    if isinstance(mp_fees, list):
        for r in mp_fees:
            _put_btc("mempool_space", "avg_block_fees_sats", r.get("timestamp", 0), r.get("avgFees"))

    for chart_name, metric in (
        ("hash-rate", "hashrate_th_s"),
        ("difficulty", "difficulty"),
        ("miners-revenue", "miners_revenue_usd"),
        ("transaction-fees-usd", "transaction_fees_usd"),
    ):
        bc = http.get_json(f"https://api.blockchain.info/charts/{chart_name}?timespan=all&format=json", allow_404=True)
        if isinstance(bc, dict):
            for pt in bc.get("values", []):
                _put_btc("blockchain_info", metric, pt.get("x", 0), pt.get("y"))

    btc_rows = [btc_by_key[k] for k in sorted(btc_by_key)]
    btc_bytes = atomic_write_parquet(
        pa.Table.from_pylist(btc_rows, schema=NETWORK_SCHEMA), out_root / "btc_network_1d.parquet"
    )

    # ETH network (Ultrasound.money EIP-1559 supply & burn, zero API key)
    eth_by_key: dict[tuple[str, str, int], dict[str, Any]] = {}
    us_supply = http.get_json("https://ultrasound.money/api/v2/fees/supply-over-time", allow_404=True)
    if isinstance(us_supply, dict):
        for bucket in ("since_merge", "since_burn", "all"):
            series = us_supply.get(bucket)
            if not isinstance(series, list):
                continue
            for pt in series:
                ts_s = pt.get("timestamp")
                val = _finite_float(pt.get("supply"))
                if not ts_s or val is None or val <= 0:
                    continue
                try:
                    day_ms = date_to_utc_ms(str(ts_s)[:10])
                except ValueError:
                    continue
                metric_name = f"eth_supply_{bucket}"
                eth_by_key[("ultrasound_money", metric_name, day_ms)] = {
                    "metric": metric_name,
                    "date": ms_to_iso_date(day_ms),
                    "timestamp_ms": day_ms,
                    "known_from_ms": day_ms + DAY_MS,
                    "value": val,
                    "source": "ultrasound_money",
                }
    us_burn = http.get_json("https://ultrasound.money/api/v2/fees/burn-rates", allow_404=True)
    if isinstance(us_burn, dict):
        for window in ("d1", "d7", "d30"):
            node = us_burn.get(window)
            if not isinstance(node, dict):
                continue
            rate = node.get("rate") or {}
            ts_s = node.get("timestamp")
            if not ts_s:
                continue
            try:
                day_ms = date_to_utc_ms(str(ts_s)[:10])
            except ValueError:
                continue
            for field, metric_suffix in (("eth_per_minute", "burn_eth_per_min"), ("usd_per_minute", "burn_usd_per_min")):
                val = _finite_float(rate.get(field))
                if val is None or val < 0:
                    continue
                mname = f"{window}_{metric_suffix}"
                eth_by_key[("ultrasound_money", mname, day_ms)] = {
                    "metric": mname,
                    "date": ms_to_iso_date(day_ms),
                    "timestamp_ms": day_ms,
                    "known_from_ms": day_ms + DAY_MS,
                    "value": val,
                    "source": "ultrasound_money",
                }

    eth_rows = [eth_by_key[k] for k in sorted(eth_by_key)]
    eth_bytes = atomic_write_parquet(
        pa.Table.from_pylist(eth_rows, schema=NETWORK_SCHEMA), out_root / "eth_network_1d.parquet"
    )
    return {
        "btc_rows": len(btc_rows),
        "btc_bytes": btc_bytes,
        "eth_rows": len(eth_rows),
        "eth_bytes": eth_bytes,
    }


def sync_all_onchain(*, http: HttpSession | None = None, out_root: Path = ONCHAIN_ROOT) -> dict[str, Any]:
    sess = http or HttpSession(requests_per_second=1.5)
    return {
        "stablecoins": sync_defillama_stablecoins(sess, out_root=out_root),
        "tvl_fees_dex": sync_defillama_tvl_fees_dex(sess, out_root=out_root),
        "yields": sync_defillama_yields(sess, out_root=out_root),
        "coinmetrics": sync_coinmetrics_community(sess, out_root=out_root),
        "btc_eth_network": sync_btc_eth_network(sess, out_root=out_root),
        "total_requests": sess.request_count,
    }
