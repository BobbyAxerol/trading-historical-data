"""Deterministic Top-30 USDT-M perpetual universe selection (pinning CORE9 first)."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from .common import BV_ROOT, CORE9_UM, atomic_write_json

STABLE_EXCLUDE = frozenset({"USDCUSDT", "FDUSDUSDT", "TUSDUSDT", "USDPUSDT", "DAIUSDT", "EURUSDT", "BUSDUSDT", "USTCUSDT"})
UNIVERSE_PATH = BV_ROOT / "_metadata/universe.json"


def select_top30_um(*, force_refresh: bool = False, out_path: Path = UNIVERSE_PATH) -> dict[str, Any]:
    if out_path.exists() and not force_refresh:
        return json.loads(out_path.read_text(encoding="utf-8"))

    sess = requests.Session()
    sess.headers["User-Agent"] = "primus-hmd-binance-vision/1.0"
    info = sess.get("https://fapi.binance.com/fapi/v1/exchangeInfo", timeout=20).json()
    trading_perps = {
        s["symbol"]
        for s in info.get("symbols", [])
        if s.get("contractType") == "PERPETUAL"
        and s.get("quoteAsset") == "USDT"
        and s.get("status") == "TRADING"
        and s["symbol"] not in STABLE_EXCLUDE
    }
    tickers = sess.get("https://fapi.binance.com/fapi/v1/ticker/24hr", timeout=20).json()
    ranked = [
        (float(t.get("quoteVolume") or 0.0), t["symbol"])
        for t in tickers
        if t.get("symbol") in trading_perps
    ]
    ranked.sort(key=lambda x: (-x[0], x[1]))

    selected: list[str] = list(CORE9_UM)
    for _, sym in ranked:
        if sym not in selected:
            selected.append(sym)
        if len(selected) >= 30:
            break

    doc = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "selection_basis": "CORE9_PINNED_PLUS_LIVE_24H_QUOTE_VOLUME",
        "top30_um": selected,
        "top20_um": selected[:20],
        "core9_um": list(CORE9_UM),
    }
    atomic_write_json(out_path, doc)
    return doc


def main() -> int:
    doc = select_top30_um(force_refresh=True)
    print(json.dumps(doc, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
