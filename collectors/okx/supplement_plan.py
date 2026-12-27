"""H06/H07 supplement inventory and H10 overlap windows. Pure, no GET/writes.

The UTC 30-day replay window is distinct from UTC+8 archive file buckets.
Funding/borrow already published across this window are REUSED after audit;
their page-capped all-history status is not a reason to download them again.
"""
from __future__ import annotations

import datetime as dt
import math

from .catalog import CATALOG_PATH, QualificationError, bucket_ms, validate_catalog_request
from .core_history import HistoryRequest, PATHS, validate_request

UTC = dt.timezone.utc
DAY = 86400000
MINUTE = 60000
START = int(dt.datetime(2026, 10, 5, tzinfo=UTC).timestamp()) * 1000
END = int(dt.datetime(2026, 11, 4, tzinfo=UTC).timestamp()) * 1000
SPOT = ("BETH-ETH", "ETH-USDT")
SWAPS = ("ETH-USD-SWAP", "ETH-USDT-SWAP")


def archive_buckets(start_ms, end_ms, *, module):
    """Cover a half-open event interval, including both boundary file buckets."""
    if type(start_ms) is not int or type(end_ms) is not int or start_ms >= end_ms:
        raise QualificationError("invalid exact event range")
    from .catalog import bucket_zone
    zone = bucket_zone(module)
    first = dt.datetime.fromtimestamp(start_ms / 1000, zone).date()
    last = dt.datetime.fromtimestamp((end_ms - 1) / 1000, zone).date()
    return [first + dt.timedelta(days=n) for n in range((last - first).days + 1)]


def catalogs(start_ms=START, end_ms=END):
    """Only non-book catalog metadata; URLs/files are NOT downloaded here."""
    result = []
    groups = (("SPOT", "ETH-USDT,BETH-ETH"), ("SWAP", "ETH-USD,ETH-USDT"),
              ("FUTURES", "ETH-USD"), ("OPTION", "ETH-USD"))
    for module in ("1", "2", "11"):
        days = archive_buckets(start_ms, end_ms, module=module)
        for offset in range(0, len(days), 10):
            chunk = days[offset:offset + 10]
            for kind, ids in ((("SPOT", "ANY"),) if module == "11" else groups):
                params = dict(module=module, instType=kind, dateAggrType="daily",
                    begin=bucket_ms(str(chunk[0]), module), end=bucket_ms(str(chunk[-1]), module))
                params["instIdList" if kind == "SPOT" else "instFamilyList"] = ids
                validate_catalog_request(params)
                result.append(dict(path=CATALOG_PATH, params=params, download_allowed=False,
                    purpose="NON_BOOK_SOURCE_INVENTORY_NOT_FILE_ACCEPTANCE"))
    # Funding family-specific archives require MONTHLY, not daily.
    days = archive_buckets(start_ms, end_ms, module="3")
    months = sorted({d.replace(day=1) for d in days})
    for offset in range(0, len(months), 10):
        chunk = months[offset:offset + 10]
        params = dict(module="3", instType="SWAP", instFamilyList="ETH-USD,ETH-USDT",
            dateAggrType="monthly", begin=bucket_ms(str(chunk[0]), "3"), end=bucket_ms(str(chunk[-1]), "3"))
        validate_catalog_request(params)
        result.append(dict(path=CATALOG_PATH, params=params, download_allowed=False,
                           purpose="OLDER_HISTORY_PATH_NOT_REDUNDANT_30DAY_FUNDING_FETCH"))
    return result


def supplement_plan():
    histories = []
    # One past closed minute supports first-asof valuation, not future leakage.
    for kind, identities in (("mark", SWAPS), ("bars", (*SPOT, *SWAPS))):
        for identity in identities:
            request = HistoryRequest(kind, identity, START - MINUTE, END)
            request.params()
            limit = int(request.params()["limit"])
            histories.append(dict(name=f"{kind}-{identity}", request=request.__dict__,
                max_pages=math.ceil((END - START + MINUTE) / MINUTE / limit) + 1,
                expected_closed_minutes=(END - START) // MINUTE + 1,
                full_source_claim=False))
    lifecycle = [dict(path="/api/v5/public/delivery-exercise-history",
        params=dict(instType=kind, instFamily="ETH-USD", limit="10", after=str(END)),
        start_ms=START, end_ms=END, max_pages=4,
        historical_factor_backdating=False) for kind in ("OPTION", "FUTURES")]
    return dict(packet_id="okx-h06-supplement-s1-20261112", status="PROPOSED_NOT_EXECUTION_AUTHORITY",
        start_ms=START, end_ms=END, histories=histories, lifecycle=lifecycle,
        catalogs=catalogs(),
        reuse_after_exact_audit=[dict(kind=kind, identities=list(ids), start_ms=START, end_ms=END)
            for kind, ids in (("index", ("ETH-USD",)), ("funding", SWAPS), ("borrow", ("ETH", "USDT")))],
        successful_request_ceiling=sum(s["max_pages"] for s in histories) + 8 + len(catalogs()),
        # Reviewed proposal only. A new owner-approved packet/source pin is
        # necessary before any registration/GET; Q/QR cannot fund this work.
        proposed_limits=dict(attempts=1600, rate_per_second=1, wall_seconds=2100,
            cpu_seconds=1200, cpu_count=1, memory_bytes=1024**3,
            response_bytes=256*1024**2, output_bytes=1024**3),
        trades="ARCHIVE_MODULE1_DISCOVERY_FIRST_NO_MILLIONS_OF_REST_PAGES",
        factor_vintages="SOURCE_EVIDENCE_REQUIRED_CURRENT_METADATA_NEVER_BACKDATED",
        orderbook_downloads=0, raw_deletion=False, publish=False,
        permanent_updater=False, prior_budgets_reset=False)


def validate_supplement_request(path, params):
    """Exact packet scope: fail before transport on extra dates/families/IO."""
    spec = supplement_plan()
    if path == CATALOG_PATH:
        if not any(item["params"] == params for item in spec["catalogs"]):
            raise QualificationError("outside S1 exact non-book catalog")
        return
    if path == "/api/v5/public/delivery-exercise-history":
        for item in spec["lifecycle"]:
            if (set(params) == {"instType", "instFamily", "limit", "after"}
                    and all(params[k] == item["params"][k] for k in ("instType", "instFamily", "limit"))
                    and params["after"].isdigit() and START < int(params["after"]) <= END):
                return
        raise QualificationError("outside S1 lifecycle range")
    validate_request(path, params)
    for item in spec["histories"]:
        request = HistoryRequest(**item["request"])
        if (path == PATHS[request.kind] and set(params) == set(request.params())
                and all(params[k] == request.params()[k] for k in params if k != "after")
                and params["after"].isdigit() and START - MINUTE < int(params["after"]) <= END):
            return
    raise QualificationError("outside S1 history/interval")


def incremental_window(*, previous_complete_end_ms, now_ms, lag_ms, overlap_ms, max_window_ms):
    """Plan ONE causal minute-aligned catch-up window, not an infinite daemon.

    The caller advances previous_complete_end only after coverage acceptance,
    not max observed timestamp or a PAGE_CAPPED/EMPTY_UNRESOLVED response.
    """
    values = (previous_complete_end_ms, now_ms, lag_ms, overlap_ms, max_window_ms)
    if (any(type(v) is not int or v < 0 for v in values) or max_window_ms < MINUTE
            or previous_complete_end_ms % MINUTE or overlap_ms % MINUTE
            or max_window_ms % MINUTE or max_window_ms <= overlap_ms
            or previous_complete_end_ms > now_ms):
        raise QualificationError("invalid bounded incremental policy")
    eligible_end = max(0, now_ms - lag_ms) // MINUTE * MINUTE
    if eligible_end <= previous_complete_end_ms:
        return dict(status="NO_CLOSED_NEW_WINDOW", start_ms=None, end_ms=None)
    start = max(0, previous_complete_end_ms - overlap_ms)
    end = min(eligible_end, start + max_window_ms)
    return dict(status="PLANNED_NOT_STARTED", start_ms=start, end_ms=end,
        complete_frontier_may_advance_only_after_coverage=True,
        remaining_new_ms=max(0, eligible_end - end), raw_deleted=0, publish=False)
