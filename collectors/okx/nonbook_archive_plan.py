"""Pure T1 inventory from S1 catalog. No download or execution authority."""
from decimal import Decimal

from .catalog import QualificationError, bucket_ms
from .supplement_plan import START, END, archive_buckets

SCOPES = {
    "1": {("SPOT", "BETH-ETH"), ("SPOT", "ETH-USDT"), ("SWAP", "ETH-USD"),
          ("SWAP", "ETH-USDT"), ("FUTURES", "ETH-USD"), ("OPTION", "ETH-USD")},
    "2": {("FUTURES", "ETH-USD"), ("OPTION", "ETH-USD")},
}


def plan_nonbook_archives(documents):
    days = archive_buckets(START, END, module="1")
    expected = {(module, kind, scope, int(bucket_ms(str(day), module)))
        for module, scopes in SCOPES.items() for kind, scope in scopes for day in days}
    selected, observed = {}, set()
    for document in documents:
        params = document["request"]["params"]
        module = params["module"]
        if module not in SCOPES:
            continue
        for file in document["result"]["files"]:
            kind, scope = file["inst_type"], file["scope"]
            if (kind, scope) not in SCOPES[module]:
                continue  # The four S1 candle series are reused, not downloaded again.
            identity = (module, kind, scope, file["bucket_ms"])
            if identity not in expected or file["module"] != module or file["content_sha256"] is not None:
                raise QualificationError("T1 catalog date/profile/content-state drift")
            if identity in observed:
                raise QualificationError("T1 duplicate file-day identity")
            observed.add(identity)
            key = file["logical_file_key"]
            if key in selected:
                raise QualificationError("T1 logical key collision")
            selected[key] = {k:file[k] for k in ("logical_file_key", "filename", "module", "inst_type", "scope",
                "bucket_ms", "estimated_size_mb", "source_status")}
    if observed != expected:
        raise QualificationError("T1 missing exact catalog file-day identities")
    files = sorted(selected.values(), key=lambda r:(r["module"],r["inst_type"],r["scope"],r["bucket_ms"]))
    groups = []
    for module, scopes in sorted(SCOPES.items()):
        for kind, scope in sorted(scopes):
            subset = [f for f in files if (f["module"],f["inst_type"],f["scope"]) == (module,kind,scope)]
            groups.append(dict(module=module, inst_type=kind, scope=scope, files=len(subset),
                estimated_mb=str(sum((Decimal(f["estimated_size_mb"]) for f in subset), Decimal(0)))))
    pilot = [f["logical_file_key"] for f in files if f["bucket_ms"] == int(bucket_ms("2026-11-01", f["module"]))]
    return dict(status="PROPOSED_T1_NOT_EXECUTION_AUTHORITY", event_start_ms=START, event_end_ms=END,
        event_window_utc="2026-10-05T00:00:00Z/2026-11-04T00:00:00Z",
        archive_file_timezone="UTC+08:00", file_dates=[str(days[0]),str(days[-1])],
        files=files, groups=groups, file_count=len(files), pilot_file_keys=pilot,
        estimated_compressed_mb=str(sum((Decimal(f["estimated_size_mb"]) for f in files),Decimal(0))),
        estimate_is_not_measured_disk=True, old_budgets_reset=False,
        proposed_limits=dict(http_attempts=600, file_attempts=2, rest_crosscheck_attempts=24,
            interval_seconds=1.01, wall_seconds=5400, cpu_seconds=5000,
            cpu_count=2, memory_bytes=2*1024**3, response_bytes=2*1024**3,
            file_bytes=256*1024**2, output_bytes=12*1024**3),
        pilot_gate="QUALIFY_EIGHT_FILES_BEFORE_REMAINING240_NO_AUTOMATIC_RETRY_AFTER_STOP",
        output="PRIVATE_SOURCE_AND_NUMERIC_CANDIDATE_ONLY", consumer_released=False,
        raw_deleted=0, orderbook_downloads=0, permanent_updater=False,
        current_factors_backdated=False, core_ohlcv_redownloads=0)
