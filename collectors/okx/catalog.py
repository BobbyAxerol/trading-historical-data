"""Catalog grammar/inventory, not a download or coverage certificate."""
from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, time, timezone, timedelta
from decimal import Decimal, InvalidOperation
from urllib.parse import urlsplit

CATALOG_PATH = "/api/v5/public/market-data-history"
MODULES = {"1", "2", "3", "4", "5", "6", "11"}
BOOK_MODULES = {"4", "5", "6"}
TYPES = {"SPOT", "SWAP", "FUTURES", "OPTION"}


class QualificationError(ValueError):
    """Malformed/unqualified input: never confirmed-empty."""


def strict_json(raw: bytes | str):
    def constant(value):
        raise ValueError("non-finite JSON number")
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result
    return json.loads(raw, parse_float=Decimal, parse_constant=constant, object_pairs_hook=pairs)


def exact_decimal(value: object, *, positive: bool = False) -> Decimal:
    if isinstance(value, (float, bool)) or not isinstance(value, (str, int, Decimal)):
        raise QualificationError("decimal must preserve source precision")
    try:
        result = Decimal(value)
    except (InvalidOperation, ValueError):
        raise QualificationError("invalid decimal") from None
    if not result.is_finite() or (positive and result <= 0):
        raise QualificationError("non-finite/non-positive decimal")
    if len(result.as_tuple().digits) > 128 or abs(result.as_tuple().exponent) > 128:
        raise QualificationError("numeric precision/scale needs an explicit bounded profile")
    return result


def epoch_ms(value: object) -> int:
    if isinstance(value, bool) or not re.fullmatch(r"[0-9]{1,16}", str(value)):
        raise QualificationError("invalid epoch milliseconds")
    return int(str(value))


def bucket_zone(module: str):
    if module not in MODULES:
        raise QualificationError("unsupported module")
    return timezone.utc if module in BOOK_MODULES else timezone(timedelta(hours=8))


def bucket_ms(day: str, module: str) -> str:
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise QualificationError("expected ISO day")
    return str(int(datetime.combine(parsed, time.min, bucket_zone(module)).timestamp() * 1000))


def validate_catalog_request(params: dict[str, str]) -> dict[str, str]:
    required = {"module", "instType", "dateAggrType", "begin", "end"}
    if not required <= params.keys() or params.keys() - required - {"instIdList", "instFamilyList"}:
        raise QualificationError("catalog fields missing/unknown")
    if not all(isinstance(v, str) for v in params.values()):
        raise QualificationError("wire parameters must be strings")
    module, kind, aggr = params["module"], params["instType"], params["dateAggrType"]
    if module not in MODULES or kind not in TYPES or aggr not in {"daily", "monthly"}:
        raise QualificationError("unsupported catalog enum")
    field = "instIdList" if kind == "SPOT" else "instFamilyList"
    other = "instFamilyList" if kind == "SPOT" else "instIdList"
    if not params.get(field) or other in params:
        raise QualificationError("spot IDs/non-spot families are exclusive")
    ids = params[field].split(",")
    if len(ids) > (1 if module == "6" and kind == "OPTION" else 10) or len(set(ids)) != len(ids):
        raise QualificationError("invalid scope count/duplicate")
    if any(not re.fullmatch(r"[A-Z0-9_-]+", x) for x in ids):
        raise QualificationError("invalid scope token")
    if "ANY" in ids and (ids != ["ANY"] or module not in {"1", "2", "3", "11"} or aggr != "daily"):
        raise QualificationError("ANY restricted to non-book daily modules")
    if module == "6" and aggr == "monthly":
        raise QualificationError("module6 has no monthly aggregation")
    if module == "3" and aggr == "daily" and params.get("instFamilyList") != "ANY":
        raise QualificationError("explicit funding family requires monthly")
    begin, end = epoch_ms(params["begin"]), epoch_ms(params["end"])
    if begin > end:
        raise QualificationError("reversed interval")
    try:
        first = datetime.fromtimestamp(begin / 1000, bucket_zone(module)).date()
        last = datetime.fromtimestamp(end / 1000, bucket_zone(module)).date()
    except (ValueError, OverflowError, OSError):
        raise QualificationError("date outside supported calendar") from None
    buckets = (last - first).days + 1 if aggr == "daily" else (last.year-first.year)*12 + last.month-first.month+1
    if buckets > 10:
        raise QualificationError("more than ten inclusive date buckets")
    return dict(params)


def safe_download_url(url: str, hosts: tuple[str, ...] = ("static.okx.com",)) -> str:
    """Validate exact origin; return only redacted URL for inventory/logging."""
    if not isinstance(url, str) or any(ord(c) <= 32 for c in url):
        raise QualificationError("unsafe URL")
    try:
        p = urlsplit(url)
        valid = p.scheme == "https" and p.hostname in hosts and p.port in (None, 443)
    except ValueError:
        raise QualificationError("unsafe URL") from None
    if not valid or p.username or p.password or p.fragment:
        raise QualificationError("unapproved archive origin")
    return f"https://{p.hostname}{p.path}" + ("?REDACTED" if p.query else "")


def decode_catalog(data: list, request: dict[str, str]) -> dict:
    validate_catalog_request(request)
    files, seen = [], {}
    scope_field = "instId" if request["instType"] == "SPOT" else "instFamily"
    requested = request[scope_field + "List"].split(",")
    for outer in data:
        if not isinstance(outer, dict) or outer.get("dateAggrType") != request["dateAggrType"] or not isinstance(outer.get("details"), list):
            raise QualificationError("unknown catalog response shape")
        for group in outer["details"]:
            if not isinstance(group, dict) or group.get("instType") != request["instType"]:
                raise QualificationError("catalog product mismatch")
            scope = group.get(scope_field)
            # Captured module11 ANY response: aggregate all-margin archive,
            # explicitly empty instId/instFamily/ccy, not an unknown spot pair.
            if request["module"] == "11" and requested == ["ANY"] and scope == "" and group.get("ccy") == "":
                scope = "ALL_MARGIN_CURRENCIES"
            if not isinstance(scope, str) or not scope or (requested != ["ANY"] and scope not in requested):
                raise QualificationError("catalog scope mismatch")
            if not isinstance(group.get("groupDetails"), list):
                raise QualificationError("missing catalog files")
            for item in group["groupDetails"]:
                if not isinstance(item, dict):
                    raise QualificationError("invalid file record")
                aliases = {k: epoch_ms(item[k]) for k in ("dateTs", "dataTs") if k in item}
                if not aliases or len(set(aliases.values())) != 1:
                    raise QualificationError("missing/conflicting dateTs/dataTs")
                name = item.get("filename")
                if not isinstance(name, str) or not name or name in {".", ".."} or any(c in name for c in "/\\\x00"):
                    raise QualificationError("unsafe archive name")
                size = exact_decimal(item.get("sizeMB"))
                if size < 0:
                    raise QualificationError("negative estimated size")
                locator = [request["module"], request["instType"], scope,
                           request["dateAggrType"], next(iter(aliases.values())), name]
                key = hashlib.sha256(json.dumps(locator, separators=(",", ":")).encode()).hexdigest()
                record = {"logical_file_key": key, "filename": name, "module": request["module"],
                          "inst_type": request["instType"], "scope": scope,
                          "bucket_ms": next(iter(aliases.values())), "date_field_aliases": aliases,
                          "estimated_size_mb": str(size), "size_basis": "PROVIDER_ESTIMATE_NOT_MEASURED",
                          "url_redacted": safe_download_url(item.get("url")), "content_sha256": None,
                          "source_status": "CATALOG_LISTED_NOT_DOWNLOADED"}
                if key in seen and seen[key] != record:
                    raise QualificationError("conflicting duplicate catalog locator")
                if key not in seen:
                    seen[key] = record
                    files.append(record)
    return {"status": "CATALOG_LISTED" if files else "NO_FILES_RETURNED_REASON_UNRESOLVED",
            "files": files, "complete_history_verified": False,
            "estimated_unique_file_mb": str(sum((Decimal(f["estimated_size_mb"]) for f in files), Decimal(0)))}
