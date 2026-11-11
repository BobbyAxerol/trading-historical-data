"""Public GET only, bounded single-worker qualification transport (stdlib)."""
from __future__ import annotations

import hashlib
import random
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .catalog import CATALOG_PATH, QualificationError, epoch_ms, strict_json, validate_catalog_request


class BudgetExceeded(QualificationError):
    pass


class SourceError(QualificationError):
    def __init__(self, code: str, *, retryable: bool = False, retry_after: float = 0):
        super().__init__(code)
        self.code, self.retryable, self.retry_after = code, retryable, retry_after


def decode_envelope(raw: bytes) -> list:
    try:
        body = strict_json(raw)
    except (ValueError, UnicodeError):
        raise SourceError("MALFORMED_JSON") from None
    if not isinstance(body, dict) or not isinstance(body.get("code"), str):
        raise SourceError("UNKNOWN_ENVELOPE")
    if body["code"] != "0":
        raise SourceError("BUSINESS_" + body["code"], retryable=body["code"] in {"50011", "50040"})
    if not isinstance(body.get("data"), list):
        raise SourceError("MISSING_DATA_ARRAY")
    return body["data"]


def retry_after_seconds(value: str | None, now: datetime | None = None) -> float:
    if value is None:
        return 0
    try:
        result = float(value)
    except ValueError:
        try:
            parsed = parsedate_to_datetime(value)
            if parsed.tzinfo is None:
                return 0
            result = (parsed - (now or datetime.now(timezone.utc))).total_seconds()
        except (TypeError, ValueError, OverflowError):
            return 0
    if result != result or result == float("inf"):
        raise SourceError("UNBOUNDED_RETRY_AFTER")
    return max(0, result)


def validate_public_request(path: str, params: dict[str, str]) -> None:
    if not isinstance(params, dict) or not all(isinstance(v, str) and len(v) <= 256 and not any(ord(c) < 32 for c in v) for v in params.values()):
        raise QualificationError("invalid public parameter")
    if path == CATALOG_PATH:
        validate_catalog_request(params)
    elif path == "/api/v5/public/instruments":
        if params.keys() - {"instType", "instFamily", "instId"} or params.get("instType") not in {"SPOT", "SWAP", "FUTURES", "OPTION"}:
            raise QualificationError("invalid instrument request")
        if params["instType"] == "OPTION" and not params.get("instFamily"):
            raise QualificationError("option family required")
    elif path == "/api/v5/market/history-index-candles":
        if params.keys() != {"instId", "bar", "limit", "after"} or params["instId"] != "ETH-USD" or params["bar"] != "1m" or params["limit"] != "100":
            raise QualificationError("unapproved index reference request")
        epoch_ms(params["after"])
    elif path == "/api/v5/public/convert-contract-coin":
        if params.keys() != {"instId", "type", "sz"} or not re.fullmatch(r"ETH-USD-\d{6}-\d+(?:\.\d+)?-[CP]", params["instId"]) or params["type"] != "2" or params["sz"] not in {"1", "10"}:
            raise QualificationError("unapproved current option conversion fixture")
    elif path == "/api/v5/public/instrument-tick-bands":
        if params != {"instType":"OPTION","instFamily":"ETH-USD"}:
            raise QualificationError("unapproved tick band scope")
    elif path == "/api/v5/public/delivery-exercise-history":
        if params != {"instType":"OPTION","instFamily":"ETH-USD","limit":"100"}:
            raise QualificationError("unapproved expiry history scope")
    else:
        raise QualificationError("route not in H02 public metadata allowlist")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def public_get(url: str, timeout: float, max_bytes: int) -> tuple[bytes, dict]:
    """No env proxies/auth, automatic redirects, cookies or private headers."""
    req = Request(url, headers={"Accept": "application/json", "Accept-Encoding": "identity",
                                "User-Agent": "primus-hmd-h02-qualification/1"}, method="GET")
    try:
        with build_opener(ProxyHandler({}), NoRedirect()).open(req, timeout=timeout) as response:
            kind = response.headers.get_content_type()
            if kind != "application/json":
                raise SourceError("NON_JSON_CONTENT_TYPE")
            raw = response.read(max_bytes + 1)
            if len(raw) > max_bytes:
                raise BudgetExceeded("metadata response byte cap")
            return raw, {"http_status": response.status, "content_type": kind}
    except HTTPError as exc:
        # Keep bounded error evidence too. HTTP200/business success and an HTTP
        # failure must remain distinct even if both contain a JSON envelope.
        with exc:
            raw = exc.read(max_bytes + 1)
            if len(raw) > max_bytes:
                raise BudgetExceeded("metadata error response byte cap")
            return raw, {"http_status": exc.code, "content_type": exc.headers.get_content_type(),
                         "retry_after": retry_after_seconds(exc.headers.get("Retry-After"))}
    except (URLError, TimeoutError, OSError):
        raise SourceError("NETWORK_TIMEOUT_OR_TRANSPORT", retryable=True) from None


@dataclass
class RequestBudget:
    attempts_max: int = 40
    wall_seconds: float = 600
    interval_seconds: float = 1
    response_bytes_max: int = 4 * 1024 * 1024
    total_bytes_max: int = 64 * 1024 * 1024
    attempts: int = 0
    received_bytes: int = 0


class PublicMetadataClient:
    def __init__(self, *, budget: RequestBudget | None = None, transport=public_get,
                 clock: Callable = time.monotonic, sleep: Callable = time.sleep,
                 recorder: Callable = lambda event, raw: None, validator=validate_public_request):
        self.budget = budget or RequestBudget()
        self.transport, self.clock, self.sleep, self.recorder = transport, clock, sleep, recorder
        self.validator = validator
        self.started = clock()
        self.last_started = None

    def _wait(self, seconds: float) -> None:
        if self.clock() + seconds - self.started >= self.budget.wall_seconds:
            raise BudgetExceeded("metadata wall cap")
        if seconds > 0:
            self.sleep(seconds)

    def get(self, path: str, params: dict[str, str]) -> list:
        self.validator(path, params)
        url = "https://openapi.okx.com" + path + "?" + urlencode(sorted(params.items()))
        for local_attempt in range(2):
            if self.budget.attempts >= self.budget.attempts_max:
                raise BudgetExceeded("total HTTP attempt cap")
            self._wait(0 if self.last_started is None else max(0, self.last_started + self.budget.interval_seconds - self.clock()))
            remaining = self.budget.total_bytes_max - self.budget.received_bytes
            if remaining <= 0:
                raise BudgetExceeded("aggregate response bytes")
            self.last_started = self.clock()
            self.budget.attempts += 1
            event = {"path": path, "params": dict(params), "attempt": self.budget.attempts,
                     "observed_at": datetime.now(timezone.utc).isoformat()}
            raw = None
            try:
                timeout = min(10, self.budget.wall_seconds - (self.clock() - self.started))
                raw, headers = self.transport(url, timeout, min(remaining, self.budget.response_bytes_max))
                if len(raw) > min(remaining, self.budget.response_bytes_max):
                    raise BudgetExceeded("response bytes")
                self.budget.received_bytes += len(raw)
                event.update(headers)
                event.update(response_sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw))
                status = headers.get("http_status", 200)
                if status != 200:
                    raise SourceError(f"HTTP_{status}", retryable=status == 429 or 500 <= status <= 599,
                                      retry_after=headers.get("retry_after", 0))
                result = decode_envelope(raw)
                event["status"] = "OK_EMPTY_UNRESOLVED" if not result else "OK"
            except SourceError as exc:
                event.update(status="ERROR", error_code=exc.code)
                event["elapsed_seconds"] = self.clock() - self.last_started
                self.recorder(event, raw)
                if not exc.retryable or local_attempt == 1:
                    raise
                delay = max(random.uniform(0, 2 ** local_attempt), exc.retry_after)
                if delay > 30:
                    raise BudgetExceeded("Retry-After exceeds approved wait; stop, never retry early")
                self._wait(delay)
                continue
            except BudgetExceeded as exc:
                event.update(status="BUDGET_STOP", error_code=str(exc),
                             elapsed_seconds=self.clock() - self.last_started)
                self.recorder(event, raw)
                raise
            event["elapsed_seconds"] = self.clock() - self.last_started
            self.recorder(event, raw)
            return result
        raise AssertionError("unreachable")
