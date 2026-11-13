"""Independent bounded public transport for an externally approved V03 packet.

No packet launcher, retry, account/private API, unzip, conversion, publication
or raw deletion. The injected guard owns global CPU/wall/read/all-output limits;
the durable ledger additionally reserves every HTTP attempt BEFORE opening it.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, ProxyHandler, build_opener

from .catalog import CATALOG_PATH, QualificationError, epoch_ms, safe_download_url, validate_catalog_request
from .client import NoRedirect, decode_envelope
from .history_ingest import exclusive_file
from .numeric_archive import atomic_json, sync_dir
from .venue_bars import require

MIB, GIB = 1024**2, 1024**3
CEILINGS = dict(attempts=600, response_bytes=4*GIB, page_response_bytes=2*MIB,
                archive_response_bytes=512*MIB, output_bytes=12*GIB, read_bytes=16*GIB)
CORE5 = tuple(coin+'-USDT-SWAP' for coin in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE'))
FAMILIES = dict(SPOT={'BTC-USDT', 'ETH-USDT'}, SWAP={symbol[:-5] for symbol in CORE5},
                FUTURES={'BTC-USD', 'ETH-USD', 'BTC-USDT', 'ETH-USDT'})


def validate_request(path, params):
    require(isinstance(params, dict) and len(params) <= 8 and all(
        isinstance(key, str) and isinstance(value, str) and len(value) <= 256 and
        not any(ord(char) < 32 for char in value) for key, value in params.items()), 'V03_PUBLIC_PARAMS')
    if path == '/api/v5/public/instruments':
        require(set(params) == {'instType'} and params['instType'] in FAMILIES, 'V03_REGISTRY_SCOPE')
    elif path == CATALOG_PATH:
        validate_catalog_request(params)
        kind = params['instType']
        require(params['module'] == '2' and kind in FAMILIES, 'V03_MODULE2_ONLY')
        scope = params['instIdList' if kind == 'SPOT' else 'instFamilyList'].split(',')
        require(set(scope) <= FAMILIES[kind], 'V03_CATALOG_NATIVE_FAMILY_SCOPE')
    elif path == '/api/v5/market/history-candles':
        require(set(params) == {'instId', 'bar', 'limit', 'after'} and params['bar'] == '1m'
                and re.fullmatch(r'[1-9][0-9]{0,2}', params['limit']) and int(params['limit']) <= 300,
                'V03_HISTORY_MINUTE_PARAMETERS')
        symbol = params['instId']
        require(symbol in CORE5 or symbol in FAMILIES['SPOT'] or
                re.fullmatch(r'(BTC|ETH)-(USD|USDT)-[0-9]{6}', symbol), 'V03_MINUTE_NATIVE_SYMBOL_SCOPE')
        if symbol not in CORE5 and symbol not in FAMILIES['SPOT']:
            import datetime as dt
            try:
                dt.datetime.strptime(symbol.rsplit('-', 1)[1], '%y%m%d')
            except ValueError:
                raise QualificationError('V03_INVALID_DELIVERY_DATE') from None
        epoch_ms(params['after'])
    else:
        raise QualificationError('V03_PUBLIC_ROUTE_NOT_APPROVED')


class BudgetedTransport:
    """Single writer; reload counters without resetting a prior reservation.

    Pending/failed reservations forbid ANY new GET until a separately approved
    recovery handles them. Already sealed same-key archives can be verified and
    reused without GET. Reopening never clears an unknown reservation.
    ``response_bytes`` counts settled bodies; ``reserved_bytes`` remains charged
    in addition for unknown/failed attempts. Body caps leave one reserved byte
    for an overrun/EOF witness rather than reading outside the reservation.
    """
    CEILINGS = CEILINGS

    def __init__(self, root, guard, caps=None, *, clock=time.monotonic, sleep=time.sleep,
                 opener=None, wallclock=time.time):
        supplied = {} if caps is None else caps
        require(isinstance(supplied, dict) and not set(supplied)-set(self.CEILINGS), 'V03_TRANSPORT_CAP_KEYS')
        self.caps = self.CEILINGS | supplied
        require(all(type(value) is int and 0 < value <= self.CEILINGS[key]
                    for key, value in self.caps.items()) and
                min(self.caps['page_response_bytes'], self.caps['archive_response_bytes']) > 1,
                'V03_TRANSPORT_CAPS')
        self.root = Path(root).absolute()
        require(not self.root.is_symlink() and self.root.resolve() == self.root, 'V03_TRANSPORT_ROOT')
        self.guard, self.clock, self.sleep, self.wallclock = guard, clock, sleep, wallclock
        self.opener = opener if opener is not None else build_opener(ProxyHandler({}), NoRedirect())
        guard()
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = os.fdopen(os.open(self.root/'writer.lock', os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW, 0o640), 'r+')
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
            for name in ('responses', 'cache'):
                require(not (self.root/name).is_symlink(), 'V03_TRANSPORT_DIRECTORY_SYMLINK')
                (self.root/name).mkdir(exist_ok=True)
            self.budget = self.root/'budget.json'
            require(not self.budget.is_symlink(), 'V03_TRANSPORT_BUDGET_SYMLINK')
            if self.budget.exists():
                require(self.budget.stat().st_size <= 65536, 'V03_TRANSPORT_LEDGER_CAP')
                from .catalog import strict_json
                self._state = strict_json(self.budget.read_bytes())
                require(self._state.get('caps') == self.caps and self._state.get('contract') == 'v03-transport-v1',
                        'V03_TRANSPORT_BINDING_CHANGED')
                # strict_json preserves market decimals; a monotonic control
                # clock is instead restored to the original finite float domain.
                if self._state.get('last_started') is not None:
                    from decimal import Decimal
                    previous = self._state['last_started']
                    require(type(previous) in (int, float, Decimal) and math.isfinite(previous)
                            and previous >= 0, 'V03_TRANSPORT_SAVED_CLOCK')
                    self._state['last_started'] = float(previous)
            else:
                self._state = dict(contract='v03-transport-v1', caps=dict(self.caps), attempts=0,
                    response_bytes=0, reserved_bytes=0, last_started=None, pending=None)
                self._write(self.budget, self._state)
            self._validate_state()
        except BaseException:
            self.lock.close()
            raise

    @property
    def state(self):
        return json.loads(json.dumps(self._state))

    def _write(self, path, value):
        require(not path.is_symlink() and not path.with_name(path.name+'.tmp').is_symlink(),
                'V03_TRANSPORT_METADATA_SYMLINK')
        atomic_json(path, value)

    def _validate_state(self):
        require(self._state.get('caps') == self.caps, 'V03_TRANSPORT_CAP_BINDING_CHANGED')
        require(all(type(self._state.get(key)) is int and self._state[key] >= 0
                    for key in ('attempts', 'response_bytes', 'reserved_bytes')) and
                self._state['attempts'] <= self.caps['attempts'] and
                self._state['response_bytes']+self._state['reserved_bytes'] <= self.caps['response_bytes'],
                'V03_TRANSPORT_LEDGER_COUNTERS')
        require((self._state['pending'] is None) == (self._state['reserved_bytes'] == 0),
                'V03_TRANSPORT_LEDGER_PENDING')

    def close(self):
        self.lock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _guard(self):
        self.guard()
        require(self.root.resolve() == self.root and all(not (self.root/name).is_symlink()
                for name in ('responses', 'cache', 'budget.json')), 'V03_TRANSPORT_PATH_CHANGED')
        self._validate_state()
        require(math.isfinite(self.clock()), 'V03_TRANSPORT_MONOTONIC_CLOCK')

    def _output_reserve(self, reserve):
        used, seen = 0, set()
        for base, folders, files in os.walk(self.root, followlinks=False):
            for name in (*folders, *files):
                path = Path(base)/name
                require(not path.is_symlink(), 'V03_TRANSPORT_OUTPUT_SYMLINK')
                stat = path.stat()
                identity = stat.st_dev, stat.st_ino
                if identity not in seen:
                    used += max(stat.st_size, stat.st_blocks*512)
                    seen.add(identity)
        require(used+reserve+65536 <= self.caps['output_bytes'], 'V03_TRANSPORT_OUTPUT_CAP')

    def _reserve(self, purpose, reserve, target):
        self._guard()
        require(self._state['pending'] is None, 'V03_PENDING_RESERVATION_REQUIRES_APPROVED_RECOVERY')
        require(self._state['attempts'] < self.caps['attempts'] and
                self._state['response_bytes']+reserve <= self.caps['response_bytes'], 'V03_HTTP_OR_RESPONSE_CAP')
        self._output_reserve(reserve)
        previous = self._state['last_started']
        if previous is not None:
            require(type(previous) in (int, float) and math.isfinite(previous) and self.clock() >= previous,
                    'V03_TRANSPORT_CLOCK_DOMAIN_CHANGED')
            for _ in range(64):
                wait = previous+1.01-self.clock()
                if wait <= 0:
                    break
                self._guard()
                self.sleep(min(wait, 1.0))
            else:
                raise QualificationError('V03_TRANSPORT_CLOCK_NOT_ADVANCING')
        self._guard()
        number = self._state['attempts']+1
        event = dict(attempt=number, purpose=purpose, target=target,
                     reserved_bytes=reserve, status='RESERVED_BEFORE_GET')
        self._state.update(attempts=number, reserved_bytes=reserve,
                           last_started=self.clock(), pending=event)
        self._write(self.budget, self._state)
        receipt = self.root/'responses'/f'{number:05d}.json'
        exclusive_file(receipt, json.dumps(event, sort_keys=True).encode())
        return number, receipt

    def _get(self, url, *, purpose, target, reserve):
        number, receipt = self._reserve(purpose, reserve, target)
        partial = self.root/'responses'/f'{number:05d}.partial'
        final = self.root/'responses'/f'{number:05d}.{ "zip" if purpose == "archive" else "body.json"}'
        event = dict(self._state['pending'])
        total, digest = 0, hashlib.sha256()
        response = None
        try:
            request = Request(url, headers={'Accept-Encoding': 'identity',
                'Accept': 'application/zip, application/octet-stream' if purpose == 'archive' else 'application/json',
                'User-Agent': 'primus-hmd-v03/1'}, method='GET')
            try:
                response = self.opener.open(request, timeout=20)
            except HTTPError as exc:
                response = exc  # Retain bounded error bytes; never follow redirects.
            with response:
                self._guard()
                headers = response.headers
                status = getattr(response, 'status', getattr(response, 'code', None))
                if hasattr(response, 'geturl'):
                    require(response.geturl() == url, 'V03_REDIRECT_FORBIDDEN')
                content_type = headers.get_content_type()
                length = headers.get('Content-Length')
                require(headers.get('Content-Encoding', 'identity').lower() == 'identity'
                        and not headers.get('Content-Range'), 'V03_UNQUALIFIED_ENCODING_OR_RANGE')
                if length is not None:
                    require(re.fullmatch(r'[0-9]{1,12}', length) and int(length) < reserve,
                            'V03_DECLARED_RESPONSE_CAP')
                    length = int(length)
                with partial.open('xb') as sink:
                    try:
                        while True:
                            self._guard()
                            asked = min(65536, reserve-total)
                            require(asked > 0, 'V03_RESPONSE_BODY_CAP')
                            block = response.read(asked)
                            require(isinstance(block, bytes) and len(block) <= asked, 'V03_UNBOUNDED_RESPONSE_READ')
                            if not block:
                                break
                            sink.write(block)
                            digest.update(block)
                            total += len(block)
                            require(total < reserve, 'V03_RESPONSE_BODY_CAP')
                    finally:
                        sink.flush()
                        os.fsync(sink.fileno())
                require(length is None or total == length, 'V03_TRUNCATED_OR_MISMATCHED_RESPONSE')
                os.rename(partial, final)
                sync_dir(final.parent)
                event.update(http_status=status, content_type=content_type, bytes=total,
                    sha256=digest.hexdigest(), path=str(final.relative_to(self.root)),
                    observed_ms=int(self.wallclock()*1000), http_eof_checked=True)
                self._write(receipt, event)
                require(status == 200, 'V03_HTTP_ERROR_RETAINED')
                if purpose == 'archive':
                    require(content_type in {'application/zip', 'application/x-zip-compressed',
                        'application/octet-stream', 'binary/octet-stream'}, 'V03_ARCHIVE_MIME')
                    with final.open('rb') as source:
                        require(source.read(4) in {b'PK\x03\x04', b'PK\x05\x06'}, 'V03_NOT_ZIP_TRANSPORT')
                else:
                    require(content_type == 'application/json', 'V03_JSON_MIME')
                    decode_envelope(final.read_bytes())
            self._guard()
            event['status'] = 'RECEIVED_VALIDATED_TRANSPORT_ONLY'
            self._write(receipt, event)
            self._state.update(response_bytes=self._state['response_bytes']+total,
                               reserved_bytes=0, pending=None)
            self._write(self.budget, self._state)
            return final, event
        except BaseException as exc:
            code = str(exc) if isinstance(exc, QualificationError) and re.fullmatch(r'[A-Z0-9_]{1,160}', str(exc)) else type(exc).__name__
            event.update(status='FAILED_RESERVATION_RETAINED', retained_partial_bytes=total,
                failure_type=type(exc).__name__, failure_code=code)
            self._write(receipt, event)
            # An opener exception can contain signed URL queries. Never expose
            # it, its message, Retry-After URL or auth material in logs/errors.
            raise QualificationError('V03_TRANSPORT_STOP_'+code) from None

    def json(self, path, params):
        validate_request(path, params)
        final, event = self._get('https://www.okx.com'+path+'?'+urlencode(sorted(params.items())),
            purpose='json', target=dict(path=path, params=dict(params)), reserve=self.caps['page_response_bytes'])
        return final.read_bytes(), event['observed_ms']

    def archive(self, url, key):
        redacted = safe_download_url(url)
        require(isinstance(key, str) and re.fullmatch('[a-f0-9]{64}', key), 'V03_ARCHIVE_LOGICAL_KEY')
        self._guard()
        url_sha = hashlib.sha256(url.encode()).hexdigest()
        cache = self.root/'cache'/(key+'.json')
        require(not cache.is_symlink(), 'V03_ARCHIVE_CACHE_SYMLINK')
        if cache.exists():
            from .catalog import strict_json
            require(cache.stat().st_size <= 65536, 'V03_ARCHIVE_CACHE_CAP')
            saved = strict_json(cache.read_bytes())
            require(saved.get('url_sha256') == url_sha and saved.get('key') == key and
                    re.fullmatch(r'responses/[0-9]{5}\.zip', saved.get('path', '')),
                    'V03_ARCHIVE_CACHE_BINDING')
            path = self.root/saved['path']
            require(not path.is_symlink() and path.stat().st_size == saved['bytes'], 'V03_ARCHIVE_CACHE_SIZE')
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                while True:
                    self._guard()
                    block = stream.read(65536)
                    if not block:
                        break
                    digest.update(block)
            require(digest.hexdigest() == saved['sha256'], 'V03_ARCHIVE_CACHE_HASH')
            self._guard()
            return path, saved['sha256'], saved['observed_ms']
        path, event = self._get(url, purpose='archive', target=dict(key=key, url_redacted=redacted,
            url_sha256=url_sha), reserve=self.caps['archive_response_bytes'])
        saved = {field: event[field] for field in ('path', 'bytes', 'sha256', 'observed_ms')}
        saved.update(key=key, url_sha256=url_sha, transport_only_not_crc_or_units_qualified=True)
        exclusive_file(cache, json.dumps(saved, sort_keys=True).encode())
        return path, event['sha256'], event['observed_ms']
