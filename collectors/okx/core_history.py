"""H06 public market/financial histories. Bounded, disk-before-cursor pages.

Source roles are explicit: realizedRate is settlement; fundingRate in history
is a retrospective prediction, never an observed historical forecast vintage.
All historical knowledge times use a labelled event-time assumption; actual
observation/publication time is retained separately. No keys/private requests.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re

from .catalog import QualificationError, epoch_ms, exact_decimal
from .client import PublicMetadataClient
from .numeric_archive import atomic_json, sha

CORE = {'BTC-USDT', 'ETH-USDT', 'BETH-ETH', 'BTC-USDT-SWAP',
        'BTC-USD-SWAP', 'ETH-USDT-SWAP', 'ETH-USD-SWAP'}
CURRENCIES = {'BTC', 'ETH', 'USDT'}
PATHS = {
    'funding': '/api/v5/public/funding-rate-history',
    'borrow': '/api/v5/finance/savings/lending-rate-history',
    'bars': '/api/v5/market/history-candles',
    'index': '/api/v5/market/history-index-candles',
    'mark': '/api/v5/market/history-mark-price-candles',
    'trades': '/api/v5/market/history-trades',
}


def validate_request(path, params):
    if (not isinstance(params, dict) or not all(isinstance(k, str) and isinstance(v, str)
            and len(v) <= 128 and not any(ord(c) < 32 for c in v) for k, v in params.items())):
        raise QualificationError('invalid public parameters')
    if path in PATHS.values():
        kind = next(k for k, p in PATHS.items() if p == path)
        key = 'ccy' if kind == 'borrow' else 'instId'
        allowed = {key, 'limit', 'after'} | ({'bar'} if kind in {'bars', 'index', 'mark'} else set())
        if kind == 'trades':
            allowed.add('type')
        universe = CURRENCIES if kind == 'borrow' else ({'BTC-USD', 'ETH-USD'} if kind == 'index' else CORE)
        maximum = 400 if kind == 'funding' else 300 if kind == 'bars' else 100
        if (set(params) - allowed or params.get(key) not in universe
                or not re.fullmatch(r'[1-9][0-9]*', params.get('limit', ''))
                or int(params['limit']) > maximum):
            raise QualificationError('unsupported history scope/limit')
        if kind in {'funding', 'mark'} and not params[key].endswith('-SWAP'):
            raise QualificationError('swap required')
        if kind in {'bars', 'mark', 'index'} and params.get('bar') not in {'1m', '1Dutc'}:
            raise QualificationError('explicit supported bar required')
        if 'after' in params:
            epoch_ms(params['after'])
        if kind == 'trades' and (params.get('type') not in {'1', '2'}
                or (params.get('type') == '2' and 'after' not in params)):
            raise QualificationError('timestamp seed needs explicit upper bound; subsequent pages use trade IDs')
        return
    if path == '/api/v5/public/instruments':
        if (set(params) - {'instType', 'instFamily', 'instId'} or params.get('instType') not in {'SPOT', 'SWAP', 'FUTURES', 'OPTION'}
                or (params.get('instType') in {'FUTURES', 'OPTION'} and params.get('instFamily') not in {'ETH-USD', 'BTC-USD'})):
            raise QualificationError('unsupported registry scope')
        return
    if path == '/api/v5/public/delivery-exercise-history':
        if set(params) != {'instType', 'instFamily', 'limit'} or params['instType'] not in {'OPTION', 'FUTURES'} or params['instFamily'] not in {'ETH-USD', 'BTC-USD'} or params['limit'] != '100':
            raise QualificationError('unsupported expiry scope')
        return
    if path == '/api/v5/finance/savings/lending-rate-summary':
        if set(params) != {'ccy'} or params['ccy'] not in CURRENCIES:
            raise QualificationError('unsupported public currency')
        return
    raise QualificationError('route is not in H06/H07 public GET allowlist')


def public_client(**kwargs):
    return PublicMetadataClient(validator=validate_request, **kwargs)


@dataclass(frozen=True)
class HistoryRequest:
    kind: str
    identity: str
    start_ms: int
    end_ms: int
    bar: str = '1m'

    def params(self, after=None):
        if self.kind not in PATHS or type(self.start_ms) is not int or type(self.end_ms) is not int or self.start_ms >= self.end_ms:
            raise QualificationError('invalid history interval')
        params = {('ccy' if self.kind == 'borrow' else 'instId'): self.identity,
                  'limit': '400' if self.kind == 'funding' else '300' if self.kind == 'bars' else '100'}
        if self.kind in {'bars', 'index', 'mark'}:
            params['bar'] = self.bar
        if self.kind == 'trades':
            # Seek once by exclusive upper timestamp, then page by IDs. Starting
            # at "latest" can spend a finite budget on newer trades only.
            # Never use timestamp+1ms between pages: same-ms trades must survive.
            params['type'] = '2' if after is None else '1'
            params['after'] = str(self.end_ms if after is None else after)
        else:
            params['after'] = str(self.end_ms if after is None else after)
        validate_request(PATHS[self.kind], params)
        return params


def normalize(row, request, *, observed_ms, source_sha256):
    """Return exact-decimal string rows, keeping original payload and units."""
    kind, identity = request.kind, request.identity
    stamp = epoch_ms(row[0] if isinstance(row, list) else row['fundingTime' if kind == 'funding' else 'ts'])
    result = dict(venue='OKX', entity='OKX_GLOBAL_PUBLIC', instrument=None if kind == 'borrow' else identity,
                  currency=identity if kind == 'borrow' else None, event_ts_ms=stamp,
                  observed_at_ms=observed_ms, known_from_ms=stamp,
                  known_time_basis='HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION',
                  source_endpoint=PATHS[kind], source_sha256=source_sha256,
                  native_rate=None, native_rate_basis=None, rate_role=None, series_kind=kind,
                  capacity_observed=False, raw_json=json.dumps(row, sort_keys=True, separators=(',', ':')))
    def dec(value, *, positive=False):
        return str(exact_decimal(value, positive=positive))
    if kind == 'funding':
        if row.get('instId') != identity:
            raise QualificationError('funding identity mismatch')
        if row.get('realizedRate') in ('', None):
            raise QualificationError('FUNDING_SETTLEMENT_MISSING; predicted rate cannot substitute')
        result.update(series_kind='settlement', rate_role='settled_funding',
                      native_rate=dec(row['realizedRate']), native_rate_basis='PER_SETTLEMENT',
                      source_rate_field='realizedRate', predicted_rate_retrospective=dec(row['fundingRate']))
    elif kind == 'borrow':
        if row.get('ccy') != identity:
            raise QualificationError('borrow currency mismatch')
        rate = exact_decimal(row['rate'])
        if rate < 0:
            raise QualificationError('negative public borrowing rate')
        result.update(rate_role='public_borrow', native_rate=str(rate), native_rate_basis='ANNUAL',
                      product_scope='public_savings_borrow_reference', source_rate_field='rate',
                      lending_rate=dec(row['lendingRate']), annualization_convention_id=None)
    elif kind in {'bars', 'index', 'mark'}:
        length = 9 if kind == 'bars' else 6
        if len(row) != length or row[-1] not in {'0', '1'}:
            raise QualificationError('candle schema drift')
        if row[-1] != '1':
            return None
        o, h, l, c = [exact_decimal(v, positive=True) for v in row[1:5]]
        if not l <= min(o, c) <= max(o, c) <= h:
            raise QualificationError('invalid candle prices')
        duration = 60000 if request.bar == '1m' else 86400000
        if stamp + duration > request.end_ms or stamp % duration:
            return None
        result.update(open=str(o), high=str(h), low=str(l), close=str(c), bar=request.bar,
                      known_from_ms=stamp+duration, price_role=kind.upper())
        if kind == 'bars':
            values = [exact_decimal(v) for v in row[5:8]]
            if min(values) < 0:
                raise QualificationError('negative candle volume')
            result.update(volume=str(values[0]), volume_ccy=str(values[1]), volume_quote=str(values[2]),
                          native_quantity_unit='CONTRACTS' if identity.endswith('-SWAP') else identity.split('-')[0])
    else:
        if row.get('instId') != identity or row.get('side') not in {'buy', 'sell'} or not str(row.get('tradeId', '')).isdigit():
            raise QualificationError('trade identity/side/key schema')
        result.update(trade_id=row['tradeId'], price=dec(row['px'], positive=True),
                      quantity=dec(row['sz'], positive=True), aggressor_side=row['side'],
                      native_quantity_unit='CONTRACTS' if identity.endswith('-SWAP') else identity.split('-')[0],
                      mechanism='SOURCE_'+str(row.get('source', 'UNKNOWN')))
    result['event_key'] = hashlib.sha256(json.dumps([kind, identity, row.get('tradeId') if isinstance(row, dict) and kind == 'trades' else stamp]).encode()).hexdigest()
    return result


def collect(client, request, output, *, observed_clock, guard, max_pages=32):
    """Finite paged candidate, one fsynced page before cursor checkpoint.

    Empty pages are SOURCE_EMPTY_UNRESOLVED, not historical completeness.
    Trades seek at the exclusive end timestamp once, then preserve same-ms
    transactions with trade-ID continuation (never timestamp+1ms).
    """
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    request.params()
    binding = hashlib.sha256(json.dumps(request.__dict__, sort_keys=True).encode()).hexdigest()
    checkpoint = output/'checkpoint.json'
    state = dict(binding=binding, after=None, pages=[], status='IN_PROGRESS')
    if checkpoint.exists():
        state = json.loads(checkpoint.read_text())
        if state['binding'] != binding:
            raise QualificationError('history checkpoint request mismatch')
        for ref in state['pages']:
            if sha(output/ref['path']) != ref['sha256']:
                raise QualificationError('durable page changed')
        if state['status'] in {'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'}:
            return state
    after = state['after']
    for _ in range(max_pages):
        guard()
        data = client.get(PATHS[request.kind], request.params(after))
        observed = observed_clock()
        body = json.dumps(data, sort_keys=True, separators=(',', ':')).encode()
        raw_sha = hashlib.sha256(body).hexdigest()
        if not data:
            state['status'] = 'SOURCE_EMPTY_UNRESOLVED'
            atomic_json(checkpoint, state)
            return state
        normalized = [normalize(r, request, observed_ms=observed, source_sha256=raw_sha) for r in data]
        stamps = [epoch_ms(r[0] if isinstance(r, list) else r['fundingTime' if request.kind == 'funding' else 'ts']) for r in data]
        next_after = min(int(r['tradeId']) for r in data) if request.kind == 'trades' else min(stamps)
        if after is not None and next_after >= int(after):
            raise QualificationError('PAGINATION_NO_PROGRESS')
        if request.kind != 'trades' and max(stamps) >= (request.end_ms if after is None else int(after)):
            raise QualificationError('NON_EXCLUSIVE_OR_REVISED_PAGE_BOUNDARY')
        selected = [r for r in normalized if r is not None and request.start_ms <= r['event_ts_ms'] < request.end_ms]
        keys = [r['event_key'] for r in selected]
        if len(set(keys)) != len(keys):
            raise QualificationError('DUPLICATE_SOURCE_KEYS_OR_CONFLICTING_REVISION')
        filename = f'page-{len(state["pages"]):06d}.json'
        page = dict(request=request.__dict__, response_sha256=raw_sha, raw=data, rows=selected,
                    observed_at_ms=observed, after=next_after)
        atomic_json(output/filename, page)
        state['pages'].append(dict(path=filename, sha256=sha(output/filename), rows=len(selected)))
        state['after'] = after = next_after
        state['status'] = 'REQUEST_BOUNDARY_REACHED' if min(stamps) <= request.start_ms else 'PAGE_BUDGET_REACHED'
        guard()
        atomic_json(checkpoint, state)
        if state['status'] == 'REQUEST_BOUNDARY_REACHED':
            return state
    return state
