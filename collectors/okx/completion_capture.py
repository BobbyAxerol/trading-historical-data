"""Finite owner-approved H06/H07 public capture; no books or promotion."""
import datetime as dt
import json
from pathlib import Path
import resource
import time

from .client import BudgetExceeded, RequestBudget, SourceError
from .core_history import CORE, HistoryRequest, collect, public_client
from .numeric_archive import atomic_json, sha


def run(output, *, guard, limits):
    resource.setrlimit(resource.RLIMIT_CPU, (120, 121))
    resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
    output = Path(output)
    started, end = time.monotonic(), int(time.time()*1000)
    beginning = int(dt.datetime(2017, 1, 1, tzinfo=dt.timezone.utc).timestamp()*1000)
    requests, observations, errors, histories = [], [], [], []
    def checked():
        guard()
        if time.monotonic()-started > 600:
            raise BudgetExceeded('finite capture600s cap')
        if sum(p.stat().st_size for p in output.rglob('*') if p.is_file()) > limits['output_bytes']:
            raise BudgetExceeded('candidate output cap')
    def record(event, raw):
        checked()
        name = f'response-{len(requests):04d}.json'
        if raw is not None:
            import os
            with (output/name).open('xb') as handle:
                handle.write(raw); handle.flush(); os.fsync(handle.fileno())
        requests.append(dict(event, response_file=name if raw is not None else None))
        atomic_json(output/'requests.json', dict(requests=requests))
    client = public_client(budget=RequestBudget(attempts_max=limits['public_attempts'], wall_seconds=600,
        interval_seconds=1, response_bytes_max=4*1024**2, total_bytes_max=limits['public_bytes']), recorder=record)
    metadata = [(f'rules-{name}', '/api/v5/public/instruments',
        dict(instType='SWAP' if name.endswith('-SWAP') else 'SPOT', instId=name)) for name in sorted(CORE)]
    metadata += [(f'rules-{family}-{kind}', '/api/v5/public/instruments', dict(instType=kind, instFamily=family))
                 for family in ('ETH-USD',) for kind in ('FUTURES', 'OPTION')]
    metadata += [(f'expiry-ETH-USD-{kind}', '/api/v5/public/delivery-exercise-history',
                  dict(instType=kind, instFamily='ETH-USD', limit='100')) for kind in ('FUTURES', 'OPTION')]
    metadata += [(f'borrow-summary-{ccy}', '/api/v5/finance/savings/lending-rate-summary', dict(ccy=ccy))
                 for ccy in ('BTC', 'ETH', 'USDT')]
    for name, path, params in metadata:
        try:
            checked(); rows = client.get(path, params)
            file = output/(name+'.json')
            atomic_json(file, dict(path=path, params=params, observed_at_ms=int(time.time()*1000), rows=rows,
                                  historical_backdating=False))
            observations.append(dict(name=name, path=file.name, sha256=sha(file), rows=len(rows)))
        except SourceError as exc:
            errors.append(dict(scope=name, reason=exc.code))
    specs = []
    for name in sorted(CORE):
        if name.endswith('-SWAP'):
            specs.append((HistoryRequest('funding', name, end-90*86400000, end), 4))
    for ccy in ('BTC', 'ETH', 'USDT'):
        specs.append((HistoryRequest('borrow', ccy, int(dt.datetime(2021,12,14,tzinfo=dt.timezone.utc).timestamp()*1000), end), 16))
    specs += [(HistoryRequest('bars', name, beginning, end, bar='1Dutc'), 8) for name in sorted(CORE)]
    specs += [(HistoryRequest('index', name, beginning, end, bar='1Dutc'), 8) for name in ('BTC-USD', 'ETH-USD')]
    specs += [(HistoryRequest('mark', name, beginning, end, bar='1Dutc'), 8) for name in sorted(CORE) if name.endswith('-SWAP')]
    specs += [(HistoryRequest('trades', name, end-86400000, end), 2) for name in sorted(CORE)]
    for request, pages in specs:
        name = request.kind+'-'+request.identity
        try:
            checked()
            state = collect(client, request, output/name, observed_clock=lambda: int(time.time()*1000),
                            guard=checked, max_pages=pages)
            histories.append(dict(name=name, request=request.__dict__, directory=name,
                                  status=state['status'], checkpoint_sha256=sha(output/name/'checkpoint.json'),
                                  pages=len(state['pages']), rows=sum(p['rows'] for p in state['pages'])))
            atomic_json(output/'progress.json', dict(status='CAPTURING_PUBLIC_CORE', series=len(histories),
                        attempts=client.budget.attempts, rows=sum(h['rows'] for h in histories), errors=errors))
        except SourceError as exc:
            errors.append(dict(scope=name, reason=exc.code))
        except BudgetExceeded as exc:
            errors.append(dict(scope=name, reason=str(exc))); break
        except (ValueError, KeyError) as exc:
            errors.append(dict(scope=name, reason=type(exc).__name__+':'+str(exc)))
    return dict(status='CAPTURED_CANDIDATES_WITH_EXPLICIT_LIMITS', attempts=client.budget.attempts,
                response_bytes=client.budget.received_bytes, rows=sum(h['rows'] for h in histories),
                series=len(histories), histories=histories, observations=observations, errors=errors,
                fullest_history=False, orderbook_fetches=0, consumer_released=False, raw_deleted=0,
                seconds=time.monotonic()-started)
