"""ONE owner-approved native minute replacement; no publication authority."""
import json
from urllib.parse import urlencode

from .history_ingest import exclusive_file
from .venue_bars import MINUTE, require
from .venue_minute_transport import BudgetedTransport, CEILINGS
from .venue_v03_packet import BOOT, GIB, IDENTITY_SHA, MANIFEST, MIB

APPROVAL = 'PRIMUS_HMD_OKX_V03R_20261113_APPROVED'
CORE5 = tuple(base + '-USDT-SWAP' for base in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE'))
START_MS = 1791158400000  # 2026-10-05T00:00:00Z
END_MS = 1794441600000    # 2026-11-12T00:00:00Z; half open
HARD_DEADLINE = 1794618000  # 2026-11-14T01:00:00Z = 08:00VN
LATEST_ADMISSION = HARD_DEADLINE - 2700
OLD_RESULT_SHA = 'b1343f82fcaa3d9bed04d8a41e48c4543ffbd4b542e50ebcffb086e6e70562a6'
PROBE_RESULT_SHA = '21adc016d0a6e97031c720bbf4695b36cee3fe49c0660f35f8e27e2217830ade'
REGISTRY_SHA = 'ec2b30c224f193dd1e3ba2a98e63fa0e7339485321926acb972bee109a2840f5'
OLD_CPU = 241
OLD_READ = 1091232983
OLD_OUTPUT = 4579328
OLD_RESPONSE = 3036747
PREP_CPU = 120
PREP_READ = 64 * MIB
CAPS = dict(cpus=2, memory_bytes=2*GIB, wall_seconds=2700, cpu_seconds=7200,
    attempts=1000, response_bytes=4*GIB, output_bytes=12*GIB, read_bytes=16*GIB)


def validate_native(path, params):
    require(path == '/api/v5/market/history-candles' and isinstance(params, dict)
        and set(params) == {'instId', 'bar', 'limit', 'after', 'before'}
        and all(isinstance(v, str) for v in params.values()), 'V03R_EXACT_NATIVE_ROUTE')
    require(params['instId'] in CORE5 and params['bar'] == '1m' and params['limit'] == '300'
        and params['before'] == str(START_MS-1), 'V03R_EXACT_CORE5_WINDOW')
    require(params['after'].isdigit() and START_MS < int(params['after']) <= END_MS
        and int(params['after']) % MINUTE == 0, 'V03R_EXACT_NATIVE_CURSOR')


class NativeTransport(BudgetedTransport):
    """Reuse durable reservations; ONLY this new profile permits cumulative1000."""
    CEILINGS = CEILINGS | {'attempts': 1000}

    def __init__(self, root, guard, **kwargs):
        from pathlib import Path
        guard()
        root = Path(root)
        require(not root.exists(), 'V03R_ONE_TRANSPORT_GENERATION_NO_RETRY')
        root.mkdir(parents=True)
        caps = dict(self.CEILINGS)
        state = dict(contract='v03-transport-v1', caps=caps, attempts=16,
            response_bytes=OLD_RESPONSE, reserved_bytes=0, pending=None, last_started=None,
            prior_result_sha256=OLD_RESULT_SHA, inherited_attempts=16,
            inherited_response_bytes=OLD_RESPONSE)
        exclusive_file(root/'budget.json', json.dumps(state, sort_keys=True).encode())
        super().__init__(root, guard, **kwargs)

    def json(self, path, params):
        validate_native(path, params)
        final, event = self._get('https://www.okx.com'+path+'?'+urlencode(sorted(params.items())),
            purpose='json', target=dict(path=path, params=dict(params)), reserve=self.caps['page_response_bytes'])
        return final.read_bytes(), event['observed_ms']

    def archive(self, *_):
        raise RuntimeError('V03R_ARCHIVE_NOT_APPROVED')


def coverage(journal, binding):
    """Indexed streaming unique-slot coverage; never infer completeness from min/max."""
    state = journal.state(binding)
    request = json.loads(state['request'])
    require(request['kind'] == 'minute' and request['start_ms'] == START_MS
        and request['end_ms'] == END_MS, 'V03R_COVERAGE_SCOPE')
    previous = START_MS-MINUTE
    first = last = None
    count = missing = 0
    gaps = []
    for row in journal.db.execute('SELECT event_key FROM current_events WHERE series=? ORDER BY event_key',
                                  (state['series'],)):
        journal.guard()
        stamp = int(row[0])
        require(START_MS <= stamp < END_MS and stamp % MINUTE == 0 and stamp > previous,
                'V03R_UNIQUE_ALIGNED_SLOT')
        if stamp > previous+MINUTE:
            n = (stamp-previous)//MINUTE-1
            gaps.append(dict(start_ms=previous+MINUTE, end_ms=stamp, missing_slots=n))
            missing += n
        if first is None:
            first = stamp
        previous = last = stamp
        count += 1
    if previous+MINUTE < END_MS:
        n = (END_MS-previous-MINUTE)//MINUTE
        gaps.append(dict(start_ms=previous+MINUTE, end_ms=END_MS, missing_slots=n))
        missing += n
    expected = (END_MS-START_MS)//MINUTE
    require(count+missing == expected, 'V03R_SLOT_RECONCILIATION')
    return dict(symbol=request['instrument']['inst_id'], expected_slots=expected, observed_unique_slots=count,
        missing_slots=missing, first_ms=first, last_ms=last, gap_intervals=gaps,
        cursor=state['cursor'], pages=state['pages'], source_status=state['status'],
        requested_window_complete=missing == 0 and state['status'] == 'REQUEST_BOUNDARY_REACHED',
        full_history_verified=False, consumer_released=False)
