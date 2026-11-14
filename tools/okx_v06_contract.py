"""Approved V06 constants and bounded metadata-only input qualification.

No network, runtime mutation, publication or old packet quota reuse.
"""
from dataclasses import asdict
import datetime as dt
import hashlib
import json
from pathlib import Path
import sqlite3

from collectors.okx.catalog import QualificationError
from collectors.okx.client import decode_envelope
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import Instrument, MINUTE, crypto_registry_scope, require
from collectors.okx.venue_full_history_plan import native_history_plan, metric_recent_plan
from collectors.okx.venue_minute_plan import AcceptedInterval

GIB, MIB = 1024**3, 1024**2
REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
RUN = (RUNTIME/'state/okx_historical/phase_venue_compat/20261114-v06-v1').resolve()
IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
MANIFEST = 'dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8'
POLICY = Path('/etc/primus-hmd-volume/policy.json')
POLICY_SHA = '40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
IDENTITY = Path('/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json')
IDENTITY_SHA = '66ea640e5ed5d24a611fec1997b2191f9ef375066f3e6edc1db3296eb50edfbc'
APPROVAL = 'PRIMUS_HMD_OKX_V06_20261114_APPROVED'
UNIT = 'primus-hmd-okx-venue-v06-20261114'
NAME = UNIT+'-capture-1'
STARTED = int(dt.datetime(2026, 11, 14, 6, 20, tzinfo=dt.timezone.utc).timestamp())
DEADLINE = STARTED + 72*3600
FLOOR_MS = int(dt.datetime(2017, 1, 1, tzinfo=dt.timezone.utc).timestamp())*1000
CAPS = dict(cpus=0.5, memory_bytes=GIB, wall_seconds=72*3600,
    cpu_seconds=50000, attempts=150000, response_bytes=16*GIB,
    read_bytes=512*GIB, output_bytes=64*GIB, temp_bytes=8*GIB)
PROPOSAL = 'OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md'
PROPOSAL_COMMIT = '3020329'
PROPOSAL_SHA = 'a271c26837ac4ed8c46066b60eb19c856049513e4af549ee79a32d35d4e82af9'
REGISTRY = RUNTIME/'state/okx_historical/phase_venue_compat/20261113-source-proof-v1'
REGISTRY_PINS = {'SPOT': ('response-01.json',
    '9b15b066ac25aa68c51be1b63ccaa66a82cf5555740e4372c8a98cfb94214abc'),
    'SWAP': ('response-02.json',
    'ec2b30c224f193dd1e3ba2a98e63fa0e7339485321926acb972bee109a2840f5')}
DELIVERY = RUNTIME/'state/okx_historical/phase_h06_supplement/20261112-S1-v1/lifecycle-FUTURES/page-00.json'
DELIVERY_SHA = '6c3797a8fc7c6bda28995c88125933350130bdbab3a5425bfcc5937e4c89111c'
CORE5 = tuple(base+'-USDT-SWAP' for base in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE'))


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
        allow_nan=False).encode()).hexdigest()


def authority(*, boot_id, end_ms):
    require(isinstance(boot_id, str) and len(boot_id) == 36 and type(end_ms) is int
        and end_ms % MINUTE == 0 and end_ms > FLOOR_MS, 'V06_FIXED_AUTHORITY')
    return dict(packet='OKX-V06-20261114-v1', owner_approved=True,
        owner_reply='Tôi duyệt để bạn tiếp tục V06; làm các luồng song song',
        approved_proposal_sha256=PROPOSAL_SHA, approved_proposal_commit=PROPOSAL_COMMIT,
        started_epoch=STARTED, deadline_epoch=DEADLINE, caps=CAPS,
        boot_id=boot_id, end_ms=end_ms, manifest_sha256=MANIFEST,
        policy_sha256=POLICY_SHA, identity_sha256=IDENTITY_SHA,
        max_capture_starts=2, private_io_parallel_exception=True,
        old_budgets_reset=False, publication=False, permanent_updater=False)


def accepted_intervals(storage, manifest):
    """Validate the already audited public descriptor/index, not scan bar data."""
    storage = Path(storage).resolve()
    dataset = next(d for d in manifest['datasets'] if d['dataset_id'] == 'okx_ohlcv_1m_v1')
    reference = dataset['release_index_reference']
    def member(relative, expected):
        path = storage/relative
        require(path.resolve() == path and path.is_relative_to(storage)
            and path.is_file() and not path.is_symlink() and path.stat().st_size <= 8*MIB
            and sha(path) == expected, 'V06_ACCEPTED_PUBLIC_METADATA_PIN')
        return path
    descriptor_path = member(reference['path'], reference['sha256'])
    descriptor = json.loads(descriptor_path.read_bytes())
    require(descriptor['status'] == 'ACCEPTED_PUBLIC_VENUE_SNAPSHOT'
        and descriptor['consumer_released'] is True and descriptor['source_proof_verified'] is True
        and descriptor['dataset_id'] == 'okx_ohlcv_1m_v1', 'V06_QUALIFIED_PUBLIC_DESCRIPTOR')
    index = member(descriptor['index']['path'], descriptor['index']['sha256'])
    proof = descriptor['quality']['qualification']
    member(proof['path'], proof['sha256'])
    with sqlite3.connect('file:'+str(index)+'?mode=ro&immutable=1', uri=True) as db:
        coverage = list(db.execute('''SELECT s.instrument,s.market,s.kind,c.start_ms,c.end_ms,
            c.expected,c.observed,c.missing FROM coverage c JOIN series s ON s.id=c.series_id'''))
    require(len(coverage) == 5 and {r[0] for r in coverage} == set(CORE5), 'V06_CORE5_ACCEPTED_RECEIPTS')
    receipts = []
    for symbol, market, kind, start, end, expected, observed, missing in coverage:
        require(market == 'SWAP' and kind == 'bars' and missing == 0
            and expected == observed == (end-start)//MINUTE, 'V06_COMPLETE_ACCEPTED_INTERVAL')
        receipts.append(AcceptedInterval(symbol, market, start, end,
            proof['sha256'], reference['sha256'], True, True, True).validate())
    return receipts, dict(descriptor_sha256=reference['sha256'],
        index_sha256=descriptor['index']['sha256'], qualification_sha256=proof['sha256'])


def inputs(*, end_ms, boot_id):
    require(sha(RUNTIME/'storage/_primus_metadata/release_manifest.json') == MANIFEST,
        'V06_PUBLIC_MANIFEST_PIN')
    manifest = json.loads((RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes())
    instruments, registry_proofs = [], []
    wanted = set(CORE5) | {'BTC-USDT', 'ETH-USDT'}
    for kind, (name, pin) in REGISTRY_PINS.items():
        path = REGISTRY/name
        require(path.stat().st_size <= 8*MIB and sha(path) == pin, 'V06_RETAINED_REGISTRY_PIN')
        scope = crypto_registry_scope(decode_envelope(path.read_bytes()), inst_type=kind)
        instruments += [i for i in scope['instruments'] if i.inst_id in wanted]
        registry_proofs.append(dict(path=str(path), sha256=pin, inst_type=kind,
            historical_membership_proved=False))
    require({i.inst_id for i in instruments} == wanted and len(instruments) == 7,
        'V06_EXPLICIT_CORE5_AND_TWO_SPOT')
    require(DELIVERY.stat().st_size <= MIB and sha(DELIVERY) == DELIVERY_SHA,
        'V06_ARCHIVED_DELIVERY_ID_EXPIRY_PROOF')
    lifecycle = json.loads(DELIVERY.read_bytes())
    require(lifecycle['path'] == '/api/v5/public/delivery-exercise-history'
        and lifecycle['params'] == {'instFamily': 'ETH-USD', 'instType': 'FUTURES',
            'after': '1793750400000', 'limit': '10'},
        'V06_EXACT_ARCHIVED_DELIVERY_FAMILY')
    delivery_ids = {}
    for row in lifecycle['rows']:
        for detail in row['details']:
            symbol, expiry = detail['insId'], int(row['ts'])
            item = Instrument(symbol, 'FUTURES', 'ETH', 'USD', expiry_ms=expiry).validate()
            require(symbol not in delivery_ids and len(delivery_ids) < 32,
                'V06_DISTINCT_ARCHIVED_DELIVERY_IDS')
            delivery_ids[symbol] = item
    instruments += list(delivery_ids.values())
    receipts, public = accepted_intervals(RUNTIME/'storage', manifest)
    auth = authority(boot_id=boot_id, end_ms=end_ms)
    plan = dict(authority_sha256=digest(auth),
        minute=native_history_plan(instruments, start_ms=FLOOR_MS, end_ms=end_ms, accepted=receipts),
        metrics=metric_recent_plan([i for i in instruments if i.inst_type == 'SWAP'],
            closed_end_ms=end_ms//300000*300000),
        input_proofs=dict(registry=registry_proofs, accepted_public=public,
            delivery=dict(path=str(DELIVERY), sha256=DELIVERY_SHA,
                identity_expiry_proved=True, historical_listing_time_proved=False)),
        instruments=[asdict(i) for i in instruments],
        delivery_disposition='SIX_EXPLICIT_EXPIRED_ETH_IDS_SOURCE_HISTORY_NOT_CERTIFIED',
        requested_floor_is_availability_claim=False)
    return auth, plan
