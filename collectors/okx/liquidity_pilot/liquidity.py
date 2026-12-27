"""Finite ETH public liquidity capture. No canonical authority or trading routes.

All financial numbers remain exact strings here; numeric Parquet is a separate
bounded, read-back-verified projection. SQLite transactions never precede raw
fsync. The HTTP reservation is durable BEFORE touching the network, including
retries; an interrupted request keeps its full reserved charge.
"""
from __future__ import annotations

import contextlib
import datetime as dt
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, HTTPRedirectHandler, ProxyHandler, Request


class Stop(RuntimeError):
    pass


class BucketDone(Stop):
    pass


class RfqBoundary(Stop):
    """Retained source pagination block, not EOF or a global health waiver."""


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def now_ms():
    return time.time_ns() // 1000000


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic(path, body):
    path = Path(path)
    temp = path.with_name(path.name + '.partial')
    with temp.open('wb') as out:
        out.write(body)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temp, path)
    sync_dir(path.parent)


def decimal_text(value, *, nonnegative=False):
    if not isinstance(value, str) or not value or len(value) > 80:
        raise Stop('numeric source must be a bounded exact string')
    try:
        with localcontext() as ctx:
            ctx.prec = 100
            n = Decimal(value)
            if (not n.is_finite() or abs(n) >= Decimal(10)**20
                    or n != n.quantize(Decimal('1e-18')) or nonnegative and n < 0):
                raise Stop('number outside exact Decimal128(38,18) profile')
    except InvalidOperation:
        raise Stop('invalid decimal') from None
    return value


def timestamp(value):
    if isinstance(value, bool) or not re.fullmatch(r'\d{1,16}', str(value)):
        raise Stop('invalid UTC millisecond timestamp')
    n = int(value)
    if not 0 <= n <= now_ms() + 60000:
        raise Stop('source timestamp outside bounded history')
    return n


def spread_id(value):
    if not isinstance(value, str) or not re.fullmatch(r'ETH-[A-Z0-9-]+_ETH-[A-Z0-9-]+', value):
        raise Stop('only explicit ETH spread IDs admitted')
    return value


def validate_request(path, params):
    if path == '/api/v5/rfq/public-trades':
        if params.keys() - {'limit', 'endId'} or params.get('limit') != '100':
            raise Stop('RFQ public older-cursor route only')
        if 'endId' in params and not re.fullmatch(r'\d{1,30}', params['endId']):
            raise Stop('invalid RFQ cursor')
    elif path == '/api/v5/sprd/spreads':
        if params not in ({'baseCcy': 'ETH', 'state': 'live'}, {'baseCcy': 'ETH', 'state': 'expired'}):
            raise Stop('ETH catalogue only')
    elif path in {'/api/v5/market/sprd-history-candles', '/api/v5/market/sprd-candles'}:
        if params.keys() - {'sprdId', 'bar', 'limit', 'after'} or params.get('limit') != '100':
            raise Stop('bounded candle parameters required')
        spread_id(params.get('sprdId'))
        if params.get('bar') not in {'1m', '1Dutc'}:
            raise Stop('only native 1m / UTC daily bars')
        if 'after' in params:
            timestamp(params['after'])
    elif path == '/api/v5/sprd/public-trades':
        if params.keys() != {'sprdId'}:
            raise Stop('native recent public trades only')
        spread_id(params['sprdId'])
    else:
        raise Stop('not a public packet allowlisted route')


def envelope(raw):
    def no_duplicates(pairs):
        result = {}
        for k, v in pairs:
            if k in result:
                raise Stop('duplicate JSON key')
            result[k] = v
        return result
    try:
        obj = json.loads(raw, object_pairs_hook=no_duplicates,
                         parse_constant=lambda _: (_ for _ in ()).throw(Stop('nonfinite JSON')))
    except (ValueError, UnicodeError):
        raise Stop('malformed provider JSON') from None
    if not isinstance(obj, dict) or not isinstance(obj.get('code'), str) or not isinstance(obj.get('data'), list):
        raise Stop('invalid OKX envelope')
    return obj


def base_row(dataset, instrument, event, received, key, raw_sha, offset):
    return dict(schema_version='hmd.okx.liquidity.v1', venue='OKX', provider='OKX',
                dataset=dataset, instrument=instrument, event_ts_ms=event,
                received_ts_ms=received, ingested_ts_ms=now_ms(), source_sha256=raw_sha,
                source_row=offset, record_id=key, source_published_ts_ms=None,
                modeled_available_ts_ms=None, availability_policy='OBSERVATION_ONLY',
                time_unit='ms', timezone='UTC', profile='NATIVE_NO_ECONOMIC_CONVERSION')


def rfq_rows(items, received, raw_sha):
    result = []
    for offset, item in enumerate(items):
        legs = item.get('legs')
        if not isinstance(legs, list) or not 1 <= len(legs) <= 128:
            raise Stop('invalid RFQ legs')
        if not any(isinstance(x.get('instId'), str) and x['instId'].startswith('ETH-') for x in legs):
            continue
        event = timestamp(item['cTime'])
        block, group = item.get('blockTdId', ''), item.get('groupId', '')
        if block and not re.fullmatch(r'\d{1,30}', block):
            raise Stop('invalid venue package ID')
        if not block and not group:
            raise Stop('RFQ lacks both venue and group identity')
        key = 'block:' + block if block else 'group-observation:' + str(group) + ':' + digest(item)
        common = base_row('rfq_package', 'ETH_PACKAGE', event, received, key, raw_sha, offset)
        common.update(block_id=block, group_id=group, strategy=item.get('strategy'),
                      inverse=item.get('inverse'), legs_count=len(legs),
                      mixed_underlying=any(not x['instId'].startswith('ETH-') for x in legs),
                      modeled_available_ts_ms=event + 900000,
                      availability_policy='MODELED_EVENT_PLUS_DOCUMENTED_15M_NOT_OBSERVED_PUBLICATION',
                      identity_quality='VENUE_BLOCK_ID' if block else 'GROUP_CONTENT_OBSERVATION_NOT_PROVEN_UNIQUE',
                      capability='PUBLIC_EXECUTION_NOT_FIRM_QUOTE', raw_json=encoded(item).decode())
        result.append(common)
        for index, leg in enumerate(legs):
            inst = leg['instId']
            # OKX also publishes USDT-margined options as ETH-USD_UM-... .
            # Preserve the venue ID, do not rename it into a coin-margined ID.
            if not re.fullmatch(r'[A-Z0-9_.-]{3,80}', inst) or leg.get('side') not in {'buy', 'sell'}:
                raise Stop('invalid RFQ leg identity/side')
            row = dict(common, dataset='rfq_leg', instrument=inst,
                       record_id=key + ':leg:' + str(index), parent_id=key, leg_index=index,
                       trade_id=leg.get('tradeId', ''), side=leg['side'],
                       price=decimal_text(leg['px']), quantity=decimal_text(leg['sz'], nonnegative=True),
                       quantity_unit='CONTRACTS' if len(inst.split('-')) > 2 else 'BASE_CURRENCY',
                       price_unit='VENUE_NATIVE_REQUIRES_DATED_INSTRUMENT_METADATA')
            result.append(row)
    return result


def candle_rows(items, instrument, bar, received, raw_sha):
    spread_id(instrument)
    duration = {'1m': 60000, '1Dutc': 86400000}[bar]
    result, seen = [], set()
    for offset, item in enumerate(items):
        if not isinstance(item, list) or len(item) != 7 or item[6] not in {'0', '1'}:
            raise Stop('invalid native spread candle shape')
        event = timestamp(item[0])
        if event % duration or event in seen:
            raise Stop('unaligned/duplicate candle in page')
        seen.add(event)
        values = [decimal_text(x, nonnegative=i == 4) for i, x in enumerate(item[1:6])]
        o, h, l, c, _ = map(Decimal, values)
        if not l <= min(o, c) <= max(o, c) <= h:
            raise Stop('invalid signed OHLC range')
        if item[6] != '1':
            continue
        if event + duration > received:
            raise Stop('confirmed candle not yet closed')
        row = base_row('nitro_candle', instrument, event, received,
                       instrument + ':' + bar + ':' + str(event), raw_sha, offset)
        row.update(zip(('open', 'high', 'low', 'close', 'volume'), values))
        row.update(bar=bar, close_ts_ms=event + duration, confirm=True,
                   modeled_available_ts_ms=event + duration,
                   availability_policy='MODELED_CONFIRMED_BAR_END_ZERO_LAG_NOT_OBSERVED_PUBLICATION',
                   quantity_unit='NATIVE_SPRD_VOLUME_NOT_ASSUMED_ETH', price_unit='VENUE_SIGNED_SPREAD_PRICE')
        result.append(row)
    return result


def book_rows(message, received, raw_sha, connection):
    arg = message.get('arg', {})
    instrument = spread_id(arg.get('sprdId'))
    channel = arg.get('channel')
    if channel not in {'sprd-books5', 'sprd-public-trades'}:
        raise Stop('unexpected WS channel')
    items = message.get('data')
    if not isinstance(items, list) or len(items) > 100:
        raise Stop('invalid WS data')
    rows = []
    for offset, item in enumerate(items):
        event = timestamp(item['ts'])
        if channel == 'sprd-public-trades':
            if item.get('sprdId', instrument) != instrument or item.get('side') not in {'buy', 'sell'} or not item.get('tradeId'):
                raise Stop('invalid public Nitro trade')
            row = base_row('nitro_trade', instrument, event, received,
                           instrument + ':trade:' + item['tradeId'], raw_sha, offset)
            row.update(price=decimal_text(item['px']), quantity=decimal_text(item['sz'], nonnegative=True),
                       side=item['side'], trade_id=item['tradeId'], connection_id=connection,
                       quantity_unit='NATIVE_SPRD_SIZE_REQUIRES_METADATA')
        else:
            bids, asks = item.get('bids'), item.get('asks')
            if not isinstance(bids, list) or not isinstance(asks, list) or max(len(bids), len(asks)) > 5:
                raise Stop('source exceeds qualified L5 snapshot shape')
            for side, levels in [('bid', bids), ('ask', asks)]:
                prices = []
                for level in levels:
                    if not isinstance(level, list) or len(level) != 3 or not str(level[2]).isdigit():
                        raise Stop('invalid native L5 level')
                    prices.append(Decimal(decimal_text(level[0])))
                    decimal_text(level[1], nonnegative=True)
                if len(set(prices)) != len(prices) or prices != sorted(prices, reverse=side == 'bid'):
                    raise Stop('unordered/duplicate book prices')
            if bids and asks and Decimal(bids[0][0]) > Decimal(asks[0][0]):
                raise Stop('crossed native snapshot retained for investigation')
            row = base_row('nitro_book_l5', instrument, event, received,
                           instrument + ':snapshot:' + raw_sha + ':' + str(offset), raw_sha, offset)
            row.update(bids=bids, asks=asks, seq_id=str(item.get('seqId', '')),
                       snapshot=True, depth_limit=5, connection_id=connection,
                       quantity_unit='METADATA_SZCCY', price_unit='VENUE_SIGNED_SPREAD_PRICE',
                       fidelity='NATIVE_L5_SNAPSHOT_ON_CHANGE_100MS_NOT_L100_OR_QUEUE')
        rows.append(row)
    return rows


class Store:
    def __init__(self, root, packet, *, clock=time.time):
        self.root, self.packet, self.clock = Path(root), packet, clock
        self.lock = threading.RLock()
        self.root.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.root/'ledger.sqlite', check_same_thread=False, timeout=5)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
          CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v BLOB NOT NULL);
          CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY,bucket TEXT,ts REAL,reserved INTEGER,
            actual INTEGER,status TEXT,raw_path TEXT,sha TEXT,query BLOB);
          CREATE TABLE IF NOT EXISTS raw(id INTEGER PRIMARY KEY,path TEXT,sha TEXT,bytes INTEGER,kind TEXT);
          CREATE TABLE IF NOT EXISTS records(id INTEGER PRIMARY KEY,dataset TEXT,instrument TEXT,event_ms INTEGER,
            record_key TEXT,revision TEXT,payload BLOB,part TEXT,UNIQUE(dataset,record_key,revision));
          CREATE INDEX IF NOT EXISTS record_range ON records(dataset,instrument,event_ms,id);
          CREATE INDEX IF NOT EXISTS pending_parts ON records(dataset,event_ms,id) WHERE part IS NULL;
          CREATE TABLE IF NOT EXISTS parts(path TEXT PRIMARY KEY,sha TEXT,bytes INTEGER,rows INTEGER,receipt BLOB);
        ''')
        identity = digest(packet)
        previous = self.get('packet_identity')
        if previous is not None and previous != identity:
            raise Stop('packet identity changed; never reset ledger')
        if previous is None:
            self.set('packet_identity', identity)
            self.set('started', self.clock())
            self.set('network_charged', 0)
            self.set('last_request', 0)
            self.set('ws_connections', 0)
        (self.root/'raw').mkdir(exist_ok=True)

    def get(self, key, default=None):
        with self.lock:
            row = self.db.execute('SELECT v FROM meta WHERE k=?', (key,)).fetchone()
            return json.loads(row[0]) if row else default

    def set(self, key, value):
        with self.lock, self.db:
            self.db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)', (key, encoded(value)))

    def reserve_request(self, bucket, query):
        with self.lock, self.db:
            count = self.db.execute('SELECT count(*) FROM requests WHERE bucket=?', (bucket,)).fetchone()[0]
            total = self.db.execute('SELECT count(*) FROM requests').fetchone()[0]
            if count >= self.packet['request_caps'][bucket]:
                raise BucketDone(bucket + ' request allowance consumed')
            if total >= self.packet['total_requests']:
                raise Stop('aggregate request cap')
            if self.clock() < self.get('last_request') + self.packet['request_interval_seconds']:
                return None
            reserve = self.packet['response_cap_bytes'] + 1
            self.charge(reserve)
            cur = self.db.execute('INSERT INTO requests(bucket,ts,reserved,status,query) VALUES(?,?,?,?,?)',
                                  (bucket, self.clock(), reserve, 'RESERVED', encoded(query)))
            self.set('last_request', self.clock())
            return cur.lastrowid

    def charge(self, amount):
        with self.lock, self.db:
            charged = self.get('network_charged', 0) + amount
            if amount < 0 or charged > self.packet['download_bytes']:
                raise Stop('aggregate received/reserved application-byte cap')
            self.set('network_charged', charged)

    def settle_request(self, reqid, raw, status):
        with self.lock, self.db:
            row = self.db.execute('SELECT reserved,actual FROM requests WHERE id=?', (reqid,)).fetchone()
            if row is None or row[1] is not None or len(raw) > row[0]:
                raise Stop('invalid request settlement')
            path, sha = self.persist_raw(raw, 'rest')
            self.set('network_charged', self.get('network_charged') - row[0] + len(raw))
            self.db.execute('UPDATE requests SET actual=?,status=?,raw_path=?,sha=? WHERE id=?',
                            (len(raw), str(status), path, sha, reqid))
            return sha

    def persist_raw(self, raw, kind):
        sha = hashlib.sha256(raw).hexdigest()
        rel = 'raw/' + sha
        target = self.root/rel
        if not target.exists():
            # Caller guards output headroom. Exclusive raw publication by this store lock.
            atomic(target, raw)
        elif target.stat().st_size != len(raw) or hashlib.sha256(target.read_bytes()).hexdigest() != sha:
            raise Stop('immutable raw collision/corruption')
        self.db.execute('INSERT INTO raw(path,sha,bytes,kind) VALUES(?,?,?,?)', (rel, sha, len(raw), kind))
        return rel, sha

    def commit(self, rows, state_key=None, state=None):
        with self.lock, self.db:
            for row in rows:
                # Observation/ingest/source-page times do not create a financial revision.
                semantic = {k: v for k, v in row.items() if k not in {
                    'received_ts_ms','ingested_ts_ms','source_sha256','source_row'}}
                self.db.execute('INSERT OR IGNORE INTO records(dataset,instrument,event_ms,record_key,revision,payload) VALUES(?,?,?,?,?,?)',
                                (row['dataset'], row['instrument'], row['event_ts_ms'],
                                 row['record_id'], digest(semantic), encoded(row)))
            if state_key:
                # Raw objects were fsynced before these rows/cursors can become durable.
                self.set(state_key, state)

    def summary(self):
        with self.lock:
            return dict(requests=dict(self.db.execute('SELECT bucket,count(*) FROM requests GROUP BY bucket')),
                        network_charged=self.get('network_charged'),
                        datasets=[dict(dataset=r[0], rows=r[1], min_ms=r[2], max_ms=r[3]) for r in
                                  self.db.execute('SELECT dataset,count(*),min(event_ms),max(event_ms) FROM records GROUP BY dataset')],
                        parquet_parts=self.db.execute('SELECT count(*) FROM parts').fetchone()[0],
                        parquet_rows=self.db.execute('SELECT coalesce(sum(rows),0) FROM parts').fetchone()[0])


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Client:
    def __init__(self, store, guard, stopped):
        self.store, self.guard, self.stopped = store, guard, stopped
        self.opener = build_opener(ProxyHandler({}), NoRedirect())

    def get(self, path, params, bucket):
        validate_request(path, params)
        for attempt in range(3):
            reqid = None
            while reqid is None:
                self.guard(history=bucket in {'rfq','candles'})
                if self.stopped.wait(.1):
                    raise Stop('stop requested')
                reqid = self.store.reserve_request(bucket, dict(path=path, params=params))
            raw = None
            try:
                req = Request('https://www.okx.com' + path + '?' + urlencode(sorted(params.items())),
                              headers={'Accept':'application/json','Accept-Encoding':'identity',
                                       'User-Agent':'primus-hmd-eth-liquidity-v1'}, method='GET')
                try:
                    response = self.opener.open(req, timeout=15)
                except HTTPError as exc:
                    response = exc
                with response:
                    status = response.code
                    raw = response.read(self.store.packet['response_cap_bytes'] + 1)
                    if len(raw) > self.store.packet['response_cap_bytes']:
                        raise Stop('single REST response exceeds reservation')
                    self.guard()
                    sha = self.store.settle_request(reqid, raw, status)
                    received = now_ms()
                    if status == 429 or 500 <= status < 600:
                        retry = response.headers.get('Retry-After', '0')
                        try:
                            delay = max(float(retry), 2**attempt)
                        except ValueError:
                            from email.utils import parsedate_to_datetime
                            delay = max(parsedate_to_datetime(retry).timestamp() - time.time(), 2**attempt)
                        if not 0 <= delay <= 60:
                            raise Stop('Retry-After outside bounded wait; never retry early')
                        if self.stopped.wait(delay):
                            raise Stop('stop during retry')
                        continue
                    if status != 200:
                        raise Stop('HTTP_' + str(status) + ' retained, not empty history')
                    doc = envelope(raw)
                    if doc['code'] in {'50011','50040'}:
                        self.stopped.wait(2**attempt)
                        continue
                    return doc, received, sha
            except (URLError, TimeoutError, OSError):
                # Unknown partial transfer keeps full pre-reservation charged.
                if attempt == 2:
                    raise Stop('transport exhausted; cursor unchanged, reservation retained') from None
                self.stopped.wait(2**attempt)
        raise Stop('bounded provider retries exhausted')


def rfq_boundary(items, previous=None):
    if not isinstance(items, list) or len(items) > 100:
        raise RfqBoundary('RFQ page exceeds bounded public profile')
    if not items or not items[-1].get('blockTdId'):
        raise RfqBoundary('RFQ page ends in an uncursorable group; cannot prove an older boundary')
    ids = [x.get('blockTdId') for x in items if x.get('blockTdId')]
    if not ids or any(not isinstance(v, str) or not re.fullmatch(r'\d{1,30}', v) for v in ids):
        raise RfqBoundary('RFQ older pagination lacks comparable venue cursor; retain, never guess EOF')
    cursor = min(ids, key=int)
    if previous is not None:
        if not isinstance(previous, str) or not re.fullmatch(r'\d{1,30}', previous):
            raise RfqBoundary('invalid persisted RFQ cursor')
        if int(cursor) >= int(previous):
            raise RfqBoundary('provider RFQ older cursor not advancing; not EOF')
    return dict(previous_cursor=previous, next_cursor=cursor, page_rows=len(items),
                cursorable_rows=len(ids), uncursorable_rows=len(items)-len(ids),
                equal_ids=sum(int(i)==int(previous) for i in ids) if previous is not None else 0,
                newer_ids=sum(int(i)>int(previous) for i in ids) if previous is not None else 0)


def rfq_cursor(items, previous=None):
    return rfq_boundary(items, previous)['next_cursor']


def rfq_page_rows(items, received, sha, previous=None, *, route='history'):
    """Retain all financial rows in source order; report overlap separately.

    Only the minimum cursor must advance. No filtering/sorting, guessed EOF,
    or metadata added to financial rows that could invent a new revision.
    """
    boundary = rfq_boundary(items, previous)
    rows = rfq_rows(items, received, sha)
    if boundary['equal_ids'] or boundary['newer_ids']:
        anomaly = base_row('rfq_cursor_anomaly', 'ETH_PACKAGE', received, received,
                           'rfq-boundary:'+route+':'+previous+':'+sha, sha, 0)
        anomaly.update(boundary, route=route, all_source_rows_retained=True,
                       source_contract='END_ID_DOCUMENTED_EXCLUSIVE',
                       qualification='EMPIRICAL_OVERLAP_NOT_CERTIFIED_COMPLETE',
                       raw_response_sha256=sha)
        rows.append(anomaly)
    return rows, boundary


def commit_rfq_history_page(store, items, received, sha):
    state = store.get('rfq_history', {})
    try:
        rows, boundary = rfq_page_rows(items, received, sha, state.get('cursor'))
    except RfqBoundary as exc:
        store.set('rfq_history_blocker', dict(status='SOURCE_CURSOR_BLOCKED_NOT_EOF',
                  cursor=state.get('cursor'), source_sha256=sha, reason=str(exc)))
        raise
    overlap = bool(boundary['equal_ids'] or boundary['newer_ids'])
    page_oldest=min(timestamp(x['cTime']) for x in items)
    state = dict(state, cursor=boundary['next_cursor'], status='OLDER_CURSOR_IN_PROGRESS',
                 pages=state.get('pages',0)+1, last_response_sha256=sha,
                 oldest_source_ms=min(page_oldest,state.get('oldest_source_ms',page_oldest)),
                 source_overlap_pages=state.get('source_overlap_pages',0)+int(overlap))
    if state['source_overlap_pages']:
        state['coverage_quality']='SOURCE_CURSOR_OVERLAP_OBSERVED_NOT_CERTIFIED_COMPLETE'
    # Source raw has already been fsynced. Financial rows, anomaly and cursor
    # are one commit; a failed normalization can never advance the cursor.
    store.commit(rows, 'rfq_history', state)
    return state


def history_rfq(client, store, guard, stopped):
    state = store.get('rfq_history', {})
    if state.get('status') == 'SOURCE_EOF_OBSERVED':
        return
    while not stopped.is_set():
        guard(history=True)
        params = {'limit':'100'}
        if state.get('cursor'):
            params['endId'] = state['cursor']
        doc, received, sha = client.get('/api/v5/rfq/public-trades', params, 'rfq')
        if doc['code'] != '0':
            raise Stop('RFQ business_' + doc['code'] + ' is not EOF')
        items = doc['data']
        if not items:
            state.update(status='SOURCE_EOF_OBSERVED', empty_response_sha256=sha)
            store.commit([], 'rfq_history', state)
            return
        state = commit_rfq_history_page(store, items, received, sha)


def fetch_catalog(client, store):
    catalogs = {}
    for state in ('live','expired'):
        doc, received, sha = client.get('/api/v5/sprd/spreads', {'baseCcy':'ETH','state':state}, 'live')
        if doc['code'] != '0':
            raise Stop('catalogue business error')
        rows = []
        for index, item in enumerate(doc['data']):
            sid = spread_id(item.get('sprdId'))
            if item.get('baseCcy') != 'ETH' or not isinstance(item.get('legs'), list) or len(item['legs']) != 2:
                raise Stop('invalid ETH spread metadata')
            for leg in item['legs']:
                if not leg.get('instId','').startswith('ETH-') or leg.get('side') not in {'buy','sell'}:
                    raise Stop('metadata leg scope mismatch')
            for field in ('tickSz','minSz','lotSz'):
                decimal_text(item[field], nonnegative=True)
            row = base_row('nitro_metadata', sid, timestamp(item['uTime']), received,
                           sid + ':metadata:' + digest(item), sha, index)
            row.update(raw_json=encoded(item).decode(), effective_from_ms=timestamp(item['uTime']),
                       known_from_ms=received, quantity_unit=item.get('szCcy'),
                       metadata_is_current_observation_not_historical_rules=True)
            rows.append(row)
            catalogs[sid] = item
        store.commit(rows)
    store.set('catalog', catalogs)
    store.set('live_spreads', sorted(k for k,v in catalogs.items() if v.get('state') == 'live'))
    return catalogs


def history_candles(client, store, guard, stopped):
    while not store.get('catalog'):
        if stopped.wait(.5):
            return
    primary = store.packet['primary_spread']
    # Finish the widest/longest proved pair first, then discover breadth honestly.
    ids = [primary] + sorted(k for k in store.get('catalog') if k != primary)
    tasks = [(primary,'1Dutc'), (primary,'1m')] + [(k,b) for b in ('1Dutc','1m') for k in ids[1:]]
    for sid, bar in tasks:
        key = 'candles_history:' + sid + ':' + bar
        state = store.get(key, {})
        if state.get('status') in {'SOURCE_EOF_OBSERVED','SOURCE_INSTRUMENT_UNAVAILABLE'}:
            continue
        while not stopped.is_set():
            guard(history=True)
            params = dict(sprdId=sid, bar=bar, limit='100')
            if state.get('cursor') is not None:
                params['after'] = str(state['cursor'])
            doc, received, sha = client.get('/api/v5/market/sprd-history-candles', params, 'candles')
            if doc['code'] == '51001':
                store.set(key, dict(state, status='SOURCE_INSTRUMENT_UNAVAILABLE', response_sha256=sha))
                break
            if doc['code'] != '0':
                raise Stop('spread candle business_' + doc['code'])
            items = doc['data']
            if not items:
                store.set(key, dict(state, status='SOURCE_EOF_OBSERVED', empty_response_sha256=sha))
                break
            times = [timestamp(x[0]) for x in items]
            if len(items)>100 or state.get('cursor') is not None and max(times) >= state['cursor']:
                raise Stop('candle older cursor not exclusive')
            nxt = min(times)
            rows = candle_rows(items, sid, bar, received, sha)
            step = 60000 if bar == '1m' else 86400000
            ordered = sorted(times)
            gaps = sum(max(0,(b-a)//step-1) for a,b in zip(ordered,ordered[1:]))
            if state.get('cursor') is not None:
                gaps += max(0,(state['cursor']-max(times))//step-1)
            state = dict(cursor=nxt, status='OLDER_CURSOR_IN_PROGRESS', pages=state.get('pages',0)+1,
                         oldest_source_ms=nxt, newest_source_ms=state.get('newest_source_ms', max(times)),
                         observed_missing_buckets=state.get('observed_missing_buckets',0)+gaps,
                         last_response_sha256=sha)
            store.commit(rows, key, state)


def live_rest(client, store, guard, stopped):
    next_meta = next_poll = 0
    while not stopped.is_set():
        guard()
        if time.time() >= store.get('started') + store.packet['live_seconds']:
            return
        now = time.time()
        if now >= next_meta:
            fetch_catalog(client, store)
            next_meta = now + 3600
        if now >= next_poll:
            # Fetch overlapping complete bars, never overwrite revisions silently.
            primary = store.packet['primary_spread']
            doc, received, sha = client.get('/api/v5/market/sprd-candles',
                 dict(sprdId=primary,bar='1m',limit='100'), 'live')
            if doc['code'] != '0':
                raise Stop('live candle API failure')
            store.commit(candle_rows(doc['data'], primary, '1m', received, sha),
                         'candle_live', dict(observed_at_ms=received, source_sha256=sha))
            old = store.get('rfq_live', {})
            cutoff = old.get('head_event_ms', received-3600000) - store.packet['rfq_overlap_ms']
            cursor = None
            head = None
            for _ in range(30):
                params = {'limit':'100'}
                if cursor:
                    params['endId'] = cursor
                doc, received, sha = client.get('/api/v5/rfq/public-trades', params, 'live')
                if doc['code'] != '0':
                    raise Stop('live RFQ API failure')
                items = doc['data']
                if items:
                    rows, boundary = rfq_page_rows(items, received, sha, cursor, route='live')
                else:
                    rows, boundary = [], None
                store.commit(rows)
                if not items:
                    store.set('rfq_live', dict(head_event_ms=head or old.get('head_event_ms',0), observed_at_ms=received))
                    break
                events = [timestamp(x['cTime']) for x in items]
                head = max(events) if head is None else head
                if min(events) <= cutoff:
                    store.set('rfq_live', dict(head_event_ms=head, observed_at_ms=received, overlap_ms=store.packet['rfq_overlap_ms']))
                    break
                cursor = boundary['next_cursor']
            else:
                raise Stop('RFQ live catch-up cap; not silently advancing watermark')
            next_poll = now + 60
        stopped.wait(.5)
