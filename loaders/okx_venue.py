"""Candidate V04 OKX venue readers; no production dataset is implied.

Reuse the accepted storage manifest, retained-snapshot catalogue and bounded
verified-shard IO used by other OKX SDKs. Never discover private acquisition
state, call a provider, execute caller SQL or materialize an unbounded range.
Exports/package installation/publication are separately gated.
"""
from __future__ import annotations

import base64
from contextlib import closing
import datetime as dt
from decimal import Decimal, localcontext
import json
import os
from pathlib import Path
import re
import sqlite3
import time

from storage_manifest import assert_loader_compatible
from .okx_liquidity import _digest, _integer, _path, _require, _sha
from .okx_nonbook_io import read_verified_shard
from .okx_snapshot_catalog import select_reference

CONTRACT = 'hmd-okx-venue-consumer-v1'
OHLCV_ID = 'okx_ohlcv_1m_v1'
METRICS_ID = 'okx_futures_metrics_5m_v1'
DAILY_ID = 'okx_daily_universe_v1'
MIB = 1024**2
DAY = 86_400_000
FEATURES = ('open', 'high', 'low', 'close', 'volume', 'quote_volume')
METRICS = ('sum_open_interest', 'sum_open_interest_value', 'open_interest_contracts',
           'count_toptrader_long_short_ratio', 'sum_toptrader_long_short_ratio',
           'count_long_short_ratio', 'sum_taker_long_short_vol_ratio')
CORE5 = tuple(f'{coin}-USDT-SWAP' for coin in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE'))
PRESETS = {'core5_usdt_swap', 'all_crypto_usdt_swap', 'all_crypto_usdt_spot',
           'top25_usdt_swap_previous_close', 'top100_usdt_swap_previous_close',
           'top400_usdt_swap_previous_close'}


def expected_schema(kind, amount_scale=24):
    """Canonical *public* schema, not the private V02 journal schema.

    Daily amount18 and minute amount24 are separate explicit release profiles.
    A publisher must audit the chosen exact type; readers never rescale shards
    into a convenient common DuckDB decimal or round overflowing source values.
    """
    import pyarrow as pa
    _require(kind in {'bars', 'metrics'} and amount_scale in {18, 24}, 'numeric profile')
    common = [(key, pa.string()) for key in ('symbol', 'venue', 'market', 'interval',
        'base_currency', 'quote_currency', 'source', 'source_sha256', 'known_time_basis')]
    common += [(key, pa.int64()) for key in ('time', 'ingested_at', 'known_from_ms', 'expiry_ms')]
    common += [('quality_flags', pa.list_(pa.field('element', pa.string())))]
    if kind == 'bars':
        fields = common + [(key, pa.decimal128(38, 18)) for key in FEATURES[:4]]
        fields += [(key, pa.decimal128(38, amount_scale)) for key in
            ('volume', 'quote_volume', 'volume_native', 'volume_ccy',
             'taker_buy_base_volume', 'taker_buy_quote_volume')]
        fields += [(key, pa.string()) for key in
            ('volume_unit', 'quote_volume_unit', 'volume_native_unit', 'contract_type')]
        fields += [('number_of_trades', pa.int64())]
    else:
        fields = common + [(key, pa.decimal128(38, 24)) for key in METRICS]
        fields += [(key, pa.string()) for key in
            ('open_interest_unit', 'open_interest_value_unit', 'metric_definition')]
    return pa.schema(fields, metadata={b'contract': CONTRACT.encode(), b'kind': kind.encode(),
        b'amount_scale': str(amount_scale).encode(), b'timezone': b'UTC', b'time_unit': b'ms',
        b'quantity_policy': b'NATIVE_SOURCE_BASE_AND_QUOTE_NO_CURRENT_CTVAL_CONVERSION'})


def _native(instrument, market):
    _require(isinstance(instrument, str) and len(instrument) <= 80, 'explicit native OKX ID')
    suffix = {'SPOT': '', 'SWAP': '-SWAP', 'FUTURES': r'-[0-9]{6}'}[market]
    _require(re.fullmatch(r'[A-Z0-9]+-[A-Z0-9]+' + suffix, instrument) is not None,
             'native OKX ID/product mismatch; Binance aliases are not accepted')
    if market == 'FUTURES':
        try:
            dt.datetime.strptime(instrument.rsplit('-', 1)[1], '%y%m%d')
        except ValueError:
            raise ValueError('invalid native delivery date') from None


def _duration(timeframe):
    _require(isinstance(timeframe, str), 'explicit timeframe')
    match = re.fullmatch(r'([1-9][0-9]*)(m|min|h|H|d|D)', timeframe)
    _require(match is not None, 'supported timeframe: 5m, 15min, 1h, 1d')
    unit = {'m': 60_000, 'min': 60_000, 'h': 3_600_000, 'H': 3_600_000,
            'd': DAY, 'D': DAY}[match[2]]
    duration = int(match[1])*unit
    _require(duration <= 31*DAY, 'timeframe cap')
    return duration


def _stamp(value):
    import pandas as pd
    stamp = pd.Timestamp(value)
    _require(not pd.isna(stamp), 'valid UTC date required')
    stamp = stamp.tz_localize('UTC') if stamp.tzinfo is None else stamp.tz_convert('UTC')
    _require(stamp.value % 1_000_000 == 0 and stamp.value >= 0, 'millisecond UTC date required')
    return stamp.value//1_000_000


class _VenueReader:
    DATASET_ID = OHLCV_ID
    KIND = 'bars'
    INTERVAL = '1m'
    MARKET = 'SWAP'

    def __init__(self, *, storage_root=None, snapshot_id=None):
        root = storage_root or os.getenv('HISTORICAL_MARKET_DATA_ROOT',
                                         '/srv/primus/historical-market-data/storage')
        self.root = Path(root).resolve(strict=True)
        entry = assert_loader_compatible(self.root, dataset_id=self.DATASET_ID,
                                         loader_contract_version=CONTRACT)
        ref = select_reference(self.root, entry, contract=CONTRACT, snapshot_id=snapshot_id)
        path = _path(self.root, ref['path'])
        _require(_sha(path, maximum=MIB) == ref['sha256'], 'release descriptor SHA256')
        self.release = json.loads(path.read_bytes())
        _require(self.release.get('contract') == CONTRACT
            and self.release.get('dataset_id') == self.DATASET_ID
            and self.release.get('status') == 'ACCEPTED_PUBLIC_VENUE_SNAPSHOT'
            and self.release.get('source_proof_verified') is True
            and self.release.get('consumer_released') is True
            and isinstance(self.release.get('quality'), dict), 'venue snapshot not accepted')
        self.snapshot_id = ref['sha256']
        scale = self.release.get('amount_scale')
        _require(type(scale) is int and scale in {18, 24}
            and (self.DATASET_ID != DAILY_ID or scale == 18)
            and (self.KIND != 'metrics' or scale == 24), 'explicit exact numeric profile')
        self.schema = expected_schema(self.KIND, scale)
        descriptor = self.release['index']
        self.index = _path(self.root, descriptor['path'])
        _require(_integer(descriptor['bytes'], 1, 256*MIB)
            and self.index.stat().st_size == descriptor['bytes']
            and _sha(self.index, maximum=256*MIB) == descriptor['sha256'], 'immutable index SHA256')
        self.index_signature = self._signature()

    def _signature(self):
        st = self.index.stat()
        return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns

    def _db(self):
        _require(self._signature() == self.index_signature, 'immutable index changed')
        db = sqlite3.connect(self.index.as_uri()+'?mode=ro&immutable=1', uri=True, timeout=1)
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA cache_size=-4096')
        return db

    def _series(self, db, instrument):
        _native(instrument, self.MARKET)
        rows = db.execute('SELECT id,rows,first_ms,last_ms,base,quote,expiry_ms,source_complete,'
            'source_disposition FROM series WHERE market=? AND instrument=? AND kind=? AND interval=? LIMIT 2',
            (self.MARKET, instrument, self.KIND, self.INTERVAL)).fetchall()
        _require(len(rows) == 1, 'requested venue/product series not released')
        return rows[0]

    def symbols(self):
        with closing(self._db()) as db:
            rows = db.execute('SELECT instrument FROM series WHERE market=? AND kind=? AND interval=? '
                              'ORDER BY instrument LIMIT 1001', (self.MARKET, self.KIND, self.INTERVAL)).fetchall()
        _require(len(rows) <= 1000, 'symbol discovery cap; request explicit symbols')
        result = [row[0] for row in rows]
        for instrument in result:
            _native(instrument, self.MARKET)
        _require(len(result) == len(set(result)), 'duplicate public series')
        return result

    def coverage(self, instrument):
        with closing(self._db()) as db:
            row = self._series(db, instrument)
            intervals = list(db.execute('SELECT start_ms,end_ms,expected,observed,missing FROM coverage '
                                       'WHERE series_id=? ORDER BY start_ms LIMIT 4097', (row[0],)))
        _require(len(intervals) <= 4096, 'coverage interval cap')
        return dict(snapshot_id=self.snapshot_id, instrument=instrument, venue='OKX', market=self.MARKET,
            interval=self.INTERVAL, rows=row[1], first_ms=row[2], last_ms=row[3],
            source_history_complete=bool(row[7]), source_disposition=row[8],
            intervals=[dict(start_ms=a, end_ms=b, expected=c, observed=d, missing=e)
                       for a, b, c, d, e in intervals], continuous_between_intervals=False,
            quality=self.release['quality'])

    def _validate_row(self, row, instrument, series):
        duration = {'1m': 60_000, '5m': 300_000, '1Dutc': DAY}[self.INTERVAL]
        _require(row['symbol'] == instrument and row['venue'] == 'OKX' and row['market'] == self.MARKET
            and row['interval'] == self.INTERVAL and row['base_currency'] == series[4]
            and row['quote_currency'] == series[5] and row['expiry_ms'] == series[6]
            and _integer(row['time'], 0, 2**63-1) and row['time'] % duration == 0
            and row['known_from_ms'] >= row['time'] + (duration if self.KIND == 'bars' else 0)
            and row['ingested_at'] >= row['known_from_ms']
            and re.fullmatch('[0-9a-f]{64}', row['source_sha256'] or '') is not None,
            'canonical identity/time/provenance mismatch')
        _require(self.MARKET != 'FUTURES' or row['expiry_ms'] is not None
            and row['time'] < row['expiry_ms'], 'delivery expiry required')
        if self.KIND == 'bars':
            _require(all(isinstance(row[k], Decimal) and row[k].is_finite() and row[k] > 0
                         for k in FEATURES[:4])
                and row['low'] <= min(row['open'], row['close']) <= max(row['open'], row['close']) <= row['high']
                and all(isinstance(row[k], Decimal) and row[k].is_finite() and row[k] >= 0
                        for k in ('volume', 'quote_volume', 'volume_native', 'volume_ccy'))
                and row['volume_unit'] == series[4] and row['quote_volume_unit'] == series[5]
                and row['volume_native_unit'] == (series[4] if self.MARKET == 'SPOT' else 'CONTRACTS')
                and row['volume'] == (row['volume_native'] if self.MARKET == 'SPOT' else row['volume_ccy'])
                and row['number_of_trades'] is None and row['taker_buy_base_volume'] is None
                and row['taker_buy_quote_volume'] is None, 'native OHLC/base/quote units or unsupported field')
        else:
            _require(all(row[k] is None or isinstance(row[k], Decimal)
                and row[k].is_finite() and row[k] >= 0 for k in METRICS)
                and row['sum_taker_long_short_vol_ratio'] is None
                and row['open_interest_unit'] == series[4] and row['open_interest_value_unit'] == 'USD'
                and isinstance(row['metric_definition'], str) and row['metric_definition'].startswith('OKX_'),
                'venue-specific metrics units/population')

    def page(self, instrument, *, start_ms, end_ms, cursor=None, max_rows=512,
             max_bytes=MIB, columns=None):
        """Exact owned Arrow page, half-open UTC-ms range and snapshot cursor.

        Whole touched shards are verified once, then decoded from those exact
        bytes. Product/symbol/time are pruned by the covering immutable index;
        column projection applies before returning the owned output table.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq
        _native(instrument, self.MARKET)
        _require(_integer(start_ms, 0, 2**63-1) and _integer(end_ms, 1, 2**63-1)
            and start_ms < end_ms, 'explicit half-open UTC-ms range')
        _require(_integer(max_rows, 1, 4096) and _integer(max_bytes, 65536, 8*MIB), 'row AND byte caps')
        selected = self.schema.names if columns is None else list(columns)
        _require(selected and len(selected) == len(set(selected))
            and all(key in self.schema.names for key in selected), 'known unique column projection')
        query = _digest([CONTRACT, self.snapshot_id, self.DATASET_ID, self.MARKET, instrument,
                         self.KIND, self.INTERVAL, start_ms, end_ms, selected])
        last = start_ms-1
        if cursor is not None:
            try:
                _require(isinstance(cursor, str) and len(cursor) <= 4096, 'bounded cursor')
                value = json.loads(base64.b64decode(cursor, altchars=b'-_', validate=True))
                _require(set(value) == {'v', 'query', 'last'} and value['v'] == 1
                    and value['query'] == query and _integer(value['last'], start_ms, end_ms-1), 'cursor mismatch')
                last = value['last']
            except (ValueError, TypeError, KeyError, UnicodeError):
                raise ValueError('invalid cursor or another query/snapshot') from None
        deadline = time.monotonic()+10
        rows, weight, read_bytes, more = [], 0, 0, False
        previous_part = None
        with closing(self._db()) as db:
            db.set_progress_handler(lambda: time.monotonic() >= deadline, 10000)
            series = self._series(db, instrument)
            candidates = db.execute('SELECT path,sha,bytes,rows,first_ms,last_ms FROM parts '
                'WHERE series_id=? AND last_ms>? AND first_ms<? ORDER BY first_ms,path',
                (series[0], last, end_ms))
            for relative, digest, length, count, first_ms, final_ms in candidates:
                _require(_integer(count, 1, 65536) and _integer(length, 1, 16*MIB)
                    and _integer(first_ms, 0, 2**63-1) and first_ms <= final_ms
                    and (previous_part is None or first_ms > previous_part), 'part order/overlap/footer caps')
                previous_part = final_ms
                _require(relative.startswith(f'crypto/okx/{"metrics" if self.KIND == "metrics" else "ohlcv"}/'),
                         'canonical venue part path required; private state is not readable')
                if read_bytes+length > 64*MIB:
                    _require(bool(rows), 'page source IO cap before any row')
                    more = True
                    break
                read_bytes += length
                path = _path(self.root, relative)
                raw = read_verified_shard(path, length=length, sha256=digest, deadline=deadline)
                with pq.ParquetFile(pa.BufferReader(raw)) as part:
                    _require(part.schema_arrow.equals(self.schema, check_metadata=True)
                        and part.metadata.num_rows == count and part.num_row_groups <= 16,
                        'canonical schema/footer mismatch')
                    previous = None
                    for group in range(part.num_row_groups):
                        _require(part.metadata.row_group(group).total_byte_size <= 16*MIB,
                                 'decoded row-group byte cap')
                        table = part.read_row_group(group, use_threads=False)
                        _require(table.get_total_buffer_size() <= 16*MIB, 'decoded Arrow byte cap')
                        for row in table.to_pylist():
                            self._validate_row(row, instrument, series)
                            stamp = row['time']
                            _require(first_ms <= stamp <= final_ms and (previous is None or stamp > previous),
                                     'canonical sort/duplicate mismatch')
                            previous = stamp
                            if not start_ms <= stamp < end_ms or stamp <= last:
                                continue
                            item = {key: row[key] for key in selected}
                            size = len(json.dumps(item, default=str).encode())*2+512
                            _require(size <= max_bytes, 'single row byte cap')
                            if len(rows) == max_rows or weight+size > max_bytes:
                                more = True
                                break
                            rows.append((stamp, item))
                            weight += size
                        del table
                        if more:
                            break
                del raw
                if more:
                    break
        output_schema = pa.schema([self.schema.field(key) for key in selected], metadata=self.schema.metadata)
        table = pa.Table.from_pylist([row for _, row in rows], schema=output_schema)
        while table.get_total_buffer_size() > max_bytes:
            _require(len(rows) > 1, 'single typed row byte cap')
            rows, more = rows[:len(rows)//2], True
            table = pa.Table.from_pylist([row for _, row in rows], schema=output_schema)
        _require(self._signature() == self.index_signature and time.monotonic() < deadline,
                 'index changed/page deadline')
        state = dict(v=1, query=query, last=rows[-1][0]) if rows else None
        token = base64.urlsafe_b64encode(json.dumps(state, separators=(',', ':')).encode()).decode() if more and state else None
        return dict(table=table, cursor=token, rows=table.num_rows, bytes=table.get_total_buffer_size(),
            read_bytes=read_bytes, snapshot_id=self.snapshot_id, quality=self.release['quality'])

    def iter_batches(self, instrument, **query):
        cursor = query.pop('cursor', None)
        while True:
            result = self.page(instrument, **query, cursor=cursor)
            yield from result['table'].to_batches()
            cursor = result['cursor']
            if cursor is None:
                return

    def _selection(self, symbols, start_date, end_date):
        instruments = self.symbols() if symbols is None else [symbols] if isinstance(symbols, str) else list(symbols)
        _require(instruments and len(instruments) <= 1000 and len(set(instruments)) == len(instruments), 'symbol cap')
        ranges = []
        for instrument in instruments:
            coverage = self.coverage(instrument)
            _require(coverage['rows'] > 0, 'requested series has no accepted rows')
            start = _stamp(start_date) if start_date is not None else coverage['first_ms']
            end = _stamp(end_date)+1 if end_date is not None else coverage['last_ms']+1
            _require(start < end, 'date range order')
            ranges.append((instrument, start, end))
        return ranges

    def _pages(self, selection, *, columns=None, max_rows=250_000, max_bytes=64*MIB):
        charged, count, decoded = 0, 0, 0
        deadline = time.monotonic()+30
        for instrument, start, end in selection:
            cursor = None
            while True:
                _require(time.monotonic() < deadline, 'materialization deadline; use iter_batches')
                result = self.page(instrument, start_ms=start, end_ms=end, cursor=cursor,
                                   columns=columns, max_rows=4096, max_bytes=8*MIB)
                charged += result['read_bytes'];count += result['rows'];decoded += result['bytes']
                _require(charged <= 256*MIB and count <= max_rows and decoded <= max_bytes,
                         'materialization cap; narrow range or use page/iter_batches')
                yield result['table']
                cursor = result['cursor']
                if cursor is None:
                    break

    def load(self, symbols=None, start_date=None, end_date=None, limit=None, check_val=True,
             engine='duckdb', *, columns=None, max_rows=250_000, max_bytes=64*MIB):
        """Legacy-shaped bounded pandas view; numeric floats, UTC-naive time.

        Dates use inclusive endpoint semantics to match existing load(). The
        exact page API instead uses explicit [start_ms,end_ms). A limit does
        not waive source IO/materialization caps. check_val=False cannot disable
        source hashes, provenance, type, units or product checks.
        """
        import pandas as pd
        _require(engine in {'duckdb', 'pyarrow'} and type(check_val) is bool, 'supported engine/check_val')
        _require(_integer(max_rows, 1, 250_000) and _integer(max_bytes, 65536, 64*MIB), 'materialization bounds')
        _require(limit is None or _integer(limit, 1, max_rows), 'positive bounded limit')
        default = ['time', 'symbol', *FEATURES[:5]] if self.KIND == 'bars' else ['time', 'symbol', *METRICS]
        selected = self.schema.names if columns == 'full' else default if columns is None else list(columns)
        _require('time' in selected and 'symbol' in selected, 'time/symbol projection required for pandas view')
        frames = []
        remaining = limit
        for table in self._pages(self._selection(symbols, start_date, end_date), columns=selected,
                                max_rows=max_rows, max_bytes=max_bytes):
            if remaining is not None:
                table = table.slice(0, remaining)
                remaining -= table.num_rows
            frame = table.to_pandas()
            frames.append(frame)
            if remaining == 0:
                break
        result = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=selected)
        result['time'] = pd.to_datetime(result['time'], unit='ms', utc=True).dt.tz_localize(None)
        for field in self.schema:
            if field.name in result and str(field.type).startswith('decimal'):
                result[field.name] = pd.to_numeric(result[field.name], errors='raise').astype('float64')
        result = result.sort_values(['time', 'symbol'], ignore_index=True)
        result.attrs.update(snapshot_id=self.snapshot_id, quality=self.release['quality'],
                            numeric_view='PANDAS_FLOAT_COMPATIBILITY_NOT_LOSSLESS_CANONICAL')
        return result


class CryptoOKX1m(_VenueReader):
    """OKX native perpetual 1m only. Production availability is manifest-gated."""

    def load_resampled(self, symbols=None, timeframe='5m', start_date=None, end_date=None,
                       limit=None, check_val=True, engine='duckdb', *, columns=None,
                       max_rows=250_000, max_bytes=64*MIB):
        """Streaming chunk aggregates, UTC epoch buckets; base AND quote SUM.

        DuckDB has one thread,128MiB RAM and no spill. Canonical exact decimals
        enter Arrow directly; only the final bounded pandas view uses floats.
        Missing bars are not fabricated. Partial buckets carry quality flags.
        """
        import duckdb
        import pandas as pd
        _require(engine == 'duckdb' and type(check_val) is bool, 'bounded DuckDB resampling only')
        _require(_integer(max_rows, 1, 250_000) and _integer(max_bytes, 65536, 64*MIB), 'materialization bounds')
        _require(limit is None or _integer(limit, 1, max_rows), 'positive bounded limit')
        duration = _duration(timeframe)
        selected = ['time', 'symbol', *FEATURES]
        accum, source_bytes = {}, 0
        with duckdb.connect(':memory:') as db:
            db.execute("SET threads=1; SET memory_limit='128MiB'; SET max_temp_directory_size='0B'")
            db.execute('SET preserve_insertion_order=false')
            for table in self._pages(self._selection(symbols, start_date, end_date), columns=selected,
                                    max_rows=250_000, max_bytes=64*MIB):
                source_bytes += table.nbytes
                _require(source_bytes <= 64*MIB, 'resample input cap; narrow range/use chunk API')
                db.register('venue_chunk', table)
                rows = db.execute('SELECT (time // ?) * ? AS bucket,symbol,min(time),max(time),'
                    'arg_min(open,time),max(high),min(low),arg_max(close,time),sum(volume),'
                    'sum(quote_volume),count(*) FROM venue_chunk GROUP BY bucket,symbol '
                    'ORDER BY bucket,symbol', [duration, duration]).fetchall()
                db.unregister('venue_chunk')
                for bucket, symbol, first, last, op, hi, lo, cl, vol, quote, count in rows:
                    key = (bucket, symbol)
                    if key not in accum:
                        accum[key] = [first, last, op, hi, lo, cl, vol, quote, count]
                    else:
                        old = accum[key]
                        with localcontext() as context:
                            context.prec = 80
                            accum[key] = [min(first, old[0]), max(last, old[1]), op if first < old[0] else old[2],
                                max(hi, old[3]), min(lo, old[4]), cl if last > old[1] else old[5],
                                vol+old[6], quote+old[7], count+old[8]]
                    _require(len(accum) <= max_rows and len(accum)*1024 <= max_bytes, 'resample output cap')
        records = []
        for (stamp, symbol), value in sorted(accum.items()):
            _, _, op, hi, lo, cl, vol, quote, count = value
            records.append(dict(time=stamp, symbol=symbol, open=op, high=hi, low=lo, close=cl,
                volume=vol, quote_volume=quote, observed_bars=count,
                quality_flags=[] if count == duration//60_000 else ['RESAMPLED_PARTIAL_OR_GAPPED_BUCKET']))
        result = pd.DataFrame(records, columns=['time', 'symbol', *FEATURES, 'observed_bars', 'quality_flags'])
        if limit is not None:
            result = result.head(limit).copy()
        result['time'] = pd.to_datetime(result['time'], unit='ms', utc=True).dt.tz_localize(None)
        for feature in FEATURES:
            result[feature] = pd.to_numeric(result[feature], errors='raise').astype('float64')
        if columns != 'full':
            projected = ['time', 'symbol', *FEATURES[:5]] if columns is None else list(columns)
            _require(projected and all(key in result.columns for key in projected), 'resample projection')
            result = result[projected]
        result.attrs.update(snapshot_id=self.snapshot_id, quality=self.release['quality'],
            resampling='UTC_EPOCH_BUCKETS_OBSERVED_BARS_ONLY_NO_FILL', numeric_view='PANDAS_FLOAT_COMPATIBILITY')
        return result


class CryptoOKXSpot1m(CryptoOKX1m):
    MARKET = 'SPOT'


class CryptoOKXDelivery1m(CryptoOKX1m):
    MARKET = 'FUTURES'


class OKXFuturesMetrics5m(_VenueReader):
    DATASET_ID = METRICS_ID
    KIND = 'metrics'
    INTERVAL = '5m'


class OKXDailyMatrix(_VenueReader):
    """One canonical long daily table; bounded pivots, not copied wide stores."""
    DATASET_ID = DAILY_ID
    INTERVAL = '1Dutc'
    FEATURES = FEATURES

    def __init__(self, *, market='SWAP', storage_root=None, snapshot_id=None):
        _require(market in {'SPOT', 'SWAP', 'FUTURES'}, 'explicit daily product')
        self.MARKET = market
        super().__init__(storage_root=storage_root, snapshot_id=snapshot_id)

    def _membership(self, preset, selection, strict_pit):
        _require(preset in PRESETS and type(strict_pit) is bool, 'known universe/strict_pit')
        _require((preset.endswith('_spot')) == (self.MARKET == 'SPOT') and self.MARKET != 'FUTURES',
                 'universe/product mismatch; delivery requires explicit IDs')
        start, end = min(row[1] for row in selection), max(row[2] for row in selection)
        with closing(self._db()) as db:
            records = db.execute('SELECT instrument,effective_from_ms,effective_to_ms,ranking_day_ms,proof_verified '
                'FROM universe WHERE preset=? AND effective_to_ms>? AND effective_from_ms<? '
                'ORDER BY effective_from_ms,instrument LIMIT 250001', (preset, start, end)).fetchall()
        _require(records and len(records) <= 250_000, 'universe membership unavailable/cap')
        membership = {}
        proved_days = set()
        for instrument, first, final, ranking, proof in records:
            _native(instrument, self.MARKET)
            _require(_integer(first, 0, 2**63-1) and first % DAY == 0 and final == first+DAY
                and (not strict_pit or proof == 1), 'historical PIT membership is not verified')
            _require(not preset.startswith('top') or ranking == first-DAY, 'previous-close causal ranking required')
            key = (first, instrument)
            _require(key not in membership, 'duplicate universe membership')
            membership[key] = True
            proved_days.add(first)
        if strict_pit:
            expected_days = set(range(start//DAY*DAY, (end-1)//DAY*DAY+1, DAY))
            _require(expected_days <= proved_days, 'PIT membership coverage has missing days')
        return membership

    def load(self, feature, symbols=None, start_date=None, end_date=None, limit=None, check_val=True,
             *, universe=None, strict_pit=True, max_rows=250_000, max_bytes=64*MIB):
        _require(feature in FEATURES, 'daily feature must include native base or quote volume semantics')
        selection = self._selection(symbols, start_date, end_date)
        membership = self._membership(universe, selection, strict_pit) if universe is not None else None
        frame = super().load(symbols, start_date, end_date, None, check_val, columns=['time', 'symbol', feature],
                             max_rows=max_rows, max_bytes=max_bytes)
        attrs = dict(frame.attrs)
        if membership is not None:
            keep = [(int(stamp.value//1_000_000), instrument) in membership
                    for stamp, instrument in zip(frame['time'], frame['symbol'])]
            frame = frame.loc[keep]
        _require(frame['time'].nunique()*max(1, frame['symbol'].nunique()) <= 1_000_000,
                 'wide matrix cell cap; narrow symbols/date range')
        result = frame.pivot(index='time', columns='symbol', values=feature).sort_index()
        result.columns.name = None
        if limit is not None:
            _require(_integer(limit, 1, max_rows), 'positive bounded daily limit')
            result = result.head(limit).copy()
        result.attrs.update(attrs, universe=universe, strict_pit=strict_pit,
                            historical_membership_claim=universe is not None and strict_pit)
        return result

    def load_features(self, features=None, **query):
        selected = list(features or FEATURES)
        _require(selected and len(set(selected)) == len(selected) and all(k in FEATURES for k in selected),
                 'known daily features')
        return {feature: self.load(feature, **query) for feature in selected}
