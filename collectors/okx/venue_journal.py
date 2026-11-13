"""V02 private page transport. Reuses the durable journal, not its old scope.

Raw response and exact numeric Parquet precede every cursor commit. The old
HistoryJournal/request/precision profiles remain untouched for frozen workers.
This is acquisition staging, never a published reader or historical PIT proof.
"""
from dataclasses import asdict, dataclass
from decimal import Decimal
import hashlib
import json
import os

from .catalog import epoch_ms, exact_decimal
from .history_ingest import HistoryJournal, exclusive_file
from .numeric_archive import sha, sync_dir
from .venue_bars import (Instrument, METRIC_ROUTES, RATIO_FIELDS, metric_context,
                         normalize_candle, normalize_open_interest, normalize_ratio, require)

DAILY='/api/v5/market/history-candles'
FUNDING='/api/v5/public/funding-rate-history'
KINDS=('open_interest',*RATIO_FIELDS,'funding','daily')
TERMINAL={'REQUEST_BOUNDARY_REACHED','SOURCE_EMPTY_UNRESOLVED'}
NUMERIC=('open','high','low','close','volume','quote_volume','volume_native','volume_ccy',
    'sum_open_interest','sum_open_interest_value','open_interest_contracts','value',
    'count_toptrader_long_short_ratio','sum_toptrader_long_short_ratio','count_long_short_ratio',
    'sum_taker_long_short_vol_ratio','native_rate','predicted_rate_retrospective',
    'taker_buy_base_volume','taker_buy_quote_volume')
TEXT=('symbol','venue','market','contract_type','interval','volume_native_unit','volume_unit',
    'quote_currency','quote_volume_unit','source','source_sha256','known_time_basis',
    'open_interest_unit','open_interest_value_unit','metric','metric_definition','rate_role',
    'native_rate_basis','source_rate_field','raw_json','series_kind')
INTS=('time','ingested_at','known_from_ms','expiry_ms','number_of_trades')


def encoded(value):
    def decimal(item):
        if isinstance(item,Decimal):return str(item)
        raise TypeError('noncanonical JSON value')
    return json.dumps(value,default=decimal,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def schema():
    import pyarrow as pa
    return pa.schema([(k,pa.string()) for k in TEXT]+[(k,pa.int64()) for k in INTS]+
        [(k,pa.decimal128(38,18 if k in {'open','high','low','close'} else 24)) for k in NUMERIC]+
        [('quality_flags',pa.list_(pa.field('element',pa.string())))],
        metadata={b'contract':b'hmd-okx-venue-private-v1',b'precision':b'exact-decimal128-price18-amount24-no-rounding',
                  b'consumer_release':b'false',b'universe_basis':b'current-observed-not-historical-PIT'})


def digest(row):
    return hashlib.sha256(encoded({k:v for k,v in row.items()
        if k not in {'source_sha256','ingested_at'}})).hexdigest()


@dataclass(frozen=True)
class Request:
    kind:str
    instrument:dict
    start_ms:int
    end_ms:int

    def params(self,cursor=None):
        inst=Instrument(**self.instrument).validate()
        require(self.kind in KINDS and type(self.start_ms) is int and type(self.end_ms) is int
            and 0<=self.start_ms<self.end_ms,'VENUE_REQUEST_SCOPE')
        upper=self.end_ms if cursor is None else int(cursor)
        require(self.start_ms<upper<=self.end_ms,'VENUE_CURSOR_INTERVAL')
        params={'instId':inst.inst_id}
        if self.kind=='daily':params.update(bar='1Dutc',limit='300',after=str(upper))
        elif self.kind=='funding':
            require(inst.inst_type=='SWAP','VENUE_FUNDING_SWAP_ONLY')
            params.update(limit='400',after=str(upper))
        else:
            require(inst.inst_type=='SWAP','VENUE_METRICS_SWAP_ONLY')
            params.update(period='5m',limit='100',end=str(upper))
        return params

    @property
    def path(self):return DAILY if self.kind=='daily' else FUNDING if self.kind=='funding' else METRIC_ROUTES[self.kind]

    def normalize(self,original,*,observed_ms,source_sha256):
        inst=Instrument(**self.instrument)
        args=dict(observed_ms=observed_ms,source_sha256=source_sha256)
        if self.kind=='daily':row=normalize_candle(original,inst,interval='1Dutc',**args)
        elif self.kind=='open_interest':row=normalize_open_interest(original,inst,period='5m',**args)
        elif self.kind in RATIO_FIELDS:row=normalize_ratio(original,inst,kind=self.kind,period='5m',**args)
        else:
            require(isinstance(original,dict) and original.get('instId')==inst.inst_id
                and original.get('realizedRate') not in {None,''},'VENUE_FUNDING_NATIVE_SETTLEMENT')
            stamp=epoch_ms(original['fundingTime'])
            row=dict(time=stamp,symbol=inst.inst_id,venue='OKX',market=inst.inst_type,
                interval='PER_SETTLEMENT',native_rate=exact_decimal(original['realizedRate']),
                predicted_rate_retrospective=exact_decimal(original['fundingRate']),
                source=FUNDING,source_rate_field='realizedRate',rate_role='settled_funding',
                native_rate_basis='PER_SETTLEMENT',**metric_context(inst,stamp=stamp,**args),
                quality_flags=['PREDICTED_RATE_IS_RETROSPECTIVE_NOT_FORECAST_VINTAGE'])
        if row is not None:
            row.update(raw_json=encoded(original).decode(),series_kind=self.kind)
        return row


class VenueJournal(HistoryJournal):
    """Own schema/requests; inherits FULL-sync SQLite, writer lock and tables."""
    REQUEST_TYPE=Request
    PAGE_LIMITS={'daily':300,'funding':400}

    def window(self,request,*,capture_id=None):
        require(capture_id is None,'VENUE_SINGLE_CAPTURE_NO_BUDGET_RESET')
        require(type(request) is self.REQUEST_TYPE,'VENUE_EXPLICIT_REQUEST_PROFILE')
        request.params();raw=encoded(asdict(request)).decode()
        binding=hashlib.sha256(raw.encode()).hexdigest()
        series=encoded([request.kind,request.instrument['inst_id']]).decode()
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO windows VALUES(?,?,?,NULL,0,'IN_PROGRESS')",(binding,raw,series))
        state=self.state(binding)
        require(state['request']==raw and state['series']==series,'VENUE_BINDING_CONFLICT')
        folder=self.root/binding;require(not folder.is_symlink(),'VENUE_SAFE_FOLDER');folder.mkdir(exist_ok=True)
        return binding

    def next_params(self,binding):
        require(not self.pending_path(binding).exists(),'DURABLE_RESPONSE_PENDING_RECOVERY_NO_NEW_GET')
        state=self.state(binding)
        return None if state['status'] in TERMINAL else self.REQUEST_TYPE(**json.loads(state['request'])).params(state['cursor'])

    def ingest(self,binding,raw,*,observed_ms):
        """Actual original envelope, not a parsed/re-encoded substitute."""
        self.guard();state=self.state(binding)
        require(state['status'] not in TERMINAL and isinstance(raw,bytes) and len(raw)<=2*1024**2,
            'VENUE_PENDING_BYTE_OR_STATUS_CAP')
        body=encoded(dict(binding=binding,cursor=state['cursor'],observed_at_ms=epoch_ms(observed_ms),
            response=raw.decode('utf-8')))
        require(len(body)<=4*1024**2,'VENUE_DURABLE_PAGE_CAP')
        exclusive_file(self.pending_path(binding),body)
        expected=(binding,state['pages'],hashlib.sha256(body).hexdigest())
        with self.db:
            old=self.db.execute('SELECT * FROM pending WHERE binding=?',(binding,)).fetchone()
            require(old is None or tuple(old)==expected,'VENUE_PENDING_CONFLICT')
            self.db.execute('INSERT OR IGNORE INTO pending VALUES(?,?,?)',expected)
        self.fault('after_raw_fsync')
        return self.recover(binding)

    def recover(self,binding):
        from .client import decode_envelope
        self.guard();state=self.state(binding);request=self.REQUEST_TYPE(**json.loads(state['request']))
        raw_path=self.pending_path(binding)
        require(not raw_path.is_symlink() and raw_path.stat().st_size<=4*1024**2,'VENUE_SAFE_PENDING')
        raw=raw_path.read_bytes();pending=self.db.execute('SELECT * FROM pending WHERE binding=?',(binding,)).fetchone()
        require(pending is not None and tuple(pending)==(binding,state['pages'],hashlib.sha256(raw).hexdigest()),
            'VENUE_PENDING_AUTHORITY')
        document=json.loads(raw)
        require(document['binding']==binding and document['cursor']==state['cursor'],'VENUE_PENDING_REQUEST')
        response=document['response'].encode();source=hashlib.sha256(response).hexdigest()
        data=decode_envelope(response)
        require(len(data)<=self.PAGE_LIMITS.get(request.kind,100),
            'VENUE_SOURCE_PAGE_ROW_CAP')
        rows=[];stamps=[]
        for original in data:
            stamp=epoch_ms(original[0] if isinstance(original,list) else original['fundingTime']);stamps.append(stamp)
            row=request.normalize(original,observed_ms=document['observed_at_ms'],source_sha256=source)
            if row is not None and request.start_ms<=row['time']<request.end_ms:rows.append(row)
        require(len(stamps)==len(set(stamps)),'VENUE_DUPLICATE_WITHIN_PAGE')
        cursor=min(stamps) if stamps else state['cursor']
        if stamps:
            upper=int(state['cursor']) if state['cursor'] is not None else request.end_ms
            require(cursor<upper and max(stamps)<=upper,'VENUE_PAGINATION_NO_STRICT_OLDER_PROGRESS')
        status='SOURCE_EMPTY_UNRESOLVED' if not stamps else 'REQUEST_BOUNDARY_REACHED' if cursor<=request.start_ms else 'PAGE_COMMITTED_NOT_COMPLETE'
        selected=[];unchanged=0;changed=[]
        for row in sorted(rows,key=lambda r:r['time']):
            key=str(row['time']);value=digest(row)
            previous=self.db.execute('SELECT * FROM current_events WHERE series=? AND event_key=?',(state['series'],key)).fetchone()
            if previous is not None and previous['digest']==value:unchanged+=1;continue
            if previous is not None:changed.append((key,dict(previous),value))
            selected.append(row)
        part=self._part(raw_path,selected) if selected else None
        self.fault('after_part_fsync');self.guard()
        with self.db:
            require(self.state(binding)==state,'VENUE_CONCURRENT_CURSOR_CHANGE')
            self.db.execute('INSERT INTO pages VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (binding,state['pages'],str(raw_path.relative_to(self.root)),sha(raw_path),
                 str(part.relative_to(self.root)) if part else None,sha(part) if part else None,
                 len(rows),len(selected),unchanged,len(changed),min(stamps) if stamps else None,max(stamps) if stamps else None))
            for key,old,value in changed:
                self.db.execute('INSERT INTO revisions VALUES(?,?,?,?,?,?,?,?)',
                    (state['series'],key,old['digest'],value,old['binding'],old['page'],binding,state['pages']))
            for number,row in enumerate(selected):
                self.db.execute('INSERT OR REPLACE INTO current_events VALUES(?,?,?,?,?,?)',
                    (state['series'],str(row['time']),digest(row),binding,state['pages'],number))
            self.db.execute('UPDATE windows SET cursor=?,pages=pages+1,status=? WHERE binding=?',(str(cursor) if cursor is not None else None,status,binding))
            self.db.execute('DELETE FROM pending WHERE binding=?',(binding,));self.fault('before_cursor_commit')
        self.fault('after_cursor_commit')
        return dict(self.state(binding),written=len(selected),unchanged=unchanged,revisions=len(changed))

    def _part(self,raw_path,rows):
        import pyarrow as pa
        import pyarrow.parquet as pq
        table=pa.Table.from_pylist(rows,schema=schema())
        require(table.get_total_buffer_size()<=8*1024**2,'VENUE_ARROW_BYTE_CAP')
        part=raw_path.with_suffix('.parquet');require(not part.is_symlink(),'VENUE_SAFE_PART')
        if part.exists():
            with pq.ParquetFile(part) as reader:require(reader.read(use_threads=False).equals(table,check_metadata=True),'VENUE_ORPHAN_PARQUET_CONFLICT')
            return part
        temp=part.with_suffix('.parquet.partial')
        with temp.open('xb') as handle:
            pq.write_table(table,handle,compression='zstd',compression_level=6,row_group_size=4096,write_statistics=True)
            handle.flush();os.fsync(handle.fileno())
        with pq.ParquetFile(temp) as reader:require(reader.read(use_threads=False).equals(table,check_metadata=True),'VENUE_EXACT_PARQUET_READBACK')
        os.rename(temp,part);sync_dir(part.parent);return part

    def summary(self):
        return [dict(r) for r in self.db.execute('''SELECT w.binding,w.series,w.status,w.cursor,w.pages,
            SUM(p.written) rows,SUM(p.revisions) revisions,SUM(p.unchanged) unchanged,
            MIN(p.min_ms) first_source_ms,MAX(p.max_ms) last_source_ms
            FROM windows w LEFT JOIN pages p USING(binding) GROUP BY w.binding ORDER BY w.series''')]

    def audit(self,binding):
        """Bounded page-by-page audit; original envelope -> every exact field."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        request=self.REQUEST_TYPE(**json.loads(self.state(binding)['request']));total=0
        for page in self.db.execute('SELECT * FROM pages WHERE binding=? ORDER BY ordinal',(binding,)):
            self.guard();raw=self.root/page['raw_path']
            require(not raw.is_symlink() and sha(raw)==page['raw_sha'],'VENUE_COMMITTED_RAW_MUTATION')
            doc=json.loads(raw.read_bytes());response=doc['response'].encode()
            data=json.loads(response)['data'];source=hashlib.sha256(response).hexdigest()
            if page['part_path'] is not None:
                part=self.root/page['part_path']
                require(not part.is_symlink() and sha(part)==page['part_sha'],'VENUE_COMMITTED_PART_MUTATION')
                originals={str(epoch_ms(r[0] if isinstance(r,list) else r['fundingTime'])):r for r in data}
                with pq.ParquetFile(part) as reader:
                    actual=reader.read(use_threads=False)
                    require(actual.schema.equals(schema(),check_metadata=True) and len(actual)==page['written'],
                        'VENUE_COMMITTED_SCHEMA_OR_ROW_COUNT')
                    expected=[request.normalize(originals[str(r['time'])],observed_ms=doc['observed_at_ms'],
                        source_sha256=source) for r in actual.to_pylist()]
                    require(actual.equals(pa.Table.from_pylist(expected,schema=schema()),check_metadata=True),
                        'VENUE_COMMITTED_SOURCE_VALUE_MISMATCH')
            total+=page['written']
        return dict(rows=total,status='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS',consumer_released=False)
