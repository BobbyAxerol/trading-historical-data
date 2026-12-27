"""Additive private daily profile; old V1 workers/schema stay byte-identical.

Daily amount18 trades unused fractional capacity for twenty integer digits.
Safe Arrow conversion MUST reject nonzero fractions beyond18 or integer
overflow. Metrics/funding remain amount24. This exports no public endpoint.
"""
import hashlib
import json
import os

from .catalog import QualificationError,epoch_ms,exact_decimal
from .client import decode_envelope
from .history_ingest import exclusive_file
from .numeric_archive import sha,sync_dir
from .venue_bars import DAY,require
from .venue_journal import NUMERIC,Request,VenueJournal,encoded,schema


def daily_schema():
    import pyarrow as pa
    old=schema()
    return pa.schema([pa.field(f.name,pa.decimal128(38,18)) if f.name in NUMERIC else f for f in old],
        metadata={**old.metadata,b'contract':b'hmd-okx-venue-private-daily-v2',
            b'precision':b'exact-decimal128-price18-amount18-no-rounding',b'series_kind':b'daily'})


def daily_table_for_query(table):
    """Private bounded V04 primitive: cast each daily part BEFORE any union.

    Never let DuckDB choose a common amount24 type for mixed files: that
    would recreate integer overflow. Safe Arrow casts reject loss; metrics
    and unknown profiles cannot be relabelled as daily.
    """
    accepted=(schema(),daily_schema())
    require(any(table.schema.equals(s,check_metadata=True) for s in accepted),'V02R2_UNKNOWN_DAILY_SCHEMA')
    require(set(table['series_kind'].to_pylist())<={'daily'},'V02R2_QUERY_DAILY_ONLY')
    return table.cast(daily_schema(),safe=True)


class VenueJournalDailyV2(VenueJournal):
    def _part(self,raw_path,rows):
        if rows[0]['series_kind']!='daily':return super()._part(raw_path,rows)
        import pyarrow as pa
        import pyarrow.parquet as pq
        require(all(r['series_kind']=='daily' for r in rows),'V02R2_MIXED_PART_KINDS')
        table=pa.Table.from_pylist(rows,schema=daily_schema())
        require(table.get_total_buffer_size()<=8*1024**2,'VENUE_ARROW_BYTE_CAP')
        part=raw_path.with_suffix('.parquet');require(not part.is_symlink(),'VENUE_SAFE_PART')
        if part.exists():
            with pq.ParquetFile(part) as reader:
                require(reader.read(use_threads=False).equals(table,check_metadata=True),'VENUE_ORPHAN_PARQUET_CONFLICT')
            return part
        temp=part.with_suffix('.parquet.partial')
        with temp.open('xb') as handle:
            pq.write_table(table,handle,compression='zstd',compression_level=6,row_group_size=4096,write_statistics=True)
            handle.flush();os.fsync(handle.fileno())
        with pq.ParquetFile(temp) as reader:
            require(reader.read(use_threads=False).equals(table,check_metadata=True),'VENUE_EXACT_PARQUET_READBACK')
        os.rename(temp,part);sync_dir(part.parent);return part

    def audit(self,binding):
        """One bounded page at a time, original source -> every exact value."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        request=Request(**json.loads(self.state(binding)['request']));total=0;profiles={}
        for page in self.db.execute('SELECT * FROM pages WHERE binding=? ORDER BY ordinal',(binding,)):
            self.guard();raw=self.root/page['raw_path']
            require(not raw.is_symlink() and sha(raw)==page['raw_sha'],'VENUE_COMMITTED_RAW_MUTATION')
            doc=json.loads(raw.read_bytes());response=doc['response'].encode()
            data=decode_envelope(response);source=hashlib.sha256(response).hexdigest()
            if page['part_path'] is not None:
                part=self.root/page['part_path']
                require(not part.is_symlink() and sha(part)==page['part_sha'],'VENUE_COMMITTED_PART_MUTATION')
                originals={str(epoch_ms(r[0] if isinstance(r,list) else r['fundingTime'])):r for r in data}
                with pq.ParquetFile(part) as reader:actual=reader.read(use_threads=False)
                permitted=(schema(),daily_schema()) if request.kind=='daily' else (schema(),)
                require(any(actual.schema.equals(s,check_metadata=True) for s in permitted)
                    and len(actual)==page['written'],'VENUE_COMMITTED_SCHEMA_OR_ROW_COUNT')
                expected=[request.normalize(originals[str(r['time'])],observed_ms=doc['observed_at_ms'],
                    source_sha256=source) for r in actual.to_pylist()]
                require(actual.equals(pa.Table.from_pylist(expected,schema=actual.schema),check_metadata=True),
                    'VENUE_COMMITTED_SOURCE_VALUE_MISMATCH')
                profile=actual.schema.metadata[b'contract'].decode();profiles[profile]=profiles.get(profile,0)+1
            total+=page['written']
        return dict(rows=total,status='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS',profiles=profiles,consumer_released=False)


def quarantine_listing_v2(journal,binding,output):
    """Same whole-series listing isolation, validated against the NEW profile.

    No gate-bypassed normalized row is constructed/stored. Inspect all rows
    so a listing error cannot hide invalid expiry/price/volume/precision.
    """
    import pyarrow as pa
    journal.guard();state=journal.state(binding);request=Request(**json.loads(state['request']))
    path=journal.pending_path(binding)
    require(request.kind=='daily' and request.instrument['listed_ms'] is not None,'V02R2_LISTING_SCOPE')
    require(not path.is_symlink() and path.stat().st_size<=4*1024**2,'V02R2_SAFE_PENDING')
    raw=path.read_bytes();pin=hashlib.sha256(raw).hexdigest()
    pending=journal.db.execute('SELECT * FROM pending WHERE binding=?',(binding,)).fetchone()
    require(pending is not None and tuple(pending)==(binding,state['pages'],pin),'V02R2_PENDING_AUTHORITY')
    doc=json.loads(raw);require(doc['binding']==binding and doc['cursor']==state['cursor'],'V02R2_PENDING_CURSOR')
    response=doc['response'].encode();source=hashlib.sha256(response).hexdigest();data=decode_envelope(response)
    require(0<len(data)<=300,'V02R2_QUARANTINE_PAGE_CAP');stamps=[];conflicts=[]
    for original in data:
        try:request.normalize(original,observed_ms=doc['observed_at_ms'],source_sha256=source)
        except QualificationError as exc:
            if str(exc)!='OKX_PRE_LISTING_ROW':raise
            stamp=epoch_ms(original[0]);expiry=request.instrument['expiry_ms']
            require(expiry is None or stamp<expiry,'OKX_POST_EXPIRY_ROW')
            require(stamp+DAY<=request.instrument['listed_ms'],'V02R2_LISTING_WITNESS')
            conflicts.append(stamp)
        if original[-1]=='1':
            for value in original[1:8]:pa.scalar(exact_decimal(value),type=pa.decimal128(38,18))
        stamps.append(epoch_ms(original[0]))
    upper=int(state['cursor']) if state['cursor'] is not None else request.end_ms
    require(len(stamps)==len(set(stamps)),'VENUE_DUPLICATE_WITHIN_PAGE')
    require(min(stamps)<upper and max(stamps)<=upper,'VENUE_PAGINATION_NO_STRICT_OLDER_PROGRESS')
    require(conflicts,'V02R2_NO_LISTING_CONFLICT')
    evidence=dict(status='QUARANTINED_WHOLE_SERIES_SOURCE_LISTING_CONFLICT',binding=binding,
        series=state['series'],request=json.loads(state['request']),cursor_unchanged=state['cursor'],
        committed_pages_unchanged=state['pages'],pending_ordinal=state['pages'],
        raw_path=path.relative_to(journal.root).as_posix(),raw_sha256=pin,source_response_sha256=source,
        source_rows=len(data),conflicting_rows=len(conflicts),first_conflict_ms=min(conflicts),
        last_conflict_ms=max(conflicts),listed_ms=request.instrument['listed_ms'],
        consumer_released=False,cursor_advanced=False,validation_profile='daily-v2-amount18')
    output.mkdir(exist_ok=True);exclusive_file(output/(binding+'.json'),encoded(evidence))
    require(journal.state(binding)==state,'V02R2_QUARANTINE_CHANGED_CURSOR');return evidence


def retained_or_ingest_v2(journal,binding,output,*,raw=None,observed_ms=None):
    try:
        result=journal.recover(binding) if raw is None else journal.ingest(binding,raw,observed_ms=observed_ms)
        return result,None
    except QualificationError as exc:
        if str(exc)!='OKX_PRE_LISTING_ROW':raise
        return None,quarantine_listing_v2(journal,binding,output)
