"""Additive N04 bars/mark journal using the ALREADY declared amount24 profile.

Legacy HistoryJournal and its defaults remain unchanged. No HTTP, launch,
public release or migration of an old journal. All cursor/recovery/revision
logic remains inherited; only exact V2 physical write/readback is specialized.
Real-codec regression is mandatory before any actual caller uses this source.
"""
import hashlib
import json
import os
from pathlib import Path

from .core_history import HistoryRequest,normalize
from .history_ingest import HistoryJournal,MAX_ARROW_BYTES,MAX_PAGE_BYTES,MAX_ROWS,encoded,exclusive_file,normalize_key
from .history_storage import NONBOOK_NUMERIC_PROFILE,numeric_row,schema
from .nonbook_archive import BoundedSink
from .nonbook_t1 import require
from .numeric_archive import sha,sync_dir

PROFILE=dict(schema='N04_NEW_NONBOOK_JOURNAL_V1',numeric_profile=NONBOOK_NUMERIC_PROFILE,
    rates_scale=24,prices_scale=18,amounts_scale=24,legacy_journal_migration=False)


class IncrementalNonbookJournal(HistoryJournal):
    numeric_profile=NONBOOK_NUMERIC_PROFILE

    def __init__(self,root,*,guard,fault=lambda stage:None):
        guard();root=Path(root)
        require(root.is_absolute() and root.resolve()==root and not root.is_symlink(),
            'N04_EXPLICIT_NEW_PHYSICAL_NONBOOK_JOURNAL')
        marker=root/'numeric-profile.json'
        if root.exists():
            require(root.is_dir() and (not any(root.iterdir()) or marker.is_file()),
                'N04_NO_IN_PLACE_LEGACY_JOURNAL_UPGRADE')
        else:root.mkdir(parents=True)
        if marker.exists():
            require(not marker.is_symlink() and marker.stat().st_size<=4096
                and marker.read_bytes()==encoded(PROFILE),'N04_IMMUTABLE_NONBOOK_JOURNAL_PROFILE')
        else:exclusive_file(marker,encoded(PROFILE))
        super().__init__(root,guard=guard,fault=fault)

    def window(self,request,*,capture_id=None):
        require(request.kind in {'bars','mark'} and request.bar=='1m'
            and request.identity in {'BETH-ETH','ETH-USDT','ETH-USD-SWAP','ETH-USDT-SWAP'}
            and (request.kind!='mark' or request.identity.endswith('-SWAP')),
            'N04_ONLY_APPROVED_SIX_NONBOOK_MINUTE_SERIES')
        return super().window(request,capture_id=capture_id)

    def _part(self,raw_path,rows):
        import pyarrow as pa
        import pyarrow.parquet as pq
        self.guard();require(0<len(rows)<=MAX_ROWS,'N04_EXACT_BOUNDED_JOURNAL_PAGE')
        output_schema=schema(self.numeric_profile)
        table=pa.Table.from_pylist([numeric_row(row,numeric_profile=self.numeric_profile) for row in rows],schema=output_schema)
        require(table.get_total_buffer_size()<=MAX_ARROW_BYTES,'N04_V2_ARROW_PAGE_CAP')
        target=raw_path.with_suffix('.parquet')
        require(not target.is_symlink(),'N04_V2_NO_SYMLINK_PART')
        if not target.exists():
            temporary=target.with_suffix('.parquet.partial')
            with temporary.open('xb') as handle:
                sink=BoundedSink(handle,16*1024**2)
                pq.write_table(table,sink,compression='zstd',compression_level=6,
                    row_group_size=4096,write_statistics=True)
                sink.flush();os.fsync(handle.fileno())
            with pq.ParquetFile(temporary) as reader:
                require(reader.read(use_threads=False).equals(table,check_metadata=True),
                    'N04_V2_EXACT_PRECOMMIT_READBACK')
            os.rename(temporary,target);sync_dir(target.parent)
        with pq.ParquetFile(target) as reader:
            require(reader.read(use_threads=False).equals(table,check_metadata=True),'N04_V2_ORPHAN_PART_EXACT_REUSE')
        return target

    def audit(self,binding):
        import pyarrow.parquet as pq
        state=self.state(binding);request=HistoryRequest(**json.loads(state['request']))
        totals=dict(pages=0,written=0,unchanged=0,revisions=0)
        for page in self.db.execute('SELECT * FROM pages WHERE binding=? ORDER BY ordinal',(binding,)):
            self.guard();raw=self.root/page['raw_path']
            require(raw.resolve().is_relative_to(self.root) and not raw.is_symlink()
                and raw.stat().st_size<=MAX_PAGE_BYTES and sha(raw)==page['raw_sha'],
                'N04_V2_IMMUTABLE_RAW')
            document=json.loads(raw.read_bytes());data=document['data']
            require(type(data) is list and len(data)<=MAX_ROWS,'N04_V2_BOUNDED_ORIGINAL_PAGE')
            source_sha=hashlib.sha256(encoded(data)).hexdigest()
            sources={normalize_key(row):row for row in data}
            if page['part_path'] is not None:
                part=self.root/page['part_path']
                require(part.resolve().is_relative_to(self.root) and not part.is_symlink()
                    and 0<part.stat().st_size<=16*1024**2 and sha(part)==page['part_sha'],
                    'N04_V2_IMMUTABLE_PARQUET')
                with pq.ParquetFile(part) as reader:
                    require(reader.schema_arrow.equals(schema(self.numeric_profile),check_metadata=True)
                        and reader.metadata.num_rows==page['written']<=MAX_ROWS and reader.num_row_groups==1
                        and reader.metadata.row_group(0).total_byte_size<=MAX_ARROW_BYTES,'N04_V2_EXACT_FOOTER')
                    table=reader.read(use_threads=False)
                require(table.get_total_buffer_size()<=MAX_ARROW_BYTES,'N04_V2_DECODED_PAGE_CAP')
                for row in table.to_pylist():
                    source=json.loads(row['raw_json'])
                    require(sources.get(normalize_key(source))==source and row['source_sha256']==source_sha
                        and row['observed_at_ms']==document['observed_at_ms'],'N04_V2_ROW_NATIVE_PROVENANCE')
                    expected=normalize(source,request,observed_ms=document['observed_at_ms'],source_sha256=source_sha)
                    require(expected is not None and numeric_row(expected,numeric_profile=self.numeric_profile)==row,
                        'N04_V2_EXACT_NATIVE_READBACK')
            totals['pages']+=1
            for key in ('written','unchanged','revisions'):totals[key]+=page[key]
        require(totals['pages']==state['pages'],'N04_V2_CURSOR_PAGE_COUNT')
        return dict(totals,acquisition_status=state['status'],consumer_released=False,
            raw_deleted=0,history_complete=False,numeric_profile=self.numeric_profile)
