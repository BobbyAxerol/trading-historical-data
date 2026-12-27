"""Streaming PRIVATE V06 canonical candidate index, not release authority.

Reuses the public index layout but also records private window/batch states.
Only individually closed full windows get coverage/counts. Publisher must
export only the documented public tables into a NEW immutable public index.
Physical source/profile/quarantine/lifecycle/global/reader/user gates are
external, mandatory and never inferred from injected writer receipts here.
"""
from dataclasses import asdict
from pathlib import PurePosixPath
import re

from .venue_bars import Instrument, MINUTE, require
from .venue_canonical_writer import MAX_FILE, input_digest, validate_batch
from .venue_journal import encoded
from .venue_native_rest import MinuteRequest
from .venue_page_acceptance import request_binding

PREFIX = re.compile(r'crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=[A-Za-z0-9_-]{1,64}')
HEX = re.compile('[a-f0-9]{64}')


def initialize(db):
    """Caller passes a NEW private DB already made by create_index()."""
    require(not db.in_transaction and all(db.execute('SELECT count(*) FROM '+name).fetchone()[0] == 0
        for name in ('series','parts','coverage','universe')), 'V06_CANDIDATE_EMPTY_NEW_PUBLIC_LAYOUT')
    db.executescript('''
        CREATE TABLE f_windows(binding TEXT PRIMARY KEY,series_id INTEGER NOT NULL,
            request TEXT NOT NULL,start_ms INTEGER NOT NULL,end_ms INTEGER NOT NULL,
            state TEXT NOT NULL,batches INTEGER NOT NULL,rows INTEGER NOT NULL,
            first_ms INTEGER,last_ms INTEGER,previous_batch_first_ms INTEGER);
        CREATE INDEX f_window_range ON f_windows(series_id,start_ms,end_ms);
        CREATE TABLE f_batches(binding TEXT NOT NULL,ordinal INTEGER NOT NULL,
            path TEXT NOT NULL UNIQUE,sha TEXT NOT NULL,input_sha TEXT NOT NULL,
            bytes INTEGER NOT NULL,rows INTEGER NOT NULL,first_ms INTEGER NOT NULL,
            last_ms INTEGER NOT NULL,PRIMARY KEY(binding,ordinal));
    ''')
    db.commit()


class Candidate:
    """At most one <=4096-row callback in memory, metadata lives on disk.

    Sink failures are sticky. Parts for an incomplete window remain private
    evidence; they are not deleted, exposed or reported as accepted coverage.
    Full-window commit is not by itself an authenticated ingest-resume proof.
    """
    def __init__(self, db, *, prefix, write, guard):
        require(isinstance(prefix,str) and PREFIX.fullmatch(prefix)
            and callable(write) and callable(guard), 'V06_CANDIDATE_EXPLICIT_PRIVATE_SINK')
        self.db,self.prefix,self.write,self.guard = db,prefix,write,guard
        self.request = self.binding = None
        self.failed = False

    def _live(self):
        require(not self.failed, 'V06_CANDIDATE_STICKY_FAILURE')
        self.guard()

    def begin(self, request):
        self._live()
        require(self.request is None and type(request) is MinuteRequest,
            'V06_CANDIDATE_ONE_WINDOW_AT_A_TIME')
        binding,_ = request_binding(request)
        instrument = Instrument(**request.instrument).validate()
        with self.db:
            require(self.db.execute('SELECT count(*) FROM f_windows').fetchone()[0] < 16039,
                'V06_CANDIDATE_STRUCTURAL_WINDOW_CAP')
            require(self.db.execute('SELECT 1 FROM f_windows WHERE binding=?',(binding,)).fetchone() is None,
                'V06_CANDIDATE_NO_IMPLICIT_WINDOW_REPLAY')
            row = self.db.execute("SELECT id,base,quote,expiry_ms FROM series WHERE market=? "
                "AND instrument=? AND kind='bars' AND interval='1m'",
                (instrument.inst_type,instrument.inst_id)).fetchone()
            if row is None:
                count = self.db.execute('SELECT count(*) FROM series').fetchone()[0]
                require(count < 256, 'V06_CANDIDATE_BOUNDED_NATIVE_SERIES')
                sid = count+1
                self.db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (sid,instrument.inst_type,instrument.inst_id,'bars','1m',0,None,None,
                     instrument.base,instrument.quote,instrument.expiry_ms,0,
                     'PRIVATE_COMPLETE_WINDOWS_NOT_FULL_SOURCE_HISTORY'))
            else:
                sid = row[0]
                require(tuple(row[1:]) == (instrument.base,instrument.quote,instrument.expiry_ms),
                    'V06_CANDIDATE_IMMUTABLE_NATIVE_SERIES_DIMENSIONS')
            require(self.db.execute('SELECT 1 FROM f_windows WHERE series_id=? AND start_ms<? '
                'AND end_ms>? LIMIT 1',(sid,request.end_ms,request.start_ms)).fetchone() is None,
                'V06_CANDIDATE_OVERLAPPING_REQUESTS_NOT_SILENTLY_MERGED')
            self.db.execute('INSERT INTO f_windows VALUES(?,?,?,?,?,?,0,0,NULL,NULL,NULL)',
                (binding,sid,encoded(asdict(request)).decode(),request.start_ms,request.end_ms,'OPEN'))
        self.request,self.binding = request,binding

    def add(self, batch):
        self._live()
        require(self.request is not None, 'V06_CANDIDATE_ACTIVE_WINDOW_REQUIRED')
        try:
            checked = validate_batch(batch,self.request)
            window = self.db.execute('SELECT series_id,state,batches,previous_batch_first_ms '
                'FROM f_windows WHERE binding=?',(self.binding,)).fetchone()
            require(window is not None and window[1] == 'OPEN' and checked['ordinal'] == window[2]
                and (window[3] is None or checked['last_ms'] < window[3]),
                'V06_CANDIDATE_EXACT_DESCENDING_BATCH_CHAIN')
            receipt = self.write(batch,self.request)
            expected = f"{self.binding}/part-{checked['ordinal']:08d}.parquet"
            require(isinstance(receipt,dict) and receipt.get('status') ==
                'PRIVATE_MINUTE_SHARD_TYPED_READBACK_NOT_ACCEPTANCE'
                and receipt.get('binding') == self.binding and receipt.get('ordinal') == checked['ordinal']
                and receipt.get('relative_path') == expected
                and all(type(receipt.get(k)) is int and receipt[k] == checked[k]
                    for k in ('rows','encoded_row_bytes','first_ms','last_ms'))
                and type(receipt.get('bytes')) is int and 0 < receipt['bytes'] <= MAX_FILE
                and isinstance(receipt.get('sha256'),str) and HEX.fullmatch(receipt['sha256'])
                and receipt.get('input_sha256') == input_digest(batch['rows'])
                and receipt.get('native_codec_validated') is True
                and receipt.get('amount_scale') == 24
                and receipt.get('schema_contract') == 'hmd-okx-venue-consumer-v1'
                and all(receipt.get(k) is False for k in ('source_proof_verified',
                    'lifecycle_proof_verified','global_overlap_reconciled','data_accepted','consumer_released')),
                'V06_CANDIDATE_EXACT_PRIVATE_TYPED_SHARD_RECEIPT')
            path = str(PurePosixPath(self.prefix)/expected)
            with self.db:
                self.db.execute('INSERT INTO f_batches VALUES(?,?,?,?,?,?,?,?,?)',
                    (self.binding,checked['ordinal'],path,receipt['sha256'],receipt['input_sha256'],
                     receipt['bytes'],checked['rows'],checked['first_ms'],checked['last_ms']))
                self.db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
                    (window[0],path,receipt['sha256'],receipt['bytes'],checked['rows'],
                     checked['first_ms'],checked['last_ms']))
                self.db.execute('UPDATE f_windows SET batches=batches+1,rows=rows+?,first_ms=CASE '
                    'WHEN first_ms IS NULL OR first_ms>? THEN ? ELSE first_ms END,last_ms=CASE '
                    'WHEN last_ms IS NULL OR last_ms<? THEN ? ELSE last_ms END,previous_batch_first_ms=? '
                    'WHERE binding=?',(checked['rows'],checked['first_ms'],checked['first_ms'],
                    checked['last_ms'],checked['last_ms'],checked['first_ms'],self.binding))
            self.guard()
        except BaseException:
            self.failed = True
            raise

    def close(self, window_report, batch_report):
        self._live()
        require(self.request is not None, 'V06_CANDIDATE_ACTIVE_WINDOW_REQUIRED')
        try:
            row = self.db.execute('SELECT series_id,state,batches,rows,first_ms,last_ms FROM f_windows '
                'WHERE binding=?',(self.binding,)).fetchone()
            start,end = self.request.start_ms,self.request.end_ms
            expected = (end-start)//MINUTE
            require(row is not None and row[1] == 'OPEN'
                and all(type(batch_report.get(k)) is int for k in ('batches','emitted_rows','written_rows'))
                and batch_report.get('status') == 'PRIVATE_MINUTE_BATCHES_CLOSED_NOT_CANONICAL_ACCEPTANCE'
                and batch_report.get('binding') == self.binding
                and batch_report.get('batches') == row[2]
                and batch_report.get('emitted_rows') == batch_report.get('written_rows') == row[3] == expected
                and row[4] == start and row[5] == end-MINUTE
                and batch_report.get('consumer_released') is batch_report.get('data_accepted') is False,
                'V06_CANDIDATE_CLOSED_BATCH_ROW_CONSERVATION')
            grid = window_report.get('grid_coverage',{})
            require(window_report.get('status') == 'WINDOW_PAGE_CHAIN_PASS_NOT_GLOBAL_ACCEPTANCE'
                and window_report.get('binding') == self.binding
                and window_report.get('written_rows') == row[3]
                and window_report.get('revision_rows') == 0
                and all(type(window_report.get(k)) is int for k in ('written_rows','revision_rows'))
                and all(type(grid.get(k)) is int for k in ('requested_start_ms','requested_end_ms',
                    'unique_grid_points','expected_grid_points','missing_grid_points'))
                and window_report.get('request_boundary_reached') is True
                and grid.get('requested_start_ms') == start and grid.get('requested_end_ms') == end
                and grid.get('requested_grid_complete') is True
                and grid.get('unique_grid_points') == grid.get('expected_grid_points') == expected
                and grid.get('missing_grid_points') == 0
                and all(window_report.get(k) is False for k in
                    ('source_history_complete','data_accepted','consumer_released')),
                'V06_CANDIDATE_ORIGINAL_COMPLETE_WINDOW_REQUIRED')
            with self.db:
                self.db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)',(row[0],start,end,expected,row[3],0))
                self.db.execute('UPDATE series SET rows=rows+?,first_ms=CASE WHEN first_ms IS NULL '
                    'OR first_ms>? THEN ? ELSE first_ms END,last_ms=CASE WHEN last_ms IS NULL '
                    'OR last_ms<? THEN ? ELSE last_ms END WHERE id=?',
                    (row[3],start,start,end-MINUTE,end-MINUTE,row[0]))
                self.db.execute("UPDATE f_windows SET state='CLOSED' WHERE binding=?",(self.binding,))
            self.request = self.binding = None
            self.guard()
        except BaseException:
            self.failed = True
            raise

    def summary(self):
        self._live()
        require(self.request is None and self.db.execute("SELECT 1 FROM f_windows WHERE state!='CLOSED' LIMIT 1")
            .fetchone() is None, 'V06_CANDIDATE_NO_PARTIAL_WINDOW_CERTIFICATE')
        totals = self.db.execute('SELECT count(*),coalesce(sum(rows),0) FROM f_windows').fetchone()
        shards = self.db.execute('SELECT count(*),coalesce(sum(rows),0) FROM parts').fetchone()
        series = self.db.execute('SELECT count(*),coalesce(sum(rows),0) FROM series').fetchone()
        require(totals[0] > 0 and totals[1] == shards[1] == series[1],
            'V06_CANDIDATE_GLOBAL_PRIVATE_INDEX_ROW_CONSERVATION')
        return dict(status='PRIVATE_CANONICAL_WINDOW_INDEX_NOT_RELEASE',windows=totals[0],
            series=series[0],parts=shards[0],rows=totals[1],source_proof_verified=False,
            global_original_reconciliation_verified=False,lifecycle_proof_verified=False,
            data_accepted=False,consumer_released=False,raw_deleted=0,provider_gets=0)
