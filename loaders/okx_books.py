"""Manifest-pinned full L100 replay implementation.

Private construction requires an accepted profile; public construction also
requires canonical release authority. A numeric pilot is neither authority.
No network, DataFrame, global glob/sort, prefetch or writable consumer state.
"""
from __future__ import annotations
import base64
import datetime as dt
import hashlib
import json
from pathlib import Path

from .okx_archive import OkxArchiveError, QualifiedBookState, SourceProfileUnqualified, _sha


def _state_table(rows):
    """Reader-only Arrow encoding; a consumer wheel has no collectors package."""
    import pyarrow as pa
    level=pa.list_(pa.struct([('price',pa.int64()),('quantity',pa.int64()),('order_count',pa.int64())]))
    types=[pa.int32(),pa.int64(),pa.string(),pa.uint8(),pa.int64(),level,level]
    names=['member_ordinal','row_offset','instrument','action','event_ts_ms','bids','asks']
    arrays=[]
    for index in range(7):
        if index<5:
            arrays.append(pa.array([row[index] for row in rows],type=types[index]))
            continue
        offsets,prices,quantities,counts=[0],[],[],[]
        for row in rows:
            for price,quantity,count in row[index]:
                prices.append(price);quantities.append(quantity);counts.append(count)
            offsets.append(len(prices))
        values=pa.StructArray.from_arrays([pa.array(v,type=pa.int64()) for v in (prices,quantities,counts)],
                                         names=['price','quantity','order_count'])
        arrays.append(pa.ListArray.from_arrays(pa.array(offsets,type=pa.int32()),values))
    return pa.Table.from_arrays(arrays,names=names)


def _levels_at(column, row):
    """Decode one bounded list without materializing per-level Python dicts."""
    values=column[row].values
    return list(zip(*(values.field(field).to_pylist() for field in ('price','quantity','order_count'))))


class CoreBookReader:
    """One instrument, ordered immutable segments, pull-based complete states."""
    def __init__(self, manifest_path):
        self._initialize(manifest_path, released_root=None)

    @classmethod
    def from_released(cls, storage_root, instrument, *, snapshot_id=None):
        # This route cannot accept caller-supplied profiles, private indexes or
        # a DATA_ROOT bypass. Resolve the accepted canonical authority first.
        from .okx_replay import resolve_release
        route=resolve_release(storage_root,instrument,snapshot_id=snapshot_id)
        reader=cls.__new__(cls)
        reader._initialize(route['manifest_path'],released_root=Path(storage_root).resolve(),
                           expected_sha256=route['manifest_sha256'])
        reader.release_snapshot_id=route['snapshot_id']
        reader.release_report=route['report']
        return reader

    def _resolve(self, value):
        path=Path(value)
        if self.released_root is not None:
            if path.is_absolute() or '..' in path.parts:
                raise OkxArchiveError('released file must be relative to read-only storage root')
            path=self.released_root/path
            if not path.resolve().is_relative_to(self.released_root):
                raise OkxArchiveError('released file escapes storage root')
            for parent in (path,*path.parents):
                if parent==self.released_root:break
                if parent.is_symlink():raise OkxArchiveError('symlink in released file path')
        return path

    def _initialize(self, manifest_path, *, released_root, expected_sha256=None):
        self.released_root=released_root
        self.path=Path(manifest_path)
        if self.path.is_symlink() or self.path.stat().st_size>16*1024**2:
            raise OkxArchiveError('manifest path/size')
        self.snapshot_id=_sha(self.path)
        if expected_sha256 is not None and self.snapshot_id!=expected_sha256:
            raise OkxArchiveError('accepted instrument manifest hash changed')
        self.manifest=json.loads(self.path.read_text())
        expected_status='QUALIFIED_PRIVATE_CORE30' if released_root is None else 'QUALIFIED_RELEASED_CORE30'
        if self.manifest.get('status')!=expected_status:
            raise SourceProfileUnqualified('DATASET_NOT_QUALIFIED_OR_RELEASED')
        if self.manifest.get('public_consumer_release') is not (released_root is not None):
            raise SourceProfileUnqualified('public release requires separate canonical authority')
        self.profile=self.manifest['profile']
        QualifiedBookState(self.profile)  # Validate before touching any data.
        self.instrument=self.manifest['instrument']
        self.segments=[];self.closed=False;self.reader=None;self.continuation=None
        self.initial_checkpoint=None
        self.initial_checkpoint_time_ms=None
        self._active=False
        self.stats=dict(files_opened=0,groups_read=0,groups_pruned=0,rows_replayed=0,rows_emitted=0,
                        max_input_bytes=0,max_output_bytes=0,max_backing_bytes=0,max_current_levels=0)
        prior_day=None
        for ref in self.manifest['segments']:
            source=self._resolve(ref['path'])
            if source.is_symlink() or source.stat().st_size>32*1024**2 or _sha(source)!=ref['sha256']:
                raise OkxArchiveError('pinned result changed')
            doc=json.loads(source.read_text())
            day=dt.date.fromisoformat(doc['raw']['day'])
            if (doc['raw']['product']!=self.instrument or doc['logical_readback']!='PASS'
                    or doc['gzip_eof_crc']!='PASS' or not doc['snapshots']
                    or (prior_day is not None and day!=prior_day+dt.timedelta(days=1))):
                raise OkxArchiveError('missing/out-of-order/invalid segment')
            prior_day=day
            if doc['diagnostics']['metrics'].get('updates_without_bootstrap') or doc['diagnostics']['metrics'].get('crossed_candidate_states'):
                raise SourceProfileUnqualified('invalid interval in segment')
            self.segments.append((source,ref['sha256'],doc))
        if not self.segments:
            raise OkxArchiveError('no accepted segments')

    def _token(self,binding,cursor):
        return base64.urlsafe_b64encode(json.dumps(dict(version=1,binding=binding,cursor=cursor),separators=(',',':')).encode()).decode()

    def iter_batches(self, *, start_ms, end_ms, depth=100, target_bytes=8*1024**2,
                     after=None, require_full_depth=False, cancelled=None, max_rows=65536,
                     include_cursors=False):
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
        if (self.closed or type(start_ms) is not int or type(end_ms) is not int or start_ms>=end_ms
                or type(depth) is not int or not 1<=depth<=100 or type(target_bytes) is not int
                or not 1024<=target_bytes<=8*1024**2 or type(require_full_depth) is not bool
                or type(max_rows) is not int or not 1<=max_rows<=65536
                or type(include_cursors) is not bool or self._active):
            raise OkxArchiveError('invalid request/depth/byte target')
        first_day=dt.datetime.fromisoformat(self.segments[0][2]['raw']['day']).replace(tzinfo=dt.timezone.utc)
        last_day=dt.datetime.fromisoformat(self.segments[-1][2]['raw']['day']).replace(tzinfo=dt.timezone.utc)+dt.timedelta(days=1)
        if start_ms<int(first_day.timestamp()*1000) or end_ms>int(last_day.timestamp()*1000):
            raise OkxArchiveError('OUTSIDE_ACCEPTED_COVERAGE; never silently truncate')
        release_snapshot_id=getattr(self,'release_snapshot_id',self.snapshot_id)
        binding=hashlib.sha256(json.dumps([release_snapshot_id,self.snapshot_id,self.instrument,start_ms,end_ms,depth,require_full_depth,
                                          'STATE_AT_SOURCE_EVENT'],separators=(',',':')).encode()).hexdigest()
        resume=None
        if after is not None:
            try:
                if not isinstance(after,str) or len(after)>8192:raise ValueError('token size')
                token=json.loads(base64.b64decode(after,altchars=b'-_',validate=True))
                resume=tuple(token['cursor'])
                if (set(token)!={'version','binding','cursor'} or type(token['version']) is not int
                        or token['version']!=1 or token['binding']!=binding or len(resume)!=3
                        or any(type(v) is not int or v<0 for v in resume)):
                    raise ValueError('binding/cursor')
                if resume[0]>=len(self.segments):raise ValueError('segment')
                groups=self.segments[resume[0]][2]['row_groups']
                if resume[1]>=len(groups) or resume[2]>=groups[resume[1]]['rows']:raise ValueError('row')
            except Exception as exc:
                raise OkxArchiveError('invalid continuation') from exc
        seed=None; first_at_start=None
        for segment,(_,_,doc) in enumerate(self.segments):
            for snapshot in doc['snapshots']:
                cursor=(segment,snapshot['group'],snapshot['local_row'])
                eligible=cursor<=resume if resume else snapshot['ts_ms']<start_ms
                if eligible:seed=cursor
                if not resume and snapshot['ts_ms']==start_ms and first_at_start is None:
                    first_at_start=cursor
        if seed is None:seed=first_at_start
        if seed is None:
            raise OkxArchiveError('MISSING_BOOTSTRAP: no accepted past snapshot')
        state=QualifiedBookState(self.profile)
        rows=[];positions=[];estimated=0
        self.initial_checkpoint=None
        self.initial_checkpoint_time_ms=None
        initial_boundary_resolved=False
        previous_ts=None

        def batch():
            nonlocal rows,positions,estimated
            table=_state_table([r[1] for r in rows])
            table=table.append_column('segment_ordinal',pa.array([r[0] for r in rows],type=pa.int32()))
            table=table.append_column('bid_count',pc.list_value_length(table['bids']))
            table=table.append_column('ask_count',pc.list_value_length(table['asks']))
            if include_cursors:
                table=table.append_column('source_continuation',pa.array(
                    [self._token(binding,p) for p in positions],type=pa.string()))
            table=table.replace_schema_metadata({
                b'output_kind':b'STATE_AT_SOURCE_EVENT',b'price_scale':b'9',b'quantity_scale':b'9',
                b'quantity_unit':str(self.profile.get('native_quantity_unit','UNKNOWN')).encode(),
                b'snapshot_id':release_snapshot_id.encode(),b'instrument_manifest_sha256':self.snapshot_id.encode(),
                b'continuity':b'UNVERIFIABLE_NO_SEQUENCE',
                b'queue_observability':b'false',b'event_fidelity':b'ACCEPTED_ARCHIVE_PROFILE_NOT_VENUE_CONTINUITY_PROOF',
                b'profile_id':str(self.profile.get('profile_id','SYNTHETIC_OR_PRIVATE')).encode(),
                b'acceptance_basis':str(self.profile.get('acceptance_basis','SYNTHETIC_OR_PRIVATE')).encode(),
                b'economic_conversion':b'false',b'producer_certified':b'false',
                b'source_time_semantics':b'ARCHIVE_PUSH_TIME',b'exchange_event_time_available':b'false',
                b'receive_time_available':b'false',b'source_action_semantics':b'ORIGINAL_SOURCE_ACTION_NOT_FULL_STATE_FLAG'})
            if table.nbytes>target_bytes or table.get_total_buffer_size()>target_bytes:
                raise OkxArchiveError('STATE_FRAME_TOO_LARGE')
            self.continuation=self._token(binding,positions[-1])
            self.stats['rows_emitted']+=table.num_rows
            self.stats['max_output_bytes']=max(self.stats['max_output_bytes'],table.nbytes)
            self.stats['max_backing_bytes']=max(self.stats['max_backing_bytes'],table.get_total_buffer_size())
            rows=[];positions=[];estimated=0
            return table.to_batches(max_chunksize=table.num_rows)[0]

        self._active=True
        try:
            for segment,(source,ref_sha,doc) in enumerate(self.segments):
                if segment<seed[0]:continue
                if self.closed or (cancelled and cancelled()):return
                if doc['row_groups'][0]['min_ts_ms']>=end_ms:break
                if _sha(self.path)!=self.snapshot_id or _sha(source)!=ref_sha:
                    raise OkxArchiveError('pinned manifest/result mutated')
                part=self._resolve(doc['part']['path'])
                if part.is_symlink() or part.stat().st_size!=doc['part']['bytes'] or _sha(part)!=doc['part']['sha256']:
                    raise OkxArchiveError('pinned Parquet changed')
                reader=pq.ParquetFile(part);self.reader=reader;self.stats['files_opened']+=1
                try:
                    for group,meta in enumerate(doc['row_groups']):
                        if segment==seed[0] and group<seed[1]:
                            self.stats['groups_pruned']+=1;continue
                        if meta['min_ts_ms']>=end_ms:break
                        if meta['arrow_bytes']>32*1024**2:raise OkxArchiveError('oversized input group')
                        if self.closed or (cancelled and cancelled()):return
                        table=reader.read_row_group(group,use_threads=False)
                        if table.get_total_buffer_size()>32*1024**2:raise OkxArchiveError('oversized decoded input')
                        self.stats['groups_read']+=1
                        self.stats['max_input_bytes']=max(self.stats['max_input_bytes'],table.get_total_buffer_size())
                        cols=[table.column(i) for i in range(7)]
                        for local in range(table.num_rows):
                            cursor=(segment,group,local)
                            if cursor<seed:continue
                            if self.closed or (cancelled and cancelled()):return
                            record=[col[local].as_py() for col in cols[:5]]
                            record.extend(_levels_at(cols[side],local) for side in (5,6))
                            if record[4]>=end_ms:break
                            if not initial_boundary_resolved and (cursor>resume if resume else record[4]>=start_ms):
                                if state.valid:
                                    self.initial_checkpoint=state.checkpoint(binding=binding)
                                    self.initial_checkpoint_time_ms=previous_ts
                                initial_boundary_resolved=True
                            bids,asks=state.apply(action=record[3],bids=record[5],asks=record[6],cursor=cursor,depth=depth)
                            previous_ts=record[4]
                            self.stats['rows_replayed']+=1
                            self.stats['max_current_levels']=max(self.stats['max_current_levels'],len(state.bids)+len(state.asks))
                            if record[4]<start_ms or (resume and cursor<=resume):continue
                            if require_full_depth and (len(bids)<depth or len(asks)<depth):
                                raise OkxArchiveError('INSUFFICIENT_ACTUAL_DEPTH')
                            record[5:7]=[bids,asks]
                            width=80+24*(len(bids)+len(asks))+(512 if include_cursors else 0)
                            if width>target_bytes:raise OkxArchiveError('STATE_FRAME_TOO_LARGE')
                            if rows and (estimated+width>target_bytes or len(rows)>=max_rows):
                                yield batch()
                            rows.append((segment,record));positions.append(cursor);estimated+=width
                finally:
                    reader.close();self.reader=None
            # Sparse legs may have no event at all in [T0,T1). Their valid past
            # state is still required as labelled context by a causal multi-leg
            # replay. Never fabricate an in-range event to make it observable.
            if not initial_boundary_resolved and state.valid and not self.closed:
                self.initial_checkpoint=state.checkpoint(binding=binding)
                self.initial_checkpoint_time_ms=previous_ts
            if rows and not self.closed and not (cancelled and cancelled()):yield batch()
        finally:
            if self.reader is not None:self.reader.close();self.reader=None
            self._active=False

    def close(self):
        self.closed=True
        if self.reader is not None:
            self.reader.close();self.reader=None

    def __enter__(self):return self
    def __exit__(self,*_):self.close()
