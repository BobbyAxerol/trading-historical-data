"""Pinned ETH coin derivative archive replay; no engine dependency or IO fallback.

One immutable chain file is shared by all members. Its member/group index is
metadata, not another copy of raw or materialized full-state history.
"""
from __future__ import annotations
import base64
import datetime as dt
import hashlib
import json
from pathlib import Path
import re

from storage_manifest import assert_loader_compatible
from .okx_archive import OkxArchiveError, QualifiedBookState, _sha
from .okx_books import _state_table, _levels_at
from .okx_snapshot_catalog import select_reference, SnapshotUnavailable

DATASET_ID = 'okx_eth_coin_derivatives_v1'
PROFILE_ID = 'okx_eth_coin_archive_absolute_v1'


def derivative_identity(name):
    if not isinstance(name, str):
        return None
    match = re.fullmatch(r'ETH-USD-([0-9]{6})(?:-([0-9]+(?:\.[0-9]+)?)-([CP]))?', name)
    if not match:
        return None
    try:
        expiry = dt.datetime.strptime(match[1], '%y%m%d').replace(hour=8, tzinfo=dt.timezone.utc)
    except ValueError:
        return None
    from decimal import Decimal
    if match[2] is not None and Decimal(match[2]) <= 0:
        return None
    return dict(instrument=name, inst_type='OPTION' if match[2] else 'FUTURES', family='ETH-USD',
        strike=match[2], option_right=match[3], nominal_expiry_ms=int(expiry.timestamp()*1000),
        expiry_basis='NATIVE_ID_DATE_AND_DOCUMENTED_08UTC_NOT_HISTORICAL_RULE_VINTAGE',
        premium_ccy='ETH' if match[2] else None, price_ccy='ETH' if match[2] else 'USD',
        settlement_ccy='ETH', native_quantity_unit='CONTRACTS', economic_conversion=False,
        historical_contract_factors='NOT_APPLIED')


def native_profile():
    return dict(profile_id=PROFILE_ID, status='REPLAY_QUALIFIED', quantity_semantics='ABSOLUTE_DELETE_ZERO',
        snapshot_complete=True, source_depth=400, native_quantity_unit='CONTRACTS',
        source_time_semantics='ARCHIVE_PUSH_TIME', economic_conversion=False,
        continuity='UNVERIFIABLE_NO_SEQUENCE', producer_certified=False,
        acceptance_basis='DOCUMENTED_PRODUCT_RULES_AND_EMPIRICAL_ARCHIVE_MAPPING')


def resolve_bundle(root, snapshot_id=None):
    from .okx_replay import CONTRACT, BookReplayUnavailable, _pinned_json
    entry = assert_loader_compatible(root, dataset_id=DATASET_ID, loader_contract_version=CONTRACT)
    try:
        ref = select_reference(root,entry,contract=CONTRACT,snapshot_id=snapshot_id)
    except SnapshotUnavailable as exc:
        raise BookReplayUnavailable(f'snapshot selection failed: {exc}') from exc
    _, bundle = _pinned_json(root, ref)
    if (bundle.get('status') != 'PASS_NATIVE_ETH_DERIVATIVES' or bundle.get('contract_version') != CONTRACT
            or bundle.get('consumer_released') is not True or bundle.get('profile') != native_profile()
            or not isinstance(bundle.get('instruments'), dict)):
        raise BookReplayUnavailable('ETH_DERIVATIVE_NATIVE_PROFILE_NOT_ACCEPTED')
    _, proof = _pinned_json(root, bundle.get('qualification_reference'))
    if proof.get('status') != 'NATIVE_ETH_DERIVATIVE_SOURCE_PASS' or proof.get('profile') != native_profile():
        raise BookReplayUnavailable('derivative source proof not accepted')
    return bundle, ref['sha256']


def quote_row(instrument,stamp,bids,asks,*,source_cursor=None,snapshot_id=None):
    from decimal import Decimal
    scale=Decimal(10)**9
    result=dict(derivative_identity(instrument),venue='OKX',event_ts_ms=stamp,known_from_ms=stamp,
        quote_source='observed',derivation='BBO_FROM_RECONSTRUCTED_NATIVE_BOOK',
        source_time_semantics='ARCHIVE_PUSH_TIME',source_cursor=source_cursor,snapshot_id=snapshot_id,
        bid_count=len(bids),ask_count=len(asks),executable_bbo=bool(bids and asks),
        bid_price=None,ask_price=None,bid_quantity=None,ask_quantity=None)
    for side,values in (('bid',bids),('ask',asks)):
        if values:
            price,quantity,_=values[0]
            result[side+'_price']=Decimal(price)/scale
            result[side+'_quantity']=Decimal(quantity)/scale
    return result


def quote_schema():
    import pyarrow as pa
    sample=quote_row('ETH-USD-261101-2000-C',0,(),())
    return pa.schema([(name,pa.decimal128(38,18) if name in {'bid_price','ask_price','bid_quantity','ask_quantity'}
        else pa.int64() if name.endswith('_ms') else pa.int32() if name in {'bid_count','ask_count'}
        else pa.bool_() if name in {'economic_conversion','executable_bbo'} else pa.string()) for name in sample],
        metadata={b'schema':b'okx.observed_option_bbo.v1',b'derivation':b'BBO_FROM_RECONSTRUCTED_NATIVE_BOOK',
                  b'quantity_unit':b'CONTRACTS',b'price_ccy':b'ETH',b'consumer_engine':b'INDEPENDENT_CONTRACT'})


def explicit_quotes_asof(root,*,instruments,at_ms,max_quote_age_ms,snapshot_id=None):
    if (not isinstance(instruments,(list,tuple)) or not 1<=len(instruments)<=64
            or len(set(instruments))!=len(instruments)
            or any((info:=derivative_identity(n)) is None or info['inst_type']!='OPTION' for n in instruments)):
        raise OkxArchiveError('explicit bounded ETH coin option identities required')
    result=[]
    for name in instruments:
        with DerivativeBookReader.from_released(root,name,snapshot_id=snapshot_id) as reader:
            latest=None
            for batch in reader.iter_batches(start_ms=at_ms,end_ms=at_ms+1,depth=100,
                                              target_bytes=65536,max_rows=64):
                for local in range(batch.num_rows):
                    latest=quote_row(name,batch.column('event_ts_ms')[local].as_py(),
                        _levels_at(batch.column('bids'),local),_levels_at(batch.column('asks'),local),
                        source_cursor=reader.continuation,snapshot_id=reader.snapshot_id)
            if latest is None and reader.initial_checkpoint is not None:
                state=reader.initial_checkpoint
                latest=quote_row(name,reader.initial_checkpoint_time_ms,state['bids'][:100],state['asks'][:100],
                                 snapshot_id=reader.snapshot_id)
            if latest is None or latest['event_ts_ms']>at_ms or at_ms-latest['event_ts_ms']>max_quote_age_ms:
                raise OkxArchiveError('MISSING_OR_STALE_OBSERVED_OPTION_QUOTE')
            # An explicitly requested empty side remains null/non-executable,
            # never changed into a zero-price quote or padded liquidity.
            result.append(latest)
    return result


class DerivativeBookReader:
    """One instrument/member, indexed groups, exact same-ms physical cursor."""
    @classmethod
    def from_released(cls, root, instrument, *, snapshot_id=None):
        from .okx_replay import CONTRACT, BookReplayUnavailable, _pinned_json, _root
        root = _root(root)
        bundle, identity = resolve_bundle(root, snapshot_id)
        if derivative_identity(instrument) is None or instrument not in bundle['instruments']:
            raise BookReplayUnavailable('DERIVATIVE_INSTRUMENT_NOT_RELEASED')
        self = cls.__new__(cls)
        self.root, self.instrument = root, instrument
        self.snapshot_id = self.release_snapshot_id = identity
        self.profile = dict(native_profile(), evidence_sha256=bundle['qualification_reference']['sha256'])
        self.identity = derivative_identity(instrument)
        self.segments = []
        self.closed, self.reader, self._active = False, None, False
        self.continuation = self.initial_checkpoint = self.initial_checkpoint_time_ms = None
        self.stats = dict(files_opened=0,groups_read=0,groups_pruned=0,rows_replayed=0,rows_emitted=0,
            max_input_bytes=0,max_output_bytes=0,max_backing_bytes=0,max_current_levels=0)
        previous_end = None
        self.coverage_intervals = []
        for ref in bundle['instruments'][instrument]['segments']:
            _, doc = _pinned_json(root, ref)
            member = doc['members'][instrument]
            if (doc.get('status') != 'NATIVE_ETH_DERIVATIVE_DAY_PASS' or member.get('status') != 'PASS'
                    or not member['snapshots'] or not member['groups'] or member['first_ms'] > member['last_ms']):
                raise BookReplayUnavailable('DERIVATIVE_MEMBER_UNQUALIFIED')
            start, end = doc['start_ms'], doc['end_ms']
            if (type(start) is not int or type(end) is not int or start % 86400000
                    or end-start != 86400000 or not start <= member['first_ms'] <= member['last_ms'] < end
                    or (previous_end is not None and start < previous_end)):
                raise BookReplayUnavailable('DERIVATIVE_INVALID_OR_OVERLAPPING_DAY_INDEX')
            admitted_end = min(end, self.identity['nominal_expiry_ms'])
            if member['first_ms'] < admitted_end:
                if self.coverage_intervals and start == previous_end:
                    self.coverage_intervals[-1]['end_ms'] = admitted_end
                    self.coverage_intervals[-1]['last_segment'] = len(self.segments)
                else:
                    self.coverage_intervals.append(dict(start_ms=member['first_ms'], end_ms=admitted_end,
                        first_segment=len(self.segments), last_segment=len(self.segments)))
            previous_end = end
            # Keep only this member and its indexed groups. Retaining each
            # whole day dictionary also retained ~700 unrelated members/day
            # and could turn a tiny explicit-ID request into month-sized RAM.
            lean = {k: doc[k] for k in ('start_ms', 'end_ms', 'part')}
            lean['groups'] = {group: doc['groups'][group] for group in member['groups']}
            self.segments.append((ref, lean, member))
        if not self.segments or not self.coverage_intervals:
            raise BookReplayUnavailable('DERIVATIVE_NO_ACCEPTED_DAYS')
        self.coverage_start_ms = self.coverage_intervals[0]['start_ms']
        # An expiring member may emit a final control observation just after
        # 08UTC; its presence never permits post-expiry executable pricing.
        self.coverage_end_ms = self.coverage_intervals[-1]['end_ms']
        barriers=sum(m.get('metrics',{}).get('new_snapshot_barriers_after_updates',0) for _,_,m in self.segments)
        matching=sum(m.get('metrics',{}).get('prior_candidate_equals_new_snapshot',0) for _,_,m in self.segments)
        self.release_report = dict(status='RELEASED_BOOK_REPLAY', dataset_id=DATASET_ID, venue='OKX',
            instrument=instrument, snapshot_id=identity, representation='archive_snapshot_update_stateful',
            book_replay=True,native_quantity=True,native_quantity_unit='CONTRACTS',
            economic_conversion=False,venue_sequence_continuity=False,queue_observability=False,
            continuity='UNVERIFIABLE_NO_SEQUENCE',source_time_semantics='ARCHIVE_PUSH_TIME',
            source_profile_sha256=bundle['qualification_reference']['sha256'],profile_id=PROFILE_ID,
            producer_certified=False,engine_integration='CONSUMER_OWNED_NOT_A_DATA_RELEASE_GATE',
            snapshot_barrier_comparisons=barriers,snapshot_barrier_differences=barriers-matching,
            snapshot_difference_policy='AUTHORITATIVE_RESET_NOT_A_SEQUENCE_CHECKSUM',
            coverage_intervals=[{k: v for k, v in item.items() if k.endswith('_ms')}
                                for item in self.coverage_intervals],
            multi_leg_merge=False,**{k:v for k,v in self.identity.items() if k not in {'instrument','native_quantity_unit','economic_conversion'}})
        return self

    def assert_interval(self, start_ms, end_ms):
        for interval in self.coverage_intervals:
            if interval['start_ms'] <= start_ms < end_ms <= interval['end_ms']:
                return interval
        raise OkxArchiveError('DERIVATIVE_DAY_GAP_OR_OUTSIDE_ACCEPTED_COVERAGE; no silent stitch')

    def _part(self, ref):
        path = self.root/ref['path']
        if (Path(ref['path']).is_absolute() or '..' in Path(ref['path']).parts
                or not path.resolve().is_relative_to(self.root) or path.stat().st_size != ref['bytes']):
            raise OkxArchiveError('derivative part path/size drift')
        for parent in (path,*path.parents):
            if parent == self.root:
                break
            if parent.is_symlink():
                raise OkxArchiveError('symlink in derivative part')
        if _sha(path) != ref['sha256']:
            raise OkxArchiveError('derivative part hash changed')
        return path

    def iter_batches(self, *, start_ms, end_ms, depth=100,target_bytes=8*1024**2,
                     after=None,require_full_depth=False,cancelled=None,max_rows=65536,include_cursors=False):
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
        if (self.closed or self._active or type(start_ms) is not int or type(end_ms) is not int
                or not self.coverage_start_ms <= start_ms < end_ms <= self.coverage_end_ms
                or type(depth) is not int or not 1 <= depth <= 100
                or type(target_bytes) is not int or not 1024 <= target_bytes <= 8*1024**2
                or type(max_rows) is not int or not 1 <= max_rows <= 65536
                or type(require_full_depth) is not bool or type(include_cursors) is not bool):
            raise OkxArchiveError('invalid derivative request or outside exact coverage')
        interval = self.assert_interval(start_ms, end_ms)
        binding=hashlib.sha256(json.dumps([self.snapshot_id,self.instrument,start_ms,end_ms,depth,
            require_full_depth,'STATE_AT_SOURCE_EVENT'],separators=(',',':')).encode()).hexdigest()
        def token(position):
            return base64.urlsafe_b64encode(json.dumps(dict(version=1,binding=binding,cursor=position),separators=(',',':')).encode()).decode()
        resume=None
        if after is not None:
            try:
                if not isinstance(after,str) or len(after)>8192:raise ValueError()
                value=json.loads(base64.b64decode(after,altchars=b'-_',validate=True))
                resume=tuple(value['cursor'])
                if (set(value)!={'version','binding','cursor'} or type(value['version']) is not int
                        or value['version']!=1 or value['binding']!=binding
                        or len(resume)!=3 or any(type(v) is not int or v<0 for v in resume)):
                    raise ValueError()
                if not interval['first_segment'] <= resume[0] <= interval['last_segment']:
                    raise ValueError()
                _,doc,member=self.segments[resume[0]]
                if resume[1] not in member['groups'] or resume[2]>=doc['groups'][resume[1]]['rows']:
                    raise ValueError()
            except Exception as exc:
                raise OkxArchiveError('invalid derivative continuation') from exc
        seeds=[];first_at_start=None
        for segment,(_,doc,member) in enumerate(self.segments):
            if not interval['first_segment'] <= segment <= interval['last_segment']:
                continue
            for snapshot in member['snapshots']:
                position=(segment,snapshot['group'],snapshot['local_row'])
                if (position<=resume if resume is not None else snapshot['ts_ms']<start_ms):
                    seeds.append(position)
                if resume is None and snapshot['ts_ms']==start_ms and first_at_start is None:
                    first_at_start=position
        if not seeds and first_at_start is None:raise OkxArchiveError('MISSING_DERIVATIVE_BOOTSTRAP')
        seed=seeds[-1] if seeds else first_at_start
        state=QualifiedBookState(self.profile)
        rows=[];positions=[];estimated=0;previous_ts=None;boundary=False
        self.initial_checkpoint=self.initial_checkpoint_time_ms=None
        def emit():
            nonlocal rows,positions,estimated
            table=_state_table(rows)
            table=table.append_column('segment_ordinal',pa.array([p[0] for p in positions],type=pa.int32()))
            table=table.append_column('bid_count',pc.list_value_length(table['bids']))
            table=table.append_column('ask_count',pc.list_value_length(table['asks']))
            if include_cursors:table=table.append_column('source_continuation',pa.array([token(p) for p in positions]))
            table=table.replace_schema_metadata({b'output_kind':b'STATE_AT_SOURCE_EVENT',b'price_scale':b'9',b'quantity_scale':b'9',
                b'price_ccy':self.identity['price_ccy'].encode(),b'quantity_unit':b'CONTRACTS',b'settlement_ccy':b'ETH',
                b'quote_source':b'observed',b'snapshot_id':self.snapshot_id.encode(),b'profile_id':PROFILE_ID.encode(),
                b'source_time_semantics':b'ARCHIVE_PUSH_TIME',b'economic_conversion':b'false',
                b'continuity':b'UNVERIFIABLE_NO_SEQUENCE',b'producer_certified':b'false'})
            if table.get_total_buffer_size()>target_bytes:raise OkxArchiveError('STATE_FRAME_TOO_LARGE')
            self.continuation=token(positions[-1]);self.stats['rows_emitted']+=table.num_rows
            self.stats['max_output_bytes']=max(self.stats['max_output_bytes'],table.nbytes)
            self.stats['max_backing_bytes']=max(self.stats['max_backing_bytes'],table.get_total_buffer_size())
            rows=[];positions=[];estimated=0
            return table.to_batches()[0]
        self._active=True
        try:
            for segment,(reference,doc,member) in enumerate(self.segments):
                if segment<seed[0]:continue
                if doc['start_ms']>=end_ms:break
                from .okx_replay import _pinned_json
                _pinned_json(self.root,reference)
                path=self._part(doc['part'])
                with pq.ParquetFile(path) as reader:
                    self.reader=reader;self.stats['files_opened']+=1
                    for group in member['groups']:
                        if segment==seed[0] and group<seed[1]:
                            self.stats['groups_pruned']+=1;continue
                        meta=doc['groups'][group]
                        if meta['min_ts_ms']>=end_ms:continue
                        if self.closed or (cancelled and cancelled()):return
                        if meta['arrow_bytes']>8*1024**2:raise OkxArchiveError('oversized derivative source group')
                        table=reader.read_row_group(group,use_threads=False)
                        if table.get_total_buffer_size()>8*1024**2:raise OkxArchiveError('oversized derivative decoded group')
                        self.stats['groups_read']+=1
                        self.stats['max_input_bytes']=max(self.stats['max_input_bytes'],table.get_total_buffer_size())
                        cols=[table.column(i) for i in range(7)]
                        if resume is not None and (segment,group)==resume[:2]:
                            if cols[0][resume[2]].as_py()!=member['ordinal']:
                                raise OkxArchiveError('continuation belongs to another chain member')
                        for local in range(table.num_rows):
                            position=(segment,group,local)
                            if position<seed or cols[0][local].as_py()!=member['ordinal']:continue
                            if self.closed or (cancelled and cancelled()):return
                            record=[c[local].as_py() for c in cols[:5]]
                            if record[2]!=self.instrument:raise OkxArchiveError('member/instrument drift')
                            if record[4]>=end_ms:break
                            record.extend(_levels_at(cols[side],local) for side in (5,6))
                            if not boundary and (position>resume if resume else record[4]>=start_ms):
                                if state.valid:
                                    self.initial_checkpoint=state.checkpoint(binding=binding)
                                    self.initial_checkpoint_time_ms=previous_ts
                                boundary=True
                            bids,asks=state.apply(action=record[3],bids=record[5],asks=record[6],cursor=position,depth=depth)
                            previous_ts=record[4];self.stats['rows_replayed']+=1
                            self.stats['max_current_levels']=max(self.stats['max_current_levels'],len(state.bids)+len(state.asks))
                            if record[4]<start_ms or (resume and position<=resume):continue
                            if require_full_depth and (len(bids)<depth or len(asks)<depth):raise OkxArchiveError('INSUFFICIENT_ACTUAL_DEPTH')
                            record[5:7]=[bids,asks]
                            width=80+24*(len(bids)+len(asks))+(512 if include_cursors else 0)
                            if width>target_bytes:raise OkxArchiveError('STATE_FRAME_TOO_LARGE')
                            if rows and (estimated+width>target_bytes or len(rows)>=max_rows):yield emit()
                            rows.append(record);positions.append(position);estimated+=width
                    self.reader=None
            if not boundary and state.valid:
                self.initial_checkpoint=state.checkpoint(binding=binding);self.initial_checkpoint_time_ms=previous_ts
            if rows and not self.closed and not (cancelled and cancelled()):yield emit()
        finally:
            self.reader=None;self._active=False

    def close(self):
        self.closed=True
        if self.reader is not None:self.reader.close();self.reader=None

    def __enter__(self):return self
    def __exit__(self,*_):self.close()
