"""Original public SDK+physical bounds for F4 core/RFQ/Nitro boundaries.

No provider, private DB fallback, manifest adoption, writer or release grant.
Accepted immutable snapshots stay distinct; event/page-capped histories are
not minute grids. Rows below are ONE bounded query, never an eager history.
Both original financial-source audits and actual host/user/CAS gates remain.
"""
from contextlib import closing
import datetime as dt
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import PROVENANCE
from collectors.okx.history_storage import numeric_row,schema
from collectors.okx.liquidity_pilot.public_snapshot import _verify_value
from collectors.okx.venue_bars import MINUTE,DAY,require
from collectors.okx.venue_journal import encoded
from loaders.okx_history import _History,resolve,interval_profiles,CONTRACT as CORE_CONTRACT
from loaders.okx_liquidity import (
    _LiquidityReader,HistoricalRfqExecutions,HistoricalNitroHistory,_path,expected_schema,
    RFQ_ID,NITRO_ID,DATASETS)
from tools.okx_overnight.f_finish_f4_nitro import semantic
from tools.okx_overnight.f_finish_f4_liquidity_union import _batch
from tools.okx_overnight.f_finish_f4_public import _identity
from tools.okx_overnight.f_finish_f4_worker import pinned

CORE_ID='okx_core_history_v1'
MIB=1024**2
MAX_ROWS=16384
CORE_SCOPE=frozenset((('index','ETH-USD'),('funding','ETH-USD-SWAP'),
    ('funding','ETH-USDT-SWAP'),('borrow','ETH'),('borrow','USDT'),
    ('trades','ETH-USDT'),('trades','ETH-USDT-SWAP'),('trades','ETH-USD-SWAP')))


def filters(profile):
    require(type(profile) is dict and (profile.get('kind'),profile.get('identity')) in CORE_SCOPE,
        'F4_HISTORY_PUBLIC_ONLY_ORIGINAL_RELEASED_CORE_NOT_FAILED_A1')
    keys={'index':('bar','price_role'),'funding':('series_kind',),
        'borrow':('rate_role','native_rate_basis','product_scope'),'trades':()}[profile['kind']]
    return {key:profile[key] for key in keys}


def _row_bytes(row):
    stack=[row];seen=0
    while stack:
        value=stack.pop();seen+=1
        require(seen<=100000,'F4_HISTORY_PUBLIC_ROW_COMPLEXITY_CAP')
        if type(value) is dict:
            require(all(type(k) is str for k in value),'F4_HISTORY_PUBLIC_STRING_JSON_KEYS');stack.extend(value.values())
        elif type(value) is list:stack.extend(value)
        else:require(type(value) in {str,int,bool,type(None)} or isinstance(value,Decimal) and value.is_finite(),
            'F4_HISTORY_PUBLIC_EXACT_VALUES_NOT_FLOAT_OR_BYTES')
    def decimal(value):
        require(isinstance(value,Decimal) and value.is_finite(),'F4_HISTORY_PUBLIC_FINITE_DECIMAL')
        return dict(decimal=str(value))
    return json.dumps(row,sort_keys=True,separators=(',',':'),allow_nan=False,default=decimal).encode()


def _bounded(rows,maximum):
    require(type(rows) is list and len(rows)<=maximum,'F4_HISTORY_PUBLIC_BOUNDED_OWNED_ROWS')
    size=0
    for row in rows:
        require(type(row) is dict,'F4_HISTORY_PUBLIC_ROW_OBJECT')
        size+=len(_row_bytes(row));require(size<=16*MIB,'F4_HISTORY_PUBLIC_OWNED_BYTE_CAP')


class PublicHistory:
    """Cycle-local pinned SDK instances, not an implicit latest-release cache.

    Exactly two liquidity profiles hash the original shared locator once each,
    not once per instrument/leg. Original SDK code still executes unchanged.
    Every touched native shard is bounded BEFORE the SDK can decode it; full
    hash/read/decode accounting includes both preflight and original SDK IO.
    """
    def __init__(self,storage,*,manifest_sha256,guard,charge):
        require(callable(guard) and callable(charge),'F4_HISTORY_PUBLIC_EXPLICIT_GUARD_AND_METER')
        self.root=Path(storage);self.guard=guard;self.charge=charge;self.manifest_pin=manifest_sha256
        require(self.root.is_absolute() and self.root.resolve()==self.root,'F4_HISTORY_PUBLIC_PHYSICAL_ROOT')
        self.manifest=self.root/'_primus_metadata/release_manifest.json'
        before=_identity(self.manifest)
        self.raw=pinned(self.manifest,manifest_sha256,4*MIB);charge('read_bytes',len(self.raw))
        self.manifest_identity=_identity(self.manifest);self.root_node=(self.root.stat().st_dev,self.root.stat().st_ino)
        require(before==self.manifest_identity,'F4_HISTORY_PUBLIC_MANIFEST_CHANGED_DURING_INITIAL_HASH')
        self.references={};self.readers={};self.descriptors={};self.closed=False
        values=json.loads(self.raw)['datasets'];require(len(values)<=128,'F4_HISTORY_PUBLIC_MANIFEST_CAP')
        self.entries={v['dataset_id']:v for v in values}
        require(len(self.entries)==len(values),'F4_HISTORY_PUBLIC_NO_DUPLICATE_DATASET')
        self.check()

    def check(self):
        try:return self._check()
        except BaseException:
            self.closed=True;self.readers.clear();self.references.clear();self.descriptors.clear()
            raise

    def _check(self):
        require(not self.closed,'F4_HISTORY_PUBLIC_CYCLE_CLOSED');self.guard()
        require((self.root.stat().st_dev,self.root.stat().st_ino)==self.root_node and _identity(self.manifest)==self.manifest_identity,
            'F4_HISTORY_PUBLIC_ROOT_OR_MANIFEST_IDENTITY_DRIFT')
        # Exact initial SHA + per-call full inode identity + final SHA. No
        # per-leg global JSON reread and no cache survives this cycle/CAS.
        for path,identity in self.references.values():
            require(path.resolve()==path and _identity(path)==identity,'F4_HISTORY_PUBLIC_DESCRIPTOR_OR_INDEX_DRIFT')
        for reader in self.readers.values():
            require(_LiquidityReader._signature(reader)==reader.index_stat,'F4_HISTORY_PUBLIC_ORIGINAL_INDEX_DRIFT')

    def close(self):
        if not self.closed:
            try:
                self.check()
                raw=pinned(self.manifest,self.manifest_pin,4*MIB);self.charge('read_bytes',len(raw))
                require(raw==self.raw and _identity(self.manifest)==self.manifest_identity,
                    'F4_HISTORY_PUBLIC_MANIFEST_CANNOT_REPIN')
            finally:
                self.closed=True;self.readers.clear();self.references.clear();self.descriptors.clear()
    def __enter__(self):self.check();return self
    def __exit__(self,*args):self.close()

    def descriptor(self,dataset):
        self.check();require(dataset in {CORE_ID,RFQ_ID,NITRO_ID} and dataset in self.entries,
            'F4_HISTORY_PUBLIC_ONLY_EXISTING_RELEASED_DATASET')
        if dataset in self.descriptors:
            from copy import deepcopy
            return deepcopy(self.descriptors[dataset])
        ref=self.entries[dataset]['release_index_reference'];path=_path(self.root,ref['path'])
        before=_identity(path)
        raw=pinned(path,ref['sha256'],4*MIB);self.charge('read_bytes',len(raw));identity=_identity(path)
        require(before==identity,'F4_HISTORY_PUBLIC_DESCRIPTOR_CHANGED_DURING_INITIAL_HASH')
        if dataset in self.references:require(self.references[dataset]==(path,identity),'F4_HISTORY_PUBLIC_NO_DESCRIPTOR_SWITCH')
        self.references[dataset]=(path,identity)
        value=(json.loads(raw),ref['sha256']);self.descriptors[dataset]=value
        from copy import deepcopy
        return deepcopy(value)

    def core_profiles(self):
        body,pin=self.descriptor(CORE_ID)
        require(body.get('status')=='PASS' and body.get('contract')==CORE_CONTRACT
            and type(body.get('series')) is list and 0<len(body['series'])<=32,
            'F4_HISTORY_PUBLIC_ACCEPTED_BOUNDED_ORIGINAL_CORE_BUNDLE')
        for profile in body['series']:filters(profile)
        self.check();return body['series'],pin

    def _parts(self,refs,dataset=None):
        """Bound/hash/footer before unchanged SDK IO. No persistent row cache."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        require(type(refs) is list and len(refs)<=32,'F4_HISTORY_PUBLIC_TOUCHED_PART_CAP')
        proof=[];compressed=decoded=0
        for ref in refs:
            self.check();path=_path(self.root,ref['path']);size=ref['bytes']
            cap=32*MIB if dataset else 16*MIB
            require(type(size) is int and 0<size<=cap and path.stat().st_size==size,
                'F4_HISTORY_PUBLIC_PHYSICAL_PART_BEFORE_DECODE')
            compressed+=size;require(compressed<=64*MIB,'F4_HISTORY_PUBLIC_QUERY_COMPRESSED_CAP')
            self.charge('read_bytes',3*size) # preflight + SDK hash + SDK read
            raw=pinned(path,ref['sha256'],cap);identity=_identity(path)
            with pq.ParquetFile(pa.BufferReader(raw),thrift_string_size_limit=MIB,thrift_container_size_limit=8192) as part:
                expected=expected_schema(dataset) if dataset else schema()
                require(part.schema_arrow.equals(expected,check_metadata=True)
                    and part.metadata.num_rows==ref['rows'] and 0<part.num_row_groups<=4,
                    'F4_HISTORY_PUBLIC_ORIGINAL_EXACT_SCHEMA_AND_FOOTER')
                for ordinal in range(part.num_row_groups):
                    count=part.metadata.row_group(ordinal).total_byte_size
                    require(0<count<=(48*MIB if dataset else 8*MIB),'F4_HISTORY_PUBLIC_NATIVE_GROUP_CAP')
                    decoded+=count;require(decoded<=64*MIB,'F4_HISTORY_PUBLIC_QUERY_DECODE_CAP')
            proof.append(dict(path=ref['path'],sha256=ref['sha256'],identity=list(identity)))
        self.charge('decode_bytes',decoded);self.check();return proof

    def core_rows(self,profile,start,end):
        profiles,pin=self.core_profiles();selected=filters(profile)
        require(profile in profiles and type(start) is type(end) is int and start<end
            and profile['start_ms']<=start<end<=profile['end_ms'],
            'F4_HISTORY_PUBLIC_EXACT_ONE_ACCEPTED_INTERVAL_NO_GAP_STITCH')
        require(interval_profiles(dict(series=profiles),kind=profile['kind'],identity=profile['identity'],
            start=start,end=end,filters=selected)==[profile],'F4_HISTORY_PUBLIC_ONE_EXACT_ROLE_INTERVAL')
        refs=[r for r in profile['parts'] if r['max_ms']>=start and r['min_ms']<end]
        proof=self._parts(refs);self.check()
        reader=_History(storage_root=self.root);rows=[]
        # Original class method, not a supplied instance green iterator.
        for batch in _History.iter_batches(reader,kind=profile['kind'],identities=[profile['identity']],
                start_date=dt.datetime(1970,1,1,tzinfo=dt.timezone.utc)+dt.timedelta(milliseconds=start),
                end_date=dt.datetime(1970,1,1,tzinfo=dt.timezone.utc)+dt.timedelta(milliseconds=end),
                end_exclusive=True,snapshot_id=pin,check_val=True,
                target_bytes=256*1024,**selected):
            require(batch.schema.equals(schema(),check_metadata=True),'F4_HISTORY_PUBLIC_CORE_SDK_SCHEMA')
            self.charge('decode_bytes',batch.get_total_buffer_size())
            rows.extend(batch.to_pylist());require(len(rows)<=1200,'F4_HISTORY_PUBLIC_CORE_NATIVE_1200_ROW_CAP')
            self.check()
        _bounded(rows,1200);self._unchanged(proof)
        if profile['kind']=='index':
            require(start%MINUTE==end%MINUTE==0
                and [r['event_ts_ms'] for r in rows]==list(range(start,end,MINUTE)),
                'F4_HISTORY_PUBLIC_EXACT_INDEX_TAIL_GRID')
        return dict(rows=rows,profile=profile,snapshot_sha256=pin,physical=proof,
            original_sdk_exercised=True,full_history_certified=False,consumer_released=False)

    def _unchanged(self,proof):
        self.check();require(all(list(_identity(_path(self.root,p['path'])))==p['identity'] for p in proof),
            'F4_HISTORY_PUBLIC_PHYSICAL_PART_CHANGED_DURING_SDK')

    def core_tails(self, *, selected_roles=None):
        profiles,pin=self.core_profiles();results=[]
        require(selected_roles is None or type(selected_roles) is set and selected_roles<=CORE_SCOPE,
            'F4RM_ORIGINAL_CORE_ROLE_SELECTION_ONLY')
        for p in profiles:
            if selected_roles is not None and (p['kind'],p['identity']) not in selected_roles:continue
            require(type(p.get('last_event_ms')) is int and p['start_ms']<=p['last_event_ms']<p['end_ms'],
                'F4_HISTORY_PUBLIC_DECLARED_LAST_EVENT_ONLY_PROPOSES_QUERY')
            start=max(p['start_ms'],p['end_ms']-5*MINUTE) if p['kind']=='index' else p['last_event_ms']
            end=p['end_ms'] if p['kind']=='index' else p['last_event_ms']+1
            value=self.core_rows(p,start,end)
            require(value['rows'] and value['rows'][-1]['event_ts_ms']==p['last_event_ms'],
                'F4_HISTORY_PUBLIC_DECLARED_LAST_EVENT_MUST_EXIST_IN_NATIVE_SDK')
            value['may_extend_latest_interval']=not any(q['kind']==p['kind'] and q['identity']==p['identity']
                and filters(q)==filters(p) and q['end_ms']>p['end_ms'] for q in profiles)
            results.append(value)
        return results

    def liquidity_reader(self,dataset):
        require(dataset in DATASETS,'F4_HISTORY_PUBLIC_SUPPORTED_LIQUIDITY_KIND')
        cls=HistoricalRfqExecutions if dataset.startswith('rfq_') else HistoricalNitroHistory
        key=cls.DATASET_ID;body,pin=self.descriptor(key)
        if key not in self.readers:
            index=body['index'];require(type(index['bytes']) is int and 0<index['bytes']<=256*MIB,
                'F4_HISTORY_PUBLIC_LIQUIDITY_INDEX_CAP_BEFORE_ORIGINAL_HASH')
            self.charge('read_bytes',index['bytes'])
            reader=cls(storage_root=self.root,release_snapshot_sha256=pin)
            require(type(reader) is cls and reader.release_snapshot_sha256==pin and reader.release==body,
                'F4_HISTORY_PUBLIC_ORIGINAL_SDK_EXACT_RELEASE_PIN')
            self.readers[key]=reader
            self.references[key+':index']=(reader.index,_identity(reader.index))
        self.check();return self.readers[key]

    def liquidity_rows(self,dataset,instrument,start,end,*,bar=None):
        reader=self.liquidity_reader(dataset);cursor=None;rows=[];proof=[];keys=set();last=(start,0);weight=0
        for _ in range(65):
            self.check()
            # SQL selects metadata only. SDK independently chooses/validates
            # the same bounded range; preflight covers ALL eligible parts.
            with closing(_LiquidityReader._db(reader)) as db:
                refs=db.execute('''SELECT DISTINCT p.path,p.sha,p.bytes,p.rows FROM (
                    SELECT e.part_id FROM series s JOIN events e ON e.series_id=s.id
                    WHERE s.dataset=? AND s.instrument=? AND s.bar=? AND e.event_ms>=? AND e.event_ms<?
                    AND (e.event_ms,e.row_id)>(?,?) ORDER BY e.event_ms,e.row_id LIMIT 257
                    ) selected JOIN parts p ON p.id=selected.part_id ORDER BY p.path LIMIT 33''',
                    (dataset,instrument,bar or '',start,end,*last)).fetchall()
            require(len(refs)<=32,'F4_HISTORY_PUBLIC_BOUNDED_LIQUIDITY_QUERY_PARTS')
            current=self._parts([dict(zip(('path','sha256','bytes','rows'),v)) for v in refs],dataset)
            page=_LiquidityReader.page(reader,dataset=dataset,instrument=instrument,start_ms=start,end_ms=end,
                bar=bar,cursor=cursor,max_rows=256,max_bytes=MIB)
            self.charge('decode_bytes',page['table'].get_total_buffer_size());self._unchanged(current)
            require(page['snapshot_id']==reader.snapshot and page['rows']==page['table'].num_rows
                and page['table'].schema.equals(expected_schema(dataset),check_metadata=True),
                'F4_HISTORY_PUBLIC_EXACT_ORIGINAL_LIQUIDITY_PAGE')
            with closing(_LiquidityReader._db(reader)) as db:
                for row in page['table'].to_pylist():
                    key=(row['event_ts_ms'],row['row_id'])
                    require(key not in keys and (not rows or key>(rows[-1]['event_ts_ms'],rows[-1]['row_id'])),
                        'F4_HISTORY_PUBLIC_DISTINCT_EQUAL_MS_IDS_AND_EXACT_KEYSET')
                    expected=db.execute('SELECT e.row_id,e.event_ms,s.instrument,s.bar,e.revision FROM events e '
                        'JOIN series s ON s.id=e.series_id WHERE e.row_id=?',(row['row_id'],)).fetchone()
                    require(expected is not None,'F4_HISTORY_PUBLIC_TYPED_ROW_MUST_EXIST_IN_PINNED_LOCATOR')
                    _verify_value(row,dataset,expected);keys.add(key);rows.append(row);last=key
                    weight+=len(_row_bytes(row))
                    require(len(rows)<=MAX_ROWS and weight<=16*MIB,'F4_HISTORY_PUBLIC_OWNED_ROW_AND_BYTE_CAP')
            proof.extend(p for p in current if p not in proof)
            next_cursor=page['cursor'];require(next_cursor is None or next_cursor!=cursor,
                'F4_HISTORY_PUBLIC_ORIGINAL_CURSOR_MUST_PROGRESS_NOT_REPEAT')
            if next_cursor is None:
                self.check();return dict(rows=rows,snapshot_sha256=reader.release_snapshot_sha256,
                    physical=proof,original_sdk_exercised=True,continuity_certified=False,
                    source_disposition=reader.release.get('source_disposition',{}),consumer_released=False)
            cursor=next_cursor
        require(False,'F4_HISTORY_PUBLIC_BOUNDED_CURSOR_UNRESOLVED_NOT_EMPTY_OR_EOF')

    def liquidity_tail(self,dataset,instrument,*,bar=None):
        reader=self.liquidity_reader(dataset)
        coverage=_LiquidityReader.coverage(reader,dataset=dataset,instrument=instrument,bar=bar)
        require(type(coverage['rows']) is int and coverage['rows']>0 and type(coverage['last_ms']) is int,
            'F4_HISTORY_PUBLIC_RELEASED_NATIVE_SERIES_REQUIRED_NO_DYNAMIC_EXPANSION')
        stamp=coverage['last_ms'];value=self.liquidity_rows(dataset,instrument,stamp,stamp+1,bar=bar)
        require(value['rows'] and all(r['event_ts_ms']==stamp for r in value['rows']),
            'F4_HISTORY_PUBLIC_DECLARED_LIQUIDITY_TAIL_MUST_EXIST_IN_NATIVE_SDK')
        value.update(coverage=coverage,last_observed_event_ms=stamp,
            maximum_observation_is_not_accepted_complete_through=True)
        return value


def reconcile_core(request,new_rows,public_rows,*,old_end_ms):
    """Pure exact economic/causal overlap; actual caller must authenticate IO.

    Only acquisition fields declared by ORIGINAL HistoryJournal differ. No new
    event inside an accepted old range is silently dropped, no old row is lost.
    The result nominates a new tail; it does not advance a frontier or publish.
    """
    require(type(request) is HistoryRequest and request.kind in {'index','funding','borrow','trades'}
        and type(old_end_ms) is int and request.start_ms<old_end_ms<=request.end_ms,
        'F4_HISTORY_OVERLAP_EXACT_NATIVE_REQUEST_AND_OLD_END')
    _bounded(new_rows,1200);_bounded(public_rows,1200)
    projected=[numeric_row(row) for row in new_rows];old={};new={}
    for source,target in ((public_rows,old),(projected,new)):
        for row in source:
            require(request.start_ms<=row['event_ts_ms']<request.end_ms and row['event_key'] not in target
                and (row['instrument'] or row['currency'])==request.identity,'F4_HISTORY_OVERLAP_UNIQUE_NATIVE_KEYS')
            target[row['event_key']]=row
    intersect={k:v for k,v in new.items() if v['event_ts_ms']<old_end_ms}
    require(set(old)==set(intersect),'F4_HISTORY_OVERLAP_MISSING_OR_ADDED_OLD_EVENT_REQUIRES_RECONCILIATION')
    for key,row in old.items():
        require({k:v for k,v in row.items() if k not in PROVENANCE}==
            {k:v for k,v in intersect[key].items() if k not in PROVENANCE},
            'F4_HISTORY_PUBLIC_ECONOMIC_CAUSAL_REVISION_NOT_ACQUISITION')
    return dict(status='F4_CORE_EXACT_PUBLIC_OVERLAP_NOT_RELEASE',overlap_rows=len(old),
        new_rows=[r for r in projected if r['event_ts_ms']>=old_end_ms],
        old_acquisition_preserved=True,consumer_released=False,accepted_frontier_advanced=False)


def reconcile_liquidity(new_payloads,public_typed):
    """NOMINATE public delta, retaining original IDs/provenance for old keys.

    New private Store rows stay intact for audit. Their overlap MUST NOT enter
    the existing no-dedupe metadata union. Caller must materialize/index ONLY
    nominated delta with original disjoint row IDs; this function does NOT do
    that projection or qualify its source. Complete package/leg gate is later.
    """
    _bounded(new_payloads,MAX_ROWS);_bounded(public_typed,MAX_ROWS);old={};new={}
    public_ids=set()
    for row in public_typed:
        payload=json.loads(row['payload_json']);key=(payload['dataset'],payload['record_id'])
        require(key not in old and type(row['row_id']) is int and row['row_id']>0 and row['row_id'] not in public_ids,
            'F4_LIQUIDITY_PUBLIC_DUPLICATE_OR_REVISION_REQUIRES_STOP')
        public_ids.add(row['row_id'])
        old[key]=(row['row_id'],payload)
    for row in new_payloads:
        key=(row['dataset'],row['record_id'])
        require(key not in new,'F4_LIQUIDITY_NEW_DUPLICATE_REQUIRES_SOURCE_RECONCILIATION');new[key]=row
    complete_packages([v[1] for v in old.values()]);complete_packages(new_payloads)
    require(set(old)<=set(new),'F4_LIQUIDITY_PUBLIC_OVERLAP_MISSING_OLD_SOURCE_KEYS')
    for key,(old_id,payload) in old.items():
        require(semantic(payload)==semantic(new[key]),'F4_LIQUIDITY_PUBLIC_FINANCIAL_REVISION_STOP')
    return dict(status='F4_LIQUIDITY_PUBLIC_OVERLAP_DELTA_NOMINATED_NOT_MATERIALIZED',
        duplicate_old_keys_preserved=[dict(dataset=k[0],record_id=k[1],old_row_id=v[0]) for k,v in old.items()],
        new_rows=[r for k,r in new.items() if k not in old],
        private_store_rows_not_deleted=True,old_parquet_and_row_ids_preserved=True,
        caller_must_not_union_duplicate_overlap=True,consumer_released=False,accepted_frontier_advanced=False)


def complete_packages(rows):
    """Original whole-package validator, independent of SDK instrument order."""
    if not rows:return
    packages={};legs={};other=[]
    for row in rows:
        if row['dataset']=='rfq_package':
            require(row['record_id'] not in packages,'F4_LIQUIDITY_PUBLIC_PACKAGE_ID_UNIQUE')
            packages[row['record_id']]=row
        elif row['dataset']=='rfq_leg':legs.setdefault(row['parent_id'],[]).append(row)
        else:other.append(row)
    require(set(packages)==set(legs),'F4_LIQUIDITY_PUBLIC_WHOLE_PACKAGE_NO_ORPHAN_OR_MISSING_LEGS')
    ordered=[]
    for key,package in packages.items():
        ordered.append(package);ordered.extend(sorted(legs[key],key=lambda row:row['leg_index']))
    ordered.extend(other);_batch(ordered)
