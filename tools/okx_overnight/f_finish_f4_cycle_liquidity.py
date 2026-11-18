"""One original capture allocator, one delta projection, ONE old-locator union.

Private assembly only. Original SDK supplies overlap, original class auditors
qualify each capture, original writer/builder retain exact native schemas.
Neither inherited descriptor flags nor this result grant a public release.
"""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sqlite3

from collectors.okx.liquidity_pilot.liquidity import digest,encoded
from collectors.okx.liquidity_pilot.public_snapshot import build_snapshot,write_public_descriptor
from collectors.okx.venue_bars import require
from loaders.okx_liquidity import NITRO_ID,RFQ_ID
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight.f_finish_f4_history_public import (
    PublicHistory,reconcile_liquidity,complete_packages,_bounded,MAX_ROWS)
from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer
from tools.okx_overnight import f_finish_f4_liquidity_union as union
from tools.okx_overnight.f_finish_f4_nitro import Bridge as NitroBridge,semantic
from tools.okx_overnight.f_finish_f4_rfq import Bridge as RfqBridge
from tools.okx_overnight.f_finish_f4_public import _identity
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore

MIB=1024**2
SELECT='SELECT id,dataset,instrument,event_ms,record_key,revision,payload,part FROM records '


def _record_bytes(record):
    # ORIGINAL Store payload is a SQLite BLOB, not text. Include the storage
    # type and exact bytes in the receipt; never silently re-encode JSON or
    # treat a byte-for-byte-different payload as the same audited source.
    payload=record[6]
    require(type(payload) in {bytes,str},'F4_CYCLE_LIQUIDITY_ORIGINAL_PAYLOAD_STORAGE_TYPE')
    return encoded([*record[:6],dict(storage='BLOB' if type(payload) is bytes else 'TEXT',
        bytes=(payload if type(payload) is bytes else payload.encode()).hex()),record[7]])


def _rows(store,window):
    if window.kind=='rfq_packages':
        clause="WHERE dataset IN ('rfq_package','rfq_leg','rfq_cursor_anomaly')";args=()
    else:
        clause="WHERE dataset='nitro_candle' AND instrument=? AND event_ms>=? AND event_ms<? AND json_extract(payload,'$.bar')=?"
        args=(window.identity,window.start_ms,window.end_ms,'1m' if window.kind=='candles_1m' else '1Dutc')
    # This is the bounded THREE-window private capture, not the full public
    # history. Walk its INTEGER PRIMARY KEY in exact ID order. The dataset
    # index otherwise makes SQLite sort/copy every large payload into a temp
    # B-tree before LIMIT, multiplying disk/IO for dense RFQ package JSON.
    # Selection, original IDs and the independent row/byte caps are unchanged.
    cursor=store.db.execute(SELECT+'NOT INDEXED '+clause+' ORDER BY id LIMIT 16385',args)
    try:
        rows=[];size=0
        for row in cursor:
            size+=len(row[6]);require(len(rows)<MAX_ROWS and size<=16*MIB,'F4_CYCLE_LIQUIDITY_SOURCE_WINDOW_BOUND')
            rows.append(row)
        return rows,size
    finally:cursor.close()


def public_overlap(public,window):
    """Actual original SDK, including ALL instruments of each mixed RFQ package."""
    require(type(public) is PublicHistory,'F4_CYCLE_LIQUIDITY_ORIGINAL_PINNED_PUBLIC_CONTEXT')
    public.check();rfq=window.kind=='rfq_packages'
    dataset,instrument,bar=('rfq_package','ETH_PACKAGE',None) if rfq else (
        'nitro_candle',window.identity,'1m' if window.kind=='candles_1m' else '1Dutc')
    tail=PublicHistory.liquidity_tail(public,dataset,instrument,bar=bar)
    require(window.start_ms<=tail['last_observed_event_ms']<window.end_ms,
        'F4_CYCLE_LIQUIDITY_WINDOW_MUST_OVERLAP_ORIGINAL_NATIVE_TAIL')
    value=PublicHistory.liquidity_rows(public,dataset,instrument,window.start_ms,window.end_ms,bar=bar)
    rows=list(value['rows']);physical=list(value['physical'])
    if rfq:
        instruments=set()
        for row in rows:
            package=json.loads(row['payload_json']);raw=json.loads(package['raw_json'])
            require(type(raw['legs']) is list and len(raw['legs'])==package['legs_count'],
                'F4_CYCLE_LIQUIDITY_ORIGINAL_PACKAGE_LEG_CARDINALITY')
            instruments.update(leg['instId'] for leg in raw['legs'])
            require(len(instruments)<=4096,'F4_CYCLE_LIQUIDITY_BOUNDED_EXPLICIT_LEG_CATALOGUE')
        for identity in sorted(instruments):
            old=PublicHistory.liquidity_rows(public,'rfq_leg',identity,window.start_ms,window.end_ms)
            rows.extend(old['rows']);physical.extend(old['physical']);_bounded(rows,MAX_ROWS)
        complete_packages([json.loads(r['payload_json']) for r in rows])
    require(len({r['row_id'] for r in rows})==len(rows),'F4_CYCLE_LIQUIDITY_UNIQUE_ALL_OLD_PUBLIC_IDS')
    public.check()
    return dict(rows=rows,snapshot_sha256=value['snapshot_sha256'],physical=physical,
        original_sdk_exercised=True,maximum_event_is_not_complete_through=True)


class CycleLiquidity:
    """Caller owns one Session/global lease; bridges hold original writer flocks.

    Capture windows run sequentially in ONE Store initialized against the
    authenticated old full watermark. Staging keeps ONLY metadata/hashes and
    inserts new exact original IDs into ONE fresh projection Store. No second
    allocator, source deletion, row renumbering or repeated old-index union.
    """
    def __init__(self,source,public,destination,*,cycle,guard,charge):
        require(type(source) is IncrementalLiquidityStore and type(public) is PublicHistory
            and callable(guard) and callable(charge),'F4_CYCLE_LIQUIDITY_ORIGINAL_SOURCE_PUBLIC_AND_METERS')
        self.source,self.public,self.guard,self.charge=source,public,guard,charge
        self.root=Path(destination);self.cycle=cycle;self.stages=[];self.parts={};self.closed=False
        require(self.root.is_absolute() and not self.root.exists() and self.root.parent.resolve()==self.root.parent
            and self.root.parent.stat().st_dev==public.root.stat().st_dev==source.root.stat().st_dev
            and not self.root.is_relative_to(public.root) and not self.root.is_relative_to(source.root),
            'F4_CYCLE_LIQUIDITY_NEW_PRIVATE_SAME_VOLUME_ROOT')
        body,pin=PublicHistory.descriptor(public,NITRO_ID);other,other_pin=PublicHistory.descriptor(public,RFQ_ID)
        require(pin==other_pin and body==other,'F4_CYCLE_LIQUIDITY_SAME_ORIGINAL_SHARED_LOCATOR_REQUIRED')
        reader=PublicHistory.liquidity_reader(public,'nitro_candle');index=body['index']
        # The same original SDK's full pinned locator hash belongs to the
        # caller's cumulative OLD allocator phase, not the RFQ delta budget.
        # No alternate reader/cache or unchecked index is introduced here.
        PublicHistory.liquidity_reader(public,'rfq_package')
        self.original=union.LocatorPin(reader.index,index['sha256'],index['bytes'],pin,encoded(body))
        self.base=union.prepare_allocator(source,self.original,guard=guard,charge=charge)
        charge('output_bytes',64*MIB);guard();self.root.mkdir(mode=0o700)
        self.projected=IncrementalLiquidityStore(self.root/'projection',dict(kind='F4_CYCLE_DELTA_ONLY',
            cycle=cycle,original_id_base=self.base.document()))
        # ORIGINAL writer stays byte-for-byte unchanged. Only this NEW bounded
        # three-window delta connection keeps its temporary sort in the capped
        # process RAM instead of spilling a second payload copy onto disk.
        # Each staged window is independently <=16384 rows /16MiB; this is
        # never applied to the full public locator or original capture DB.
        self.projected.db.execute('PRAGMA temp_store=MEMORY')

    def close(self):
        if not self.closed:self.projected.db.close();self.closed=True
    def __enter__(self):return self
    def __exit__(self,*args):self.close()

    def check(self):
        require(not self.closed,'F4_CYCLE_LIQUIDITY_CLOSED');self.guard();self.public.check()
        union._allocator_state(self.source.db,self.base,self.source.get(union.ALLOCATOR_KEY))
        size=0;count=0
        for path in self.root.rglob('*'):
            require(not path.is_symlink(),'F4_CYCLE_LIQUIDITY_NO_SYMBOLIC_OUTPUT')
            if path.is_file():
                size+=path.stat().st_size;count+=1
                require(size<=384*MIB and count<=4096,'F4_CYCLE_LIQUIDITY_INCLUSIVE_RETAINED_OUTPUT_BOUND')
        for relative,(metadata,identity) in self.parts.items():
            actual=self.source.db.execute('SELECT sha,bytes,rows,receipt FROM parts WHERE path=?',(relative,)).fetchone()
            require(actual==metadata and _identity(self.source.root/relative)==identity,
                'F4_CYCLE_LIQUIDITY_AUDITED_SOURCE_PART_OR_METADATA_CHANGED')

    def stage(self,bridge):
        self.check();require(type(bridge) in {NitroBridge,RfqBridge} and bridge.store is self.source
            and bridge.base==self.base and bridge.cycle==self.cycle,
            'F4_CYCLE_LIQUIDITY_ONE_ORIGINAL_STORE_ALLOCATOR_AND_CYCLE')
        key=(bridge.window.kind,bridge.window.identity)
        require(key not in {tuple(v['key']) for v in self.stages} and len(self.stages)<3,
            'F4_CYCLE_LIQUIDITY_EACH_NATIVE_CADENCE_OR_RFQ_ONCE')
        NitroBridge.check(bridge);before=self.source.db.total_changes
        audit=type(bridge).audit_source(bridge,native=True)
        require(audit['source_qualified_for_this_window'] and audit['native_part_audit_performed']
            and audit['original_first_observations_preserved'],'F4_CYCLE_LIQUIDITY_ORIGINAL_NATIVE_SOURCE_REQUIRED')
        records,weight=_rows(self.source,bridge.window);self.charge('read_bytes',weight)
        require(len(records)==audit['rows'],'F4_CYCLE_LIQUIDITY_ALL_EXACT_AUDITED_WINDOW_ROWS')
        public=public_overlap(self.public,bridge.window)
        payloads=[json.loads(r[6]) for r in records];overlap=reconcile_liquidity(payloads,public['rows'])
        delta={(r['dataset'],r['record_id']) for r in overlap['new_rows']};source_hash=hashlib.sha256()
        require(len(delta)==len(overlap['new_rows']),'F4_CYCLE_LIQUIDITY_NO_DUPLICATE_DELTA_KEY')
        for record,payload in zip(records,payloads):
            ident,dataset,instrument,event,key_id,revision,raw,part=record
            require(ident>self.base.original_max_row_id and (dataset,instrument,event,key_id,revision)==
                (payload['dataset'],payload['instrument'],payload['event_ts_ms'],payload['record_id'],digest(semantic(payload)))
                and type(part) is str,'F4_CYCLE_LIQUIDITY_EXACT_SOURCE_IDS_VALUE_AND_PROVENANCE')
            source_hash.update(_record_bytes(record)+b'\n')
            meta=self.source.db.execute('SELECT sha,bytes,rows,receipt FROM parts WHERE path=?',(part,)).fetchone()
            require(meta is not None,'F4_CYCLE_LIQUIDITY_ORIGINAL_NATIVE_PART_METADATA')
            identity=_identity(self.source.root/part)
            require(part not in self.parts or self.parts[part]==(meta,identity),
                'F4_CYCLE_LIQUIDITY_CAPTURE_PART_CANNOT_CHANGE_BETWEEN_STAGES')
            self.parts[part]=(meta,identity)
        with self.projected.db:
            for record in records:
                if (record[1],record[4]) in delta:
                    self.projected.db.execute('INSERT INTO records(id,dataset,instrument,event_ms,record_key,revision,payload) '
                        'VALUES(?,?,?,?,?,?,?)',record[:7])
        require(before==self.source.db.total_changes,'F4_CYCLE_LIQUIDITY_STAGING_MUST_NOT_EDIT_CAPTURE')
        report=dict(key=list(key),window=vars(bridge.window),source_audit=audit,
            source_rows=len(records),source_rows_sha256=source_hash.hexdigest(),new_rows=len(delta),
            original_public_proof={k:v for k,v in public.items() if k!='rows'},overlap_rows=len(public['rows']),
            old_acquisition_and_row_ids_preserved=True,consumer_released=False)
        self.stages.append(report);self.check();return report

    def finish(self,*,prefix,snapshot_id):
        self.check();require(self.stages,'F4_CYCLE_LIQUIDITY_NO_EMPTY_SUCCESS')
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        for stage in self.stages:
            records,weight=_rows(self.source,NativePage(**stage['window']));self.charge('read_bytes',weight)
            require(len(records)==stage['source_rows'] and hashlib.sha256(b''.join(_record_bytes(r)+b'\n' for r in records)).hexdigest()
                ==stage['source_rows_sha256'],'F4_CYCLE_LIQUIDITY_SOURCE_CHANGED_AFTER_NATIVE_AUDIT')
        count,high=self.source.db.execute('SELECT count(*),coalesce(max(id),0) FROM records').fetchone()
        require(count==sum(v['source_rows'] for v in self.stages) and count<=MAX_ROWS
            and self.projected.db.execute('SELECT count(*) FROM records').fetchone()[0]==sum(v['new_rows'] for v in self.stages),
            'F4_CYCLE_LIQUIDITY_ALL_CAPTURE_AND_DELTA_ROWS_ACCOUNTED_NO_ORPHANS')
        audit=dict(status='F4_PRIVATE_MULTI_WINDOW_SOURCE_PUBLIC_PASS_NOT_RELEASE',stages=self.stages,
            original_id_base=self.base.document(),source_rows=count,source_capture_watermark=high,
            old_source_disposition_preserved=True,actual_terminal_user_cas_required=True,consumer_released=False)
        exclusive_json(self.root/'source-audit.json',audit)
        if not sum(v['new_rows'] for v in self.stages):
            return dict(status='F4_PRIVATE_ALL_OVERLAP_NO_NEW_LOCATOR',new_rows=0,source_audit=audit,
                accepted_frontier_advanced=False,consumer_released=False)
        writer=_original_writer()
        for _ in range(256):
            pending=self.projected.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0]
            if not pending:break
            require(writer(self.projected,self.check,force=True) is True
                and self.projected.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0]<pending,
                'F4_CYCLE_LIQUIDITY_ORIGINAL_WRITER_BOUNDED_PROGRESS')
        require(not self.projected.db.execute('SELECT 1 FROM records WHERE part IS NULL LIMIT 1').fetchone(),
            'F4_CYCLE_LIQUIDITY_NO_PENDING_NEW_ROW')
        projection=build_snapshot(self.projected.root,self.root/'delta-shadow',prefix=prefix+'/delta',
            snapshot_id=snapshot_id+'-delta',guard=self.check,index_cap=16*MIB,payload_cap=32*MIB)
        projection['watermarks'][0]=high
        descriptor=write_public_descriptor(self.root/'delta-shadow'/prefix/'delta',projection)
        raw=encoded(descriptor);incoming=union.LocatorPin(self.root/'delta-shadow'/projection['index']['path'],
            projection['index']['sha256'],projection['index']['bytes'],hashlib.sha256(raw).hexdigest(),raw)
        folder=self.root/'union';folder.mkdir(mode=0o700)
        merged=union.union_locators(self.original,incoming,folder/'locator.sqlite',base=self.base,
            external_audit_sha256=hashlib.sha256(encoded(audit)).hexdigest(),guard=self.check,charge=self.charge)
        original,_=PublicHistory.descriptor(self.public,NITRO_ID);report=deepcopy(original)
        with closing(sqlite3.connect((folder/'locator.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
            coverage=[dict(dataset=d,instrument=i,bar=b or None,rows=n,first_ms=a,last_ms=z)
                for d,i,b,n,a,z in db.execute('SELECT dataset,instrument,bar,rows,first_ms,last_ms FROM series ORDER BY dataset,instrument,bar LIMIT 65537')]
            require(len(coverage)<=65536,'F4_CYCLE_LIQUIDITY_CATALOGUE_BOUND')
            part_watermark=db.execute('SELECT max(id) FROM parts').fetchone()[0]
            payload_bytes=db.execute('SELECT coalesce(sum(bytes),0) FROM parts').fetchone()[0]
        from tools.okx_overnight.f_finish_f4_release import public_json
        proof=encoded(audit);public_json(proof);exclusive_bytes(folder/'source-audit.json',proof)
        report.update(snapshot_id=snapshot_id,index=dict(path=prefix+'/locator.sqlite',**merged['index']),
            rows=merged['rows'],selected_parts=merged['parts'],payload_bytes=payload_bytes,
            watermarks=[high,part_watermark],coverage=coverage,
            predecessor_descriptor_sha256=self.original.descriptor_sha256,exact_all_row_readback=False,
            inherited_old_acceptance_plus_fresh_exact_delta=True,incremental_source_reference=dict(
                path=prefix+'/source-audit.json',sha256=hashlib.sha256(encoded(audit)).hexdigest()))
        final=write_public_descriptor(folder,report);self.check()
        return dict(status='F4_PRIVATE_ONE_OLD_UNION_ORIGINAL_DELTA_NOT_RELEASE',new_rows=projection['rows'],
            descriptor=final,union=merged,projection=projection,source_audit=audit,
            private_union_path=str(folder),private_delta_shadow=str(self.root/'delta-shadow'),
            old_part_paths_and_row_ids_preserved=True,accepted_frontier_advanced=False,consumer_released=False)
