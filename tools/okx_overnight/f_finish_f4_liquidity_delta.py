"""Original capture -> delta-only original Parquet/public locator, NOT release.

The caller MUST supply original pinned public-SDK overlap rows and hold its
independent physical/user/CAS gates. This helper does not authenticate those
supplied public rows, fetch data, publish, replace old parts or grant a timer.
It DOES independently rerun the exact original native capture audit, retain
all private source rows, and project only logically new complete packages.
"""
import hashlib
import importlib
import json
from pathlib import Path
import sys

from collectors.okx.liquidity_pilot.liquidity import encoded,digest
from collectors.okx.liquidity_pilot.public_snapshot import build_snapshot,write_public_descriptor
from collectors.okx.venue_bars import require
from tools.okx_overnight.f_finish_f4_history_public import (
    reconcile_liquidity,complete_packages,MAX_ROWS)
from tools.okx_overnight.f_finish_f4_nitro import Bridge as NitroBridge,semantic
from tools.okx_overnight.f_finish_f4_rfq import Bridge as RfqBridge
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore

MIB=1024**2
OUTPUT_CAP=64*MIB


def _original_writer():
    # Original pilot has a standalone `from liquidity import ...`. Resolve
    # that original source directory explicitly; no alias monkeypatch, source
    # rewrite, alternate writer or import from an ambient researcher checkout.
    folder=Path(__file__).resolve().parents[2]/'collectors/okx/liquidity_pilot'
    ambient=sys.modules.get('liquidity')
    require(ambient is None or Path(getattr(ambient,'__file__','')).resolve()==folder/'liquidity.py',
        'F4_DELTA_REFUSE_AMBIENT_STANDALONE_ALIAS')
    sys.path.insert(0,str(folder))
    try:
        importlib.import_module('liquidity')
        writer=importlib.import_module('collectors.okx.liquidity_pilot.liquidity_parquet')
    finally:sys.path.pop(0)
    require(Path(writer.__file__).resolve()==folder/'liquidity_parquet.py'
        and Path(sys.modules['liquidity'].__file__).resolve()==folder/'liquidity.py'
        and Path(writer.compact_once.__code__.co_filename).resolve()==folder/'liquidity_parquet.py',
        'F4_DELTA_EXACT_ORIGINAL_STANDALONE_WRITER_NOT_AMBIENT_ALIAS')
    return writer.compact_once


def _footprint(root):
    size=0;count=0
    for path in root.rglob('*'):
        require(not path.is_symlink(),'F4_DELTA_NO_SYMBOLIC_OUTPUT')
        if path.is_file():
            count+=1;size+=path.stat().st_size
            require(count<=2048 and size<=OUTPUT_CAP,'F4_DELTA_INCLUSIVE_OUTPUT_BOUND')
    return size


def project_delta(bridge,public_typed,destination,*,prefix,snapshot_id,guard,charge):
    """No duplicate overlap reaches the original no-dedupe metadata union.

    Own new projection Store preserves ORIGINAL source IDs/payload/revisions,
    including gaps; never renumbers or deletes capture rows. The original
    allocator belongs only to capture and is NOT installed on this projection.
    All-capture watermark reserves even excluded overlap IDs for later cycles.
    Empty delta makes no Store/snapshot, and does not advance a frontier.
    """
    require(type(bridge) in {NitroBridge,RfqBridge} and callable(guard) and callable(charge),
        'F4_DELTA_EXACT_ORIGINAL_CAPTURE_BRIDGE_AND_ACCOUNTING')
    cls=type(bridge);NitroBridge.check(bridge);guard()
    source=bridge.store;before=source.db.total_changes
    audit=cls.audit_source(bridge,native=True)
    require(audit['source_qualified_for_this_window'] is True and audit['native_part_audit_performed'] is True
        and audit['original_first_observations_preserved'] is True and audit['binding']==bridge.binding,
        'F4_DELTA_FULL_ORIGINAL_NATIVE_CAPTURE_AUDIT_NOT_SUPPLIED_GREEN_REPORT')
    selected=[];payloads=[];weight=0
    with source.lock:
        cursor=source.db.execute('SELECT id,dataset,instrument,event_ms,record_key,revision,payload,part FROM records ORDER BY id')
        try:
            for record in cursor:
                guard();ident,dataset,instrument,event,key,revision,raw,part=record
                weight+=len(raw);require(len(selected)<MAX_ROWS and weight<=16*MIB,
                    'F4_DELTA_BOUNDED_FULL_CAPTURE_NOT_EAGER_HISTORY')
                payload=json.loads(raw)
                require(type(ident) is int and ident>bridge.base.original_max_row_id
                    and type(part) is str and (dataset,instrument,event,key,revision)==(
                        payload['dataset'],payload['instrument'],payload['event_ts_ms'],payload['record_id'],digest(semantic(payload))),
                    'F4_DELTA_ORIGINAL_CAPTURE_IDS_PAYLOAD_AND_REVISION')
                selected.append(record);payloads.append(payload)
        finally:cursor.close()
    charge('read_bytes',weight)
    require(len(selected)==audit['rows'],'F4_DELTA_EXACT_AUDITED_CAPTURE_NOT_MIXED_UNAUDITED_FAMILIES')
    overlap=reconcile_liquidity(payloads,public_typed)
    delta=overlap['new_rows'];complete_packages(delta)
    keys={(p['dataset'],p['record_id']) for p in delta}
    records=[r for r in selected if (r[1],r[4]) in keys]
    require(len(records)==len(delta) and before==source.db.total_changes,'F4_DELTA_ALL_NOMINATED_SOURCE_ROWS_UNCHANGED')
    source_max=max((r[0] for r in selected),default=bridge.base.original_max_row_id)
    common=dict(source_audit=audit,source_audit_sha256=hashlib.sha256(encoded(audit)).hexdigest(),
        source_capture_watermark=source_max,source_capture_rows=len(selected),new_rows=len(records),
        exact_overlap_rows=len(public_typed),original_private_capture_unchanged=True,
        original_row_ids_preserved=True,public_overlap_physical_audit_still_required=True,
        source_history_complete=False,accepted_frontier_advanced=False,consumer_released=False,
        provider_requests=0,old_parts_rewritten=0)
    if not records:return dict(status='F4_PRIVATE_EXACT_OVERLAP_NO_NEW_DELTA',**common)
    target=Path(destination)
    require(target.is_absolute() and target.parent.resolve()==target.parent and target.parent.is_dir()
        and not target.exists() and not target.is_symlink()
        and target.parent.stat().st_dev==source.root.stat().st_dev,
        'F4_DELTA_NEW_SAME_VOLUME_PHYSICAL_PRIVATE_DESTINATION')
    path=Path(prefix)
    require(type(prefix) is str and prefix.startswith('crypto/okx/liquidity/') and str(path)==prefix
        and not path.is_absolute() and '..' not in path.parts and '\\' not in prefix
        and type(snapshot_id) is str and 0<len(snapshot_id)<=128,
        'F4_DELTA_EXPLICIT_NEW_PUBLIC_PREFIX_AND_SNAPSHOT')
    compact=_original_writer();charge('output_bytes',OUTPUT_CAP);guard();target.mkdir(mode=0o700)
    def checked():
        guard();NitroBridge.check(bridge)
        require(source.db.total_changes==before,'F4_DELTA_CAPTURE_CANNOT_CHANGE_DURING_PROJECTION')
        _footprint(target)
    projected=IncrementalLiquidityStore(target/'projection',dict(kind='F4_DELTA_PROJECTION_ONLY',
        source_binding=bridge.binding,source_audit_sha256=common['source_audit_sha256'],
        original_id_base=bridge.base.document(),source_capture_watermark=source_max))
    try:
        with projected.db:
            for record in records:
                checked()
                projected.db.execute('INSERT INTO records(id,dataset,instrument,event_ms,record_key,revision,payload) '
                    'VALUES(?,?,?,?,?,?,?)',record[:7])
        for _ in range(256):
            pending=projected.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0]
            if pending==0:break
            require(compact(projected,checked,force=True) is True
                and projected.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0]<pending,
                'F4_DELTA_ORIGINAL_BOUNDED_WRITER_MUST_PROGRESS')
        require(projected.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0]==0,
            'F4_DELTA_MAX256_PARTS_NOT_UNBOUNDED_DRAIN')
        checked();report=build_snapshot(projected.root,target/'shadow',prefix=prefix,snapshot_id=snapshot_id,
            guard=checked,index_cap=16*MIB,payload_cap=32*MIB)
        # New PRIVATE descriptor only: reserve all authenticated capture IDs,
        # not merely indexed delta IDs. Original public descriptor is untouched.
        report['watermarks'][0]=source_max
        report['excluded_exact_public_overlap_rows']=len(public_typed)
        report['source_window_audit_sha256']=common['source_audit_sha256']
        descriptor=write_public_descriptor(target/'shadow'/prefix,report)
        checked();require(report['rows']==len(records) and report['pending_source_rows']==0,
            'F4_DELTA_EXACT_NATIVE_READBACK_AND_ALL_NEW_LOCATORS')
        return dict(status='F4_PRIVATE_DELTA_NATIVE_PARQUET_AND_LOCATOR_NOT_RELEASE',**common,
            descriptor=descriptor,projection=report,output_logical_bytes_upper_bound=_footprint(target))
    finally:projected.db.close()
