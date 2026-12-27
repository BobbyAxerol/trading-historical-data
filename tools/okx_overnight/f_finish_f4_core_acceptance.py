"""Bounded original N04 core-source audit, NOT publication/commissioning.

Unlike the legacy auditor, observed_at_ms is authenticated against the raw
document AND original dual-accounted first wire receipt, never against the
typed row's own claimed observation. Funding/borrow remain event histories.
Only a caller-admitted own-phase bridge may read physical native pages.
"""
from dataclasses import asdict
import hashlib

from collectors.okx.catalog import epoch_ms,strict_json
from collectors.okx.core_history import HistoryRequest,PATHS,normalize
from collectors.okx.history_ingest import encoded,fingerprint,MAX_PAGE_BYTES,MAX_ROWS
from collectors.okx.history_operations import CycleLimits
from collectors.okx.history_storage import (
    LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE,numeric_row,schema)
from collectors.okx.venue_bars import require
from collectors.okx.venue_page_acceptance import _read,_identity
from collectors.okx.venue_readonly_inventory import TABLES,PRIMARY_KEYS
from tools.okx_overnight.f_finish_f4_core_bridge import Bridge
from tools.okx_overnight.f_finish_f4_core_window import bounded_window
from tools.okx_overnight.f_finish_f4_revision import retained
from tools.okx_overnight.n04_cycle import series_id
from tools.okx_overnight.n04_budget import identifier

MIB=1024**2
MINUTE=60000


def reconcile(request,*,cycle,state,scope,records,current,guard):
    """Pure bounded source/cursor/current proof; no physical/native claim."""
    require(type(request) is HistoryRequest and callable(guard),'F4_CORE_AUDIT_EXACT_REQUEST')
    identifier(cycle);series_id(request)
    require(bounded_window(request),'F4_CORE_AUDIT_FINITE_WINDOW')
    request_sha=hashlib.sha256(encoded(asdict(request))).hexdigest()
    binding=hashlib.sha256(encoded([request_sha,cycle])).hexdigest()
    grid=request.kind in {'bars','mark','index'}
    series=encoded([request.kind,request.identity,request.bar if grid else None]).decode()
    require(type(state) is dict and set(state)==set(TABLES['windows'])
        and state['binding']==binding and state['request']==encoded(asdict(request)).decode()
        and state['series']==series and state['status']=='REQUEST_BOUNDARY_REACHED'
        and type(state['pages']) is int and 1<=state['pages']<=3
        and type(scope) is dict and set(scope)==set(TABLES['capture_scopes'])
        and scope==dict(binding=binding,capture_id=cycle,request_sha=request_sha)
        and type(records) is list and len(records)==state['pages']
        and type(current) is list and len(current)<=3*MAX_ROWS,
        'F4_CORE_AUDIT_OWN_COMPLETED_CAPTURE_AND_BOUNDED_RECORDS')
    cursor=None;owned={};pointers={};expected=[];used=0;native_rows=0
    lineage=hashlib.sha256()
    for ordinal,record in enumerate(records):
        guard();require(type(record) is dict and set(record)=={'page','raw'},'F4_CORE_AUDIT_PAGE_RECORD')
        page,raw=record['page'],record['raw'];prefix=binding+f'/page-{ordinal:06d}'
        require(type(page) is dict and set(page)==set(TABLES['pages'])
            and page['binding']==binding and type(page['ordinal']) is int and page['ordinal']==ordinal
            and page['raw_path']==prefix+'.json' and type(raw) is bytes and 0<len(raw)<=MAX_PAGE_BYTES
            and hashlib.sha256(raw).hexdigest()==page['raw_sha'],
            'F4_CORE_AUDIT_ORIGINAL_RAW_HASH_BINDING_AND_ORDINAL')
        doc=strict_json(raw)
        require(type(doc) is dict and set(doc)=={'binding','cursor','observed_at_ms','data'}
            and encoded(doc)==raw and doc['binding']==binding and doc['cursor']==cursor
            and type(doc['observed_at_ms']) is int and doc['observed_at_ms']>0
            and type(doc['data']) is list and 0<len(doc['data'])<=int(request.params(cursor)['limit']),
            'F4_CORE_AUDIT_RAW_CURSOR_FIRST_OBSERVATION_AND_NONEMPTY_NATIVE_PAGE')
        stamps=[epoch_ms(v[0] if isinstance(v,list) else v['fundingTime' if request.kind=='funding' else 'ts'])
            for v in doc['data']]
        upper=request.end_ms if cursor is None else int(cursor)
        require(len(stamps)==len(set(stamps)) and max(stamps)<upper
            and type(page['min_ms']) is type(page['max_ms']) is int
            and (page['min_ms'],page['max_ms'])==(min(stamps),max(stamps)),
            'F4_CORE_AUDIT_UNIQUE_STRICTLY_OLDER_NATIVE_BOUNDARY')
        source_sha=hashlib.sha256(encoded(doc['data'])).hexdigest();rows=[]
        for source in doc['data']:
            row=normalize(source,request,observed_ms=doc['observed_at_ms'],source_sha256=source_sha)
            if row is not None and request.start_ms<=row['event_ts_ms']<request.end_ms:rows.append(row)
        rows.sort(key=lambda v:v['event_ts_ms'])
        require(all(type(page[k]) is int and 0<=page[k]<=MAX_ROWS
                for k in ('selected','written','unchanged','revisions'))
            and page['selected']==page['written']==len(rows)
            and page['unchanged']==page['revisions']==0,
            'F4_CORE_AUDIT_EXACT_FRESH_COUNTS_NO_PRIVATE_REVISION_OR_UNRESOLVED_OVERLAP')
        if rows:
            require(page['part_path']==prefix+'.parquet','F4_CORE_AUDIT_EXACT_PART_PATH')
            identifier(page['part_sha'])
        else:require(page['part_path'] is page['part_sha'] is None,'F4_CORE_AUDIT_NO_EMPTY_PART')
        for row_no,row in enumerate(rows):
            key=row['event_key'];used+=len(encoded(row))
            require(key not in owned and len(owned)<(300 if grid else 3*MAX_ROWS)
                and used<=8*MIB,'F4_CORE_AUDIT_UNIQUE_BOUNDED_ALL_SOURCE_KEYS')
            owned[key]=row;pointers[key]=dict(series=series,event_key=key,digest=fingerprint(row),
                binding=binding,page=ordinal,row_no=row_no)
        expected.append(rows);native_rows+=len(stamps)
        lineage.update(encoded(dict(ordinal=ordinal,raw_sha=page['raw_sha'],part_sha=page['part_sha']))+b'\n')
        cursor=str(min(stamps))
        require(ordinal==len(records)-1 or int(cursor)>request.start_ms,'F4_CORE_AUDIT_NO_POST_BOUNDARY_PAGE')
    require(state['cursor']==cursor and int(cursor)<=request.start_ms,'F4_CORE_AUDIT_EXACT_FINAL_CURSOR')
    actual={}
    for row in current:
        require(type(row) is dict and set(row)==set(TABLES['current_events'])
            and type(row['page']) is type(row['row_no']) is int
            and all(type(row[k]) is str for k in ('series','event_key','digest','binding'))
            and row['event_key'] not in actual,'F4_CORE_AUDIT_EXACT_UNIQUE_CURRENT_LOCATORS')
        actual[row['event_key']]=row
    require(actual==pointers,'F4_CORE_AUDIT_ALL_CURRENT_KEYS_VALUES_AND_LOCATORS')
    rows=sorted(owned.values(),key=lambda v:(v['event_ts_ms'],v['event_key']))
    if grid:
        require([v['event_ts_ms'] for v in rows]==list(range(request.start_ms,request.end_ms,MINUTE)),
            'F4_CORE_AUDIT_EXACT_CLOSED_MINUTE_GRID_NOT_MIN_MAX')
    return dict(rows=rows,page_rows=expected,report=dict(
        status='F4_PRIVATE_CORE_RAW_CURSOR_CURRENT_RECONCILED_NOT_RELEASE',binding=binding,
        pages=len(records),native_rows=native_rows,unique_rows=len(rows),
        continuity='EXACT_REQUESTED_MINUTE_GRID' if grid else 'EVENT_HISTORY_NOT_MINUTE_GRID',
        source_page_lineage_sha256=lineage.hexdigest(),physical_native_audit_required=True,
        actual_wire_receipt_join_required=True,accepted_frontier_advanced=False,
        source_history_complete=False,consumer_released=False))


def check_typed(request,rows,expected):
    """Every value, including original raw-document observation; stdlib only."""
    profile=NONBOOK_NUMERIC_PROFILE if request.kind in {'bars','mark'} else LEGACY_NUMERIC_PROFILE
    require(type(rows) is list and len(rows)==len(expected)<=MAX_ROWS,
        'F4_CORE_AUDIT_BOUNDED_TYPED_PAGE_COUNT')
    for row,source in zip(rows,expected):
        projected=numeric_row(source,numeric_profile=profile)
        require(type(row) is dict and row==projected
            and all(type(row[k]) is type(v) for k,v in projected.items()),
            'F4_CORE_AUDIT_EXACT_TYPED_VALUES_AND_ORIGINAL_RAW_OBSERVATION')
    return profile


def _typed(raw,request,expected,charge):
    import pyarrow as pa
    import pyarrow.parquet as pq
    profile=NONBOOK_NUMERIC_PROFILE if request.kind in {'bars','mark'} else LEGACY_NUMERIC_PROFILE
    with pq.ParquetFile(pa.BufferReader(raw),thrift_string_size_limit=MIB,thrift_container_size_limit=8192) as reader:
        require(reader.schema_arrow.equals(schema(profile),check_metadata=True)
            and reader.metadata.num_rows==len(expected)<=MAX_ROWS and reader.num_row_groups==1
            and reader.metadata.row_group(0).total_byte_size<=8*MIB,'F4_CORE_AUDIT_EXACT_NATIVE_PROFILE_AND_FOOTER')
        charge('decode_bytes',reader.metadata.row_group(0).total_byte_size)
        table=reader.read(use_threads=False)
        require(table.get_total_buffer_size()<=8*MIB,'F4_CORE_AUDIT_EXACT_DECODE_CAP')
        check_typed(request,table.to_pylist(),expected)
        return reader.metadata.row_group(0).total_byte_size


def _controls(journal,request,cycle,binding,limits):
    require(type(limits) is CycleLimits,'F4_CORE_AUDIT_ORIGINAL_CYCLE_LIMITS')
    limits.validate()
    require(limits.max_attempts<=3 and limits.response_bytes<=3*MAX_PAGE_BYTES,
        'F4_CORE_AUDIT_MAX_THREE_ORIGINAL_ATTEMPTS')
    minute=request.kind in {'bars','mark','index'}
    table='operation_cycles' if minute else 'n04_event_cycles'
    columns=('cycle_id','binding','policy','attempts','reserved','retry_ms') if minute else (
        'cycle','binding','policy','attempts','reserved','retry_ms')
    allowed={('table',v) for v in (*TABLES,'n04_paused_series',table)}
    objects=[tuple(v) for v in journal.db.execute("SELECT type,name FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'")]
    require(len(objects)==len(allowed) and set(objects)==allowed,
        'F4_CORE_AUDIT_EXACT_ORIGINAL_CAPTURE_AND_OPERATION_TABLES')
    for name,expected in ((table,columns),('n04_paused_series',('series','cycle','reason','observed_ms'))):
        require(tuple(v['name'] for v in journal.db.execute('PRAGMA table_info('+name+')'))==expected,
            'F4_CORE_AUDIT_ORIGINAL_OPERATION_COLUMNS')
    rows=[dict(v) for v in journal.db.execute('SELECT * FROM '+table+' LIMIT 2')]
    require(len(rows)==1 and rows[0][columns[0]]==cycle and rows[0]['binding']==binding
        and rows[0]['policy']==hashlib.sha256(encoded([asdict(request),asdict(limits)])).hexdigest()
        and type(rows[0]['attempts']) is type(rows[0]['reserved']) is type(rows[0]['retry_ms']) is int
        and 0<rows[0]['attempts']<=limits.max_attempts
        and rows[0]['reserved']==rows[0]['attempts']*MAX_PAGE_BYTES<=limits.response_bytes
        and rows[0]['retry_ms']>=0
        and journal.db.execute('SELECT count(*) FROM n04_paused_series').fetchone()[0]==0,
        'F4_CORE_AUDIT_ORIGINAL_CYCLE_POLICY_COUNTERS_NO_LOCAL_REVISION')
    return rows[0]


def audit_core(bridge,*,limits,guard,charge):
    """Read-only same-process audit; no provider fallback, public or runtime IO."""
    require(type(bridge) is Bridge and callable(guard) and callable(charge),
        'F4_CORE_AUDIT_ORIGINAL_ADMITTED_BRIDGE')
    bridge.check();journal=bridge.original;request=bridge.request;binding=bridge.binding
    require(binding is not None and not journal.db.in_transaction,'F4_CORE_AUDIT_EXISTING_OWN_WINDOW')
    before=journal.db.total_changes;version=journal.db.execute('PRAGMA data_version').fetchone()[0]
    root=journal.root;records=[];proofs=[]
    journal.db.execute('BEGIN')
    try:
        control=_controls(journal,request,bridge.cycle,binding,limits)
        require(journal.db.execute('SELECT count(*) FROM windows').fetchone()[0]==1
            and journal.db.execute('SELECT count(*) FROM capture_scopes').fetchone()[0]==1
            and all(journal.db.execute('SELECT count(*) FROM '+table).fetchone()[0]==0
                for table in ('pending','revisions')),'F4_CORE_AUDIT_ONE_WINDOW_NO_PENDING_OR_REVISION')
        for name,columns in TABLES.items():
            info=list(journal.db.execute('PRAGMA table_info('+name+')'))
            require(tuple(v['name'] for v in info)==columns
                and tuple(v['name'] for v in sorted(info,key=lambda v:v['pk']) if v['pk'])==PRIMARY_KEYS[name],
                'F4_CORE_AUDIT_EXACT_ORIGINAL_COLUMNS')
        pages=[dict(row) for row in journal.db.execute('SELECT * FROM pages ORDER BY ordinal LIMIT 4')]
        require(0<len(pages)<=3 and journal.db.execute('SELECT count(*) FROM pages').fetchone()[0]==len(pages),
            'F4_CORE_AUDIT_ALL_BOUNDED_COMMITTED_PAGES')
        require(len(pages)<=control['attempts'],'F4_CORE_AUDIT_PAGES_NOT_MORE_THAN_ACCOUNTED_ATTEMPTS')
        for page in pages:
            guard();ordinal=page['ordinal']
            require(type(ordinal) is int and 0<=ordinal<3 and page['binding']==binding
                and page['raw_path']==binding+f'/page-{ordinal:06d}.json',
                'F4_CORE_AUDIT_EXACT_OWN_RAW_PATH_BEFORE_IO')
            raw,proof=_read(root,page['raw_path'],page['raw_sha'],MAX_PAGE_BYTES,guard,charge)
            records.append(dict(page=page,raw=raw));proofs.append(proof)
        current=[dict(v) for v in journal.db.execute('SELECT * FROM current_events LIMIT 1201')]
        require(journal.db.execute('SELECT count(*) FROM current_events').fetchone()[0]==len(current),
            'F4_CORE_AUDIT_ALL_CURRENT_CARDINALITY')
        scope=journal.db.execute('SELECT * FROM capture_scopes').fetchone()
        value=reconcile(request,cycle=bridge.cycle,state=journal.state(binding),scope=dict(scope),
            records=records,current=current,guard=guard)
        receipt_proofs=[]
        for record,expected in zip(records,value['page_rows']):
            guard();page=record['page'];doc=strict_json(record['raw'])
            receipt=retained(bridge.original_wire,PATHS[request.kind],request.params(
                None if doc['cursor'] is None else int(doc['cursor'])))
            require(receipt is not None,'F4_CORE_AUDIT_MISSING_ORIGINAL_WIRE_NO_GET_FALLBACK')
            observed=bridge.proof(receipt)
            require(observed==doc['observed_at_ms'] and encoded(receipt['rows'])==encoded(doc['data']),
                'F4_CORE_AUDIT_RAW_AND_ORIGINAL_FIRST_WIRE_OBSERVATION')
            receipt_proofs.append(dict(token=receipt['token'],observed_at_ms=observed,
                response_sha256=receipt['receipt']['response_sha256']))
            if expected:
                part,proof=_read(root,page['part_path'],page['part_sha'],16*MIB,guard,charge)
                proofs.append(proof);decoded=_typed(part,request,expected,charge)
                # The unchanged original auditor reads/hashes/decodes again.
                # Both passes count; process-rchar remains an additional floor.
                charge('read_bytes',2*len(part));charge('decode_bytes',decoded)
            charge('read_bytes',2*len(record['raw']))
        native=type(journal).audit(journal,binding);guard();bridge.check()
        require(native.get('pages')==len(records) and native.get('written')==len(value['rows'])
            and native.get('unchanged')==native.get('revisions')==0
            and journal.db.total_changes==before
            and journal.db.execute('PRAGMA data_version').fetchone()[0]==version,
            'F4_CORE_AUDIT_ORIGINAL_NATIVE_RESULT_AND_UNCHANGED_CURRENT')
        require(all(_identity((root/p['path']).stat(follow_symlinks=False))==tuple(p['identity'])
            and _identity((root/p['path']).parent.stat(follow_symlinks=False))==tuple(p['directory_identity'])
            and _identity(root.stat(follow_symlinks=False))==tuple(p['root_identity'])
            and (root/p['path']).resolve()==root/p['path'] for p in proofs),
            'F4_CORE_AUDIT_ORIGINAL_PHYSICAL_FILES_UNCHANGED')
        value['report'].update(status='F4_PRIVATE_CORE_NATIVE_RAW_CURRENT_WIRE_PASS_NOT_RELEASE',
            physical_native_audit_required=False,actual_wire_receipt_join_required=False,
            original_native_value_audit=native,physical_files=proofs,wire_receipts=receipt_proofs,
            actual_terminal_public_overlap_and_user_gates_required=True)
        return value
    finally:journal.db.rollback()
