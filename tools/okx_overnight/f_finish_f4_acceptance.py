"""Bounded ONE-window F4 source audit, not publication or commissioning.

Use original native/daily journals and their exact Arrow value auditor. Join
that audit with raw cursor/current-locator/grid reconciliation for minute,
native metrics AND daily V2, without broadening V06's frozen auditor scope.
No GET/native import/work on import. Accepted-source/user/profile/whole-work
admission, public overlap and actual terminal settlement remain mandatory.
"""
from dataclasses import asdict
import fcntl
import hashlib
import os
from pathlib import Path
import stat

from collectors.okx.catalog import epoch_ms,strict_json
from collectors.okx.client import decode_envelope
from collectors.okx.venue_bars import require
from collectors.okx.venue_daily_v2 import VenueJournalDailyV2,daily_schema
from collectors.okx.venue_journal import VenueJournal,encoded,digest,schema
from collectors.okx.venue_native_rest import NativeMinuteJournal
from collectors.okx.venue_page_acceptance import _identity,_read
from collectors.okx.venue_readonly_inventory import TABLES,PRIMARY_KEYS
from tools.okx_overnight.f_finish_f4_venue import Window
from tools.okx_overnight.f_finish_f4_provenance import join_venue_receipts
from tools.okx_overnight.n04_budget import identifier

MIB=1024**2
PAGE_COLUMNS=frozenset(TABLES['pages'])
STATE_COLUMNS=frozenset(TABLES['windows'])
CURRENT_COLUMNS=frozenset(TABLES['current_events'])
EXTRA={'f4_window_cycles':('binding','cycle','deadline','max_pages'),
    'f4_paused_series':('series','cycle','observed_ms')}


def reconcile(window,state,records,current,*,guard):
    """Pure bounded raw/current/cursor proof; NOT physical/native evidence."""
    require(type(window) is Window and callable(guard),'F4_AUDIT_EXACT_WINDOW_AND_GUARD')
    request=window.request();binding=hashlib.sha256(encoded(asdict(request))).hexdigest()
    series=encoded([request.kind,request.instrument['inst_id']]).decode()
    limit=100 if window.frontier.kind not in {'minute','daily'} else 300
    require(type(state) is dict and set(state)==STATE_COLUMNS
        and state['binding']==binding and state['request']==encoded(asdict(request)).decode()
        and state['series']==series and state['status']=='REQUEST_BOUNDARY_REACHED'
        and type(state['pages']) is int and 1<=state['pages']<=3
        and type(records) is list and len(records)==state['pages']
        and type(current) is list and len(current)<=300,
        'F4_AUDIT_ONE_COMPLETED_WINDOW_AND_BOUNDED_CURRENT')
    cursor=None;owned={};pointers={};used=0;native_seen=unchanged=0
    lineage=hashlib.sha256()
    for ordinal,record in enumerate(records):
        guard();require(type(record) is dict and set(record)=={'page','raw'},'F4_AUDIT_EXACT_PAGE_RECORD')
        page,raw=record['page'],record['raw'];prefix=binding+f'/page-{ordinal:06d}'
        require(type(page) is dict and set(page)==PAGE_COLUMNS and page['binding']==binding
            and type(page['ordinal']) is int and page['ordinal']==ordinal
            and page['raw_path']==prefix+'.json' and type(raw) is bytes and 0<len(raw)<=4*MIB
            and hashlib.sha256(raw).hexdigest()==page['raw_sha'],
            'F4_AUDIT_EXACT_ORIGINAL_PAGE_RAW_AND_ORDINAL')
        require(all(type(page[k]) is int and 0<=page[k]<=limit
                for k in ('selected','written','unchanged','revisions'))
            and page['revisions']==0 and page['selected']==page['written']+page['unchanged'],
            'F4_AUDIT_PAGE_COUNTS_OR_REVISION')
        if page['written']:
            require(page['part_path']==prefix+'.parquet','F4_AUDIT_EXACT_PART_PATH');identifier(page['part_sha'])
        else:require(page['part_path'] is page['part_sha'] is None,'F4_AUDIT_NO_PART_FOR_UNWRITTEN_PAGE')
        doc=strict_json(raw)
        require(type(doc) is dict and set(doc)=={'binding','cursor','observed_at_ms','response'}
            and doc['binding']==binding and doc['cursor']==cursor
            and type(doc['observed_at_ms']) is int and doc['observed_at_ms']>0
            and type(doc['response']) is str,'F4_AUDIT_ORIGINAL_CURSOR_AND_OBSERVATION')
        request.params(cursor);response=doc['response'].encode()
        require(0<len(response)<=2*MIB,'F4_AUDIT_RESPONSE_BYTES_BOUND')
        data=decode_envelope(response);require(0<len(data)<=limit,'F4_AUDIT_EMPTY_OR_SOURCE_PAGE_CAP_NOT_EOF')
        stamps=[epoch_ms(value[0]) for value in data]
        upper=request.end_ms if cursor is None else int(cursor)
        require(len(stamps)==len(set(stamps)) and min(stamps)<upper and max(stamps)<=upper
            and type(page['min_ms']) is type(page['max_ms']) is int
            and page['min_ms']==min(stamps) and page['max_ms']==max(stamps),
            'F4_AUDIT_STRICT_OLDER_UNIQUE_SOURCE_AND_BOUNDS')
        source=hashlib.sha256(response).hexdigest();selected={}
        for original in data:
            row=request.normalize(original,observed_ms=doc['observed_at_ms'],source_sha256=source)
            if row is not None and request.start_ms<=row['time']<request.end_ms:selected[row['time']]=row
        require(len(selected)==page['selected'],'F4_AUDIT_EXACT_SELECTED_SOURCE_COUNT')
        fresh=repeat=0
        for stamp,row in sorted(selected.items()):
            economic=digest(row)
            if stamp in owned:
                require(digest(owned[stamp])==economic,'F4_AUDIT_SOURCE_VALUE_OR_CAUSAL_REVISION')
                repeat+=1;continue
            used+=len(encoded(row));require(len(owned)<300 and used<=8*MIB,'F4_AUDIT_BOUNDED_NATIVE_WINDOW_ROWS')
            owned[stamp]=row;pointers[str(stamp)]=dict(series=series,event_key=str(stamp),
                digest=economic,binding=binding,page=ordinal,row_no=fresh);fresh+=1
        require((fresh,repeat)==(page['written'],page['unchanged']),
            'F4_AUDIT_WRITTEN_UNCHANGED_CURRENT_LOCATOR_COUNTS')
        native_seen+=len(data);unchanged+=repeat
        lineage.update(encoded(dict(ordinal=ordinal,raw_sha=page['raw_sha'],part_sha=page['part_sha']))+b'\n')
        cursor=str(min(stamps))
        require(ordinal==len(records)-1 or int(cursor)>request.start_ms,'F4_AUDIT_NO_POST_TERMINAL_PAGE')
    require(state['cursor']==cursor and int(cursor)<=request.start_ms,'F4_AUDIT_FINAL_CURSOR_NOT_MAX_OBSERVED')
    actual={}
    for item in current:
        require(type(item) is dict and set(item)==CURRENT_COLUMNS
            and all(type(item[k]) is str for k in CURRENT_COLUMNS-{'page','row_no'})
            and type(item['page']) is type(item['row_no']) is int
            and item['event_key'] not in actual,'F4_AUDIT_EXACT_CURRENT_COLUMNS_AND_UNIQUE_KEYS')
        actual[item['event_key']]=item
    require(actual==pointers,'F4_AUDIT_ALL_CURRENT_KEYS_DIGESTS_AND_WRITTEN_LOCATORS')
    step=window.frontier.validate()
    require(set(owned)==set(range(window.start_ms,window.end_ms,step)),
        'F4_AUDIT_FULL_REQUESTED_GRID_NOT_MIN_MAX_OR_EMPTY_SOURCE')
    rows=[owned[stamp] for stamp in sorted(owned)]
    return dict(report=dict(status='F4_PRIVATE_RAW_CURRENT_GRID_RECONCILED_NOT_RELEASE',
        binding=binding,pages=len(records),native_rows=native_seen,unique_rows=len(rows),
        unchanged_source_rows=unchanged,start_ms=window.start_ms,end_exclusive_ms=window.end_ms,
        source_page_lineage_sha256=lineage.hexdigest(),original_native_value_audit_required=True,
        actual_wire_receipt_join_required=True,physical_public_overlap_required=True,
        accepted_frontier_advanced=False,consumer_released=False),rows=rows)


def _footer(raw,request,page):
    """Preflight the original auditor's decode allocation, without reading it."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    expected=daily_schema() if request.kind=='daily' else schema()
    with pq.ParquetFile(pa.BufferReader(raw),thrift_string_size_limit=MIB,thrift_container_size_limit=8192) as reader:
        require(reader.schema_arrow.equals(expected,check_metadata=True)
            and reader.metadata.num_rows==page['written'] and reader.num_row_groups==1
            and reader.metadata.row_group(0).total_byte_size<=8*MIB,
            'F4_AUDIT_ORIGINAL_NATIVE_DAILY_PROFILE_AND_BOUNDED_FOOTER')
        return reader.metadata.row_group(0).total_byte_size


def audit_venue(journal,window,*,cycle,deadline_ms,max_pages,guard,charge,wire=None):
    """Actual native audit while the ORIGINAL single writer holds its lease.

    This private SAME-process read transaction is not a terminal-container
    attestation. Source can only reach public consumers after independent host
    actual-terminal/overlap/reader/user/CAS gates. No second writer is created,
    no WAL checkpoint/table repair is performed and no old V06 DB is opened.
    """
    require(type(window) is Window and callable(guard) and callable(charge),'F4_AUDIT_EXPLICIT_ACTUAL_ADMISSION')
    request=window.request();identifier(cycle)
    cls=NativeMinuteJournal if request.kind=='minute' else VenueJournalDailyV2 if request.kind=='daily' else VenueJournal
    require(type(journal) is cls and journal.REQUEST_TYPE is type(request)
        and not journal.db.in_transaction and not journal.lock.closed,
        'F4_AUDIT_ORIGINAL_EXACT_NATIVE_JOURNAL_WITH_ACTIVE_WRITER_LEASE')
    root=Path(journal.root);require(root.is_absolute() and root.resolve()==root and root.is_dir(),
        'F4_AUDIT_PHYSICAL_OWNED_SINGLE_WINDOW_ROOT')
    require(type(deadline_ms) is int and type(max_pages) is int and 1<=max_pages<=3,
        'F4_AUDIT_ORIGINAL_DEADLINE_AND_MAX_PAGE_CAP')
    guard();lock=root/'writer.lock';info=os.fstat(journal.lock.fileno())
    require(lock.resolve()==lock and stat.S_ISREG(info.st_mode) and info.st_nlink==1
        and info.st_dev==root.stat().st_dev and _identity(info)==_identity(lock.stat(follow_symlinks=False)),
        'F4_AUDIT_ACTUAL_PHYSICAL_ORIGINAL_WRITER_LOCK_FD')
    # Idempotent on the ORIGINAL file description. An attribute saying "open"
    # is not a held flock; another real writer must make this call refuse.
    fcntl.flock(journal.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    before=journal.db.total_changes;version=journal.db.execute('PRAGMA data_version').fetchone()[0]
    binding=hashlib.sha256(encoded(asdict(request))).hexdigest();records=[];proofs=[]
    journal.db.execute('BEGIN')
    try:
        objects=list(journal.db.execute("SELECT type,name FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'"))
        require(len(objects)==len(TABLES)+len(EXTRA) and {tuple(v) for v in objects}
            =={('table',k) for k in (*TABLES,*EXTRA)},'F4_AUDIT_EXACT_JOURNAL_AND_CONTROL_TABLES')
        for name,columns in {**TABLES,**EXTRA}.items():
            info=list(journal.db.execute('PRAGMA table_info('+name+')'))
            require(tuple(row['name'] for row in info)==columns,'F4_AUDIT_ORIGINAL_COLUMNS_UNCHANGED')
            if name in PRIMARY_KEYS:
                require(tuple(row['name'] for row in sorted(info,key=lambda row:row['pk']) if row['pk'])==PRIMARY_KEYS[name],
                    'F4_AUDIT_ORIGINAL_PRIMARY_KEYS_UNCHANGED')
        require(journal.db.execute('SELECT count(*) FROM windows').fetchone()[0]==1
            and all(journal.db.execute('SELECT count(*) FROM '+table).fetchone()[0]==0
                for table in ('pending','revisions','capture_scopes','f4_paused_series')),
            'F4_AUDIT_ONE_WINDOW_NO_UNKNOWN_PENDING_OR_REVISION')
        original=[tuple(row) for row in journal.db.execute('SELECT * FROM f4_window_cycles LIMIT 2')]
        require(original==[(binding,cycle,deadline_ms,max_pages)],'F4_AUDIT_ORIGINAL_CYCLE_CLOCK_AND_CAP')
        state=journal.state(binding)
        pages=list(journal.db.execute('SELECT * FROM pages ORDER BY ordinal LIMIT 4'))
        require(0<len(pages)==state['pages']<=max_pages
            and journal.db.execute('SELECT count(*) FROM pages').fetchone()[0]==len(pages),
            'F4_AUDIT_ALL_BOUNDED_COMMITTED_PAGES')
        for value in pages:
            guard();page=dict(value);ordinal=page['ordinal'];prefix=binding+f'/page-{ordinal:06d}'
            require(type(ordinal) is int and 0<=ordinal<3 and page['binding']==binding
                and page['raw_path']==prefix+'.json' and type(page['written']) is int
                and 0<=page['written']<=300,'F4_AUDIT_PHYSICAL_PAGE_PREFIX_AND_BOUND')
            raw,proof=_read(root,page['raw_path'],page['raw_sha'],4*MIB,guard,charge);proofs.append(proof)
            records.append(dict(page=page,raw=raw))
            if page['written']:
                require(page['part_path']==prefix+'.parquet','F4_AUDIT_EXACT_PHYSICAL_PART_PATH')
                part,proof=_read(root,page['part_path'],page['part_sha'],16*MIB,guard,charge);proofs.append(proof)
                charge('decode_bytes',_footer(part,request,page));del part
        current=[dict(row) for row in journal.db.execute('SELECT * FROM current_events ORDER BY event_key LIMIT 301')]
        require(journal.db.execute('SELECT count(*) FROM current_events').fetchone()[0]==len(current),
            'F4_AUDIT_FULL_CURRENT_CARDINALITY')
        value=reconcile(window,state,records,current,guard=guard)
        # Exact original Arrow schema/native value/provenance auditor, not an
        # injected green callback or a replacement float-tolerant comparison.
        native=cls.audit(journal,binding);guard()
        require(native.get('status')=='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS'
            and native.get('rows')==len(value['rows'])
            and journal.db.total_changes==before
            and journal.db.execute('PRAGMA data_version').fetchone()[0]==version,
            'F4_AUDIT_ORIGINAL_NATIVE_RESULT_OR_CONCURRENT_CHANGE')
        joined=None if wire is None else join_venue_receipts(window,records,wire=wire,cycle=cycle)
        require(all(_identity((root/p['path']).stat(follow_symlinks=False))==tuple(p['identity'])
            and _identity((root/p['path']).parent.stat(follow_symlinks=False))==tuple(p['directory_identity'])
            and _identity(root.stat(follow_symlinks=False))==tuple(p['root_identity'])
            and (root/p['path']).resolve()==root/p['path'] for p in proofs),
            'F4_AUDIT_PHYSICAL_SOURCE_CHANGED_DURING_ORIGINAL_NATIVE_AUDIT')
        value['report'].update(status='F4_PRIVATE_ORIGINAL_NATIVE_RAW_CURRENT_GRID_PASS_NOT_RELEASE',
            original_native_value_audit=native,physical_files=proofs,original_native_value_audit_required=False,
            actual_wire_receipt_join_required=joined is None,wire_journal=joined,
            actual_terminal_and_public_reader_gates_still_required=True)
        return value
    finally:journal.db.rollback()
