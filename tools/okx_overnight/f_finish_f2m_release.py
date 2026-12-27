"""F2-R explicit new runtime context; original frozen module unchanged."""
"""F2 release preparation, never a launcher, manifest CAS or user grant.

Reuse catalogue advancement, wheel audit and public schemas. ONLY the exact
settled F2 worker is eligible. Private accepted-looking descriptors must still
pass the actual pinned-reader, both Linux-user and publication-controller
gates. No reader/environment upgrade, provider IO or raw deletion.
"""
import copy
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
from contextlib import closing

from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from collectors.okx.numeric_archive import sha
from collectors.okx.snapshot_catalog import stage_catalog,project_advance
from loaders.okx_venue import CONTRACT,OHLCV_ID,CORE5
from storage_manifest import read_release_manifest,write_release_manifest
from tools.okx_overnight import f_finish_f2m_runtime as runtime,f_finish_f2_stage as stage
from tools.okx_overnight import f_finish_budget as budget
from tools.okx_overnight import n03_artifact as artifact
from tools.okx_overnight.authority import exclusive_bytes
from tools.okx_overnight.f_finish_f2_union import PREFIX

MIB=1024**2
ORIGINAL=dict(windows=1159,pages=115811,selected_source_rows=34593470,written_rows=34593470,
    unresolved_pending_rows=3,revision_rows=0)


def settled_result(reg,result,actual,*,cid,now):
    """Validate SUPPLIED facts, not authenticate Docker or a receipt filename.

    The finite controller must collect this exact Docker document itself and
    pin all three inputs before invoking the native publication child.
    """
    state=runtime.actual_profile(actual,reg,cid)
    require(state['Running'] is False and state['Status']=='exited' and state['ExitCode']==0
        and state['Pid']==0,'F2_RELEASE_ACTUAL_CLEAN_WORKER_TERMINAL')
    started=dt.datetime.fromisoformat(state['StartedAt'].replace('Z','+00:00')).timestamp()
    finished=dt.datetime.fromisoformat(state['FinishedAt'].replace('Z','+00:00')).timestamp()
    require(reg['f_deadline_epoch']==budget.DEADLINE
        and reg['worker_started_epoch']<=started<=finished<=min(reg['worker_deadline_epoch'],now)
        and now<reg['publication_deadline_epoch']-60<=reg['f_deadline_epoch']-60,
        'F2_RELEASE_SAME_FIXED_WORKER_AND_PUBLICATION_CLOCK')
    require(result.get('status')=='F2_ORIGINAL_COMPLETE_WINDOW_CANONICAL_PRIVATE_NOT_RELEASE'
        and result.get('registration_sha256')==reg['registration_sha256']
        and result.get('original_global_source_checked') is result.get('old_public_overlap_checked') is True
        and all(result.get(key) is False for key in ('installed_reader_tested','real_user_queries_tested',
            'data_accepted','consumer_released'))
        and type(result.get('provider_gets')) is type(result.get('raw_deleted')) is int
        and result['provider_gets']==result['raw_deleted']==0,'F2_RELEASE_EXACT_PRIVATE_RESULT_SCOPE')
    tested=result['native_tests']
    require(tested.get('passed') is True and type(tested.get('tests_run')) is int
        and type(reg.get('native_test_count')) is int and reg['native_test_count']>0
        and tested['tests_run']==reg['native_test_count']
        and all(type(tested.get(key)) is int and tested[key]==0 for key in ('skipped','failures','errors')),
        'F2_RELEASE_ALL_MATCHING_NATIVE_TESTS_ZERO_SKIP')
    measured=result['charged_resources']
    require(type(measured['cpu_seconds_charged']) in (int,float)
        and math.isfinite(measured['cpu_seconds_charged']) and 0<measured['cpu_seconds_charged']<stage.CAPS['cpu_seconds']-60
        and all(type(measured[key]) is int and 0<=measured[key]<=stage.CAPS[key]
            for key in ('temp_bytes','output_bytes')), 'F2_RELEASE_WORKER_EXACT_FINITE_COSTS')
    require(type(measured['read_bytes_charged']) is int
        and 0<measured['read_bytes_charged']<=stage.CAPS['read_bytes'],'F2_RELEASE_ALL_SOURCE_READ_DECODE_COSTS')
    original=result['original']['original'];candidate=result['original']['candidate']
    require(all(type(original.get(key)) is int and original[key]==value for key,value in ORIGINAL.items())
        and all(original.get(key) is True for key in ('current_events_reconciled',
            'global_current_cardinality_verified','global_revision_table_empty','requested_window_grid_counting_enabled'))
        and original['global_counts']==dict(windows=1159,pages=115811,current_events=34593470,
            pending=3,revisions=0,capture_scopes=0)
        and candidate['windows']==289 and candidate['rows']==12349668 and candidate['series']==4
        and result['original']['status']=='PRIVATE_MINUTE_CANDIDATE_ORIGINAL_AUDIT_NOT_RELEASE'
        and result['original']['pending_series_retained'],
        'F2_RELEASE_ORIGINAL_GLOBAL_AND_ONLY_289_COMPLETE_WINDOWS')
    queries=result['private_queries']
    require(isinstance(queries,list) and len(queries)==289
        and len({value['binding'] for value in queries})==289
        and {value['symbol'] for value in queries}==stage.q.CORE
        and sum(value['count'] for value in queries)==12349668
        and all(value['private_query_pass'] is True and value['installed_reader_tested'] is False
            and type(value['count']) is int and value['count']>0 for value in queries),
        'F2_RELEASE_ALL_WHOLE_WINDOW_NATIVE_COUNTS_AND_CURSOR_QUERIES')
    union=result['old_preserving_public_layout'];series=union['series']
    require(union['status']=='F2_PRIVATE_PUBLIC_LAYOUT_OLD_PRESERVING_CANDIDATE_NOT_RELEASE'
        and union['old_products_preserved']==5 and union['old_rows_preserved']==273600
        and union['old_reference']==reg['old_ohlcv_reference']
        and union['old_public_overlap_checked'] is True and union['consumer_released'] is False
        and isinstance(series,list) and len(series)==5 and {value['symbol'] for value in series}==set(CORE5)
        and sum(value['prior']['old_rows'] for value in series)==273600
        and all(value['prior']['old_rows']==value['prior']['overlap_rows']+value['prior']['retained_old_rows']
            and value['prior']['old_product_preserved'] is True
            and value['prior']['economic_causal_fields_exact'] is True for value in series)
        and sum(value['rows'] for value in series)==12349668+sum(value['prior']['retained_old_rows'] for value in series),
        'F2_RELEASE_ALL_PRIOR_PRODUCTS_ROWS_AND_EXACT_OVERLAP_PRESERVED')
    return dict(status='F2_SETTLED_SOURCE_AND_PRIVATE_CANONICAL_REQUIRE_PUBLISHED_READER_AND_USERS',
        original_minute_rows=34593470,new_complete_window_rows=12349668,new_complete_windows=289,
        old_public_rows_preserved=273600,public_rows=sum(value['rows'] for value in series),
        pending_source_rows_retained=3,source_history_complete=False,consumer_released=False)


def freeze_reader(storage,previous,*,guard,charge):
    """Exact EXISTING venue artifact; no non-book additive-manifest shortcut.

    The old generic helper constructs a new non-book entry as validation; that
    is invalid after A1 has already published it. Audit this existing reference
    directly instead. No wheel rebuild/copy/install is needed for F2 semantics.
    """
    entry=next(value for value in previous['datasets'] if value['dataset_id']==OHLCV_ID)
    selected=copy.deepcopy(entry['reader_artifact_reference']);relative=Path(selected['path'])
    require(set(selected)=={'path','sha256','version'} and not relative.is_absolute()
        and '..' not in relative.parts and '\\' not in selected['path'], 'F2_RELEASE_EXISTING_ARTIFACT_REFERENCE')
    path=Path(storage)/relative
    archive,pin=artifact.load_zip(path,byte_cap=2*MIB,expanded_cap=8*MIB,guard=guard,
        charge=lambda size:charge('read_bytes',size))
    require(pin==selected['sha256'],'F2_RELEASE_EXISTING_ARTIFACT_SHA')
    with archive:
        pins={info.filename:hashlib.sha256(archive.read(info)).hexdigest()
            for info in archive.infolist() if artifact.reader_module(info.filename)}
    audited=artifact.audit_wheel(path,reader_pins=pins,version=selected['version'],guard=guard,
        charge=lambda size:charge('read_bytes',size))
    return dict(reference=selected,module_sha256=pins,audit=audited,user_environment_changed=False)


def cases(index,*,guard):
    """Five oldest contiguous slices plus ETH tail; SIX bounded real queries."""
    selected=[]
    with closing(sqlite3.connect(Path(index).as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        values=db.execute('SELECT id,instrument,rows FROM series ORDER BY instrument').fetchmany(6)
        require(len(values)==5 and {row[1] for row in values}==set(CORE5),'F2_RELEASE_EXACT_FIVE_CASE_PRODUCTS')
        for sid,symbol,count in values:
            guard();interval=db.execute('SELECT start_ms,end_ms,missing FROM coverage WHERE series_id=? '
                'ORDER BY start_ms LIMIT 1',(sid,)).fetchone()
            require(interval and interval[2]==0,'F2_RELEASE_CASE_IN_COMPLETE_INTERVAL')
            start,end=interval[:2];end=min(end,start+3600000)
            selected.append(dict(symbol=symbol,start_ms=start,end_ms=end,coverage_rows=count,
                expected_rows=(end-start)//60000))
        sid,symbol,count=next(row for row in values if row[1]=='ETH-USDT-SWAP')
        start,end,missing=db.execute('SELECT start_ms,end_ms,missing FROM coverage WHERE series_id=? '
            'ORDER BY end_ms DESC LIMIT 1',(sid,)).fetchone()
        require(missing==0,'F2_RELEASE_COMPLETE_ETH_TAIL_CASE')
        start=max(start,end-3600000)
        selected.append(dict(symbol=symbol,start_ms=start,end_ms=end,coverage_rows=count,
            expected_rows=(end-start)//60000))
    return selected


def verify_index(index,expected,*,guard):
    """Independent bounded metadata conservation, not a payload hash audit."""
    index=Path(index);require(index.is_absolute() and index.resolve()==index,'F2_RELEASE_PHYSICAL_INDEX')
    require(isinstance(expected,list) and len(expected)==5
        and {value['symbol'] for value in expected}==set(CORE5),'F2_RELEASE_EXPECTED_PUBLIC_SERIES')
    by_symbol={value['symbol']:value for value in expected};parts=rows=0
    with closing(sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA trusted_schema=OFF');db.execute('PRAGMA cache_size=-4096')
        db.set_progress_handler(lambda:(guard(),0)[1],10000)
        require(db.execute('PRAGMA integrity_check').fetchall()==[('ok',)]
            and {value[0] for value in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                =={'series','parts','coverage','universe'}
            and db.execute('SELECT count(*) FROM universe').fetchone()==(0,),
            'F2_RELEASE_ONLY_FOUR_PUBLIC_TABLES_NO_PRIVATE_STATE')
        values=db.execute('SELECT * FROM series ORDER BY instrument').fetchmany(6)
        require(len(values)==5 and {value[2] for value in values}==set(CORE5),'F2_RELEASE_EXACT_PUBLIC_INDEX_PRODUCTS')
        for value in values:
            guard();sid,market,symbol,kind,interval,count,first,last,base,quote,expiry,full,disposition=value
            expected=by_symbol[symbol]
            require(market=='SWAP' and kind=='bars' and interval=='1m' and expiry is None
                and base==symbol.split('-')[0] and quote=='USDT' and full==0
                and isinstance(disposition,str) and 'NOT_FULL_HISTORY' in disposition
                and all(type(n) is int for n in (count,first,last))
                and (count,first,last)==(expected['rows'],expected['first_ms'],expected['last_ms']),
                'F2_RELEASE_INDEX_MATCHES_WORKER_SERIES_REPORT')
            previous=None;total=0;low=None;high=None;runs=[]
            for path,digest,size,number,start,end in db.execute('SELECT path,sha,bytes,rows,first_ms,last_ms '
                    'FROM parts WHERE series_id=? ORDER BY first_ms,path',(sid,)):
                guard();relative=Path(path)
                require(type(size) is type(number) is type(start) is type(end) is int
                    and 0<size<=16*MIB and 0<number<=4096 and 0<=start<=end
                    and start%60000==end%60000==0 and number==(end-start)//60000+1
                    and (previous is None or previous<start)
                    and isinstance(digest,str) and len(digest)==64 and all(c in '0123456789abcdef' for c in digest)
                    and path.startswith(PREFIX+'/') and '..' not in relative.parts
                    and '\\' not in path and len(relative.parts)==len(Path(PREFIX).parts)+2
                    and re.fullmatch('part-[0-9]{8}\\.parquet',relative.name) is not None
                    and not any(ord(c)<32 for c in path),
                    'F2_RELEASE_ORDERED_CONTIGUOUS_PUBLIC_PART_METADATA')
                if low is None:low=start
                high=previous=end;total+=number;parts+=1
                require(parts<=100000,'F2_RELEASE_FINITE_PUBLIC_PART_METADATA')
                if runs and runs[-1][1]==start:
                    runs[-1][1]=end+60000;runs[-1][2]+=number;runs[-1][3]+=number
                else:runs.append([start,end+60000,number,number,0])
                require(len(runs)<=4096,'F2_RELEASE_FINITE_PHYSICAL_COVERAGE_RUNS')
            require((total,low,high)==(count,first,last),'F2_RELEASE_ALL_INDEX_PART_ROWS_CONSERVED')
            intervals=db.execute('SELECT start_ms,end_ms,expected,observed,missing FROM coverage '
                'WHERE series_id=? ORDER BY start_ms',(sid,)).fetchmany(4097)
            from collectors.okx.venue_canonical_union import complete_ranges
            complete_ranges(intervals)
            require(intervals and intervals[0][0]==first and intervals[-1][1]==last+60000
                and sum(v[3] for v in intervals)==count
                and [list(value) for value in intervals]==runs,
                'F2_RELEASE_ALL_COVERAGE_ROWS_CONSERVED')
            rows+=count
        require(db.execute('SELECT count(*),count(DISTINCT path) FROM parts').fetchone()==(parts,parts)
            and not db.execute('SELECT 1 FROM coverage WHERE series_id NOT IN (SELECT id FROM series) LIMIT 1').fetchone(),
            'F2_RELEASE_NO_ORPHAN_PUBLIC_METADATA')
    return dict(parts=parts,rows=rows,series=5,status='F2_INDEX_METADATA_CONSERVED_NOT_PAYLOAD_ACCEPTANCE')


def prepare_metadata(storage,shadow,work,reg,result,actual,*,cid,guard,charge,now):
    """Private descriptor/catalogue/manifest ONLY; no acceptance side effect."""
    ready=settled_result(reg,result,actual,cid=cid,now=now)
    storage,shadow,work=map(Path,(storage,shadow,work));guard()
    require(not work.exists() and work.parent.is_dir(),'F2_RELEASE_NEW_PRIVATE_METADATA_WORK')
    manifest=storage/'_primus_metadata/release_manifest.json'
    charge('read_bytes',manifest.stat().st_size)
    require(sha(manifest)==reg['manifest_sha256'],'F2_RELEASE_NO_EXTERNAL_MANIFEST_ADOPTION')
    previous=read_release_manifest(storage);entry=next(value for value in previous['datasets'] if value['dataset_id']==OHLCV_ID)
    require(entry['release_index_reference']==reg['old_ohlcv_reference'],'F2_RELEASE_UNCHANGED_OLD_VENUE_CURRENT')
    reader=freeze_reader(storage,previous,guard=guard,charge=charge)
    require(reader==reg['published_reader'],'F2_RELEASE_FROZEN_PUBLISHED_ARTIFACT_BINDING')
    union=result['old_preserving_public_layout'];index=shadow/union['index']['path']
    charge('read_bytes',index.stat().st_size)
    require(index.resolve()==index and index.stat().st_size==union['index']['bytes']
        and sha(index)==union['index']['sha256'],'F2_RELEASE_EXACT_CLEAN_CANDIDATE_INDEX')
    checked_index=verify_index(index,union['series'],guard=guard)
    require(checked_index['rows']==ready['public_rows'],'F2_RELEASE_PUBLIC_INDEX_EQUALS_SETTLED_RESULT_ROWS')
    work.mkdir(mode=0o700);folder=shadow/PREFIX
    proof=dict(ready,result_sha256=reg['result_sha256'],actual_terminal_sha256=reg['actual_terminal_sha256'],
        registration_sha256=reg['registration_sha256'],source_zip_sha256=reg['source_zip_sha256'],
        original_physical_witness_sha256=result['original']['physical_witness_digest_sha256'],
        overlap_provenance_sha256=union['overlap_provenance_sha256'],published_reader=reader,
        old_costs_reset=False,network_requests=0,raw_deleted=0)
    proof_raw=encoded(proof)+b'\n';exclusive_bytes(folder/'qualification.json',proof_raw)
    previous_release=storage/reg['old_ohlcv_reference']['path']
    charge('read_bytes',previous_release.stat().st_size)
    require(sha(previous_release)==reg['old_ohlcv_reference']['sha256'],'F2_RELEASE_OLD_DESCRIPTOR_HASH')
    inherited=json.loads(previous_release.read_bytes())['quality']
    descriptor=dict(contract=CONTRACT,dataset_id=OHLCV_ID,status='ACCEPTED_PUBLIC_VENUE_SNAPSHOT',
        source_proof_verified=True,consumer_released=True,amount_scale=24,index=union['index'],
        qualification_reference=dict(path=PREFIX+'/qualification.json',sha256=hashlib.sha256(proof_raw).hexdigest()),
        quality=dict(inherited_prior_snapshot_quality=inherited,source_history_complete=False,
            new_scope='ONLY_289_KNOWN_LISTED_COMPLETE_WINDOWS_FOUR_NATIVE_USDT_SWAPS',
            prior_public_products_and_tail_preserved=True,original_unresolved_pending_rows_retained=3,
            unavailable_spot_delivery_and_masked_windows_not_promoted=True,
            economic_causal_overlap_exact=True,native_base_quote_and_contract_units_unchanged=True,
            known_time_basis='MODELED_CLOSED_BAR_NOT_OBSERVED_PUBLICATION',
            cadence='NATIVE_1m_NO_FILL',quantity_policy='NO_CURRENT_CTVAL_CONVERSION',
            rows=ready['public_rows']))
    raw=encoded(descriptor)+b'\n';exclusive_bytes(folder/'release.json',raw)
    ref=dict(path=PREFIX+'/release.json',sha256=hashlib.sha256(raw).hexdigest())
    catalogue=stage_catalog(storage,work/'catalogue',manifest_sha256=reg['manifest_sha256'],
        dataset_id=OHLCV_ID,contract=CONTRACT,expected_current_sha256=reg['old_ohlcv_reference']['sha256'],
        next_reference=ref,guard=guard)
    catalog_raw=(work/'catalogue'/catalogue['path']).read_bytes();charge('read_bytes',len(catalog_raw))
    exclusive_bytes(folder/'snapshots.jsonl',catalog_raw)
    catalog_ref=dict(path=PREFIX+'/snapshots.jsonl',**{key:catalogue[key] for key in ('sha256','bytes','entries','format')})
    proposed=project_advance(previous,dataset_id=OHLCV_ID,contract=CONTRACT,
        expected_current_sha256=reg['old_ohlcv_reference']['sha256'],next_reference=ref,
        catalog_reference=catalog_ref,catalog_evidence=catalogue,
        stamp=dt.datetime.fromtimestamp(now,dt.timezone.utc).isoformat())
    require(next(value['reader_artifact_reference'] for value in proposed['datasets']
        if value['dataset_id']==OHLCV_ID)==reader['reference'],'F2_RELEASE_NO_ENVIRONMENT_OR_ARTIFACT_REPLACEMENT')
    write_release_manifest(shadow,proposed)
    exclusive_bytes(work/'proposed-manifest.json',encoded(proposed))
    plan=cases(index,guard=guard);guard()
    return dict(status='F2_PRIVATE_METADATA_REQUIRES_WHEEL_REGRESSION_ACL_AND_BOTH_USERS',
        ready=ready,index_audit=checked_index,snapshot_reference=ref,catalogue_reference=catalog_ref,catalogue_evidence=catalogue,
        index_sha256=union['index']['sha256'],qualification_sha256=hashlib.sha256(proof_raw).hexdigest(),
        reader=reader,cases=plan,proposed_manifest_sha256=sha(shadow/'_primus_metadata/release_manifest.json'),
        consumer_released=False,user_environment_changed=False,network_requests=0,raw_deleted=0)
