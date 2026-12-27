"""Single F2 worker: bounded qualification -> fit -> ORIGINAL full audit.

One native process/finite lease/start, not a successful probe plus another
worker. Canonical complete-window subset stays private until original-public
overlap/index/installed-reader/user/CAS gates in the controller also pass.
No transport, launch, source writer, manifest change or actual-grant on import.
"""
from contextlib import closing
import hashlib
import math
from pathlib import Path
import sys

from collectors.okx.venue_bars import MINUTE,require
from collectors.okx.venue_canonical_candidate import Candidate,initialize
from collectors.okx.venue_canonical_pipeline import stream_candidate
from collectors.okx.venue_canonical_writer import write_batch
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import read_and_audit_page
from collectors.okx.venue_readonly_inventory import open_inventory
from tools.okx_overnight import f_finish_f2_qualification as q

CAPS=dict(cpu_seconds=50000,read_bytes=700*q.GIB,temp_bytes=32*q.GIB,
    output_bytes=48*q.GIB,worker_wall_seconds=24*3600)
TESTS=[*q.TESTS,'tests.test_okx_finish_f2_stage','tests.test_okx_finish_f2_admission',
    'tests.test_okx_finish_direction_a',
    'tests.test_okx_venue_canonical_union','tests.test_okx_finish_f2_union',
    'tests.test_okx_finish_f2_union_native','tests.test_okx_finish_f2_release',
    'tests.test_okx_finish_f2_probe','tests.test_okx_finish_f2_package',
    'tests.test_okx_finish_f2_package_native','tests.test_okx_finish_f2_publish',
    'tests.test_okx_finish_f2_control']
SCHEMA='HMD_OKX_FINISH_F2_SINGLE_WORKER_V1'
PROGRESS_STATUS='F2_SINGLE_WORKER_ORIGINAL_CANONICAL_PRIVATE_RUNNING'


def validate_registration(reg,*,now):
    value=q.validate_registration(reg,now=now,schema=SCHEMA,caps=CAPS,tests=TESTS,bulk_authorized=True)
    from loaders.okx_snapshot_catalog import reference
    reference(value.get('old_ohlcv_reference'))
    require(value.get('publication_preparation_complete') is True
        and value.get('publication_cpu_reserve')==6000 and type(value['publication_cpu_reserve']) is int
        and value.get('controller_cpu_reserve')==600 and type(value['controller_cpu_reserve']) is int
        and value.get('bulk_mode')=='CONDITIONAL_SAME_WORKER_AFTER_NATIVE_FIT',
        'F2_STAGE_FROZEN_WHOLE_PIPELINE_REGISTRATION')
    return value


def remaining_fit(qualification,old_audit,*,pilot_bytes):
    """Whole ORIGINAL audit + scaled native write/query + explicit reserves.

    Existing original cost is charged historical evidence, NOT a fresh credit.
    Use twice that WHOLE scan to allow extra current lookups in the new path,
    then retain the separate2x uncertainty margin on the remaining pipeline.
    Publication/controller are separately reserved before native admission.
    """
    require(qualification.get('status')=='F2_FOUR_PHYSICAL_WHOLE_WINDOWS_NOT_BULK_ACCEPTANCE'
        and old_audit.get('status')=='V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE'
        and type(pilot_bytes) is int and pilot_bytes>0,'F2_STAGE_GENUINE_QUALIFICATION_AND_OLD_BASELINE')
    measured=qualification['charged_resources'];old=old_audit['charged_resources']
    count=qualification['writer_rows'];total=qualification['eligible_rows']
    queries=qualification['private_queries'];windows=qualification['eligible_windows']
    values=[measured['cpu_seconds_charged'],old['cpu_seconds_charged'],
        qualification['writer_process_cpu_seconds'],*[query['process_cpu_seconds'] for query in queries]]
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0 for n in values)
        and qualification['writer_process_cpu_seconds']>0 and old['cpu_seconds_charged']>0
        and all(type(measured[key]) is int and measured[key]>=0
            for key in ('read_bytes_charged','output_bytes','temp_bytes'))
        and type(old['read_bytes_charged']) is int and old['read_bytes_charged']>0
        and type(count) is type(total) is type(windows) is int and 0<count<=total and 0<windows<=16039
        and len(queries)==4 and all(query['private_query_pass'] is True for query in queries),
        'F2_STAGE_EXACT_MEASURED_ROWS_NATIVE_QUERY_COSTS')
    require(measured['cpu_seconds_charged']<q.CAPS['cpu_seconds']-60
        and measured['read_bytes_charged']<=q.CAPS['read_bytes']
        and measured['output_bytes']<=q.CAPS['output_bytes']
        and measured['temp_bytes']<=q.CAPS['temp_bytes'],'F2_STAGE_QUALIFICATION_SUBCAP')
    writer=qualification['writer_process_cpu_seconds']*total/count
    query=max(value['process_cpu_seconds'] for value in queries)*windows
    remaining=math.ceil(2*(2*old['cpu_seconds_charged']+writer+query+1500))
    # Old-public preservation is part of THIS worker, not a free finalizer.
    # Fixed prior273600 rows/five products;8GiB covers retained-row rewrite
    # and dual-acquisition evidence. Hardlinks do not duplicate new payload.
    preservation_output=8*q.GIB
    output=math.ceil(2*(pilot_bytes*total/count+measured['output_bytes']+256*q.MIB)+preservation_output)
    reads=math.ceil(measured['read_bytes_charged']+2*(2*old['read_bytes_charged']+4*output))
    cpu=math.ceil(measured['cpu_seconds_charged'])+remaining+60
    require(cpu<=CAPS['cpu_seconds'] and output<=CAPS['output_bytes'] and reads<=CAPS['read_bytes'],
        'F2_STAGE_WHOLE_REMAINING_FIT_WITH_2X_MARGIN')
    return dict(status='F2_PRIVATE_ORIGINAL_CANONICAL_REMAINING_FIT_NOT_RELEASE',
        remaining_cpu_estimate=remaining,worker_total_cpu_estimate=cpu,
        worker_output_estimate=output,worker_read_estimate=reads,uncertainty_multiplier=2,
        full_original_scan_multiplier=2,extra_remaining_cpu_reserve=1500,
        prior_public_preservation_output_reserve=preservation_output,
        publication_controller_reserved_separately=True,source_history_complete=False,consumer_released=False)


def after_qualification(reg,root,pin,nomination,qualification,*,guard,charge):
    from collectors.okx.numeric_archive import sha,atomic_json
    from tools.okx_overnight.authority import exclusive_json
    from tools.okx_overnight.night_n2_release_data import create_index
    from tools.okx_overnight.v06_audit_runtime import database_pin,physical_witness,control_json
    from tools.okx_overnight.f_finish_f2_union import assemble
    out=Path('/out');selected=nomination['eligible_requests']
    old=control_json(Path('/prior/result.json').read_bytes())
    with closing(__import__('sqlite3').connect(out/'candidate.sqlite')) as pilot:
        pilot_bytes=pilot.execute('SELECT sum(bytes) FROM parts').fetchone()[0]
    fit=remaining_fit(qualification,old,pilot_bytes=pilot_bytes)
    exclusive_json(out/'whole-remaining-fit.json',fit)
    require(reg['publication_preparation_complete'] is True
        and reg['publication_cpu_reserve']==6000 and reg['controller_cpu_reserve']==600,
        'F2_STAGE_FULL_PIPELINE_FROZEN_AND_FINALIZATION_RESERVED')
    payload=out/'canonical-payload';payload.mkdir(mode=0o700)
    for binding in selected:(payload/binding).mkdir(mode=0o700)
    with closing(create_index(out/'canonical-candidate.sqlite')) as db:
        initialize(db)
        candidate=Candidate(db,prefix='crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=F2-20261115-v1',
            write=lambda batch,request:write_batch(payload,batch,request,guard=guard,charge=charge),guard=guard)
        with (out/'canonical-physical-witnesses.jsonl').open('xb') as witnesses:
            witness_count=0
            def witness(value):
                nonlocal witness_count
                require(1<=len(value['physical_files'])<=2,'F2_STAGE_ORIGINAL_PHYSICAL_WITNESS_REQUIRED')
                raw=encoded(value)+b'\n';require(len(raw)<=16384,'F2_STAGE_WITNESS_ROW_BOUND')
                witnesses.write(raw);witness_count+=1
            def original(page,request):
                return read_and_audit_page(root,page,request,guard=guard,charge=charge,terminal_guard=guard)
            def progress(value):
                guard()
                emitted=db.execute('SELECT coalesce(sum(rows),0) FROM f_windows').fetchone()[0]
                atomic_json(out/'canonical-progress.json',dict(value,emitted_private_rows=emitted,
                    data_accepted=False,consumer_released=False))
            with open_inventory(root,pin,kind='minute',guard=guard,terminal_guard=guard,charge=charge) as inventory:
                capture=control_json(Path('/input/attempt-3/result.json').read_bytes())['capture']
                quarantined=frozenset(value['symbol'] for value in capture['quarantines'].values()
                    if value['reason'] in {'OKX_PRE_LISTING_ROW','OKX_POST_EXPIRY_ROW'})
                report=stream_candidate(inventory,selected,candidate,quarantined_symbols=quarantined,
                    original=original,witness=witness,progress=progress)
            witnesses.flush();__import__('os').fsync(witnesses.fileno())
        original_report=report['original'];expected=old['journals']['minute']
        require(all(original_report[key]==expected[key] for key in ('windows','pages','selected_source_rows',
            'written_rows','global_counts','unresolved_pending_rows'))
            and witness_count==original_report['pages']
            and report['candidate']['windows']==nomination['eligible_windows']
            and report['candidate']['rows']==nomination['eligible_rows'],
            'F2_STAGE_ORIGINAL_GLOBAL_AND_ELIGIBLE_ROW_CONSERVATION')
        digest=hashlib.sha256();count=0
        with (out/'canonical-physical-witnesses.jsonl').open('rb') as witnesses:
            for raw in iter(lambda:witnesses.readline(16385),b''):
                guard();require(len(raw)<=16384 and raw.endswith(b'\n'),'F2_STAGE_FINAL_WITNESS_BOUND')
                count+=1;digest.update(raw)
                for proof in control_json(raw)['physical_files']:physical_witness(root,proof)
        require(count==witness_count and digest.hexdigest()==report['physical_witness_digest_sha256']
            and database_pin(root,pin['identity'],guard=guard,charge=charge)==pin,
            'F2_STAGE_FINAL_ORIGINAL_SOURCE_AND_WITNESSES_UNCHANGED')
        queries=[]
        for binding,request in selected.items():
            queries.extend(q.query_windows(payload,db,[dict(binding=binding,symbol=request.instrument['inst_id'],
                start_ms=request.start_ms,end_ms=request.end_ms,rows=(request.end_ms-request.start_ms)//MINUTE)],
                guard=guard,charge=charge,scratch=out/'_scratch/canonical-duckdb'))
        require(len(queries)==nomination['eligible_windows'],'F2_STAGE_ALL_COMPLETE_WINDOW_PRIVATE_QUERIES')
        db.commit()
        preserved=assemble(Path('/storage'),reg['old_ohlcv_reference'],payload,db,
            out/'public-layout-shadow',out/'old-public-overlap-provenance.jsonl',guard=guard,charge=charge)
        require(preserved['old_products_preserved']==5 and preserved['old_rows_preserved']==273600,
            'F2_STAGE_ALL_FIVE_OLD_PRODUCTS_AND_273600_ROWS_PRESERVED')
    guard()
    return dict(status='F2_ORIGINAL_COMPLETE_WINDOW_CANONICAL_PRIVATE_NOT_RELEASE',original=report,
        qualification=qualification,remaining_fit=fit,private_queries=queries,
        canonical_index_sha256=sha(out/'canonical-candidate.sqlite'),
        old_preserving_public_layout=preserved,
        original_global_source_checked=True,old_public_overlap_checked=True,
        installed_reader_tested=False,real_user_queries_tested=False,data_accepted=False,consumer_released=False,
        provider_gets=0,raw_deleted=0)


def inside(registration_pin):
    return q.inside(registration_pin,context=sys.modules[__name__])
