"""New explicit F2-R context around unchanged original canonical worker.

No copied globals or receipt projection: original four-window qualification,
all-source audit, no-savings fit, full exact writer/query and readback run.
"""
import sys
from contextlib import closing
import hashlib
from pathlib import Path
from collectors.okx.venue_bars import MINUTE
from collectors.okx.venue_canonical_candidate import Candidate,initialize
from collectors.okx.venue_canonical_pipeline import stream_candidate
from collectors.okx.venue_canonical_writer import write_batch
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import read_and_audit_page
from collectors.okx.venue_readonly_inventory import open_inventory
from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_f2_stage as original
from tools.okx_overnight import f_finish_f2m_runtime as runtime

CAPS=original.CAPS
SCHEMA=original.SCHEMA
PROGRESS_STATUS=original.PROGRESS_STATUS
TESTS=original.TESTS+['tests.test_okx_finish_f2r_budget','tests.test_okx_finish_f2r_meter',
                    'tests.test_okx_finish_f2r_runtime','tests.test_okx_finish_f2r_control',
                    'tests.test_okx_finish_f2m_budget','tests.test_okx_finish_f2m_monitor',
                    'tests.test_okx_finish_f2m_terminal','tests.test_okx_finish_f2m_pipeline',
                    'tests.test_okx_finish_f2m_metadata','tests.test_okx_finish_f2m_probe']
from tools.okx_overnight import f_finish_f2m_qualification as q


def validate_registration(reg,*,now,authority_raw=None):
    q.validate_registration(reg,now=now,schema=SCHEMA,caps=CAPS,tests=TESTS,bulk_authorized=True)
    raw=runtime.a.read('/control/recovery-authority.json') if authority_raw is None else authority_raw
    runtime.recovery_envelope(reg,authority_raw=raw)
    from loaders.okx_snapshot_catalog import reference
    reference(reg.get('old_ohlcv_reference'))
    require(reg.get('publication_preparation_complete') is True
        and reg.get('publication_cpu_reserve')==6000
        and reg.get('controller_cpu_reserve')==2500
        and reg.get('bulk_mode')=='CONDITIONAL_SAME_WORKER_AFTER_NATIVE_FIT',
        'F2R_COMPLETE_PIPELINE_AND_DISTINCT_RESERVES')
    return reg


remaining_fit=original.remaining_fit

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
        and reg['publication_cpu_reserve']==6000 and reg['controller_cpu_reserve']==2500,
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


def inside(pin):
    q.inside(pin,context=sys.modules[__name__])
