"""Finite F2 native/full-window qualification, NOT bulk or publication.

An independently frozen controller must admit the normal slot, exact image,
profile, stopped source writer, input hashes, source ZIP and finite F lease.
No CLI launch, provider request, old capture retry or automatic source repin.
"""
from contextlib import ExitStack
from dataclasses import asdict
import fcntl
import hashlib
import io
import json
import math
import os
from pathlib import Path
import resource
import signal
import sys
import time
import unittest

from collectors.okx.venue_bars import Instrument,MINUTE,require
from collectors.okx.venue_canonical_batches import MinuteBatches
from collectors.okx.venue_canonical_candidate import Candidate,initialize
from collectors.okx.venue_canonical_writer import write_batch
from collectors.okx.venue_capture_acceptance import planned_requests,retained_windows
from collectors.okx.venue_coverage_handoff import review_retained_coverage
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import read_and_audit_page
from collectors.okx.venue_readonly_inventory import open_inventory
from collectors.okx.venue_window_acceptance import audit_window
from tools.okx_overnight import f_finish_budget as f

GIB,MIB=f.GIB,1024**2
CAPS=dict(cpu_seconds=2000,read_bytes=32*GIB,temp_bytes=256*MIB,
    output_bytes=GIB,worker_wall_seconds=7200)
TESTS=['tests.test_okx_'+name for name in ('finish_f_budget','finish_f_activation',
    'venue_canonical_writer','venue_canonical_writer_native','venue_canonical_candidate',
    'venue_canonical_pipeline','venue_canonical_batches','venue_page_acceptance_codec',
    'venue_coverage_handoff','venue_current_acceptance','venue_window_acceptance',
    'finish_f2_qualification','finish_f2_runtime')]
CORE=frozenset(coin+'-USDT-SWAP' for coin in ('BTC','ETH','BNB','DOGE'))
INPUT_PATHS=frozenset(('/input/plan.json','/input/attempt-3/result.json',
    '/prior/result.json','/prior/windows.jsonl'))


def qualification_plan(plan,capture,audit,reports):
    """Bounded metadata nomination, never proof from an old windows.jsonl.

    Full-window pilots use the largest complete eligible request per native
    product, not a quieter substitute day. All eligible requests/rows are
    counted for the later whole-pipeline fit, not just the sampled four.
    Fresh physical normalization/current/grid proof is still mandatory.
    """
    requests=planned_requests(plan);kept={};candidates={}
    def emit(row):
        binding=row['binding'];kind,request=requests[binding]
        if kind!='minute' or row['status']!='CANONICAL_PREPARATION_REVIEW_ONLY':return
        instrument=Instrument(**request.instrument).validate()
        require(instrument.inst_id in CORE and instrument.listed_ms is not None,
            'F2_QUAL_EXACT_KNOWN_NATIVE_CORE_NO_MASK_REMOVAL')
        kept[binding]=request
        key=(request.end_ms-request.start_ms,binding)
        old=candidates.get(instrument.inst_id)
        if old is None or key>old[0]:candidates[instrument.inst_id]=(key,binding)
    review=review_retained_coverage(plan,capture,audit,reports,emit=emit)
    require(set(candidates)==CORE,'F2_QUAL_ALL_FOUR_ELIGIBLE_NATIVE_PRODUCTS_REQUIRED')
    pilots={binding:kept[binding] for _,binding in sorted(candidates.values())}
    expected=sum((request.end_ms-request.start_ms)//MINUTE for request in kept.values())
    return dict(status='F2_METADATA_NOMINATION_NOT_PHYSICAL_ACCEPTANCE',
        review=review,eligible_windows=len(kept),eligible_rows=expected,
        pilots=pilots,eligible_requests=kept,
        selected_pilot_rows=sum((r.end_ms-r.start_ms)//MINUTE for r in pilots.values()),
        consumer_released=False,data_accepted=False)


def validate_registration(reg,*,now,schema='HMD_OKX_FINISH_F2_QUALIFICATION_V1',caps=CAPS,tests=TESTS,
                          bulk_authorized=False):
    require(isinstance(reg,dict) and reg.get('schema')==schema
        and reg.get('caps')==caps and all(type(n) is int for n in reg['caps'].values())
        and reg.get('tests')==tests
        and reg.get('f_binding')==reg.get('activation_binding')
        and reg.get('f_policy_sha256')==f.policy_sha()
        and reg.get('stage')=='F2' and reg.get('kind')=='WORKER'
        and reg.get('starts_consumed') in (1,2,3)
        and type(reg.get('starts_consumed')) is int
        and type(reg.get('provider_gets')) is int and reg['provider_gets']==0
        and reg.get('consumer_released') is False
        and reg.get('bulk_authorized') is bulk_authorized
        and type(reg.get('worker_started_epoch')) in (int,float)
        and type(reg.get('worker_deadline_epoch')) in (int,float)
        and math.isfinite(reg['worker_started_epoch']) and math.isfinite(reg['worker_deadline_epoch'])
        and f.ACTIVATED<=reg['worker_started_epoch']<=now<reg['worker_deadline_epoch']<=f.DEADLINE
        and reg['worker_deadline_epoch']-reg['worker_started_epoch']<=caps['worker_wall_seconds']
        and reg['worker_deadline_epoch']-now>60,
        'F2_QUAL_EXACT_ACTIVE_REGISTRATION_CLOCK_SCOPE')
    for key in ('f_binding','activation_binding','source_zip_sha256','manifest_sha256',
                'identity_sha256','policy_sha256','f_reservation_token'):
        require(isinstance(reg.get(key),str) and len(reg[key])==64
            and all(c in '0123456789abcdef' for c in reg[key]),'F2_QUAL_EXACT_HASH_BINDINGS')
    require(isinstance(reg.get('source_sha256'),dict) and 1<=len(reg['source_sha256'])<=400
        and isinstance(reg.get('input_sha256'),dict) and set(reg['input_sha256'])==INPUT_PATHS
        and all(isinstance(n,str) and len(n)==64 and all(c in '0123456789abcdef' for c in n)
            for n in (*reg['source_sha256'].values(),*reg['input_sha256'].values()))
        and all(isinstance(name,str) and name.endswith('.py') and len(name)<=512
            and not Path(name).is_absolute() and '..' not in Path(name).parts and '\\' not in name
            for name in reg['source_sha256']),'F2_QUAL_FINITE_SOURCE_INPUT_SET')
    pin=reg.get('database_pin',{})
    require(isinstance(pin,dict) and set(pin)=={'identity','sha256'}
        and isinstance(pin['identity'],list) and len(pin['identity'])==5
        and all(type(n) is int and n>=0 for n in pin['identity']) and 0<pin['identity'][2]<=16*GIB
        and isinstance(pin['sha256'],str) and len(pin['sha256'])==64
        and all(c in '0123456789abcdef' for c in pin['sha256']),'F2_QUAL_EXACT_ORIGINAL_DB_PIN')
    return reg


def qualify_windows(root,pin,nomination,candidate,*,guard,charge,witness,progress):
    """Every original page/current locator in each selected WHOLE window.

    This intentionally does NOT label a four-window subset a global-current
    audit. Bulk still runs stream_candidate/original global reconciliation.
    No injected callback can attest the physical kernel/profile or source.
    """
    selected=nomination['pilots'];closed=[];pages=0;writer_cpu=0.;writer_rows=0;digest=hashlib.sha256()
    original_write=candidate.write
    def timed_write(batch,request):
        nonlocal writer_cpu,writer_rows
        before=time.process_time();receipt=original_write(batch,request)
        writer_cpu+=time.process_time()-before;writer_rows+=receipt['rows']
        return receipt
    candidate.write=timed_write
    with open_inventory(root,pin,kind='minute',guard=guard,terminal_guard=guard,charge=charge) as inventory:
        states={state['binding']:(state,request) for state,request in inventory.windows()}
        require(set(selected)<=set(states),'F2_QUAL_NO_MISSING_SELECTED_WINDOW')
        pending_symbols={states[item['binding']][1].instrument['inst_id'] for item in inventory.pending()}
        for binding,request in selected.items():
            state,actual=states[binding]
            require(asdict(request)==asdict(actual) and request.instrument['inst_id'] not in pending_symbols,
                'F2_QUAL_EXACT_REQUEST_NO_PENDING_NATIVE_SERIES')
            candidate.begin(request);sink=MinuteBatches(request,emit=candidate.add)
            def audit(page,bound):
                nonlocal pages
                proof=read_and_audit_page(root,page,bound,guard=guard,charge=charge,terminal_guard=guard)
                sink.add(page,proof,lookup=lambda times:inventory.current_batch(state,bound,times))
                physical=dict(binding=binding,ordinal=page['ordinal'],physical_files=proof['physical_files'])
                digest.update(encoded(physical)+b'\n')
                witness(physical);pages+=1
                if pages%32==0:progress(dict(pages=pages,windows=len(closed),consumer_released=False))
                return proof
            report=audit_window(state,request,inventory.pages(state,request),audit=audit,
                consume=lambda rows:None,reconcile_grid=True)
            batches=sink.finish(report);candidate.close(report,batches)
            closed.append(dict(binding=binding,symbol=request.instrument['inst_id'],
                pages=report['pages_audited'],rows=batches['emitted_rows'],
                start_ms=request.start_ms,end_ms=request.end_ms))
    summary=candidate.summary()
    require(len(closed)==4 and writer_rows==summary['rows']==nomination['selected_pilot_rows'],
        'F2_QUAL_FOUR_WHOLE_WINDOWS_NATIVE_ROW_CONSERVATION')
    return dict(status='F2_FOUR_PHYSICAL_WHOLE_WINDOWS_NOT_BULK_ACCEPTANCE',windows=closed,
        pages=pages,candidate=summary,writer_process_cpu_seconds=writer_cpu,writer_rows=writer_rows,
        physical_witness_digest_sha256=digest.hexdigest(),
        eligible_windows=nomination['eligible_windows'],eligible_rows=nomination['eligible_rows'],
        original_global_current_cardinality_verified=False,consumer_released=False,data_accepted=False)


def query_windows(root,db,windows,*,guard,charge,scratch):
    """Private DuckDB counts/range/keyset samples, not an installed SDK gate.

    At most four whole windows,64shards/64MiB each,512 returned rows/page,
    512MiB SQL memory/128MiB scratch/two threads/15s per statement. Never
    materialize a full-window DataFrame or coerce Decimal to float.
    """
    import duckdb
    import threading
    from collectors.okx.numeric_archive import sha
    require(isinstance(windows,list) and 0<len(windows)<=4,'F2_QUAL_BOUNDED_QUERY_WINDOWS')
    root,scratch=Path(root),Path(scratch)
    require(root.is_absolute() and root.resolve()==root and scratch.is_absolute()
        and scratch.resolve()==scratch,'F2_QUAL_PHYSICAL_PRIVATE_QUERY_PATHS')
    scratch.mkdir(mode=0o700,parents=True,exist_ok=True);results=[]
    connection=duckdb.connect(':memory:')
    try:
        connection.execute("SET threads=2");connection.execute("SET memory_limit='512MiB'")
        connection.execute("SET max_temp_directory_size='128MiB'")
        connection.execute('SET temp_directory=?',[str(scratch)])
        def query(sql,args):
            guard();before=time.monotonic();timer=threading.Timer(15,connection.interrupt)
            timer.daemon=True;timer.start()
            try:rows=connection.execute(sql,args).fetchall()
            finally:timer.cancel()
            require(time.monotonic()-before<15,'F2_QUAL_FINITE_QUERY_STATEMENT')
            guard();return rows
        for window in windows:
            binding,start,end=window['binding'],window['start_ms'],window['end_ms']
            row=db.execute("SELECT id FROM series WHERE instrument=? AND market='SWAP' "
                "AND kind='bars' AND interval='1m'",(window['symbol'],)).fetchone()
            require(row is not None,'F2_QUAL_QUERY_EXACT_SERIES')
            parts=db.execute('SELECT path,sha,bytes,rows,first_ms,last_ms FROM parts WHERE series_id=? '
                'AND first_ms>=? AND last_ms<? ORDER BY first_ms',(row[0],start,end)).fetchmany(65)
            require(0<len(parts)<=64 and sum(p[2] for p in parts)<=64*MIB
                and sum(p[3] for p in parts)==window['rows']
                and parts[0][4]==start and parts[-1][5]==end-MINUTE,
                'F2_QUAL_QUERY_INDEX_ROW_RANGE_BYTE_CONSERVATION')
            paths=[];signatures={}
            for name,digest,size,_,_,_ in parts:
                relative=Path(name).parts[-2:]
                require(relative[0]==binding,'F2_QUAL_QUERY_BOUND_SHARDS_ONLY')
                path=root.joinpath(*relative);info=path.stat(follow_symlinks=False)
                require(path.resolve()==path and not path.is_symlink() and info.st_size==size
                    and 0<size<=16*MIB,'F2_QUAL_QUERY_MATCHING_PRIVATE_SHARD')
                charge('read_bytes',size);require(sha(path)==digest,'F2_QUAL_QUERY_PHYSICAL_SHA')
                signatures[path]=(info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)
                paths.append(str(path))
            before=time.monotonic();cpu_before=time.process_time();physical=sum(p[2] for p in parts)
            charge('read_bytes',physical)
            counted=query('SELECT count(*),count(DISTINCT time),min(time),max(time) '
                'FROM read_parquet(?) WHERE time>=? AND time<?',[paths,start,end])[0]
            require(counted==(window['rows'],window['rows'],start,end-MINUTE),
                'F2_QUAL_QUERY_NATIVE_GRID_NO_DUPLICATE')
            previous=start-1;page_rows=0
            for _ in range(2):
                charge('read_bytes',physical)
                page=query('SELECT * FROM read_parquet(?) WHERE time>=? AND time<? AND time>? '
                    'ORDER BY time LIMIT 512',[paths,start,end,previous])
                columns=[item[0] for item in connection.description];time_index=columns.index('time')
                stamps=[r[time_index] for r in page]
                require(len(stamps)<=512 and len(encoded(page))<=8*MIB and stamps==sorted(set(stamps))
                    and all(previous<t<end for t in stamps),'F2_QUAL_QUERY_BOUNDED_KEYSET_NO_OVERLAP')
                if stamps:previous=stamps[-1]
                page_rows+=len(stamps)
            require(page_rows==min(1024,window['rows']),'F2_QUAL_QUERY_FIRST_TWO_PAGES_CONSERVATION')
            for path,identity in signatures.items():
                info=path.stat(follow_symlinks=False)
                require(identity==(info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns),
                    'F2_QUAL_QUERY_UNCHANGED_SHARD_IDENTITY')
            results.append(dict(binding=binding,symbol=window['symbol'],count=window['rows'],
                sample_rows=page_rows,wall_seconds=time.monotonic()-before,
                process_cpu_seconds=time.process_time()-cpu_before,
                query_source_bytes_charged=4*physical,private_query_pass=True,installed_reader_tested=False))
    finally:connection.close()
    return results


def inside(registration_pin,*,context=None):
    """Exact frozen, offline2CPU4GiB worker; controller supplies fresh ACK.

    No controller/registration is created by this entrypoint. All output is
    private, including successful actual measurements and generated fixtures.
    """
    from collectors.okx.commissioning_kernel import kernel_facts
    from collectors.okx.core30 import monitor_health
    from collectors.okx.numeric_archive import atomic_json,sha
    from tools.okx_overnight.a1_meter import allocation,cgroup_measurement,process_measurement,own_cgroup,fence
    from tools.okx_overnight.authority import exclusive_json,host_admission
    from tools.okx_overnight.v06_audit_runtime import database_pin,physical_witness,control_json
    from tools.okx_overnight.night_n2_release_data import create_index
    p=sys.modules[__name__] if context is None else context
    caps,tests=p.CAPS,p.TESTS
    phase_caps=CAPS
    out=Path('/out');os.umask(0o077)
    require(sha('/control/worker-registration.json')==registration_pin,'F2_QUAL_PINNED_WORKER_BYTES')
    reg=p.validate_registration(control_json(Path('/control/worker-registration.json').read_bytes()),now=time.time())
    phase_deadline=min(reg['worker_deadline_epoch'],reg['worker_started_epoch']+CAPS['worker_wall_seconds'])
    require(sha('/source.zip')==reg['source_zip_sha256'],'F2_QUAL_PINNED_SOURCE_ZIP')
    for name,expected in reg['source_sha256'].items():
        require(sha(Path('/tmp/source')/name)==expected,'F2_QUAL_FROZEN_SOURCE_MEMBER')
    from tools.okx_overnight.f_finish_f2m_monitor import MonitorPause,EventJournal
    health=MonitorPause(Path('/monitor/discord_monitor.json'),persist=EventJournal(out/'monitor-events'))
    logical=0;last=-float('inf');health_last=-float('inf');latest={};group=own_cgroup();phase='QUALIFICATION'
    def hard_guard(force=False):
        nonlocal last,latest
        require(time.time()<phase_deadline-60 and logical<phase_caps['read_bytes']-MIB,
            'F2_QUAL_FAST_FIXED_CAP')
        if not force and time.monotonic()-last<1:return
        last=time.monotonic();facts=dict(process_measurement(),**cgroup_measurement(),**allocation(out))
        latest=fence(facts,now=time.time(),deadline_epoch=phase_deadline,
            logical_reads=logical,hard_deadline=f.DEADLINE,caps=phase_caps)
        ack=control_json(Path('/control/guard.json').read_bytes())
        require(0<=time.time()-ack['epoch']<=120 and ack['registration_sha256']==registration_pin
            and ack['actual_source_writer_terminal'] is True and ack['actual_a1_terminal'] is True
            and ack['manifest_sha256']==reg['manifest_sha256']
            and sha('/storage/_primus_metadata/release_manifest.json')==reg['manifest_sha256']
            and sha('/identity.json')==reg['identity_sha256'] and sha('/policy.json')==reg['policy_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id']
            and out.stat().st_dev==reg['output_device'],'F2_QUAL_FRESH_ACTUAL_HOST_ACK_AND_PINS')
        host_admission(bulk=out,local='/local-check',headroom=False)
        atomic_json(out/'progress.json',dict(status=getattr(p,'PROGRESS_STATUS','F2_QUAL_PRIVATE_RUNNING'),
            stage=phase,updated_epoch=time.time(),**latest))
    def guard():
        nonlocal health_last
        hard_guard()
        if time.monotonic()-health_last>=1:
            health.wait(hard_guard=lambda:hard_guard(force=True))
            health_last=time.monotonic()
    def charge(kind,size):
        nonlocal logical
        require(kind in {'read_bytes','decode_bytes','output_bytes'} and type(size) is int and size>=0,
            'F2_QUAL_IO_COUNTER')
        if kind!='output_bytes':logical+=size
        guard()
    def abort(*args):raise TimeoutError('F2_QUAL_FINITE_STOP_RETAIN_EVIDENCE')
    for sig in (signal.SIGALRM,signal.SIGXCPU,signal.SIGUSR1,signal.SIGTERM):signal.signal(sig,abort)
    resource.setrlimit(resource.RLIMIT_CPU,(caps['cpu_seconds']-60,caps['cpu_seconds']-30))
    signal.alarm(max(1,int(reg['worker_deadline_epoch']-time.time()-60)))
    try:
        guard();facts=kernel_facts(reg['source_zip_sha256'])
        require(facts['root_readonly'] and facts['uid']==facts['euid']==1000
            and facts['interfaces']==['lo'] and facts['namespaces']['net']!=reg['host_netns']
            and facts['no_new_privileges']=='1'
            and all(facts[key]=='0000000000000000' for key in
                ('capabilities_effective','capabilities_permitted','capabilities_bounding')),
            'F2_QUAL_ACTUAL_OFFLINE_ROOT_UID')
        exclusive_json(out/'kernel.json',dict(facts,registration_sha256=registration_pin))
        until=time.monotonic()+60
        while not Path('/control/profile.json').exists():
            guard();require(time.monotonic()<until,'F2_QUAL_HOST_ACTUAL_PROFILE_ACK');time.sleep(.5)
        ack=control_json(Path('/control/profile.json').read_bytes())
        require(isinstance(ack.get('container_id'),str) and len(ack['container_id'])==64
            and all(c in '0123456789abcdef' for c in ack['container_id'])
            and facts['container_hostname']==ack['container_id'][:12]
            and ack==dict(passed=True,registration_sha256=registration_pin,
                source_zip_sha256=reg['source_zip_sha256'],container_id=ack['container_id']),
            'F2_QUAL_EXACT_PROFILE_ACK')
        before=time.process_time();log=io.StringIO()
        tested=unittest.TextTestRunner(stream=log,verbosity=1).run(
            unittest.defaultTestLoader.loadTestsFromNames(tests))
        require(len(log.getvalue().encode())<=MIB,'F2_QUAL_TEST_LOG_BOUND')
        test_result=dict(passed=tested.wasSuccessful() and not tested.skipped,tests_run=tested.testsRun,
            skipped=len(tested.skipped),failures=len(tested.failures),errors=len(tested.errors),
            process_cpu_seconds=time.process_time()-before,log=log.getvalue())
        exclusive_json(out/'tests.json',test_result)
        require(test_result['passed'] and test_result['tests_run']>0,'F2_QUAL_FRESH_NATIVE_FIXTURES_ZERO_SKIP')
        with ExitStack() as stack:
            for name in ('/heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]):
                handle=stack.enter_context(os.fdopen(os.open(name,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            for path,expected in reg['input_sha256'].items():
                require(sha(path)==expected,'F2_QUAL_EXACT_INPUT_HASH')
            plan=control_json(Path('/input/plan.json').read_bytes())
            capture=control_json(Path('/input/attempt-3/result.json').read_bytes())['capture']
            audit=control_json(Path('/prior/result.json').read_bytes())
            with Path('/prior/windows.jsonl').open('rb') as stream:
                def reports():
                    for _ in range(16040):
                        raw=stream.readline(16385)
                        if not raw:return
                        require(len(raw)<=16384 and raw.endswith(b'\n'),'F2_QUAL_BOUNDED_WINDOW_REPORT')
                        yield control_json(raw)
                    require(False,'F2_QUAL_TOO_MANY_WINDOW_REPORTS')
                nomination=qualification_plan(plan,capture,audit,reports())
            root=Path('/input/capture/minute');expected=reg['database_pin']
            pin=database_pin(root,expected['identity'],guard=guard,charge=charge)
            require(pin==expected,'F2_QUAL_ORIGINAL_DB_HASH_IDENTITY')
            payload=out/'payload';payload.mkdir(mode=0o700)
            for binding in nomination['pilots']:(payload/binding).mkdir(mode=0o700)
            db=create_index(out/'candidate.sqlite');initialize(db)
            stack.callback(db.close)
            candidate=Candidate(db,prefix='crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=F2-qualification',
                write=lambda batch,bound:write_batch(payload,batch,bound,guard=guard,charge=charge),guard=guard)
            with (out/'physical-witnesses.jsonl').open('xb') as stream:
                def witness(value):
                    require(1<=len(value['physical_files'])<=2,'F2_QUAL_ACTUAL_PHYSICAL_PAGE_WITNESS')
                    stream.write(encoded(value)+b'\n')
                result=qualify_windows(root,pin,nomination,candidate,guard=guard,charge=charge,
                    witness=witness,progress=lambda value:guard())
                stream.flush();os.fsync(stream.fileno())
            with (out/'physical-witnesses.jsonl').open('rb') as stream:
                digest=hashlib.sha256();witnesses=0
                for raw in iter(lambda:stream.readline(16385),b''):
                    guard();require(len(raw)<=16384 and raw.endswith(b'\n'),'F2_QUAL_WITNESS_LINE_BOUND')
                    digest.update(raw);witnesses+=1
                    value=control_json(raw)
                    for proof in value['physical_files']:physical_witness(root,proof)
                require(witnesses==result['pages'] and digest.hexdigest()==result['physical_witness_digest_sha256'],
                    'F2_QUAL_FULL_PHYSICAL_WITNESS_STREAM_UNCHANGED')
            require(database_pin(root,pin['identity'],guard=guard,charge=charge)==pin,
                'F2_QUAL_SOURCE_UNCHANGED_AFTER_WHOLE_WINDOWS')
            result['private_queries']=query_windows(payload,db,result['windows'],guard=guard,
                charge=charge,scratch=out/'_scratch/duckdb')
            guard();result['charged_resources']=dict(latest)
            exclusive_json(out/'qualification.json',result)
            if context is not None:
                # Same admitted process/start/whole-packet lease. Qualification
                # remains a bounded substep, not a PASS followed by a new run.
                phase_caps=caps
                phase_deadline=reg['worker_deadline_epoch']
                phase='FULL_ORIGINAL_CANONICAL'
                result=p.after_qualification(reg,root,pin,nomination,result,
                    guard=guard,charge=charge)
            require(sha('/control/worker-registration.json')==registration_pin,
                'F2_QUAL_FINAL_REGISTRATION_UNCHANGED')
            guard();result.update(registration_sha256=registration_pin,charged_resources=latest,
                native_tests={key:test_result[key] for key in ('tests_run','skipped','passed','failures','errors')})
            exclusive_json(out/'result.json',result)
    except BaseException as exc:
        exclusive_json(out/'failure.json',dict(status='F2_QUAL_NOT_ACCEPTED',error_type=type(exc).__name__,
            reason=str(exc)[:240],registration_sha256=registration_pin,charged_resources=latest,
            consumer_released=False,data_accepted=False))
        raise
