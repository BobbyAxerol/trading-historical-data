"""ONE DR1 offline worker: fixtures, scratch-only proof, conditional acceptance."""
from contextlib import ExitStack
import fcntl
import importlib.metadata
import json
import math
import os
from pathlib import Path
import resource
import signal
import threading
import time
import unittest

from collectors.okx.core30 import monitor_health
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_snapshot import project_snapshot
from collectors.okx.nonbook_input import measurement_key
from collectors.okx.nonbook_precision_resume import _review_prefix
from collectors.okx.nonbook_t1 import inventory,require
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.supplement_plan import supplement_plan
from tools.okx_overnight import a1_dr1 as d,a1_meter as meter,a1_full as old
from tools.okx_overnight.a1_db_prefix import VerifiedPrefix
from tools.okx_overnight.a1_pipeline import build
from tools.okx_overnight.a1_benchmark import benchmark
from tools.okx_overnight.a1_queries import QueryInterrupts
from tools.okx_overnight.n01 import PINS
from tools.okx_overnight.n02_worker import native_overlap,lifecycle_audit,reference_probe,PREFIX
from tools.okx_overnight.n204_offline_profile import kernel_facts


def inside():
    os.umask(0o027);out=Path('/out');reg=json.loads(Path('/registration.json').read_bytes())
    reg_pin=sha('/registration.json');activation=json.loads(Path('/activation.json').read_bytes())
    require(reg['packet']==activation['packet']==d.PACKET and reg['owner_reply']==d.OWNER_REPLY
        and reg['caps']==d.CAPS and reg['deadline_epoch']==d.DEADLINE
        and reg['max_starts']==1 and reg['old_read_terminal_tail']=='UNKNOWN_NOT_REFUNDED'
        and sha('/activation.json')==reg['activation_sha256'],'DR1_EXACT_APPROVED_REGISTRATION')
    for name,pin in reg['source_sha256'].items():
        require(sha(Path('/tmp/source')/name)==pin,'DR1_FROZEN_SOURCE_MEMBER')
    require(sha('/source.zip')==reg['source_zip_sha256'],'DR1_FROZEN_ZIP')
    require({n:importlib.metadata.version(n) for n in ('duckdb','pyarrow')}
        =={'duckdb':'1.5.5','pyarrow':'20.0.0'},'DR1_SAME_PINNED_CODECS')
    atomic_json(out/'kernel.json',kernel_facts())
    # Actual Docker+kernel+exact mount qualification by controller, before IO.
    begun=time.monotonic()
    while not (out/'profile-qualification.json').exists():
        require(time.monotonic()-begun<60,'DR1_HOST_PROFILE_HANDSHAKE');time.sleep(.25)
    qualified=json.loads((out/'profile-qualification.json').read_bytes())
    require(qualified['source_zip_sha256']==reg['source_zip_sha256'] and qualified['passed'] is True,
        'DR1_ACTUAL_PROFILE_BEFORE_FIXTURES')
    end=threading.Event();mutex=threading.RLock();interrupts=QueryInterrupts()
    logical=0;stage='MATCHING_CODEC_FIXTURES';last=-float('inf');last_alloc=-float('inf')
    stage_begun=time.monotonic();stage_cpu=0
    alloc={};latest={};read_floor=reg['read_bytes_debit'];cpu_floor=reg['cpu_seconds_debit']
    resource.setrlimit(resource.RLIMIT_CPU,(math.floor(110000-cpu_floor-60),math.ceil(110000-cpu_floor)))
    def fixed():
        require(sha('/registration.json')==reg_pin and sha('/manifest.json')==old.MANIFEST
            and sha('/identity.json')==reg['identity_sha256'] and sha('/policy.json')==reg['policy_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==old.n.BOOT
            and out.stat().st_dev==reg['output_device'],'DR1_FIXED_AUTHORITY_VOLUME')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],
            'DR1_MONITOR_UNHEALTHY_STOP')
        old.old.host_admission(bulk=out,local='/local-check',headroom=False)
    def sample(force=False):
        nonlocal alloc,last_alloc
        if force or time.monotonic()-last_alloc>=30:
            alloc=meter.allocation(out);last_alloc=time.monotonic()
        return dict(**meter.process_measurement(),**meter.cgroup_measurement(),
            temp_bytes=alloc['temp_bytes']+reg['retained_temp_bytes_debit'],
            output_bytes=alloc['output_bytes']+reg['metadata_output_bytes_debit'])
    def guard(force=False):
        nonlocal latest,last
        with mutex:
            interrupts.check()
            if not force and time.monotonic()-last<2:return
            fixed();measured=sample()
            if stage=='MATCHING_CODEC_FIXTURES':
                require(time.monotonic()-stage_begun<300 and measured['cgroup_cpu_seconds']-stage_cpu<300,
                    'DR1_STARTUP_FIXTURE_HARD_CAP')
            if stage=='FRESH16_SELECTOR_MEASUREMENT':
                require(time.monotonic()-stage_begun<600 and measured['cgroup_cpu_seconds']-stage_cpu<600,
                    'DR1_PILOT_HARD_CAP')
            latest=meter.fence(measured,now=time.time(),deadline_epoch=d.DEADLINE,
                cpu_debit=cpu_floor,read_debit=read_floor,logical_reads=logical,
                hard_deadline=d.DEADLINE,caps=d.CAPS)
            atomic_json(out/'progress.json',dict(status='DR1_RUNNING_PRIVATE',stage=stage,
                **latest,process_peak_rss_kib=measured['process_peak_rss_kib'],
                updated_epoch=time.time(),deadline_epoch=d.DEADLINE))
            last=time.monotonic()
    def charge(count):
        nonlocal logical
        require(type(count) is int and count>=0,'DR1_FINITE_READ_CHARGE')
        with mutex:logical+=count
        guard()
    def stop(*_):
        interrupts.stop('DR1_SIGNAL_OR_HARD_GUARD');raise TimeoutError(interrupts.reason)
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU,signal.SIGUSR1):signal.signal(sig,stop)
    signal.alarm(max(1,int(d.DEADLINE-time.time()-60)))
    def watch():
        while not end.wait(10):
            try:guard(True)
            except Exception as exc:
                interrupts.stop(str(exc)[:180]);os.kill(os.getpid(),signal.SIGUSR1);return
    failure=None;report=None;started=time.monotonic()
    try:
        with ExitStack() as stack:
            for path in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]):
                handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(True);threading.Thread(target=watch,daemon=True).start()
            cpu_before=meter.cgroup_measurement()['cgroup_cpu_seconds'];fixture_start=time.monotonic()
            result=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames(d.TESTS))
            require(result.wasSuccessful() and not result.skipped and result.testsRun>=117,
                'DR1_MATCHING_CODEC_FIXTURES_ALL_PASS_ZERO_SKIP')
            require(time.monotonic()-fixture_start<300
                and meter.cgroup_measurement()['cgroup_cpu_seconds']-cpu_before<300,'DR1_STARTUP_FIXTURE_CAP')
            charge(64*d.MIB)  # includes bounded fixture subprocess reads
            atomic_json(out/'fixtures.json',dict(passed=True,tests_run=result.testsRun,skipped=0,
                cpu_seconds=meter.cgroup_measurement()['cgroup_cpu_seconds']-cpu_before,
                wall_seconds=time.monotonic()-fixture_start,source_zip_sha256=reg['source_zip_sha256']))
            stage='PINNED_RETAINED_INPUTS';guard(True)
            require(sha('/old/n02-a1-registration.json')==d.OLD_REGISTRATION
                and sha('/old/bulk/a1/input-inventory.json')==d.OLD_INVENTORY,'DR1_OLD_IMMUTABLE_BINDING')
            bound=json.loads(Path('/old/bulk/a1/input-inventory.json').read_bytes())
            original=json.loads(Path('/t1/registration.json').read_bytes())
            oldreg=json.loads(Path('/old/n02-a1-registration.json').read_bytes())
            require(sha('/t1/registration.json')==PINS['registration.json']
                and sha('/s1/result.json')==PINS['s1/result.json'],'DR1_ORIGINAL_T1_S1_PINS')
            plan,tasks,_,_=inventory(Path('/s1'),original['catalog_sha256'])
            require(tasks==original['tasks'],'DR1_EXACT248_CATALOG')
            # Real fresh eight-group qualification of the new pipeline, no
            # reuse of old fit after semantic source changes.
            stage='FRESH16_SELECTOR_MEASUREMENT';stage_begun=time.monotonic()
            stage_cpu=meter.cgroup_measurement()['cgroup_cpu_seconds']
            samples={};(out/'pilot').mkdir();pilot_start=time.monotonic()
            for ordinal,(group,item) in enumerate(sorted(bound['measurement'].items())):
                guard(True);before=meter.allocation(out);cpu_before=time.process_time()
                measured=build([item['artifact']],out/'pilot'/f'group-{ordinal}',prefix='measurement',
                    guard=guard,interrupts=interrupts,
                    measurement_parts={measurement_key(item['artifact']['report_sha256'],p) for p in item['parts']},
                    read_cap=4*d.GIB,temp_cap=512*d.MIB,payload_cap=256*d.MIB,index_cap=4*d.MIB,
                    max_rows=65536,max_parts=65536)
                charge(measured['read_charged_bytes']);after=meter.allocation(out)
                samples[group]=dict(rows=measured['source_rows'],parts=measured['source_parts'],
                    cpu_seconds=time.process_time()-cpu_before,read_bytes=measured['read_charged_bytes'],
                    **{key:measured[key] for key in ('ingest_cpu_seconds','finalize_cpu_seconds',
                        'ingest_read_bytes','finalize_read_bytes')},
                    temp_bytes=max(1,after['temp_bytes']-before['temp_bytes']),
                    output_bytes=max(1,after['output_bytes']-before['output_bytes']))
                require(time.monotonic()-pilot_start<600,'DR1_FRESH_PILOT_WALL')
            atomic_json(out/'measurement.json',dict(groups=samples,selection_parts=bound['measurement_parts'],
                selection_rows=bound['measurement_rows'],source_accepted=False))
            stage='ALL248_RAW_LEDGER_PART_HASHES';guard(True)
            reviewed=_review_prefix(Path('/t1'),plan,checkpoint_sha256=oldreg['readiness']['checkpoint_sha256'],
                qualification_sha256=PINS['recovery-r2-qualification.json'],guard=guard,expected_files=248,
                read_cap=d.CAPS['read_bytes']-read_floor-logical,
                checkpoint_name='n01-b2-checkpoint.json',ignore_reused=True)
            charge(reviewed['read_charged_bytes'])
            atomic_json(out/'source-hash-proof.json',reviewed)
            overlaps=native_overlap(Path('/t1'),original,
                json.loads(Path('/t1/recovery-r2-qualification.json').read_bytes()),guard=guard,charge=charge)
            life=lifecycle_audit(Path('/s1'),json.loads(Path('/s1/result.json').read_bytes()),guard=guard,charge=charge)
            artifacts=list(bound['artifacts']);expected=[];(out/'api').mkdir()
            for item in supplement_plan()['histories']:
                request=HistoryRequest(**item['request'])
                # Re-prove six small fixed API projections against pinned S1
                # journal/raw source, not an unpinned orphan candidate receipt.
                # All original T1 parts and original retained DB stay intact.
                location=out/'api'/item['name']
                projected=project_snapshot(Path('/s1/history'),location,request,guard=guard,
                    read_cap=2*d.GIB,output_cap=512*d.MIB)
                charge(projected['read_charged_bytes']);receipt=location/'candidate.json'
                require(projected['rows']==item['expected_closed_minutes']==43201,'DR1_S1_PROVED_ROWS')
                artifacts.append(dict(root=str(location),report_sha256=sha(receipt)))
                expected.append(dict(kind=request.kind,instrument=request.identity,bar='1m',
                    start_ms=request.start_ms,end_ms=request.end_ms))
            stage='SCRATCH_COPY_AND_EXACT_PREFIX_PROOF';guard(True)
            def fit(proof):
                nonlocal stage
                stage='PREFIX_PROVED_REMAINING_FIT';guard(True);current=sample(True)
                fitted=d.remaining_fit(samples,bound['groups'],prefix_rows=proof['rows'],
                    already_cpu=cpu_floor+max(current['cgroup_cpu_seconds'],current['process_tree_cpu_seconds']),
                    already_reads=read_floor+max(logical,current['process_io']['rchar']),allocated=current,
                    artifacts=bound['artifacts'])
                atomic_json(out/'remaining-fit.json',fitted)
                require(not fitted['blocking_resources'],'DR1_MEASURED_REMAINING_FIT_STOP')
                stage='CONDITIONAL_FORWARD_RECONCILIATION';guard(True)
            recovery=VerifiedPrefix(Path('/old/bulk/a1/shadow/_scratch/reconciliation.duckdb'),
                input_pin=d.OLD_INVENTORY,proof_path=out/'prefix-proof.json',guard=guard,charge=charge,
                fit=fit,copy_limit=16*d.GIB)
            before=sample(True)
            accepted=build(artifacts,out/'shadow',prefix=PREFIX,guard=guard,expected=expected,
                interrupts=interrupts,recovery=recovery,max_rows=145113167,
                max_parts=2*bound['parquet_parts']+6*8192,
                read_cap=d.CAPS['read_bytes']-read_floor-max(logical,before['process_io']['rchar']),
                temp_cap=d.CAPS['temp_bytes']-before['temp_bytes']-256*d.MIB,
                payload_cap=d.CAPS['output_bytes']-before['output_bytes']-8*d.MIB)
            charge(accepted['read_charged_bytes'])
            require(accepted['source_rows']==145113167 and accepted['gap_buckets']==0
                and accepted['expected_intervals_complete'],'DR1_FULL_ACCEPTANCE_ALL_ROWS_COVERAGE')
            stage='BOUNDED_BENCHMARK';spill=out/'_scratch';spill.mkdir()
            candidate=out/'shadow'/PREFIX/'candidate.json';pin=sha(candidate)
            bench=benchmark(out/'shadow',PREFIX+'/candidate.json',pin,scratch=spill,
                guard=guard,charge=charge,interrupts=interrupts)
            reference=reference_probe(Path('/storage'),guard=guard,charge=charge)
            stage='COMPLETE';guard(True)
            report=dict(status='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS',acceptance=accepted,benchmark=bench,
                existing_reference=reference,lifecycle=life,native_overlaps=overlaps,
                candidate_relative='shadow/'+PREFIX+'/candidate.json',candidate_sha256=pin,
                source_proof_verified=True,all248_raw_ledger_part_hashes_verified=True,
                prefix_proof_sha256=sha(out/'prefix-proof.json'),consumer_released=False,
                network_requests=0,raw_deleted=0,old_read_terminal_tail='UNKNOWN_NOT_REFUNDED')
    except Exception as exc:
        failure=dict(type=type(exc).__name__,reason=interrupts.reason or str(exc)[:240],stage=stage)
    finally:
        end.set();signal.alarm(0)
        # Terminal resource evidence is sampled AFTER unwinding SQL/fixtures.
        measured=sample(True)
        terminal=dict(status='DR1_STOP_RETAINED_NO_RETRY' if failure else report['status'],failure=failure,
            result=report,observed_resources=measured,logical_read_bytes=logical,
            cpu_seconds_charged=cpu_floor+max(measured['cgroup_cpu_seconds'],measured['process_tree_cpu_seconds']),
            read_bytes_charged=read_floor+max(logical,measured['process_io']['rchar']),
            finished_epoch=time.time(),wall_seconds=time.monotonic()-started,
            old_read_terminal_tail='UNKNOWN_NOT_REFUNDED',consumer_released=False,raw_deleted=0)
        atomic_json(out/'terminal.json',terminal)
        print(json.dumps(dict(status=terminal['status'],failure=failure)),flush=True)
    if failure:raise SystemExit(1)
