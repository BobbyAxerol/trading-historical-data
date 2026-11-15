"""Fresh exact-prefix comparison and optimized full A1 under one fixed grant."""
from contextlib import ExitStack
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
from collectors.okx.nonbook_precision_resume import _review_prefix
from collectors.okx.nonbook_t1 import inventory, require
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight import a1_complete as p, a1_meter as meter, a1_s1_reuse as reuse
from tools.okx_overnight.a1_batched_pipeline import build
from tools.okx_overnight.a1_benchmark import benchmark
from tools.okx_overnight.a1_db_prefix import VerifiedPrefix
from tools.okx_overnight.a1_queries import QueryInterrupts
from tools.okx_overnight.authority import host_admission
from tools.okx_overnight.n01 import PINS
from tools.okx_overnight.n02_worker import PREFIX, native_overlap, lifecycle_audit, reference_probe
from tools.okx_overnight.n204_offline_profile import kernel_facts


def inside(mode):
    require(mode in ('fixture', 'full'), 'COMPLETE_EXACT_WORKER_MODE')
    os.umask(0o027); out = Path('/out')
    reg = json.loads(Path('/registration.json').read_bytes()); pin = sha('/registration.json')
    require(reg['policy'] == p.policy() and sha('/source.zip') == reg['source_zip_sha256'],
        'COMPLETE_FIXED_ACTIVATION_SOURCE')
    require({k: importlib.metadata.version(k) for k in ('duckdb','pyarrow')} ==
        {'duckdb':'1.5.5','pyarrow':'20.0.0'}, 'COMPLETE_PINNED_NATIVE_CODECS')
    require(all(sha(Path('/tmp/source')/name) == digest for name,digest in reg['source_sha256'].items()),
        'COMPLETE_ALL_FROZEN_SOURCE_MEMBERS')
    atomic_json(out/'kernel.json', kernel_facts()); begun = time.monotonic()
    while not (out/'profile.json').exists():
        require(time.monotonic()-begun < 60, 'COMPLETE_PROFILE_HANDSHAKE'); time.sleep(.25)
    profile = json.loads((out/'profile.json').read_bytes())
    require(profile['passed'] and profile['source_zip_sha256'] == reg['source_zip_sha256'],
        'COMPLETE_ACTUAL_PROFILE_BEFORE_WORK')
    stop = threading.Event(); mutex = threading.RLock(); interrupts = QueryInterrupts()
    logical = 0; last = last_alloc = -float('inf'); allocation = {}; stage = mode
    caps = (dict(cpu_seconds=p.FIXTURE_CPU,read_bytes=p.FIXTURE_READ,temp_bytes=p.GIB,
        output_bytes=64*p.MIB) if mode == 'fixture' else p.WORKER_CAPS)
    deadline = min(p.DEADLINE, time.time()+1800) if mode == 'fixture' else p.DEADLINE-900
    def sample(force=False):
        nonlocal last_alloc, allocation
        if force or time.monotonic()-last_alloc >= 30:
            allocation = meter.allocation(out); last_alloc = time.monotonic()
        return dict(**meter.process_measurement(), **meter.cgroup_measurement(), **allocation)
    def guard(force=False):
        nonlocal last
        with mutex:
            interrupts.check()
            if not force and time.monotonic()-last < 2: return
            require(sha('/registration.json') == pin and sha('/manifest.json') == p.MANIFEST
                and sha('/identity.json') == reg['identity_sha256'] and sha('/policy.json') == reg['policy_sha256']
                and out.stat().st_dev == reg['output_device']
                and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == reg['boot_id'],
                'COMPLETE_AUTHORITY_MOUNT_BOOT_PINS')
            require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],
                'COMPLETE_FRESH_MONITOR')
            host_admission(bulk=out,local='/local-check',headroom=False)
            measured = sample()
            used = meter.fence(measured,now=time.time(),deadline_epoch=deadline,
                cpu_debit=0,read_debit=0,logical_reads=logical,hard_deadline=p.DEADLINE,caps=caps)
            atomic_json(out/'progress.json',dict(status='A1_COMPLETE_PRIVATE_RUNNING',stage=stage,
                updated_epoch=time.time(),**used,process_peak_rss_kib=measured['process_peak_rss_kib']))
            last = time.monotonic()
    def charge(count):
        nonlocal logical
        require(type(count) is int and count >= 0, 'COMPLETE_INTEGER_READ_CHARGE')
        with mutex: logical += count
        guard()
    def interrupted(*_):
        interrupts.stop('COMPLETE_SIGNAL_OR_HARD_GUARD'); raise TimeoutError(interrupts.reason)
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGUSR1,signal.SIGXCPU): signal.signal(sig,interrupted)
    signal.alarm(max(1,int(deadline-time.time()-60)))
    resource.setrlimit(resource.RLIMIT_CPU,(int(caps['cpu_seconds']-60),int(caps['cpu_seconds'])))
    def watch():
        while not stop.wait(10):
            try: guard(True)
            except Exception as exc:
                interrupts.stop(str(exc)[:180]); os.kill(os.getpid(),signal.SIGUSR1); return
    failure = result = None; started = time.monotonic()
    try:
        guard(True); threading.Thread(target=watch,daemon=True).start()
        if mode == 'fixture':
            suite = unittest.defaultTestLoader.loadTestsFromNames(p.TESTS)
            tests = unittest.TextTestRunner(verbosity=2).run(suite)
            require(tests.wasSuccessful() and not tests.skipped and tests.testsRun == suite.countTestCases()
                and tests.testsRun >= 60, 'COMPLETE_FRESH_MATCHING_FIXTURES_NO_SKIPS')
            charge(64*p.MIB); result = dict(tests_run=tests.testsRun,failures=0,errors=0,skipped=0)
        else:
            require(sha('/old/bulk/a1/input-inventory.json') == p.INVENTORY_PIN,
                'COMPLETE_EXACT_SOURCE_INVENTORY')
            bound = json.loads(Path('/old/bulk/a1/input-inventory.json').read_bytes())
            original_proof = json.loads(Path('/dr1/out/prefix-proof.json').read_bytes())
            require(sha('/dr1/out/prefix-proof.json') == p.PREFIX_PROOF
                and original_proof['rows'] == p.PREFIX_ROWS, 'COMPLETE_GENUINE_PREFIX_PROOF')
            capture = json.loads(Path('/t1/registration.json').read_bytes())
            require(sha('/t1/registration.json') == PINS['registration.json']
                and sha('/s1/result.json') == PINS['s1/result.json'], 'COMPLETE_CAPTURE_PINS')
            plan,tasks,_,_ = inventory(Path('/s1'),capture['catalog_sha256'])
            require(tasks == capture['tasks'], 'COMPLETE_ALL248_CATALOGUE')
            oldreg = json.loads(Path('/old/n02-a1-registration.json').read_bytes())
            stage = 'ALL248_RAW_LEDGER_PART_HASHES'; guard(True)
            reviewed = _review_prefix(Path('/t1'),plan,
                checkpoint_sha256=oldreg['readiness']['checkpoint_sha256'],
                qualification_sha256=PINS['recovery-r2-qualification.json'],guard=guard,
                expected_files=248,read_cap=caps['read_bytes']-logical,
                checkpoint_name='n01-b2-checkpoint.json',ignore_reused=True)
            charge(reviewed['read_charged_bytes']); atomic_json(out/'source-hash-proof.json',reviewed)
            overlaps = native_overlap(Path('/t1'),capture,
                json.loads(Path('/t1/recovery-r2-qualification.json').read_bytes()),guard=guard,charge=charge)
            life = lifecycle_audit(Path('/s1'),json.loads(Path('/s1/result.json').read_bytes()),guard=guard,charge=charge)
            documents = {name:(Path('/dr2')/name).read_bytes() for name in reuse.RECEIPT_PINS}
            projections,expected,reused = reuse.artifacts(Path('/dr2'),documents,
                reg['dr2_actual'],guard=guard,charge=charge)
            atomic_json(out/'projection-reuse-proof.json',reused)
            stage = 'FRESH_EXACT_PREFIX_THEN_OPTIMIZED_FORWARD'; guard(True)
            def fitted(proof):
                nonlocal stage
                require(all(proof[k] == original_proof[k] for k in
                    ('rows','source_groups','input_inventory_sha256','exact_stream_sha256'))
                    and [(v['name'],v['bytes'],v['sha256']) for v in proof['originals']] ==
                        [(v['name'],v['bytes'],v['sha256']) for v in original_proof['originals']],
                    'COMPLETE_FRESH_ALL_ROW_PREFIX_SAME_ORIGINALS_AND_DIGEST')
                measured = sample(True)
                # Retain the FULL modeled ingestion cost, even after prefix
                # comparison; no measured normalization savings are assumed.
                names = (*p.cost.STAGES,'unprofiled_overhead','six_s1_projections_revalidation',
                    'full_density_spill_uncertainty','six_query_benchmark_reference')
                remaining = sum(reg['model']['stages'][k]['cpu_seconds'] for k in names)
                remaining_wall = sum(reg['model']['stages'][k]['wall_seconds'] for k in names)
                consumed = max(measured['process_tree_cpu_seconds'],measured['cgroup_cpu_seconds'])
                require(consumed+remaining < caps['cpu_seconds']-60
                    and time.time()+remaining_wall < deadline-60, 'COMPLETE_MEASURED_PREFIX_REMAINING_FIT')
                atomic_json(out/'prefix-fit.json',dict(status='COMPLETE_CONSERVATIVE_FULL_PROCESSING_FIT',
                    consumed_cpu=consumed,remaining_cpu=remaining,remaining_wall=remaining_wall,
                    no_prefix_normalization_savings=True))
                stage = 'FORWARD_RECONCILIATION'; guard(True)
            recovery = VerifiedPrefix(Path('/old/bulk/a1/shadow/_scratch/reconciliation.duckdb'),
                input_pin=p.INVENTORY_PIN,proof_path=out/'prefix-proof.json',guard=guard,
                charge=charge,fit=fitted,copy_limit=16*p.GIB)
            measured = sample(True)
            accepted = build([*bound['artifacts'],*projections],out/'shadow',prefix=PREFIX,
                guard=guard,prepared_exact=True,expected=expected,interrupts=interrupts,recovery=recovery,
                max_rows=p.ROWS,max_parts=2*bound['parquet_parts']+6*8192,
                read_cap=int(caps['read_bytes']-max(logical,measured['process_io']['rchar'])),
                temp_cap=caps['temp_bytes'],payload_cap=caps['output_bytes']-64*p.MIB)
            charge(accepted['read_charged_bytes'])
            require(accepted['source_rows'] == p.ROWS and accepted['gap_buckets'] == 0
                and accepted['expected_intervals_complete'], 'COMPLETE_FULL_ACCEPTANCE')
            stage = 'SIX_FULL_DENSITY_QUERIES'; spill = out/'_scratch'; spill.mkdir()
            candidate = out/'shadow'/PREFIX/'candidate.json'; candidate_pin = sha(candidate)
            bench = benchmark(out/'shadow',PREFIX+'/candidate.json',candidate_pin,scratch=spill,
                guard=guard,charge=charge,interrupts=interrupts)
            reference = reference_probe(Path('/storage'),guard=guard,charge=charge)
            result = dict(acceptance=accepted,benchmark=bench,existing_reference=reference,
                lifecycle=life,native_overlaps=overlaps,candidate_relative='shadow/'+PREFIX+'/candidate.json',
                candidate_sha256=candidate_pin,source_proof_verified=True,
                all248_raw_ledger_part_hashes_verified=True,prefix_proof_sha256=sha(out/'prefix-proof.json'),
                consumer_released=False,network_requests=0,raw_deleted=0)
        stage = 'COMPLETE'; guard(True)
    except Exception as exc:
        failure = dict(type=type(exc).__name__,reason=interrupts.reason or str(exc)[:240],stage=stage)
    finally:
        stop.set(); signal.alarm(0); measured = sample(True)
        terminal = dict(status='A1_COMPLETE_STOP_RETAINED' if failure else
            ('A1_COMPLETE_FIXTURES_PASS' if mode == 'fixture' else 'A1_COMPLETE_ACCEPTANCE_BENCHMARK_PASS'),
            failure=failure,result=result,observed_resources=measured,logical_read_bytes=logical,
            cpu_seconds_charged=max(measured['process_tree_cpu_seconds'],measured['cgroup_cpu_seconds']),
            read_bytes_charged=max(logical,measured['process_io']['rchar']),finished_epoch=time.time(),
            wall_seconds=time.monotonic()-started,source_zip_sha256=reg['source_zip_sha256'],
            old_costs=p.PRIOR,consumer_released=False,raw_deleted=0,network_requests=0)
        atomic_json(out/'terminal.json',terminal)
        print(json.dumps(dict(status=terminal['status'],failure=failure)),flush=True)
    if failure: raise SystemExit(1)
