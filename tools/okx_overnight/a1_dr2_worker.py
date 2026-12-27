"""One offline DR2: actual fixtures -> authentic prefix reuse -> full audit."""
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
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_snapshot import project_snapshot
from collectors.okx.nonbook_precision_resume import _review_prefix
from collectors.okx.nonbook_t1 import inventory, require
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.supplement_plan import supplement_plan
from tools.okx_overnight import a1_dr2 as d, a1_meter as meter
from tools.okx_overnight.a1_benchmark import benchmark
from tools.okx_overnight.a1_pipeline import build
from tools.okx_overnight.a1_proof_reuse import AuthenticatedPrefix
from tools.okx_overnight.a1_queries import QueryInterrupts
from tools.okx_overnight.a1_resume_fit import fit
from tools.okx_overnight.n01 import PINS
from tools.okx_overnight.n02_worker import PREFIX, native_overlap, lifecycle_audit, reference_probe
from tools.okx_overnight.n204_offline_profile import kernel_facts


def inside(*, context=None):
    d = context or globals()['d']
    os.umask(0o027); out = Path('/out')
    reg = json.loads(Path('/registration.json').read_bytes()); reg_pin = sha('/registration.json')
    activation = json.loads(Path('/activation.json').read_bytes())
    require(reg['packet'] == activation['packet'] == d.PACKET and reg['caps'] == d.CAPS
        and reg['deadline_epoch'] == activation['deadline_epoch'] == d.DEADLINE
        and activation['started_epoch'] == d.STARTED and reg['max_starts'] == 1
        and sha('/activation.json') == reg['activation_sha256']
        and sha('/source.zip') == reg['source_zip_sha256'], 'DR2_EXACT_FROZEN_ACTIVATION')
    require({k: importlib.metadata.version(k) for k in ('duckdb','pyarrow')}
        == {'duckdb':'1.5.5','pyarrow':'20.0.0'}, 'DR2_IDENTICAL_PINNED_CODECS')
    for name, pin in reg['source_sha256'].items():
        require(sha(Path('/tmp/source')/name) == pin, 'DR2_EXACT_SOURCE_MEMBER')
    atomic_json(out/'kernel.json', kernel_facts()); begun = time.monotonic()
    while not (out/'profile.json').exists():
        require(time.monotonic()-begun < 60, 'DR2_PROFILE_HANDSHAKE'); time.sleep(.25)
    profile = json.loads((out/'profile.json').read_bytes())
    require(profile['passed'] is True and profile['source_zip_sha256'] == reg['source_zip_sha256'],
        'DR2_ACTUAL_PROFILE_BEFORE_WORK')
    end = threading.Event(); mutex = threading.RLock(); interrupts = QueryInterrupts()
    logical = 0; last = last_alloc = -float('inf'); allocation = {}; stage = 'MATCHING_FIXTURES'
    cpu_floor = reg['cpu_seconds_debit']; read_floor = reg['read_bytes_debit']
    failure = None; report = None; started = time.monotonic()
    def sample(force=False):
        nonlocal allocation, last_alloc
        if force or time.monotonic()-last_alloc >= 30:
            allocation = meter.allocation(out); last_alloc = time.monotonic()
        return dict(**meter.process_measurement(), **meter.cgroup_measurement(),
            temp_bytes=allocation['temp_bytes']+reg['retained_temp_debit']+64*d.MIB,
            output_bytes=allocation['output_bytes']+reg['retained_output_debit']+d.PREP_OUTPUT)
    def guard(force=False):
        nonlocal last
        with mutex:
            interrupts.check()
            if not force and time.monotonic()-last < 2: return
            require(sha('/registration.json') == reg_pin and sha('/manifest.json') == d.old.old.MANIFEST
                and sha('/identity.json') == reg['identity_sha256'] and sha('/policy.json') == reg['policy_sha256']
                and out.stat().st_dev == reg['output_device']
                and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == d.old.old.n.BOOT,
                'DR2_FIXED_AUTHORITY_VOLUME')
            require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'],
                'DR2_FRESH_MONITOR')
            d.old.old.old.host_admission(bulk=out, local='/local-check', headroom=False)
            measured = sample()
            charged = meter.fence(measured, now=time.time(), deadline_epoch=d.DEADLINE,
                cpu_debit=cpu_floor, read_debit=read_floor, logical_reads=logical,
                hard_deadline=d.DEADLINE, caps=d.CAPS)
            atomic_json(out/'progress.json', dict(status=getattr(d,'PROGRESS_STATUS','DR2_RUNNING_PRIVATE'), stage=stage,
                updated_epoch=time.time(), **charged, process_peak_rss_kib=measured['process_peak_rss_kib']))
            last = time.monotonic()
    def charge(count):
        nonlocal logical
        require(type(count) is int and count >= 0, 'DR2_EXACT_READ_CHARGE')
        with mutex: logical += count
        guard()
    def stop(*_):
        interrupts.stop(getattr(d,'SIGNAL_STOP_REASON','DR2_SIGNAL_OR_HARD_GUARD')); raise TimeoutError(interrupts.reason)
    for sig in (signal.SIGTERM, signal.SIGALRM, signal.SIGXCPU, signal.SIGUSR1): signal.signal(sig, stop)
    signal.alarm(max(1, int(d.DEADLINE-time.time()-60)))
    resource.setrlimit(resource.RLIMIT_CPU,
        (math.floor(d.CAPS['cpu_seconds']-cpu_floor-60), math.ceil(d.CAPS['cpu_seconds']-cpu_floor)))
    def watch():
        while not end.wait(10):
            try: guard(True)
            except Exception as exc:
                interrupts.stop(str(exc)[:180]); os.kill(os.getpid(), signal.SIGUSR1); return
    try:
        guard(True); threading.Thread(target=watch, daemon=True).start()
        suite = unittest.defaultTestLoader.loadTestsFromNames(d.TESTS); count = suite.countTestCases()
        result = unittest.TextTestRunner(verbosity=1).run(suite)
        require(result.wasSuccessful() and not result.skipped and result.testsRun == count and count >= 159,
            'DR2_MATCHING_OFFLINE_FIXTURES_ZERO_SKIPS')
        charge(64*d.MIB)
        atomic_json(out/'fixtures.json', dict(passed=True, tests_run=count, skipped=0,
            source_zip_sha256=reg['source_zip_sha256']))
        stage = 'INPUT_BINDING_AND_INITIAL_FIT'; guard(True)
        require(sha('/old/bulk/a1/input-inventory.json') == d.old.OLD_INVENTORY
            and sha('/old/n02-a1-registration.json') == d.old.OLD_REGISTRATION,
            'DR2_IDENTICAL_INPUT_INVENTORY')
        bound = json.loads(Path('/old/bulk/a1/input-inventory.json').read_bytes())
        prior = json.loads(Path('/dr1/registration.json').read_bytes())
        require(all(prior['source_sha256'][name] == reg['source_sha256'][name] for name in d.SEMANTICS),
            'DR2_UNCHANGED_PROVED_SEMANTICS')
        for name, pin in d.CAL_RECEIPTS.items(): require(sha(Path('/cal')/name) == pin, 'DR2_CAL_EVIDENCE_PIN')
        samples = json.loads(Path('/cal/out/measurements.json').read_bytes())
        db_sizes = {k: v['bytes'] for k, v in activation['retained']['database_stats'].items()}
        for i, key in enumerate(sorted(samples)):
            st = (Path('/cal')/f'out/pilot/group-{i}/_scratch/reconciliation.duckdb').stat()
            require([st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns]
                == activation['retained']['database_stats'][key]['signature'], 'DR2_CAL_DATABASE_STAT_PIN')
        def fitted(prefix=0, proof_done=False):
            current = sample(True)
            fit_call = getattr(d, 'remaining_fit', fit)
            extra = dict(normalization=activation['retained']['normalization'],
                pending_prefix_rows=0 if proof_done else 27876073) if hasattr(d,'remaining_fit') else {}
            value = fit_call(bound, samples, db_sizes,
                already_cpu=cpu_floor+max(current['process_tree_cpu_seconds'], current['cgroup_cpu_seconds']),
                already_reads=d.PREP_READ+max(logical, current['process_io']['rchar']),
                allocated=current, clone_bytes=0 if proof_done else activation['clone_bytes'],
                verification_reads=0 if proof_done else activation['verification_reads'],
                controller_read_reserve=d.CONTROL_READ, pipeline_temp_cap=d.PIPELINE_TEMP_CAP,
                caps=d.CAPS, prefix_rows=prefix, **extra)
            atomic_json(out/('prefix-fit.json' if prefix else 'initial-fit.json'), value)
            require(not value['blocking_resources'], 'DR2_ACTUAL_REMAINING_FIT_STOP')
        fitted()
        original = json.loads(Path('/t1/registration.json').read_bytes())
        require(sha('/t1/registration.json') == PINS['registration.json']
            and sha('/s1/result.json') == PINS['s1/result.json'], 'DR2_ORIGINAL_CAPTURE_PINS')
        plan, tasks, _, _ = inventory(Path('/s1'), original['catalog_sha256'])
        require(tasks == original['tasks'], 'DR2_EXACT248_CATALOG')
        oldreg = json.loads(Path('/old/n02-a1-registration.json').read_bytes())
        stage = 'ALL248_SOURCE_HASHES'; guard(True)
        reviewed = _review_prefix(Path('/t1'), plan,
            checkpoint_sha256=oldreg['readiness']['checkpoint_sha256'],
            qualification_sha256=PINS['recovery-r2-qualification.json'], guard=guard,
            expected_files=248, read_cap=d.CAPS['read_bytes']-read_floor-logical,
            checkpoint_name='n01-b2-checkpoint.json', ignore_reused=True)
        charge(reviewed['read_charged_bytes']); atomic_json(out/'source-hash-proof.json', reviewed)
        overlaps = native_overlap(Path('/t1'), original,
            json.loads(Path('/t1/recovery-r2-qualification.json').read_bytes()), guard=guard, charge=charge)
        life = lifecycle_audit(Path('/s1'), json.loads(Path('/s1/result.json').read_bytes()), guard=guard, charge=charge)
        artifacts = list(bound['artifacts']); expected = []
        if hasattr(d,'reuse_projections'):
            projections,expected,reuse = d.reuse_projections(activation,guard=guard,charge=charge)
            artifacts.extend(projections); atomic_json(out/'projection-reuse-proof.json',reuse)
        else:
            (out/'api').mkdir()
            for item in supplement_plan()['histories']:
                request = HistoryRequest(**item['request']); location = out/'api'/item['name']
                projected = project_snapshot(Path('/s1/history'), location, request, guard=guard,
                    read_cap=2*d.GIB, output_cap=512*d.MIB)
                charge(projected['read_charged_bytes'])
                require(projected['rows'] == item['expected_closed_minutes'] == 43201, 'DR2_S1_EXACT_ROWS')
                artifacts.append(dict(root=str(location), report_sha256=sha(location/'candidate.json')))
                expected.append(dict(kind=request.kind, instrument=request.identity, bar='1m',
                    start_ms=request.start_ms, end_ms=request.end_ms))
        stage = 'AUTHENTIC_PREFIX_REUSE_THEN_FORWARD'; guard(True)
        def gate(proof):
            nonlocal stage
            stage = 'PREFIX_BOUNDARY_FIT'; guard(True); fitted(proof['rows'], True)
            stage = 'FORWARD_RECONCILIATION'; guard(True)
        recovery = AuthenticatedPrefix(Path('/old/bulk/a1/shadow/_scratch/reconciliation.duckdb'),
            proof=Path('/dr1/out/prefix-proof.json'), proof_sha256=d.cal.RECEIPTS['out/prefix-proof.json'],
            input_pin=d.old.OLD_INVENTORY, semantic_pins={k: prior['source_sha256'][k] for k in d.SEMANTICS},
            source_root=Path('/tmp/source'), proof_path=out/'prefix-proof.json', guard=guard,
            charge=charge, fit=gate, copy_limit=16*d.GIB)
        current = sample(True)
        accepted = build(artifacts, out/'shadow', prefix=PREFIX, guard=guard, expected=expected,
            interrupts=interrupts, recovery=recovery, max_rows=145113167,
            max_parts=2*bound['parquet_parts']+6*8192,
            read_cap=int(d.CAPS['read_bytes']-read_floor-max(logical,current['process_io']['rchar'])),
            temp_cap=d.PIPELINE_TEMP_CAP,
            payload_cap=int(d.CAPS['output_bytes']-current['output_bytes']-8*d.MIB))
        charge(accepted['read_charged_bytes'])
        require(accepted['source_rows'] == 145113167 and accepted['gap_buckets'] == 0
            and accepted['expected_intervals_complete'], 'DR2_COMPLETE_ACCEPTANCE')
        stage = 'BOUNDED_BENCHMARK'; spill = out/'_scratch'; spill.mkdir()
        candidate = out/'shadow'/PREFIX/'candidate.json'; candidate_pin = sha(candidate)
        bench = benchmark(out/'shadow', PREFIX+'/candidate.json', candidate_pin, scratch=spill,
            guard=guard, charge=charge, interrupts=interrupts)
        reference = reference_probe(Path('/storage'), guard=guard, charge=charge)
        stage = 'COMPLETE'; guard(True)
        report = dict(acceptance=accepted, benchmark=bench, existing_reference=reference,
            lifecycle=life, native_overlaps=overlaps, candidate_relative='shadow/'+PREFIX+'/candidate.json',
            candidate_sha256=candidate_pin, source_proof_verified=True,
            all248_raw_ledger_part_hashes_verified=True, prefix_proof_sha256=sha(out/'prefix-proof.json'),
            consumer_released=False, network_requests=0, raw_deleted=0)
    except Exception as exc:
        failure = dict(type=type(exc).__name__, reason=interrupts.reason or str(exc)[:240], stage=stage)
    finally:
        end.set(); signal.alarm(0); measured = sample(True)
        terminal = dict(status=getattr(d,'WORKER_STOP','DR2_STOP_RETAINED_NO_RETRY') if failure else getattr(d,'WORKER_SUCCESS','DR2_FULL_ACCEPTANCE_AND_BENCHMARK_PASS'),
            failure=failure, result=report, observed_resources=measured, logical_read_bytes=logical,
            cpu_seconds_charged=cpu_floor+max(measured['cgroup_cpu_seconds'],measured['process_tree_cpu_seconds']),
            read_bytes_charged=read_floor+max(logical,measured['process_io']['rchar']),
            finished_epoch=time.time(), wall_seconds=time.monotonic()-started,
            old_read_terminal_tail='UNKNOWN_NOT_REFUNDED', consumer_released=False, raw_deleted=0,
            source_zip_sha256=reg['source_zip_sha256'])
        atomic_json(out/'terminal.json', terminal)
        print(json.dumps(dict(status=terminal['status'], failure=failure)), flush=True)
    if failure: raise SystemExit(1)
