"""Conditional N02 controller: ordinary build slot through actual worker exit.

--check is read-only. Prepared but NOT executed while N01 runs. No implicit
failure retry, image build, GET, publication, user install or raw deletion.
"""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import authority as a,n02_contract as c,n02_tests as tests
from tools.okx_overnight.control import safe_observation
from tools.okx_overnight.n02_authority import phase_activation,validate_phase,validate_registration
from tools.okx_overnight.n02_readiness import check as readiness
from tools.okx_overnight.a1_meter import allocation
from tools.run_okx_nonbook_t1_20261112 import POLICY,IDENTITY
from tools.resume_okx_nonbook_t1_r4_20261112 import locked

MIB=1024**2


def observe_same_handle(cid,deadline):
    """A Docker observation timeout is UNKNOWN, never death or a new grant."""
    while True:
        try:return tests.inspect(cid)
        except subprocess.TimeoutExpired:
            require(time.time()<deadline+30,'N02_ACTUAL_TERMINAL_UNAVAILABLE_AFTER_HARD_DEADLINE')
            time.sleep(1)


def preflight():
    activation=json.loads((a.RUN/'activation.json').read_bytes());a.validate_activation(activation,now=time.time())
    require(sha(a.REPO/a.PACKET)==a.PACKET_SHA and sha(IDENTITY)==activation['inputs']['identity_sha256']
        and sha('/etc/primus-hmd-volume/policy.json')==POLICY==activation['inputs']['policy_sha256']
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==activation['inputs']['clock_domain'],
        'N02_HOST_POLICY_IDENTITY_BOOT_PINS')
    host=a.host_admission(bulk=a.RUN,local=a.RUNTIME/'logs')
    health=monitor_health(a.RUNTIME/'state/monitoring/discord_monitor.json',time.time());require(health['healthy'],'N02_FRESH_MONITOR')
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','N02_ACTIVE_VOLUME_BINDINGS')
    raw=(a.RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes()
    base=(a.RUN/'baseline-manifest.json').read_bytes()
    require(hashlib.sha256(base).hexdigest()==activation['inputs']['baseline_manifest_sha256'],'N02_RETAINED_BASELINE_MANIFEST')
    projection=a.manifest_projection(json.loads(base),json.loads(raw))
    audit=(a.RUNTIME/'state/audits/binance_daily_matrix_phase_e.json').read_bytes()
    require(hashlib.sha256(audit).hexdigest()==projection['current_audit_sha256']
        and json.loads(audit)['status']=='pass','N02_EXACT_ALLOWED_BINANCE_AUDIT_ONLY')
    require(subprocess.check_output(['sudo','-n','docker','info','--format','{{.CgroupDriver}}'],text=True,timeout=20).strip()=='systemd',
        'N02_SYSTEMD_CGROUP_DRIVER')
    return activation,dict(host=host,health=health,mount=mount,projection=projection),raw,audit


def activate(activation,ready):
    path=a.RUN/'n02-activation.json'
    if path.exists():
        doc=json.loads(path.read_bytes());validate_phase(doc,activation,ready,now=time.time())
    else:
        require(not c.BULK.exists(),'N02_NEW_PRIVATE_BULK_ROOT')
        c.BULK.mkdir(parents=True,mode=0o750)
        require(c.BULK.resolve()==c.BULK and c.BULK.stat().st_dev==activation['inputs']['output_device'],'N02_PHYSICAL_BULK_DEVICE')
        # All preparatory stdlib source work plus controller-finalization
        # reserve; test CPU is measured separately, never borrowed from N01.
        doc=phase_activation(activation,ready,now=time.time(),cpu_debit=300,
            read_debit=512*MIB,metadata_debit=128*MIB)
        a.exclusive_json(path,doc)
    ledger=json.loads((a.RUN/'n02-ledger.json').read_bytes())
    if ledger['phase_started_epoch'] is not None:
        require(ledger['phase_started_epoch']==doc['phase_started_epoch']
            and ledger['phase_activation_sha256']==sha(path)
            and ledger['cpu_seconds_charged']>=doc['initial_cpu_seconds_debit']
            and ledger['read_bytes_charged']>=doc['initial_read_bytes_debit'],'N02_EXISTING_CLOCK_AND_DEBITS')
        return doc
    require(ledger['phase_started_epoch'] is None and ledger['worker_starts']==0
        and ledger['cpu_seconds_charged']==0 and not list(a.RUN.glob('n02-regression-*-authority.json'))
        and not list(a.RUN.glob('n02-a?-registration.json')),'N02_NEVER_RENEW_EXISTING_PHASE')
    ledger.update(status='AWAITING_FRESH_MATCHING_TESTS',phase_started_epoch=doc['phase_started_epoch'],
        deadline_epoch=doc['deadline_epoch'],phase_activation_sha256=sha(path),cpu_seconds_charged=doc['initial_cpu_seconds_debit'],
        read_bytes_charged=doc['initial_read_bytes_debit'],metadata_output_bytes_debit=128*MIB,fixture_receipts=[])
    atomic_json(a.RUN/'n02-ledger.json',ledger)
    return doc


def settled_report(reg,launch,actual,result,*,terminal_checker=None):
    """Pure final reconciliation; neither an exit0 nor a candidate alone passes."""
    observed=(c.terminal if terminal_checker is None else terminal_checker)(actual,reg,launch)
    require(observed['status']=='A1_CLEAN_EXIT_REQUIRES_RESULT_AND_COST_RECONCILIATION','N02_ACTUAL_SETTLED_TERMINAL')
    require(result['status']=='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS' and result['phase']=='N02'
        and result['attempt']==reg['attempt'] and result['source_proof_verified'] is True
        and result['all248_raw_ledger_part_hashes_verified'] is True and result['consumer_released'] is False
        and result['network_requests']==result['raw_deleted']==0 and result['manifest_unchanged'] is True
        and result['prior_budgets_reset'] is False,'N02_FULL_REPORT_NO_PARTIAL_PASS')
    accepted=result['acceptance'];bench=result['benchmark']
    require(accepted['status']=='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
        and accepted['source_rows']==reg['readiness']['rows']+6*43201
        and accepted['gap_buckets']==0 and accepted['expected_intervals']==6
        and accepted['expected_intervals_complete'] is True and accepted['conflicting_revisions']==0
        and accepted['consumer_released'] is False and accepted['source_proof_verified'] is False,
        'N02_EXACT_FULL_SOURCE_ROWS_AND_DECLARED_CADENCE')
    require(bench['status']=='PRIVATE_A1_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLICATION'
        and len(bench['queries'])==6 and {(q['series_density'],q['span_ms']) for q in bench['queries']}
            =={(density,span) for density in ('dense','sparse') for span in (300000,3600000,86400000)}
        and all(q['exact_rows_compared']>0 and q['owned_rows_peak']<=512 and q['owned_bytes_peak']<=MIB
            and q['exact_rows_compared']<=1024 and q['cursor_pages']<=32 for q in bench['queries'])
        and all(q['cursor_resume_tested'] for q in bench['queries'] if q['series_density']=='dense'
            and q['matching_rows']>=1024),'N02_ALL_SIX_REAL_BOUNDED_QUERY_WINDOWS')
    require(len(result['native_overlaps'])==8 and len(result['lifecycle'])==2
        and {v['inst_type'] for v in result['lifecycle']}=={'OPTION','FUTURES'}
        and all(v['native_readback'] is True for v in result['lifecycle'])
        and result['existing_reference']['new_reference_capture'] is False
        and len(result['existing_reference']['coverage']['intervals'])==2
        and result['existing_reference']['coverage']['continuous_between_intervals'] is False
        and result['measurement']['status']=='FIT_FOR_FULL_A1_WITHIN_CAPS_NOT_ACCEPTANCE',
        'N02_SOURCE_LIFECYCLE_REFERENCE_AND_FIT_PROOFS')
    costs=result['charged_resources'];require(0<=costs['cpu_seconds_charged']<14940
        and reg['cpu_seconds_debit']<=costs['cpu_seconds_charged']
        and reg['read_bytes_debit']<=costs['read_bytes_charged']<=256*a.GIB
        and 0<=costs['temp_bytes']<=64*a.GIB and 0<=costs['output_bytes']<24*a.GIB-8*MIB,'N02_FINAL_COSTS_NO_RESET')
    return dict(status='N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS',terminal=observed,
        cpu_seconds_charged=math.ceil(costs['cpu_seconds_charged'])+2,
        read_bytes_charged=costs['read_bytes_charged'],temp_bytes=costs['temp_bytes'],
        output_bytes=costs['output_bytes'],consumer_released=False,raw_deleted=0,network_requests=0)


def stopped_report(reg,launch,actual,failure,*,registration_sha256,retained):
    """Settle a REAL terminal failure, never infer death from stale progress.

    Lost accounting consumes the full remaining phase ceilings conservatively;
    these are charged reserves, NOT invented measurements or a retry grant.
    """
    if actual['State']['Running']:
        return dict(status='WORKER_STILL_LIVE_OBSERVE_SAME_HANDLE',actual_terminal_verified=False,
            worker_starts_unchanged=True,consumer_released=False)
    valid=False
    try:c.terminal(actual,reg,launch)
    except QualificationError as exc:valid=str(exc)=='N02_ACTUAL_CLEAN_EXIT_REQUIRED'
    else:valid=True
    known=valid and isinstance(failure,dict) and failure.get('registration_sha256')==registration_sha256
    known=known and failure.get('phase_activation_sha256')==reg['phase_activation_sha256']
    known=known and failure.get('source_zip_sha256')==reg['source_zip_sha256']
    cpu=15000;reads=256*a.GIB
    if known:
        try:
            own=failure['process_measurement'];last=failure['charged_resources']
            measured_cpu=own['process_tree_cpu_seconds'];measured_reads=own['process_io']['rchar']
            previous_cpu=last.get('cpu_seconds_charged',reg['cpu_seconds_debit'])
            previous_reads=last.get('read_bytes_charged',reg['read_bytes_debit'])
            require(all(type(value) in (int,float) and math.isfinite(value) and value>=0 for value in
                (measured_cpu,measured_reads,previous_cpu,previous_reads)),'N02_TERMINAL_ACCOUNTING_VALUES')
            cpu=math.ceil(max(previous_cpu,reg['cpu_seconds_debit']+measured_cpu))+2
            reads=math.ceil(max(previous_reads,reg['read_bytes_debit']+measured_reads))
        except (KeyError,TypeError,QualificationError):known=False;cpu=15000;reads=256*a.GIB
    require(all(type(retained[key]) is int and retained[key]>=0 for key in ('temp_bytes','output_bytes')),
        'N02_ACTUAL_RETAINED_ALLOCATION_REQUIRED')
    return dict(status='N02_STOPPED_RETAIN_INPUTS_AND_COSTS_NO_IMPLICIT_RETRY',actual_terminal_verified=True,
        container_id=actual['Id'],exit_code=actual['State']['ExitCode'],oom_killed=actual['State']['OOMKilled'],
        registration_sha256=registration_sha256,accounting_complete=bool(known),
        accounting_basis='PINNED_TERMINAL_PROCESS_AND_PRIOR_DEBITS' if known else 'UNAVAILABLE_FULL_PHASE_CEILINGS_CHARGED',
        cpu_seconds_charged=cpu,read_bytes_charged=reads,temp_bytes=retained['temp_bytes'],output_bytes=retained['output_bytes'],
        source_failure_stage=failure.get('stage') if isinstance(failure,dict) else None,
        consumer_released=False,raw_deleted=0,network_requests=0,automatic_retry_authorized=False,
        prior_budgets_reset=False)


def launch(phase,ready,regression):
    require(regression['passed'] is True and regression['source_sha256']==tests.source()[1],
        'N02_CURRENT_SOURCE_EQUALS_ACTUAL_TESTED_BUNDLE')
    require(not (a.RUN/'n02-a1-registration.json').exists() and not (a.RUN/'n02-a2-registration.json').exists(),
        'N02_INITIAL_ONE_USE_NO_AUTOMATIC_RETRY')
    activation,facts,manifest,audit=preflight();validate_phase(phase,activation,ready,now=time.time())
    require(readiness()==ready,'N02_ACTUAL_PREDECESSOR_STILL_SETTLED')
    source_path=a.RUN/f'n02-regression-{regression["number"]}-source.zip';raw=source_path.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==regression['source_zip_sha256'],'N02_REUSE_EXACT_TESTED_ZIP')
    ledger=json.loads((a.RUN/'n02-ledger.json').read_bytes());normal=tests.normal_slot()
    with ExitStack() as stack:
        locked(stack)
        generation=ready.get('capture_generation','n01-a1')
        require(generation in {'n01-a1','n01-b2'},'N02_EXPLICIT_CAPTURE_GENERATION')
        n01_launch=json.loads((a.RUN/(generation+('-container.json' if generation=='n01-b2' else '-launch.json'))).read_bytes())
        actual=tests.inspect(n01_launch['container_id'])
        reg=dict(status='OWNER_APPROVED_N02_A1_FROZEN',phase='N02',attempt='a1',caps=a.CAPS['N02'],
            activation_sha256=sha(a.RUN/'activation.json'),phase_activation_sha256=sha(a.RUN/'n02-activation.json'),
            phase_started_epoch=phase['phase_started_epoch'],deadline_epoch=phase['deadline_epoch'],readiness=ready,
            n01_docker=safe_observation(actual),cpu_seconds_debit=ledger['cpu_seconds_charged'],
            read_bytes_debit=ledger['read_bytes_charged'],metadata_output_bytes_debit=phase['initial_metadata_output_bytes_debit'],
            source_zip_sha256=regression['source_zip_sha256'],source_sha256=regression['source_sha256'],
            regression=dict(passed=True,skipped=regression['measurement']['skipped'],
                result_sha256=sha(a.RUN/f'n02-regression-{regression["number"]}-result.json'),
                codec_versions=regression['measurement']['codec_versions']),normal_build_slot=normal,
            host_netns=os.readlink('/proc/self/ns/net'),manifest_sha256=hashlib.sha256(manifest).hexdigest(),
            policy_sha256=activation['inputs']['policy_sha256'],identity_sha256=activation['inputs']['identity_sha256'],
            output_device=activation['inputs']['output_device'],clock_domain=activation['inputs']['clock_domain'],
            registered_epoch=time.time(),head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            dirty_source=bool(subprocess.check_output(['git','status','--porcelain','--',*regression['source_sha256']],text=True)),
            prior_attempts=[],consumer_released=False,raw_deleted=0,prior_budgets_reset=False)
        validate_registration(reg,phase,activation,ready,now=time.time())
        require(c.BULK.stat().st_dev==reg['output_device'] and c.BULK.resolve()==c.BULK,'N02_BULK_IDENTITY')
        a.exclusive_bytes(a.RUN/'n02-a1-source.zip',raw);a.exclusive_json(a.RUN/'n02-a1-admission.json',facts)
        a.exclusive_bytes(a.RUN/'n02-a1-read-manifest.json',manifest);a.exclusive_bytes(a.RUN/'n02-a1-binance-audit.json',audit)
        command=c.argv(reg['source_zip_sha256'],'a1');reg['argv']=command
        a.exclusive_json(a.RUN/'n02-a1-registration.json',reg)
    ledger.update(status='N02_A1_REGISTERED_NO_AUTORETRY',worker_starts=1,registration_sha256=sha(a.RUN/'n02-a1-registration.json'))
    atomic_json(a.RUN/'n02-ledger.json',ledger)
    cid=subprocess.check_output(command,text=True,timeout=45).strip()
    launch=dict(container_id=cid,name=c.NAME+'a1',launched_epoch=time.time(),controller_slot_held=True)
    a.exclusive_json(a.RUN/'n02-a1-launch.json',launch)
    print(json.dumps(dict(status='N02_A1_STARTED_PRIVATE_NOT_ACCEPTED',container_id=cid,deadline_epoch=phase['deadline_epoch'])),flush=True)
    last=-float('inf')
    while True:
        actual=observe_same_handle(cid,phase['deadline_epoch'])
        if not actual['State']['Running']:
            if actual['State']['ExitCode']!=0 or actual['State']['OOMKilled']:
                failure_path=a.RUN/'n02-a1-failure.json';failure=None
                if failure_path.exists():
                    require(failure_path.stat().st_size<=MIB,'N02_BOUNDED_FAILURE_RECEIPT')
                    failure=json.loads(failure_path.read_bytes())
                stop=stopped_report(reg,launch,actual,failure,
                    registration_sha256=sha(a.RUN/'n02-a1-registration.json'),retained=allocation(c.BULK))
                a.exclusive_json(a.RUN/'n02-a1-terminal-stop.json',stop)
                ledger.update(stop);atomic_json(a.RUN/'n02-ledger.json',ledger)
                print(json.dumps(stop,sort_keys=True),flush=True)
                require(False,'N02_ACTUAL_TERMINAL_FAILED_REVIEW_RETAINED_EVIDENCE_NO_AUTORETRY')
            break
        observation=c.terminal(actual,reg,launch)
        tests.normal_slot()
        if time.monotonic()-last>=300:
            print(json.dumps(dict(status=observation['status'],container_id=cid,deadline_epoch=phase['deadline_epoch'])),flush=True)
            last=time.monotonic()
        # The worker's independent10s watchdog owns the hard forward-work
        # gates. The controller does not renew clocks/restart a failed handle.
        time.sleep(min(10,max(1,phase['deadline_epoch']-time.time())))
        require(time.time()<phase['deadline_epoch']+30,'N02_WORKER_NOT_TERMINAL_AFTER_HARD_DEADLINE')
    path=a.RUN/'n02-a1-result.json';require(path.stat().st_size<=4*MIB,'N02_RESULT_METADATA_CAP')
    result=json.loads(path.read_bytes());require(result['registration_sha256']==sha(a.RUN/'n02-a1-registration.json'),
        'N02_RESULT_REGISTRATION_PIN')
    accepted=settled_report(reg,launch,actual,result)
    candidate=c.BULK/result['candidate_relative']
    require(candidate.resolve()==candidate and candidate.is_relative_to(c.BULK) and candidate.stat().st_size<=MIB
        and sha(candidate)==result['candidate_sha256'],'N02_FINAL_PRIVATE_CANDIDATE_PIN')
    require(sha(a.RUNTIME/'storage/_primus_metadata/release_manifest.json')==reg['manifest_sha256'],
        'N02_NO_MANIFEST_DRIFT_AFTER_ACCEPTANCE')
    accepted.update(result_sha256=sha(path),candidate_sha256=sha(candidate),candidate_relative=result['candidate_relative'],
        manifest_sha256=reg['manifest_sha256'],phase_activation_sha256=sha(a.RUN/'n02-activation.json'))
    a.exclusive_json(a.RUN/'n02-completion.json',accepted)
    ledger.update(accepted);atomic_json(a.RUN/'n02-ledger.json',ledger)
    print(json.dumps(accepted,sort_keys=True),flush=True)


def main():
    os.umask(0o027);parser=argparse.ArgumentParser(description=__doc__)
    modes=parser.add_mutually_exclusive_group(required=True)
    for name in ('check','activate-approved','test-approved','test-exception-approved','run-approved'):
        modes.add_argument('--'+name,action='store_true')
    args=parser.parse_args();ready=readiness()
    if args.check:
        print(json.dumps(dict(readiness=ready,runtime_writes=0,payload_read_bytes=0)));return
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved' and os.getuid()==1000
        and Path.cwd().resolve()==a.REPO,'N02_APPROVED_BOBBY_CHECKOUT')
    require(ready['status']=='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE','N02_NO_TEST_OR_A1_DURING_LIVE_WRITER')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion','N02_BRANCH')
    # Light admission/clock binding must happen BEFORE the bounded normal
    # slot queue, otherwise queue time silently becomes a fresh3h window.
    # This mode may not run a fixture, payload scan, Docker or real A1.
    if not (args.test_exception_approved or args.activate_approved):tests.normal_slot()
    with (a.RUN/'n02-controller.lock').open('a+') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        activation,_,_,_=preflight();phase=activate(activation,ready)
        if args.activate_approved:
            print(json.dumps(dict(status='N02_ONE_CLOCK_BOUND_BEFORE_QUEUE_NO_HEAVY_WORK',
                phase_started_epoch=phase['phase_started_epoch'],deadline_epoch=phase['deadline_epoch'],
                payload_read_bytes=0,fixture_started=False,worker_started=False,consumer_released=False)),flush=True)
            return
        if args.test_approved or args.test_exception_approved:
            receipt=tests.run(exception=args.test_exception_approved);print(json.dumps(receipt,sort_keys=True),flush=True)
            require(receipt['passed'],'N02_FRESH_MATCHING_REGRESSION_FAILED');return
        receipts=sorted(a.RUN.glob('n02-regression-*-result.json'),key=lambda path:int(path.name.split('-')[2]))
        latest=json.loads(receipts[-1].read_bytes()) if receipts else tests.run()
        launch(phase,ready,latest)


if __name__=='__main__':main()
