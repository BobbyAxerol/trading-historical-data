"""Prepared frozen A1 worker. NO launcher/CAS/GET/install/prune.

UNDEPLOYED: requires a future exact N02 registration, clean248 observation,
matching regression, ordinary build slot and the existing offline image.
All runtime bulk/spill stays in the approved project volume.
"""
from contextlib import ExitStack
import datetime as dt
from decimal import Decimal
import fcntl
import json
import math
import os
from pathlib import Path
import resource
import signal
import threading
import time

from collectors.okx.client import decode_envelope
from collectors.okx.core30 import monitor_health
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_snapshot import project_snapshot,safe
from collectors.okx.history_ingest import encoded
from collectors.okx.lifecycle import normalize_expiries
from collectors.okx.nonbook_precision_resume import _review_prefix
from collectors.okx.nonbook_r2 import RecoveryMonitor
from collectors.okx.nonbook_t1 import inventory,INVENTORY,require
from collectors.okx.nonbook_t1_capture import compare_overlap,crosscheck_params
from collectors.okx.nonbook_input import measurement_key
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.supplement_plan import START,END,supplement_plan
from tools.okx_overnight import authority as a,a1_meter as meter,a1_inventory
from tools.okx_overnight.a1_pipeline import build
from tools.okx_overnight.a1_benchmark import benchmark
from tools.okx_overnight.n01 import PINS
from tools.okx_overnight.n02_readiness import terminal,completed,fit_estimate
from tools.okx_overnight.n02_authority import validate_registration
from tools.okx_overnight.a1_queries import QueryInterrupts

MIB=1024**2
PREFIX='crypto/okx/nonbook_history/version=v1/snapshot=20261113Nv1'


def native_overlap(root,original,qualification,*,guard,charge):
    """Re-evaluate all8real retained REST bodies; no fresh provider requests.

    Archive membership/CRC remain bound to the pinned full qualification and
    freshly hashed complete source files, not inferred from matching close.
    """
    tasks={r['logical_file_key']:r for r in original['tasks']};proofs=[]
    for ref in qualification['proofs']:
        guard();key=ref['logical_file_key'];path=safe(root,'overlap-'+key+'.json')
        require(path.stat().st_size<=2*MIB and sha(path)==ref['overlap_sha256'],'A1_OVERLAP_PROOF_PIN')
        charge(2*path.stat().st_size);proof=json.loads(path.read_bytes());ident=proof['attempt_id']
        require(type(ident) is int and 1<=ident<=600,'A1_OVERLAP_ATTEMPT_ID')
        response=safe(root,f'crosscheck-{ident:04d}.json')
        require(response.stat().st_size==proof['response_bytes']<=2*MIB
            and sha(response)==proof['response_sha256'],'A1_OVERLAP_RESPONSE_PIN')
        charge(2*response.stat().st_size);sample=proof['actual_archive_sample']
        route,params=crosscheck_params(tasks[key],sample)
        require(proof['request']==dict(path=route,params=params),'A1_OVERLAP_EXACT_REQUEST')
        expected=compare_overlap(tasks[key],sample,decode_envelope(response.read_bytes()))
        require(encoded({k:proof[k] for k in expected})==encoded(expected),'A1_OVERLAP_NATIVE_VALUES')
        proofs.append(dict(logical_file_key=key,overlap_sha256=ref['overlap_sha256'],
            response_sha256=proof['response_sha256'],native_unit=expected['native_quantity_unit']))
    require(len(proofs)==8,'A1_EIGHT_REAL_OVERLAPS')
    return proofs


def lifecycle_audit(root,result,*,guard,charge):
    """Bounded exact native fixing/event facts; not contract payoff/factors."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    reports=[]
    for series in result['lifecycle']:
        kind=series['inst_type'];require(kind in {'OPTION','FUTURES'},'A1_LIFECYCLE_KIND')
        base=safe(root,'lifecycle-'+kind);checkpoint=json.loads((base/'checkpoint.json').read_bytes())
        require(checkpoint['status']==series['status']=='REQUEST_BOUNDARY_REACHED'
            and checkpoint['parts']==series['parts'] and 1<=checkpoint['pages']<=4,
            'A1_LIFECYCLE_CLOSED_CHECKPOINT')
        refs={p['path']:p for p in series['parts']};count=0;after=END;seen=set()
        for ordinal in range(checkpoint['pages']):
            guard();raw=safe(base,f'page-{ordinal:02d}.json')
            require(raw.stat().st_size<=2*MIB,'A1_LIFECYCLE_RAW_CAP');charge(2*raw.stat().st_size)
            source=json.loads(raw.read_bytes());digest=sha(raw)
            require(source['params']['instType']==kind and source['params']['after']==str(after)
                and source['rows'],'A1_LIFECYCLE_SOURCE_BINDING')
            stamps=[int(v['ts']) for v in source['rows']]
            require(max(stamps)<after,'A1_LIFECYCLE_STRICTLY_OLDER');after=min(stamps)
            values=[]
            for row in normalize_expiries(source,source_sha256=digest):
                if not START<=row['event_ts_ms']<END:continue
                identity=(row['instrument'],row['event_ts_ms'])
                require(identity not in seen,'A1_LIFECYCLE_DUPLICATE_REVISION');seen.add(identity)
                row['fixing_index_price']=Decimal(row['fixing_index_price']);values.append(row)
            name=f'page-{ordinal:02d}.parquet'
            require(bool(values)==(name in refs),'A1_LIFECYCLE_EXACT_SELECTED_PAGES')
            if not values:continue
            ref=refs[name];path=safe(base,name)
            require(path.stat().st_size==ref['bytes']<=16*MIB and sha(path)==ref['sha256'],
                'A1_LIFECYCLE_PART_PIN');charge(3*path.stat().st_size)
            with pq.ParquetFile(path) as part:
                require(part.metadata.num_rows==ref['rows']==len(values)<=4096
                    and part.num_row_groups==1 and part.metadata.row_group(0).total_byte_size<=32*MIB,
                    'A1_LIFECYCLE_ARROW_BOUND')
                actual=part.read(use_threads=False)
                require(actual.equals(pa.Table.from_pylist(values,schema=part.schema_arrow),check_metadata=True),
                    'A1_LIFECYCLE_EXACT_NATIVE_READBACK')
            count+=len(values)
        require(after==checkpoint['after']<=START and count==series['rows'],'A1_LIFECYCLE_SOURCE_BOUNDARY')
        reports.append(dict(inst_type=kind,rows=count,parts=len(refs),native_readback=True,
            historical_factor_vintages_known=False,payoff_or_account_cashflow=False))
    require(len(reports)==2 and {x['inst_type'] for x in reports}=={'OPTION','FUTURES'},'A1_BOTH_LIFECYCLE_SCOPES')
    return reports


def reference_probe(root,*,guard,charge):
    from loaders.okx_history import OkxMarketHistory,OkxHistoryUnavailable
    reader=OkxMarketHistory(storage_root=root);guard()
    coverage=reader.coverage(kind='index',identity='ETH-USD',bar='1m')
    require(len(coverage['intervals'])==2 and coverage['continuous_between_intervals'] is False,
        'A1_TWO_SEPARATE_INDEX_INTERVALS')
    utc=lambda n:dt.datetime.fromtimestamp(n/1000,dt.timezone.utc).isoformat()
    for interval in coverage['intervals']:
        guard();point=interval['start_ms']+60000;charge(64*MIB)
        reference=reader.index_asof(instrument='ETH-USD',as_of=utc(point))
        require(reference['known_ms']==point and reference['event_ms']<point,'A1_PAST_ONLY_REFERENCE')
    try:
        next(reader.iter_batches(kind='index',identities=['ETH-USD'],bar='1m',start_date='2025-01-07T23:59:00Z',
            end_date='2026-10-05T00:01:00Z',end_exclusive=True))
    except OkxHistoryUnavailable:pass
    else:require(False,'A1_REFERENCE_GAP_WAS_BRIDGED')
    return dict(status='EXISTING_ACCEPTED_REFERENCE_REUSED_WITH_DISJOINT_GAP_DENIAL',coverage=coverage,
        new_reference_capture=False)


def main(*, context=None):
    os.umask(0o027);run=Path('/n');bulk=Path('/a1');root=Path('/t1');s1=Path('/s1')
    caps=a.CAPS['N02'] if context is None else getattr(context,'A1_CAPS',a.CAPS['N02'])
    attempt=os.environ.get('PRIMUS_N02_ATTEMPT','a1')
    require(attempt in {'a1','a2'},'A1_TWO_BOUNDED_GENERATIONS_ONLY')
    registration=run/f'n02-{attempt}-registration.json';reg=json.loads(registration.read_bytes());reg_pin=sha(registration)
    activation=json.loads((run/'activation.json').read_bytes());deadline=reg['deadline_epoch'];debit=reg['cpu_seconds_debit']
    phase=json.loads((run/'n02-activation.json').read_bytes())
    validate=(validate_registration if context is None else context.validate_registration)
    validate(reg,phase,activation,reg['readiness'],now=time.time())
    require(reg['phase']=='N02' and reg['caps']==caps and reg['attempt']==attempt
        and deadline==(min(reg['phase_started_epoch']+10800,a.DEADLINE)
            if context is None else context.a1_deadline(reg))
        and reg['phase_started_epoch']>=reg['readiness']['observed']['finished_epoch']
        and 0<=debit<caps['cpu_seconds']-60 and reg['regression']['passed'] is True
        and reg['regression']['skipped']==0,'A1_EXACT_CONDITIONAL_AUTHORITY')
    resource.setrlimit(resource.RLIMIT_CPU,(math.ceil(caps['cpu_seconds']-debit-60),math.ceil(caps['cpu_seconds']-debit)))
    stopped=threading.Event();errors=[];logical=0;last=last_tree=-float('inf');alloc={};stage='BOOTSTRAP'
    pilot_start=pilot_cpu=pilot_read=None;phase_dir=bulk/attempt;monitor=None;latest={};interrupts=QueryInterrupts()
    def expired(*_):
        interrupts.stop('A1_FINALIZATION_RESERVE');raise TimeoutError('A1_FINALIZATION_RESERVE')
    def watchdog_stop(*_):require(False,interrupts.reason or 'A1_WATCHDOG')
    signal.signal(signal.SIGALRM,expired);signal.signal(signal.SIGXCPU,expired);signal.signal(signal.SIGUSR1,watchdog_stop)
    signal.alarm(max(1,int(deadline-time.time()-60)))
    def fixed():
        (a.validate_activation if context is None else context.validate_activation)(activation,now=time.time())
        require(sha(registration)==reg_pin and sha(run/'activation.json')==reg['activation_sha256']
            and sha(run/'n02-activation.json')==reg['phase_activation_sha256']
            and sha('/storage/_primus_metadata/release_manifest.json')==reg['manifest_sha256']
            and sha('/identity.json')==reg['identity_sha256'] and sha('/policy.json')==reg['policy_sha256']
            and root.stat().st_dev==bulk.stat().st_dev==reg['output_device']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['clock_domain'],
            'A1_AUTHORITY_VOLUME_CLOCK_DRIFT')
        a.host_admission(bulk=bulk,local='/local-check',headroom=False)
    def facts(force=False):
        nonlocal alloc,last_tree
        if force or time.monotonic()-last_tree>=30:
            alloc=meter.allocation(bulk);last_tree=time.monotonic()
        return dict(alloc,**meter.process_measurement(),**meter.cgroup_measurement(),
            temp_bytes=alloc['temp_bytes']+reg.get('retained_temp_bytes_debit',0),
            output_bytes=alloc['output_bytes']+reg['metadata_output_bytes_debit'])
    def hard_guard(force=False):
        nonlocal last,latest
        interrupts.check()
        measured=facts();latest=meter.fence(measured,now=time.time(),deadline_epoch=deadline,
            cpu_debit=debit,read_debit=reg['read_bytes_debit'],logical_reads=logical,
            hard_deadline=None if context is None else context.DEADLINE,caps=caps)
        if pilot_start is not None:
            require(time.monotonic()-pilot_start<600 and measured['process_tree_cpu_seconds']-pilot_cpu<600
                and max(logical-pilot_read,measured['process_io']['rchar']-pilot_rchar)<=4*a.GIB,
                'A1_INCLUDED_PILOT_TIME_CPU_READ_CAP')
            require(measured['temp_bytes']<=512*MIB and measured['output_bytes']<=256*MIB,
                'A1_INCLUDED_PILOT_ALLOCATION_CAP')
        if not force and time.monotonic()-last<2:return
        fixed();atomic_json(run/f'n02-{attempt}-progress.json',dict(status='RUNNING_PRIVATE_A1',stage=stage,
            **latest,updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),deadline_epoch=deadline,
            process_peak_rss_kib=measured['process_peak_rss_kib'],cgroup_memory_peak_bytes=measured['cgroup_memory_peak_bytes']))
        last=time.monotonic()
    def charge(count):
        nonlocal logical
        require(type(count) is int and count>=0,'A1_READ_DEBIT');logical+=count;hard_guard()
    def event(value):atomic_json(run/f'n02-{attempt}-monitor.json',value)
    monitor=RecoveryMonitor(Path('/monitor/discord_monitor.json'),hard_guard,event);guard=monitor.check
    def watch():
        while not stopped.wait(10):
            try:
                # Only the main thread writes atomic progress JSON. Sharing
                # its .tmp file from this watchdog would introduce a race.
                fixed();measured=dict(alloc,**meter.process_measurement(),**meter.cgroup_measurement(),
                    temp_bytes=alloc['temp_bytes']+reg.get('retained_temp_bytes_debit',0),
                    output_bytes=alloc['output_bytes']+reg['metadata_output_bytes_debit'])
                meter.fence(measured,now=time.time(),deadline_epoch=deadline,
                    cpu_debit=debit,read_debit=reg['read_bytes_debit'],logical_reads=logical,
                    hard_deadline=None if context is None else context.DEADLINE,caps=caps)
                if not monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy']:
                    # Between bounded row groups RecoveryMonitor can pause and
                    # resume. Native SQL cannot be safely suspended: abort the
                    # generation cleanly rather than continue IO while unsafe
                    # or restart a partially emitted sorted stream implicitly.
                    require(False,'A1_MONITOR_UNHEALTHY_DURING_NATIVE_WORK_STOP')
            except Exception as exc:
                reason=str(exc)[:200];errors.append(reason);interrupts.stop(reason)
                os.kill(os.getpid(),signal.SIGUSR1);return
    try:
        require(not phase_dir.exists() and bulk.resolve()==bulk,'A1_NEW_PRIVATE_ATTEMPT')
        interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}
        require(interfaces=={'lo'} and os.readlink('/proc/self/ns/net')!=reg['host_netns'],'A1_OFFLINE_NETWORK')
        import importlib.metadata
        require({name:importlib.metadata.version(name) for name in ('pyarrow','duckdb')}
            ==reg['regression']['codec_versions'],'A1_SAME_EXISTING_IMAGE_AND_TESTED_CODECS')
        require(sha(run/f'n02-{attempt}-source.zip')==reg['source_zip_sha256'],'A1_FROZEN_BUNDLE')
        for name,pin in reg['source_sha256'].items():
            require(not Path(name).is_absolute() and '..' not in Path(name).parts
                and sha(Path('/tmp/source')/name)==pin,'A1_FROZEN_SOURCE_MEMBER')
        generation=reg['readiness'].get('capture_generation','n01-a1')
        require(generation in {'n01-a1','n01-b2'},'A1_EXPLICIT_CAPTURE_GENERATION')
        if context is not None:
            ready,result=context.verify_capture(root,run,reg)
            require(ready==reg['readiness'],'A1_PACKET_C_EXACT_CLOSEOUT')
            original=json.loads((root/'registration.json').read_bytes())
        else:
            require(sha(root/'registration.json')==PINS['registration.json'] and sha(s1/'result.json')==PINS['s1/result.json']
            and sha(run/(generation+'-result.json'))==reg['readiness']['result_sha256']
            and sha(root/(generation+'-checkpoint.json'))==reg['readiness']['checkpoint_sha256']
            and not (run/(generation+'-failure.json')).exists(),'A1_CLEAN_CAPTURE_PINS')
            original=json.loads((root/'registration.json').read_bytes());result=json.loads((run/(generation+'-result.json')).read_bytes())
        if context is None and generation=='n01-b2':
            from tools.okx_overnight.n02_b2_handoff import verify
            from tools.run_okx_nonbook_t1_20261112 import IMAGE
            ready=verify(root,run,reg['n01_docker'],image=IMAGE)
            require(ready==reg['readiness'],'A1_EXACT_B2_HANDOFF_PINS')
        elif context is None:
            checkpoint=json.loads((root/'n01-a1-checkpoint.json').read_bytes());n01_reg=json.loads((run/'n01-a1-registration.json').read_bytes())
            observed=terminal(reg['n01_docker'],n01_reg,json.loads((run/'n01-a1-launch.json').read_bytes()))
            ready=completed(result,checkpoint,original,n01_reg,observed)
            require(ready['status']==reg['readiness']['status'],'A1_EXACT_SETTLED_READINESS')
        phase_dir.mkdir();guard(True);threading.Thread(target=watch,daemon=True).start()
        with ExitStack() as stack:
            for path in ('/locks/maintenance__single_heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]):
                handle=stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            stage='FINAL_METADATA';bound=a1_inventory.bind(root,original,result,ready,guard=guard)
            charge(bound['metadata_read_bytes']);atomic_json(phase_dir/'input-inventory.json',bound)
            plan,tasks,_,_=inventory(s1,original['catalog_sha256']);require(tasks==original['tasks'],'A1_EXACT248_CATALOG')
            if context is not None and hasattr(context,'retained_fit'):
                stage='RETAINED_R2_FIT_GATE';fit=context.retained_fit(bound,reg,phase_dir)
                measurements={};guard(True)
            else:
                stage='INCLUDED_PILOT';pilot_start=time.monotonic();pilot_cpu=meter.process_measurement()['process_tree_cpu_seconds']
                pilot_read=logical;pilot_rchar=meter.process_io()['rchar'];measurements={};(phase_dir/'pilot').mkdir()
                for ordinal,(group,item) in enumerate(sorted(bound['measurement'].items())):
                    guard(True);before=facts(True);begun=time.monotonic();cpu_before=meter.process_measurement()['process_tree_cpu_seconds']
                    sample=build([item['artifact']],phase_dir/'pilot'/f'group-{ordinal}',prefix='measurement',guard=guard,
                        interrupts=interrupts,
                        measurement_parts={measurement_key(item['artifact']['report_sha256'],p) for p in item['parts']},
                        read_cap=4*a.GIB-(logical-pilot_read),temp_cap=512*MIB-before['temp_bytes'],
                        payload_cap=256*MIB-before['output_bytes'],index_cap=4*MIB,max_rows=65536,max_parts=65536)
                    charge(sample['read_charged_bytes']);after=facts(True);guard(True)
                    measurements[group]=dict(scope='FULL_PIPELINE_MEASUREMENT_ONLY_NOT_ACCEPTANCE',rows=sample['source_rows'],
                        parts=sample['source_parts'],cpu_seconds=meter.process_measurement()['process_tree_cpu_seconds']-cpu_before,
                        wall_seconds=time.monotonic()-begun,read_bytes=sample['read_charged_bytes'],
                        source_part_read_bytes=sample['source_part_read_bytes'],
                        temp_bytes=max(1,after['temp_bytes']-before['temp_bytes']),
                        output_bytes=max(1,after['output_bytes']-before['output_bytes']))
                guard(True);pilot_start=None;stage='FIT_GATE';current=facts(True)
                proof_reads=sum(g['raw_bytes']+g['private_ledger_bytes']+g['parquet_bytes'] for g in bound['groups'].values())
                fit=fit_estimate(bound['groups'],measurements,already_cpu=debit+current['process_tree_cpu_seconds'],
                    already_reads=logical+proof_reads,already_output=current['output_bytes'])
                # Retained pilot temp and API fixed-revision projections are also
                # reserved before full work; the granted caps never increase.
                fit['estimated_totals']['temp_bytes']+=current['temp_bytes']+512*MIB
                if fit['estimated_totals']['temp_bytes']>caps['temp_bytes']:
                    fit['status']='STOP_A1_ESTIMATE_EXCEEDS_CAP';fit['blocking_resources'].append('temp_bytes')
            atomic_json(phase_dir/'measurement.json',dict(groups=measurements,fit=fit,
                selection_parts=bound['measurement_parts'],selection_rows=bound['measurement_rows']))
            require(fit['status']=='FIT_FOR_FULL_A1_WITHIN_CAPS_NOT_ACCEPTANCE','A1_PILOT_ESTIMATE_DOES_NOT_FIT_STOP')
            stage='FULL_CAPTURE_HASH_SOURCE_PROOF'
            reviewed=_review_prefix(root,plan,checkpoint_sha256=reg['readiness']['checkpoint_sha256'],
                qualification_sha256=PINS['recovery-r2-qualification.json'],guard=guard,expected_files=248,
                read_cap=caps['read_bytes']-reg['read_bytes_debit']-logical,
                checkpoint_name=generation+'-checkpoint.json',ignore_reused=True)
            charge(reviewed['read_charged_bytes']);qualified=json.loads((root/'recovery-r2-qualification.json').read_bytes())
            overlaps=native_overlap(root,original,qualified,guard=guard,charge=charge)
            source_result=json.loads((s1/'result.json').read_bytes());life=lifecycle_audit(s1,source_result,guard=guard,charge=charge)
            stage='S1_FIXED_REVISION_SNAPSHOTS';artifacts=list(bound['artifacts']);expected=[];(phase_dir/'api').mkdir()
            for item in supplement_plan()['histories']:
                request=HistoryRequest(**item['request']);destination=phase_dir/'api'/item['name']
                before=facts(True)
                projected=project_snapshot(s1/'history',destination,request,guard=guard,read_cap=2*a.GIB,
                    output_cap=min(512*MIB,caps['output_bytes']-before['output_bytes']-8*MIB))
                charge(projected['read_charged_bytes']);require(projected['rows']==item['expected_closed_minutes'],'A1_S1_EXACT43201')
                artifacts.append(dict(root=str(destination),report_sha256=sha(destination/'candidate.json')))
                expected.append(dict(kind=request.kind,instrument=request.identity,bar='1m',start_ms=request.start_ms,end_ms=request.end_ms))
            stage='CROSS_FILE_EXACT_RECONCILIATION';before=facts(True)
            accepted=build(artifacts,phase_dir/'shadow',prefix=PREFIX,guard=guard,expected=expected,
                interrupts=interrupts,
                max_rows=bound['parquet_rows']+6*43201,max_parts=2*bound['parquet_parts']+6*8192,
                read_cap=caps['read_bytes']-reg['read_bytes_debit']-logical,
                temp_cap=caps['temp_bytes']-before['temp_bytes']-256*MIB,
                payload_cap=caps['output_bytes']-before['output_bytes']-8*MIB)
            charge(accepted['read_charged_bytes']);require(accepted['gap_buckets']==0 and
                accepted['expected_intervals_complete'] is True and accepted['source_rows']==bound['parquet_rows']+6*43201,
                'A1_FULL_ROWS_AND_DECLARED_CONTINUITY')
            stage='BOUNDED_QUERY_BENCHMARK';spill=phase_dir/'_scratch';spill.mkdir()
            candidate=phase_dir/'shadow'/PREFIX/'candidate.json';candidate_pin=sha(candidate)
            bench=benchmark(phase_dir/'shadow',PREFIX+'/candidate.json',candidate_pin,scratch=spill,guard=guard,
                charge=charge,interrupts=interrupts)
            references=reference_probe(Path('/storage'),guard=guard,charge=charge)
            guard(True);final=facts(True);stage='FINAL'
            report=dict(status='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS',phase='N02',attempt=attempt,
                registration_sha256=reg_pin,input_inventory_sha256=sha(phase_dir/'input-inventory.json'),
                candidate_relative=f'{attempt}/shadow/{PREFIX}/candidate.json',candidate_sha256=candidate_pin,
                acceptance=accepted,benchmark=bench,existing_reference=references,lifecycle=life,native_overlaps=overlaps,
                source_proof_verified=True,all248_raw_ledger_part_hashes_verified=True,
                observed_resources=final,charged_resources=latest,measurement=fit,consumer_released=False,
                raw_deleted=0,network_requests=0,manifest_unchanged=True,prior_budgets_reset=False)
            atomic_json(run/f'n02-{attempt}-result.json',report)
            print(json.dumps(dict(status=report['status'],consumer_released=False,candidate_sha256=candidate_pin)),flush=True)
    except Exception as exc:
        reason=interrupts.reason or (str(exc)[:200] if type(exc).__name__ in
            {'QualificationError','TimeoutError','BlockingIOError'} else 'UNEXPECTED_A1_WORKER_FAILURE')
        atomic_json(run/f'n02-{attempt}-failure.json',dict(status='STOPPED_RETAINED_NO_IMPLICIT_RETRY',stage=stage,
            registration_sha256=reg_pin,phase_activation_sha256=reg['phase_activation_sha256'],
            source_zip_sha256=reg['source_zip_sha256'],
            error_type=type(exc).__name__,reason=reason,charged_resources=latest,
            process_measurement=meter.process_measurement(),consumer_released=False,raw_deleted=0))
        print(json.dumps(dict(status='A1_STOPPED',stage=stage,error_type=type(exc).__name__,reason=reason)),flush=True)
        raise SystemExit(1)
    finally:stopped.set();signal.alarm(0)


if __name__=='__main__':main()
