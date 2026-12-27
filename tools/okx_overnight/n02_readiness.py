"""Metadata-only N02 handoff. READY is not A1 acceptance or execution authority."""
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
import subprocess
import time

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import authority as a
from tools.okx_overnight import n01
from tools.okx_overnight.control import NAME,bootstrap
from tools.run_okx_nonbook_t1_20261112 import OUTPUT,S1,IMAGE


def terminal(document,registration,launch):
    """Bind actual container identity/config before reading a completion result."""
    state,host,config=document['State'],document['HostConfig'],document['Config']
    require(document['Id']==launch['container_id'] and document['Image']==IMAGE
        and document['RestartCount']==0 and host['RestartPolicy']['Name']=='no'
        and host['NanoCpus']==2000000000 and host['Memory']==host['MemorySwap']==2*a.GIB
        and host['PidsLimit']==128 and host['ReadonlyRootfs'] is True
        and host['CapDrop']==['ALL'] and host['SecurityOpt']==['no-new-privileges']
        and config['User']=='1000:1000' and config['Entrypoint']==['python']
        and config['Cmd']==bootstrap(registration['source_zip_sha256']),'N02_EXACT_N01_CONTAINER')
    require(not any(state[k] for k in ('OOMKilled','Dead','Paused','Restarting'))
        and not state['Error'],'N02_NO_UNCLEAN_WRITER')
    if state['Running']:
        require(state['Status']=='running','N02_RUNNING_STATE')
        return dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT',payload_read_bytes=0,execution_approved=False)
    require(state['Status']=='exited' and state['ExitCode']==0,'N02_CLEAN_WRITER_EXIT_REQUIRED')
    amended=registration['deadline_amendment']
    start=n01.docker_epoch(state['StartedAt']);finish=n01.docker_epoch(state['FinishedAt'])
    require(a.ACTIVATED<=start<=finish<=amended['deadline_epoch'] and
        finish-start<=a.CAPS['N01']['wall_seconds'],'N02_N01_ACTUAL_LIFETIME')
    return dict(status='N01_CLEAN_EXIT_VERIFY248_NEXT',started_epoch=start,finished_epoch=finish,
        payload_read_bytes=0,execution_approved=False)


def completed(result,checkpoint,original,registration,observed):
    require(observed['status']=='N01_CLEAN_EXIT_VERIFY248_NEXT','N02_NO_PROGRESS_AS_SUCCESS')
    require(checkpoint['status']=='PRIVATE_FILES_COMMITTED' and
        result['status']=='N01_ALL248_PRIVATE_NUMERIC_CANDIDATES' and
        result['files']==checkpoint['files'] and len(result['files'])==248,'N02_EXACT_COMPLETE248')
    order=original['pilot_file_keys']+[t['logical_file_key'] for t in original['tasks']
        if t['logical_file_key'] not in original['pilot_file_keys']]
    refs=result['files']
    require(len(set(order))==248 and [r['logical_file_key'] for r in refs]==order
        and all(type(r['rows']) is int and r['rows']>=0 and type(r['parts']) is int
            and r['parts']>=0 and r['conflicting_revisions']==0 for r in refs),'N02_COMPLETE_ORDER_COUNTS_REVISIONS')
    prior=registration['deadline_amendment']['prior_cpu_seconds_charged']
    require(prior<=result['total_cpu_seconds_charged']<=60000
        and math.isfinite(result['total_cpu_seconds_charged'])
        and result['captured_files']==248 and 177<=result['http_attempts']<=600
        and 375836283<=result['response_charged_bytes']<=2*a.GIB
        and result['raw_deleted']==0 and result['consumer_released'] is False
        and result['prior_budgets_reset'] is False and result['manifest_unchanged'] is True,
        'N02_SETTLED_CUMULATIVE_CAPTURE_COSTS')
    return dict(status='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE',files=248,
        rows=sum(ref['rows'] for ref in refs),parts=sum(ref['parts'] for ref in refs),
        capture_total_cpu_seconds=result['total_cpu_seconds_charged'],payload_read_bytes=0,
        acceptance_activated=False,consumer_released=False,execution_approved=False)


def fit_estimate(groups,measurements,*,already_cpu=0,already_reads=0,already_output=0):
    """Conservative group-specific measured planning only, never a data PASS.

    Measurements MUST cover normalization, disk reconciliation, sorted materialize
    and exact readback; multiplying just a cheap footer scan is not permitted.
    Caller owns measurements/byte accounting and the included pilot subcaps.
    """
    require(set(groups)==set(measurements) and len(groups)==8,'A1_MEASURE_ALL_EIGHT_GROUPS')
    cpu=read=temporary=payload=0
    split_reads=all('source_part_read_bytes' in sample for sample in measurements.values())
    require(split_reads or all('source_part_read_bytes' not in sample
        for sample in measurements.values()),'A1_NO_MIXED_READ_MEASUREMENT_PROFILES')
    for key,facts in groups.items():
        sample=measurements[key]
        require(sample['scope']=='FULL_PIPELINE_MEASUREMENT_ONLY_NOT_ACCEPTANCE'
            and sample['rows']>0 and sample['parts']>0 and sample['cpu_seconds']>0
            and sample['read_bytes']>0 and sample['temp_bytes']>0 and sample['output_bytes']>0
            and facts['rows']>=sample['rows'] and facts['parts']>=sample['parts'],
            'A1_REAL_PIPELINE_MEASUREMENT_REQUIRED')
        scale=max(facts['rows']/sample['rows'],facts['parts']/sample['parts'])
        cpu+=2*scale*sample['cpu_seconds']
        if split_reads:
            # A row-group pilot hashes the WHOLE source shard. That fixed
            # charge must scale with full shard bytes, not selected-row count.
            # Preserve multiplier2 and every actual debit; the residual covers
            # decoding, metadata, DB, sorted output and exact readback.
            fixed=sample['source_part_read_bytes']
            require(type(fixed) is int and 0<fixed<=sample['read_bytes']
                and type(facts.get('parquet_bytes')) is int
                and fixed<=3*facts['parquet_bytes'],
                'A1_MEASURED_SOURCE_PART_READ_COMPONENT')
            read+=math.ceil(2*(3*facts['parquet_bytes']+scale*(sample['read_bytes']-fixed)))
        else:
            # Retained old measurements keep their old conservative model.
            read+=math.ceil(2*scale*sample['read_bytes'])
        temporary+=math.ceil(2*scale*sample['temp_bytes'])
        payload+=math.ceil(2*scale*sample['output_bytes'])
    totals=dict(cpu_seconds=math.ceil(cpu)+already_cpu+600,
        read_bytes=read+already_reads+4*a.GIB,temp_bytes=temporary,
        output_bytes=payload+already_output+256*1024**2)
    caps=a.CAPS['N02']
    blockers=[key for key in ('cpu_seconds','read_bytes','temp_bytes','output_bytes') if totals[key]>caps[key]]
    return dict(status='FIT_FOR_FULL_A1_WITHIN_CAPS_NOT_ACCEPTANCE' if not blockers else 'STOP_A1_ESTIMATE_EXCEEDS_CAP',
        estimated_totals=totals,blocking_resources=blockers,multiplier=2,
        read_model='WHOLE_SHARD_BYTES_PLUS_SCALED_PIPELINE_RESIDUAL_V2' if split_reads else 'LEGACY_MAX_ROW_PART_SCALE_V1',
        phase_caps_unchanged=True,source_accepted=False,execution_approved=False)


def check():
    if (a.RUN/'n01-b2-registration.json').exists():
        # One explicit known successor, NOT latest/glob/fallback selection.
        from tools.okx_overnight import n02_b2_handoff as successor
        activation=json.loads((a.RUN/'activation.json').read_bytes());a.validate_activation(activation,now=time.time())
        docker=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',successor.CID],text=True,timeout=20))[0]
        return successor.verify(OUTPUT,a.RUN,docker,image=IMAGE)
    require(not (a.RUN/'n01-a1-failure.json').exists(),'N02_RETAIN_FAILED_N01_NO_ACCEPTANCE')
    activation=json.loads((a.RUN/'activation.json').read_bytes());a.validate_activation(activation,now=time.time())
    reg=json.loads((a.RUN/'n01-a1-registration.json').read_bytes())
    require(sha(a.RUN/'activation.json')==reg['activation_sha256'] and
        sha(a.RUN/'n01-a1-source.zip')==reg['source_zip_sha256'],'N02_APPROVED_FROZEN_CAPTURE')
    launch=json.loads((a.RUN/'n01-a1-launch.json').read_bytes())
    docker=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',launch['container_id']],text=True,timeout=20))[0]
    observed=terminal(docker,reg,launch)
    if observed['status'].startswith('WAIT_'):return observed
    require(not (a.RUN/'n01-a1-failure.json').exists() and
        sha(OUTPUT/'registration.json')==n01.PINS['registration.json'] and
        sha(S1/'result.json')==n01.PINS['s1/result.json'],'N02_ORIGINAL_INPUTS')
    def read(path):
        require(path.resolve()==path and path.stat().st_size<=4*1024**2,'N02_BOUNDED_METADATA')
        raw=path.read_bytes();return json.loads(raw),hashlib.sha256(raw).hexdigest()
    original=json.loads((OUTPUT/'registration.json').read_bytes())
    result,result_sha=read(a.RUN/'n01-a1-result.json')
    checkpoint,checkpoint_sha=read(OUTPUT/'n01-a1-checkpoint.json')
    return dict(completed(result,checkpoint,original,reg,observed),observed=observed,
        result_sha256=result_sha,checkpoint_sha256=checkpoint_sha,runtime_writes=0,
        next_gate='BIND_FINAL_SIZES_AND_INCLUDED_FULL_PIPELINE_PILOT')


if __name__=='__main__':print(json.dumps(check(),sort_keys=True))
