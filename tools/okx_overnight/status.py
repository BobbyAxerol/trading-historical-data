"""Sanitized packet-N metadata heartbeat; no payload scan, retry or phase launch."""
import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import time

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import authority as a
from tools.run_okx_nonbook_t1_20261112 import OUTPUT


def capture_costs(state,progress,receipt,*,prior_cpu):
    """A terminal receipt supersedes a possibly stale progress sample.

    Missing/invalid terminal accounting is UNKNOWN, conservatively charged at
    the phase ceiling, never presented as a measured zero or a retry grant.
    A receipt written before actual process exit is not yet settled accounting.
    """
    previous=progress['total_cpu_seconds_charged']
    require(type(previous) in (int,float) and math.isfinite(previous)
        and previous>=prior_cpu,'N_STATUS_FINITE_MONOTONIC_PROGRESS_CPU')
    if state['Running']:
        return dict(cpu_seconds_charged=previous,terminal_accounting_complete=False,
            cpu_accounting_basis='LIVE_PROCESS_PROGRESS_LOWER_BOUND')
    known=not any(state[key] for key in ('OOMKilled','Dead','Restarting')) and not state['Error']
    known=known and isinstance(receipt,dict)
    if known:
        wanted='N01_ALL248_PRIVATE_NUMERIC_CANDIDATES' if state['ExitCode']==0 else 'STOPPED_RETAINED_NO_IMPLICIT_RETRY'
        value=receipt.get('total_cpu_seconds_charged')
        known=receipt.get('status')==wanted and type(value) in (int,float) and math.isfinite(value) and value>=prior_cpu
    if not known:
        return dict(cpu_seconds_charged=max(previous,60000),terminal_accounting_complete=False,
            cpu_accounting_basis='TERMINAL_ACCOUNTING_UNAVAILABLE_CEILING_CHARGED_NOT_MEASURED')
    return dict(cpu_seconds_charged=math.ceil(max(previous,value))+2,terminal_accounting_complete=True,
        cpu_accounting_basis='TERMINAL_RECEIPT_AND_PROGRESS_MAX_PLUS_2S_FINALIZATION_RESERVE')


def report(activation,registration,launch,state,progress,checkpoint,*,now,terminal_receipt=None):
    require(registration['activation_sha256'] and launch['container_id']
        and progress['total_cpu_seconds_charged']>=registration['deadline_amendment']['prior_cpu_seconds_charged'],
        'N_STATUS_CAPTURE_AUTHORITY')
    failed=bool(state['OOMKilled'] or state['Dead'] or state['Error'] or state['Restarting'])
    if state['Running']:status='RUNNING_N01_NO_EXTRA_BATCH'
    elif failed or state['ExitCode']!=0:status='STOPPED_N01_RETAIN_CHECKPOINT_AND_COSTS'
    else:status='N01_TERMINAL_REQUIRES_248_AND_ACCEPTANCE_HANDOFF'
    costs=capture_costs(state,progress,terminal_receipt,
        prior_cpu=registration['deadline_amendment']['prior_cpu_seconds_charged'])
    return dict(status=status,asof_epoch=now,activation_epoch=a.ACTIVATED,deadline_epoch=a.DEADLINE,
        n01_deadline_epoch=registration['deadline_amendment']['deadline_epoch'],
        container_id=launch['container_id'],container_running=state['Running'],oom_killed=state['OOMKilled'],
        completed_files=progress['completed_files'],expected_files=248,
        **costs,
        cpu_seconds_ceiling=60000,output_bytes=progress['output_bytes'],
        output_accounting_basis='LAST_WORKER_TREE_SAMPLE_NOT_FINAL_RETAINED_ALLOCATION',
        committed_checkpoint_network=dict(attempts=checkpoint['http_attempts'],
            response_bytes=checkpoint['response_charged_bytes'],captured_files=checkpoint['captured_files']),
        network_counters_basis='LAST_COMMITTED_CHECKPOINT_LOWER_BOUND_NOT_LIVE_TRANSPORT_LEDGER',
        progress_updated_at=progress['updated_at'],source_head=registration['head'],
        source_zip_sha256=registration['source_zip_sha256'],new_worker_starts=1,
        n02_status='WAIT_CLEAN248_GATE',n03_status='WAIT_A1_PASS',n04_status='NOT_COMMISSIONED',
        n05_status='NOT_STARTED',consumer_released=False,raw_deleted=0,old_budgets_reset=False,
        b0_status='pass_with_accepted_waivers')


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--write-approved',action='store_true')
    args=parser.parse_args()
    activation=json.loads((a.RUN/'activation.json').read_bytes())
    registration=json.loads((a.RUN/'n01-a1-registration.json').read_bytes())
    require(sha(a.RUN/'activation.json')==registration['activation_sha256'],'N_STATUS_ACTIVATION_PIN')
    launch=json.loads((a.RUN/'n01-a1-launch.json').read_bytes())
    docker=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',launch['container_id']],text=True,timeout=20))[0]
    require(docker['Id']==launch['container_id'] and docker['Image']==activation['inputs']['image']
        and docker['RestartCount']==0,'N_STATUS_CONTAINER_IDENTITY')
    progress=json.loads((a.RUN/'n01-a1-progress.json').read_bytes())
    checkpoint=json.loads((OUTPUT/'n01-a1-checkpoint.json').read_bytes())
    receipt=None;receipt_sha=None
    if not docker['State']['Running']:
        name='n01-a1-result.json' if docker['State']['ExitCode']==0 else 'n01-a1-failure.json'
        path=a.RUN/name
        if path.exists():
            require(path.resolve()==path and path.is_file() and not path.is_symlink()
                and 0<path.stat().st_size<=4*1024**2,'N_STATUS_BOUNDED_TERMINAL_METADATA')
            raw=path.read_bytes();receipt=json.loads(raw)
            receipt_sha=__import__('hashlib').sha256(raw).hexdigest()
    value=report(activation,registration,launch,docker['State'],progress,checkpoint,now=time.time(),terminal_receipt=receipt)
    value['terminal_receipt_sha256']=receipt_sha
    if args.write_approved:
        require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved','N_STATUS_OWNER_GRANT')
        a.validate_activation(activation,now=time.time())
        ledger=json.loads((a.RUN/'n01-ledger.json').read_bytes())
        require(value['cpu_seconds_charged']>=ledger['cpu_seconds_charged'],'N_STATUS_MONOTONIC_COSTS')
        ledger.update(status=value['status'],worker_starts=1,cpu_seconds_charged=value['cpu_seconds_charged'],
            asof_epoch=value['asof_epoch'],latest_progress_sha256=sha(a.RUN/'n01-a1-progress.json'),
            launch_sha256=sha(a.RUN/'n01-a1-launch.json'),network_counters_basis=value['network_counters_basis'])
        atomic_json(a.RUN/'n01-ledger.json',ledger);atomic_json(a.RUN/'latest-status.json',value)
    print(json.dumps(value,sort_keys=True))


if __name__=='__main__':main()
