"""Metadata-only settlement for the SAME completed N204 canary, no worker.

Retains both starts and the original clock. No HTTP, data conversion,
publication, daemon, restart, cleanup or environment changes.
"""
import argparse
import json
import os
from pathlib import Path
import resource
import subprocess
import time

from collectors.okx.numeric_archive import sha, atomic_json
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight import night_n2_incremental as inc, night_n2 as n, a1_meter as meter
from tools.okx_overnight.n04_budget import DailyLedger, costs
from tools.okx_overnight.n04_wire import digest

RESULT_SHA='e3107695db95571e5b837d74d0ebe3ebadd695f704ed448878aaf54115dd62d0'
RESERVATION=inc.ROOT/'finalization-reservation.json'
LIMITS=costs(cpu_millis=60000,wall_millis=600000,read_bytes=128*n.MIB,output_bytes=32*n.MIB)


def proof():
    n.require(not (inc.ROOT/'execution-profile-audit.json').exists(),
        'N204_DATA_CHECKS_NOT_EXECUTION_PROFILE_QUALIFICATION_DO_NOT_RECLOSE')
    n.require(os.getuid()==1000 and os.environ.get(n.APPROVAL_ENV)==n.OWNER_REPLY
        and time.time()<inc.DEADLINE-60,'N204_METADATA_SAME_APPROVAL_AND_CLOCK')
    n.require(sha(inc.OUT/'result.json')==RESULT_SHA
        and sha(n.RUNTIME/'storage/_primus_metadata/release_manifest.json')==inc.MANIFEST_SHA,
        'N204_SAME_CANARY_RESULT_AND_UNCHANGED_MANIFEST')
    result=json.loads((inc.OUT/'result.json').read_bytes())
    tests=json.loads((inc.OUT/'tests.json').read_bytes())
    started=json.loads((inc.OUT/'started.json').read_bytes())
    n.require(result['status']=='N204_VENUE_PRIVATE_CANARY_PASS_NOT_COMMISSIONED'
        and result['daily']['pending_reservations']==0 and tests==dict(tests=74,failures=0,
            errors=0,skipped=0,fixture_network='DENIED') and started['ordinal']==2
        and sum(r['rows'] for r in result['reports'])==3500
        and sum(r['overlap_rows'] for r in result['reports'])==45,
        'N204_ACTUAL_MATCHING_TEST_AND_CANARY_PROOF')
    terminal=subprocess.check_output(['systemctl','show',started['scope'],
        '-p','LoadState','-p','ActiveState'],text=True,timeout=10)
    n.require('ActiveState=inactive' in terminal,'N204_SAME_WORKER_ALREADY_STOPPED')
    timers={}
    for name in ('eth-rest','eth-archive','venue'):
        unit='primus-hmd-okx-n2-'+name+'.timer'
        state=subprocess.check_output(['systemctl','show',unit,'-p','LoadState','-p','ActiveState'],
            text=True,timeout=10)
        n.require('LoadState=not-found' in state and 'ActiveState=inactive' in state,
            'N204_NO_UNCOMMISSIONED_TIMER')
        timers[unit]=state
    return result,terminal,timers


def main(mode):
    os.umask(0o027);resource.setrlimit(resource.RLIMIT_CPU,(10,15))
    result,terminal,timers=proof();clock=lambda:int(time.time()*1000)
    with DailyLedger((inc.ROOT/'shared-daily.sqlite').resolve(),
        binding=digest([n.PROPOSAL_SHA,inc.ACTIVATION_SHA,'N204_SHARED']),
        now_ms=clock(),policy_digest=inc.policy_sha()) as ledger:
        if mode=='reserve':
            n.require(not RESERVATION.exists(),'N204_ONE_METADATA_FINALIZATION_RESERVATION')
            reservation=ledger.reserve(kind='work',cycle=digest(['N204','metadata-finalization-v1']),
                item=digest(['N204','retained-evidence-docs']),limits=LIMITS,now_ms=clock())
            exclusive_json(RESERVATION,dict(reservation=reservation,epoch=time.time(),
                same_result_sha256=RESULT_SHA,same_clock=inc.DEADLINE,additional_workers=0,
                scope_terminal=terminal,timers=timers))
            print(json.dumps({**reservation,'status':'N204_METADATA_COST_RESERVED_NO_WORKER'}))
            return
        receipt=json.loads(RESERVATION.read_bytes());reservation=receipt['reservation']
        allocation=meter.allocation(inc.ROOT.resolve())
        n.require(all(result['daily']['charged'][k]+LIMITS[k]<=n.CAPS['N204'][
            {'cpu_millis':'cpu_seconds','wall_millis':'wall_seconds'}.get(k,k)]*
            (1000 if k in {'cpu_millis','wall_millis'} else 1)
            for k in ('cpu_millis','wall_millis','read_bytes','output_bytes')),
            'N204_FINALIZATION_WITHIN_SAME_FINITE_CAPS')
        # Full conservative reservation is charged, not a claim of CPU used.
        ledger.settle(reservation['token'],actual=LIMITS,
            growth_bytes=allocation['output_bytes']+64*n.MIB//1024,now_ms=clock())
        report=ledger.report(now_ms=clock())
        n.require(report['pending_reservations']==0,'N204_ALL_KNOWN_COSTS_SETTLED')
        payload=dict(status='N204_PRIVATE_VENUE_CANARY_CLOSED_NOT_COMMISSIONED',
            result_sha256=RESULT_SHA,source_zip_sha256=sha(inc.OUT/'source.zip'),
            recorded_epoch=time.time(),deadline_epoch=inc.DEADLINE,
            terminal=dict(exec_tool_chunk_id='478f86',actual_exec_exit_code=0,scope=terminal,
                memory_guard_last_checked_oom_kill=0),worker_starts_total=2,
            matching_tests=74,native_rows=3500,overlap_rows=45,requests=25,response_bytes=236401,
            daily=report,physical_allocation=allocation,metadata_cost_basis='FULL_CONSERVATIVE_RESERVATION',
            timers=timers,persistent_updater=False,published_manifest_sha256=inc.MANIFEST_SHA,
            nonbook_archive_canary='BLOCKED_N201_FIT_STOP',n205='NOT_STARTED_PREREQUISITES_NOT_PASS',
            raw_deleted=0,bytes_reclaimed=0,environment_changed=False)
        exclusive_json(inc.ROOT/'completion.json',payload)
        progress=json.loads((n.RUN/'progress.json').read_bytes())
        progress['stages'].update(N204='PRIVATE_CORE5_VENUE_CANARY_PASS_NOT_COMMISSIONED',
            N205='BLOCKED_N201_FULL_ACCEPTANCE_AND_N204_NO_FETCH')
        progress.update(status='N2_THREE_VENUE_DATASETS_PUBLIC_VENUE_CANARY_PASS_NONBOOK_FIT_STOP',
            n204_completion_sha256=sha(inc.ROOT/'completion.json'),
            next_action='RETAIN_CHECKPOINTS_NO_MORE_N201_N204_STARTS_NO_UNCOMMISSIONED_TIMER',
            epoch=time.time())
        atomic_json(n.RUN/'progress.json',progress)
        print(json.dumps(payload))


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('mode',choices=('reserve','finish'))
    main(parser.parse_args().mode)
