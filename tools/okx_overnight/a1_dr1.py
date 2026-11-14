"""Exact DR1 authority/accounting. Independent read grant, no old-cost refund."""
import datetime as dt
import math
import re
from tools.okx_overnight import a1_full as old
from collectors.okx.nonbook_t1 import require

GIB, MIB = 1024**3, 1024**2
PACKET = 'A1-DR1-20261114'
RUN = old.RUN.parent/'20261114-A1-DR1-v1'
DEADLINE = old.DEADLINE
APPROVAL_ENV = 'PRIMUS_HMD_OKX_A1_DR1_20261114_APPROVED'
PROPOSAL = 'OKX_A1_RECOVERY_PREFLIGHT_20261114.md'
PROPOSAL_COMMIT = '3b46b0d'
PROPOSAL_SHA = 'b7086d9f575835ef4ee930043854f96cb800d0283865fb58b4a32d3bdd3a445c'
OWNER_REPLY = 'Duyệt hết nhé, bạn làm tiếp'
CAPS = dict(old.A1_CAPS, read_bytes=256*GIB, max_starts=1)
CONTROLLER_CPU, CONTROLLER_READ = 1200, 8*GIB
# Non-refundable conservative ceilings for tiny source tests, metadata audit,
# probes and preparation. No heavy/container test start is hidden here.
PREP_CPU, PREP_READ = 1200, GIB
POST_OLD_CPU = 120  # retained 60s audit ceiling plus 60s stdlib/probe reserve
OLD_CID = 'a2d2f3723e67dba4c8343dc2fcf80cce8b65c4d6b43df600a372fc512b2780c1'
OLD_COMPLETION = '68328bc19de3ad1b9e5bfdf39e797746dccf93bcf525d949d1f1dc8405f99fcf'
OLD_REGISTRATION = '04f6a60cce3e73f820bacb1cfaae99cac1a0679707264043c6766f42f122c31e'
OLD_INVENTORY = '0f10e7aa305e2d098ab99cac12427653c216e918106189fe64c238f2c8aba416'
TESTS = old.TESTS + ['tests.test_okx_a1_dr1', 'tests.test_okx_a1_db_prefix']
SOURCE_ROOT = 'tools/okx_overnight/a1_dr1_control.py'


def stopped_cpu_bound(actual):
    state = actual['State']
    require(actual['Id'] == OLD_CID and not state['Running'] and state['Status'] == 'exited'
            and state['ExitCode'] == 137 and state['OOMKilled'] is False and actual['RestartCount'] == 0
            and actual['HostConfig']['NanoCpus'] == 2000000000, 'DR1_EXACT_STOPPED_PREDECESSOR')
    def parse(value):
        require(isinstance(value,str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?Z',value),
                'DR1_EXACT_DOCKER_UTC_TIMESTAMP')
        # Host Python3.10 accepts microseconds, Docker emits nanoseconds.
        compatible=re.sub(r'(\.\d{6})\d+Z$',r'\1Z',value)
        return dt.datetime.fromisoformat(compatible.replace('Z','+00:00')).timestamp()
    seconds = parse(state['FinishedAt'])-parse(state['StartedAt'])
    require(math.isfinite(seconds) and 0 < seconds < 36*3600, 'DR1_VALID_PREDECESSOR_LIFETIME')
    return dict(wall_seconds=seconds, cpu_seconds=math.ceil(seconds*2+0.4),
        basis='FULL_DOCKER_LIFETIME_X2CPU_PLUS_TWO_CGROUP_PERIODS', measured_cpu=False)


def polling_fit(remaining, *, inspect_bytes, host_bytes):
    """30s inspect/60s host; worker retains its independent 10s hard watchdog.

    2x measured CLI cost plus fixed metadata/authority allowance per cycle.
    Charge finalization/bootstrap and prep too. Reject before consuming start.
    """
    require(all(type(v) in (int,float) and math.isfinite(v) and v>0
            for v in (remaining, inspect_bytes, host_bytes)), 'DR1_FINITE_POLLING_MEASUREMENT')
    reads = (math.ceil(remaining/30)+2)*(2*inspect_bytes+128*1024)
    reads += (math.ceil(remaining/60)+2)*(2*host_bytes+128*1024) + 64*MIB
    require(reads <= CONTROLLER_READ, 'DR1_CONTROLLER_POLLING_DOES_NOT_FIT')
    return dict(read_upper_bound=reads, read_cap=CONTROLLER_READ, inspect_seconds=30,
        host_seconds=60, worker_watchdog_seconds=10, measured_cost_multiplier=2)


def remaining_fit(samples, groups, *, prefix_rows, already_cpu, already_reads,
                  allocated, artifacts=None,caps=CAPS):
    """Full output/sort always scale ALL rows, never just the retained suffix.

    Checking the source prefix is already spent at this gate. The conservative
    remaining ingest model uses ALL sample ingest work (not an invented INSERT
    speedup); per-row-group receipt ordering binds how much remains per group.
    """
    require(set(samples) == set(groups) and len(groups) == 8, 'DR1_ALL_EIGHT_MEASUREMENTS')
    total = sum(g['rows'] for g in groups.values())
    require(type(prefix_rows) is int and 0 < prefix_rows <= total+6*43201,
            'DR1_PREFIX_ROWS_FOR_FIT')
    remaining={key:g['rows'] for key,g in groups.items()}
    if artifacts is not None:
        require(len(artifacts)==248 and sum(x['rows'] for x in artifacts)==total,
            'DR1_EXACT_ORDERED_PREFIX_ATTRIBUTION')
        left=min(prefix_rows,total)
        for item in artifacts:
            take=min(left,item['rows']);remaining[item['group']]-=take;left-=take
        require(left==0 and all(v>=0 for v in remaining.values()),'DR1_PREFIX_GROUP_TOTALS')
    cpu = reads = temp = output = 0
    for key, full in groups.items():
        sample = samples[key]
        require(sample['rows'] > 0 and all(sample[k] >= 0 for k in
            ('cpu_seconds','read_bytes','temp_bytes','output_bytes')), 'DR1_REAL_FINITE_SAMPLE')
        factor = full['rows']/sample['rows']
        if artifacts is None:
            cpu += sample['cpu_seconds']*factor;reads += sample['read_bytes']*factor
        else:
            suffix_factor=remaining[key]/sample['rows']
            require(all(type(sample[k]) in (int,float) and math.isfinite(sample[k]) and sample[k]>=0
                for k in ('ingest_cpu_seconds','finalize_cpu_seconds','ingest_read_bytes',
                    'finalize_read_bytes')),'DR1_FRESH_PHASE_MEASUREMENTS_REQUIRED')
            cpu += sample['ingest_cpu_seconds']*suffix_factor+sample['finalize_cpu_seconds']*factor
            reads += sample['ingest_read_bytes']*suffix_factor+sample['finalize_read_bytes']*factor
        temp += max(1,sample['temp_bytes'])*factor
        output += max(1,sample['output_bytes'])*factor
    # Six S1 projections are additional to the eight native archive groups.
    s1_rows=6*43201
    extra_cpu=s1_rows*max(s['cpu_seconds']/s['rows'] for s in samples.values())
    extra_reads=s1_rows*max(s['read_bytes']/s['rows'] for s in samples.values())
    estimates = dict(cpu_seconds=already_cpu+2*(cpu+extra_cpu)+600,
        read_bytes=already_reads+2*(reads+extra_reads)+2*GIB,
        temp_bytes=allocated['temp_bytes']+2*temp+GIB,
        output_bytes=allocated['output_bytes']+2*output+256*MIB)
    blocking = [key for key,value in estimates.items() if value > caps[key]]
    return dict(status='STOP_DR1_REMAINING_FIT' if blocking else 'DR1_REMAINING_FIT_PASS_NOT_ACCEPTANCE',
        estimated_totals=estimates, blocking_resources=blocking, multiplier=2,
        prefix_rows=prefix_rows, full_output_sort_scaled=True, source_accepted=False,
        remaining_rows_by_group=remaining,
        model='FRESH_PHASE_MEASUREMENTS_SUFFIX_INGEST_ALL_ROWS_SORT' if artifacts is not None
            else 'FRESH_EIGHT_GROUP_FULL_PIPELINE_CONSERVATIVE_NO_PREFIX_CPU_REFUND')


def terminal_gate(actual, terminal):
    """No stale progress or zero exit alone can manufacture acceptance."""
    state=actual['State']
    require(state['Status']=='exited' and state['ExitCode']==0 and not state['Error']
        and not any(state[k] for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
        and actual['RestartCount']==0,'DR1_ACTUAL_CLEAN_EXIT')
    require(isinstance(terminal,dict) and terminal.get('status')=='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS'
        and terminal['failure'] is None and terminal['result']['acceptance']['source_rows']==145113167
        and terminal['result']['acceptance']['gap_buckets']==0
        and terminal['result']['acceptance']['expected_intervals_complete'] is True
        and terminal['result']['source_proof_verified'] is True
        and terminal['result']['all248_raw_ledger_part_hashes_verified'] is True
        and terminal['result']['network_requests']==terminal['result']['raw_deleted']==0
        and terminal['consumer_released'] is False,'DR1_FULL_RESULT_REQUIRED')
    require(terminal['cpu_seconds_charged']<=CAPS['cpu_seconds']
        and terminal['read_bytes_charged']<=CAPS['read_bytes']
        and terminal['observed_resources']['temp_bytes']<=CAPS['temp_bytes']
        and terminal['observed_resources']['output_bytes']<=CAPS['output_bytes']
        and terminal['finished_epoch']<=DEADLINE,'DR1_FINAL_ACTUAL_COST_CAPS')
    return True
