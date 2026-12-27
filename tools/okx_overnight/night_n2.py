"""Owner-approved N2 identity, finite budgets and pure successor rules.

No activation, queue, worker, source mutation or publication on import.
Expired N/C receipts remain immutable.  Derived stages debit predecessor costs;
this module cannot manufacture a successful terminal or reset a stage clock.
"""
from copy import deepcopy
import hashlib
import json
import math
from pathlib import Path

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
RUN = RUNTIME / 'state/okx_historical/phase_n2_overnight/20261114-N2-v1'
PROPOSAL = 'OKX_NIGHT_N2_APPROVAL_PACKET_20261114.md'
PROPOSAL_SHA = '52cc69becb4896f61d2dc52b816852f97f1e6bd8b942f32c6a46b24837d1d3d3'
PROPOSAL_COMMIT = 'e36e5f2811656933deb00d9139e44936a934d71d'
OWNER_REPLY = 'Duyệt toàn bộ N2 và bắt đầu goal'
APPROVAL_ENV = 'PRIMUS_HMD_OKX_N2_20261114_APPROVED'
GOAL_STARTED = 1794590156  # Actual create_goal, 00:15:56 Asia/Saigon 14 Nov.
LATEST_ACTIVATION = 1794610800  # 06:00 VN 14 Nov / 23:00 UTC 13 Nov.
HARD_DEADLINE = 1794661200  # 20:00 VN 14 Nov / 13:00 UTC 14 Nov.
DEADLINE = min(GOAL_STARTED + 14 * 3600, HARD_DEADLINE)
BOOT = '256e89c6-ea8a-4619-bcf8-52181dd05cd5'
MANIFEST = '4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8'
GIB, MIB = 1024 ** 3, 1024 ** 2
CAPS = {
    'F0': dict(cpus=1, memory_bytes=GIB, wall_seconds=600, cpu_seconds=120,
               read_bytes=64*MIB, temp_bytes=0, output_bytes=64*MIB),
    'A1': dict(cpus=2, memory_bytes=4*GIB, wall_seconds=10800, cpu_seconds=15000,
               read_bytes=256*GIB, temp_bytes=64*GIB, output_bytes=24*GIB),
    'V04': dict(cpus=1, memory_bytes=2*GIB, wall_seconds=1200, cpu_seconds=600,
                read_bytes=8*GIB, temp_bytes=GIB, output_bytes=256*MIB),
    'N202': dict(cpus=2, memory_bytes=2*GIB, wall_seconds=2700, cpu_seconds=2400,
                 read_bytes=32*GIB, temp_bytes=8*GIB, output_bytes=4*GIB),
    'N203': dict(cpus=1, memory_bytes=2*GIB, wall_seconds=3600, cpu_seconds=3600,
                 read_bytes=128*GIB, temp_bytes=GIB, output_bytes=GIB),
    'N204': dict(cpus=1, memory_bytes=2*GIB, wall_seconds=2700, cpu_seconds=1800,
                 read_bytes=16*GIB, temp_bytes=GIB, output_bytes=GIB,
                 requests=1200, response_bytes=128*MIB),
    'N205': dict(cpus=2, memory_bytes=4*GIB, wall_seconds=5400, cpu_seconds=7200,
                 read_bytes=64*GIB, temp_bytes=16*GIB, output_bytes=24*GIB,
                 raw_bytes=8*GIB, parquet_and_temp_bytes=16*GIB,
                 requests=60, response_bytes=8*GIB),
    'COORDINATOR': dict(cpus=.25, memory_bytes=256*MIB,
                        wall_seconds=14*3600, cpu_seconds=120,
                        read_bytes=64*MIB, temp_bytes=0, output_bytes=64*MIB),
}


class N2Error(RuntimeError):
    pass


def require(condition, reason):
    if not condition:
        raise N2Error(reason)


def encoded(document):
    return json.dumps(document, sort_keys=True, separators=(',', ':'),
                      allow_nan=False).encode()


def digest(document):
    return hashlib.sha256(encoded(document)).hexdigest()


def finite(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def activation(inputs, source_pins, *, registered_epoch):
    require(finite(registered_epoch) and GOAL_STARTED <= registered_epoch < LATEST_ACTIVATION,
            'N2_ONE_FINITE_ACTIVATION_WINDOW')
    require(type(inputs) is dict and type(source_pins) is dict and source_pins,
            'N2_RETAINED_INPUT_AND_SOURCE_PINS_REQUIRED')
    return dict(schema='HMD_OKX_N2_ACTIVATION_V1', status='OWNER_APPROVED_ACTIVE',
                owner_reply=OWNER_REPLY, proposal_sha256=PROPOSAL_SHA,
                proposal_commit=PROPOSAL_COMMIT,
                goal_thread_id='019ff976-bef9-7382-b1a7-9181e9354e14',
                activation_epoch=GOAL_STARTED, registered_epoch=registered_epoch,
                deadline_epoch=DEADLINE, clock_domain=BOOT,
                inputs=deepcopy(inputs), source_sha256=deepcopy(source_pins),
                caps=deepcopy(CAPS), max_starts_per_stage=2,
                max_fixture_exceptions=6, exception_wall_seconds=300,
                exception_cpu_seconds=240, exception_output_bytes=16*MIB,
                finite_cpu_ceiling=30840, finite_read_bytes=int(504.125*GIB),
                finite_output_bytes=int(54.375*GIB),
                volume_reservation_bytes=208*GIB, root_new_bytes_cap=128*MIB,
                prior_budgets_reset=False, old_receipts_mutated=False,
                raw_deleted=0, consumer_released=False)


def validate_activation(document, *, now):
    expected = activation(document['inputs'], document['source_sha256'],
                          registered_epoch=document['registered_epoch'])
    require(document == expected and finite(now)
            and GOAL_STARTED <= now < DEADLINE-60, 'N2_PINNED_ACTIVATION_AND_DEADLINE')
    return document['deadline_epoch']


def successor_clock(stage, *, now, predecessor=None):
    """Reuse an actual old stage start; waiting alone did not start a stage."""
    require(stage in CAPS and stage != 'COORDINATOR' and finite(now), 'N2_STAGE')
    start = now if predecessor is None else predecessor['budget_started_epoch']
    require(finite(start) and start <= now < DEADLINE-60, 'N2_MONOTONIC_PREDECESSOR_CLOCK')
    deadline = min(start+CAPS[stage]['wall_seconds'], DEADLINE)
    require(now < deadline-60, 'N2_NO_RESTART_AFTER_STAGE_WALL_CAP')
    return dict(stage=stage, budget_started_epoch=start, deadline_epoch=deadline,
                previous_clock_retained=predecessor is not None)


def remaining(stage, charged):
    """Never refund costs from a failed worker or new source generation."""
    require(stage in CAPS and type(charged) is dict, 'N2_EXACT_STAGE_COSTS')
    result = {}
    for key in ('cpu_seconds', 'read_bytes', 'temp_bytes', 'output_bytes',
                'requests', 'response_bytes'):
        if key not in CAPS[stage]:
            continue
        used = charged.get(key, 0)
        require(finite(used) and used <= CAPS[stage][key], 'N2_EXHAUSTED_OR_UNKNOWN_COST:'+key)
        result[key] = CAPS[stage][key]-used
    return result


def retry_allowed(stage, *, starts, terminal, costs_settled, reason, now, clock):
    require(stage in CAPS and stage != 'COORDINATOR' and type(starts) is int
            and starts == 1 and terminal is True and costs_settled is True,
            'N2_ONLY_ONE_SETTLED_CORRECTIVE_RETRY')
    allowed = {'HARNESS_IMPORT', 'HARNESS_NAMESPACE', 'REPORT_COMPOSITION',
               'PHYSICAL_SAME_MOUNT_PATH', 'STREAMING_BATCH', 'SQLITE_WITHIN_CAP'}
    require(reason in allowed and finite(now) and now < min(clock['deadline_epoch'], DEADLINE)-60,
            'N2_TECHNICAL_ALLOWLIST_SAME_CLOCK_ONLY')
    return True


def c_admission(state, files):
    """Read-only dispatch; never stop C's still-live queued/running unit."""
    require(type(state) is dict and type(files) is set, 'N2_C_STATE')
    if state['ActiveState'] in {'active', 'activating', 'deactivating'}:
        return 'OBSERVE_C_WORKER' if 'controller-started.json' in files else 'OBSERVE_C_QUEUE'
    if 'completion.json' in files:
        return 'VERIFY_AND_ADOPT_C_RESULTS'
    return 'VERIFY_C_TERMINAL_AND_REMAINING_CAPS'
