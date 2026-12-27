"""Pure corrected prefix-cost arithmetic; NOT source proof or launch authority.

Caller must authenticate the immutable30-day inventory and actual pilot before
using this estimate. No file, payload, provider, ledger or manifest is opened.
Stopped worker protocols remain unchanged; a separately frozen successor may
compose this calculation with all existing native and host admission gates.
"""
import math

GIB = 1024**3
METADATA_RESERVE = 40*GIB
FINALIZATION_WALL_RESERVE = 6300


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def prefix_work(day_index_bytes):
    """Four daily views, one adjacent-day held view/day, one midnight view."""
    _require(type(day_index_bytes) is list and len(day_index_bytes) == 30
             and all(type(n) is int and 0 < n <= 32*1024**2 for n in day_index_bytes),
             'EXACT30_AUTHENTICATED_DAY_SIZES_REQUIRED')
    cumulative, prefix = 0, []
    for size in day_index_bytes:
        cumulative += size
        prefix.append(cumulative)
    # Current held-day index is shared with its prefix, not read twice.
    metadata = 5*sum(prefix)+sum(day_index_bytes[1:])+prefix[1]
    _require(cumulative <= 512*1024**2, 'READER_AUTOMATIC_METADATA_HARD_CAP')
    _require(metadata <= METADATA_RESERVE, 'METADATA_PLAN_EXCEEDS40GIB_RESERVE')
    return dict(selection_calls=151,day_index_bytes=cumulative,
        selection_day_index_read_bytes=metadata,first_day_pilot_index_bytes=5*day_index_bytes[0],
        prefix_work_scale=math.ceil(metadata/(5*day_index_bytes[0])),
        metadata_reserve_bytes=METADATA_RESERVE,inventory_authenticated_by_this_helper=False)


def remaining(*, day_index_bytes, population_scale, charged_cpu_seconds,
              charged_read_bytes, policy_cpu_seconds, payload_cpu_seconds,
              first_day_payload_bytes, two_day_payload_bytes):
    plan = prefix_work(day_index_bytes)
    _require(type(population_scale) is int and 30 <= population_scale <= 30*8192
        and type(charged_read_bytes) is int and charged_read_bytes >= 34*GIB
        and type(first_day_payload_bytes) is type(two_day_payload_bytes) is int
        and 0 < first_day_payload_bytes < two_day_payload_bytes <= 16*GIB,
        'AUTHENTICATED_POPULATION_ORIGINAL_PAYLOAD_AND_DECODE_DEBIT_REQUIRED')
    _require(all(type(n) in (int,float) and math.isfinite(n) and n >= 0 for n in
        (charged_cpu_seconds,policy_cpu_seconds,payload_cpu_seconds))
        and policy_cpu_seconds > 0 and payload_cpu_seconds > 0,'ACTUAL_FINITE_PILOT_REQUIRED')
    scale = max(population_scale,plan['prefix_work_scale'])
    payload_scale = 3*two_day_payload_bytes/first_day_payload_bytes
    cpu = math.ceil(2*(scale*policy_cpu_seconds+payload_scale*payload_cpu_seconds+1500))
    reads = charged_read_bytes+2*(METADATA_RESERVE+24*two_day_payload_bytes)
    return dict(status='CORRECTED_PREFIX_COST_ESTIMATE_NOT_NATIVE_QUALIFICATION',
        **plan,population_scale=population_scale,policy_work_scale=scale,
        payload_scale=payload_scale,remaining_cpu_estimate=cpu,
        worker_total_cpu_estimate=math.ceil(charged_cpu_seconds)+cpu+60,
        worker_total_read_estimate=reads,uncertainty_factor=2,consumer_released=False)


def clock_fit(*, now, worker_end, phase_end, remaining_cpu, wall_cpu_ratio):
    _require(all(type(n) in (int,float) and math.isfinite(n) and n >= 0 for n in
        (now,worker_end,phase_end,remaining_cpu,wall_cpu_ratio))
        and worker_end < phase_end and wall_cpu_ratio >= 1,
        'FINITE_FIXED_CLOCK_AND_MEASURED_WALL_RATIO_REQUIRED')
    wall = math.ceil(remaining_cpu*wall_cpu_ratio)
    worker_ok = now+wall < worker_end-60
    phase_ok = now+wall+FINALIZATION_WALL_RESERVE < phase_end-60
    return dict(status='FIT_ESTIMATE_ONLY_NOT_ADMISSION' if worker_ok and phase_ok
        else 'DOES_NOT_FIT_FIXED_CLOCK',worker_fit=worker_ok,phase_fit=phase_ok,
        evaluated_epoch=now,worker_end_epoch=worker_end,phase_end_epoch=phase_end,
        remaining_wall_estimate=wall,worker_wall_available=worker_end-now,
        finalization_wall_reserve=FINALIZATION_WALL_RESERVE,clocks_renewed=False)
