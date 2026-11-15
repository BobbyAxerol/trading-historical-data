"""Measured sequential wall admission; no runner, clock, grant or acceptance.

CPU/read/temp/output fit does not prove that a fixed deadline fits. Require
separate pinned wall measurements for every remaining stage; never divide
single-thread Python work by the requested CPU cap. Callers must authenticate
the measurements/counts and combine this check with all existing resource,
profile, source and authority gates. No frozen controller imports this yet.
"""
import math

from collectors.okx.nonbook_t1 import require

STAGES = ('input_verification', 'normalization', 'reconciliation_sort',
          'canonical_write_readback', 'benchmark', 'controller_settlement')
FIELDS = frozenset(('measurement_sha256', 'measurement_kind', 'measured_units',
                    'remaining_units', 'elapsed_wall_seconds', 'cpu_seconds'))
KINDS = frozenset(('WHOLE_PHYSICAL_PART', 'BOUNDED_STAGE'))


def _finite(value, *, positive=False):
    return (type(value) in (int, float) and math.isfinite(value)
            and (value > 0 if positive else value >= 0))


def fit(stages, *, now_epoch, deadline_epoch, worker_cpus,
        reserve_seconds=60, multiplier=2):
    """Estimate sequential work against the ORIGINAL deadline, not a new clock.

    Missing wall facts refuse admission rather than using CPU-seconds as wall
    seconds. Completed stages remain explicit with remaining_units=0. Counts
    must include every still-required prefix check and the full final sort,
    output/readback, benchmark and settlement; this function cannot certify
    caller-supplied counts or replace the actual hard watchdog.
    """
    require(type(stages) is dict and set(stages) == set(STAGES),
            'A1_WALL_ALL_SIX_STAGES_REQUIRED')
    require(_finite(now_epoch, positive=True) and _finite(deadline_epoch, positive=True)
            and type(worker_cpus) is int and worker_cpus in (1, 2),
            'A1_WALL_ORIGINAL_FINITE_CLOCK_AND_CPU_PROFILE')
    require(type(reserve_seconds) is int and 60 <= reserve_seconds <= 86400
            and _finite(multiplier, positive=True) and 2 <= multiplier <= 10,
            'A1_WALL_NO_MARGIN_OR_FINALIZATION_RESERVE_DISCOUNT')
    estimated = 0.0
    details = {}
    for name in STAGES:
        item = stages[name]
        require(type(item) is dict and set(item) == FIELDS,
                'A1_WALL_EXACT_MEASURED_STAGE')
        pin = item['measurement_sha256']
        require(type(pin) is str and len(pin) == 64
                and all(c in '0123456789abcdef' for c in pin)
                and item['measurement_kind'] in KINDS,
                'A1_WALL_PINNED_MEASUREMENT_KIND')
        require(type(item['measured_units']) is int and 0 < item['measured_units'] <= 2**63-1
                and type(item['remaining_units']) is int and 0 <= item['remaining_units'] <= 2**63-1
                and _finite(item['elapsed_wall_seconds'], positive=True)
                and _finite(item['cpu_seconds']), 'A1_WALL_REAL_POSITIVE_MEASURED_DENOMINATOR')
        parallelism = item['cpu_seconds']/item['elapsed_wall_seconds']
        require(math.isfinite(parallelism) and parallelism <= worker_cpus + .1,
                'A1_WALL_MEASURED_CPU_NOT_PRIOR_CHARGES_OR_DIFFERENT_PROFILE')
        seconds = (item['elapsed_wall_seconds']
                   * (item['remaining_units']/item['measured_units']) * multiplier)
        require(math.isfinite(seconds), 'A1_WALL_FINITE_STAGE_ESTIMATE')
        estimated += seconds
        details[name] = dict(measurement_sha256=pin,
            measurement_kind=item['measurement_kind'], remaining_units=item['remaining_units'],
            estimated_wall_seconds=seconds, observed_cpu_parallelism=parallelism)
    require(math.isfinite(estimated), 'A1_WALL_FINITE_TOTAL_ESTIMATE')
    available = deadline_epoch-now_epoch-reserve_seconds
    fits = available > estimated  # equality leaves no room before the hard fence
    return dict(status='MEASURED_WALL_FIT_NOT_ACCEPTANCE' if fits else 'WALL_ADMISSION_STOP',
        blocking_resources=[] if fits else ['wall_seconds'],
        original_deadline_epoch=deadline_epoch, observed_now_epoch=now_epoch,
        finalization_reserve_seconds=reserve_seconds, multiplier=multiplier,
        available_work_wall_seconds=available, estimated_work_wall_seconds=estimated,
        stage_estimates=details, cpu_cap_divisor_used=False,
        independent_resource_fit_required=True, authenticated_measurements_required=True,
        completion_guaranteed=False, source_accepted=False, consumer_released=False,
        runtime_started=False, prior_budgets_reset=False)
