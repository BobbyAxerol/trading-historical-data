"""Pure dimensional resource plan from complete CAL1 physical-file samples.

No receipt edits, runtime writes, launcher or grant. Estimates are not measured
consumption or promises of SQL completion. Temp planning uses a whole-stage
hard envelope enforced by the unchanged pipeline AND outer aggregate meter.
"""
import math

from collectors.okx.nonbook_t1 import require

MIB, GIB = 1024**2, 1024**3


def fit(bound, measurements, database_sizes, *, already_cpu, already_reads,
        allocated, clone_bytes, verification_reads, controller_read_reserve,
        pipeline_temp_cap, caps, prefix_rows=0):
    require(set(bound['groups']) == set(measurements) == set(database_sizes)
        and len(measurements) == 8, 'A1_FIT_EIGHT_WHOLE_SAMPLES')
    require(len(bound['artifacts']) == 248 and all(type(caps[k]) is int and caps[k] > 0
        for k in ('cpu_seconds', 'read_bytes', 'output_bytes', 'temp_bytes'))
        and type(pipeline_temp_cap) is int and pipeline_temp_cap > GIB,
        'A1_FIT_EXPLICIT_FINITE_INPUTS_CAPS')
    require(all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in
        (already_cpu, already_reads, clone_bytes, verification_reads, controller_read_reserve,
         allocated['temp_bytes'], allocated['output_bytes'])), 'A1_FIT_REAL_NONNEGATIVE_COSTS')
    cpu = final_reads = other_reads = output = durable_db = 0
    remaining = {k: g['rows'] for k, g in bound['groups'].items()}
    require(type(prefix_rows) is int and 0 <= prefix_rows <= sum(remaining.values()),
        'A1_FIT_EXACT_PREFIX_ROWS')
    left = prefix_rows
    if left:
        require(all(a.get('group') in remaining and type(a.get('rows')) is int and a['rows'] > 0
            for a in bound['artifacts']), 'A1_FIT_ORDERED_PREFIX_ATTRIBUTION')
        for item in bound['artifacts']:
            take = min(left, item['rows']); remaining[item['group']] -= take; left -= take
        require(left == 0 and min(remaining.values()) >= 0, 'A1_FIT_PREFIX_GROUP_COUNTS')
    source_bytes = sum(g['parquet_bytes'] for g in bound['groups'].values())
    receipt_bytes = sum(a['receipt_signature'][2] for a in bound['artifacts'])
    for key, group in bound['groups'].items():
        own = measurements[key]; sample = own['measured']; components = own['components']
        require(all(type(sample[k]) in (int, float) and math.isfinite(sample[k]) and sample[k] >= 0
            for k in ('ingest_cpu_seconds', 'finalize_cpu_seconds', 'finalize_read_bytes',
                'read_charged_bytes', 'canonical_payload_bytes'))
            and type(components['ingest_other_read_bytes']) is int
            and components['ingest_other_read_bytes'] >= 0, 'A1_FIT_FINITE_MEASURED_COSTS')
        require(sample['status'] == 'MEASUREMENT_ONLY_NOT_ACCEPTANCE'
            and sample['source_parts'] == 1 and sample['source_rows'] == own['part']['rows']
            == components['complete_physical_rows'] and sample['source_rows'] > 0
            and components['physical_input_bytes'] == own['part']['bytes']
            and sample['source_part_read_bytes'] == 3*own['part']['bytes']
            and type(database_sizes[key]) is int and database_sizes[key] > 0,
            'A1_FIT_COMPLETE_PHYSICAL_DENOMINATOR')
        factor = group['rows']/sample['source_rows']
        cpu += sample['ingest_cpu_seconds']*remaining[key]/sample['source_rows']
        cpu += sample['finalize_cpu_seconds']*factor
        final_reads += sample['finalize_read_bytes']*factor
        other_reads += components['ingest_other_read_bytes']*factor
        output += sample['canonical_payload_bytes']*factor
        durable_db += database_sizes[key]*factor
    # S1 additional1m rows are not free; use the worst observed complete-group
    # per-row CPU/read/payload, with the same2x margin as the eight groups.
    s1_rows = 6*43201
    def rate(field):
        return max(m['measured'][field]/m['measured']['source_rows'] for m in measurements.values())
    extra_cpu = s1_rows*max((m['measured']['ingest_cpu_seconds']+m['measured']['finalize_cpu_seconds'])
        /m['measured']['source_rows'] for m in measurements.values())
    extra_reads = s1_rows*rate('read_charged_bytes')
    extra_output = s1_rows*rate('canonical_payload_bytes')
    # clone_pair reserves3 complete DB/WAL passes. Verification and bounded
    # benchmark/reference reads stay separate, never row-scaled a second time.
    estimate = dict(cpu_seconds=already_cpu+2*(cpu+extra_cpu)+600,
        read_bytes=already_reads+controller_read_reserve+3*clone_bytes+verification_reads
            +2*(3*source_bytes+2*receipt_bytes+other_reads+final_reads+extra_reads)+16*GIB,
        output_bytes=allocated['output_bytes']+2*(output+extra_output)+256*MIB,
        temp_bytes=allocated['temp_bytes']+pipeline_temp_cap+GIB)
    # This is a safe hard temp envelope, not a linear extrapolation of small
    # fixed DB/WAL peaks. Require2x durable-DB growth to fit with>=32GiB spill
    # headroom; the full query may still fail safely inside its enforced cap.
    required_working = 2*durable_db+32*GIB+GIB
    blocking = [k for k, value in estimate.items() if value > caps[k]]
    if required_working > pipeline_temp_cap: blocking.append('durable_db_plus_spill_headroom')
    return dict(status='RESUME_FINITE_FIT_PASS_NOT_ACCEPTANCE' if not blocking else 'RESUME_FIT_STOP',
        estimated_totals=estimate, blocking_resources=blocking, multiplier=2,
        physical_source_bytes=source_bytes, physical_receipt_bytes=receipt_bytes,
        modeled_durable_db_bytes=durable_db, required_working_bytes=required_working,
        pipeline_temp_hard_cap=pipeline_temp_cap,
        temp_basis='ENFORCED_WHOLE_STAGE_ENVELOPE_NOT_ROW_SCALED_WAL_PEAK',
        spill_headroom_bytes=32*GIB, spill_completion_guaranteed=False,
        prefix_value_comparison_repeated=False, source_accepted=False,
        remaining_ingest_rows_by_group=remaining, all_prior_costs_preserved=True)
