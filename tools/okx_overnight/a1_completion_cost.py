"""Whole remaining A1 -> release cost PROPOSAL, never runtime admission.

Only pinned small JSON metadata is read by --report. No native engines,
market payload, database connection, worker, clock renewal or publication.
Measured projections, historical upper-bound reserves and hard disk envelopes
are deliberately separate; unknown full-density spill is not a measurement.
"""
import hashlib
import json
import math
from pathlib import Path
import sys

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.a1_final_gate import screen

MIB, GIB = 1024**2, 1024**3
ROOT = Path('/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance')
PINS = {
    '20261114-A1-full-v1/bulk/a1/input-inventory.json': '0f10e7aa305e2d098ab99cac12427653c216e918106189fe64c238f2c8aba416',
    '20261115-A1-M3-r1-v1/out/measurements.json': 'f053a2de7f67712bf71b8306c44c779a2046364f56567e742db32c31e792338a',
    '20261115-A1-M3-r1-v1/control/registration.json': '60b7ea60174ea8047f23367595b067f0c2838f553bc7834cf5739b0f2ca2ad68',
    '20261114-A1-DR3-v1/activation.json': '2e9cc5b5706ef9cca2f449ee56baaac95739c50fc79155372298768a327395c0',
    '20261114-A1-DR2-v1/out/terminal.json': '0eafa481ab0a55c122eb6080ac465dd13496a55579770c5d7b4f1f5aec920a0d',
    '20261114-A1-DR1-v1/out/terminal.json': 'd1a86e858e8cb1be344e5400c5d96bcfe80ff5d0d95deb1f4796b026aa4782a1',
    '20261114-A1-DR1-v1/out/prefix-proof.json': 'a3897face5522dc4ccf024b049480984eda30c6cc4b62b2f9920da6d69ac9afe',
    '20261115-A1-FINAL-v1/completion.json': '1ba7525bcabaf9d73f52075bd854e22bd9aaf84316f061edf16f3cbd485ea617',
}
STAGES = ('input_verification', 'normalization', 'prefix_authentication',
          'staging_append', 'reconciliation_checks', 'reconciliation_sort',
          'canonical_write_readback')
PROPOSED = dict(cpu_seconds=140000, wall_seconds=48*3600, read_bytes=2*1024*GIB,
                temp_bytes=128*GIB, output_bytes=24*GIB)
# Inclusive upper bounds, not an automatic amendment of any older packet.
AGGREGATE = dict(cpu_seconds=220000, temp_bytes=192*GIB, output_bytes=28*GIB)


def finite(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def estimate(bound, measurements, selected, *, database_sizes, verification, prefix_run,
             prefix_proof, prior):
    """No prefix savings, no CPU divisor; every remaining stage is charged."""
    screen(bound, measurements, selected, now_epoch=1, deadline_epoch=1+48*3600,
           cpu_cap=140000, cpu_reserved=0)  # reuse actual all-field/sample validation
    require(set(database_sizes) == set(measurements), 'COST_ALL_DATABASE_DENSITIES')
    for terminal in (verification, prefix_run):
        facts = terminal['observed_resources']
        require(all(finite(facts[k]) and facts[k] > 0 for k in
                    ('process_tree_cpu_seconds', 'cgroup_cpu_seconds'))
                and finite(terminal['wall_seconds']) and terminal['wall_seconds'] > 0
                and type(terminal['read_bytes_charged']) is int and terminal['read_bytes_charged'] > 0,
                'COST_ACTUAL_HISTORICAL_RESERVE_COUNTERS')
    require(prefix_proof['status'] == 'EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE'
            and prefix_proof['rows'] == 27876073
            and prefix_proof['input_inventory_sha256'] == PINS[next(iter(PINS))]
            and prefix_proof['consumer_released'] is prefix_proof['original_opened_for_write'] is False,
            'COST_ONLY_GENUINE_HISTORICAL_PREFIX_NOT_CURRENT_DB')
    stages = {name: dict(cpu_seconds=0., wall_seconds=0.) for name in (*STAGES, 'unprofiled_overhead')}
    payload = durable_db = variable_reads = s1_cpu = s1_wall = s1_read = s1_output = 0.
    total_rows = bound['parquet_rows'] + 6*43201
    for group, own in measurements.items():
        variant = own['variants']['batched_prepared_checker']; result = variant['result']
        measured = variant['measurement']; profile = result['stage_measurements']
        require(set(profile) == set(STAGES), 'COST_ALL_EXCLUSIVE_STAGES')
        require(type(database_sizes[group]) is int and database_sizes[group] > 0,
                'COST_REAL_DATABASE_SIZE')
        factor = bound['groups'][group]['rows']/own['rows']
        require(own['rows'] > 1 and total_rows > own['rows'], 'COST_SORT_DENSITY_DENOMINATOR')
        for field in ('cpu_seconds', 'wall_seconds'):
            require(finite(measured[field]) and measured[field] > 0
                    and all(finite(profile[name][field]) for name in STAGES), 'COST_FINITE_EXCLUSIVE_COUNTERS')
            residual = measured[field] - sum(profile[name][field] for name in STAGES)
            require(residual >= -1e-6, 'COST_NO_DOUBLE_COUNTED_STAGE_TIMERS')
            stages['unprofiled_overhead'][field] += 2*max(0, residual)*factor
            for name in STAGES:
                density = math.log2(total_rows)/math.log2(own['rows']) if name == 'reconciliation_sort' else 1
                stages[name][field] += 2*profile[name][field]*factor*density
        receipt_size = bound['measurement'][group]['artifact']['receipt_signature'][2]
        fixed = 3*own['part']['bytes']+2*receipt_size
        require(type(result['read_charged_bytes']) is int and result['read_charged_bytes'] >= fixed
                and finite(result['canonical_payload_bytes']) and result['canonical_payload_bytes'] > 0,
                'COST_PHYSICAL_VS_ROW_READ_DENOMINATORS')
        variable_reads += (result['read_charged_bytes']-fixed)*factor
        payload += result['canonical_payload_bytes']*factor
        durable_db += database_sizes[group]*factor
        s1_cpu = max(s1_cpu, measured['cpu_seconds']/own['rows'])
        s1_wall = max(s1_wall, measured['wall_seconds']/own['rows'])
        s1_read = max(s1_read, result['read_charged_bytes']/own['rows'])
        s1_output = max(s1_output, result['canonical_payload_bytes']/own['rows'])
    def historical(terminal):
        facts = terminal['observed_resources']
        return dict(cpu_seconds=2*max(facts['process_tree_cpu_seconds'], facts['cgroup_cpu_seconds']),
                    wall_seconds=2*terminal['wall_seconds'])
    stages['source_raw_ledger_hash_overlap_lifecycle_s1_audit'] = historical(verification)
    # Deliberately over-reserves the ENTIRE old genuine-prefix run, which also
    # contained ingestion/tests. It is not a measured exclusive clone cost.
    stages['checkpoint_hash_copy_prefix_reserve'] = historical(prefix_run)
    stages['six_s1_projections_revalidation'] = dict(cpu_seconds=2*6*43201*s1_cpu,
                                                    wall_seconds=2*6*43201*s1_wall)
    reserves = dict(preparation_and_matching_fixtures=(1200, 1800),
                    controller_watchdog_settlement=(2400, 600),
                    full_density_spill_uncertainty=(6000, 7200),
                    six_query_benchmark_reference=(1200, 1800),
                    publication_hash_reader_two_users_cas=(3600, 5400),
                    bounded_fixture_publication_correction=(4200, 7200),
                    queue_and_operator_wall_reserve=(0, 6*3600))
    stages.update({k: dict(zip(('cpu_seconds', 'wall_seconds'), v)) for k, v in reserves.items()})
    source_bytes = sum(v['parquet_bytes'] for v in bound['groups'].values())
    receipt_bytes = sum(a['receipt_signature'][2] for a in bound['artifacts'])
    pipeline_reads = 2*(3*source_bytes+2*receipt_bytes+variable_reads+6*43201*s1_read)
    clone_bytes = sum(x['bytes'] for x in prefix_proof['originals'])
    require(clone_bytes == 5782431758, 'COST_EXACT_PROVEN_DB_WAL_SIZE')
    # Historical full-run read reserves intentionally overlap some pipeline
    # work. Never claim that these totals are physical stored bytes.
    reads = dict(pipeline_hash_decode_reconciliation_readback=pipeline_reads,
                 source_proof_historical_reserve=2*verification['read_bytes_charged'],
                 prefix_historical_reserve=2*prefix_run['read_bytes_charged'],
                 clone_three_passes=3*clone_bytes, benchmark=32*GIB,
                 publication=192*GIB, controller_imports_metadata=16*GIB,
                 spill_read_uncertainty=64*GIB, bounded_technical_correction=193*GIB)
    working = 2*durable_db+33*GIB  # same existing 2x DB +32GiB spill +1GiB headroom
    projected = dict(cpu_seconds=sum(s['cpu_seconds'] for s in stages.values()),
                     wall_seconds=sum(s['wall_seconds'] for s in stages.values()),
                     read_bytes=sum(reads.values()),
                     temp_bytes=working+clone_bytes+8*GIB,
                     output_bytes=2*(payload+6*43201*s1_output)+1280*MIB)
    require(all(finite(prior[k]) for k in ('cpu_seconds', 'new_read_bytes', 'temp_bytes', 'output_bytes')),
            'COST_ALL_OLD_DEBITS_RETAINED')
    cumulative = {k: prior[k]+PROPOSED[k] for k in AGGREGATE}
    blocking = [k for k in projected if projected[k] > PROPOSED[k]]
    blocking += ['aggregate_'+k for k in cumulative if cumulative[k] > AGGREGATE[k]]
    return dict(status='WHOLE_PIPELINE_COST_PROPOSAL_NOT_EXECUTION_APPROVAL',
                projected=projected, proposed_caps=PROPOSED, stages=stages, reads=reads,
                cumulative_caps_test=cumulative, proposed_aggregate_caps=AGGREGATE,
                blocking_resources=blocking, planning_envelope_fits=not blocking,
                modeled_durable_db_bytes=durable_db, modeled_payload_bytes=payload,
                proven_checkpoint_rows=27876073, proven_clone_bytes=clone_bytes,
                current_larger_db_requalified=False, insertion_savings_taken=False,
                historical_reserves_overlap_other_work=True, source_rows=total_rows,
                cpu_cap_divisor_used=False, full_density_sort_measured=False,
                worker_start_authorized=False, consumer_released=False, budgets_reset=False,
                original_unknown_read_tail='UNKNOWN_RETAINED')


def report():
    docs = {}
    for name, pin in PINS.items():
        path = ROOT/name
        require(path.resolve() == path and not path.is_symlink() and 0 < path.stat().st_size <= 4*MIB,
                'COST_ONLY_SMALL_PHYSICAL_METADATA')
        before = path.stat(); raw = path.read_bytes(); after = path.stat()
        require((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns) ==
                (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns)
                and hashlib.sha256(raw).hexdigest() == pin, 'COST_PINNED_UNCHANGED_METADATA')
        docs[name] = json.loads(raw)
    bound, measured, reg, activation, verification, prefix_run, proof, final = docs.values()
    prior = dict(final['prior_costs'])
    for field in ('cpu_seconds', 'temp_bytes', 'output_bytes'):
        prior[field] += final['prep_conservative_debit'][field]
    prior['new_read_bytes'] += final['prep_conservative_debit']['read_bytes']
    result = estimate(bound, measured, reg['selected'],
                      database_sizes={k:v['bytes'] for k,v in activation['retained']['database_stats'].items()},
                      verification=verification, prefix_run=prefix_run, prefix_proof=proof, prior=prior)
    return dict(result, evidence_sha256=PINS, prior_costs=prior,
                metadata_bytes_read=sum((ROOT/name).stat().st_size for name in PINS),
                payload_bytes_opened=0, runtime_writes=0,
                native_engines_imported=any(name in sys.modules for name in
                                           ('pyarrow','duckdb','pandas','numpy')))


if __name__ == '__main__':
    import sys
    require(sys.argv[1:] == ['--report'], 'COST_READ_ONLY_REPORT_ONLY')
    print(json.dumps(report(), sort_keys=True, indent=2, allow_nan=False))
