"""Owner-approved A1-COMPLETE policy. No execution authority on import.

One genuine full acceptance, not another DR3 attempt. Historical costs and
the unknown older read tail remain separate from the new finite allowance.
"""
import datetime as dt
import math
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import a1_completion_cost as cost

MIB, GIB = 1024**2, 1024**3
REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
PHYSICAL = Path('/mnt/primus_market_data_01/primus/historical-market-data')
ROOT = cost.ROOT
RUN = ROOT/'20261115-A1-COMPLETE-v1'
PACKET = 'A1-COMPLETE-RELEASE-20261115'
NAME = 'primus-hmd-okx-a1-complete-20261115'
STARTED = int(dt.datetime(2026, 11, 15, 8, 6, 9, tzinfo=dt.timezone.utc).timestamp())
DEADLINE = STARTED+48*3600
MANIFEST = '754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284'
CAPS = dict(cost.PROPOSED)
PRIOR = dict(cpu_seconds=77644.365589, new_read_bytes=80146184804,
    temp_bytes=57573617664, output_bytes=1112109056,
    older_known_read_lower_bound_bytes=703834662837, older_read_tail='UNKNOWN_RETAINED')
# Nonrefundable reservations, shared by ALL starts, not per retry. The first
# 600 CPU of prep was reserved by the prior planning round, not observed CPU.
PREP_CPU, FIXTURE_CPU, CONTROL_CPU, PUBLICATION_CPU = 1200, 600, 2400, 7800
WORKER_CPU = CAPS['cpu_seconds']-PREP_CPU-FIXTURE_CPU-CONTROL_CPU-PUBLICATION_CPU
PREP_READ, FIXTURE_READ, CONTROL_READ, PUBLICATION_READ = 512*MIB, 256*MIB, 16*GIB, 385*GIB
WORKER_CAPS = dict(cpu_seconds=WORKER_CPU,
    read_bytes=CAPS['read_bytes']-PREP_READ-FIXTURE_READ-CONTROL_READ-PUBLICATION_READ,
    temp_bytes=126*GIB, output_bytes=23*GIB)
SOURCE_PACKET = REPO/'configs/okx_a1_complete_20261115.json'
ENTRY_MODULE = 'tools.okx_overnight.a1_complete_control'
OLD = ROOT/'20261114-A1-full-v1'
DR1 = ROOT/'20261114-A1-DR1-v1'
DR2 = ROOT/'20261114-A1-DR2-v1'
PREFIX_PROOF = cost.PINS['20261114-A1-DR1-v1/out/prefix-proof.json']
INVENTORY_PIN = next(iter(cost.PINS.values()))
ROWS, PREFIX_ROWS = 145113167, 27876073
TESTS = ['tests.test_okx_'+name for name in (
    'a1_batched_pipeline', 'a1_transaction_batch', 'a1_prepared_exact',
    'a1_arrow_finalize', 'a1_db_prefix', 'a1_batched_pipeline_native',
    'a1_arrow_finalize_native', 'a1_transaction_batch_native', 'a1_full',
    'a1_s1_reuse', 'a1_completion_cost', 'a1_complete')]
READER_TESTS = ['tests.test_okx_'+name for name in (
    'nonbook_reader', 'nonbook_io', 'nonbook_contract', 'nonbook_acceptance')]


def physical(path):
    path = Path(path)
    require(path.is_relative_to(RUNTIME) and '..' not in path.parts, 'COMPLETE_PHYSICAL_MAPPING')
    return PHYSICAL/path.relative_to(RUNTIME)


def policy():
    return dict(packet=PACKET, started_epoch=STARTED, deadline_epoch=DEADLINE,
        caps=CAPS, aggregate_caps=cost.AGGREGATE, prior_costs=PRIOR,
        worker_caps=WORKER_CAPS, max_container_starts=5, max_full_starts=1,
        max_corrective_starts=2, max_native_probes=8, manifest_sha256=MANIFEST,
        evidence_sha256=cost.PINS, prefix_proof_sha256=PREFIX_PROOF,
        prep_cpu=PREP_CPU, fixture_cpu=FIXTURE_CPU, controller_cpu=CONTROL_CPU,
        publication_cpu=PUBLICATION_CPU, budgets_reset=False)


def finite(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def admission(model, *, now):
    require(STARTED <= now < DEADLINE-900 and model['planning_envelope_fits']
        and model['evidence_sha256'] == cost.PINS and model['prior_costs'] == PRIOR,
        'COMPLETE_FIXED_CLOCK_PINNED_FIT_AND_ALL_OLD_COSTS')
    require(all(model['projected'][key] <= CAPS[key] for key in CAPS), 'COMPLETE_ALL_STAGE_FIT')
    # The fixed clock includes preparation and queue time. Do not restart it.
    remaining_wall = model['projected']['wall_seconds']-6*3600
    require(now+remaining_wall <= DEADLINE, 'COMPLETE_REMAINING_WALL_FIT')
    require(all(PRIOR[k]+CAPS[k] <= cost.AGGREGATE[k] for k in cost.AGGREGATE),
        'COMPLETE_AMENDED_AGGREGATE_CAPS')
    return dict(remaining_wall_estimate=remaining_wall, full_density_fit_is_estimate=True)


def next_stage(stage, *, passed, full_starts):
    require(stage in ('fixture', 'full', 'publication') and type(passed) is bool
        and type(full_starts) is int and 0 <= full_starts <= 1, 'COMPLETE_STAGE_STATE')
    if not passed: return 'STOP_RETAINED'
    if stage == 'fixture':
        require(full_starts == 0, 'COMPLETE_NO_SECOND_FULL_START')
        return 'full'
    require(full_starts == 1, 'COMPLETE_GENUINE_FULL_START_REQUIRED')
    return 'publication' if stage == 'full' else 'complete'


def accepted(terminal):
    require(terminal['status'] == 'A1_COMPLETE_ACCEPTANCE_BENCHMARK_PASS'
        and terminal['failure'] is None and terminal['source_zip_sha256']
        and terminal['finished_epoch'] <= DEADLINE, 'COMPLETE_ACTUAL_FULL_RESULT')
    result = terminal['result']; value = result['acceptance']
    require(value['status'] == 'PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
        and value['source_rows'] == ROWS and value['recovered_prefix_rows'] == PREFIX_ROWS
        and value['rows'] > 0 and value['rows']+value['same_value_duplicates'] == ROWS
        and value['conflicting_revisions'] == value['gap_buckets'] == 0
        and value['expected_intervals'] == 6 and value['expected_intervals_complete']
        and value['consumer_released'] is value['source_proof_verified'] is False
        and result['all248_raw_ledger_part_hashes_verified'] is True
        and result['source_proof_verified'] is True and len(result['native_overlaps']) == 8
        and {v['inst_type'] for v in result['lifecycle']} == {'OPTION', 'FUTURES'}
        and all(v['native_readback'] for v in result['lifecycle'])
        and result['existing_reference']['new_reference_capture'] is False
        and len(result['existing_reference']['coverage']['intervals']) == 2
        and result['existing_reference']['coverage']['continuous_between_intervals'] is False,
        'COMPLETE_FULL_SOURCE_RECONCILIATION_LIFECYCLE_REFERENCE')
    from tools.okx_overnight.dr1_release_handoff import _benchmark
    _benchmark(result['benchmark'])
    return value
