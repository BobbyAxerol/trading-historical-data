"""Read-only DR1 -> publication handoff, not another N02 receipt or release.

The original N03 projection accepts the old N02 result schema, not DR1's
terminal envelope. Validate DR1 as DR1; never manufacture a successful N02
receipt, refund an old cost or mistake source hashing for full acceptance.
Only bounded metadata is consumed. Wheel/link/ACL/CAS/native-user gates stay
with the publication runner. No worker, provider, database or payload is opened.
"""
from __future__ import annotations

import copy
import hashlib
import json
import math
from decimal import Decimal
from pathlib import Path

from collectors.okx.catalog import QualificationError, strict_json
from collectors.okx.nonbook_t1 import require
from loaders.okx_nonbook import CONTRACT, DATASET_ID
from loaders.okx_nonbook_schema import NONBOOK_NUMERIC_PROFILE
from tools.okx_overnight import a1_dr1 as dr1
from tools.okx_overnight.n02_worker import PREFIX
from tools.okx_overnight.night_n2 import N2Error

MIB = 1024**2
CONTAINER_ID = 'b2d7da30c4433ed536014696f3647bead142ff4c511ab3e26f91e87f680b235c'
V06_CONTAINER_ID = '796b13d9c13c54e97d0b7d34295f42d41ed9a18e2dec9533561363ff474a4bff'
STARTUP_PINS = {
    'activation.json': 'd37e93f9980f24d34280589d82036923614a34cb246dc650ecb997b380ded17e',
    'registration.json': 'd84c55436ecfe7818323d6d694ddb5a07b310b302e99fa8c588664381549286b',
    'launch.json': 'ed0603954304410d3ee0e66f0c252acd768ce2946806a26ca2649bd9cdba5f28',
    'out/profile-qualification.json': 'da08e9d8445a001b363c6b4e2adb43dee4d66c432ffb78e53d68c2e26f4c9222',
    'out/fixtures.json': 'b47249238f5509ffb1e488c497c4a8c9039ffd2a4be86f958911a01c2b71cee6',
    'out/source-hash-proof.json': 'df96809c97279671394843ada321f4fd13d22852e18ae42936a8c6bea257f440',
}
REQUIRED = (*STARTUP_PINS, 'out/kernel.json', 'out/prefix-proof.json',
    'out/remaining-fit.json', 'out/terminal.json', 'completion.json',
    'out/shadow/' + PREFIX + '/candidate.json')


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _integer(value, minimum=0):
    return type(value) is int and value >= minimum


def _number(value):
    if type(value) is Decimal:
        return value.is_finite() and value >= 0
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _pin(value):
    return isinstance(value, str) and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _benchmark(value):
    require(value['status'] == 'PRIVATE_A1_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLICATION',
        'DR1_HANDOFF_ACTUAL_BENCHMARK_REQUIRED')
    queries = value['queries']
    require(isinstance(queries, list) and len(queries) == 6 and
        {(q['series_density'], q['span_ms']) for q in queries} ==
        {(density, span) for density in ('dense', 'sparse') for span in (300000, 3600000, 86400000)},
        'DR1_HANDOFF_ALL_SIX_BENCHMARK_WINDOWS')
    for q in queries:
        require(all(_integer(q[key], 1) for key in ('exact_rows_compared', 'owned_rows_peak',
            'owned_bytes_peak', 'cursor_pages', 'matching_rows'))
            and q['exact_rows_compared'] <= 1024 and q['owned_rows_peak'] <= 512
            and q['owned_bytes_peak'] <= MIB and q['cursor_pages'] <= 32
            and q['matching_rows'] >= q['exact_rows_compared']
            and all(_number(q[key]) for key in ('wall_seconds', 'cpu_seconds')),
            'DR1_HANDOFF_REAL_BOUNDED_QUERY_METRICS')
        if q['series_density'] == 'dense' and q['matching_rows'] >= 1024:
            require(q['cursor_resume_tested'] is True, 'DR1_HANDOFF_CURSOR_RESUME_REQUIRED')
    require(_integer(value['process_peak_rss_kib'], 1)
        and value['network_requests'] == value['raw_deleted'] == 0
        and value['consumer_released'] is False and value['accepted_manifest_fabricated'] is False,
        'DR1_HANDOFF_BENCHMARK_PRIVATE_AND_NO_IO_EXPANSION')


def manifest_pin_holders(actuals):
    """Publication must not invalidate either still-running frozen worker.

    Both DR1 and V06 enforce the whole manifest hash, even if a prospective
    CAS adds an unrelated dataset. Their independent writer leases alone are
    not a safe publication interlock. Terminal V06 here means quiescence only,
    NOT V06 data acceptance. This function never stops or re-pins a worker.
    """
    require(isinstance(actuals, list) and len(actuals) == 2
        and {item.get('Id') for item in actuals} == {CONTAINER_ID, V06_CONTAINER_ID},
        'DR1_HANDOFF_BOTH_EXACT_MANIFEST_PIN_HOLDERS_REQUIRED')
    running = []
    for item in actuals:
        state = item['State']
        require(type(state['Running']) is bool, 'DR1_HANDOFF_EXACT_RUNNING_STATE')
        if state['Running']:
            running.append(item['Id'])
        else:
            require(state['Status'] == 'exited' and state['Pid'] == 0,
                'DR1_HANDOFF_PIN_HOLDER_NOT_CONFIRMED_TERMINAL')
    return dict(status='WAIT_FROZEN_MANIFEST_PIN_HOLDERS' if running else
        'PIN_HOLDERS_TERMINAL_NOT_PUBLICATION_AUTHORITY', running_container_ids=sorted(running),
        manifest_write_allowed=False, v06_data_accepted=False,
        restart_authorized=False, read_pins_changed=False)


def validate(documents, actual, *, startup_pins=STARTUP_PINS):
    """Return a PRIVATE handoff from exact completed metadata + fresh inspect.

    ``actual`` must be collected by the caller from the exact container now;
    the returned content check cannot attest its own collection. Startup pins
    are the immutable receipts observed before terminal reports existed.
    Synthetic fixture pins are possible only through the explicit argument;
    the actual preflight always uses STARTUP_PINS.
    """
    require(isinstance(documents, dict) and set(documents) == set(REQUIRED)
        and all(type(raw) is bytes and 0 < len(raw) <= MIB for raw in documents.values())
        and sum(map(len, documents.values())) <= 4*MIB,
        'DR1_HANDOFF_BOUNDED_COMPLETE_METADATA_NOT_PROGRESS')
    require(set(startup_pins) == set(STARTUP_PINS)
        and all(_pin(pin) and digest(documents[name]) == pin for name, pin in startup_pins.items()),
        'DR1_HANDOFF_IMMUTABLE_STARTUP_PINS')
    values = {name: strict_json(raw) for name, raw in documents.items()}
    activation, reg = values['activation.json'], values['registration.json']
    require(reg['packet'] == activation['packet'] == dr1.PACKET
        and reg['caps'] == activation['caps'] == dr1.CAPS
        and reg['max_starts'] == activation['max_starts'] == 1
        and reg['deadline_epoch'] == activation['deadline_epoch'] == dr1.DEADLINE
        and reg['activation_sha256'] == digest(documents['activation.json'])
        and reg['source_zip_sha256'] == activation['source_zip_sha256']
        and reg['source_sha256'] == activation['source_sha256']
        and reg['old_read_terminal_tail'] == activation['old_read_terminal_tail'] == 'UNKNOWN_NOT_REFUNDED'
        and activation['prior_budgets_reset'] is False,
        'DR1_HANDOFF_ORIGINAL_AUTHORITY_NO_COST_RESET')
    require(values['launch.json']['container_id'] == actual['Id'] == CONTAINER_ID,
        'DR1_HANDOFF_FRESH_EXACT_CONTAINER_ID')
    profile, fixture = values['out/profile-qualification.json'], values['out/fixtures.json']
    require(profile['passed'] is True and profile['container_id'] == CONTAINER_ID
        and profile['source_zip_sha256'] == fixture['source_zip_sha256'] == reg['source_zip_sha256']
        and fixture['passed'] is True and fixture['skipped'] == 0 and _integer(fixture['tests_run'], 121),
        'DR1_HANDOFF_ACTUAL_MATCHING_FIXTURES_AND_PROFILE')
    # Reuse the exact packet's actual Docker/kernel/mount validator. It neither
    # starts a process nor opens market data. No native-scope substitution.
    from tools.okx_overnight.a1_dr1_control import profile as validate_profile
    try:
        validate_profile(actual, values['out/kernel.json'], reg['source_zip_sha256'], reg['host_netns'])
    except N2Error as exc:
        raise QualificationError(str(exc)) from exc
    terminal, completed = values['out/terminal.json'], values['completion.json']
    dr1.terminal_gate(actual, terminal)
    require(completed['status'] == 'DR1_COMPLETE_PRIVATE_NOT_PUBLISHED'
        and completed['failure'] is None and completed['container_id'] == CONTAINER_ID
        and completed['extra_start_consumed'] is True and completed['worker_terminal'] == terminal
        and completed['new_terminal_accounting'] == 'AVAILABLE'
        and completed['old_read_terminal_tail'] == 'UNKNOWN_NOT_REFUNDED'
        and completed['new_read_grant_bytes'] == dr1.CAPS['read_bytes']
        and _number(completed['finished_epoch']) and completed['finished_epoch'] >= terminal['finished_epoch']
        and completed['consumer_released'] is False
        and completed['network_requests'] == completed['raw_deleted'] == 0,
        'DR1_HANDOFF_SETTLED_CONTROLLER_NOT_ONLY_ZERO_EXIT')
    controller = completed['controller']
    require(_number(controller['process_tree_cpu_seconds'])
        and controller['process_tree_cpu_seconds'] <= dr1.CONTROLLER_CPU
        and _integer(controller['process_io']['rchar'])
        and controller['process_io']['rchar'] <= dr1.CONTROLLER_READ,
        'DR1_HANDOFF_FINAL_CONTROLLER_COSTS_REQUIRED')
    proof, fit = values['out/prefix-proof.json'], values['out/remaining-fit.json']
    require(proof['status'] == 'EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE'
        and _integer(proof['rows'], 1) and _integer(proof['source_groups'], 1)
        and proof['input_inventory_sha256'] == dr1.OLD_INVENTORY and _pin(proof['exact_stream_sha256'])
        and proof['original_opened_for_write'] is proof['consumer_released'] is False
        and isinstance(proof['originals'], list) and 1 <= len(proof['originals']) <= 2,
        'DR1_HANDOFF_EXACT_PREFIX_PROOF_NOT_COUNTS_ALONE')
    require([item['name'] for item in proof['originals']] in
        (['reconciliation.duckdb'], ['reconciliation.duckdb', 'reconciliation.duckdb.wal'])
        and all(_pin(item['sha256']) and _integer(item['bytes'])
            and isinstance(item['original_signature'], list) and len(item['original_signature']) == 5
            and all(_integer(v) for v in item['original_signature'])
            and item['original_signature'][2] == item['bytes'] for item in proof['originals'])
        and 0 < sum(item['bytes'] for item in proof['originals']) <= 16*dr1.GIB,
        'DR1_HANDOFF_HASHED_DB_WAL_COPY_IDENTITY')
    require(fit['status'] == 'DR1_REMAINING_FIT_PASS_NOT_ACCEPTANCE'
        and fit['blocking_resources'] == [] and fit['prefix_rows'] == proof['rows']
        and fit['full_output_sort_scaled'] is True and fit['source_accepted'] is False
        and set(fit['estimated_totals']) == {'cpu_seconds', 'read_bytes', 'temp_bytes', 'output_bytes'}
        and all(_number(v) and v <= dr1.CAPS[k] for k, v in fit['estimated_totals'].items()),
        'DR1_HANDOFF_DURABLE_REMAINING_FIT_REQUIRED')
    result = terminal['result']
    require(result['prefix_proof_sha256'] == digest(documents['out/prefix-proof.json'])
        and result['candidate_relative'] == 'shadow/' + PREFIX + '/candidate.json'
        and result['candidate_sha256'] == digest(documents['out/' + result['candidate_relative']]),
        'DR1_HANDOFF_TERMINAL_PROOF_AND_CANDIDATE_HASH_CHAIN')
    candidate = values['out/' + result['candidate_relative']]
    require(candidate == result['acceptance']
        and candidate['status'] == 'PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
        and candidate['dataset_id'] == DATASET_ID and candidate['contract'] == CONTRACT
        and candidate['numeric_profile'] == NONBOOK_NUMERIC_PROFILE
        and candidate['source_rows'] == 145113167
        and candidate['recovered_prefix_rows'] == proof['rows'] <= candidate['source_rows']
        and all(_integer(candidate[k], 1) for k in ('rows', 'parts', 'canonical_payload_bytes'))
        and _integer(candidate['same_value_duplicates'])
        and candidate['rows'] + candidate['same_value_duplicates'] == candidate['source_rows']
        and candidate['gap_buckets'] == candidate['conflicting_revisions'] == 0
        and candidate['expected_intervals'] == 6 and candidate['expected_intervals_complete'] is True
        and candidate['consumer_released'] is candidate['source_proof_verified'] is False,
        'DR1_HANDOFF_COMPLETE_CANDIDATE_SCHEMA_COUNTS_PRECISION_AND_COVERAGE')
    index = candidate['index']
    require(index['path'] == PREFIX + '/index.sqlite' and _pin(index['sha256'])
        and _integer(index['bytes'], 1) and index['bytes'] <= 256*MIB,
        'DR1_HANDOFF_ROOT_RELATIVE_SHARD_INDEX')
    source = values['out/source-hash-proof.json']
    require(source['status'] == 'VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and len(source['files']) == 248 and source['execution_approved'] is False
        and source['consumer_released'] is False and source['raw_deleted'] == 0,
        'DR1_HANDOFF_ALL248_SOURCE_HASHES_NOT_CAPTURE_COUNT')
    require(len(result['native_overlaps']) == 8
        and len({r['logical_file_key'] for r in result['native_overlaps']}) == 8
        and len(result['lifecycle']) == 2
        and {r['inst_type'] for r in result['lifecycle']} == {'OPTION', 'FUTURES'}
        and all(r['native_readback'] is True for r in result['lifecycle'])
        and result['existing_reference']['new_reference_capture'] is False
        and len(result['existing_reference']['coverage']['intervals']) == 2
        and result['existing_reference']['coverage']['continuous_between_intervals'] is False,
        'DR1_HANDOFF_NATIVE_UNITS_LIFECYCLE_AND_DISJOINT_REFERENCE_PROOF')
    _benchmark(result['benchmark'])
    return dict(status='DR1_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION',
        dataset_id=DATASET_ID, contract=CONTRACT, candidate=copy.deepcopy(candidate),
        source_root_relative='out/shadow', candidate_relative=PREFIX + '/candidate.json',
        receipt_sha256={name: digest(raw) for name, raw in documents.items()},
        source_rows=candidate['source_rows'], rows=candidate['rows'], parts=candidate['parts'],
        actual_collection_attested=False, consumer_released=False, manifest_changed=False,
        source_payload_rehashed=False, publication_authorized=False,
        prior_budgets_reset=False, network_requests=0, raw_deleted=0,
        remaining_gates=['PINNED_WHEEL_AND_INSTALLED_REGRESSION', 'FULL_INDEX_AND_SHARD_HASH_LINK_AUDIT',
            'REAL_BOBBY_AND_THANHVUONG_READ_DENY', 'EXACT_ADDITIVE_MANIFEST_CAS', 'POST_CAS_ENDPOINT_SMOKE'])


def observe(root, actual):
    """Bounded no-write readiness check; a live worker is WAIT, never failure.

    No glob, journal/DB opening, payload hashing, output file or restart. Fresh
    exact-ID Docker inspect remains the caller's duty. Missing final receipts
    after actual exit are a stop/review condition, not permission to rerun.
    """
    require(isinstance(actual, dict) and actual.get('Id') == CONTAINER_ID,
        'DR1_HANDOFF_EXACT_INSPECT_REQUIRED')
    state = actual['State']
    if state['Running']:
        return dict(status='WAIT_EXACT_DR1_WORKER_LIVE', container_id=CONTAINER_ID,
            worker_started=True, restart_authorized=False, publication_authorized=False,
            metadata_read_bytes=0, runtime_writes=0, payload_reads=0)
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir(),
        'DR1_HANDOFF_PHYSICAL_PRIVATE_ROOT')
    documents = {}
    total = 0
    for name in REQUIRED:
        path = root/name
        if not path.exists():
            return dict(status='STOP_TERMINAL_RECEIPT_MISSING_RETAIN_NO_RETRY', missing=name,
                metadata_read_bytes=total, runtime_writes=0, restart_authorized=False,
                publication_authorized=False, payload_reads=0)
        before = path.stat()
        require(path.resolve() == path and not path.is_symlink() and path.is_file()
            and 0 < before.st_size <= MIB and total + before.st_size <= 4*MIB,
            'DR1_HANDOFF_BOUNDED_REGULAR_METADATA')
        with path.open('rb') as stream:
            raw = stream.read(before.st_size + 1)
        after = path.stat()
        signature = lambda v: (v.st_dev, v.st_ino, v.st_size, v.st_mtime_ns, v.st_ctime_ns)
        require(len(raw) == before.st_size and signature(before) == signature(after),
            'DR1_HANDOFF_RECEIPT_CHANGED_WHILE_READING')
        documents[name] = raw
        total += len(raw)
    result = validate(documents, actual)
    result.update(metadata_read_bytes=total, runtime_writes=0, payload_reads=0)
    return result


def main():
    """Only --check exists; this command cannot consume a start or publish."""
    import argparse
    import subprocess
    import time
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', required=True)
    parser.parse_args()
    raw = subprocess.check_output(['sudo', '-n', 'docker', 'inspect',
        CONTAINER_ID, V06_CONTAINER_ID], timeout=20)
    require(0 < len(raw) <= MIB, 'DR1_HANDOFF_BOUNDED_ACTUAL_INSPECT')
    actual = json.loads(raw)
    interlock = manifest_pin_holders(actual)
    current = next(item for item in actual if item['Id'] == CONTAINER_ID)
    report = observe(dr1.RUN.resolve(), current)
    report.update(manifest_pin_interlock=interlock, observed_epoch=time.time())
    print(json.dumps(report, sort_keys=True, default=str))
    return 0 if report['status'] in {'WAIT_EXACT_DR1_WORKER_LIVE',
        'DR1_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION'} else 1


if __name__ == '__main__':
    raise SystemExit(main())
