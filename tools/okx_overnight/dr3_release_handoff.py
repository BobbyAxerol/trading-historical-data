"""Read-only DR3 receipt handoff, never a legacy-success adapter or publisher.

Reuse the original execution/benchmark predicates. DR3 has its OWN genuine
terminal schema, normalization debit, projection lineage and final receipts.
A live exact container yields WAIT before opening any runtime path. Fixture
pin overrides are for synthetic tests only, never the production observer.
"""
import copy
from decimal import Decimal
import json
from pathlib import Path

from collectors.okx.catalog import strict_json
from collectors.okx.nonbook_t1 import require
from loaders.okx_nonbook import CONTRACT, DATASET_ID
from loaders.okx_nonbook_schema import NONBOOK_NUMERIC_PROFILE
from tools.okx_overnight import a1_dr3 as d, a1_s1_reuse as reuse
from tools.okx_overnight import dr2_release_handoff as previous

common = previous.common
MIB, PREFIX = common.MIB, common.PREFIX
CONTAINER_ID = 'ed0f49a5a7ab04edee506549439adc5a2ad966501abd8d5771a63f9336f5bd95'
PIN_HOLDERS = (CONTAINER_ID, *previous.PIN_HOLDERS)
STARTUP_PINS = {
    'activation.json': '2e9cc5b5706ef9cca2f449ee56baaac95739c50fc79155372298768a327395c0',
    'registration.json': 'e9219fa9a46c0df0a24b9e388f2d74c0c3b5f5aaebbce9f0834c88531520846d',
    'start.json': 'e6728ac314a1746b56f3831cb8432f39b780d363c630cf34b4598ed410eef875',
    'launch.json': 'a3e38eed3ad285aa616b673bfa9c6d8c0cac9d350c239be0ebadb8b14b6834d0',
    'out/kernel.json': 'a7d27c2fdfe077b2c378324dde78205658bc403000199e2ef88a6829334900fb',
    'out/profile.json': '8a2fbf4cac306323a1cf9d8152a0c15a24f632606aedd770ce519dc7b39a6226',
    'out/fixtures.json': '7c9c064141c1a6aaa8111367299872d7e6d78f3428780ef5aa9f0999cf1b14c5',
}
REQUIRED = (*STARTUP_PINS, 'out/initial-fit.json', 'out/source-hash-proof.json',
    'out/projection-reuse-proof.json', 'out/prefix-proof.json', 'out/prefix-fit.json',
    'out/terminal.json', 'completion.json', 'out/shadow/'+PREFIX+'/candidate.json',
    'original-proof.json')


def manifest_pin_holders(actuals):
    require(isinstance(actuals, list) and len(actuals) == len(PIN_HOLDERS)
        and {x.get('Id') for x in actuals} == set(PIN_HOLDERS),
        'DR3_HANDOFF_ALL_EXACT_PIN_HOLDERS')
    # Reuse predecessor interlock WITHOUT rewriting any actual container ID.
    prior = previous.manifest_pin_holders([x for x in actuals if x['Id'] != CONTAINER_ID])
    own = next(x['State'] for x in actuals if x['Id'] == CONTAINER_ID)
    require(type(own['Running']) is bool, 'DR3_HANDOFF_EXACT_RUNNING_STATE')
    require(own['Running'] or (own['Status'] == 'exited' and own['Pid'] == 0),
        'DR3_HANDOFF_ACTUAL_TERMINAL_REQUIRED')
    running = prior['running_container_ids'] + ([CONTAINER_ID] if own['Running'] else [])
    return dict(status='WAIT_FROZEN_MANIFEST_PIN_HOLDERS' if running else
        'PIN_HOLDERS_TERMINAL_NOT_PUBLICATION_AUTHORITY', running_container_ids=sorted(running),
        manifest_write_allowed=False, v06_data_accepted=False, restart_authorized=False)


def _mounts(command):
    """Extend only the existing bind grammar with the extra RO DR2 mount."""
    require(isinstance(command, list) and all(type(v) is str for v in command),
        'DR3_HANDOFF_PINNED_START_COMMAND')
    base, extra = [], []
    i = 0
    while i < len(command):
        if command[i] == '--mount':
            require(i+1 < len(command), 'DR3_HANDOFF_COMPLETE_MOUNT_ARGUMENT')
            fields = command[i+1].split(',')
            if 'dst=/dr2' in fields:
                require(len(fields) == 4 and fields[0] == 'type=bind'
                    and fields[1].startswith('src=/') and fields[2:] == ['dst=/dr2','readonly']
                    and '..' not in Path(fields[1][4:]).parts,
                    'DR3_HANDOFF_DR2_SOURCE_READONLY')
                extra.append((fields[1][4:], False)); i += 2; continue
        base.append(command[i]); i += 1
    require(len(extra) == 1, 'DR3_HANDOFF_ONE_EXTRA_RO_DR2_MOUNT')
    return {**previous._mounts(base), '/dr2': extra[0]}


def validate(documents, actual, *, startup_pins=STARTUP_PINS,
        original_proof_pin=d.cal.RECEIPTS['out/prefix-proof.json']):
    """Pure metadata validation; caller still needs actual collection and IO gates."""
    require(isinstance(documents, dict) and set(documents) == set(REQUIRED)
        and all(type(raw) is bytes and 0 < len(raw) <= MIB for raw in documents.values())
        and sum(map(len, documents.values())) <= 4*MIB, 'DR3_HANDOFF_BOUNDED_COMPLETE_METADATA')
    require(set(startup_pins) == set(STARTUP_PINS)
        and all(common._pin(pin) and common.digest(documents[name]) == pin
            for name, pin in startup_pins.items())
        and common.digest(documents['original-proof.json']) == original_proof_pin,
        'DR3_HANDOFF_AUTHENTIC_STARTUP_ORIGINAL_PROOF_PINS')
    v = {name: strict_json(raw) for name, raw in documents.items()}
    a, reg = v['activation.json'], v['registration.json']
    retained = a['retained']
    require(a['packet'] == reg['packet'] == d.PACKET and a['caps'] == reg['caps'] == d.CAPS
        and a['started_epoch'] == d.STARTED
        and a['deadline_epoch'] == reg['deadline_epoch'] == d.DEADLINE
        and a['max_starts'] == reg['max_starts'] == 1 and a['retries'] == 0
        and a['prior_budgets_reset'] is False
        and reg['activation_sha256'] == common.digest(documents['activation.json'])
        and reg['source_zip_sha256'] == a['source_zip_sha256']
        and reg['source_sha256'] == a['source_sha256']
        and a['independent_read_grant_bytes'] == d.CAPS['read_bytes']
        and retained['older_read_tail'] == 'UNKNOWN_NOT_REFUNDED'
        and retained['norm_receipts'] == d.NORM_RECEIPTS
        and retained['cpu_seconds_debit'] == Decimal('33428.852766')
        and retained['spent_read_lower_bound'] == 703834662837
        and retained['allocations'] == dict(temp_bytes=23830142976, output_bytes=495390720)
        and reg['cpu_seconds_debit'] == retained['cpu_seconds_debit']+d.PREP_CPU+d.CONTROL_CPU
        and reg['read_bytes_debit'] == d.PREP_READ+d.CONTROL_READ
        and reg['retained_temp_debit'] == retained['allocations']['temp_bytes']
        and reg['retained_output_debit'] == retained['allocations']['output_bytes'],
        'DR3_HANDOFF_AUTHENTIC_DR3_CLOCK_SOURCE_AND_NONREFUNDABLE_COSTS')
    require(actual['Id'] == v['launch.json']['container_id'] == CONTAINER_ID
        and v['start.json']['start_number'] == 1 and v['start.json']['retries'] == 0,
        'DR3_HANDOFF_EXACT_ONE_ACTUAL_START')
    previous.execution_profile(actual, v['out/kernel.json'], container_id=CONTAINER_ID,
        command=d.bootstrap(reg['source_zip_sha256']), host_netns=reg['host_netns'],
        resource_profile=(2, 4*d.GIB))
    require({x['Destination']:(x['Source'], x['RW']) for x in actual['Mounts']
        if x['Type'] == 'bind'} == _mounts(v['start.json']['command']),
        'DR3_HANDOFF_EXACT_PINNED_MOUNTS')
    require(v['out/profile.json']['passed'] is True
        and v['out/profile.json']['source_zip_sha256'] ==
            v['out/fixtures.json']['source_zip_sha256'] == reg['source_zip_sha256']
        and v['out/fixtures.json']['passed'] is True
        and v['out/fixtures.json']['tests_run'] == 210 and v['out/fixtures.json']['skipped'] == 0,
        'DR3_HANDOFF_ACTUAL_MATCHING_PROFILE_FIXTURES')
    terminal, completed = v['out/terminal.json'], v['completion.json']
    d.completed(actual, terminal)
    require(terminal['source_zip_sha256'] == reg['source_zip_sha256']
        and completed['status'] == d.CONTROL_SUCCESS and completed['failure'] is None
        and completed['container_id'] == CONTAINER_ID and completed['start_consumed'] is True
        and completed['worker_terminal'] == terminal
        and completed['older_read_tail'] == 'UNKNOWN_NOT_REFUNDED'
        and completed['independent_read_grant_bytes'] == d.CAPS['read_bytes']
        and completed['prior_budgets_reset'] is completed['consumer_released'] is False
        and completed['network_requests'] == completed['raw_deleted'] == 0
        and completed['retained_read_lower_bound'] == retained['spent_read_lower_bound']
        and completed['preparation_profile'] == a['preparation_profile']
        and completed['controller_profile'] == a['controller_profile']
        and terminal['finished_epoch'] <= completed['finished_epoch'] <= d.DEADLINE,
        'DR3_HANDOFF_SETTLED_COMPLETION_NOT_WORKER_ALONE')
    prep, light = a['preparation_profile'], a['controller_profile']
    require(prep['applied_before_heavy_imports'] is True and light['applied_before_worker'] is True
        and prep['enforced'] == {'cpu.max':'200000 100000','memory.max':str(d.GIB),
            'memory.swap.max':'0','pids.max':'128'}
        and light['enforced'] == {'cpu.max':'25000 100000','memory.max':str(256*MIB),
            'memory.swap.max':'0','pids.max':'64'}
        and prep['measured_before_controller']['process_tree_cpu_seconds'] < d.PREP_CPU
        and prep['measured_before_controller']['process_io']['rchar'] <= d.PREP_READ
        and 0 < light['memory_current_bytes'] <= 256*MIB,
        'DR3_HANDOFF_PREPARATION_AND_LIGHTWEIGHT_CONTROLLER')
    control = completed['controller']
    cpu, reads = control['process_tree_cpu_seconds'], control['process_io']['rchar']
    require(common._number(cpu) and cpu <= d.CONTROL_CPU and common._integer(reads)
        and reads <= d.CONTROL_READ
        and abs(completed['final_cpu_seconds_charged'] -
            (terminal['cpu_seconds_charged']-d.CONTROL_CPU+max(d.CONTROL_CPU, cpu))) <= .000001
        and completed['final_read_bytes_charged'] ==
            terminal['read_bytes_charged']-d.CONTROL_READ+max(d.CONTROL_READ, reads)
        and completed['final_cpu_seconds_charged'] <= d.CAPS['cpu_seconds']
        and completed['final_read_bytes_charged'] <= d.CAPS['read_bytes'],
        'DR3_HANDOFF_FINAL_COST_SETTLEMENT')
    original, proof = v['original-proof.json'], v['out/prefix-proof.json']
    require(original['status'] == 'EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE'
        and proof['status'] == 'AUTHENTIC_PREFIX_REUSED_IDENTICAL_BYTES_INPUTS_SEMANTICS'
        and proof['prior_prefix_proof_sha256'] == original_proof_pin
        and proof['rows'] == original['rows'] and proof['source_groups'] == original['source_groups']
        and proof['input_inventory_sha256'] == original['input_inventory_sha256'] == d.old.OLD_INVENTORY
        and proof['original_comparison_stream_sha256'] == original['exact_stream_sha256']
        and proof['originals'] == original['originals']
        and proof['semantic_pins'] == {name:reg['source_sha256'][name] for name in d.SEMANTICS}
        and proof['source_prefix_revalidated_by_unchanged_pipeline'] is True
        and proof['original_opened_for_write'] is proof['new_db_full_row_comparison']
            is proof['consumer_released'] is False,
        'DR3_HANDOFF_AUTHENTIC_PREFIX_NOT_NEW_FULL_COMPARISON')
    reused = v['out/projection-reuse-proof.json']
    require(reused['status'] == 'QUALIFIED_S1_PROJECTION_REUSE_NOT_FULL_ACCEPTANCE'
        and reused['predecessor_packet'] == d.previous.PACKET
        and reused['receipt_sha256'] == reuse.RECEIPT_PINS
        and reused['projection_sha256'] == reuse.PROJECTION_PINS
        and reused['source_zip_sha256'] ==
            '39018a0c38c1ab85ebbf6ab045a0f489538714ef8a6a2818a346bff8fe053299'
        and len(reused['source_sha256']) == 111
        and all(common._pin(pin) for pin in reused['source_sha256'].values())
        and all(reused['source_sha256'][k] == reg['source_sha256'][k] for k in d.SEMANTICS)
        and reused['projections'] == 6 and reused['parts'] == 66 and reused['rows'] == 259206
        and reused['full_nonbook_accepted'] is reused['consumer_released']
            is reused['journal_rescanned'] is reused['output_copied'] is False
        and reused['successor_must_revalidate_every_row'] is True
        and reused['successor_row_revalidation_completed'] is False
        and reused['network_requests'] == reused['raw_deleted'] == 0,
        'DR3_HANDOFF_PARTIAL_PROJECTION_LINEAGE_NOT_FULL_ACCEPTANCE')
    for name, pending in (('out/initial-fit.json', original['rows']), ('out/prefix-fit.json', 0)):
        fit = v[name]
        require(fit['status'] == 'DR3_FINITE_REMAINING_FIT_NOT_ACCEPTANCE'
            and fit['blocking_resources'] == [] and fit['all_prior_costs_preserved'] is True
            and fit['all_prefix_rows_still_checked'] is fit['full_final_sort_still_required'] is True
            and fit['projection_rebuilt'] is fit['source_accepted'] is fit['spill_completion_guaranteed'] is False
            and fit['pending_prefix_rows'] == pending
            and fit['pipeline_temp_hard_cap'] == d.PIPELINE_TEMP_CAP
            and set(fit['estimated_totals']) == {'cpu_seconds','read_bytes','temp_bytes','output_bytes'}
            and all(common._number(n) and n <= d.CAPS[k] for k,n in fit['estimated_totals'].items()),
            'DR3_HANDOFF_BOTH_REMAINING_FITS_WITH_NORMALIZATION')
    result = terminal['result']; candidate = v['out/shadow/'+PREFIX+'/candidate.json']
    require(result['prefix_proof_sha256'] == common.digest(documents['out/prefix-proof.json'])
        and result['candidate_sha256'] == common.digest(documents['out/shadow/'+PREFIX+'/candidate.json'])
        and result['candidate_relative'] == 'shadow/'+PREFIX+'/candidate.json'
        and candidate == result['acceptance']
        and candidate['status'] == 'PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
        and candidate['dataset_id'] == DATASET_ID and candidate['contract'] == CONTRACT
        and candidate['numeric_profile'] == NONBOOK_NUMERIC_PROFILE
        and candidate['recovered_prefix_rows'] == proof['rows']
        and common._integer(candidate['same_value_duplicates'])
        and candidate['rows']+candidate['same_value_duplicates'] == candidate['source_rows']
        and all(common._integer(candidate[k], 1) for k in ('rows','parts','canonical_payload_bytes'))
        and candidate['conflicting_revisions'] == 0 and candidate['expected_intervals'] == 6
        and candidate['consumer_released'] is candidate['source_proof_verified'] is False
        and candidate['index']['path'] == PREFIX+'/index.sqlite'
        and common._pin(candidate['index']['sha256'])
        and common._integer(candidate['index']['bytes'], 1) and candidate['index']['bytes'] <= 256*MIB
        and isinstance(candidate['quality'], list) and candidate['quality'],
        'DR3_HANDOFF_EXACT_FINAL_CANDIDATE_AND_PROOF_CHAIN')
    source = v['out/source-hash-proof.json']
    require(source['status'] == 'VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and len(source['files']) == 248 and source['execution_approved'] is source['consumer_released'] is False
        and source['raw_deleted'] == 0 and len(result['native_overlaps']) == 8
        and len({x['logical_file_key'] for x in result['native_overlaps']}) == 8
        and len(result['lifecycle']) == 2
        and {x['inst_type'] for x in result['lifecycle']} == {'OPTION','FUTURES'}
        and all(x['native_readback'] is True for x in result['lifecycle'])
        and result['existing_reference']['new_reference_capture'] is False
        and len(result['existing_reference']['coverage']['intervals']) == 2
        and result['existing_reference']['coverage']['continuous_between_intervals'] is False,
        'DR3_HANDOFF_FULL_SOURCE_OVERLAP_LIFECYCLE_DISJOINT_REFERENCE')
    common._benchmark(result['benchmark'])
    return dict(status='DR3_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION',
        dataset_id=DATASET_ID, contract=CONTRACT, candidate=copy.deepcopy(candidate),
        source_root_relative='out/shadow', candidate_relative=PREFIX+'/candidate.json',
        source_rows=candidate['source_rows'], prior_budgets_reset=False,
        receipt_sha256={name:common.digest(raw) for name,raw in documents.items()},
        prior_prefix_proof_sha256=original_proof_pin,
        prior_comparison_stream_sha256=original['exact_stream_sha256'],
        projection_reuse_proof_sha256=common.digest(documents['out/projection-reuse-proof.json']),
        normalization_receipt_sha256=dict(d.NORM_RECEIPTS),
        new_db_full_row_comparison=False, actual_collection_attested=False,
        consumer_released=False, publication_authorized=False, manifest_changed=False,
        source_payload_rehashed=False, runtime_writes=0, network_requests=0, raw_deleted=0,
        remaining_gates=['PINNED_WHEEL_REGRESSION','FULL_SHARD_INDEX_HASH_LINK_AUDIT',
            'REAL_BOBBY_THANHVUONG_READ_DENY','EXACT_ADDITIVE_CAS','POST_CAS_SMOKE'])


def receipt_path(root, name):
    """Explicit original-proof exception; every other receipt is own DR3 output."""
    require(name in REQUIRED, 'DR3_HANDOFF_ONLY_DECLARED_RECEIPT_PATH')
    return d.old.RUN/'out/prefix-proof.json' if name == 'original-proof.json' else Path(root)/name


def observe(root, actual):
    require(actual.get('Id') == CONTAINER_ID, 'DR3_HANDOFF_EXACT_ACTUAL_INSPECT')
    if actual['State']['Running']:
        return dict(status='WAIT_EXACT_DR3_WORKER_LIVE', container_id=CONTAINER_ID,
            metadata_read_bytes=0, runtime_writes=0, payload_reads=0,
            restart_authorized=False, publication_authorized=False)
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir(),
        'DR3_HANDOFF_PHYSICAL_PRIVATE_ROOT')
    documents = {}; total = 0
    for name in REQUIRED:
        path = receipt_path(root, name)
        if not path.exists():
            return dict(status='STOP_TERMINAL_RECEIPT_MISSING_RETAIN_NO_RETRY', missing=name,
                metadata_read_bytes=total, runtime_writes=0, payload_reads=0,
                restart_authorized=False, publication_authorized=False)
        before = path.stat()
        require(path.resolve() == path and not path.is_symlink() and path.is_file()
            and 0 < before.st_size <= MIB and total+before.st_size <= 4*MIB,
            'DR3_HANDOFF_BOUNDED_REGULAR_METADATA')
        with path.open('rb') as stream:
            raw = stream.read(before.st_size+1)
        require(len(raw) == before.st_size, 'DR3_HANDOFF_COMPLETE_METADATA_READ')
        signature = lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
        require(signature(before) == signature(path.stat()), 'DR3_HANDOFF_METADATA_CHANGED_DURING_READ')
        documents[name] = raw; total += len(raw)
    result = validate(documents, actual)
    result.update(metadata_read_bytes=total, payload_reads=0)
    return result


def main():
    import argparse
    import subprocess
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', required=True, action='store_true')
    parser.parse_args()
    raw = subprocess.check_output(['sudo','-n','docker','inspect',*PIN_HOLDERS], timeout=20)
    require(0 < len(raw) <= MIB, 'DR3_HANDOFF_BOUNDED_FRESH_INSPECT')
    actuals = json.loads(raw)
    interlock = manifest_pin_holders(actuals)
    result = observe(d.RUN.resolve(), next(x for x in actuals if x['Id'] == CONTAINER_ID))
    result['manifest_pin_interlock'] = interlock
    print(json.dumps(result, sort_keys=True, default=str))
    return 0 if result['status'] in {'WAIT_EXACT_DR3_WORKER_LIVE',
        'DR3_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION'} else 1


if __name__ == '__main__':
    raise SystemExit(main())
