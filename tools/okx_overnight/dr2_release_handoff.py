"""Bounded read-only DR2 handoff; never forge DR1/N02 success or publish.

Only authentic completed receipts plus fresh exact-ID inspect can qualify this
metadata handoff. The existing shard/wheel/ACL/CAS/native-user gates remain.
No source payload, database, mutable journal, launcher or updater is opened.
"""
import copy
import json
from pathlib import Path

from collectors.okx.catalog import strict_json
from collectors.okx.nonbook_t1 import require
from loaders.okx_nonbook import CONTRACT, DATASET_ID
from loaders.okx_nonbook_schema import NONBOOK_NUMERIC_PROFILE
from tools.okx_overnight import a1_dr2 as d, dr1_release_handoff as common
from tools.okx_overnight.a1_dr2_control import bootstrap
from tools.okx_overnight.n204_offline_profile import validate as execution_profile

MIB = 1024**2
PREFIX = common.PREFIX
CONTAINER_ID = '0feeb300f766e12ef3c2003d44b2491cb0eda8c01988f736d778d945aa64e10f'
PIN_HOLDERS = (CONTAINER_ID, common.CONTAINER_ID, common.V06_CONTAINER_ID)
STARTUP_PINS = {
    'activation.json': '5c1f0244a4672cf560b502c813122277f658be5534d1327a187bf1a89d506eb7',
    'registration.json': '5104409f17ad7dcc110cc222c6dea314eca19f83536f5e7adea818d7bf2539d9',
    'start.json': 'eb3bc6bbaf880bb7ed88d4e6b605f21a90df935c608fa843b61278c7e7c9f9fc',
    'launch.json': '36ecb383402055eba3aea3f529e805d25cf6fcf623afc88a129e1d65a6636764',
    'out/profile.json': '0a571b51523b38b5c70127c6d2aabff9c6ced5a0f2dab0d8ab9a04a0210258aa',
    'out/fixtures.json': '5381f13f48a2ec163c69de4d0baee31b9b602fc3a7587785990d1ea3931dba8c',
    'out/kernel.json': '2cfbf84513b871408cbf81dd95d4f799b8d7704206e4e61ed96e0fd71f36d32a',
}
REQUIRED = (*STARTUP_PINS, 'out/initial-fit.json', 'out/source-hash-proof.json',
    'out/prefix-proof.json', 'out/prefix-fit.json', 'out/terminal.json',
    'completion.json', 'out/shadow/'+PREFIX+'/candidate.json', 'original-proof.json')


def manifest_pin_holders(actuals):
    require(isinstance(actuals, list) and len(actuals) == len(PIN_HOLDERS)
        and {x.get('Id') for x in actuals} == set(PIN_HOLDERS),
        'DR2_HANDOFF_ALL_EXACT_PIN_HOLDERS')
    running = []
    for item in actuals:
        state = item['State']
        require(type(state['Running']) is bool, 'DR2_HANDOFF_EXACT_RUNNING_STATE')
        if state['Running']:
            running.append(item['Id'])
        else:
            require(state['Status'] == 'exited' and state['Pid'] == 0,
                'DR2_HANDOFF_ACTUAL_TERMINAL_REQUIRED')
    return dict(status='WAIT_FROZEN_MANIFEST_PIN_HOLDERS' if running else
        'PIN_HOLDERS_TERMINAL_NOT_PUBLICATION_AUTHORITY',
        running_container_ids=sorted(running), manifest_write_allowed=False,
        v06_data_accepted=False, restart_authorized=False)


def _mounts(command):
    require(isinstance(command, list) and all(type(v) is str for v in command),
        'DR2_HANDOFF_PINNED_START_COMMAND')
    expected = {}
    for i, word in enumerate(command):
        if word != '--mount':
            continue
        fields = command[i+1].split(',')
        require(fields[0] == 'type=bind' and len(fields) in (3, 4),
            'DR2_HANDOFF_EXACT_BIND_GRAMMAR')
        values = dict(v.split('=', 1) for v in fields[:3])
        src, dst = values['src'], values['dst']
        require(src.startswith('/') and '..' not in Path(src).parts and dst not in expected
            and (len(fields) == 3 or fields[3] == 'readonly'),
            'DR2_HANDOFF_DISTINCT_PHYSICAL_BIND')
        expected[dst] = (src, len(fields) == 3)
    require(set(expected) == {'/source.zip', '/activation.json', '/registration.json', '/out',
        '/worker-tmp', '/old', '/dr1', '/cal', '/t1', '/s1', '/manifest.json', '/storage',
        '/identity.json', '/policy.json', '/monitor', '/local-check'}
        and {dst for dst, (_, rw) in expected.items() if rw} == {'/out', '/worker-tmp'},
        'DR2_HANDOFF_ORIGINALS_RO_ONLY_OWN_OUTPUT_RW')
    return expected


def validate(documents, actual, *, startup_pins=STARTUP_PINS,
        original_proof_pin=d.cal.RECEIPTS['out/prefix-proof.json']):
    """Pure metadata qualification, not attestation of inspect collection."""
    require(isinstance(documents, dict) and set(documents) == set(REQUIRED)
        and all(type(raw) is bytes and 0 < len(raw) <= MIB for raw in documents.values())
        and sum(map(len, documents.values())) <= 4*MIB, 'DR2_HANDOFF_BOUNDED_COMPLETE_METADATA')
    require(set(startup_pins) == set(STARTUP_PINS)
        and all(common._pin(pin) and common.digest(documents[name]) == pin
            for name, pin in startup_pins.items())
        and common.digest(documents['original-proof.json']) == original_proof_pin,
        'DR2_HANDOFF_AUTHENTIC_STARTUP_ORIGINAL_PROOF_PINS')
    v = {name: strict_json(raw) for name, raw in documents.items()}
    a, reg = v['activation.json'], v['registration.json']
    require(a['packet'] == reg['packet'] == d.PACKET and a['caps'] == reg['caps'] == d.CAPS
        and a['started_epoch'] == d.STARTED and a['deadline_epoch'] == reg['deadline_epoch'] == d.DEADLINE
        and a['max_starts'] == reg['max_starts'] == 1 and a['retries'] == 0
        and a['prior_budgets_reset'] is False
        and reg['activation_sha256'] == common.digest(documents['activation.json'])
        and reg['source_zip_sha256'] == a['source_zip_sha256']
        and reg['source_sha256'] == a['source_sha256']
        and a['independent_read_grant_bytes'] == d.CAPS['read_bytes']
        and a['retained']['older_read_tail'] == 'UNKNOWN_NOT_REFUNDED'
        and reg['cpu_seconds_debit'] == a['retained']['cpu_seconds_debit']+d.PREP_CPU+d.CONTROL_CPU
        and reg['read_bytes_debit'] == d.PREP_READ+d.CONTROL_READ,
        'DR2_HANDOFF_ORIGINAL_DR2_AUTHORITY_AND_COSTS')
    require(actual['Id'] == v['launch.json']['container_id'] == CONTAINER_ID
        and v['start.json']['start_number'] == 1 and v['start.json']['retries'] == 0,
        'DR2_HANDOFF_EXACT_ONE_ACTUAL_START')
    execution_profile(actual, v['out/kernel.json'], container_id=CONTAINER_ID,
        command=bootstrap(reg['source_zip_sha256']), host_netns=reg['host_netns'],
        resource_profile=(2, 4*d.GIB))
    require({x['Destination']:(x['Source'], x['RW']) for x in actual['Mounts']
        if x['Type'] == 'bind'} == _mounts(v['start.json']['command']),
        'DR2_HANDOFF_EXACT_PINNED_MOUNTS')
    profile, fixtures = v['out/profile.json'], v['out/fixtures.json']
    require(profile['passed'] is True and profile['source_zip_sha256'] ==
        fixtures['source_zip_sha256'] == reg['source_zip_sha256']
        and fixtures['passed'] is True and fixtures['tests_run'] == 169 and fixtures['skipped'] == 0,
        'DR2_HANDOFF_ACTUAL_MATCHING_PROFILE_FIXTURES')
    terminal, completed = v['out/terminal.json'], v['completion.json']
    d.completed(actual, terminal)
    require(completed['status'] == 'DR2_COMPLETE_PRIVATE_NOT_PUBLISHED'
        and completed['failure'] is None and completed['container_id'] == CONTAINER_ID
        and completed['start_consumed'] is True and completed['worker_terminal'] == terminal
        and completed['older_read_tail'] == 'UNKNOWN_NOT_REFUNDED'
        and completed['independent_read_grant_bytes'] == d.CAPS['read_bytes']
        and completed['prior_budgets_reset'] is completed['consumer_released'] is False
        and completed['network_requests'] == completed['raw_deleted'] == 0
        and completed['retained_read_lower_bound'] == a['retained']['spent_read_lower_bound'] > 0
        and completed['preparation_profile'] == a['preparation_profile']
        and completed['controller_profile'] == a['controller_profile']
        and terminal['finished_epoch'] <= completed['finished_epoch'] <= d.DEADLINE,
        'DR2_HANDOFF_SETTLED_COMPLETION_NOT_WORKER_ALONE')
    prep, light = a['preparation_profile'], a['controller_profile']
    require(prep['applied_before_heavy_imports'] is True and light['applied_before_worker'] is True
        and prep['enforced'] == {'cpu.max':'200000 100000','memory.max':str(d.GIB),
            'memory.swap.max':'0','pids.max':'128'}
        and light['enforced'] == {'cpu.max':'25000 100000','memory.max':str(256*d.MIB),
            'memory.swap.max':'0','pids.max':'64'}
        and prep['measured_before_controller']['process_tree_cpu_seconds'] < d.PREP_CPU
        and prep['measured_before_controller']['process_io']['rchar'] <= d.PREP_READ
        and 0 < light['memory_current_bytes'] <= 256*d.MIB,
        'DR2_HANDOFF_PREPARATION_AND_LIGHTWEIGHT_CONTROLLER_QUALIFIED')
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
        'DR2_HANDOFF_FINAL_CONTROL_COST_SETTLEMENT')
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
        'DR2_HANDOFF_AUTHENTIC_TRANSITIVE_PREFIX_NOT_FRESH_COMPARISON')
    for name in ('out/initial-fit.json', 'out/prefix-fit.json'):
        fit = v[name]
        require(fit['status'] == 'RESUME_FINITE_FIT_PASS_NOT_ACCEPTANCE'
            and fit['blocking_resources'] == [] and fit['all_prior_costs_preserved'] is True
            and fit['source_accepted'] is False and fit['spill_completion_guaranteed'] is False
            and fit['pipeline_temp_hard_cap'] == d.PIPELINE_TEMP_CAP
            and set(fit['estimated_totals']) == {'cpu_seconds','read_bytes','temp_bytes','output_bytes'}
            and all(common._number(n) and n <= d.CAPS[k] for k,n in fit['estimated_totals'].items()),
            'DR2_HANDOFF_DURABLE_INITIAL_AND_PREFIX_FIT')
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
        'DR2_HANDOFF_EXACT_FINAL_CANDIDATE_AND_PROOF_CHAIN')
    source = v['out/source-hash-proof.json']
    require(source['status'] == 'VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and len(source['files']) == 248 and source['execution_approved'] is False
        and source['consumer_released'] is False and source['raw_deleted'] == 0
        and len(result['native_overlaps']) == 8
        and len({x['logical_file_key'] for x in result['native_overlaps']}) == 8
        and len(result['lifecycle']) == 2
        and {x['inst_type'] for x in result['lifecycle']} == {'OPTION','FUTURES'}
        and all(x['native_readback'] is True for x in result['lifecycle'])
        and result['existing_reference']['new_reference_capture'] is False
        and len(result['existing_reference']['coverage']['intervals']) == 2
        and result['existing_reference']['coverage']['continuous_between_intervals'] is False,
        'DR2_HANDOFF_ALL_SOURCE_OVERLAP_LIFECYCLE_AND_DISJOINT_REFERENCE')
    common._benchmark(result['benchmark'])
    return dict(status='DR2_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION',
        dataset_id=DATASET_ID, contract=CONTRACT, candidate=copy.deepcopy(candidate),
        source_root_relative='out/shadow', candidate_relative=PREFIX+'/candidate.json',
        receipt_sha256={name:common.digest(raw) for name,raw in documents.items()},
        prior_prefix_proof_sha256=original_proof_pin,
        prior_comparison_stream_sha256=original['exact_stream_sha256'],
        new_db_full_row_comparison=False, actual_collection_attested=False,
        consumer_released=False, publication_authorized=False, manifest_changed=False,
        source_payload_rehashed=False, runtime_writes=0, network_requests=0, raw_deleted=0,
        remaining_gates=['PINNED_WHEEL_REGRESSION','FULL_SHARD_INDEX_HASH_LINK_AUDIT',
            'REAL_BOBBY_THANHVUONG_READ_DENY','EXACT_ADDITIVE_CAS','POST_CAS_SMOKE'])


def observe(root, actual):
    require(actual.get('Id') == CONTAINER_ID, 'DR2_HANDOFF_EXACT_ACTUAL_INSPECT')
    if actual['State']['Running']:
        return dict(status='WAIT_EXACT_DR2_WORKER_LIVE', container_id=CONTAINER_ID,
            metadata_read_bytes=0, runtime_writes=0, payload_reads=0,
            restart_authorized=False, publication_authorized=False)
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir(),
        'DR2_HANDOFF_PHYSICAL_PRIVATE_ROOT')
    documents = {}; total = 0
    for name in REQUIRED:
        path = d.old.RUN/'out/prefix-proof.json' if name == 'original-proof.json' else root/name
        if not path.exists():
            return dict(status='STOP_TERMINAL_RECEIPT_MISSING_RETAIN_NO_RETRY', missing=name,
                metadata_read_bytes=total, runtime_writes=0, payload_reads=0,
                restart_authorized=False, publication_authorized=False)
        before = path.stat()
        require(path.resolve() == path and not path.is_symlink() and path.is_file()
            and 0 < before.st_size <= MIB and total+before.st_size <= 4*MIB,
            'DR2_HANDOFF_BOUNDED_REGULAR_METADATA')
        with path.open('rb') as stream:
            raw = stream.read(before.st_size+1)
        after = path.stat()
        signature = lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
        require(len(raw) == before.st_size and signature(before) == signature(after),
            'DR2_HANDOFF_METADATA_CHANGED_DURING_READ')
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
    require(0 < len(raw) <= MIB, 'DR2_HANDOFF_BOUNDED_FRESH_INSPECT')
    actuals = json.loads(raw)
    interlock = manifest_pin_holders(actuals)
    result = observe(d.RUN, next(x for x in actuals if x['Id'] == CONTAINER_ID))
    result['manifest_pin_interlock'] = interlock
    print(json.dumps(result, sort_keys=True, default=str))
    return 0 if result['status'] in {'WAIT_EXACT_DR2_WORKER_LIVE',
        'DR2_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION'} else 1


if __name__ == '__main__':
    raise SystemExit(main())
