"""Reuse six genuinely completed S1 projections; no SQLite rescan or copy.

DR2 stopped after producing/validating all six, not after full acceptance.
Its exact image/startup/terminal pins attest ONLY this partial source step.
The successor's unchanged build still hashes/schema-checks/re-normalizes every
projected row. This neither certifies the whole non-book dataset nor publishes.
"""
import json
from pathlib import Path

from collectors.okx.history_snapshot import safe
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from collectors.okx.supplement_plan import supplement_plan
from tools.okx_overnight import dr2_release_handoff as prior

MIB = 1024**2
RECEIPT_PINS = {**prior.STARTUP_PINS,
    'out/source-hash-proof.json': 'df96809c97279671394843ada321f4fd13d22852e18ae42936a8c6bea257f440',
    'out/terminal.json': '0eafa481ab0a55c122eb6080ac465dd13496a55579770c5d7b4f1f5aec920a0d',
    'completion.json': '9a78a2517cb4651e3d912f742d0ccd666276876ade1e36621a1164f807c74ba8',
}
PROJECTION_PINS = {
    'bars-BETH-ETH': '0dcdbb0d8d4afa71654e2028323da3d08846d36c648b56900f933fa0178ab100',
    'bars-ETH-USD-SWAP': '7409564d3295ee7a4cd091627736ba281b240b742d7c05dcf89fb0ce71786145',
    'bars-ETH-USDT-SWAP': 'c8e44392788ba740f96abc3beee17bd134db7d9c25f98476a81a63f70399b09c',
    'bars-ETH-USDT': 'be875e7a72adfc90b509809aa6aca3b65ba8b1c8048841eb17da33509d5ea993',
    'mark-ETH-USD-SWAP': 'bef854387eef9a2394ae3e99f4c2a523bf2206fe3a2416db268463ea52b2e26a',
    'mark-ETH-USDT-SWAP': 'a7cfbe1b3ad461ecb683a3ce6784156645ad2e17c8baec8dea9f8ecfd21e52aa',
}


def qualified_predecessor(documents, actual, *, receipt_pins=RECEIPT_PINS):
    require(set(documents) == set(receipt_pins) == set(RECEIPT_PINS)
        and all(type(raw) is bytes and 0 < len(raw) <= MIB for raw in documents.values())
        and sum(map(len, documents.values())) <= 4*MIB
        and all(prior.common.digest(documents[k]) == pin for k,pin in receipt_pins.items()),
        'S1_REUSE_AUTHENTIC_BOUNDED_DR2_RECEIPTS')
    v = {k:json.loads(raw) for k,raw in documents.items()}
    terminal, completion, reg, a = (v[k] for k in
        ('out/terminal.json','completion.json','registration.json','activation.json'))
    state = actual['State']
    require(actual['Id'] == v['launch.json']['container_id'] == prior.CONTAINER_ID
        and state['Status'] == 'exited' and state['ExitCode'] == 1 and state['Pid'] == 0
        and not any(state[k] for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
        and not state.get('Error') and actual['RestartCount'] == 0,
        'S1_REUSE_EXACT_ACTUAL_DR2_TERMINAL_NOT_SUCCESS')
    require(a['packet'] == reg['packet'] == prior.d.PACKET and a['caps'] == reg['caps'] == prior.d.CAPS
        and reg['activation_sha256'] == prior.common.digest(documents['activation.json'])
        and a['source_sha256'] == reg['source_sha256']
        and a['source_zip_sha256'] == reg['source_zip_sha256']
        and completion['status'] == terminal['status'] == 'DR2_STOP_RETAINED_NO_RETRY'
        and completion['container_id'] == actual['Id'] and completion['start_consumed'] is True
        and completion['worker_terminal'] == terminal and terminal['result'] is None
        and terminal['failure'] == dict(type='TimeoutError',reason='DR2_SIGNAL_OR_HARD_GUARD',
            stage='AUTHENTIC_PREFIX_REUSE_THEN_FORWARD')
        and completion['older_read_tail'] == 'UNKNOWN_NOT_REFUNDED'
        and completion['prior_budgets_reset'] is completion['consumer_released'] is False
        and completion['network_requests'] == completion['raw_deleted'] == 0,
        'S1_REUSE_ONLY_COMPLETED_PROJECTION_STAGE_NO_FULL_ACCEPTANCE')
    prior.execution_profile(actual,v['out/kernel.json'],container_id=actual['Id'],
        command=prior.bootstrap(reg['source_zip_sha256']),host_netns=reg['host_netns'],
        resource_profile=(2,4*prior.d.GIB))
    require({x['Destination']:(x['Source'],x['RW']) for x in actual['Mounts'] if x['Type']=='bind'}
        == prior._mounts(v['start.json']['command'])
        and v['out/profile.json']['passed'] is True and v['out/fixtures.json']['passed'] is True
        and v['out/fixtures.json']['tests_run'] == 169 and v['out/fixtures.json']['skipped'] == 0
        and v['out/profile.json']['source_zip_sha256'] ==
            v['out/fixtures.json']['source_zip_sha256'] == reg['source_zip_sha256'],
        'S1_REUSE_ACTUAL_PINNED_CODECS_AND_READONLY_SOURCES')
    source = v['out/source-hash-proof.json']
    require(source['status'] == 'VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY'
        and len(source['files']) == 248 and source['execution_approved'] is source['consumer_released'] is False
        and source['raw_deleted'] == 0, 'S1_REUSE_FULL_T1_HASH_STAGE_COMPLETED')
    return dict(status='QUALIFIED_S1_PROJECTION_REUSE_NOT_FULL_ACCEPTANCE',
        predecessor_packet=prior.d.PACKET,source_zip_sha256=reg['source_zip_sha256'],
        receipt_sha256=dict(receipt_pins),source_sha256=dict(reg['source_sha256']),
        full_nonbook_accepted=False,consumer_released=False,journal_rescanned=False,
        output_copied=False,network_requests=0,raw_deleted=0,
        retained_debits=dict(cpu_seconds=completion['final_cpu_seconds_charged'],
            read_known_lower_bound=completion['retained_read_lower_bound']
                +completion['final_read_bytes_charged'],
            temp_bytes=terminal['observed_resources']['temp_bytes'],
            output_bytes=terminal['observed_resources']['output_bytes'],
            older_read_tail='UNKNOWN_NOT_REFUNDED',prior_budgets_reset=False))


def descriptor(value, request):
    require(value['status'] == 'PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED'
        and value['request'] == request and value['rows'] == 43201
        and value['coverage_status'] == 'REQUESTED_MINUTES_COMPLETE'
        and value['first_ms'] == request['start_ms'] and value['last_ms'] == request['end_ms']-60000
        and value['max_observed_gap_ms'] == 60000
        and value['known_time_basis'] == 'MODELED_HISTORICAL_TIME_NOT_OBSERVED_PUBLICATION'
        and value['source_history_complete'] is value['consumer_released'] is value['permanent_updater'] is False
        and value['raw_deleted'] == 0 and prior.common._pin(value['selected_revision_watermark_sha256'])
        and 0 < value['source_parts_audited'] <= 8192
        and 0 < len(value['parts']) <= 8192
        and sum(p['rows'] for p in value['parts']) == 43201,
        'S1_REUSE_EXACT_FROZEN_REQUEST_COVERAGE_AND_PROVENANCE')
    for part in value['parts']:
        require(type(part['rows']) is int and 0 < part['rows'] <= 4096
            and type(part['bytes']) is int and 0 < part['bytes'] <= 16*MIB
            and prior.common._pin(part['sha256']), 'S1_REUSE_FINITE_PINNED_PARTS')


def artifacts(root, documents, actual, *, guard, charge,
        receipt_pins=RECEIPT_PINS, projection_pins=PROJECTION_PINS):
    """Bounded immutable hashes only; no database open, encode or deletion."""
    proof = qualified_predecessor(documents,actual,receipt_pins=receipt_pins)
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir(),
        'S1_REUSE_PHYSICAL_READONLY_DR2_ROOT')
    plan = supplement_plan()['histories']
    require(set(projection_pins) == {item['name'] for item in plan}, 'S1_REUSE_ALL_SIX_EXACT_NAMES')
    selected = []; expected = []; total = 0; parts = 0
    for item in plan:
        guard(); location = root/'out/api'/item['name']; report = safe(location,'candidate.json')
        require(0 < report.stat().st_size <= MIB, 'S1_REUSE_SMALL_DESCRIPTOR')
        size = report.stat().st_size; charge(2*size); total += 2*size
        require(sha(report) == projection_pins[item['name']], 'S1_REUSE_FROZEN_DESCRIPTOR_PIN')
        value = json.loads(report.read_bytes()); descriptor(value,item['request'])
        seen = set()
        for part in value['parts']:
            guard(); path = safe(location,part['path'])
            require(path not in seen and path.is_file() and not path.is_symlink()
                and path.stat().st_size == part['bytes'], 'S1_REUSE_DISTINCT_UNCHANGED_PART')
            seen.add(path); charge(2*part['bytes']); total += 2*part['bytes']; parts += 1
            require(total <= 512*MIB and parts <= 512, 'S1_REUSE_COMPLETE_FINITE_READ_CAP')
            require(sha(path) == part['sha256'], 'S1_REUSE_COMPLETE_PART_SHA')
        selected.append(dict(root=str(location),report_sha256=projection_pins[item['name']]))
        request = item['request']
        expected.append(dict(kind=request['kind'],instrument=request['identity'],bar='1m',
            start_ms=request['start_ms'],end_ms=request['end_ms']))
    proof.update(projections=6,rows=6*43201,parts=parts,read_charged_bytes=total,
        projection_sha256=dict(projection_pins),successor_must_revalidate_every_row=True,
        successor_row_revalidation_completed=False)
    return selected, expected, proof
