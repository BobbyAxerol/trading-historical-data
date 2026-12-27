"""Bounded metadata recovery audit; never opens DB/WAL or market payloads.

An unchanged receipt/inode is not a fresh payload hash or a resumable DuckDB
prefix. This module has no container/signal/network/publication entry point.
"""
import hashlib
import json
import os
from pathlib import Path
import stat
import time

from collectors.okx.nonbook_input import validate_ref
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import a1_inventory as inv
from tools.okx_overnight.a1_supervision import controller_accounting, integer

MIB = 1024**2


class MetadataBudget:
    def __init__(self, cap=64*MIB):
        self.cap = integer(cap, positive=True)
        require(self.cap <= 64*MIB, 'A1_RECOVERY_METADATA_MAXIMUM')
        self.reserved = self.observed = 0

    def read(self, path, *, pin=None, stamp=None):
        path = Path(path)
        require(path.is_absolute() and path.resolve() == path,
            'A1_RECOVERY_PHYSICAL_METADATA')
        before = inv.signature(path)
        require(stamp is None or before == stamp, 'A1_RECOVERY_RECEIPT_IDENTITY')
        require(0 < before[2] <= 4*MIB, 'A1_RECOVERY_SINGLE_METADATA_CAP')
        # Charge the growth-detection byte before opening; no refund on error.
        require(self.reserved+before[2]+1 <= self.cap, 'A1_RECOVERY_METADATA_CAP')
        self.reserved += before[2]+1
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as stream:
            actual = os.fstat(stream.fileno())
            require(stat.S_ISREG(actual.st_mode) and _stamp(actual) == before,
                'A1_RECOVERY_METADATA_OPEN_IDENTITY')
            raw = stream.read(before[2]+1)
            self.observed += len(raw)
            require(len(raw) == before[2] and _stamp(os.fstat(stream.fileno())) == before
                and inv.signature(path) == before, 'A1_RECOVERY_METADATA_CHANGED')
        digest = hashlib.sha256(raw).hexdigest()
        require(pin is None or digest == pin, 'A1_RECOVERY_METADATA_HASH')

        def pairs(entries):
            result = {}
            for key, value in entries:
                require(key not in result, 'A1_RECOVERY_DUPLICATE_JSON_KEY')
                result[key] = value
            return result

        def constant(_):
            require(False, 'A1_RECOVERY_NONFINITE_JSON')

        result = json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)
        require(isinstance(result, dict), 'A1_RECOVERY_METADATA_OBJECT')
        return result, digest


def _stamp(st):
    return [getattr(st, key) for key in ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns')]


def retained_inputs(root, bound, checkpoint, *, budget, guard):
    """Compare original 248 receipts to independently pinned capture checkpoint.

    Stat all declared Parquet files. Old inventory has no per-part inode pin:
    size/device checks must NOT be described as unchanged part contents.
    """
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir(),
        'A1_RECOVERY_PHYSICAL_INPUT_ROOT')
    artifacts, refs = bound['artifacts'], checkpoint['files']
    require(len(artifacts) == len(refs) == 248
        and len({x['relative'] for x in artifacts}) == 248
        and len({x['logical_file_key'] for x in refs}) == 248,
        'A1_RECOVERY_EXACT248')
    groups = {name: dict(files=0, parts=0, rows=0, parquet_bytes=0) for name in inv.GROUPS}
    snapshot = hashlib.sha256()
    paths = set()
    for item, ref in zip(artifacts, refs):
        guard()
        relative = item['relative']
        require(relative == ref['candidate_relative'] and item['report_sha256'] == ref['report_sha256']
            and item['group'] in groups, 'A1_RECOVERY_CHECKPOINT_BINDING')
        receipt = inv.local(root, relative+'/candidate.json')
        report, _ = budget.read(receipt, pin=ref['report_sha256'], stamp=item['receipt_signature'])
        require(report['source']['logical_file_key'] == ref['logical_file_key']
            and '/'.join(report['source'][k] for k in ('module', 'inst_type', 'scope')) == item['group']
            and report['raw_sha256'] == item['raw_sha256']
            and report['profile_sha256'] == item['profile_sha256']
            and item['rows'] == ref['rows'] == report['selected_rows']
            and item['parts'] == ref['parts'] == len(report['parts'])
            and ref['conflicting_revisions'] == report['conflicting_revision_rows'] == 0
            and report['consumer_released'] is False and report['raw_deleted'] == 0,
            'A1_RECOVERY_RECEIPT_COUNTS_SOURCE')
        raw = inv.local(root, 'download/blobs/'+item['raw_sha256']+'.zip')
        ledger = inv.local(root, relative+'/events.sqlite')
        require(inv.signature(raw) == item['raw_signature']
            and inv.signature(ledger) == item['ledger_signature'],
            'A1_RECOVERY_RAW_LEDGER_IDENTITY')
        facts = groups[item['group']]
        rows = 0
        for part in report['parts']:
            validate_ref(report, part)
            name = relative+'/'+part['path']
            require(name not in paths, 'A1_RECOVERY_DUPLICATE_PART')
            paths.add(name)
            stamp = inv.signature(inv.local(root, name))
            require(stamp[0] == item['receipt_signature'][0] and stamp[2] == part['bytes'],
                'A1_RECOVERY_PART_SIZE_DEVICE')
            snapshot.update(json.dumps([name, stamp, part['sha256']], separators=(',', ':')).encode()+b'\n')
            rows += part['rows']
            facts['parquet_bytes'] += part['bytes']
        require(rows == item['rows'], 'A1_RECOVERY_PART_ROW_TOTAL')
        require(inv.signature(receipt) == item['receipt_signature']
            and inv.signature(raw) == item['raw_signature']
            and inv.signature(ledger) == item['ledger_signature'],
            'A1_RECOVERY_ARTIFACT_CHANGED')
        facts['files'] += 1
        facts['parts'] += item['parts']
        facts['rows'] += rows
    require(all(g['files'] == 31 for g in groups.values()) and all(
        all(groups[key][field] == bound['groups'][key][field] for field in groups[key]) for key in groups)
        and len(paths) == bound['parquet_parts']
        and sum(g['rows'] for g in groups.values()) == bound['parquet_rows'],
        'A1_RECOVERY_EIGHT_GROUPS_TOTALS')
    guard()
    return dict(status='RETAINED248_METADATA_MATCH_NOT_PAYLOAD_ACCEPTANCE',
        files=248, parts=len(paths), rows=bound['parquet_rows'], groups=groups,
        receipts_sha256_verified=248, raw_ledger_original_signatures_verified=True,
        part_checks='EXISTENCE_SIZE_DEVICE_ONLY_NO_ORIGINAL_PART_INODE_PINS',
        observed_part_stat_digest=snapshot.hexdigest(), payload_read_bytes=0,
        payload_sha256_verified=False, database_opened=False,
        database_prefix_verified=False, acceptance_pass=False, consumer_released=False)


def recovery_accounting(completion, *, additional_read_bytes, additional_cpu_seconds):
    """No fabricated final meter: a sample gives an upper bound on headroom.

    NOT a debit settlement/remaining grant. In particular, none of the positive
    upper bound is spendable by a new heavy worker without terminal evidence.
    """
    from tools.okx_overnight import a1_full as a1
    from tools.okx_overnight.a1_supervision import finite
    result = controller_accounting(completion)
    reads = result['read_bytes_charged_at_least']+integer(additional_read_bytes)
    cpu = result['cpu_seconds_charged_at_least']+finite(additional_cpu_seconds)
    result.update(read_bytes_charged_at_least=reads, cpu_seconds_charged_at_least=cpu,
        read_headroom_upper_bound_bytes=max(0, a1.A1_CAPS['read_bytes']-reads),
        cpu_headroom_upper_bound_seconds=max(0, a1.A1_CAPS['cpu_seconds']-cpu),
        provable_remaining_read_budget_bytes=0,
        reason='FINAL_WORKER_LOGICAL_RCHAR_TAIL_UNAVAILABLE_NO_REFUND_OR_ASSUMED_ZERO',
        new_worker_admissible=False, quota_changed=False)
    return result


def main():
    """One finite normal-slot audit; optional exact additive approved receipt."""
    import argparse
    import resource
    from tools.okx_overnight import a1_full as a1, a1_meter as meter
    from tools.okx_overnight.n02_tests import normal_slot
    from tools.run_okx_nonbook_t1_20261112 import OUTPUT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--record-approved-metadata', action='store_true')
    args = parser.parse_args()
    if args.record_approved_metadata:
        require(os.environ.get('PRIMUS_HMD_A1_RECOVERY_METADATA_20261114_APPROVED') == 'approved',
            'A1_RECOVERY_METADATA_RECORD_APPROVAL')
    normal_slot()
    began = time.monotonic()
    resource.setrlimit(resource.RLIMIT_CPU, (60, 60))
    resource.setrlimit(resource.RLIMIT_AS, (512*MIB, 512*MIB))
    os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
    budget = MetadataBudget()
    before = meter.process_measurement()

    def guard():
        require(time.monotonic()-began < 120 and time.time() < a1.DEADLINE-60,
            'A1_RECOVERY_PREFLIGHT_CLOCK')

    guard()
    activation, activation_pin = budget.read(a1.RUN/'activation.json')
    a1.validate_activation(activation, now=time.time())
    registration, registration_pin = budget.read(a1.RUN/'n02-a1-registration.json')
    require(registration['activation_sha256'] == a1.digest(activation)
        and registration['caps'] == a1.A1_CAPS and registration['deadline_epoch'] == a1.DEADLINE
        and registration['readiness']['checkpoint_sha256'] == a1.c.CHECKPOINT,
        'A1_RECOVERY_ORIGINAL_AUTHORITY')
    checkpoint, checkpoint_pin = budget.read(OUTPUT.resolve()/'n01-b2-checkpoint.json', pin=a1.c.CHECKPOINT)
    bound, bound_pin = budget.read(a1.RUN/'bulk/a1/input-inventory.json')
    completion, completion_pin = budget.read(a1.RUN/'completion.json')
    retained = retained_inputs(OUTPUT.resolve(), bound, checkpoint, budget=budget, guard=guard)
    after = meter.process_measurement()
    # Absolute process CPU/rchar includes startup/imports; keep both the delta
    # and conservative whole-process charge. Prep/tests/probes are separate
    # prior unsettled debits, not silently refunded by this one audit.
    reads = max(budget.reserved, after['process_io']['rchar'])
    accounting = recovery_accounting(completion, additional_read_bytes=reads+64*1024,
        additional_cpu_seconds=after['process_tree_cpu_seconds']+2)
    result = dict(status='RECOVERY_PREFLIGHT_BLOCKED_NO_WORKER_START',
        retained_inputs=retained, accounting=accounting,
        original_pins=dict(activation=activation_pin, registration=registration_pin,
            checkpoint=checkpoint_pin, bound_inventory=bound_pin, completion=completion_pin),
        observation_epoch=time.time(), metadata_read_bytes=budget.observed,
        metadata_reserved_bytes=budget.reserved, process=after,
        process_read_delta_bytes=after['process_io']['rchar']-before['process_io']['rchar'],
        conservative_audit_read_charge_bytes=reads,
        finalization_read_reserve_bytes=64*1024, finalization_cpu_reserve_seconds=2,
        output_reserve_bytes=64*1024,
        unsettled_prior_design_prep_test_probe_costs_retained=True,
        wall_seconds=time.monotonic()-began, container_starts=0, database_opened=False,
        raw_deleted=0, provider_gets=0, manifest_changed=False,
        runtime_receipts_written=1 if args.record_approved_metadata else 0)
    if args.record_approved_metadata:
        raw = json.dumps(result, sort_keys=True, allow_nan=False).encode()
        require(len(raw) <= 64*1024, 'A1_RECOVERY_METADATA_OUTPUT_CAP')
        a1.old.exclusive_bytes(a1.RUN/'recovery-preflight-20261114-v1.json', raw)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__': main()
