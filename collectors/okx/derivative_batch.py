"""Offline ETH derivative normalization, native proof and non-resetting resume.

No HTTP client, canonical writer, release installer or raw deletion. A complete
receipt is committed only after gzip EOF/CRC, all-group logical readback and a
whole-member native audit. A crashed RUNNING attempt is not free CPU credit.
"""
from __future__ import annotations

from collections import Counter
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import time

from .core30 import BookEvidence
from .numeric_archive import ArchiveError, MIB, atomic_json, encode_archive, sha, verified_adoption
from loaders.okx_archive import QualifiedBookState
from loaders.okx_derivative_books import derivative_identity, native_profile

FAMILIES = {'ETH-USD-futureschain': 'FUTURES', 'ETH-USD-optionchain': 'OPTION'}
DAY_PASS = 'NATIVE_ETH_DERIVATIVE_DAY_PASS'
READ_PIN_OLD = '7e5564278c5df24a115c5c4d3887a5eaf0f96bd4084e5d81d84949e1c311be63'
READ_PIN_NEW = '37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde'


def digest_json(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode()).hexdigest()


def select_inputs(inventory):
    """Exact 60 captured inputs, never discover another family/date at runtime."""
    start = dt.date(2026, 10, 5)
    expected = {(family, (start+dt.timedelta(days=i)).isoformat())
                for family in FAMILIES for i in range(30)}
    selected = [dict(x) for x in inventory['files'] if x.get('product') in FAMILIES]
    keys = [(x['product'], x['day']) for x in selected]
    if len(keys) != 60 or set(keys) != expected:
        raise ArchiveError('exact unique derivative family/day inventory required')
    for item in selected:
        if (item.get('status') != 'CAPTURED' or item.get('inst_type') != FAMILIES[item['product']]
                or item.get('consumer_released') is not False or item.get('replay_qualified') is not False
                or type(item.get('raw_bytes')) is not int or item['raw_bytes'] <= 0
                or not isinstance(item.get('raw_sha256'), str) or len(item['raw_sha256']) != 64):
            raise ArchiveError('uncaptured/changed input scope')
        try:
            bytes.fromhex(item['raw_sha256'])
        except ValueError as exc:
            raise ArchiveError('invalid raw digest') from exc
    return sorted(selected, key=lambda x: (x['day'], x['product']))


class MemberAudit:
    """One live member state; retain only indexes/diagnostics for past members."""
    def __init__(self, item):
        self.item = item
        self.members = {}
        self.current = self.evidence = self.reference = self.prefix = None
        self.rows = 0

    def finish_member(self):
        if self.current is None:
            return
        member = self.members[self.current]
        evidence = self.evidence
        bad = bool(evidence.metrics.get('updates_without_bootstrap')
                   or evidence.metrics.get('crossed_candidate_states') or not member['snapshots'])
        member.update(status='REJECTED' if bad else 'PASS', metrics=dict(evidence.metrics),
                      maximum_depth=evidence.maximum_depth, first_failure=evidence.first_failure,
                      reference_prefix_rows=min(member['rows'], 512),
                      reference_prefix_sha256=self.prefix.hexdigest())

    def accept(self, rows, group):
        for local, row in enumerate(rows):
            ordinal, offset, name, action, stamp, bids, asks = row
            if name != self.current:
                self.finish_member()
                if name in self.members or ordinal != len(self.members) or offset != 0:
                    raise ArchiveError('physical member identity/order/offset regression')
                identity = derivative_identity(name)
                if identity is None or identity['inst_type'] != self.item['inst_type']:
                    raise ArchiveError('unsupported native ETH derivative identity')
                self.current = name
                self.evidence = BookEvidence()
                self.reference = QualifiedBookState(dict(native_profile(),
                    evidence_sha256=self.item['raw_sha256']))
                self.prefix = hashlib.sha256()
                self.members[name] = dict(ordinal=ordinal, first_ms=stamp, last_ms=stamp,
                                         groups=[], snapshots=[], rows=0)
            member = self.members[name]
            if ordinal != member['ordinal'] or offset != member['rows']:
                raise ArchiveError('non-contiguous physical member offset')
            if not member['groups'] or member['groups'][-1] != group:
                member['groups'].append(group)
            if action == 0:
                member['snapshots'].append(dict(group=group, local_row=local, ts_ms=stamp))
            self.evidence.accept(row, group, local)
            # Independent state implementation for every member; never sample
            # only the most active surviving contracts or sort same-ms events.
            if (member['rows'] < 512 and self.evidence.sides is not None
                    and not self.evidence.metrics.get('crossed_candidate_states')):
                actual = self.reference.apply(action=action, bids=bids, asks=asks,
                                              cursor=(ordinal, offset), depth=100)
                expected = tuple(tuple((p, *side[p]) for p in sorted(side, reverse=i == 0)[:100])
                                 for i, side in enumerate(self.evidence.sides))
                if actual != expected:
                    raise ArchiveError('independent native L100 reconstruction mismatch')
                self.prefix.update(json.dumps([offset, stamp, actual], separators=(',', ':')).encode()+b'\n')
            member['rows'] += 1
            member['last_ms'] = stamp
            self.rows += 1


def normalize_day(path, item, output, budget, guard):
    """One i64/Zstd6 part; no extraction or materialized full-state tape."""
    audit = MemberAudit(item)
    result = encode_archive(path, item, Path(output), budget, guard,
                            variants=(('i64', 6),), max_group_bytes=8*MIB,
                            on_group=audit.accept)
    audit.finish_member()
    variant = result['variants']['i64-zstd6']
    rejected = [name for name, member in audit.members.items() if member['status'] != 'PASS']
    if (rejected or result['outside_bucket_records'] or result['timestamp_regressions']
            or not audit.rows or result['rows'] != audit.rows):
        atomic_json(Path(output)/'rejected.json', dict(status='REJECTED_NATIVE_DAY',
            rejected_members=rejected, outside_bucket_records=result['outside_bucket_records'],
            timestamp_regressions=result['timestamp_regressions'], raw_retained=True))
        raise ArchiveError('native day rejected; retain source and partials, never promote')
    start = int(dt.datetime.fromisoformat(item['day']).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
    day = dict(status=DAY_PASS, consumer_released=False, day=item['day'], family=item['product'],
        start_ms=start, end_ms=start+86400000, raw=item, source_receipt_sha256=sha(Path(output)/'result.json'),
        part={k: variant[k] for k in ('path', 'bytes', 'sha256')},
        groups=[{k: g[k] for k in ('rows', 'arrow_bytes', 'min_ts_ms', 'max_ts_ms')}
                for g in variant['row_groups']], members=audit.members, rows=audit.rows,
        rejected_members=[], gzip_eof_crc='PASS', logical_readback='PASS_REHASHED_ALL_NUMERIC_GROUPS',
        profile=native_profile(), economic_conversion=False, venue_sequence_continuity=False)
    if len(json.dumps(day).encode()) > 16*MIB:
        raise ArchiveError('day index exceeds bounded reader JSON contract')
    atomic_json(Path(output)/'qualified.json', day)
    return day


def verified_day(directory, item, receipt_sha256, qualification_sha256):
    directory = Path(directory)
    result = verified_adoption(directory/'result.json', item, receipt_sha256)
    qualification = directory/'qualified.json'
    if qualification.is_symlink() or sha(qualification) != qualification_sha256:
        raise ArchiveError('qualified checkpoint digest changed')
    day = json.loads(qualification.read_text())
    variant = result['variants'].get('i64-zstd6')
    if (day.get('status') != DAY_PASS or day.get('consumer_released') is not False
            or day.get('profile') != native_profile() or day.get('raw') != item
            or day.get('source_receipt_sha256') != receipt_sha256 or day.get('rejected_members') != []
            or variant is None or day.get('part') != {k: variant[k] for k in ('path', 'bytes', 'sha256')}
            or day.get('rows') != result['rows'] or not day.get('members')
            or any(m.get('status') != 'PASS' for m in day['members'].values())
            or day.get('logical_readback') != 'PASS_REHASHED_ALL_NUMERIC_GROUPS'
            or day.get('gzip_eof_crc') != 'PASS'):
        raise ArchiveError('unqualified or scope-mismatched resume checkpoint')
    return day


class AttemptLedger:
    """Write-ahead attempt accounting; unexplained OOM/crash cannot reset caps."""
    def __init__(self, path, packet, *, now=time.time, active_attempt=None):
        self.path, self.packet, self.now = Path(path), packet, now
        self.binding = digest_json(packet)
        self.state = (json.loads(self.path.read_text()) if self.path.exists() else
                      dict(packet_sha256=self.binding, status='NEW', cpu_seconds=0,
                           expanded_bytes=0, wall_seconds=0, attempts=0, completed={}))
        if self.state.get('packet_sha256') != self.binding:
            raise ArchiveError('changed packet/source/deadline; never resume under new authority')
        if self.state.get('status') == 'RUNNING' and (type(active_attempt) is not int
                or active_attempt != self.state['attempts']):
            raise ArchiveError('unclean attempt requires investigated CPU receipt before any resume')
        cpu = self.state.get('cpu_seconds')
        expanded = self.state.get('expanded_bytes')
        wall = self.state.get('wall_seconds')
        if (type(cpu) not in (int, float) or not math.isfinite(cpu) or cpu < 0
                or type(wall) not in (int, float) or not math.isfinite(wall) or wall < 0
                or type(expanded) is not int or expanded < 0
                or type(self.state.get('attempts')) is not int or self.state['attempts'] < 0
                or not isinstance(self.state.get('completed'), dict)
                or self.state.get('status') not in {'NEW','RUNNING','STOPPED','COMPLETE'}):
            raise ArchiveError('invalid cumulative resource accounting')

    def begin(self):
        if self.state['status'] == 'COMPLETE':
            raise ArchiveError('job already complete; no new attempt')
        limits = self.packet['limits']
        if (self.now() >= self.packet['deadline_epoch'] or self.state['cpu_seconds'] >= limits['cpu_seconds']
                or self.state['expanded_bytes'] >= limits['expanded_bytes']
                or self.state['wall_seconds'] >= limits['wall_seconds']):
            raise ArchiveError('original deadline/CPU/expanded budget consumed; no automatic reset')
        self.state.update(status='RUNNING', attempts=self.state['attempts']+1)
        atomic_json(self.path, self.state)
        return dict(cpu_seconds=max(1, math.floor(limits['cpu_seconds']-self.state['cpu_seconds'])),
                    expanded=self.state['expanded_bytes'],
                    wall_seconds=limits['wall_seconds']-self.state['wall_seconds'])

    def commit(self, key, directory):
        if self.state['status'] != 'RUNNING' or key in self.state['completed']:
            raise ArchiveError('duplicate or inactive checkpoint commit')
        directory = Path(directory)
        self.state['completed'][key] = dict(receipt_sha256=sha(directory/'result.json'),
            qualification_sha256=sha(directory/'qualified.json'))
        atomic_json(self.path, self.state)

    def finish(self, *, cpu_seconds, expanded_bytes, success, wall_seconds=0):
        if (self.state['status'] != 'RUNNING' or type(cpu_seconds) not in (int, float)
                or not math.isfinite(cpu_seconds) or cpu_seconds < 0
                or type(wall_seconds) not in (int, float) or not math.isfinite(wall_seconds) or wall_seconds < 0
                or type(expanded_bytes) is not int or expanded_bytes < self.state['expanded_bytes']):
            raise ArchiveError('invalid attempt accounting receipt')
        self.state.update(status='COMPLETE' if success else 'STOPPED',
                          cpu_seconds=self.state['cpu_seconds']+cpu_seconds, expanded_bytes=expanded_bytes,
                          wall_seconds=self.state['wall_seconds']+wall_seconds)
        atomic_json(self.path, self.state)


def extended_packet(original, grant):
    """The Nov10 owner grant changes only finite CPU/wall/deadline ceilings."""
    import copy
    if (grant.get('status') != 'OWNER_APPROVED_DERIVATIVES30_RECOVERY_20261110'
            or grant.get('original_plan_sha256') != digest_json(original)
            or grant.get('cpu_seconds_total') != 96000
            or grant.get('wall_seconds_total') != 108000
            or grant.get('deadline_utc') != '2026-11-12T12:00:00+00:00'):
        raise ArchiveError('unreviewed recovery grant or changed original scope')
    effective = copy.deepcopy(original)
    effective['limits'].update(cpu_seconds=grant['cpu_seconds_total'],
                               wall_seconds=grant['wall_seconds_total'])
    effective['deadline_utc'] = grant['deadline_utc']
    effective['deadline_epoch'] = dt.datetime.fromisoformat(grant['deadline_utc']).timestamp()
    return effective


def manifest_read_packet(effective, pin, original_binding):
    """Owner-approved exact read pin only; no mutable 'latest' authority."""
    import copy
    if (pin.get('status') != 'OWNER_APPROVED_MANIFEST_READ_PIN_20261110'
            or pin.get('original_plan_sha256') != original_binding
            or effective.get('manifest_sha256') != READ_PIN_OLD
            or pin.get('previous_manifest_sha256') != READ_PIN_OLD
            or pin.get('manifest_sha256') != READ_PIN_NEW):
        raise ArchiveError('unapproved manifest read pin or original binding changed')
    packet = copy.deepcopy(effective)
    packet['manifest_sha256'] = READ_PIN_NEW
    return packet


def output_ledger(output, *, active_attempt=None):
    """Keep original packet binding/counters; validate separate recovery evidence."""
    output = Path(output)
    original = json.loads((output/'packet.json').read_text())
    ledger = AttemptLedger(output/'ledger.json', original, active_attempt=active_attempt)
    grant_path = output/'budget-extension-20261110.json'
    if not grant_path.exists():
        return ledger
    grant = json.loads(grant_path.read_text())
    required = {'packet.json','source.zip','recovery-20261110/prior-ledger.json',
                'recovery-20261110/prior-attempt-result.json','attempt-1.log',
                'recovery-20261110/source.zip'}
    if set(grant.get('evidence_sha256', {})) != required:
        raise ArchiveError('exact immutable recovery evidence required')
    for relative, expected in grant['evidence_sha256'].items():
        path = output/relative
        if (Path(relative).is_absolute() or '..' in Path(relative).parts
                or path.is_symlink() or sha(path) != expected):
            raise ArchiveError('recovery evidence changed: '+relative)
    prior = json.loads((output/'recovery-20261110/prior-ledger.json').read_text())
    failure = json.loads((output/'recovery-20261110/prior-attempt-result.json').read_text())
    if (prior['status'] != 'STOPPED' or prior['packet_sha256'] != digest_json(original)
            or prior['attempts'] != 1 or failure.get('success') is not False
            or failure.get('attempt') != 1
            or failure.get('error') != 'ArchiveError: monitor blocked for300s: MONITORED_CONTROLS_BLOCKED'
            or failure['expanded_bytes'] != prior['expanded_bytes']
            or any(ledger.state[k] < prior[k] for k in ('cpu_seconds','wall_seconds','expanded_bytes','attempts'))
            or any(ledger.state['completed'].get(k) != v for k,v in prior['completed'].items())):
        raise ArchiveError('unaccounted recovery, lost checkpoint or changed failure')
    grant_sha = sha(grant_path)
    if ledger.state.get('approved_extension_sha256', grant_sha) != grant_sha:
        raise ArchiveError('recovery grant cannot be replaced between attempts')
    ledger.packet = extended_packet(original, grant)
    ledger.state['approved_extension_sha256'] = grant_sha
    pin_path = output/'manifest-read-pin-20261110.json'
    if not pin_path.exists() and 'approved_manifest_read_pin_sha256' in ledger.state:
        raise ArchiveError('consumed manifest read pin is missing')
    if pin_path.exists():
        if pin_path.is_symlink():
            raise ArchiveError('manifest read pin cannot be a symlink')
        pin = json.loads(pin_path.read_text())
        required_pin = {'budget-extension-20261110.json','recovery-20261110/source.zip',
            'manifest-read-pin-20261110/source.zip','manifest-read-pin-20261110/bootstrap.py',
            'manifest-read-pin-20261110/previous-manifest.json',
            'manifest-read-pin-20261110/manifest.json'}
        if set(pin.get('evidence_sha256', {})) != required_pin:
            raise ArchiveError('exact immutable manifest read-pin evidence required')
        for relative, expected in pin['evidence_sha256'].items():
            path = output/relative
            if path.is_symlink() or sha(path) != expected:
                raise ArchiveError('manifest read-pin evidence changed: '+relative)
        if (pin['evidence_sha256']['manifest-read-pin-20261110/previous-manifest.json'] != READ_PIN_OLD
                or pin['evidence_sha256']['manifest-read-pin-20261110/manifest.json'] != READ_PIN_NEW):
            raise ArchiveError('approved manifest snapshots changed')
        pin_sha = sha(pin_path)
        if ledger.state.get('approved_manifest_read_pin_sha256', pin_sha) != pin_sha:
            raise ArchiveError('manifest read pin cannot change between attempts')
        ledger.packet = manifest_read_packet(ledger.packet, pin, digest_json(original))
        ledger.state['approved_manifest_read_pin_sha256'] = pin_sha
    from .checkpoint_orchestration import apply_orchestration
    return apply_orchestration(ledger, output, digest_json(original))


def adopt_pilot(output, item, spec, input_root):
    """Reuse the two already qualified Nov1 parts without decode/re-encoding."""
    import os
    output, input_root = Path(output), Path(input_root)
    receipt = input_root/spec['receipt_relative']
    day_path = input_root/spec['qualification_relative']
    if sha(receipt) != spec['receipt_sha256'] or sha(day_path) != spec['qualification_sha256']:
        raise ArchiveError('pinned Nov1 source qualification changed')
    old = json.loads(receipt.read_text()); day = json.loads(day_path.read_text())
    variant = dict(old['variants']['i64-zstd6'])
    source = output.parent.parent/'adopted'/(spec['key']+'.parquet')
    if (old['raw'] != item or day.get('status') != DAY_PASS or day.get('rejected_members') != []
            or day.get('logical_readback') != 'PASS_REHASHED_ALL_NUMERIC_GROUPS'
            or day.get('source_receipt_sha256') != spec['receipt_sha256']
            or source.stat().st_size != variant['bytes'] or sha(source) != variant['sha256']):
        raise ArchiveError('Nov1 proof/part scope mismatch')
    output.mkdir()
    variant['path'] = 'i64-zstd6.parquet'
    os.link(source, output/variant['path'], follow_symlinks=False)
    adopted = dict(old, variants={'i64-zstd6': variant}, adopted_prior_receipt_sha256=spec['receipt_sha256'])
    atomic_json(output/'result.json', adopted)
    day.update(consumer_released=False, profile=native_profile(),
        source_receipt_sha256=sha(output/'result.json'),
        part={k: variant[k] for k in ('path', 'bytes', 'sha256')},
        prior_qualification_sha256=spec['qualification_sha256'])
    atomic_json(output/'qualified.json', day)
    return verified_day(output, item, sha(output/'result.json'), sha(output/'qualified.json'))


def candidate_bundle(output, packet, completed):
    """Private acceptance authority only; never changes the shared manifest."""
    import copy
    from storage_manifest import read_release_manifest, write_release_manifest
    from loaders.okx_derivative_books import DATASET_ID
    from loaders.okx_replay import CONTRACT
    output = Path(output); indexes = output/'indexes'; indexes.mkdir(exist_ok=True)
    contracts = {}; totals = Counter(); rows = part_bytes = member_days = 0; references = []
    for item in packet['inputs']:
        key = item['product']+'-'+item['day']; directory = output/'days'/key
        pin = completed[key]
        day = verified_day(directory, item, pin['receipt_sha256'], pin['qualification_sha256'])
        # The public-facing candidate index has root-relative paths. Private raw
        # paths stay in operator receipts, not the portable consumer day index.
        day['part']['path'] = str((directory/day['part']['path']).relative_to(output))
        day['raw'] = {k: item[k] for k in ('product', 'day', 'inst_type', 'raw_sha256', 'raw_bytes')}
        path = indexes/(key+'.json'); atomic_json(path, day)
        ref = dict(path=str(path.relative_to(output)), sha256=sha(path)); references.append(ref)
        rows += day['rows']; part_bytes += day['part']['bytes']; member_days += len(day['members'])
        for name, member in day['members'].items():
            contracts.setdefault(name, dict(segments=[]))['segments'].append(ref)
            totals.update(member['metrics'])
    proof_path = indexes/'qualification.json'
    atomic_json(proof_path, dict(status='NATIVE_ETH_DERIVATIVE_SOURCE_PASS', profile=native_profile(),
        scope='CAPTURED_2026_10_05_THROUGH_2026_11_03_NATIVE_ONLY', source_sequence_available=False,
        producer_certified=False, economic_conversion=False, input_inventory_sha256=packet['inventory_sha256'],
        qualified_days=references, all_group_readback=True, engine_deployment_required=False))
    bundle_path = indexes/'bundle.json'
    atomic_json(bundle_path, dict(status='PASS_NATIVE_ETH_DERIVATIVES', consumer_released=True,
        acceptance_context='PRIVATE_OPERATOR_ACCEPTANCE_ONLY_NOT_SHARED_PUBLICATION',
        contract_version=CONTRACT, profile=native_profile(), instruments=contracts,
        qualification_reference=dict(path=str(proof_path.relative_to(output)), sha256=sha(proof_path))))
    manifest = copy.deepcopy(read_release_manifest('/storage'))
    if any(x['dataset_id'] == DATASET_ID for x in manifest['datasets']):
        raise ArchiveError('unexpected shared derivative release; stop for review')
    manifest['datasets'].append(dict(dataset_id=DATASET_ID, canonical_schema_version='okx.native_messages.numeric.v1',
        partition_layout_version='immutable-chain-member-index-v1', supported_loader_contract_versions=[CONTRACT],
        source_report_reference=str(proof_path.relative_to(output)),
        release_index_reference=dict(path=str(bundle_path.relative_to(output)), sha256=sha(bundle_path))))
    write_release_manifest(output, manifest)
    return dict(files=len(references), instruments=len(contracts), member_days=member_days, rows=rows,
                part_bytes=part_bytes, metrics=dict(totals), bundle_sha256=sha(bundle_path))


def cgroup_cpu_seconds():
    stats = dict(line.split() for line in Path('/sys/fs/cgroup/cpu.stat').read_text().splitlines())
    return int(stats['usage_usec'])/1_000_000


def run_batch(output, *, attempt):
    """Container worker; bootstrap holds the same global heavy-job locks."""
    import os
    import resource
    import shutil
    from .core30 import MonitorGate
    from .derivative_qualification import public_smokes
    output = Path(output); packet = json.loads((output/'packet.json').read_text())
    ledger = output_ledger(output, active_attempt=attempt)
    packet = ledger.packet
    resource.setrlimit(resource.RLIMIT_CPU, (max(1, math.floor(packet['limits']['cpu_seconds']-
        ledger.state['cpu_seconds'])),)*2)
    budget = dict(expanded=ledger.state['expanded_bytes'], expanded_cap=packet['limits']['expanded_bytes'])
    started = time.monotonic()
    lease = packet.get('checkpoint_lease')
    newly_committed = 0
    def emit(event):
        print(json.dumps(event, sort_keys=True), flush=True)
    monitor = MonitorGate(Path('/monitor/discord_monitor.json'), emit)
    def hard_guard():
        limits = packet['limits']
        if (time.time() >= packet['deadline_epoch']
                or time.monotonic()-started+ledger.state['wall_seconds'] >= limits['wall_seconds']-240
                or cgroup_cpu_seconds()+ledger.state['cpu_seconds'] >= limits['cpu_seconds']-5
                or budget['expanded'] > limits['expanded_bytes']
                or shutil.disk_usage(output).free < limits['free_floor_bytes']):
            raise ArchiveError('finite cumulative CPU/wall/expanded/disk-reserve stop')
        seen = set(); used = 0
        for path in output.rglob('*'):
            if path.is_file():
                stat = path.stat(); identity = (stat.st_dev, stat.st_ino)
                if identity not in seen: used += stat.st_size; seen.add(identity)
        # Check before EVERY <=8MiB group, not a time-cached disk sample. Keep
        # room for the final bounded JSON indexes/footer and failure receipts.
        if used > limits['output_bytes']-64*MIB:
            raise ArchiveError('finite output cap; retain partials')
        if sha('/storage/_primus_metadata/release_manifest.json') != packet['manifest_sha256']:
            raise ArchiveError('shared release changed; never overwrite concurrent authority')
    def guard():
        monitor.wait(hard_guard)
        if lease:
            from .checkpoint_orchestration import pause_guard
            pause_guard(output, packet)
    try:
        import pyarrow as pa
        pa.set_cpu_count(1); pa.set_io_thread_count(1)
        os.nice(10)
        input_root = Path('/input'); inv = input_root/packet['inventory_relative']
        if sha(inv) != packet['inventory_sha256'] or select_inputs(json.loads(inv.read_text())) != packet['inputs']:
            raise ArchiveError('captured inventory changed')
        days = output/'days'; days.mkdir(exist_ok=True)
        for item in packet['inputs']:
            guard(); key = item['product']+'-'+item['day']; directory = days/key
            prior = ledger.state['completed'].get(key)
            if prior:
                verified_day(directory, item, prior['receipt_sha256'], prior['qualification_sha256'])
                emit(dict(event='REUSED_HASH_VERIFIED_DAY', key=key)); continue
            if directory.exists():
                retained = output/'retained-partials'; retained.mkdir(exist_ok=True)
                directory.rename(retained/(key+f'-attempt-{attempt}'))
            emit(dict(event='DAY_START', key=key, completed=len(ledger.state['completed']), total=60))
            if key in packet['adoptions']:
                day = adopt_pilot(directory, item, packet['adoptions'][key], input_root)
            else:
                source = input_root/Path(item['raw_path']).relative_to(packet['input_root'])
                if (source.is_symlink() or not source.resolve().is_relative_to(input_root)
                        or source.stat().st_size != item['raw_bytes']):
                    raise ArchiveError('pinned input path/size mismatch')
                day = normalize_day(source, item, directory, budget, guard)
            ledger.commit(key, directory)
            atomic_json(output/'progress.json', dict(status='RUNNING', completed=len(ledger.state['completed']),
                total=60, last_key=key, expanded_bytes=budget['expanded'],
                cumulative_cpu_seconds=ledger.state['cpu_seconds']+cgroup_cpu_seconds(),
                updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
            emit(dict(event='DAY_PASS_COMMITTED', key=key, rows=day['rows'], bytes=day['part']['bytes']))
            newly_committed += 1
            if (lease and len(ledger.state['completed']) < 60
                    and (newly_committed >= lease['max_new_files']
                         or time.monotonic()-started >= lease['soft_wall_seconds'])):
                from .checkpoint_orchestration import CheckpointLeaseYield
                raise CheckpointLeaseYield('CHECKPOINT_LEASE_YIELD')
        guard()
        candidate = candidate_bundle(output, packet, ledger.state['completed'])
        candidate['public_reader_smokes'] = public_smokes(output, guard=guard)
        guard()
        atomic_json(output/'candidate-result.json', dict(status='PRIVATE_NATIVE_ETH_DERIVATIVES30_PASS',
            **candidate, consumer_released=False, shared_manifest_changed=False, raw_deleted=0,
            new_provider_requests=0, engine_dependency=False, economic_conversion=False,
            venue_sequence_continuity=False))
        atomic_json(output/'attempt-result.json', dict(success=True, attempt=attempt, expanded_bytes=budget['expanded']))
        atomic_json(output/'progress.json', dict(status='COMPLETE', completed=60, total=60,
            attempt=attempt, updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
    except BaseException as exc:
        atomic_json(output/'attempt-result.json', dict(success=False, attempt=attempt,
            expanded_bytes=budget['expanded'], error=f'{type(exc).__name__}: {exc}'))
        atomic_json(output/'progress.json', dict(status='STOPPED', completed=len(ledger.state['completed']),
            total=60, attempt=attempt, error=f'{type(exc).__name__}: {exc}',
            updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
        raise
