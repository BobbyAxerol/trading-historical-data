"""H10-A read-only native derivative release planning; NOT an R executor.

Only bounded JSON and part stat metadata are read. No payload scan, hardlink,
ACL update, publication, package install or provider client is implemented here.
An actual release must separately verify parts/footers, shadow/public readers,
ACLs, exact source/wheel pins and compare-and-swap the accepted manifest.
"""
from __future__ import annotations

from collections import Counter
import copy
import datetime as dt
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import stat

from loaders.okx_derivative_books import DATASET_ID, derivative_identity, native_profile
from loaders.okx_replay import CONTRACT
from storage_manifest import validate_accepted_release_manifest
from .derivative_batch import FAMILIES, digest_json, select_inputs
from .numeric_archive import ArchiveError

PREFIX = 'crypto/okx/eth_coin_derivatives/version=v1'
MAX_DOCUMENT = 16 * 1024**2
MAX_METADATA = 64 * 1024**2
# COMPLETE60 has 589 MiB of evidence. These separate streaming envelopes
# never authorize retaining a monthly JSON tree in the plan or worker RAM.
MAX_STREAM_READ = 1024**3
MAX_STREAM_PUBLIC = 384 * 1024**2
LIMITATIONS = dict(economic_conversion=False, automatic_atm20_selection=False,
    venue_sequence_continuity=False, producer_certified=False, queue_observability=False,
    instrument_selection='EXPLICIT_NATIVE_IDS',
    quote_derivation='OBSERVED_BBO_FROM_RECONSTRUCTED_NATIVE_BOOK',
    engine_integration='CONSUMER_OWNED_NOT_A_DATA_RELEASE_GATE')


class ReleaseReadinessError(ValueError):
    """Missing, changed or unaccepted evidence: do not prepare a release."""


def _require(condition, reason):
    if not condition:
        raise ReleaseReadinessError(reason)


def _digest(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def _body(doc):
    # Match existing numeric_archive.atomic_json exactly; release_manifest
    # deliberately has one additional trailing newline (see its writer).
    return json.dumps(doc, sort_keys=True, indent=2, allow_nan=False).encode()


def _path(root, relative):
    _require(isinstance(relative, str) and '\\' not in relative, 'invalid relative path')
    p = PurePosixPath(relative)
    _require(bool(p.parts) and not p.is_absolute() and '..' not in p.parts
             and str(p) == relative, 'noncanonical or escaping relative path')
    path = root/relative
    for parent in (path, *path.parents):
        if parent == root:
            break
        _require(not parent.is_symlink(), 'symlink in release source')
    _require(path.resolve().is_relative_to(root), 'release source escapes root')
    return path


class _Metadata:
    def __init__(self, root, *, max_bytes=MAX_METADATA, guard=lambda: None):
        self.root = Path(root).absolute()
        _require(self.root.is_dir() and not self.root.is_symlink(), 'regular candidate root required')
        self.root = self.root.resolve()
        self.bytes_read = 0
        self.pins = {}
        self.max_bytes = max_bytes
        self.guard = guard

    def read(self, relative, expected=None):
        self.guard()
        path = _path(self.root, relative)
        info = path.stat()
        _require(stat.S_ISREG(info.st_mode) and info.st_size <= MAX_DOCUMENT, 'metadata document cap/type')
        self.bytes_read += info.st_size
        _require(self.bytes_read <= self.max_bytes, 'aggregate metadata read cap')
        with path.open('rb') as stream:
            body = stream.read(MAX_DOCUMENT+1)
        _require(len(body) <= MAX_DOCUMENT, 'metadata document grew beyond cap')
        digest = hashlib.sha256(body).hexdigest()
        _require(expected is None or (_digest(expected) and expected == digest), 'metadata hash changed: '+relative)
        doc = json.loads(body)
        _require(isinstance(doc, dict), 'metadata must be an object')
        self.pins[relative] = digest
        return doc


def document_pins(plan):
    """Small public byte manifest, never a materialized monthly JSON tree."""
    pins = {name: dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
            for name, value in plan['documents'].items() for body in [_body(value)]}
    for name, recipe in plan.get('document_sources', {}).items():
        _require(name not in pins, 'duplicate public document recipe')
        pins[name] = {k: recipe[k] for k in ('bytes', 'sha256')}
    return pins


def public_document(plan, relative, *, candidate_root=None, staged_root=None):
    """Resolve ONE pinned day on demand; never cache full-chain dictionaries.

    Portable recipes bind original bytes and the exact public transformation.
    Worker checks use staged public documents, not private operator state.
    """
    if relative in plan['documents']:
        return plan['documents'][relative]
    recipe = plan.get('document_sources', {}).get(relative)
    _require(recipe is not None, 'unknown public document')
    if staged_root is not None:
        doc = _Metadata(staged_root, max_bytes=MAX_DOCUMENT).read(relative, recipe['sha256'])
    else:
        _require(candidate_root is not None, 'candidate root required for lazy document')
        doc = _Metadata(candidate_root, max_bytes=MAX_DOCUMENT).read(
            recipe['source_relative'], recipe['source_sha256'])
        doc['part'] = dict(doc['part'], path=recipe['part_path'])
    body = _body(doc)
    _require(len(body) == recipe['bytes'] and hashlib.sha256(body).hexdigest() == recipe['sha256'],
             'public metadata recipe/content changed')
    return doc


def readiness(candidate_root):
    """Cheap status only, including RUNNING/STOPPED; never scan payloads."""
    source = _Metadata(candidate_root)
    ledger = source.read('ledger.json')
    completed = ledger.get('completed')
    _require(isinstance(completed, dict) and len(completed) <= 60, 'invalid completed ledger')
    status = ledger.get('status')
    _require(status in {'NEW', 'RUNNING', 'STOPPED', 'COMPLETE'}, 'invalid ledger state')
    ready = status == 'COMPLETE' and len(completed) == 60
    if status == 'COMPLETE':
        _require(ready, 'COMPLETE ledger without 60 checkpoints')
    return dict(status='SETTLED_COMPLETE_AWAITING_RELEASE_CHECKS' if ready else 'NOT_READY_BATCH_INCOMPLETE',
                committed=len(completed), total=60, ledger_status=status,
                ledger_sha256=source.pins['ledger.json'], shared_release_approved=False)


def additive_manifest(previous, entry, *, planned_at):
    """Pure additive transformation. It never writes or changes old identities."""
    validate_accepted_release_manifest(previous)
    _require(entry.get('dataset_id') == DATASET_ID, 'only ETH coin derivative dataset admitted')
    _require(not any(d['dataset_id'] == DATASET_ID for d in previous['datasets']), 'derivative dataset already exists')
    _require(any(d['dataset_id'] == 'okx_orderbook_v1' for d in previous['datasets']), 'accepted CORE30 prerequisite missing')
    _require(entry.get('supported_loader_contract_versions') == [CONTRACT], 'native contract mismatch')
    stamp = dt.datetime.fromisoformat(planned_at.replace('Z', '+00:00'))
    _require(stamp.utcoffset() == dt.timedelta(0), 'planned_at must be UTC')
    result = copy.deepcopy(previous)
    result['datasets'].append(copy.deepcopy(entry))
    contracts = result['storage']['supported_loader_contract_versions']
    if CONTRACT not in contracts:
        contracts.append(CONTRACT)
    result['updated_at'] = planned_at
    validate_accepted_release_manifest(result)
    return result


def plan_release(candidate_root, previous, *, release_id, planned_at,
                 stream_documents=False, guard=lambda: None):
    """Return proposed portable documents/links, never create them on disk.

    METADATA_PLAN_ONLY is not source acceptance or permission to publish.
    Part bytes are deliberately NOT rehashed here; R must do that offline
    under its own reviewed resource packet and unchanged authority guard.
    """
    _require(re.fullmatch('[A-Za-z0-9_-]{1,64}', release_id) is not None, 'invalid release ID')
    source = _Metadata(candidate_root, max_bytes=MAX_STREAM_READ if stream_documents else MAX_METADATA,
                       guard=guard)
    ledger = source.read('ledger.json')
    _require(isinstance(ledger.get('completed'), dict), 'invalid completed ledger')
    _require(len(ledger['completed']) == 60, 'batch has not committed 60/60 checkpoints')
    _require(ledger.get('status') == 'COMPLETE', 'batch is not durably settled COMPLETE')
    packet = source.read('packet.json')
    progress = source.read('progress.json')
    result = source.read('candidate-result.json')
    _require(ledger.get('status') == 'COMPLETE' and progress.get('status') == 'COMPLETE'
             and progress.get('completed') == progress.get('total') == 60, 'batch is not durably settled COMPLETE')
    try:
        inputs = select_inputs(dict(files=packet['inputs']))
    except ArchiveError as exc:
        raise ReleaseReadinessError('input scope is not the accepted 60-file inventory') from exc
    keys = {item['product']+'-'+item['day'] for item in inputs}
    _require(set(ledger['completed']) == keys and ledger.get('packet_sha256') == digest_json(packet), 'packet/ledger binding changed')
    _require(result.get('status') == 'PRIVATE_NATIVE_ETH_DERIVATIVES30_PASS'
             and result.get('files') == 60 and result.get('consumer_released') is False
             and result.get('shared_manifest_changed') is False and result.get('raw_deleted') == 0
             and result.get('new_provider_requests') == 0 and result.get('economic_conversion') is False
             and result.get('venue_sequence_continuity') is False, 'private native acceptance missing')
    smokes = result.get('public_reader_smokes', [])
    _require(len(smokes) == 3 and all(s.get('status') == 'PASS_INSTALLED_PUBLIC_READER'
             and type(s.get('rows')) is int and s['rows'] > 0 and _digest(s.get('digest'))
             for s in smokes), 'C/P/delivery reader acceptance missing')
    kinds = set()
    for smoke in smokes:
        identity = derivative_identity(smoke.get('instrument'))
        _require(identity is not None, 'invalid smoke identity')
        kinds.add(identity['option_right'] or 'DELIVERY')
        if identity['inst_type'] == 'OPTION':
            _require(smoke.get('asof_quote') == 'PASS' and smoke.get('quote_rows') == smoke['rows'], 'observed BBO smoke missing')
    _require(kinds == {'C', 'P', 'DELIVERY'}, 'missing option right or delivery smoke')
    private = source.read('indexes/bundle.json', result['bundle_sha256'])
    _require(private.get('status') == 'PASS_NATIVE_ETH_DERIVATIVES'
             and private.get('profile') == native_profile() and private.get('contract_version') == CONTRACT
             and private.get('consumer_released') is True
             and private.get('acceptance_context') == 'PRIVATE_OPERATOR_ACCEPTANCE_ONLY_NOT_SHARED_PUBLICATION',
             'private bundle is not accepted native evidence')
    proof_ref = private['qualification_reference']
    _require(set(proof_ref) == {'path', 'sha256'} and proof_ref['path'] == 'indexes/qualification.json', 'unexpected qualification reference')
    proof = source.read(proof_ref['path'], proof_ref['sha256'])
    _require(proof.get('status') == 'NATIVE_ETH_DERIVATIVE_SOURCE_PASS'
             and proof.get('profile') == native_profile() and proof.get('all_group_readback') is True
             and proof.get('input_inventory_sha256') == packet['inventory_sha256']
             and _digest(packet['inventory_sha256']) and proof.get('source_sequence_available') is False
             and proof.get('economic_conversion') is False and proof.get('producer_certified') is False,
             'whole-source qualification missing')
    refs = proof.get('qualified_days')
    _require(isinstance(refs, list) and len(refs) == 60
             and {r['path'] for r in refs} == {'indexes/'+k+'.json' for k in keys}, 'qualification day set differs')
    ref_by_path = {r['path']: r for r in refs}
    prefix = PREFIX+'/snapshot='+release_id
    documents, links, instruments, private_instruments = {}, [], {}, {}
    document_sources = {}
    metadata_bytes = rows = part_bytes = member_days = 0
    metrics = Counter()

    def document(relative, value, source_ref=None):
        nonlocal metadata_bytes
        _require(relative not in documents and relative not in document_sources, 'duplicate proposed metadata path')
        body = _body(value)
        metadata_bytes += len(body)
        _require(len(body) <= MAX_DOCUMENT and metadata_bytes <=
                 (MAX_STREAM_PUBLIC if stream_documents else MAX_METADATA), 'proposed metadata cap')
        digest = hashlib.sha256(body).hexdigest()
        if stream_documents and source_ref is not None:
            document_sources[relative] = dict(source_relative=source_ref['path'],
                source_sha256=source_ref['sha256'], part_path=value['part']['path'],
                bytes=len(body), sha256=digest)
        else:
            documents[relative] = value
        return dict(path=relative, sha256=digest)

    public_days = []
    for item in inputs:
        key = item['product']+'-'+item['day']
        pin = ledger['completed'][key]
        receipt = source.read('days/'+key+'/result.json', pin['receipt_sha256'])
        qualified = source.read('days/'+key+'/qualified.json', pin['qualification_sha256'])
        private_ref = ref_by_path['indexes/'+key+'.json']
        day = source.read(private_ref['path'], private_ref['sha256'])
        variant = receipt['variants']['i64-zstd6']
        _require(qualified.get('status') == 'NATIVE_ETH_DERIVATIVE_DAY_PASS'
                 and qualified.get('consumer_released') is False and qualified.get('raw') == item
                 and qualified.get('profile') == native_profile() and qualified.get('rejected_members') == []
                 and qualified.get('logical_readback') == 'PASS_REHASHED_ALL_NUMERIC_GROUPS'
                 and qualified.get('gzip_eof_crc') == 'PASS' and receipt.get('raw') == item
                 and receipt.get('rows') == qualified.get('rows')
                 and qualified.get('source_receipt_sha256') == pin['receipt_sha256']
                 and qualified.get('part') == {k:variant[k] for k in ('path', 'bytes', 'sha256')},
                 'unqualified or changed day receipt')
        expected = dict(qualified, part=dict(qualified['part'], path='days/'+key+'/'+qualified['part']['path']))
        expected['raw'] = {k:item[k] for k in ('product', 'day', 'inst_type', 'raw_sha256', 'raw_bytes')}
        _require(day == expected, 'private index is not exact sanitized qualification')
        start = int(dt.datetime.fromisoformat(item['day']).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
        _require(day.get('day') == item['day'] and day.get('family') == item['product']
                 and day.get('start_ms') == start and day.get('end_ms') == start+86400000
                 and day.get('members') and type(day.get('rows')) is int and day['rows'] > 0,
                 'day scope/count mismatch')
        part = day['part']
        _require(_digest(part['sha256']) and type(part['bytes']) is int and part['bytes'] > 0, 'invalid part pin')
        path = _path(source.root, part['path'])
        info = path.stat()
        _require(stat.S_ISREG(info.st_mode) and info.st_size == part['bytes'], 'part size/type changed')
        date = dt.date.fromisoformat(item['day'])
        target = prefix+f'/family={item["product"]}/year={date.year}/month={date.month:02}/day={date.day:02}/messages.parquet'
        links.append(dict(source_relative=part['path'], target_relative=target,
                          bytes=part['bytes'], sha256=part['sha256']))
        public = dict(day, part=dict(day['part'], path=target))
        reference = document(prefix+'/indexes/'+key+'.json', public, private_ref)
        public_days.append(reference)
        for name, member in day['members'].items():
            identity = derivative_identity(name)
            _require(identity is not None and identity['inst_type'] == FAMILIES[item['product']]
                     and member.get('status') == 'PASS' and member.get('snapshots') and member.get('groups')
                     and start <= member['first_ms'] <= member['last_ms'] < start+86400000,
                     'invalid or rejected member in release')
            instruments.setdefault(name, dict(segments=[]))['segments'].append(reference)
            private_instruments.setdefault(name, dict(segments=[]))['segments'].append(private_ref)
            metrics.update(member['metrics'])
        rows += day['rows']
        part_bytes += part['bytes']
        member_days += len(day['members'])
        del receipt, qualified, expected, day, public, member
    _require(private.get('instruments') == private_instruments, 'bundle silently omits/adds/reorders member days')
    _require((rows, part_bytes, member_days, len(instruments), dict(metrics)) ==
             (result['rows'], result['part_bytes'], result['member_days'], result['instruments'], result['metrics']),
             'candidate totals differ from day evidence')
    public_proof = copy.deepcopy(proof)
    public_proof['qualified_days'] = public_days
    public_proof.update(source_candidate_result_sha256=source.pins['candidate-result.json'],
                        source_ledger_sha256=source.pins['ledger.json'], limitations=copy.deepcopy(LIMITATIONS))
    new_proof = document(prefix+'/indexes/qualification.json', public_proof)
    bundle = dict(status='PASS_NATIVE_ETH_DERIVATIVES', consumer_released=True,
                  acceptance_context='SHARED_NATIVE_RELEASE_ONLY_AFTER_OWNER_APPROVED_R',
                  contract_version=CONTRACT, profile=native_profile(), instruments=instruments,
                  qualification_reference=new_proof, limitations=copy.deepcopy(LIMITATIONS))
    new_bundle = document(prefix+'/indexes/bundle.json', bundle)
    entry = dict(dataset_id=DATASET_ID, canonical_schema_version='okx.native_messages.numeric.v1',
                 partition_layout_version='immutable-chain-member-index-v1',
                 supported_loader_contract_versions=[CONTRACT], source_report_reference=new_proof['path'],
                 release_index_reference=new_bundle, canonical_components=[prefix],
                 qualification_scope='NATIVE_ETH_COIN_DERIVATIVE_BOOK_AND_OBSERVED_BBO')
    proposed = additive_manifest(previous, entry, planned_at=planned_at)
    # Re-read control pins after planning: never return a mix of checkpoints.
    for name in ('ledger.json', 'progress.json', 'candidate-result.json', 'packet.json'):
        source.read(name, source.pins[name])
    return dict(status='METADATA_PLAN_ONLY_NOT_RELEASE_APPROVAL', dataset_id=DATASET_ID,
                files=60, instruments=len(instruments), member_days=member_days, rows=rows,
                part_bytes=part_bytes, metadata_bytes=metadata_bytes, metadata_read_bytes=source.bytes_read,
                source_pins=source.pins, part_links=links, documents=documents,
                document_sources=document_sources,
                metadata_mode='STREAMED_PINNED_DAYS' if stream_documents else 'INLINE', entry=entry,
                proposed_manifest=proposed, proposed_manifest_sha256=hashlib.sha256(_body(proposed)+b'\n').hexdigest(),
                limitations=copy.deepcopy(LIMITATIONS), payload_rehashed=False,
                runtime_writes=0, network_requests=0, shared_release_approved=False,
                required_R_checks=['EXACT_OWNER_APPROVED_PACKET', 'UUID_BOTH_BINDS_RESERVES_AND_HEALTH',
                    'SAME_FILESYSTEM_HARDLINKS_AND_EXACT_PART_HASHES', 'PARQUET_FOOTERS_AND_SCHEMA',
                    'PINNED_INSTALLED_WHEEL_AND_OLD_ENDPOINT_REGRESSION', 'SHADOW_C_P_DELIVERY_CURSOR_GAP_BBO',
                    'SCOPED_READER_ACL_AND_ACTUAL_USER_SMOKE', 'MANIFEST_LOCK_AND_COMPARE_AND_SWAP'])
