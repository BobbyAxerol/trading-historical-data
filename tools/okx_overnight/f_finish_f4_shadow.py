"""Original six-family cycle files -> ONE private immutable reader shadow.

No transport, native acceptance, ACL, actual terminal attestation or CAS here.
The host authenticates the clean exact-ID cycle and both ledgers BEFORE entry.
Paths are derived from the original Cycle layout, never adopted from private
JSON ownership claims. Reuse the original inventory/catalogue primitives.
"""
from copy import deepcopy
import hashlib
import json
from pathlib import Path, PurePosixPath
import re

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from storage_manifest import read_release_manifest, release_manifest_path, write_release_manifest
from tools.okx_overnight import f_finish_f4_release as release
from tools.okx_overnight import n03_shadow as original
from tools.okx_overnight.f_finish_f4_profile import CONTROL

MIB = 1024**2
CORE = 'okx_core_history_v1'
VENUES = {release.OHLCV_ID, release.METRICS_ID, release.DAILY_ID}


def _digest(value):
    require(type(value) is str and re.fullmatch('[0-9a-f]{64}', value) is not None,
        'F4_SHADOW_EXACT_PIN')
    return value


def reported_folder(folder, *, ongoing_host=None):
    """Derive the ORIGINAL container namespace, never trust a JSON alias.

    Real Session.folder is /output/<relative>, while the host independently
    pins the corresponding physical CONTROL/<relative> mount. Generated
    standalone fixtures outside CONTROL keep their physical namespace.
    Unknown/control-root aliases inside the real authority root are refused.
    """
    folder=Path(folder);root=Path(CONTROL)
    require(folder.is_absolute(),'F4_SHADOW_ABSOLUTE_ORIGINAL_FOLDER')
    if ongoing_host is not None:
        from tools.okx_overnight.f_finish_f4_ongoing_host import OngoingHost
        require(type(ongoing_host) is OngoingHost and folder == ongoing_host.folder,
            'F4_SHADOW_TYPED_ORIGINAL_ONGOING_CONTEXT')
        ongoing_host.guard()
        return folder  # The real worker mounts CONTROL at its SAME physical path.
    if folder.is_relative_to(root):
        relative=folder.relative_to(root).as_posix()
        require(re.fullmatch(__import__('tools.okx_overnight.f4r_context',fromlist=['stage_pattern']).stage_pattern()+r'/(canary|scheduled)',relative) is not None,
            'F4_SHADOW_EXACT_ORIGINAL_SESSION_MOUNT_RELATIVE')
        return Path('/output')/relative
    return folder


class Assembly:
    """Private fixed-layout adapter. No supplied PASS can grant publication."""
    def __init__(self, storage, folder, work, *, cycle, manifest_sha256,
            result_sha256, registration_sha256, source_zip_sha256, guard, charge, ongoing_host=None):
        self.storage, self.folder, self.work = map(Path, (storage, folder, work))
        self.cycle = _digest(cycle); self.guard, self.charge = guard, charge
        self.reported_folder=reported_folder(self.folder, ongoing_host=ongoing_host)
        self.manifest_pin = _digest(manifest_sha256)
        require(all(p.is_absolute() and p.resolve() == p and p.is_dir()
            for p in (self.storage, self.folder, self.work))
            and not any(a.is_relative_to(b) for a, b in ((self.folder, self.storage),
                (self.work, self.storage), (self.work, self.folder), (self.folder, self.work))),
            'F4_SHADOW_DISTINCT_PHYSICAL_CANONICAL_CYCLE_AND_WORK')
        self.manifest_node = release_manifest_path(self.storage).stat()
        self._manifest()
        self.previous = read_release_manifest(self.storage)
        self.entries = release._changes(self.previous, [])
        self.result = self.read(self.folder, 'result.json', _digest(result_sha256), maximum=32*MIB)
        modes = {'canary', 'scheduled'} if ongoing_host is None else {ongoing_host.reg['mode']}
        require(modes <= {'canary', 'scheduled', 'eth-rest', 'venue'}
            and self.result.get('status') == 'F4_SIX_FAMILY_PRIVATE_CYCLE_REQUIRES_HOST_ACCEPTANCE'
            and self.result.get('cycle') == cycle and self.result.get('mode') in modes
            and self.result.get('registration_sha256') == _digest(registration_sha256)
            and self.result.get('source_zip_sha256') == _digest(source_zip_sha256)
            and all(self.result.get(k) is False for k in
                ('consumer_released', 'accepted_frontier_advanced', 'commissioned')),
            'F4_SHADOW_PINNED_PRIVATE_ORIGINAL_CYCLE_NOT_RELEASE')
        self.routes = {}; self.prefixes = {}; self.changes = []; self.scans = {}; self.registered = False
        self.inventory = release.Inventory(self.work/'inventory.sqlite',
            {'canonical': self.storage, 'cycle': self.folder}, guard=guard, charge=charge)

    def close(self): self.inventory.close()
    def __enter__(self): return self
    def __exit__(self, *args): self.close()

    def _manifest(self):
        original.content(release_manifest_path(self.storage), self.manifest_pin,
            before=self.manifest_node, guard=self.guard, charge=lambda n: self.charge('read_bytes', n))

    def read(self, root, name, pin, *, maximum):
        path = root/original.relative(name); before = path.stat()
        require(0 < before.st_size <= maximum and path.resolve() == path and not path.is_symlink(),
            'F4_SHADOW_BOUNDED_PHYSICAL_JSON')
        original.content(path, pin, before=before, guard=self.guard, charge=lambda n: self.charge('read_bytes', n))
        self.charge('read_bytes', before.st_size); raw = path.read_bytes()
        require(original.identity(path.stat()) == original.identity(before)
            and hashlib.sha256(raw).hexdigest() == pin, 'F4_SHADOW_JSON_CHANGED_AFTER_PIN')
        return strict_json(raw)

    def route(self, public):
        original.relative(public)
        if public in self.routes: return 'cycle', self.routes[public]
        matches = [(p, r) for p, r in self.prefixes.items() if public.startswith(p+'/')]
        if matches:
            require(len(matches) == 1, 'F4_SHADOW_NO_AMBIGUOUS_PRIVATE_ROUTE')
            prefix, relative = matches[0]
            return 'cycle', relative+public[len(prefix):]
        require('/snapshot=f4-'+self.cycle+'/' not in public,
            'F4_SHADOW_NO_UNKNOWN_NEW_PATH_OR_CANONICAL_FALLBACK')
        return 'canonical', public

    def add(self, ref, *, role):
        name = original.relative(ref['path']); origin, relative = self.route(name)
        root = self.folder if origin == 'cycle' else self.storage
        path = root/relative; node = path.stat()
        require('bytes' not in ref or type(ref['bytes']) is int and ref['bytes'] == node.st_size,
            'F4_SHADOW_REFERENCE_EXACT_SIZE')
        self.inventory.add(name, origin=origin, relative=relative,
            sha256=ref['sha256'], length=node.st_size, role=role)
        return origin, relative

    def pointer(self, dataset, reference, *, new):
        """Original descriptor/index/parts; no row-sized history list in RAM."""
        origin, relative = self.add(reference, role='descriptor')
        root = self.folder if origin == 'cycle' else self.storage
        body = self.read(root, relative, reference['sha256'], maximum=4*MIB)
        if 'qualification_reference' in body:
            self.add(body['qualification_reference'], role='proof')
        if dataset == CORE:
            require(body.get('contract') == release.CONTRACTS[CORE]
                and type(body.get('series')) is list and 0 < len(body['series']) <= 32,
                'F4_SHADOW_ORIGINAL_BOUNDED_CORE_BUNDLE')
            count = rows = size = 0
            for profile in body['series']:
                require(type(profile.get('parts')) is list and 0 < len(profile['parts']) <= 8192,
                    'F4_SHADOW_CORE_PART_CAP')
                for part in profile['parts']:
                    require(type(part.get('rows')) is int and part['rows'] > 0,
                        'F4_SHADOW_CORE_POSITIVE_TYPED_PART_ROWS')
                    self.add(part, role='payload'); count += 1; rows += part['rows']; size += part['bytes']
            self.scans[(dataset, reference['sha256'])] = dict(parts=count, rows=rows, payload_bytes=size)
        else:
            require(body.get('contract') == release.CONTRACTS[dataset], 'F4_SHADOW_ORIGINAL_INDEX_CONTRACT')
            index = body['index']; source, relative = self.add(index, role='index')
            key = (index['path'], index['sha256'])
            if key not in self.scans:
                self.scans[key] = self.inventory.index_parts(dict(relative=relative, bytes=index['bytes'],
                    sha256=index['sha256']), origin=source,
                    kind='venue' if dataset in VENUES else 'liquidity', resolve=self.route)
            if dataset in {release.RFQ_ID, release.NITRO_ID}:
                self.add(body['coverage_catalogue_reference'], role='catalogue')
        if new:
            proof = body['incremental_source_reference']; self.add(proof, role='proof')
            if dataset in VENUES:
                source, relative = self.route(proof['path'])
                proof_body = self.read(self.folder if source == 'cycle' else self.storage,
                    relative, proof['sha256'], maximum=16*MIB)
                groups = proof_body.get('groups')
                require(type(groups) is list and 0 < len(groups) <= 1000,
                    'F4_SHADOW_BOUNDED_ORIGINAL_VENUE_GROUPS')
                for group in groups:
                    ref = group.get('feature_provenance_reference')
                    if ref is not None: self.add(ref, role='catalogue')
        return body

    def register(self):
        """Derive every NEW origin from original Cycle's fixed output layout."""
        require(not self.registered and self.inventory.count == 0,
            'F4_SHADOW_REGISTER_ONCE_NO_PARTIAL_RETRY')
        venues = self.result.get('venue'); core = self.result.get('core'); liquidity = self.result.get('liquidity')
        require(type(venues) is list and len(venues) <= 3 and type(core) is type(liquidity) is dict,
            'F4_SHADOW_EXACT_ORIGINAL_FAMILY_RESULTS')
        new = {}
        for record in venues:
            dataset = record['dataset_id']
            require(dataset in VENUES and dataset not in new, 'F4_SHADOW_NO_DUPLICATE_VENUE')
            family = 'metrics' if dataset == release.METRICS_ID else 'ohlcv'
            prefix = f'crypto/okx/{family}/dataset={dataset}/snapshot=f4-{self.cycle}'
            require(record['descriptor']['path'] == prefix+'/release.json'
                and record['index']['index']['path'] == prefix+'/index.sqlite'
                and record['index']['prior_snapshot_sha256'] == self.entries[dataset]['release_index_reference']['sha256'],
                'F4_SHADOW_EXACT_ORIGINAL_VENUE_PREFIX_AND_PREDECESSOR')
            self.prefixes[prefix] = 'candidate/'+prefix; new[dataset] = record['descriptor']
        bundle = core.get('bundle'); changes = core.get('changes')
        require(type(changes) is list and len(changes) <= 8, 'F4_SHADOW_BOUNDED_CORE_CHANGES')
        for change in changes:
            require(type(change.get('new_rows')) is int and change['new_rows'] >= 0,
                'F4_SHADOW_CORE_NEW_ROW_COUNT')
        if bundle is not None and any(c['new_rows'] for c in changes):
            prefix = f'crypto/okx/core_history/version=v1/snapshot=f4-{self.cycle}'
            require(bundle['descriptor']['path'] == prefix+'/bundle.json'
                and bundle['predecessor_bundle_sha256'] == self.entries[CORE]['release_index_reference']['sha256']
                and core['private_metadata_path'] == str(self.reported_folder/'cycle/core-bundle'),
                'F4_SHADOW_ORIGINAL_CORE_METADATA_LOCATION')
            for name in ('bundle.json', 'incremental-source.json'):
                self.routes[prefix+'/'+name] = 'cycle/core-bundle/'+name
            for change in changes:
                if not change['new_rows']: continue
                public = change['public_prefix']; match = re.fullmatch(re.escape(prefix)+r'/tail-([0-7])', public)
                require(match is not None, 'F4_SHADOW_EXACT_CORE_TAIL_NUMBER')
                relative = 'cycle/core-delta-'+match[1]
                require(change['private_projection_path'] == str(self.reported_folder/relative)
                    and public not in self.prefixes, 'F4_SHADOW_DERIVED_NOT_SUPPLIED_CORE_OWNERSHIP')
                self.prefixes[public] = relative
            new[CORE] = bundle['descriptor']
        else:
            require(bundle is not None or not changes, 'F4_SHADOW_NO_UNBUNDLED_CORE_DELTA')
        require(type(liquidity.get('new_rows')) is int and liquidity['new_rows'] >= 0,
            'F4_SHADOW_NATIVE_LIQUIDITY_NEW_ROW_COUNT')
        if liquidity['new_rows']:
            prefix = f'crypto/okx/liquidity/version=v1/snapshot=f4-{self.cycle}'
            relative = 'cycle/liquidity-candidate/union'
            require(liquidity['private_union_path'] == str(self.reported_folder/relative)
                and liquidity['private_delta_shadow'] == str(self.reported_folder/'cycle/liquidity-candidate/delta-shadow')
                and liquidity['descriptor']['predecessor_descriptor_sha256'] ==
                    self.entries[release.NITRO_ID]['release_index_reference']['sha256'],
                'F4_SHADOW_ORIGINAL_ONE_LIQUIDITY_UNION_AND_DELTA_LOCATION')
            for name in ('release.json', 'locator.sqlite', 'coverage.jsonl', 'source-audit.json'):
                self.routes[prefix+'/'+name] = relative+'/'+name
            self.prefixes[prefix+'/delta'] = 'cycle/liquidity-candidate/delta-shadow/'+prefix+'/delta'
            path = self.folder/relative/'release.json'
            node = path.stat(); self.guard()
            require(path.resolve() == path and not path.is_symlink() and 0 < node.st_size <= MIB,
                'F4_SHADOW_BOUNDED_ORIGINAL_LIQUIDITY_DESCRIPTOR')
            self.charge('read_bytes', node.st_size); raw = path.read_bytes()
            require(len(raw) == node.st_size and original.identity(path.stat()) == original.identity(node)
                and strict_json(raw) == liquidity['descriptor'],
                'F4_SHADOW_EXACT_ORIGINAL_LIQUIDITY_DESCRIPTOR_BYTES')
            ref = dict(path=prefix+'/release.json', sha256=hashlib.sha256(raw).hexdigest())
            new[release.RFQ_ID] = new[release.NITRO_ID] = ref
        self.changes = [dict(dataset_id=d, next_reference=new[d]) for d in sorted(new)]
        release._changes(self.previous, self.changes)
        for dataset in release.CONTRACTS:
            old = self.entries[dataset]['release_index_reference']
            self.pointer(dataset, old, new=False)
            if dataset in new: self.pointer(dataset, new[dataset], new=True)
        self._manifest()
        self.registered = True
        return deepcopy(self.changes)

    def stage(self, destination, *, stamp):
        require(self.registered and self.inventory.count > 0, 'F4_SHADOW_REGISTER_BEFORE_STAGE')
        self._manifest(); linked = self.inventory.stage(destination)
        candidate, catalogues = release.stage_catalogues(self.storage, destination,
            self.work/'catalogues', self.changes, manifest_sha256=self.manifest_pin,
            stamp=stamp, guard=self.guard, charge=self.charge)
        self.charge('output_bytes', 64*1024)
        manifest = write_release_manifest(destination, candidate); self._manifest()
        self.charge('read_bytes', manifest.stat().st_size)
        return dict(status='F4_SIX_FAMILY_PRIVATE_READER_SHADOW_NOT_NATIVE_USER_OR_CAS_ACCEPTANCE',
            manifest_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest(),
            input_manifest_sha256=self.manifest_pin, changes=deepcopy(self.changes),
            catalogues=catalogues, links=linked, native_reader_tested=False,
            actual_users_tested=False, manifest_changed=False, consumer_released=False,
            updater_commissioned=False, provider_requests=0, raw_deleted=0)
