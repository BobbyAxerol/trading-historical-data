"""Private DR1 publication preparation; no launcher, ACL, CAS or user install.

DR1 is validated using its own final receipts, never a manufactured N02 PASS.
Reuse an already published code-identical wheel; stream/hash/link accepted
shards through the existing N03 implementation. An approved finite controller
must supply guards/accounting and collect fresh exact-ID inspections. This
module does not grant execution authority or commission an updater.
"""
import copy
import datetime as dt
import hashlib
from pathlib import Path
import sys
import subprocess
import zipfile
import io

from collectors.okx.catalog import strict_json
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from storage_manifest import validate_accepted_release_manifest, write_release_manifest
from tools.okx_overnight.authority import RUNTIME
from tools.okx_overnight import dr1_release_handoff as handoff
from tools.okx_overnight import n02_bundle as code_bundle
from tools.okx_overnight import n03_artifact as artifact, n03_bundle as bundle
from tools.okx_overnight import n03_package as package, n03_projection as projection
from tools.okx_overnight import n03_shadow as shadow
from tools.okx_overnight.n03_contract import PHYSICAL

MIB = 1024**2
PREFIX = handoff.PREFIX
CONSUMER_CODECS = {'duckdb': '1.5.5', 'pandas': '2.3.3', 'pyarrow': '24.0.0'}
IMAGE_CODECS = {'duckdb': '1.5.5', 'pandas': '2.2.3', 'pyarrow': '20.0.0'}
TESTS = (*bundle.TESTS, 'tests.test_okx_dr1_release_handoff',
    'tests.test_okx_dr1_release_package','tests.test_okx_dr1_release_control')
DR3_TESTS = (*TESTS, 'tests.test_okx_dr3_release_handoff',
    'tests.test_okx_dr3_release_package','tests.test_okx_dr3_release_control',
    'tests.test_okx_dr3_manifest_interlock')


def source_bundle(root,*,extra_roots=()):
    """Code-only deterministic closure; no build assets, secrets or IO state."""
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir(),
        'DR1_PACKAGE_PHYSICAL_SOURCE_CHECKOUT')
    readers = ['data_loader.py', 'storage_manifest.py']
    readers += [path.relative_to(root).as_posix() for folder in ('loaders', 'primus')
        for path in sorted((root/folder).rglob('*.py'))]
    files = code_bundle.closure(root, [*readers, 'tools/okx_overnight/dr1_release_package.py',
        *[name.replace('.', '/')+'.py' for name in TESTS],*extra_roots])
    raw, pins = code_bundle.pack(files)
    return raw, dict(source_sha256=pins,
        reader_sha256={name: pin for name, pin in pins.items() if artifact.reader_module(name)},
        source_zip_sha256=handoff.digest(raw))


def committed_source(root,raw,pins):
    """Verify frozen bytes against Git, not a clean-whole-worktree assertion.

    Only the actual code closure is checked. Unrelated dirty files remain
    untouched; untracked, modified or symlinked closure members fail closed.
    Git object identities are checked in addition to the SHA256 source pins.
    This reads small source metadata only, never market payload or runtime.
    """
    root=Path(root)
    require(root.is_absolute() and root.resolve()==root and root.is_dir()
        and 0<len(raw)<=code_bundle.CAP and 0<len(pins)<=1024,
        'DR3_PACKAGE_BOUNDED_COMMITTED_SOURCE')
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        require(len(archive.namelist())==len(set(archive.namelist()))
            and set(archive.namelist())==set(pins)
            and sum(item.file_size for item in archive.infolist())<=code_bundle.CAP,
            'DR3_PACKAGE_EXACT_COMMITTED_ZIP_MEMBERS')
        files={name:archive.read(name) for name in archive.namelist()}
    require(all(handoff.digest(body)==pins[name] for name,body in files.items()),
        'DR3_PACKAGE_COMMITTED_SHA256_MATCH')
    def git(*args):
        return subprocess.check_output(['git','-C',str(root),*args],
            stderr=subprocess.DEVNULL,timeout=20)
    before=git('rev-parse','--verify','HEAD').strip()
    require(len(before) in (40,64) and all(c in b'0123456789abcdef' for c in before),
        'DR3_PACKAGE_COMMITTED_HEAD_IDENTITY')
    tree=git('ls-tree','-r','-z','--full-tree',before.decode(),'--',*sorted(files))
    require(0<len(tree)<=512*1024,'DR3_PACKAGE_COMMITTED_TREE_METADATA_CAP')
    observed={}
    for record in tree.rstrip(b'\0').split(b'\0'):
        header,name=record.split(b'\t',1);mode,kind,oid=header.split()
        name=name.decode('utf-8')
        require(name in files and name not in observed and mode in (b'100644',b'100755')
            and kind==b'blob' and len(oid) in (40,64),
            'DR3_PACKAGE_ONLY_COMMITTED_REGULAR_CLOSURE')
        body=files[name];blob=b'blob '+str(len(body)).encode()+b'\0'+body
        digest=hashlib.new('sha1' if len(oid)==40 else 'sha256',blob).hexdigest()
        require(digest==oid.decode(),'DR3_PACKAGE_COMMITTED_BYTES_NOT_DIRTY_CHECKOUT')
        observed[name]=oid.decode()
    require(set(observed)==set(files) and git('rev-parse','--verify','HEAD').strip()==before,
        'DR3_PACKAGE_ALL_MEMBERS_COMMITTED_STABLE_HEAD')
    return dict(status='EXACT_FROZEN_CLOSURE_MATCHES_COMMITTED_GIT_OBJECTS',
        commit=before.decode(),members=len(observed),unrelated_worktree_changes_included=False)


def project(documents, actual, *, startup_pins=handoff.STARTUP_PINS):
    """Pure descriptor bytes for shadow tests, NOT an accepted/public release.

    The explicit startup_pins override is only for synthetic source fixtures;
    prepare() always uses the actual observed immutable startup pins.
    """
    ready = handoff.validate(documents, actual, startup_pins=startup_pins)
    values = {name: strict_json(raw) for name, raw in documents.items()}
    result = values['out/terminal.json']['result']
    candidate = ready['candidate']
    require(isinstance(candidate.get('quality'), list) and candidate['quality']
        and all(isinstance(flag, str) and 0 < len(flag) <= 512 for flag in candidate['quality']),
        'DR1_PACKAGE_RETAIN_EXPLICIT_QUALITY_FLAGS')
    proof = dict(status='DR1_LINKED_QUALIFICATION_CANDIDATE_NOT_PUBLISHED',
        predecessor_packet=handoff.dr1.PACKET, predecessor_receipt_sha256=ready['receipt_sha256'],
        rows=candidate['rows'], source_rows=candidate['source_rows'], parts=candidate['parts'],
        same_value_duplicates=candidate['same_value_duplicates'], gap_buckets=0,
        conflicting_revisions=0, raw_ledger_part_hashes_verified=True,
        recovered_prefix_rows=candidate['recovered_prefix_rows'],
        exact_prefix_stream_sha256=values['out/prefix-proof.json']['exact_stream_sha256'],
        old_read_terminal_tail='UNKNOWN_NOT_REFUNDED', prior_budgets_reset=False,
        native_overlap_groups=8, lifecycle_types=['FUTURES', 'OPTION'],
        benchmark_windows=[{key: q[key] for key in
            ('series_density', 'span_ms', 'exact_rows_compared', 'cursor_pages')}
            for q in result['benchmark']['queries']],
        reference_intervals_disjoint=True, consumer_released=False,
        network_requests=0, raw_deleted=0)
    proof_raw = encoded(proof) + b'\n'
    public = copy.deepcopy(candidate)
    public.update(status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT', source_proof_verified=True,
        consumer_released=True, qualification_reference=dict(path=PREFIX+'/qualification.json',
            sha256=handoff.digest(proof_raw)))
    return dict(status='PRIVATE_DR1_PROJECTIONS_REQUIRE_WHEEL_ACL_CAS_AND_USERS',
        qualification_bytes=proof_raw, descriptor_bytes=encoded(public)+b'\n',
        predecessor_receipt_sha256=ready['receipt_sha256'],
        consumer_released=False, manifest_changed=False, network_requests=0, raw_deleted=0)


def published_reader(previous, selected):
    """Reuse an exact published artifact, not just an already-used version name."""
    previous = validate_accepted_release_manifest(previous)
    require(isinstance(selected, dict) and set(selected) == {'path', 'sha256', 'version'},
        'DR1_PACKAGE_EXACT_PUBLISHED_READER_REFERENCE')
    # Reuse the existing pure path/version validation without inventing a new
    # dataset or claiming that a manifest projection has been published.
    ref = dict(path=PREFIX+'/release.json', sha256='0'*64)
    _, catalogue = projection.initial_catalogue(ref, path=PREFIX+'/snapshots.jsonl')
    target = dict(selected, path=PREFIX+'/'+Path(selected['path']).name)
    projection.additive_manifest(previous, snapshot_reference=ref,
        catalogue_reference=catalogue, wheel=target, stamp='PRIVATE_REFERENCE_VALIDATION')
    require(any(entry.get('reader_artifact_reference') == selected for entry in previous['datasets']),
        'DR1_PACKAGE_READER_MUST_ALREADY_BE_PUBLISHED_BY_EXACT_HASH')
    shadow.relative(selected['path'])
    require(handoff._pin(selected['sha256']), 'DR1_PACKAGE_READER_CONTENT_PIN')
    return copy.deepcopy(selected)


def reader_program(wheel, source, *, codec_versions, test_names=TESTS):
    """Actual wheel imports, no extraction/pip/build or consumer env changes.

    Image20/pandas2.2 is a compatibility regression only, NOT certification of
    the public dependency contract. Actual native-user probes must still use
    pandas2.3.3/Arrow24 before publication may be declared complete.
    """
    require(codec_versions in (IMAGE_CODECS, CONSUMER_CODECS),
        'DR1_PACKAGE_KNOWN_CODEC_PROFILE_NOT_ARBITRARY_OR_DOWNGRADED_CONTRACT')
    require(test_names in (TESTS,DR3_TESTS),'DR1_PACKAGE_EXACT_MATCHING_FIXTURE_MODULES')
    return '''import sys,json,unittest,importlib.metadata
sys.path[:0]=%r
import data_loader,storage_manifest,loaders.okx_nonbook,loaders.okx_nonbook_io
from primus.historical_market_data import OkxNonbookHistory
assert OkxNonbookHistory is data_loader.OkxNonbookHistory
for module in (data_loader,storage_manifest,loaders.okx_nonbook,loaders.okx_nonbook_io):
 assert module.__file__.startswith(%r),'exact audited wheel origin required'
versions={name:importlib.metadata.version(name) for name in ('duckdb','pandas','pyarrow')}
assert versions==%r,versions
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(status='WHEEL_CODE_REGRESSION_NOT_CONSUMER_DEPENDENCY_CERTIFICATE',
 tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped),
 test_modules=%r,codec_versions=versions,consumer_dependency_contract_matched=versions==%r)))
sys.exit(0 if r.wasSuccessful() and not r.skipped and r.testsRun>=100 else 1)
''' % ([str(wheel), str(source)], str(wheel)+'/', codec_versions, test_names,
    list(test_names), CONSUMER_CODECS)


def frozen_source(reg, source, *, guard, charge, test_names=TESTS):
    """Verify all declared code BEFORE creating private staging output."""
    require(test_names in (TESTS,DR3_TESTS),'DR1_PACKAGE_EXACT_MATCHING_FIXTURE_MODULES')
    source = Path(source)
    pins, readers = reg['source_sha256'], reg['reader_sha256']
    require(source.is_absolute() and source.resolve() == source and source.is_dir()
        and isinstance(pins, dict) and 0 < len(pins) <= 1024
        and isinstance(readers, dict) and {'data_loader.py', 'storage_manifest.py',
            'loaders/__init__.py', 'primus/historical_market_data/__init__.py'} <= readers.keys()
        and readers == {name: pin for name, pin in pins.items() if artifact.reader_module(name)}
        and all(name.replace('.', '/')+'.py' in pins for name in test_names),
        'DR1_PACKAGE_FULL_FROZEN_READER_AND_TEST_CLOSURE')
    total = 0
    for name, pin in pins.items():
        shadow.relative(name)
        require(name.endswith('.py') and name.split('/')[0] in
            {'tools', 'tests', 'collectors', 'loaders', 'primus', 'data_loader.py', 'storage_manifest.py'},
            'DR1_PACKAGE_CODE_ONLY_SOURCE')
        total += len(package.pinned(source/name, pin, maximum=MIB, guard=guard, charge=charge))
        require(total <= 4*MIB, 'DR1_PACKAGE_FROZEN_SOURCE_EXPANSION')
    return total


def prepare(reg, *, documents, actuals, storage, source_root, source, work, guard, charge,
        release_context=None):
    """Prepare one private DR1 shadow using authentic final receipts and wheel.

    NO execution authority is inferred here. A finite, qualified controller
    owns the normal build slot, source/profile/cost guards, native-user units,
    post-ACL hashes, both pin-holder interlocks, exact CAS and post-CAS smoke.
    Both predecessors must already be terminal; this never stops/re-pins one.
    """
    guard()
    # An explicit successor uses its own validator/schema/path, never converts
    # DR3 receipts into fictitious DR1 success. The hashing/linking/wheel/query
    # implementation below remains shared; the original DR1 default is intact.
    require(release_context in (None, 'DR3'), 'DR1_PACKAGE_EXPLICIT_RELEASE_CONTEXT')
    release_handoff, projector = handoff, project
    predecessor_run, phase = handoff.dr1.RUN, 'DR1_RELEASE'
    private_status = 'PRIVATE_DR1_WHEEL_LINKS_QUERY_PASS_NOT_PUBLICATION'
    matching_tests = TESTS
    if release_context == 'DR3':
        from tools.okx_overnight import dr3_release_package as successor
        release_handoff, projector = successor.handoff, successor.project
        predecessor_run, phase = successor.handoff.d.RUN, successor.PHASE
        private_status = successor.PRIVATE_STATUS
        matching_tests = successor.TESTS
    require(reg['phase'] == phase and reg['network_requests'] == reg['raw_deleted'] == 0
        and reg['consumer_released'] is False, 'DR1_PACKAGE_PRIVATE_REGISTERED_STAGE')
    holders = release_handoff.manifest_pin_holders(actuals)
    require(not holders['running_container_ids'], 'DR1_PACKAGE_WAIT_BOTH_FROZEN_PIN_HOLDERS')
    actual = next(item for item in actuals if item['Id'] == release_handoff.CONTAINER_ID)
    projected = projector(documents, actual)
    require(projected['predecessor_receipt_sha256'] == reg['predecessor_receipt_sha256'],
        'DR1_PACKAGE_REGISTERED_FINAL_RECEIPT_PINS')
    candidate_raw = documents['out/shadow/'+PREFIX+'/candidate.json']
    candidate = strict_json(candidate_raw)
    storage, source_root, source, work = map(Path, (storage, source_root, source, work))
    for path in (storage, source_root, source):
        require(path.is_absolute() and path.resolve() == path and path.is_dir(),
            'DR1_PACKAGE_PHYSICAL_INPUT_ROOTS')
    expected_source=PHYSICAL/predecessor_run.relative_to(RUNTIME)/'out/shadow'
    require(source_root == expected_source and source_root.samefile(predecessor_run/'out/shadow')
        and work.is_absolute() and work.resolve() == work and not work.exists()
        and work.parent.is_dir() and work.parent.stat().st_dev == source_root.stat().st_dev
        and not work.is_relative_to(source_root), 'DR1_PACKAGE_NEW_SAME_VOLUME_PRIVATE_WORK')
    raw = package.pinned(storage/'_primus_metadata/release_manifest.json', reg['manifest_sha256'],
        maximum=4*MIB, guard=guard, charge=charge)
    previous = strict_json(raw)
    selected = published_reader(previous, reg['reader_artifact_reference'])
    frozen_source(reg, source, guard=guard, charge=charge,test_names=matching_tests)
    original = storage/selected['path']
    audited = artifact.audit_wheel(original, reader_pins=reg['reader_sha256'],
        version=selected['version'], guard=guard, charge=charge)
    require(audited['sha256'] == selected['sha256'], 'DR1_PACKAGE_REUSED_WHEEL_EXACT_HASH')
    code = reader_program(work/original.name, source, codec_versions=reg['codec_versions'],
        test_names=matching_tests)
    work.mkdir(mode=0o750)
    temporary = work/'_tmp';temporary.mkdir(mode=0o750)
    wheel = work/original.name
    package.write_new(wheel, package.pinned(original, selected['sha256'],
        maximum=2*MIB, guard=guard, charge=charge))
    fixture_cost = package.child([sys.executable, '-I', '-B', '-c', code], work/'fixtures.log',
        cwd=source, tmp=temporary, guard=guard, charge=charge)
    fixtures = package.last_json(work/'fixtures.log', guard=guard, charge=charge)
    require(fixtures['status'] == 'WHEEL_CODE_REGRESSION_NOT_CONSUMER_DEPENDENCY_CERTIFICATE'
        and fixtures['codec_versions'] == reg['codec_versions'] and fixtures['tests'] >= 100
        and fixtures['test_modules'] == list(matching_tests)
        and fixtures['errors'] == fixtures['failures'] == fixtures['skipped'] == 0
        and fixtures['consumer_dependency_contract_matched'] == (reg['codec_versions'] == CONSUMER_CODECS),
        'DR1_PACKAGE_FRESH_WHEEL_REGRESSION_NOT_SOURCE_ONLY')
    linked = shadow.stage(source_root, work/'shadow', candidate_bytes=candidate_raw,
        candidate_sha256=handoff.digest(candidate_raw), guard=guard, charge=charge)
    prefix = work/'shadow'/PREFIX
    package.write_new(prefix/'qualification.json', projected['qualification_bytes'])
    package.write_new(prefix/'release.json', projected['descriptor_bytes'])
    package.write_new(prefix/wheel.name, package.pinned(wheel, selected['sha256'],
        maximum=2*MIB, guard=guard, charge=charge))
    ref = dict(path=PREFIX+'/release.json', sha256=handoff.digest(projected['descriptor_bytes']))
    catalogue, catalogue_ref = projection.initial_catalogue(ref, path=PREFIX+'/snapshots.jsonl')
    package.write_new(prefix/'snapshots.jsonl', catalogue)
    wheel_ref = dict(selected, path=PREFIX+'/'+wheel.name)
    manifest = projection.additive_manifest(previous, snapshot_reference=ref,
        catalogue_reference=catalogue_ref, wheel=wheel_ref, stamp=dt.datetime.now(dt.timezone.utc).isoformat())
    write_release_manifest(work/'shadow', manifest)
    package.write_new(work/'proposed-manifest.json', encoded(manifest))
    cases = package.probe_cases(prefix/'index.sqlite', guard=guard, charge=charge)
    query_cost = package.child([sys.executable, '-I', '-B', '-c',
        package.shadow_program(wheel, source, work/'shadow', ref['sha256'], cases)],
        work/'queries.log', cwd=source, tmp=temporary, guard=guard, charge=charge)
    queries = package.last_json(work/'queries.log', guard=guard, charge=charge)
    require(queries['status'] == 'PRIVATE_INSTALLED_WHEEL_REAL_SHADOW_QUERY_PASS_NOT_PUBLICATION'
        and queries['snapshot_sha256'] == ref['sha256'] and len(queries['queries']) == 8,
        'DR1_PACKAGE_EIGHT_ACTUAL_SHADOW_QUERIES')
    manifest_raw = (work/'shadow/_primus_metadata/release_manifest.json').read_bytes()
    charge(len(manifest_raw));guard()
    return dict(status=private_status,
        predecessor_receipt_sha256=projected['predecessor_receipt_sha256'],
        snapshot_reference=ref, catalogue_reference=catalogue_ref, wheel=wheel_ref,
        original_published_wheel=selected, reader_artifact_reused=True,
        proposed_manifest_sha256=hashlib.sha256(manifest_raw).hexdigest(),
        candidate=candidate, artifact=audited, fixtures=fixtures, links=linked, queries=queries, cases=cases,
        child_costs=dict(fixtures=fixture_cost, queries=query_cost),
        acl_tested=False, both_linux_users_tested=False, consumer_released=False, manifest_changed=False,
        image_built=False, wheel_built=False, environment_installed=False,
        user_environments_changed=False, network_requests=0, raw_deleted=0)
