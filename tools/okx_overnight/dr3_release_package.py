"""DR3 qualification projection and shared private package preparation.

No controller/start, ACL, CAS, image/wheel build, consumer install or timer.
Only genuine DR3 full receipts can feed a future finite publication stage.
The existing streaming hash/hardlink/wheel/query pipeline is not duplicated.
"""
import copy

from collectors.okx.catalog import strict_json
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import dr1_release_package as shared
from tools.okx_overnight import dr3_release_handoff as handoff

PHASE = 'DR3_RELEASE'
PREFIX = handoff.PREFIX
PRIVATE_STATUS = 'PRIVATE_DR3_WHEEL_LINKS_QUERY_PASS_NOT_PUBLICATION'
TESTS = shared.DR3_TESTS
# Explicit shared implementation hooks for the generic finite controller and
# worker, not dynamically copied globals or a legacy-success facade.
CONSUMER_CODECS = shared.CONSUMER_CODECS
package, projection, shadow = shared.package, shared.projection, shared.shadow
published_reader = shared.published_reader
committed_source = shared.committed_source


def project(documents, actual, *, startup_pins=handoff.STARTUP_PINS,
        original_proof_pin=handoff.d.cal.RECEIPTS['out/prefix-proof.json']):
    """Pure private bytes, not publication; overrides are synthetic-test only."""
    ready = handoff.validate(documents, actual, startup_pins=startup_pins,
        original_proof_pin=original_proof_pin)
    terminal = strict_json(documents['out/terminal.json'])
    result, candidate = terminal['result'], ready['candidate']
    require(all(isinstance(flag, str) and 0 < len(flag) <= 512 for flag in candidate['quality']),
        'DR3_PACKAGE_RETAIN_EXPLICIT_QUALITY_FLAGS')
    proof = dict(status='DR3_LINKED_QUALIFICATION_CANDIDATE_NOT_PUBLISHED',
        predecessor_packet=handoff.d.PACKET, predecessor_receipt_sha256=ready['receipt_sha256'],
        rows=candidate['rows'], source_rows=candidate['source_rows'], parts=candidate['parts'],
        same_value_duplicates=candidate['same_value_duplicates'], gap_buckets=0,
        conflicting_revisions=0, raw_ledger_part_hashes_verified=True,
        recovered_prefix_rows=candidate['recovered_prefix_rows'],
        exact_prefix_stream_sha256=ready['prior_comparison_stream_sha256'],
        prior_prefix_proof_sha256=ready['prior_prefix_proof_sha256'],
        new_db_full_row_comparison=False, every_source_row_revalidated=True,
        projection_reuse_proof_sha256=ready['projection_reuse_proof_sha256'],
        normalization_receipt_sha256=ready['normalization_receipt_sha256'],
        old_read_terminal_tail='UNKNOWN_NOT_REFUNDED', prior_budgets_reset=False,
        native_overlap_groups=8, lifecycle_types=['FUTURES', 'OPTION'],
        benchmark_windows=[{key:q[key] for key in
            ('series_density', 'span_ms', 'exact_rows_compared', 'cursor_pages')}
            for q in result['benchmark']['queries']],
        reference_intervals_disjoint=True, consumer_released=False,
        network_requests=0, raw_deleted=0)
    proof_raw = encoded(proof)+b'\n'
    descriptor = copy.deepcopy(candidate)
    descriptor.update(status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT', source_proof_verified=True,
        consumer_released=True, qualification_reference=dict(path=PREFIX+'/qualification.json',
            sha256=handoff.common.digest(proof_raw)))
    return dict(status='PRIVATE_DR3_PROJECTIONS_REQUIRE_WHEEL_ACL_CAS_AND_USERS',
        qualification_bytes=proof_raw, descriptor_bytes=encoded(descriptor)+b'\n',
        predecessor_receipt_sha256=ready['receipt_sha256'],
        consumer_released=False, manifest_changed=False, network_requests=0, raw_deleted=0)


def prepare(reg, **kwargs):
    """Explicit DR3 context; no fixture overrides or legacy-success synthesis."""
    return shared.prepare(reg, release_context='DR3', **kwargs)


def source_bundle(root, *, extra_roots=()):
    return shared.source_bundle(root, extra_roots=(
        'tools/okx_overnight/dr3_release_package.py',
        *[name.replace('.', '/')+'.py' for name in TESTS],
        *extra_roots))
