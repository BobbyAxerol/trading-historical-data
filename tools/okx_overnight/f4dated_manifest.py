"""Approved read snapshot, distinct from the immutable financial manifest.

Only exact Binance daily audit/updated_at maintenance is eligible. No writes,
latest discovery, financial authority changes or provider requests at import.
"""
from tools.okx_overnight import f4_daily_audit as audit, f4full_manifest as metadata
from tools.okx_overnight.f_finish_budget import require

DOC = 'OKX_F4_DATED_DAY_READ_PIN_RECONCILIATION_20261126.md'
CARD_COMMIT = '2bf84bf'
PROPOSAL = 'b1cc74746114f72548e5068e3ef3cf1752bb9a556ee7bc943940788db4ded7ce'
OLD = 'f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52'
READ = 'fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c'
AUDIT = '3b0602bbf1a0bdc3bb87aa6e1d44d5c3c300b0e2b3b670840953c0ab81be4b4b'
TABLE = 'f4_dated_read_reconciliation_20261126'


def compare(old, current, source_audit, *, now_ms):
    require(metadata.sha(old) == OLD and metadata.sha(current) == READ,
            'F4DATED_EXACT_APPROVED_READ_TRANSITION_NOT_LATEST')
    report = audit.compare(old, current, source_audit, now_ms=now_ms)
    require(report['source_audit_sha256'] == AUDIT,
            'F4DATED_INDEPENDENT_APPROVED_AUDIT_BYTES')
    return dict(schema='HMD_F4_DATED_READ_RECONCILIATION_V1',
        financial_manifest_sha256=OLD, read_manifest_sha256=READ,
        report=report, canonical_manifest_written=False,
        financial_reservations_updated=False, native_starts=0, provider_requests=0)


def validate(receipt):
    """Recompute structure; callers separately authenticate immutable bytes."""
    require(type(receipt) is dict and set(receipt) == {
        'schema', 'financial_manifest_sha256', 'read_manifest_sha256', 'report',
        'canonical_manifest_written', 'financial_reservations_updated',
        'native_starts', 'provider_requests'}, 'F4DATED_EXACT_READ_RECEIPT_FIELDS')
    report = receipt['report']
    require(type(report) is dict and report.get('source_audit_sha256') == AUDIT
        and report.get('source_audit_status') == 'pass'
        and report.get('work_started') is False
        and report.get('diff', {}).get('old_sha256') == OLD
        and report.get('diff', {}).get('new_sha256') == READ,
        'F4DATED_READ_RECEIPT_BINDINGS')
    metadata.checkpoint_receipt(report['diff'], source_sha256='0'*64,
        binding='0'*64, verified_ms=report['verified_ms'], pending_work=0,
        work_started=False, previous_receipt_sha256='0'*64)
    require({tuple(p) for p in report['diff']['changed_paths']} == metadata.ALLOWED,
            'F4DATED_BOTH_AND_ONLY_MAINTENANCE_FIELDS')
    want = dict(schema='HMD_F4_DATED_READ_RECONCILIATION_V1',
        financial_manifest_sha256=OLD, read_manifest_sha256=READ, report=report,
        canonical_manifest_written=False, financial_reservations_updated=False,
        native_starts=0, provider_requests=0)
    from tools.okx_overnight.f_finish_budget import encoded
    require(encoded(receipt) == encoded(want), 'F4DATED_TYPED_READ_RECEIPT')
    return receipt
