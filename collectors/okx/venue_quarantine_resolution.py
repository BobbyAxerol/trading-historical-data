"""Offline decision preparation, never authority to clear a daily quarantine.

Reuse ``audit_quarantine`` for raw/pending/cursor classification. This module
only consumes that report or two exact retained small reports; it never scans
Parquet, opens a journal, fetches, repairs source rows, or advances a cursor.
Even complete new evidence merely permits a separately scoped recovery review.
"""
from collections import Counter
import hashlib
import json

from .venue_bars import require
from .venue_source_audit import audit_quarantine

AUDIT_SHA256 = 'be6561cc85fbcd1bb3132015db5518f770e973cb9dbc217c698c17be01656d36'
PROBE_SHA256 = '21adc016d0a6e97031c720bbf4695b36cee3fe49c0660f35f8e27e2217830ade'
CLASSES = {
    'SPOT': 'SPOT_HISTORY_VS_CURRENT_LISTING_UNRESOLVED',
    'FUTURES': 'DELIVERY_HISTORY_VS_LIFECYCLE_UNRESOLVED',
}
KINDS = frozenset({'historical_identity', 'archived_listing',
                   'provider_listing_correction', 'pagination_anomaly',
                   'source_bar_correction'})


def _pin(value):
    return isinstance(value, str) and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _integer(value):
    return type(value) is int and value > 0


def _report(report):
    # Classification remains owned by venue_source_audit, not inferred anew
    # from ticker suffixes, listTime clusters or optimistic source history.
    require(report['market'] in CLASSES
            and report['classification'] == CLASSES[report['market']]
            and report['evidence_integrity_pass'] is True
            and report['accepted'] is False and report['cursor_advanced'] is False,
            'QUARANTINE_UNACCEPTED_AUDITED_REPORT_REQUIRED')
    require(all(_pin(report[k]) for k in ('binding', 'raw_sha256', 'source_response_sha256'))
            and isinstance(report['symbol'], str) and report['symbol']
            and all(_integer(report[k]) for k in ('first_conflict_ms', 'last_conflict_ms', 'listed_ms'))
            and report['first_conflict_ms'] <= report['last_conflict_ms'] < report['listed_ms']
            and type(report['rows']) is int and type(report['conflicting_rows']) is int
            and 0 < report['conflicting_rows'] <= report['rows'] <= 300,
            'QUARANTINE_REPORT_IDENTITY_OR_CONFLICT_RANGE')


def _evidence(record, report):
    """Validate explicit provenance/valid-time/knowledge-time, not prose flags."""
    require(record['kind'] in KINDS and record['venue'] == 'OKX'
            and record['native_id'] == report['symbol']
            and record['product'] == report['market']
            and isinstance(record['legal_scope'], str) and record['legal_scope']
            and isinstance(record['canonical_id'], str) and record['canonical_id']
            and _pin(record['source_sha256']),
            'QUARANTINE_INDEPENDENT_IDENTITY_BOUND_EVIDENCE')
    if record['kind'] in {'historical_identity', 'archived_listing', 'provider_listing_correction'}:
        require(record['source_sha256'] not in {report['raw_sha256'], report['source_response_sha256']},
                'QUARANTINE_OLD_CANDLES_NOT_INDEPENDENT_LISTING_PROOF')
    require(all(_integer(record[k]) for k in ('observed_at_ms', 'valid_from_ms', 'valid_to_ms'))
            and record['valid_from_ms'] <= report['first_conflict_ms']
            and record['valid_to_ms'] > report['last_conflict_ms']
            and (record.get('published_at_ms') is None or
                 (_integer(record['published_at_ms'])
                  and record['published_at_ms'] <= record['observed_at_ms'])),
            'QUARANTINE_EVIDENCE_VALID_OR_KNOWLEDGE_TIME')
    require(record.get('current_snapshot_only', False) is False,
            'QUARANTINE_CURRENT_SNAPSHOT_NOT_HISTORICAL_PROOF')


def plan_resolution(report, evidence=()):
    """Return review requirements while preserving the complete exclusion mask.

    All input evidence is caller-supplied factual metadata, NOT automatically
    qualified by its shape. READY means a human/source-recovery review only.
    No plan can be used as publication or historical-PIT acceptance evidence.
    """
    _report(report)
    require(isinstance(evidence, (tuple, list)) and len(evidence) <= 16,
            'QUARANTINE_BOUNDED_EVIDENCE_SET')
    for record in evidence:
        _evidence(record, report)
    identities = {(e['legal_scope'], e['canonical_id']) for e in evidence}
    require(len(identities) <= 1, 'QUARANTINE_CONFLICTING_CANONICAL_IDENTITY')
    kinds = {e['kind'] for e in evidence}
    missing = []
    if 'historical_identity' not in kinds:
        missing.append('INDEPENDENT_NATIVE_ID_LEGAL_PRODUCT_VALIDITY_PROOF')
    lifecycle = False
    for e in evidence:
        if e['kind'] in {'archived_listing', 'provider_listing_correction'}:
            require(_integer(e['listed_ms']) and e['listed_ms'] <= report['first_conflict_ms'],
                    'QUARANTINE_LISTING_PROOF_DOES_NOT_COVER_CONFLICT')
            if e['kind'] == 'provider_listing_correction':
                require(e.get('supersedes_listed_ms') == report['listed_ms']
                        and e.get('explicit_provider_correction') is True,
                        'QUARANTINE_EXPLICIT_PROVIDER_CORRECTION_REQUIRED')
            # A dated future needs its actual contract lifecycle, not a
            # continuous alias or expiry guessed from the name suffix.
            if report['market'] == 'FUTURES':
                require(_integer(e.get('expiry_ms')) and e['expiry_ms'] > report['last_conflict_ms']
                        and e.get('explicit_contract_identity') is True,
                        'QUARANTINE_DELIVERY_CONTRACT_EXPIRY_PROOF_REQUIRED')
            lifecycle = True
    if not lifecycle:
        missing.append('VERSIONED_LISTING_PROOF_OR_EXPLICIT_PROVIDER_CORRECTION')
    if report['market'] == 'FUTURES' and not lifecycle:
        missing.append('ACTUAL_DATED_CONTRACT_AND_EXPIRY_PROOF_NOT_CONTINUOUS_ALIAS')
    route = 'LIFECYCLE_SOURCE_PROOF_REQUIRED'
    if 'pagination_anomaly' in kinds:
        for e in evidence:
            if e['kind'] == 'pagination_anomaly':
                require(e.get('request_binding') == report['binding']
                        and e.get('cursor_advanced') is False
                        and e.get('reason') in {'SOURCE_BOUNDARY_OVERLAP', 'SOURCE_CURSOR_NONPROGRESS',
                                                'SOURCE_DUPLICATE_TIMESTAMP', 'SOURCE_OUTSIDE_REQUEST'},
                        'QUARANTINE_REQUEST_BOUND_PAGINATION_WITNESS_REQUIRED')
        route = 'REQUEST_BOUND_PAGINATION_REVIEW_REQUIRED'
        missing.append('RECONCILE_REQUEST_CURSOR_AND_WHOLE_PENDING_SOURCE_PAGE')
    if 'source_bar_correction' in kinds:
        for e in evidence:
            if e['kind'] == 'source_bar_correction':
                require(e.get('supersedes_source_response_sha256') == report['source_response_sha256']
                        and e.get('whole_series_reconciliation') is True
                        and e.get('preserve_original_vintage') is True
                        and e.get('discard_conflicting_rows') is False,
                        'QUARANTINE_SOURCE_CORRECTION_NOT_ROW_DELETION')
        route = 'VERSIONED_SOURCE_CORRECTION_REVIEW_REQUIRED'
    elif not missing:
        route = 'VERSIONED_LIFECYCLE_RECOVERY_REVIEW_READY'
    return dict(symbol=report['symbol'], market=report['market'], binding=report['binding'],
        classification=report['classification'], route=route, missing_evidence=missing,
        evidence_sha256=sorted({e['source_sha256'] for e in evidence}),
        evidence_vintages=[{key: e.get(key) for key in ('kind', 'source_sha256',
            'observed_at_ms', 'published_at_ms', 'valid_from_ms', 'valid_to_ms')} for e in evidence],
        evidence_requires_independent_qualification=True,
        current_listed_ms_preserved=report['listed_ms'], current_expiry_preserved=True,
        whole_series_quarantine_preserved=True, cursor_advanced=False, accepted=False,
        raw_deleted=0, source_rows_discarded=0, source_rows_rewritten=0,
        historical_pit_proved=False, consumer_released=False,
        next_gate='SEPARATELY_SCOPED_VERSIONED_RECOVERY_THEN_FULL_ACCEPTANCE_NOT_PUBLICATION')


def plan_pending(evidence, raw, state, pending, *, proof=()):
    """Delegate actual pending-page integrity to the existing exact classifier."""
    return plan_resolution(audit_quarantine(evidence, raw, state, pending), proof)


def plan_retained70(audit_raw, probe_raw):
    """Consume only pinned 68KiB/20KiB metadata; no IO or new source requests."""
    for raw, pin in ((audit_raw, AUDIT_SHA256), (probe_raw, PROBE_SHA256)):
        require(isinstance(raw, bytes) and len(raw) <= 128 * 1024
                and hashlib.sha256(raw).hexdigest() == pin,
                'QUARANTINE_EXACT_RETAINED_REPORT_PIN')
    audit, probe = json.loads(audit_raw), json.loads(probe_raw)
    require(audit['status'] == 'ALL70_QUARANTINE_SOURCE_AND_CURSOR_INTEGRITY_PASS_NOT_ACCEPTANCE'
            and audit['accepted_series'] == 0 and audit['consumer_released'] is False
            and audit['historical_pit_proved'] is False and audit['cursor_advances'] == 0
            and probe['status'] == 'SOURCE_PROBE_CAPTURED_NOT_HISTORY_ACCEPTANCE'
            and probe['failure'] is None and probe['attempts'] == 24,
            'QUARANTINE_RETAINED_REPORT_DISPOSITION')
    reports = audit['reports']
    require(len(reports) == 70 and len({r['binding'] for r in reports}) == 70
            and Counter(r['market'] for r in reports) == {'SPOT': 66, 'FUTURES': 4},
            'QUARANTINE_EXACT_70_NATIVE_SERIES')
    plans = [plan_resolution(r) for r in reports]
    reproduced = Counter()
    for result in probe['results']:
        if result['request']['kind'] in {'spot_prelisting_daily', 'delivery_prelisting_daily'}:
            reproduced[result['request']['params']['instId']] += result['prelisting_rows']
    return dict(status='SOURCE_ONLY_RESOLUTION_PREPARED_ALL70_STILL_MASKED',
        audit_sha256=AUDIT_SHA256, probe_sha256=PROBE_SHA256,
        series_count=70, markets=dict(Counter(r['market'] for r in reports)),
        classes=dict(Counter(r['classification'] for r in reports)),
        source_rows=sum(r['rows'] for r in reports),
        conflicting_rows=sum(r['conflicting_rows'] for r in reports),
        listing_clusters=dict(Counter(str(r['listed_ms']) for r in reports)),
        reproduced_prelisting_rows=dict(sorted(reproduced.items())), plans=plans,
        accepted_series=0, whole_series_quarantine_preserved=True,
        source_recovery_authorized=False, historical_pit_proved=False,
        cursor_advances=0, network_requests=0, raw_deleted=0, consumer_released=False)
