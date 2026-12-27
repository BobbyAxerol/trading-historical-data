"""Official listing schedules are research leads, not qualified evidence.

Pure additive annotations only: no IO, source recovery or evidence promotion.
The existing resolution planner owns validation and every quarantine mask.
An announcement's exact schedule does not establish historical native-ID/legal
identity, continuous validity, source-body integrity or historical knowledge.
"""
from .venue_quarantine_resolution import plan_resolution, plan_retained70

CONTRACT = 'hmd-okx-listing-research-candidates-v1'
KIND = 'listing_research_candidate'  # deliberately NOT a qualified planner kind
UNQUALIFIED_FIELDS = ('source_sha256', 'legal_scope', 'canonical_id',
    'observed_at_ms', 'published_at_ms', 'valid_from_ms', 'valid_to_ms', 'listed_ms')

# Times are the explicitly announced USDT SPOT schedules, not deposit times,
# current registry corrections or independently qualified lifecycle intervals.
_SCHEDULES = (
    ('AAVE-USDT', 'AAVE/USDT', 1603346400000, '2020-10-22',
     'https://www.okx.com/en-us/help/okx-completed-the-token-migration-from-lend-to-aave',
     'LEND_TO_AAVE_MIGRATION_DOES_NOT_AUTHORIZE_RELABEL_OR_RESCALE'),
    ('SOL-USDT', 'SOL/USDT', 1601460000000, '2020-09-29',
     'https://www.okx.com/en-us/help/solana-sol-now-available',
     'USDT_SCHEDULE_DIFFERS_FROM_LATER_BTC_ETH_PAIRS'),
    ('UNI-USDT', 'UNI/USDT', 1600309800000, '2020-09-17',
     'https://www.okx.com/en-us/help/uniswap-uni-now-available',
     'SPOT_ACTIVATION_IS_NOT_THE_DEPOSIT_TIMESTAMP'),
    ('BETH-USDT', 'BETH/USDT', 1608706800000, '2020-12-23',
     'https://www.okx.com/en-us/help/beth-now-available',
     'OKX_ISSUED_BEACON_ETH_NOT_ANOTHER_VENUES_BETH'),
)


def listing_candidates():
    """Return fresh incomplete records; never create planner-ready evidence.

    Calendar research/publication dates are not fabricated exact timestamps.
    native_id is the intended quarantine lookup target, not qualified proof
    that the slash-form article pair has an uninterrupted canonical identity.
    """
    return [dict(kind=KIND, venue='OKX', native_id=symbol, product='SPOT',
        announced_pair=pair, announced_listed_ms=stamp,
        article_published_on=published, research_observed_on='2026-11-14',
        source_url=url, caveat=caveat, evidence_qualified=False,
        unqualified_fields=list(UNQUALIFIED_FIELDS),
        **dict.fromkeys(UNQUALIFIED_FIELDS))
        for symbol, pair, stamp, published, url, caveat in _SCHEDULES]


def _annotate(plan):
    return dict(plan, listing_research_contract=CONTRACT,
        listing_research_candidates=[record for record in listing_candidates()
            if record['native_id'] == plan['symbol'] and record['product'] == plan['market']],
        qualified_evidence_added=0)


def plan_listing_research(report):
    """Delegate the unchanged no-evidence resolution plan, then attach leads."""
    return _annotate(plan_resolution(report))


def plan_retained_listing_research(audit_raw, probe_raw):
    """Reuse exact retained70 pins/classification; no file or payload access."""
    result = plan_retained70(audit_raw, probe_raw)
    return dict(result, listing_research_contract=CONTRACT, qualified_evidence_added=0,
        plans=[_annotate(plan) for plan in result['plans']])
