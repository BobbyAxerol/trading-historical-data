"""Bounded F3 metadata inventory, NOT physical/PIT/reader acceptance.

Keep retained70 masks and the two disjoint confirmed-index intervals explicit.
No provider, DB/payload scan, artifact build, user environment or publication.
Actual F3 must independently qualify its fixed reader and native/user gates.
"""
from collectors.okx.venue_bars import require
from collectors.okx.venue_listing_research import plan_retained_listing_research
from loaders.okx_selection import POLICY,IDENTITY_BASIS

MINUTE=60000
BOOK='30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84'
CORE='fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e'


def reference_support(core):
    """Declared exact grids only; even complete metadata is NOT payload proof."""
    require(core.get('status')=='PASS' and core.get('contract')=='hmd-okx-core-history-v1'
        and core.get('consumer_released') is True,
        'F3_ACCEPTED_REFERENCE_DESCRIPTOR_REQUIRED')
    require(core.get('reference_policy')==dict(instrument='ETH-USD',bar='1m',publication_lag_ms=0,
        availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION')
        and core.get('native_selection')==dict(policy=POLICY,identity_basis=IDENTITY_BASIS,
            historical_factor_vintages=False,book_snapshot_sha256=BOOK),'F3_EXACT_REFERENCE_POLICY_NOT_FACTOR_VINTAGES')
    series=core.get('series');require(isinstance(series,list) and 1<=len(series)<=64,'F3_BOUNDED_REFERENCE_SERIES')
    result=[]
    for entry in series:
        if entry.get('kind')!='index' or entry.get('identity')!='ETH-USD':continue
        require(entry.get('bar')=='1m' and entry.get('acquisition_status')=='REQUEST_BOUNDARY_REACHED'
            and entry.get('coverage_basis')=='EXACT_REQUESTED_WINDOW','F3_INDEX_REQUEST_BOUNDARY_NOT_PAGE_CAP')
        start,end,rows=(entry.get(k) for k in ('start_ms','end_ms','rows'))
        require(type(start) is type(end) is type(rows) is int and 0<=start<end
            and start%MINUTE==end%MINUTE==0 and rows==(end-start)//MINUTE
            and entry.get('first_event_ms')==start and entry.get('last_event_ms')==end-MINUTE,
            'F3_EXACT_DECLARED_REFERENCE_GRID')
        parts=entry.get('parts');require(isinstance(parts,list) and 0<len(parts)<=65536,'F3_BOUNDED_INDEX_PART_METADATA')
        cursor=start;total=0
        for part in sorted(parts,key=lambda value:value['min_ms']):
            n=part.get('rows');first,last=part.get('min_ms'),part.get('max_ms')
            require(type(n) is type(first) is type(last) is int and n>0
                and first==cursor and last==first+(n-1)*MINUTE,'F3_PART_METADATA_GAP_DUPLICATE_OR_ROW_DRIFT')
            cursor=last+MINUTE;total+=n
        require(cursor==end and total==rows,'F3_REFERENCE_PART_TOTAL_CONSERVATION')
        result.append(dict(bar_start_ms=start,bar_end_ms=end,rows=rows,parts=len(parts),
            asof_start_ms=start+MINUTE,asof_end_ms=end+MINUTE))
    result.sort(key=lambda value:value['bar_start_ms'])
    require(len(result)==2 and result[0]['bar_end_ms']<result[1]['bar_start_ms'],
        'F3_EXACT_TWO_DISJOINT_INTERVALS_NO_SYNTHETIC_BRIDGE')
    return dict(status='DECLARED_REFERENCE_INTERVALS_ONLY_NOT_PAYLOAD_OR_H07_ACCEPTANCE',intervals=result,
        unsupported_between_ms=[result[0]['asof_end_ms'],result[1]['asof_start_ms']],
        future_bootstrap_allowed=False,physical_payload_checked=False,consumer_released=False)


def retained_inventory(audit_raw,probe_raw,core):
    daily=plan_retained_listing_research(audit_raw,probe_raw)
    require(daily['series_count']==70 and daily['accepted_series']==0
        and daily['whole_series_quarantine_preserved'] is True,'F3_ALL70_RETAINED_WITHOUT_UNQUALIFIED_UNMASKING')
    return dict(status='F3_RETAINED_METADATA_DISPOSITION_NOT_STAGE_COMPLETION',
        daily_disposition='BLOCKED_RETAINED_INDEPENDENT_IDENTITY_LIFECYCLE_PROOF_MISSING',
        daily=daily,reference_support=reference_support(core),reference_snapshot_sha256=CORE,
        book_snapshot_sha256=BOOK,actual_native_policy_user_gates_passed=False,
        fixed_reader_artifact_required=True,worker_started=False,consumer_released=False,
        network_requests=0,raw_deleted=0)
