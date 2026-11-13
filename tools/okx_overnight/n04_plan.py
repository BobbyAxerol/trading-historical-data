"""Pure packet-N04 windows, NOT a scheduler, grant, GET or publication.

Caller must verify N03, frozen frontiers/source pins and the shared daily/
growth ledger before work. Archive assignments must be durably recorded
BEFORE catalogue/transfer. A completed assignment does not permit a second
source day in the same UTC day. No current/max observed timestamp certifies
coverage; only an accepted complete-through frontier may enter this module.
"""
import hashlib

from collectors.okx.catalog import CATALOG_PATH,bucket_ms,validate_catalog_request
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.supplement_plan import SPOT,SWAPS

MINUTE=60000
DAY=86400000
OFFSET=8*60*MINUTE
REST_SCOPE=(tuple(('mark',identity) for identity in SWAPS)
    +tuple(('bars',identity) for identity in (*SPOT,*SWAPS))
    +(('index','ETH-USD'),)
    +tuple(('funding',identity) for identity in SWAPS)
    +(('borrow','ETH'),('borrow','USDT')))
ARCHIVE_SCOPE=(('1','SPOT','BETH-ETH'),('1','SPOT','ETH-USDT'),
    ('1','SWAP','ETH-USD'),('1','SWAP','ETH-USDT'),
    ('1','FUTURES','ETH-USD'),('1','OPTION','ETH-USD'),
    ('2','FUTURES','ETH-USD'),('2','OPTION','ETH-USD'))
RELEASE_DATASETS=('okx_nonbook_history_v1','okx_core_history_v1',
    'okx_rfq_public_executions_v1','okx_nitro_market_history_v1')


def group_id(group):
    require(type(group) is tuple and group in ARCHIVE_SCOPE,'N04_EXACT_EIGHT_NONBOOK_GROUPS')
    return ':'.join(group)


def policy():
    """Source-only descriptor; this is not proof of runtime commissioning."""
    return dict(schema='N04_ETH_INCREMENTAL_SCOPE_V1',rest_scope=REST_SCOPE,
        archive_scope=ARCHIVE_SCOPE,release_datasets=RELEASE_DATASETS,
        rest_max_span_ms=14*DAY,closed_minute_lag_ms=2*MINUTE,overlap_ms=5*MINUTE,
        archive_buckets_per_utc_day=1,archive_zone_offset_ms=OFFSET,
        rfq='RELEASED_ETH_PUBLIC_PACKAGES_NOT_PRIVATE_QUOTES',
        nitro='RELEASED_ETH_SPREADS_ONLY_NO_UNBOUNDED_DISCOVERY',
        orderbook_downloads=0,btc_only_expansion=False)


def policy_sha():return hashlib.sha256(encoded(policy())).hexdigest()


def rest_window(kind,identity,*,certified_end_ms,retention_start_ms,now_ms):
    """One bounded window from certified coverage, preserving a five-minute overlap.

    Minute series need actual minute coverage acceptance. Funding/borrow are
    event histories: silence is NOT a minute gap or an invented zero rate.
    RFQ/Nitro retain their independent published cursor/native capabilities;
    neither may be silently treated as these HistoryRequest candle series.
    """
    require((kind,identity) in REST_SCOPE,'N04_EXACT_ETH_REST_SCOPE')
    require(all(type(value) is int and value>=0 for value in
        (certified_end_ms,retention_start_ms,now_ms))
        and retention_start_ms<=certified_end_ms<=now_ms
        and retention_start_ms%MINUTE==certified_end_ms%MINUTE==0,'N04_CERTIFIED_FRONTIER_AND_CLOCK')
    eligible=max(0,now_ms-2*MINUTE)//MINUTE*MINUTE
    if eligible<=certified_end_ms:
        return dict(status='NO_CLOSED_NEW_WINDOW',request=None,consumer_released=False)
    start=max(retention_start_ms,certified_end_ms-5*MINUTE)
    end=min(eligible,start+14*DAY)
    request=HistoryRequest(kind,identity,start,end,'1m');request.params()
    return dict(status='PLANNED_NOT_EXECUTION_AUTHORITY',request=request.__dict__,
        continuity='EXACT_CLOSED_MINUTE_COVERAGE' if kind in {'bars','mark','index'} else 'EVENT_HISTORY_NOT_MINUTE_GRID',
        prior_certified_end_ms=certified_end_ms,remaining_new_ms=max(0,eligible-end),
        advance_only_after_accepted_snapshot=True,consumer_released=False,network_requests=0)


def archive_next(frontiers,*,now_ms,assignment=None):
    """Oldest pending closed UTC+8 bucket, at most ONE assignment per UTC day.

    frontiers is the exact8-group accepted end-exclusive event watermark map.
    assignment, if supplied, is the caller's immutable CURRENT UTC-day record
    {utc_day,bucket_ms}; it cannot be cleared after completion to get a second
    day. Old assignments remain evidence; caller selects the current day's
    assignment from its durable ledger, never an in-memory reset.
    """
    require(type(now_ms) is int and now_ms>=0 and type(frontiers) is dict
        and set(frontiers)=={group_id(group) for group in ARCHIVE_SCOPE},'N04_EXACT_ARCHIVE_FRONTIERS')
    require(all(type(value) is int and 0<=value<=now_ms and value%MINUTE==0
        for value in frontiers.values()),'N04_ACCEPTED_ARCHIVE_FRONTIERS_ONLY')
    utc_day=now_ms//DAY
    oldest=min(frontiers.values());candidate=(oldest+OFFSET)//DAY*DAY-OFFSET
    latest_closed_end=(now_ms+OFFSET)//DAY*DAY-OFFSET
    if assignment is not None:
        require(type(assignment) is dict and set(assignment)=={'utc_day','bucket_ms'}
            and type(assignment['utc_day']) is int and assignment['utc_day']==utc_day
            and type(assignment['bucket_ms']) is int and assignment['bucket_ms']>=0
            and (assignment['bucket_ms']+OFFSET)%DAY==0,'N04_IMMUTABLE_CURRENT_UTC_DAY_ASSIGNMENT')
        selected=assignment['bucket_ms'];end=selected+DAY
        require(all(selected<=value<=end for value in frontiers.values()),'N04_ASSIGNMENT_FRONTIER_DRIFT')
        if all(value==end for value in frontiers.values()):
            return dict(status='UTC_DAY_ARCHIVE_ASSIGNMENT_COMPLETE_NO_SECOND_DAY',tasks=[],
                assignment=dict(assignment),next_eligible_utc_ms=(utc_day+1)*DAY,network_requests=0)
        require(candidate==selected,'N04_ASSIGNMENT_CANNOT_SKIP_OLDEST_PENDING_BUCKET')
    else:selected=candidate;end=selected+DAY
    require(all(selected<=value<=end for value in frontiers.values()),'N04_GROUP_FRONTIERS_REQUIRE_RECONCILIATION')
    if end>latest_closed_end:
        return dict(status='SOURCE_DAY_NOT_CLOSED_PENDING_NOT_EOF',tasks=[],
            source_bucket_ms=selected,network_requests=0)
    tasks=[];catalogue={}
    for group in ARCHIVE_SCOPE:
        module,kind,scope=group;key=group_id(group);start=frontiers[key]
        if start==end:continue  # already accepted group, no re-fetch/conversion
        from datetime import datetime,timezone,timedelta
        day=datetime.fromtimestamp(selected/1000,timezone(timedelta(hours=8))).date().isoformat()
        params=dict(module=module,instType=kind,dateAggrType='daily',
            begin=bucket_ms(day,module),end=bucket_ms(day,module))
        params['instIdList' if kind=='SPOT' else 'instFamilyList']=scope
        validate_catalog_request(params)
        token=hashlib.sha256(encoded(params)).hexdigest()
        catalogue[token]=dict(path=CATALOG_PATH,params=params,download_allowed=False)
        tasks.append(dict(group_id=key,module=module,inst_type=kind,scope=scope,
            bucket_ms=selected,start_ms=start,end_ms=end,catalogue_sha256=token,
            source_url_must_come_from_exact_catalogue=True,reuse_captured_raw_after_hash=True))
    return dict(status='RESUME_SAME_ASSIGNMENT_NOT_NEW_DAY' if assignment else 'DURABLE_ASSIGNMENT_REQUIRED_BEFORE_GET',
        assignment=dict(utc_day=utc_day,bucket_ms=selected),tasks=tasks,catalogue=list(catalogue.values()),
        accepted_frontier_may_advance_only_after_all_groups=True,
        consumer_released=False,network_requests=0,raw_deleted=0)
