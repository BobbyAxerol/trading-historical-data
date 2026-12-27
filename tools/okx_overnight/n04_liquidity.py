"""Bounded N04 offline drain/revision checks for the stopped liquidity store.

No old Client/HTTP launcher, authority renewal, publication, deletion or daemon.
Actual N03/old-container terminal/source pins and phase/daily guards are the
caller's prerequisites. A metadata proof alone is not source/data acceptance.
"""
import hashlib

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.liquidity_pilot.liquidity import Store
from tools.okx_overnight.n04_budget import identifier


class IncrementalLiquidityStore(Store):
    """Reuse numeric/raw/commit machinery; legacy network grants are unusable."""
    def reserve_request(self,*args,**kwargs):require(False,'N04_LEGACY_LIQUIDITY_GET_BUDGET_DISABLED')
    def charge(self,*args,**kwargs):require(False,'N04_USE_SHARED_DAILY_NETWORK_LEDGER_ONLY')
    def settle_request(self,*args,**kwargs):require(False,'N04_USE_FSYNCED_SHARED_WIRE_SETTLEMENT_ONLY')


def watermarks(store):
    """Caller holds its stopped-store lease/fixed transaction; bounded metadata."""
    with store.lock:
        packet=store.get('packet_identity');identifier(packet)
        records=store.db.execute('SELECT coalesce(max(id),0),count(*),'
            'coalesce(sum(part IS NULL),0) FROM records').fetchone()
        requests=store.db.execute('SELECT count(*),coalesce(sum(reserved),0),coalesce(sum(actual),0) FROM requests').fetchone()
        raw=store.db.execute('SELECT coalesce(max(id),0),count(*),coalesce(sum(bytes),0) FROM raw').fetchone()
        legacy={key:store.get(key) for key in ('started','network_charged','last_request','ws_connections')}
    require(all(type(value) is int and value>=0 for value in (*records,*requests,*raw)),
        'N04_EXACT_FROZEN_LIQUIDITY_WATERMARKS')
    return dict(packet_identity=packet,records_max_id=records[0],records_count=records[1],
        pending_rows=records[2],requests=list(requests),raw=list(raw),legacy_counters=legacy)


def drain_pending(store,*,frozen,guard,compact,max_pending=217):
    """Only the already approved fixed stopped pilot watermark, no new rows.

    compact is the EXISTING liquidity_parquet.compact_once from the pinned
    worker bundle, not an old collector/launcher. Injection supports tiny
    orchestration fixtures; real typed readback remains mandatory at runtime.
    """
    guard();require(type(max_pending) is int and 0<=max_pending<=217
        and watermarks(store)==frozen and frozen['pending_rows']<=max_pending,
        'N04_RECHECK_EXACT_STOPPED_PENDING217_NOT_NEW_CAPTURE')
    maximum=frozen['records_max_id'];previous=frozen['pending_rows'];calls=0
    unchanged={key:value for key,value in frozen.items() if key!='pending_rows'}
    while previous:
        guard();require(calls<max_pending,'N04_BOUNDED_PENDING_DRAIN_NO_BUSY_LOOP')
        done=compact(store,guard,force=True,through_id=maximum);calls+=1
        current=watermarks(store)
        require({key:value for key,value in current.items() if key!='pending_rows'}==unchanged,
            'N04_NO_OLD_QUOTA_RESET_NETWORK_RAW_OR_RECORD_INSERT_DURING_DRAIN')
        require(done is True and 0<=current['pending_rows']<previous,
            'N04_PENDING_DRAIN_MUST_MAKE_PROGRESS_NOT_EOF')
        previous=current['pending_rows']
    guard()
    return dict(status='PRIVATE_FIXED_WATERMARK_MATERIALIZED_REQUIRES_SOURCE_AUDIT',
        packet_identity=frozen['packet_identity'],through_id=maximum,rows_materialized=frozen['pending_rows'],
        compact_calls=calls,frozen_metadata_sha256=hashlib.sha256(encoded(frozen)).hexdigest(),
        old_capture_counters_unchanged=True,new_provider_requests=0,
        consumer_released=False,raw_deleted=0,source_audit_still_required=True)


def revision_keys(store,*,through_id,after_id=0,limit=64):
    """Bounded revision quarantine proposals, never last-write-wins selection."""
    require(all(type(value) is int and value>=0 for value in (through_id,after_id))
        and after_id<=through_id and type(limit) is int and 1<=limit<=256,
        'N04_FIXED_REVISION_SCAN_BOUNDS')
    # Every revision of a touched logical key is checked, including a prior
    # public row below after_id. Different observation/raw page does not create
    # a financial revision: Store.commit already excludes provenance fields.
    query='''SELECT r.dataset,r.instrument,r.record_key,count(DISTINCT r.revision)
        FROM records r JOIN (
          SELECT DISTINCT dataset,record_key FROM records WHERE id>? AND id<=?
        ) touched ON touched.dataset=r.dataset AND touched.record_key=r.record_key
        WHERE r.id<=? GROUP BY r.dataset,r.instrument,r.record_key
        HAVING count(DISTINCT r.revision)>1 ORDER BY r.dataset,r.instrument,r.record_key LIMIT ?'''
    rows=store.db.execute(query,(after_id,through_id,through_id,limit+1)).fetchall()
    require(len(rows)<=limit,'N04_REVISION_QUARANTINE_REPORT_CAP_STOP')
    return [dict(dataset=dataset,instrument=instrument,record_key_sha256=hashlib.sha256(key.encode()).hexdigest(),
        variants=count,action='PAUSE_SERIES_NO_AUTOMATIC_PUBLICATION') for dataset,instrument,key,count in rows]
