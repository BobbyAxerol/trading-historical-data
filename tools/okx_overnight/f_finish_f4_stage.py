"""Bounded F4 venue acquisition and exact projected-boundary reconciliation.

Reuse original journals/normalizers and the shared dual-metered wire. These
are private worker steps, not a launcher, coverage certificate or publisher.
Actual admission, profile, original page audit and public-reader verification
are still mandatory. Never invoke the withdrawn N204 entry point.
"""
import hashlib
import time

from collectors.okx.client import SourceError
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from collectors.okx.history_ingest import exclusive_file
from tools.okx_overnight.f_finish_f4_venue import Window
from tools.okx_overnight.f_finish_f4_pauses import Registry,venue_series
from tools.okx_overnight.n04_budget import SharedBackoff,identifier

ACQUISITION=frozenset(('source','source_sha256','ingested_at'))


class SeriesPaused(RuntimeError):pass


def _series(window):
    return encoded([window.frontier.kind,window.frontier.instrument.inst_id]).decode()


def _pause(journal,series,cycle,now,*,binding,pauses,key):
    with journal.db:
        journal.db.execute('INSERT OR IGNORE INTO f4_paused_series VALUES(?,?,?)',(series,cycle,now))
    original=journal.db.execute('SELECT cycle,observed_ms FROM f4_paused_series WHERE series=?',(series,)).fetchone()
    count=journal.db.execute('SELECT count(*) FROM revisions WHERE series=?',(series,)).fetchone()[0]
    require(count>0,'F4_PAUSE_ORIGINAL_PRIVATE_REVISION_EVIDENCE_MISSING')
    body=encoded(dict(schema='HMD_F4_ORIGINAL_PRIVATE_REVISION_STOP_V1',series=series,
        cycle=original[0],observed_ms=original[1],revision_rows=count,binding=binding,state=journal.state(binding),
        full_native_revision_and_public_audit_still_required=True))
    require(len(body)<=65536,'F4_PAUSE_BOUNDED_STOP_EVIDENCE')
    path=journal.root/('f4-revision-stop-'+hashlib.sha256(series.encode()).hexdigest()+'.json')
    if path.exists():
        require(path.resolve()==path and not path.is_symlink() and path.stat().st_size==len(body)
            and path.read_bytes()==body,'F4_PAUSE_ORIGINAL_STOP_EVIDENCE_CANNOT_CHANGE')
    else:exclusive_file(path,body)
    pauses.pause(key,cycle=original[0],evidence_sha256=hashlib.sha256(body).hexdigest(),
        reason='NATIVE_SOURCE_REVISION',observed_ms=original[1],now_ms=now)
    raise SeriesPaused('F4_NATIVE_SOURCE_REVISION_RETAINED_NO_AUTOMATIC_UNPAUSE')


def stage(journal,window,*,cycle,wire,pauses,deadline_ms,max_pages,guard,emit,now_ms,sleep=time.sleep):
    """Resume ONE frozen window before GET, preserving original observations.

    A window's cycle/page cap cannot be changed after a process restart. Exact
    received bytes enter the original raw->Parquet->FULL-sync cursor journal;
    a revision pauses the whole native series, including recovered revisions.
    A page-cap/empty/boundary result never advances the certified frontier.
    Known source errors defer; unknown response reservations stop, not retry.
    """
    require(type(window) is Window,'F4_STAGE_FROZEN_WINDOW');request=window.request()
    identifier(cycle)
    require(wire.cycle==cycle and window in wire.venue_windows
        and journal.REQUEST_TYPE is type(request) and type(pauses) is Registry
        and pauses.db is wire.ledger.db and wire.pauses is pauses,
        'F4_STAGE_EXACT_WIRE_JOURNAL_AND_SHARED_PAUSE_PROFILE')
    require(type(max_pages) is int and 1<=max_pages<=3 and type(deadline_ms) is int
        and now_ms()<deadline_ms,'F4_STAGE_FINITE_ORIGINAL_DEADLINE_AND_PAGE_CAP')
    require(all(callable(fn) for fn in (guard,emit,now_ms,sleep)),'F4_STAGE_EXPLICIT_GUARDS')
    guard();key=venue_series(window);pauses.assert_open(key,now_ms=now_ms())
    binding=journal.window(request);series=_series(window)
    with journal.db:
        journal.db.execute('CREATE TABLE IF NOT EXISTS f4_window_cycles('
            'binding TEXT PRIMARY KEY,cycle TEXT,deadline INTEGER,max_pages INTEGER)')
        journal.db.execute('CREATE TABLE IF NOT EXISTS f4_paused_series('
            'series TEXT PRIMARY KEY,cycle TEXT,observed_ms INTEGER)')
        journal.db.execute('INSERT OR IGNORE INTO f4_window_cycles VALUES(?,?,?,?)',
            (binding,cycle,deadline_ms,max_pages))
    original=journal.db.execute('SELECT cycle,deadline,max_pages FROM f4_window_cycles WHERE binding=?',
        (binding,)).fetchone()
    require(tuple(original)==(cycle,deadline_ms,max_pages),'F4_STAGE_ORIGINAL_CYCLE_CLOCK_CAP_NOT_RESET')
    if journal.db.execute('SELECT 1 FROM f4_paused_series WHERE series=?',(series,)).fetchone():
        _pause(journal,series,cycle,now_ms(),binding=binding,pauses=pauses,key=key)

    def observe(status,**extra):
        guard();require(now_ms()<deadline_ms,'F4_STAGE_ORIGINAL_DEADLINE')
        revisions=journal.db.execute('SELECT count(*) FROM revisions WHERE series=?',(series,)).fetchone()[0]
        if revisions:_pause(journal,series,cycle,now_ms(),binding=binding,pauses=pauses,key=key)
        state=journal.state(binding)
        result=dict(status=status,binding=binding,cycle=cycle,state=state,
            heartbeat_ms=now_ms(),source_empty_is_eof=False,source_page_audit_required=True,
            canonical_overlap_comparison_required=True,public_frontier_advanced=False,
            consumer_released=False,raw_deleted=0,**extra)
        emit(result);return result

    # Check earlier and recovered revisions BEFORE any additional transport.
    observe('F4_PRIVATE_WINDOW_ADMITTED_NOT_DATA_ACCEPTANCE')
    if journal.pending_path(binding).exists():
        journal.recover(binding);observe('F4_ORIGINAL_PENDING_PAGE_RECOVERED_BEFORE_GET')
    while True:
        guard();require(now_ms()<deadline_ms,'F4_STAGE_ORIGINAL_DEADLINE')
        pauses.assert_open(key,now_ms=now_ms())
        params=journal.next_params(binding)
        if params is None:
            state=journal.state(binding)
            return observe('F4_PRIVATE_BOUNDARY_REQUIRES_FULL_AUDIT' if state['status']=='REQUEST_BOUNDARY_REACHED'
                else 'F4_SOURCE_EMPTY_UNRESOLVED_NOT_EOF')
        if journal.state(binding)['pages']>=max_pages:
            return observe('F4_PAGE_CAP_RETAINED_NOT_EOF')
        wire._validate(request.path,params)
        # Already durable responses need no pacing/new admission. This lookup
        # also refuses a previous UNKNOWN rather than replacing it with GET.
        try:
            value=wire.retained(request.path,params)
            if value is None:
                last=wire.ledger.db.execute('SELECT last_get_ms FROM meta WHERE id=1').fetchone()[0]
                delay=max(0,last+1010-now_ms())
                require(delay<=1010 and now_ms()+delay<deadline_ms,'F4_STAGE_BOUNDED_PACING_DEADLINE')
                if delay:sleep(delay/1000)
                guard();require(now_ms()<deadline_ms,'F4_STAGE_ORIGINAL_DEADLINE')
                value=wire.get(request.path,params)
        except Exception as exc:
            pending=wire.ledger.db.execute("SELECT count(*) FROM reservations WHERE kind='get' AND state='PENDING'").fetchone()[0]
            require(pending==0,'F4_UNKNOWN_WIRE_RETAINED_STOP_NO_FORWARD_IO')
            if isinstance(exc,SharedBackoff):
                return observe('F4_SHARED_BACKOFF_DEFERRED_NO_GET',retry_at_ms=exc.until_ms)
            if isinstance(exc,SourceError) and exc.retryable:
                # The wire has already persisted the actual cooldown before
                # settling this known response; do not rearm it as now+delay.
                retry=wire.ledger.db.execute('SELECT coalesce(max(until_ms),0) FROM network_backoff').fetchone()[0]
                return observe('F4_KNOWN_CHARGED_SOURCE_ERROR_DEFERRED',retry_at_ms=retry)
            raise
        guard();require(now_ms()<deadline_ms,'F4_STAGE_ORIGINAL_DEADLINE')
        journal.ingest(binding,value['raw'],observed_ms=value['receipt']['observed_at_ms'])
        observe('F4_ORIGINAL_RESPONSE_JOURNALED_NOT_COVERAGE_ACCEPTANCE')


def reconcile_projected(window,candidate,public,*,validate,guard):
    """One <=300-row canonical window vs ALL certified public overlap rows.

    Caller MUST use the existing native bar/metrics projection and validators,
    after original full page/current reconciliation. All economic, native-unit,
    definition, quality and causal fields must match; only three acquisition
    fields may change and both lineages remain in the returned digest. A caller
    cannot use missing old rows, floats, gaps or an identity change as a repair.
    No IO/native imports/frontier commit or certificate authentication here.
    """
    require(type(window) is Window and callable(validate) and callable(guard),
        'F4_BOUNDARY_FROZEN_WINDOW_AND_EXPLICIT_VALIDATION')
    step=window.frontier.validate();window.request()
    from collectors.okx.venue_canonical_writer import canonical_encoded
    def collect(rows,start,end):
        output={};used=0;previous=None
        for row in rows:
            guard();require(type(row) is dict and len(output)<300,'F4_BOUNDARY_BOUNDED_ROWS')
            validate(row);raw=canonical_encoded(row);used+=len(raw)
            require(used<=8*1024**2 and ACQUISITION<=set(row),'F4_BOUNDARY_EXACT_BYTES_AND_PROVENANCE')
            stamp=row.get('time');inst=window.frontier.instrument
            require(type(stamp) is int and start<=stamp<end and stamp%step==0
                and (previous is None or previous<stamp) and stamp not in output and row.get('symbol')==inst.inst_id
                and row.get('venue')=='OKX' and row.get('market')==inst.inst_type
                and row.get('base_currency')==inst.base and row.get('quote_currency')==inst.quote
                and row.get('expiry_ms')==inst.expiry_ms,'F4_BOUNDARY_EXACT_UNIQUE_NATIVE_PRODUCT_GRID')
            output[stamp]=row;previous=stamp
        require(set(output)==set(range(start,end,step)),'F4_BOUNDARY_ALL_GRID_ROWS_REQUIRED_NOT_MAX_TIMESTAMP')
        return output
    incoming=collect(candidate,window.start_ms,window.end_ms)
    previous=collect(public,window.start_ms,window.frontier.certified_end_ms)
    require(previous,'F4_BOUNDARY_NONEMPTY_CERTIFIED_OVERLAP_REQUIRED')
    evidence=hashlib.sha256()
    for stamp,old in sorted(previous.items()):
        new=incoming[stamp]
        require(set(new)==set(old) and all(new[key]==old[key] for key in set(old)-ACQUISITION),
            'F4_BOUNDARY_SOURCE_ECONOMIC_CAUSAL_OR_QUALITY_REVISION')
        record=dict(time=stamp,old={key:old[key] for key in sorted(ACQUISITION)},
            new={key:new[key] for key in sorted(ACQUISITION)})
        raw=encoded(record);evidence.update(len(raw).to_bytes(8,'big'));evidence.update(raw)
    return dict(status='F4_PRIVATE_EXACT_PROJECTED_OVERLAP_NOT_RELEASE',rows=len(incoming),
        overlap_rows=len(previous),new_rows=len(incoming)-len(previous),
        overlap_acquisition_sha256=evidence.hexdigest(),
        snapshot_sha256=window.frontier.snapshot_sha256,
        coverage_certificate_sha256=window.frontier.certificate_sha256,
        original_source_audit_required=True,physical_public_reader_check_required=True,
        accepted_frontier_advanced=False,consumer_released=False)
