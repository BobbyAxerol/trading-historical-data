"""One ORIGINAL audited venue group -> exact existing canonical projection.

A metrics group is ALL four native features at the SAME snapshot/range. A
single-feature outer join must never overwrite the other public features or
appear as a revision of them. Reuse original source/native/wire auditors and
projection/validators; no capture/GET, public reader, writer, grant or release.
Actual accepted frontiers/profile/public overlap/terminal/users remain owed.
"""
from dataclasses import asdict
import hashlib

from collectors.okx.venue_bars import RATIO_FIELDS,require
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_canonical_writer import canonical_encoded
from tools.okx_overnight import f_finish_f4_acceptance as acceptance
from tools.okx_overnight import night_n2_release_data as projection
from tools.okx_overnight.f_finish_f4_venue import DATASETS,Window

MIB=1024**2
METRIC_KINDS=('open_interest',*RATIO_FIELDS)
METRIC_FIELDS=('sum_open_interest','sum_open_interest_value','open_interest_contracts',*RATIO_FIELDS.values())


def group(windows):
    """Pure frozen shape validation, never authenticates supplied frontiers."""
    require(type(windows) is tuple and 1<=len(windows)<=4
        and all(type(window) is Window for window in windows),'F4_GROUP_EXACT_BOUNDED_FROZEN_WINDOWS')
    for window in windows:window.request()
    first=windows[0];kinds=tuple(w.frontier.kind for w in windows)
    bars=kinds in {('minute',),('daily',)}
    require(bars or kinds==METRIC_KINDS,'F4_GROUP_BARS_SINGLE_OR_ALL_FOUR_NATIVE_METRICS_IN_ORDER')
    dimensions=lambda w:(w.frontier.instrument,w.frontier.covered_from_ms,w.frontier.certified_end_ms,
        w.frontier.snapshot_sha256,w.start_ms,w.end_ms,w.bootstrap)
    require(all(dimensions(window)==dimensions(first) for window in windows),
        'F4_GROUP_SAME_NATIVE_ID_LIFECYCLE_SNAPSHOT_AND_CERTIFIED_GRID')
    documents=[window.document() for window in windows]
    return dict(dataset_id=DATASETS[kinds[0]],kind='bars' if bars else 'metrics',
        amount_scale=18 if kinds==('daily',) else 24,windows=documents,
        group_sha256=hashlib.sha256(encoded(documents)).hexdigest(),
        supplied_certificates_still_require_actual_authentication=True)


def audit_project(journals,windows,*,wire,cycle,deadline_ms,max_pages,guard,charge):
    """Full native/raw/current/grid/wire join for every feature BEFORE joining.

    ONE private original journal per window. Calls the source module's actual
    auditor, never a caller-supplied green validation callback. The bounded
    result is still private; it cannot advance a frontier or settle a worker.
    """
    shape=group(windows)
    require(type(journals) is tuple and len(journals)==len(windows)
        and callable(guard) and callable(charge),'F4_GROUP_ONE_ORIGINAL_JOURNAL_PER_WINDOW_AND_METERS')
    guard();native=[];reports=[];weight=0
    for journal,window in zip(journals,windows):
        value=acceptance.audit_venue(journal,window,cycle=cycle,deadline_ms=deadline_ms,
            max_pages=max_pages,guard=guard,charge=charge,wire=wire)
        report=value['report'];binding=hashlib.sha256(encoded(asdict(window.request()))).hexdigest()
        require(report.get('status')=='F4_PRIVATE_ORIGINAL_NATIVE_RAW_CURRENT_GRID_PASS_NOT_RELEASE'
            and report.get('binding')==binding and report.get('original_native_value_audit_required') is False
            and report.get('actual_wire_receipt_join_required') is False
            and report.get('consumer_released') is report.get('accepted_frontier_advanced') is False
            and report.get('original_native_value_audit',{}).get('status')=='PRIVATE_PAGE_SOURCE_EXACT_AUDIT_PASS'
            and report.get('wire_journal',{}).get('binding')==binding,
            'F4_GROUP_ORIGINAL_NATIVE_AND_DUAL_WIRE_AUDIT_REQUIRED_FOR_EVERY_FEATURE')
        rows=value['rows'];step=window.frontier.validate()
        require(type(rows) is list and 0<len(rows)<=300
            and [row.get('time') for row in rows]==list(range(window.start_ms,window.end_ms,step))
            and all(row.get('series_kind')==window.frontier.kind
                and row.get('symbol')==window.frontier.instrument.inst_id for row in rows),
            'F4_GROUP_FULL_NATIVE_FEATURE_GRID_AND_IDENTITY')
        weight+=sum(len(encoded(row)) for row in rows)
        require(weight<=16*MIB,'F4_GROUP_BOUNDED_ALL_FEATURE_NATIVE_BUFFER')
        native.extend(rows);reports.append(report);guard()
    if shape['kind']=='bars':rows=[projection.bar_projection(row) for row in native];lineage=[]
    else:rows,lineage=projection.metrics_projection(native)
    first=windows[0];expected=list(range(first.start_ms,first.end_ms,first.frontier.validate()))
    require([row.get('time') for row in rows]==expected
        and sum(len(canonical_encoded(row)) for row in rows)<=8*MIB,
        'F4_GROUP_BOUNDED_FULL_CANONICAL_GRID_NO_FILL_OR_DUPLICATE')
    fields=set(projection.fields(shape['kind'],shape['amount_scale']))
    for row in rows:
        guard();require(set(row)==fields,'F4_GROUP_EXACT_EXISTING_PUBLIC_SCHEMA_FIELDS')
        projection.validate_row(row,shape['kind'])
        if shape['kind']=='metrics':
            require(all(row[name] is not None for name in METRIC_FIELDS)
                and row['sum_taker_long_short_vol_ratio'] is None,
                'F4_GROUP_ALL_SUPPORTED_NATIVE_FEATURES_NO_UNQUALIFIED_TAKER')
    if shape['kind']=='metrics':
        require(len(lineage)==len(rows) and len(encoded(lineage))<=4*MIB,
            'F4_GROUP_BOUNDED_ONE_FULL_FEATURE_LINEAGE_PER_CANONICAL_ROW')
        for row,record in zip(rows,lineage):
            original=record['lineage']
            require(record['sha256']==row['source_sha256']==hashlib.sha256(encoded(original)).hexdigest()
                and (original['time'],original['symbol'])==(row['time'],row['symbol'])
                and set(original['feature_sources'])==set(METRIC_FIELDS)
                and all(original['metric_availability'][name]=='PRESENT_NATIVE_OKX' for name in METRIC_FIELDS)
                and original['metric_availability']['sum_taker_long_short_vol_ratio']
                    =='UNAVAILABLE_IN_QUALIFIED_PER_INSTRUMENT_SOURCES',
                'F4_GROUP_EXACT_NATIVE_FEATURE_LINEAGE_AND_UNAVAILABLE_MASK')
    guard()
    return dict(rows=rows,feature_provenance=lineage,source_reports=reports,
        report=dict(status='F4_PRIVATE_ALL_FEATURES_AUDITED_PROJECTED_NOT_RELEASE',group=shape,
            native_rows=len(native),canonical_rows=len(rows),native_buffer_bytes=weight,
            full_source_and_wire_audits_performed=True,actual_terminal_required=True,
            authenticated_public_overlap_required=True,accepted_frontier_advanced=False,
            consumer_released=False,updater_commissioned=False))


def capture_audit_project(journals,windows,*,wire,cycle,deadline_ms,max_pages,guard,charge,emit,now_ms,sleep):
    """Finite private acquire/resume -> original full audits -> canonical rows.

    All four metric stop states are checked BEFORE any feature's forward IO.
    Each exact original journal retains the SAME cycle/deadline/page cap and
    uses original fsynced responses/observations on resume. One incomplete
    feature defers the whole joined group; no partial canonical overwrite.
    Caller still owes original Session/profile/plan/public/terminal admission.
    """
    from collectors.okx.venue_daily_v2 import VenueJournalDailyV2
    from collectors.okx.venue_journal import VenueJournal
    from collectors.okx.venue_native_rest import NativeMinuteJournal
    from tools.okx_overnight.f_finish_f4_venue import VenueWire
    from tools.okx_overnight.f_finish_f4_provenance import wire_identity
    from tools.okx_overnight.f_finish_f4_pauses import Registry,venue_series
    from tools.okx_overnight import f_finish_f4_stage as staging
    shape=group(windows)
    require(type(journals) is tuple and len(journals)==len(windows)
        and type(wire) is VenueWire
        and type(wire.pauses) is Registry and wire.pauses.db is wire.ledger.db
        and wire.cycle==cycle and all(window in wire.venue_windows for window in windows)
        and all(callable(fn) for fn in (guard,charge,emit,now_ms,sleep)),
        'F4_GROUP_EXACT_DUAL_WIRE_SHARED_PAUSE_AND_ACCOUNTED_FROZEN_PLAN')
    wire_identity(wire,cycle=cycle)
    guard();roots=[]
    for journal,window in zip(journals,windows):
        cls=NativeMinuteJournal if window.frontier.kind=='minute' else VenueJournalDailyV2 if window.frontier.kind=='daily' else VenueJournal
        require(type(journal) is cls and not journal.lock.closed and not journal.db.in_transaction
            and journal.root.is_absolute() and journal.root.resolve()==journal.root
            and journal.root!=wire.root.parent and wire.root.parent in journal.root.parents,
            'F4_GROUP_ORIGINAL_OWN_PHASE_JOURNALS_BEFORE_ANY_ACQUISITION')
        roots.append(journal.root)
        wire.pauses.assert_open(venue_series(window),now_ms=now_ms())
    require(len(set(roots))==len(roots),'F4_GROUP_DISTINCT_SINGLE_WINDOW_JOURNAL_ROOTS')
    capture=[]
    for journal,window in zip(journals,windows):
        value=staging.stage(journal,window,cycle=cycle,wire=wire,pauses=wire.pauses,
            deadline_ms=deadline_ms,max_pages=max_pages,guard=guard,emit=emit,now_ms=now_ms,sleep=sleep)
        capture.append(value)
        if value['status']!='F4_PRIVATE_BOUNDARY_REQUIRES_FULL_AUDIT':
            require(value['status'] in {'F4_SOURCE_EMPTY_UNRESOLVED_NOT_EOF','F4_PAGE_CAP_RETAINED_NOT_EOF',
                'F4_SHARED_BACKOFF_DEFERRED_NO_GET','F4_KNOWN_CHARGED_SOURCE_ERROR_DEFERRED'},
                'F4_GROUP_NO_UNCLASSIFIED_SUCCESS_OR_AUTOMATIC_RETRY')
            return dict(rows=None,source_capture=capture,report=dict(
                status='F4_PRIVATE_INCOMPLETE_GROUP_RETAINED_NO_CANONICAL',group=shape,
                incomplete_kind=window.frontier.kind,source_empty_is_eof=False,
                accepted_frontier_advanced=False,consumer_released=False,updater_commissioned=False))
    value=audit_project(journals,windows,wire=wire,cycle=cycle,deadline_ms=deadline_ms,
        max_pages=max_pages,guard=guard,charge=charge)
    value['source_capture']=capture;return value
