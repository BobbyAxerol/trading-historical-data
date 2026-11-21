"""Original source/public overlap -> one typed tail -> private index append.

No GET, grant, release, frontier or daemon. Intended AFTER original bounded
capture, inside admitted Session. Original classes/functions perform physical
native/wire/current/public checks; schema/value failures are never repairs.
"""
import hashlib
from pathlib import Path

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import require
from collectors.okx.venue_canonical_union import ACQUISITION
from collectors.okx.venue_canonical_writer import canonical_encoded
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_venue_group as grouped
from tools.okx_overnight import f_finish_f4_public as published
from tools.okx_overnight import f_finish_f4_canonical as canonical
from tools.okx_overnight.f_finish_f4_index import TailIndex,hash_file
from tools.okx_overnight.f_finish_f4_provenance import wire_identity,check_attempt
from tools.okx_overnight.f_finish_f4_pauses import Registry,venue_series
from tools.okx_overnight.f_finish_f4_stage import reconcile_projected
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_wire import exclusive
from tools.okx_overnight.night_n2_release_data import validate_row

REVISION='F4_BOUNDARY_SOURCE_ECONOMIC_CAUSAL_OR_QUALITY_REVISION'
MIB=1024**2


def _wire(wire,windows,cycle):
    require(type(wire) is VenueWire
        and type(wire.pauses) is Registry and wire.pauses.db is wire.ledger.db
        and wire.cycle==cycle and all(window in wire.venue_windows for window in windows),
        'F4_CANDIDATE_ORIGINAL_DUAL_WIRE_SHARED_PAUSES_AND_FROZEN_GROUP')
    wire_identity(wire,cycle=cycle)


def _revision(wire,windows,current,public,*,cycle,guard,charge):
    """Called ONLY for exact comparison failure AFTER original full audits.

    Economic differences, whole typed old/new row hashes and original source
    receipts address reconstructible retained evidence. Atomic inline commit
    covers ALL group feature stops, with original observation clocks. No
    filesystem/DB gap, new detection clock, response retry or evidence reset.
    """
    shape=grouped.group(windows);rows={r['time']:r for r in current['rows']};changes=[]
    for old in public['rows']:
        new=rows[old['time']];fields=sorted(k for k in set(old)-ACQUISITION if old[k]!=new[k])
        if fields:changes.append(dict(time=old['time'],fields=fields,
            old_typed_row_sha256=hashlib.sha256(canonical_encoded(old)).hexdigest(),
            new_typed_row_sha256=hashlib.sha256(canonical_encoded(new)).hexdigest()))
    require(0<len(changes)<=5,'F4_CANDIDATE_EXACT_CHANGED_PUBLIC_TAIL_ROWS')
    original=[];observations=[]
    require(len(current['source_reports'])==len(windows),'F4_CANDIDATE_EVERY_ORIGINAL_NATIVE_REPORT')
    for window,report in zip(windows,current['source_reports']):
        joined=report.get('wire_journal',{})
        attempts=joined.get('attempts')
        require(report.get('original_native_value_audit_required') is False
            and report.get('actual_wire_receipt_join_required') is False
            and type(attempts) is list and 1<=len(attempts)<=3,
            'F4_CANDIDATE_ORIGINAL_AUDITED_WIRE_OBSERVATIONS_BEFORE_REVISION_STOP')
        for attempt in attempts:
            require(attempt.get('cycle')==cycle and type(attempt.get('received_ms')) is int
                and attempt['received_ms']>0 and attempt.get('original_shared_state')=='SETTLED',
                'F4_CANDIDATE_ORIGINAL_DUAL_DEBITED_RECEIPT_CLOCKS')
            check_attempt(wire,attempt)
            observations.append(attempt['received_ms'])
        original.append(dict(kind=window.frontier.kind,original_source_audit_sha256=hashlib.sha256(encoded(report)).hexdigest(),
            wire_journal=joined))
    body=encoded(dict(schema='HMD_F4_ORIGINAL_PUBLIC_OVERLAP_REVISION_STOP_V1',cycle=cycle,
        group_sha256=shape['group_sha256'],public_certificates_sha256=hashlib.sha256(encoded(public['certificates'])).hexdigest(),
        original_public_physical_sha256=hashlib.sha256(encoded(public['physical'])).hexdigest(),
        changes=changes,original_sources=original,not_an_exchange_repair=True))
    guard();charge('output_bytes',len(body)*len(windows))
    return wire.pauses.pause_evidence(tuple(venue_series(w) for w in windows),cycle=cycle,evidence=body,
        observed_ms=max(observations),now_ms=wire.clock_ms())


def reconcile(current,public,windows,*,wire,cycle,guard,charge):
    """No IO authority from dictionaries; prepare() obtains ORIGINAL audits."""
    shape=grouped.group(windows);_wire(wire,windows,cycle);guard()
    require(current.get('report',{}).get('status')=='F4_PRIVATE_ALL_FEATURES_AUDITED_PROJECTED_NOT_RELEASE'
        and current['report'].get('group')==shape and current['report'].get('full_source_and_wire_audits_performed') is True
        and public.get('report',{}).get('status')=='F4_ORIGINAL_PUBLIC_SDK_FROZEN_OVERLAP_NOT_CANDIDATE_ACCEPTANCE'
        and public['report'].get('group_sha256')==shape['group_sha256']
        and public['report'].get('snapshot_sha256')==windows[0].frontier.snapshot_sha256,
        'F4_CANDIDATE_ORIGINAL_SOURCE_AND_FROZEN_PUBLIC_AUDIT_CONTEXT')
    try:
        return reconcile_projected(windows[0],current['rows'],public['rows'],
            validate=lambda row:validate_row(row,shape['kind']),guard=guard)
    except QualificationError as failure:
        if str(failure)!=REVISION:raise  # missing/changed pins/invalid source is NOT manufactured revision
        _revision(wire,windows,current,public,cycle=cycle,guard=guard,charge=charge)
        raise


def prepare(candidate,journals,windows,*,storage,manifest_sha256,wire,cycle,deadline_ms,max_pages,guard,charge,
            read_context=None):
    """Original full audits -> immutable old-preserving PRIVATE candidate.

    No instance green auditor/page/writer callback is accepted. Caller still
    owes qualified Session/scope/admission, stopped writer/container outcome,
    complete group reconciliation, whole fit, both real users and atomic CAS.
    No output here represents a successful work/GET settlement or publication.
    """
    shape=grouped.group(windows);_wire(wire,windows,cycle)
    require(type(candidate) is TailIndex and candidate.db is not None and not candidate.closed
        and candidate.dataset_id==shape['dataset_id']
        and candidate.snapshot==windows[0].frontier.snapshot_sha256
        and candidate.storage==Path(storage) and candidate.root!=wire.root.parent
        and wire.root.parent in candidate.root.parents and callable(guard) and callable(charge),
        'F4_CANDIDATE_OWN_PHASE_PRIVATE_INDEX_AND_ORIGINAL_CALLBACKS')
    guard()
    for window in windows:wire.pauses.assert_open(venue_series(window),now_ms=wire.clock_ms())
    current=grouped.audit_project(journals,windows,wire=wire,cycle=cycle,deadline_ms=deadline_ms,
        max_pages=max_pages,guard=guard,charge=charge)
    options={} if read_context is None else dict(context=read_context)
    if windows[0].bootstrap is None:
        public=published.overlap(storage,windows,manifest_sha256=manifest_sha256,guard=guard,charge=charge,**options)
        comparison=reconcile(current,public,windows,wire=wire,cycle=cycle,guard=guard,charge=charge)
    else:
        public,comparison=_bootstrap_proof(current,windows,storage=storage,
            manifest_sha256=manifest_sha256,wire=wire,cycle=cycle,guard=guard,charge=charge,options=options)
    require(public['certificates'][0]['index']==candidate.old_index,'F4_CANDIDATE_EXACT_PRIOR_INDEX_NOT_LATEST')
    fresh=[row for row in current['rows'] if row['time']>=windows[0].new_start_ms]
    if not fresh:return dict(status='F4_PRIVATE_VERIFIED_OVERLAP_NO_NEW_TAIL_NOT_RELEASE',consumer_released=False)
    folder=shape['group_sha256'];path=candidate.folder/folder;guard();path.mkdir(mode=0o700)
    require(path.resolve()==path and path.stat().st_dev==candidate.folder.stat().st_dev,
        'F4_CANDIDATE_OWN_NEW_PHYSICAL_TAIL_DIRECTORY')
    shard=canonical.write_tail(candidate.folder,folder+'/part-00000000.parquet',windows,fresh,guard=guard,charge=charge)
    lineage=current['feature_provenance'];reference=None
    if lineage:
        require(type(lineage) is list and len(lineage)==len(current['rows']),
            'F4_CANDIDATE_ORIGINAL_JOINED_FEATURE_LINEAGE_ROWS')
        body=b''.join(encoded(record)+b'\n' for record in lineage)
        require(0<len(body)<=4*MIB,'F4_CANDIDATE_BOUNDED_ORIGINAL_LINEAGE_FILE')
        guard();charge('output_bytes',len(body));proof=path/'feature-provenance.jsonl';exclusive(proof,body)
        digest,_=hash_file(proof,expected_size=len(body),expected_sha=hashlib.sha256(body).hexdigest(),
            maximum=4*MIB,guard=guard,charge=charge)
        reference=dict(path=candidate.prefix+'/'+folder+'/feature-provenance.jsonl',sha256=digest,bytes=len(body),
            rows=len(lineage),includes_new_and_dual_overlap_acquisitions=True)
    if windows[0].bootstrap is None:
        candidate.append(windows,fresh,certificate=public['certificates'][0],overlap=comparison,shard=shard)
    else:
        candidate.append_bootstrap(windows,fresh,certificate=public['certificates'][0],source_proof=comparison,shard=shard)
    return dict(status='F4_PRIVATE_ORIGINAL_SOURCE_PUBLIC_OVERLAP_TYPED_TAIL_INDEXED_NOT_RELEASE',
        group=shape,source_reports=current['source_reports'],public_proof=public,overlap=comparison,
        shard=shard,feature_provenance_reference=reference,actual_terminal_required=True,
        reader_both_real_users_and_publication_required=True,accepted_frontier_advanced=False,
        consumer_released=False,updater_commissioned=False,provider_requests=0,raw_deleted=0)


def _bootstrap_proof(current,windows,*,storage,manifest_sha256,wire,cycle,guard,charge,options):
    """Independent new source AND original immutable old tail, no fake overlap.

    Does not waive old index, full native/wire/feature audits, host authority,
    installed reader, terminal container, both real users or atomic CAS.
    """
    from tools.okx_overnight.f4gap_bootstrap import gap
    shape=grouped.group(windows);_wire(wire,windows,cycle);first=windows[0]
    require(shape['kind']=='metrics' and current.get('report',{}).get('group')==shape
        and current['report'].get('full_source_and_wire_audits_performed') is True
        and current['report'].get('status')=='F4_PRIVATE_ALL_FEATURES_AUDITED_PROJECTED_NOT_RELEASE',
        'F4GAP_ALL_FOUR_CURRENT_FEATURE_SOURCE_AND_WIRE_AUDITS')
    first.bootstrap.validate(first.frontier)
    old=published.probe(storage,first.frontier.kind,first.frontier.instrument,
        manifest_sha256=manifest_sha256,guard=guard,charge=charge,**options)
    certificates=[]
    for window in windows:
        frontier,certificate=published._certificate(window.frontier.kind,window.frontier.instrument,
            old['certificate']['series_summary'],old['rows'],snapshot=old['certificate']['snapshot_sha256'],
            index=old['certificate']['index'],witness=old['physical'])
        require(frontier==window.frontier,'F4GAP_PINNED_ACTUAL_OLD_TAIL_FOR_EVERY_NATIVE_FEATURE')
        certificates.append(certificate)
    require(old['rows'][-1]['time']+first.frontier.validate()==first.frontier.certified_end_ms
        and first.start_ms>first.frontier.certified_end_ms
        and [r['time'] for r in current['rows']]==list(range(first.start_ms,first.end_ms,300000)),
        'F4GAP_OLD_RANGE_PRESERVED_AND_NEW_ISLAND_FULL_GRID_NOT_INTERPOLATED')
    comparison=dict(status='F4GAP_INDEPENDENT_SOURCE_AND_PINNED_OLD_TAIL_NOT_RELEASE',
        group_sha256=shape['group_sha256'],snapshot_sha256=first.frontier.snapshot_sha256,
        coverage_certificate_sha256=first.frontier.certificate_sha256,
        new_rows=len(current['rows']),overlap_rows=0,gap=gap(first),consumer_released=False,
        revalidation=wire.bootstrap_validation,
        source_audit_sha256=hashlib.sha256(encoded(current['source_reports'])).hexdigest())
    return dict(certificates=certificates,physical=old['physical'],old_rows=old['rows'],
        report=dict(status='F4GAP_ACTUAL_OLD_SDK_PROOF_NO_CONTIGUOUS_OVERLAP')),comparison
