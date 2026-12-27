"""Original core capture -> pinned public overlap -> delta-only private bundle.

No transport, public file linking, CAS, installation, scheduler or new grant.
Use the original fixed-revision projector and SDK, not a second materializer.
Old accepted intervals/parts/acquisition rows remain byte-for-byte metadata;
only the latest interval of an exact role may receive an audited adjacent tail.
"""
from copy import deepcopy
from dataclasses import asdict,replace
import hashlib
import json
from pathlib import Path, PurePosixPath

from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_snapshot import project_snapshot
from collectors.okx.history_storage import schema
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.f_finish_f4_core_bridge import Bridge
from tools.okx_overnight.f_finish_f4_core_window import bounded_window
from tools.okx_overnight.f_finish_f4_history_public import (
    PublicHistory,CORE_ID,filters,reconcile_core)
from tools.okx_overnight.f_finish_f4_trades import TradesBridge
from tools.okx_overnight.f_finish_f4_trade_window import sizing_hint

MIB=1024**2


def _prefix(value):
    require(type(value) is str and len(value)<=512 and '\\' not in value,
        'F4_CORE_CANDIDATE_PUBLIC_PREFIX')
    p=PurePosixPath(value)
    require(str(p)==value and not p.is_absolute() and '..' not in p.parts
        and value.startswith('crypto/okx/core_history/'),
        'F4_CORE_CANDIDATE_NO_PRIVATE_OR_ESCAPING_PUBLIC_PATH')
    return value


def prepare(bridge,public,profile,destination,*,prefix,guard,charge,limits=None):
    """Independently authenticate source AND public SDK; no supplied green rows.

    One native-cadence-bounded capture, <=1200 rows/32MiB projection reads.
    Source/overlap audits precede all output. Failed new output is retained;
    there is deliberately no overwrite, delete, retry or silent orphan adoption.
    """
    require(type(bridge) in {Bridge,TradesBridge} and type(public) is PublicHistory
        and callable(guard) and callable(charge),'F4_CORE_CANDIDATE_ORIGINAL_SOURCE_AND_PUBLIC_SDK')
    _prefix(prefix);guard();public.check()
    request=bridge.request;profiles,pin=public.core_profiles()
    require(profile in profiles and request.kind==profile['kind'] and request.identity==profile['identity']
        and profile['start_ms']<=request.start_ms<profile['end_ms']<request.end_ms
        and bounded_window(request),
        'F4_CORE_CANDIDATE_EXACT_ACCEPTED_OVERLAP_AND_NEW_TAIL')
    require(not any(p['kind']==profile['kind'] and p['identity']==profile['identity']
        and filters(p)==filters(profile) and p['end_ms']>profile['end_ms'] for p in profiles),
        'F4_CORE_CANDIDATE_LATEST_ROLE_INTERVAL_ONLY_NO_2025_GAP_STITCH')
    if type(bridge) is Bridge:
        require(request.kind in {'index','funding','borrow'} and limits is not None,
            'F4_CORE_CANDIDATE_ORIGINAL_CORE_NOT_FAILED_A1_OR_GENERIC_TRADES')
        audit=Bridge.audit_source(bridge,limits=limits)
    else:
        require(request.kind=='trades' and limits is None,'F4_CORE_CANDIDATE_ORIGINAL_NATIVE_TRADES')
        audit=TradesBridge.audit_source(bridge)
    old=PublicHistory.core_rows(public,profile,request.start_ms,profile['end_ms'])
    require(all(all(r.get(k)==v for k,v in filters(profile).items()) for r in audit['rows']),
        'F4_CORE_CANDIDATE_ORIGINAL_ROLE_AND_UNITS')
    overlap=reconcile_core(request,audit['rows'],old['rows'],old_end_ms=profile['end_ms'])
    delta=overlap['new_rows']
    result=dict(status='F4_PRIVATE_CORE_DELTA_NOT_RELEASE',predecessor_bundle_sha256=pin,
        predecessor_profile=deepcopy(profile),source_audit=audit['report'],source_request=asdict(request),
        public_overlap=dict(snapshot_sha256=old['snapshot_sha256'],physical=old['physical'],
            rows=len(old['rows']),original_sdk_exercised=old['original_sdk_exercised']),
        overlap_rows=overlap['overlap_rows'],new_rows=len(delta),new_profile=None,
        old_acquisition_preserved=True,source_history_complete=False,
        actual_terminal_user_cas_gates_required=True,consumer_released=False,
        accepted_frontier_advanced=False)
    if not delta:
        if request.kind=='trades':result['next_trade_sizing_hint']=sizing_hint(profile,request,audit['report'])
        public.check();guard();return result
    target=Path(destination)
    require(target.is_absolute() and not target.exists() and not target.is_symlink()
        and target.parent.resolve()==target.parent and target.parent.stat().st_dev==public.root.stat().st_dev
        and not target.is_relative_to(public.root) and not target.is_relative_to(bridge.original.root),
        'F4_CORE_CANDIDATE_NEW_PRIVATE_SAME_VOLUME_OUTPUT')
    before=bridge.original.db.total_changes
    # Reserve the ORIGINAL projector's full read bound before entry, including
    # any failed projection. Actual process-rchar is an additional outer floor.
    charge('read_bytes',32*MIB);charge('decode_bytes',24*MIB)
    projected=project_snapshot(bridge.original.root,target,replace(request,start_ms=profile['end_ms']),
        guard=guard,max_parts=4,max_rows=1200,read_cap=32*MIB,output_cap=64*MIB,group_rows=400)
    import pyarrow.parquet as pq
    rows=[];refs=[];weight=0
    for ref in projected['parts']:
        guard();relative=ref['path'];path=target/relative
        require(Path(relative).name==relative and path.resolve()==path and path.stat().st_size==ref['bytes']
            and 0<ref['bytes']<=16*MIB and sha(path)==ref['sha256'],
            'F4_CORE_CANDIDATE_ORIGINAL_PROJECTED_PART_PIN')
        charge('read_bytes',3*ref['bytes'])
        with pq.ParquetFile(path,thrift_string_size_limit=MIB,thrift_container_size_limit=8192) as part:
            require(part.schema_arrow.equals(schema(),check_metadata=True) and part.num_row_groups==1
                and part.metadata.num_rows==ref['rows']<=400
                and 0<part.metadata.row_group(0).total_byte_size<=8*MIB,
                'F4_CORE_CANDIDATE_ORIGINAL_NATIVE_SCHEMA_AND_GROUP')
            table=part.read(use_threads=False)
        require(table.get_total_buffer_size()<=8*MIB,'F4_CORE_CANDIDATE_OWNED_ARROW_BOUND')
        charge('decode_bytes',table.get_total_buffer_size());rows.extend(table.to_pylist())
        weight+=ref['bytes'];require(len(rows)<=1200 and weight<=32*MIB,'F4_CORE_CANDIDATE_OUTPUT_BOUND')
        refs.append(dict(ref,path=prefix+'/'+relative))
    require(rows==delta and projected['rows']==len(delta) and before==bridge.original.db.total_changes,
        'F4_CORE_CANDIDATE_PROJECTOR_EXACT_AUDITED_DELTA_SOURCE_UNCHANGED')
    if request.kind=='index':
        require(projected['coverage_status']=='REQUESTED_MINUTES_COMPLETE',
            'F4_CORE_CANDIDATE_INDEX_NO_MISSING_MINUTE')
    new=deepcopy(profile)
    new.update(end_ms=request.end_ms,last_event_ms=rows[-1]['event_ts_ms'],
        rows=profile['rows']+len(rows),parts=deepcopy(profile['parts'])+refs,
        acquisition_status=bridge.original.state(bridge.binding)['status'],
        coverage_basis='EXACT_CLOSED_MINUTES' if request.kind=='index' else
            'OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF')
    require(len(new['parts'])<=8192,'F4_CORE_CANDIDATE_BUNDLE_PART_BOUND')
    result.update(new_profile=new,projection=projected,private_projection_path=str(target),public_prefix=prefix)
    public.check();guard();return result


class CoreBundle:
    """Accumulate one patch per original interval, not one rewrite per symbol.

    The bundle is PRIVATE shadow metadata even though its legacy SDK status is
    PASS. Preserve the original qualification reference as predecessor evidence,
    never relabel it as a fresh all-history audit of new rows. Independent host
    acceptance/users/CAS must authenticate the new bounded source proof too.
    """
    def __init__(self,public):
        require(type(public) is PublicHistory,'F4_CORE_BUNDLE_ORIGINAL_PUBLIC_CONTEXT')
        self.public=public
        self.original,self.pin=PublicHistory.descriptor(public,CORE_ID)
        PublicHistory.core_profiles(public)
        self.body=deepcopy(self.original);self.changes=[];self.keys=set();self.closed=False

    def append(self,candidate):
        self.public.check()
        require(not self.closed and type(candidate) is dict
            and candidate.get('status')=='F4_PRIVATE_CORE_DELTA_NOT_RELEASE'
            and candidate.get('predecessor_bundle_sha256')==self.pin
            and candidate.get('consumer_released') is False,
            'F4_CORE_BUNDLE_SAME_CYCLE_PINNED_PRIVATE_PATCH')
        old=candidate['predecessor_profile'];key=hashlib.sha256(encoded(old)).hexdigest()
        require(key not in self.keys and old in self.original['series'],
            'F4_CORE_BUNDLE_ORIGINAL_PROFILE_ONCE')
        self.keys.add(key)
        if candidate['new_profile'] is not None:
            position=self.original['series'].index(old)
            self.body['series'][position]=deepcopy(candidate['new_profile'])
        self.changes.append(deepcopy(candidate))
        require(len(self.changes)<=32,'F4_CORE_BUNDLE_BOUNDED_PROFILE_COUNT')

    def finish(self,destination,*,prefix,guard,charge):
        self.public.check();guard();_prefix(prefix)
        require(not self.closed and self.changes,'F4_CORE_BUNDLE_ONE_FINALIZATION')
        path=Path(destination)
        require(path.is_absolute() and not path.exists() and path.parent.resolve()==path.parent
            and path.parent.stat().st_dev==self.public.root.stat().st_dev and not path.is_relative_to(self.public.root),
            'F4_CORE_BUNDLE_NEW_PRIVATE_SAME_VOLUME_METADATA')
        # Worker terminal retains complete private changes, including output
        # ownership paths. Public source evidence keeps exact original audits
        # and a hash commitment, never those private filesystem addresses.
        from tools.okx_overnight.f_finish_f4_release import public_json
        changes=[]
        for change in self.changes:
            value=deepcopy(change);value.pop('private_projection_path',None)
            value['retained_capture_evidence_sha256']=hashlib.sha256(encoded(change)).hexdigest()
            changes.append(value)
        proof=dict(status='F4_PRIVATE_INCREMENTAL_CORE_SOURCE_OVERLAP_NOT_RELEASE',
            predecessor_bundle_sha256=self.pin,changes=changes,
            original_qualification_reference_preserved=True,fresh_all_history_readback=False,
            actual_terminal_user_cas_gates_required=True,consumer_released=False)
        raw=encoded(proof);require(len(raw)<=2*MIB,'F4_CORE_BUNDLE_PROOF_BOUND');public_json(raw)
        self.body.update(predecessor_bundle_sha256=self.pin,
            incremental_source_reference=dict(path=prefix+'/incremental-source.json',sha256=hashlib.sha256(raw).hexdigest()))
        require(len(encoded(self.body))<=4*MIB,'F4_CORE_BUNDLE_DESCRIPTOR_BOUND')
        path.mkdir(mode=0o700)
        exclusive_json(path/'incremental-source.json',proof);exclusive_json(path/'bundle.json',self.body)
        charge('output_bytes',sum(p.stat().st_size for p in path.iterdir()))
        self.public.check();guard();self.closed=True
        return dict(status='F4_PRIVATE_CORE_BUNDLE_SHADOW_NOT_RELEASE',
            descriptor=dict(path=prefix+'/bundle.json',sha256=sha(path/'bundle.json')),
            predecessor_bundle_sha256=self.pin,patched_intervals=sum(c['new_rows']>0 for c in self.changes),
            old_history_rewritten=False,consumer_released=False)
