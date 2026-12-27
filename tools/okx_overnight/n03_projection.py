"""Pure initial non-book publication projections; NEVER runtime publication.

No disk write, Docker, wheel build, ACL, install, network or manifest CAS.
The N03 controller must independently recheck actual clean A1 terminal and
frozen inputs, audit physical same-mount links, installed wheel and both users
before authorizing a CAS. Synthetic fixtures cannot satisfy those gates.
"""
import copy
import hashlib
from pathlib import PurePosixPath
import re

from collectors.okx.catalog import strict_json
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from loaders.okx_nonbook import CONTRACT,DATASET_ID
from loaders.okx_nonbook_schema import NONBOOK_NUMERIC_PROFILE
from loaders.okx_snapshot_catalog import FORMAT,descriptor,header,reference
from storage_manifest import validate_accepted_release_manifest

MIB=1024**2


def digest(raw):return hashlib.sha256(raw).hexdigest()


def a1_projection(*,completion,result_bytes,candidate_bytes,registration_bytes,qualification_path):
    """Bind the frozen completed A1 chain, then construct PRIVATE release metadata.

    Accepted-looking descriptor bytes are a candidate for N03 shadow tests,
    NOT proof that the descriptor was published or user-readable. Every
    source payload remains the exact A1 inode; no schema/value rewrite here.
    """
    require(all(type(raw) is bytes and 0<len(raw)<=4*MIB for raw in
        (result_bytes,candidate_bytes,registration_bytes)),'N03_BOUNDED_PINNED_A1_INPUTS')
    result=strict_json(result_bytes);candidate=strict_json(candidate_bytes);reg=strict_json(registration_bytes)
    require(completion['status']=='N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS'
        and completion['result_sha256']==digest(result_bytes)
        and completion['candidate_sha256']==digest(candidate_bytes)
        and completion['consumer_released'] is False
        and completion['network_requests']==completion['raw_deleted']==0,'N03_SETTLED_A1_HASH_CHAIN_REQUIRED')
    require(completion['terminal']['status']=='A1_CLEAN_EXIT_REQUIRES_RESULT_AND_COST_RECONCILIATION'
        and reg['phase_started_epoch']<=completion['terminal']['started_epoch']
        <=completion['terminal']['finished_epoch']<=reg['deadline_epoch']
        and completion['phase_activation_sha256']==reg['phase_activation_sha256']
        and completion['manifest_sha256']==reg['manifest_sha256'],'N03_A1_ACTUAL_EXIT_CLOCK_AND_INPUT_PINS')
    require(result['status']=='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS' and result['phase']=='N02'
        and result['attempt']==reg['attempt'] and reg['phase']=='N02'
        and result['registration_sha256']==digest(registration_bytes)
        and result['candidate_sha256']==digest(candidate_bytes)
        and result['candidate_relative']==completion['candidate_relative']
        and reg['readiness']['files']==248
        and result['acceptance']==candidate and result['source_proof_verified'] is True
        and result['all248_raw_ledger_part_hashes_verified'] is True
        and result['manifest_unchanged'] is True and result['prior_budgets_reset'] is False
        and result['consumer_released'] is False
        and result['network_requests']==result['raw_deleted']==0,'N03_FULL_A1_NOT_CAPTURE_PROGRESS')
    require(candidate['status']=='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
        and candidate['contract']==CONTRACT and candidate['dataset_id']==DATASET_ID
        and candidate['numeric_profile']==NONBOOK_NUMERIC_PROFILE
        and candidate['source_rows']==reg['readiness']['rows']+6*43201
        and candidate['gap_buckets']==candidate['conflicting_revisions']==0
        and candidate['expected_intervals']==6 and candidate['expected_intervals_complete'] is True
        and candidate['consumer_released'] is False and candidate['source_proof_verified'] is False
        and all(type(candidate[key]) is int and candidate[key]>0 for key in ('rows','parts','source_rows'))
        and type(candidate['same_value_duplicates']) is int and candidate['same_value_duplicates']>=0
        and candidate['rows']+candidate['same_value_duplicates']==candidate['source_rows'],
        'N03_COMPLETE_EXACT_V2_CANDIDATE_REQUIRED')
    require(len(result['native_overlaps'])==8
        and len({v['logical_file_key'] for v in result['native_overlaps']})==8
        and len(result['lifecycle'])==2 and {v['inst_type'] for v in result['lifecycle']}=={'OPTION','FUTURES'}
        and all(v['native_readback'] is True for v in result['lifecycle'])
        and result['measurement']['status']=='FIT_FOR_FULL_A1_WITHIN_CAPS_NOT_ACCEPTANCE'
        and result['existing_reference']['new_reference_capture'] is False
        and len(result['existing_reference']['coverage']['intervals'])==2
        and result['existing_reference']['coverage']['continuous_between_intervals'] is False,
        'N03_NATIVE_OVERLAP_AND_LIFECYCLE_REQUIRED')
    benchmark=result['benchmark'];queries=benchmark['queries']
    require(benchmark['status']=='PRIVATE_A1_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLICATION'
        and len(queries)==6 and {(q['series_density'],q['span_ms']) for q in queries}
        =={(density,span) for density in ('dense','sparse') for span in (300000,3600000,86400000)}
        and all(0<q['exact_rows_compared']<=1024 and 0<q['owned_rows_peak']<=512
            and 0<q['owned_bytes_peak']<=MIB and 0<q['cursor_pages']<=32 for q in queries)
        and all(q['cursor_resume_tested'] is True for q in queries
            if q['series_density']=='dense' and q['matching_rows']>=1024),
        'N03_ALL_SIX_ACTUAL_A1_QUERIES_REQUIRED')
    index=candidate['index'];reference({key:index[key] for key in ('path','sha256')})
    require(type(index['bytes']) is int and 0<index['bytes']<=256*MIB,'N03_SHARD_ONLY_PUBLIC_INDEX_BOUND')
    proof_ref=reference(dict(path=qualification_path,sha256='0'*64))
    parent=PurePosixPath(index['path']).parent
    require(PurePosixPath(proof_ref['path']).parent==parent
        and PurePosixPath(proof_ref['path']).name=='qualification.json','N03_QUALIFICATION_SAME_SNAPSHOT_PREFIX')
    proof=dict(status='A1_LINKED_NONBOOK_QUALIFICATION_CANDIDATE_NOT_PUBLISHED',
        a1_result_sha256=digest(result_bytes),a1_registration_sha256=digest(registration_bytes),
        a1_candidate_sha256=digest(candidate_bytes),a1_phase_activation_sha256=reg['phase_activation_sha256'],
        rows=candidate['rows'],source_rows=candidate['source_rows'],parts=candidate['parts'],
        same_value_duplicates=candidate['same_value_duplicates'],gap_buckets=0,conflicting_revisions=0,
        raw_ledger_part_hashes_verified=True,native_overlap_groups=8,lifecycle_types=['FUTURES','OPTION'],
        benchmark_windows=[{k:q[k] for k in ('series_density','span_ms','exact_rows_compared','cursor_pages')}
            for q in queries],consumer_released=False,network_requests=0,raw_deleted=0)
    proof_raw=encoded(proof)+b'\n';proof_ref['sha256']=digest(proof_raw)
    public=copy.deepcopy(candidate)
    public.update(status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT',source_proof_verified=True,consumer_released=True,
        qualification_reference=proof_ref)
    return dict(status='PRIVATE_N03_PROJECTIONS_REQUIRE_WHEEL_ACL_CAS_AND_USER_SMOKE',
        qualification_bytes=proof_raw,descriptor_bytes=encoded(public)+b'\n',consumer_released=False,
        manifest_changed=False,network_requests=0,raw_deleted=0)


def initial_catalogue(snapshot_reference,*,path):
    """One-entry retained catalogue for a NEW dataset, never reactivation."""
    ref=reference(snapshot_reference)
    raw=encoded(header(DATASET_ID,CONTRACT))+b'\n'+encoded(ref)+b'\n'
    result=descriptor(dict(path=path,sha256=digest(raw),bytes=len(raw),entries=1,format=FORMAT))
    require(PurePosixPath(path).parent==PurePosixPath(ref['path']).parent
        and PurePosixPath(path).name=='snapshots.jsonl','N03_INITIAL_CATALOGUE_SAME_PREFIX')
    return raw,result


def additive_manifest(previous,*,snapshot_reference,catalogue_reference,wheel,stamp):
    """PURE exact one-dataset projection; caller still owns actual CAS gates."""
    result=copy.deepcopy(validate_accepted_release_manifest(previous));ref=reference(snapshot_reference)
    catalogue=descriptor(catalogue_reference)
    require(catalogue==initial_catalogue(ref,path=catalogue['path'])[1],
        'N03_EXACT_INITIAL_CATALOGUE_CONTENT_BINDING')
    require(not any(entry['dataset_id']==DATASET_ID for entry in result['datasets']),
        'N03_INITIAL_DATASET_ONLY_NO_REPUBLICATION')
    require(type(wheel) is dict and set(wheel)=={'path','sha256','version'}
        and isinstance(wheel['version'],str) and re.fullmatch(r'0\.1\.0rc[0-9]+',wheel['version']),
        'N03_EXPLICIT_NEW_READER_WHEEL_IDENTITY')
    reference({key:wheel[key] for key in ('path','sha256')})
    require(PurePosixPath(wheel['path']).name==f'primus_historical_market_data-{wheel["version"]}-py3-none-any.whl'
        and len({PurePosixPath(value).parent for value in (ref['path'],catalogue['path'],wheel['path'])})==1,
        'N03_WHEEL_AND_METADATA_SAME_PUBLIC_PREFIX')
    require(isinstance(stamp,str) and 0<len(stamp)<=64,'N03_EXPLICIT_PUBLICATION_STAMP')
    result['datasets'].append(dict(dataset_id=DATASET_ID,canonical_schema_version='okx-nonbook-decimal-v2',
        partition_layout_version='immutable-sorted-shards-v1',supported_loader_contract_versions=[CONTRACT],
        source_report_reference=ref['path'],release_index_reference=ref,
        snapshot_catalog_reference=catalogue,reader_artifact_reference=copy.deepcopy(wheel)))
    contracts=result['storage']['supported_loader_contract_versions']
    if CONTRACT not in contracts:
        # A caller-supplied document may share this list with a dataset.
        # Replacing, rather than appending, preserves EVERY old entry too.
        result['storage']['supported_loader_contract_versions']=[*contracts,CONTRACT]
    result['updated_at']=stamp
    return validate_accepted_release_manifest(result)
