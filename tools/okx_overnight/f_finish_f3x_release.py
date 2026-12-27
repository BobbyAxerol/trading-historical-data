"""F3 terminal qualification and metadata-only release preparation.

No launcher, implicit latest pin, user grant, CAS or environment edit on import.
The actual host controller owns normal-slot/leases, fresh exact Docker facts,
the finite reservation and all four real-user terminals. New public metadata
is NOT a publication until those gates and the single-writer CAS complete.
"""
from datetime import datetime,timezone
import hashlib
import json
import math
import os
from pathlib import Path

from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import sync_dir
from tools.okx_overnight import f_finish_f3v_protocol as p,f_finish_f3v_runtime as runtime
from tools.okx_overnight import f_finish_f3x_projection as projection,f_finish_f3x_probe as probe
from tools.okx_overnight.f_finish_f3_native import period_result
from tools.okx_overnight import n03_artifact as artifact,n03_package as package,n03_acl as acl

MIB,GIB=1024**2,1024**3


def settled_native(reg,*,registration_pin,result,native,native_raw,kernel,actual,container_id,now):
    """Validate supplied actual contents; caller independently authenticates IO."""
    # Validate the unchanged protocol at its final admissible historical
    # instant; current finalization and actual finish have SEPARATE checks.
    # This never grants a new start or extends the expired worker clock.
    p.registration(reg,now=min(now,p.worker_stop(reg)-121))
    require(type(now) in (int,float) and math.isfinite(now)
        and reg['phase_started_epoch']<=now<reg['deadline_epoch']-60,
        'F3_RELEASE_CURRENT_WHOLE_PHASE_FINALIZATION_WINDOW')
    runtime.check_execution(actual,kernel,reg,container_id=container_id,
        registration_pin=registration_pin,terminal=True)
    end=datetime.fromisoformat(actual['State']['FinishedAt'].replace('Z','+00:00')).timestamp()
    require(reg['worker_admitted_epoch']<=end<p.worker_stop(reg)<=reg['deadline_epoch'],
        'F3_RELEASE_ACTUAL_WORKER_FINISHED_INSIDE_ORIGINAL_CLOCK')
    require(type(native_raw) is bytes and 0<len(native_raw)<=4*MIB
        and json.loads(native_raw)==native
        and result.get('status')=='F3_PRIVATE_NATIVE_PIPELINE_PASS_REQUIRES_ACTUAL_HOST_TERMINAL'
        and native.get('status')=='F3_ACTUAL_NATIVE_RESULT_REQUIRES_HOST_SETTLEMENT'
        and all(item.get('registration_sha256')==registration_pin
            and item.get('source_zip_sha256')==reg['source_zip_sha256']
            and item.get('consumer_released') is False and item.get('actual_two_user_gate') is False
            and item.get('network_requests')==0 and item.get('raw_deleted')==0
            for item in (result,native))
        and result.get('native_result_sha256')==hashlib.sha256(native_raw).hexdigest()
        and native.get('tests_passed')==p.EXPECTED_TESTS
        and native.get('reader',{}).get('native_versions')==probe.CODECS
        and native.get('reader',{}).get('wheel_sha256')==result.get('reader',{}).get('sha256')
        and native.get('reader',{}).get('reader_version')==result.get('reader',{}).get('version')==reg['artifact_version'],
        'F3_RELEASE_EXACT_SAME_NATIVE_WHEEL_SOURCE_RESULT_NOT_SELF_DECLARED_PASS')
    for item in (result,native):
        measured=item.get('measured',{})
        require(type(item.get('finished_epoch')) in (int,float) and math.isfinite(item['finished_epoch'])
            and reg['phase_started_epoch']<=item['finished_epoch']<=end
            and type(measured.get('cpu_seconds')) in (int,float)
            and 0<measured['cpu_seconds']<p.CAPS['worker_cpu_seconds']
            and type(measured.get('read_decode_charged_bytes')) is int
            and p.DECODE_RESERVE+p.BUILD_READ_RESERVE<=measured['read_decode_charged_bytes']<p.CAPS['worker_read_bytes']
            and 0<=measured.get('allocation',{}).get('temp_bytes',-1)<p.CAPS['worker_temp_bytes']
            and 0<=measured.get('allocation',{}).get('output_bytes',-1)<p.CAPS['worker_output_bytes'],
            'F3_RELEASE_NATIVE_INCLUSIVE_CPU_READ_DECODE_ALLOCATION_AND_TIME')
    period_result(native['native']['period']);cases=probe.cases(native['native'])
    return dict(status='F3_ACTUAL_CLEAN_NATIVE_CONTENTS_REQUIRE_HOST_AUTHENTICATED_IO',
        container_id=container_id,registration_sha256=registration_pin,source_zip_sha256=reg['source_zip_sha256'],
        native_result_sha256=hashlib.sha256(native_raw).hexdigest(),reader=result['reader'],cases=cases,
        actual_terminal_content_checked=True,finished_epoch=end,consumer_released=False,actual_two_user_gate=False)


SAVED_PREPARED_SHA='cd5ce8a9c98ae1025df2757e140876ff93bc03c9a02b4b73ff0382641f19524b'
SAVED_PROPOSED_SHA='de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86'


def preflight_cases(native,expected):
    """Actual saved six references/held/bootstrap/cursor metadata, no data rerun."""
    from tools.okx_overnight import f_finish_f3x_budget as budget
    body=native['native'];cases=probe.cases(body)
    require(cases==expected,'F3X_SAVED_ACTUAL_CASES_UNCHANGED')
    # Exercise the exact admission code used by the future actual user units.
    ref=dict(path=projection.PREFIX+'/primus_historical_market_data-0.1.0rc13-py3-none-any.whl',
        version='0.1.0rc13',sha256='f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20')
    files=[str(probe.STORAGE/ref['path']),str(probe.STORAGE/projection.PREFIX/'qualification.json'),
        str(probe.STORAGE/'_primus_metadata/release_manifest.json'),
        str(probe.STORAGE/'crypto/okx/original/day.json'),str(probe.STORAGE/'crypto/okx/original/part.parquet')]
    for user,uid in (('bobby',1000),('thanhvuong',1001)):
        for mode in ('shadow','post'):
            probe.config(dict(mode=mode,username=user,uid=uid,gid=uid,groups=sorted({uid,996}),
                deadline_epoch=budget.DEADLINE,artifact_reference=ref,manifest_sha256=SAVED_PROPOSED_SHA,
                canonical_manifest_sha256='9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1',
                public_files=files,**cases),now=budget.APPROVAL)
    first=body['held'][0];proofs=first['proofs']
    require(len(proofs)==2 and [r['instrument'] for r in proofs]==cases['noon']['instruments']
        and [r['entry_eligible'] for r in proofs]==[True,False]
        and all(r['held_pin'] is True and r['forced_close'] is False
            and r['start_ms']==cases['noon']['start_ms'] and r['end_ms']==cases['noon']['end_ms']
            and r['payload_rehashed'] is False for r in proofs), 'F3X_ACTUAL_HELD_INSIDE_OUTSIDE_CONTENT')
    mid=body['midnight_held']
    require(mid['held_pin'] is True and mid['entry_eligible'] is False and mid['forced_close'] is False
        and mid['bootstrap_preroll_days']==mid['independent_bootstrap_preroll_days']==1,
        'F3X_ACTUAL_MIDNIGHT_BOOTSTRAP_CONTENT')
    for payload in body['payload']:
        require(payload['cursor_exact'] is payload['cursor_query_mismatch_rejected'] is True
            and payload['quantity_unit']=='CONTRACTS' and payload['price_ccy']=='ETH'
            and payload['source_time_semantics']=='ARCHIVE_PUSH_TIME' and payload['economic_conversion'] is False
            and 0<payload['rows']<=payload['maximum_rows']<=64 and payload['bounded_batch_bytes']==65536,
            'F3X_ACTUAL_NATIVE_CURSOR_CONTENT')
    return cases


def verify_saved_candidate(storage,*,previous_raw,reg,settlement,native,inventory,wheel,guard,charge):
    """Verify and REUSE the exact W candidate; never create/copy/rebuild it."""
    from tools.okx_overnight import f_finish_f3w_budget as old
    guard();storage=Path(storage)
    saved=package.pinned(old.ROOT/'closeout-1/publication/prepared.json',SAVED_PREPARED_SHA,
        maximum=4*MIB,guard=guard,charge=charge)
    prepared=json.loads(saved);cases=preflight_cases(native,prepared['cases'])
    require(storage.is_absolute() and storage.resolve()==storage and storage.is_dir()
        and prepared['previous_manifest_sha256']==reg['manifest_sha256']
        and prepared['consumer_released'] is prepared['payload_copied'] is prepared['user_environment_changed'] is False
        and prepared['quarantine_unmasked']==0,'F3X_EXACT_SAVED_UNPUBLISHED_CANDIDATE')
    audit=artifact.audit_wheel(wheel,reader_pins=reg['reader_sha256'],version=reg['artifact_version'],guard=guard,charge=charge)
    require(audit==settlement['reader'],'F3X_RETAINED_QUALIFIED_WHEEL_AUDIT')
    wheel_ref=dict(path=projection.PREFIX+'/'+wheel.name,sha256=audit['sha256'],version=reg['artifact_version'])
    qualification=dict(status='F3_NATIVE_FIXED_READER_QUALIFIED_NOT_PUBLICATION',
        source_zip_sha256=reg['source_zip_sha256'],reader_sha256=reg['reader_sha256'],
        registration_sha256=settlement['registration_sha256'],container_id=settlement['container_id'],
        native_result_sha256=settlement['native_result_sha256'],native=native['native'],
        daily=inventory['daily'],daily_disposition=inventory['daily_disposition'],
        previous_manifest_sha256=reg['manifest_sha256'],reader=audit,
        supported_reference_intervals=native['native']['reference']['intervals'],
        continuous_executable_quotes_proven=False,historical_factor_vintages=False,
        both_real_user_gates_recorded_separately=True,consumer_released=False,network_requests=0,raw_deleted=0)
    encoded=(json.dumps(qualification,sort_keys=True,separators=(',',':'))+'\n').encode()
    qual_ref=dict(path=projection.PREFIX+'/qualification.json',sha256=hashlib.sha256(encoded).hexdigest())
    require(prepared['artifact_reference']==wheel_ref and prepared['qualification_reference']==qual_ref,
        'F3X_SAVED_CODE_AND_FULL_NATIVE_QUALIFICATION_REFERENCES')
    public=storage/projection.PREFIX
    require(public.resolve()==public and public.is_dir() and (public/'_reader_shadow').is_dir(),
        'F3X_SAVED_PHYSICAL_PUBLIC_GENERATION')
    public_wheel=package.pinned(storage/wheel_ref['path'],wheel_ref['sha256'],maximum=2*MIB,guard=guard,charge=charge)
    public_qualification=package.pinned(storage/qual_ref['path'],qual_ref['sha256'],maximum=4*MIB,guard=guard,charge=charge)
    require(public_qualification==encoded and hashlib.sha256(public_wheel).hexdigest()==audit['sha256'],
        'F3X_EXISTING_PUBLIC_CANDIDATE_BYTES_REVERIFIED_NO_COPY')
    projected=projection.project(previous_raw,expected_previous_sha256=reg['manifest_sha256'],wheel=wheel_ref,
        qualification=qual_ref,stamp=prepared['proposed_manifest']['updated_at'])
    prior_bytes=package.pinned(old.ROOT/'closeout-1/publication/proposed-manifest.json',SAVED_PROPOSED_SHA,
        maximum=4*MIB,guard=guard,charge=charge)
    require(projected['manifest']==prepared['proposed_manifest'] and projected['manifest_bytes']==prior_bytes
        and projected['manifest_sha256']==prepared['proposed_manifest_sha256']==SAVED_PROPOSED_SHA,
        'F3X_EXACT_SAVED_TWO_POINTER_PROJECTION_RECOMPUTED')
    return dict(prepared,proposed_manifest_bytes=prior_bytes)


def probe_receipt(value,params,*,venv='.venv',installed=False):
    """Content validation only; actual child/unit settlement is a HOST gate."""
    require(value.get('status')=='ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL'
        and all(value.get(k)==params[k] for k in ('username','uid','gid','groups','mode','artifact_reference'))
        and value.get('codec_versions')==probe.CODECS
        and value.get('own_pool')=='/home/'+params['username']+'/pool_alpha'
        and venv in ({'.venv','.venv-hmd-reader'} if params['username']=='bobby' else {'.venv'})
        and value.get('own_venv')==value['own_pool']+'/'+venv
        and (not installed or value.get('import_source')=='INSTALLED_SITE_PACKAGES')
        and value.get('environment_changed') is value.get('manifest_changed') is value.get('consumer_released') is False
        and value.get('network_requests')==value.get('raw_deleted')==0
        and value.get('actual_native_acl_denials') is (params['username']=='thanhvuong'),
        'F3_RELEASE_ACTUAL_EXACT_USER_QUERY_RECEIPT')
    for key,limit in (('cpu_seconds',probe.CPU_CAP),('wall_seconds',probe.WALL_CAP),
            ('read_decode_charged_bytes',probe.READ_CAP)):
        require(type(value.get(key)) in (int,float) and math.isfinite(value[key]) and 0<=value[key]<limit,
            'F3_RELEASE_USER_INCLUSIVE_FINITE_MEASUREMENTS')
    require(value.get('decode_reserve_bytes')==probe.DECODE_RESERVE
        and type(value.get('selection_sha256')) is list and len(value['selection_sha256'])==2
        and type(value.get('references')) is list and len(value['references'])==6
        and value.get('replay',{}).get('cursor_resumed') is True
        and value['replay'].get('cursor_query_mismatch_rejected') is True
        and value['replay'].get('whole_window_claimed') is False
        and type(value['replay'].get('rows')) is int and 1<=value['replay']['rows']<=2,
        'F3_RELEASE_BOUNDED_CAUSAL_REFERENCE_HELD_CURSOR_QUERY_CONTENTS')
    for observed,expected in zip(value['references'],params['reference_checks']):
        from decimal import Decimal
        require(observed.get('snapshot_id')==probe.CORE and observed.get('event_ms')==expected['event_ms']
            and observed.get('known_ms')==expected['known_ms']
            and Decimal(observed['price'])==Decimal(expected['price']),
            'F3_RELEASE_ORIGINAL_NATIVE_REFERENCE_PRICE_AND_CAUSAL_KNOWLEDGE')
    for pin in [*value['selection_sha256'],value['replay']['sha256']]:probe.pin(pin)
    expected_security=dict(cgroup=probe.CGROUP+'/'+probe.NAME+params['mode']+'-'+params['username']+'.service',
        private_network=True,capabilities_dropped=True,no_new_privileges=True,aggregate_cpu=1,
        aggregate_memory_bytes=2*GIB,swap_bytes=0)
    require(value.get('security')==expected_security,'F3_RELEASE_ACTUAL_USER_KERNEL_PROFILE_CONTENTS')
    return value


def compare_users(receipts):
    require(type(receipts) is dict and set(receipts)=={mode+'-'+user
        for mode in ('shadow','post') for user in ('bobby','thanhvuong')},
        'F3_RELEASE_BOTH_REAL_USERS_BOTH_VIEWS_REQUIRED')
    baseline=None
    for name,receipt in receipts.items():
        require(name==receipt['mode']+'-'+receipt['username'],'F3_RELEASE_USER_RECEIPT_IDENTITY')
        semantic={key:receipt[key] for key in ('references','selection_sha256','replay','artifact_reference')}
        if baseline is None:baseline=semantic
        require(semantic==baseline,'F3_RELEASE_DIFFERENT_USER_OR_VIEW_RESULTS_NO_AUTOMATIC_PUBLICATION')
    return dict(status='F3_FOUR_REAL_USER_RESULTS_EQUIVALENT_REQUIRES_ACTUAL_HOST_TERMINALS',
        consumer_released=False,manifest_changed=False)


def compare_shadows(receipts):
    """Mandatory BEFORE CAS, not merely a post-publication comparison."""
    require(type(receipts) is dict and set(receipts)=={'shadow-bobby','shadow-thanhvuong'},
        'F3_RELEASE_BOTH_SHADOW_USERS_REQUIRED_BEFORE_CAS')
    first,second=(receipts[key] for key in ('shadow-bobby','shadow-thanhvuong'))
    require(first.get('mode')==second.get('mode')=='shadow'
        and first.get('username')=='bobby' and second.get('username')=='thanhvuong'
        and all(first.get(key)==second.get(key) for key in
            ('references','selection_sha256','replay','artifact_reference')),
        'F3_RELEASE_DIFFERENT_SHADOW_RESULTS_FORBID_CAS')
    return dict(status='F3_BOTH_USER_SHADOW_CONTENTS_EQUIVALENT_REQUIRES_HOST_TERMINALS',consumer_released=False)
