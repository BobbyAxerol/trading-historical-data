"""Finite F3 worker protocol/whole-pipeline fit, never launch authority.

Source fixtures cannot authenticate a predecessor, actual worker or payload.
Keep artifact/reader/user/publication finalization reserved before bulk work.
"""
import math
from pathlib import PurePosixPath
import re

from collectors.okx.venue_bars import require
from tools.okx_overnight.f_finish_budget import ACTIVATED,digest
DEADLINE=1794917233.319444
FIRST=1794888433.319444
from tools.okx_overnight.f3_bootstrap_clock import bootstrap_deadline
from tools.okx_overnight.n03_artifact import reader_module

GIB=1024**3
MIB=1024**2
SCHEMA='HMD_OKX_FINISH_F3_NATIVE_WORKER_V1'
CAPS=dict(worker_cpu_seconds=14500,worker_read_bytes=224*GIB,
    worker_temp_bytes=GIB,worker_output_bytes=GIB,worker_wall_seconds=6*3600,
    finalization_cpu_seconds=9000,finalization_read_bytes=128*GIB,
    finalization_output_bytes=2*GIB,controller_cpu_seconds=500,whole_wall_seconds=8*3600)
TESTS=('tests.test_okx_option_prefilter','tests.test_okx_h07_expiry_selection_boundaries',
    'tests.test_okx_option_contracts','tests.test_okx_native_selection_acceptance',
    'tests.test_okx_native_presence_acceptance','tests.test_okx_native_period_acceptance',
    'tests.test_okx_finish_f3_native','tests.test_okx_finish_f3_projection',
    'tests.test_okx_finish_f3_reference','tests.test_okx_finish_f3_artifact',
    'tests.test_okx_finish_f3_payload','tests.test_okx_finish_f3_worker',
    'tests.test_okx_finish_f3_runtime','tests.test_okx_finish_f3n')
TESTS+=('tests.test_okx_nested_parquet_codec','tests.test_okx_finish_f3r')
TESTS+=('tests.test_okx_bootstrap_clock','tests.test_okx_finish_f3s')
TESTS+=('tests.test_okx_payload_footer','tests.test_okx_payload_v2','tests.test_okx_f3_env_native','tests.test_okx_finish_f3t')
EXPECTED_TESTS=205
DECODE_RESERVE=32*GIB
BUILD_READ_RESERVE=2*GIB


def registration(value,*,now):
    fields={'schema','caps','phase_started_epoch','worker_admitted_epoch','deadline_epoch','worker_deadline_epoch',
        'f_deadline_epoch','activation_sha256','finite_token','source_zip_sha256','source_sha256',
        'reader_input_zip_sha256','reader_build_zip_sha256','reader_sha256','artifact_version','manifest_sha256',
        'predecessor_receipt_sha256','boot_id','storage_identity','host_namespaces',
        'identity_sha256','policy_sha256','tests','expected_tests'}
    require(type(value) is dict and set(value)==fields and value['schema']==SCHEMA
        and value['caps']==CAPS and all(type(v) is int for v in value['caps'].values())
        and value['tests']==list(TESTS) and value['expected_tests']==EXPECTED_TESTS,
        'F3_EXACT_NATIVE_PROTOCOL_CAPS_AND_MATCHING_TESTS')
    start=value['phase_started_epoch'];end=value['deadline_epoch'];worker=value['worker_deadline_epoch']
    require(all(type(n) in (int,float) and math.isfinite(n) for n in (start,end,worker,now))
        and ACTIVATED<=start==FIRST and start<=now<worker-120
        and worker==start+CAPS['worker_wall_seconds']
        and end==start+CAPS['whole_wall_seconds']<=DEADLINE
        and value['f_deadline_epoch']==DEADLINE,
        'F3_FIXED_FIRST_PHASE_WORKER_AND_FINALIZATION_CLOCKS')
    admitted=value['worker_admitted_epoch']
    bootstrap_deadline(phase_started=start,worker_admitted=admitted,
        worker_deadline=worker,phase_deadline=end)
    require(admitted<=now,'F3S_SEALED_ADMISSION_NOT_FUTURE')
    for name in ('activation_sha256','finite_token','source_zip_sha256','reader_input_zip_sha256',
            'reader_build_zip_sha256','manifest_sha256','predecessor_receipt_sha256','identity_sha256','policy_sha256'):
        digest(value[name])
    require(type(value['artifact_version']) is str
        and re.fullmatch(r'0\.1\.0rc[0-9]+',value['artifact_version']),
        'F3_EXPLICIT_NEW_CODE_ONLY_ARTIFACT_VERSION')
    for key in ('source_sha256','reader_sha256'):
        pins=value[key]
        require(type(pins) is dict and 2<=len(pins)<=512,'F3_BOUNDED_FROZEN_MODULE_INVENTORY')
        for name,pin in pins.items():
            digest(pin)
            require(type(name) is str and len(name)<=512 and '\\' not in name and '..' not in name
                and str(PurePosixPath(name))==name
                and bool(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_/]*\.py',name))
                and (key!='reader_sha256' or reader_module(name)),
                'F3_SAFE_FROZEN_SOURCE_OR_READER_MODULE')
    require({'data_loader.py','storage_manifest.py'}<=value['reader_sha256'].keys()
        and all(value['source_sha256'].get(k)==v for k,v in value['reader_sha256'].items()),
        'F3_FIXED_READER_EQUALS_FROZEN_APPLICATION_SOURCE')
    require(type(value['boot_id']) is str and bool(re.fullmatch('[a-f0-9-]{36}',value['boot_id']))
        and type(value['storage_identity']) is list and len(value['storage_identity'])==2
        and all(type(n) is int and n>0 for n in value['storage_identity']),
        'F3_ACTUAL_BOOT_AND_STORAGE_IDENTITY_REQUIRED')
    names=value['host_namespaces']
    require(type(names) is dict and set(names)=={'net','pid','ipc'}
        and all(type(v) is str and re.fullmatch(k+r':\[[0-9]+\]',v) for k,v in names.items()),
        'F3_ACTUAL_HOST_NAMESPACE_BINDING')
    return value


def remaining_fit(*,charged_cpu_seconds,charged_read_bytes,policy_cpu_seconds,
                  first_day_members,payload_cpu_seconds,first_day_payload_bytes,two_day_payload_bytes):
    """One same-worker pilot -> remaining FULL policy, held and replay path.

    CPU conservatively permits all8192 known IDs on each of30 days, rather
    than multiplying a sparse single-day population by30. Read admission
    budgets151 selection/held calls at64MiB plus metadata/index headroom,
    and eight complete original-file passes per each of three replay cases.
    The TWO adjacent original day payload sizes come from pinned inventory,
    never returned-row size. Actual pilot + fixed build/decode debits remain.
    """
    require(all(type(n) in (int,float) and math.isfinite(n) and n>=0 for n in
        (charged_cpu_seconds,policy_cpu_seconds,payload_cpu_seconds))
        and policy_cpu_seconds>0 and payload_cpu_seconds>0
        and type(charged_read_bytes) is int and charged_read_bytes>=DECODE_RESERVE+BUILD_READ_RESERVE
        and type(first_day_members) is int and 1<=first_day_members<=8192
        and type(first_day_payload_bytes) is type(two_day_payload_bytes) is int
        and 0<first_day_payload_bytes<two_day_payload_bytes<=CAPS['worker_read_bytes'],
        'F3_GENUINE_SEPARATE_POLICY_PAYLOAD_PILOT_AND_ORIGINAL_BYTES')
    factor=30*math.ceil(8192/first_day_members)
    payload_factor=3*two_day_payload_bytes/first_day_payload_bytes
    remaining=math.ceil(2*(factor*policy_cpu_seconds+payload_factor*payload_cpu_seconds+1500))
    cpu=math.ceil(charged_cpu_seconds)+remaining+60
    reads=charged_read_bytes+2*(16*GIB+24*two_day_payload_bytes)
    require(cpu<=CAPS['worker_cpu_seconds'] and reads<=CAPS['worker_read_bytes'],
        'F3_WHOLE_REMAINING_NATIVE_PIPELINE_DOES_NOT_FIT')
    return dict(status='F3_FULL_NATIVE_REMAINING_FIT_NOT_ACCEPTANCE',
        worker_total_cpu_estimate=cpu,worker_total_read_estimate=reads,
        remaining_cpu_estimate=remaining,policy_scale=factor,payload_scale=payload_factor,
        metadata_read_reserve=16*GIB,original_two_day_payload_bytes=two_day_payload_bytes,
        replay_complete_original_file_passes=24,uncertainty_factor=2,
        finalization_cpu_reserve=CAPS['finalization_cpu_seconds'],
        finalization_read_reserve=CAPS['finalization_read_bytes'],consumer_released=False)
