"""Frozen, offline native qualification under the ORIGINAL 18-Nov PREP.

This is not commissioning, provider authority, a worker start or publication.
Freeze committed source first; commit the printed config/hash card separately;
only ``run`` (under the normal build slot) may start the exact frozen fixture.
The second, explicit 1-GiB qualification reuses the identical source and suite.
"""
import ast
import hashlib
import json
import os
from pathlib import Path
import resource
import selectors
import signal
import subprocess
import sys
import time

from tools.okx_overnight import f4_production18 as approved
from tools.okx_overnight import f_finish_f4_amendment as amendment
from tools.okx_overnight import f4_production18_native_count as count
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight import f4_production18_protocol as protocol
from tools.okx_overnight import f4_production18_night as night
from tools.okx_overnight import f4r_context

ROOT, TOKEN, REPO = approved.ROOT, approved.TOKEN, approved.REPO
DEADLINE = night.DEADLINE
IMAGE = protocol.IMAGE
MODULE = 'tools/okx_overnight/f4_production18_native.py'
DOC = 'OKX_F4_PRODUCTION_NATIVE_QUALIFICATION_20261118.md'
CONTEXT=f4r_context.context()
if CONTEXT:
    DEADLINE=CONTEXT['deadline']
    DOC=('OKX_F4_COMPLETE_NATIVE_QUALIFICATION_20261119.md' if CONTEXT['name'] in
        f4r_context.COMPLETE_CONTEXTS else 'OKX_F4_FINISH_NATIVE_QUALIFICATION_20261119.md' if CONTEXT['name'] in
        (f4r_context.FINISH_NAME,f4r_context.FINISH_CORRECTED_NAME) else
        'OKX_F4_RM_NATIVE_QUALIFICATION_20261119.md' if CONTEXT['name']==f4r_context.RM_NAME
        else 'OKX_F4_R_NATIVE_QUALIFICATION_20261119.md')
    if CONTEXT['name'] in f4r_context.M4_CONTEXTS:
        DOC='OKX_F4_COMPLETE_M4_NATIVE_QUALIFICATION_20261119.md'
    if CONTEXT['name'] in f4r_context.M5_CONTEXTS:
        DOC='OKX_F4_M5_NATIVE_QUALIFICATION_20261119.md'
    if CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
        DOC='OKX_F4_FINISH_NOW_NATIVE_QUALIFICATION_20261119.md'
    if CONTEXT['name'] in f4r_context.JOURNAL_CONTEXTS:
        DOC='OKX_F4_JOURNAL_NATIVE_QUALIFICATION_20261119.md'
    if CONTEXT['name'] in f4r_context.UNIVERSE_CONTEXTS:
        DOC='OKX_F4_FULL_NATIVE_QUALIFICATION_20261120.md'
    if CONTEXT['name']==f4r_context.RECEIPT_NAME:
        DOC='OKX_F4_RECEIPT_NATIVE_QUALIFICATION_20261120.md'
    if CONTEXT['name'] in f4r_context.PIN_CONTEXTS:
        DOC='OKX_F4_PIN_NATIVE_QUALIFICATION_20261120.md'
    if CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
        DOC='OKX_F4_SOURCE_GAP_NATIVE_QUALIFICATION_20261121.md'
    if CONTEXT['name']==f4r_context.FIT_NAME:
        DOC='OKX_F4_FIT_ACCOUNTING_FINAL_EXECUTION_20261121.md'
    if CONTEXT['name'] in f4r_context.OFFLINE_CONTEXTS:
        DOC='OKX_F4_GUARD_PATH_REPAIR_EXECUTION_20261121.md'
    if CONTEXT['name']==f4r_context.ACK_NAME:
        DOC='OKX_F4_ACK_SNAPSHOT_REPAIR_EXECUTION_20261121.md'
    if CONTEXT['name']==f4r_context.NAME_NAME:
        DOC='OKX_F4_MATCHING_NAME_ISOLATION_EXECUTION_20261121.md'
    if CONTEXT['name']==f4r_context.VERIFIED_V2_NAME:
        DOC='OKX_F4_SQLITE_VERIFIED_MATCHING_V2_EXECUTION_20261121.md'
    if CONTEXT['name']==f4r_context.COST_NAME:
        DOC='OKX_F4_GUARD_COST_RUN_20261122.md'
    if CONTEXT['name'] in f4r_context.UNION_CONTEXTS:
        DOC='OKX_F4_WHOLE_UNION_RUN_20261122.md'
    if CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        DOC='OKX_F4_COMMISSIONING_COMPLETION_RUN_20261122.md'
    if CONTEXT['name']==f4r_context.PINJOIN_NAME:
        DOC='OKX_F4_PIN_JOIN_EXECUTION_20261122.md'
    if CONTEXT['name'] in f4r_context.CLOCK_CONTEXTS:
        DOC='OKX_F4_STAGE9_CLOCK_EXECUTION_20261122.md'
    if CONTEXT['name'] in f4r_context.RESCHEDULE_CONTEXTS:
        DOC='OKX_F4_STAGE9_RESCHEDULE_EXECUTION_20261123.md'
    if CONTEXT['name']==f4r_context.CLOSEOUT_NAME:
        DOC='OKX_F4_PREP_ACCOUNTING_CLOSEOUT_EXECUTION_20261123.md'
    if CONTEXT['name']==f4r_context.CACHED_NAME:
        DOC='OKX_F4_CACHED_WITNESS_QUALIFICATION_EXECUTION_20261123.md'
    if CONTEXT['name']==f4r_context.PRODUCER_NAME:
        DOC='OKX_F4_PRODUCER_CONTRACT_RECOVERY_EXECUTION_20261123.md'
    if CONTEXT['name'] in f4r_context.REWINDOW_CONTEXTS:
        DOC='OKX_F4_REWINDOW_COMPLETE_EXECUTION_20261124.md'
    if CONTEXT['name']==f4r_context.BOOTSTRAP_NIGHT_NAME:
        DOC='OKX_F4_BOOTSTRAP_NIGHT_20261124.md'
    if CONTEXT['name'] in f4r_context.WINDOW_CONTEXTS:
        DOC='OKX_F4_CALENDAR_WINDOW_EXECUTION_20261124.md'
    if CONTEXT['name'] in f4r_context.SINGLE_CONTEXTS:
        DOC='OKX_F4_SINGLE_SUCCESSOR_EXECUTION_20261124.md'
    if CONTEXT['name']==f4r_context.BINDING_NAME:
        DOC='OKX_F4_PRE_NATIVE_BINDING_REPAIR_EXECUTION_20261124.md'
    if CONTEXT['name']==f4r_context.REPLACEMENT_NAME:
        DOC='OKX_F4_REPLACEMENT_EXECUTION_20261125.md'
    if CONTEXT['name']==f4r_context.UTC_NAME:
        DOC='OKX_F4_UTC_TRANSACTION_EXECUTION_20261125.md'
    if CONTEXT['name']==f4r_context.CACHE_NAME:
        DOC='OKX_F4_UTC_CACHE_EXECUTION_20261125.md'
    if CONTEXT['name']==f4r_context.PREFREEZE_NAME:
        DOC='OKX_F4_PRE_FREEZE_EXECUTION_20261125.md'
    if CONTEXT['name'] in f4r_context.DATED_CONTEXTS:
        DOC='OKX_F4_DATED_DAY_EXECUTION_20261126.md'
    if CONTEXT['name']==f4r_context.MIRROR_NAME:
        DOC='OKX_F4_SHARED_MIRROR_EXECUTION_20261126.md'
    if CONTEXT['name'] in f4r_context.CPU_CONTEXTS:
        DOC='OKX_F4_CPU_CONTRACT_EXECUTION_20261126.md'
    if CONTEXT['name'] in f4r_context.CPU_CLOCK_CONTEXTS:
        DOC='OKX_F4_CPU_CLOCK_EXECUTION_20261127.md'
MIB, GIB = 1024**2, 1024**3
NEW = tuple('tests.test_okx_finish_f4_'+name for name in (
    'worker', 'controller', 'whole_fit', 'operations', 'schedule', 'amendment',
    'ongoing', 'ongoing_dispatch', 'ongoing_worker', 'ongoing_host', 'provenance',
    'core_bridge', 'core_bridge_native', 'trades', 'trades_native', 'nitro',
    'nitro_native', 'rfq', 'rfq_native', 'venue', 'venue_group',
    'venue_group_native', 'venue_candidate', 'venue_candidate_native', 'cycle',
    'cycle_liquidity_native', 'profile', 'readiness', 'readiness_native',
    'publish', 'user_host', 'consumer', 'shadow', 'supervisor')) + (
    'tests.test_okx_f4_production18_native',
    'tests.test_okx_f4_production18_native_count',
    'tests.test_okx_f4_production18_recovery',
    'tests.test_okx_f4_production19_pair',
    'tests.test_okx_f4_metadata_serialization',
    'tests.test_okx_f4r_recovery',
    'tests.test_okx_f4r_context',
    'tests.test_okx_f4r_fit',
    'tests.test_okx_f4rm_authority',
    'tests.test_okx_f4rm_rotation',
    'tests.test_okx_f4rm_bounded_plan',
    'tests.test_okx_f4rm_context',
    'tests.test_okx_f4_daily_rotation',
    'tests.test_okx_f4finish_authority',
    'tests.test_okx_f4finish_context',
    'tests.test_okx_f4finish_clocks',
    'tests.test_okx_f4finish_fit',
    'tests.test_okx_f4finish_pricing',
    'tests.test_okx_f4finish_preflight',
    'tests.test_okx_f4complete_authority',
    'tests.test_okx_f4complete_pipeline',
    'tests.test_okx_f4complete_m',
    'tests.test_okx_f4complete_m2',
    'tests.test_okx_f4complete_m3',
    'tests.test_okx_f4_calendar_forecast',
    'tests.test_okx_f4_production18_protocol',
    'tests.test_okx_f4_production18_wire_wall',
    'tests.test_okx_f4_production18_native_density',
    'tests.test_okx_f4_production18_runtime',
    'tests.test_okx_f4_production18_install',
    'tests.test_okx_f4_production18_ongoing',
    'tests.test_okx_f4_production18_bounds',
    'tests.test_okx_f4_production18_phase',
    'tests.test_okx_overnight_n04_wire',
    'tests.test_okx_f4_production18_costs',
    'tests.test_okx_f4_production18_control')
NEW+=('tests.test_okx_f4_origin_bridge','tests.test_okx_f4_host_profile',
    'tests.test_okx_f4complete_m4','tests.test_okx_f4_m4_day')
NEW+=('tests.test_okx_f4_precreate_shape','tests.test_okx_f4complete_m5')
NEW+=('tests.test_okx_f4now',)
NEW+=('tests.test_okx_f4journal',)
NEW+=('tests.test_okx_f4full',)
NEW+=('tests.test_okx_finish_f4_liquidity_union',)
NEW+=('tests.test_okx_f4receipt',)
NEW+=('tests.test_okx_f4pin',)
NEW+=('tests.test_okx_f4gap','tests.test_okx_f4gap_bootstrap','tests.test_okx_f4gap_runtime')
NEW+=('tests.test_okx_f4gap_revalidation',)
NEW+=('tests.test_okx_f4gap_native_final',)
NEW+=('tests.test_okx_f4gap_argv',)
NEW+=('tests.test_okx_f4fit_accounting',)
if CONTEXT and CONTEXT['name'] in (f4r_context.VERIFIED_V2_NAME,f4r_context.COST_NAME,*f4r_context.QUALIFIED_OLD_CONTEXTS):
    NEW+=('tests.test_okx_f4verified_v2',)
if CONTEXT and CONTEXT['name'] in (f4r_context.COST_NAME,*f4r_context.QUALIFIED_OLD_CONTEXTS):
    NEW+=('tests.test_okx_f4_guard_cost',)
if CONTEXT and CONTEXT['name'] in f4r_context.QUALIFIED_OLD_CONTEXTS:
    NEW+=('tests.test_okx_f4_whole_union',)
if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
    NEW+=('tests.test_okx_f4commission_preflight','tests.test_okx_f4commission')
if CONTEXT and CONTEXT['name']==f4r_context.COMMISSION_REQUAL_NAME:
    NEW+=('tests.test_okx_f4commission_requal',)
if CONTEXT and CONTEXT['name'] in f4r_context.SUCCESSOR_CONTEXTS:
    NEW+=('tests.test_okx_f4commission_requal','tests.test_okx_f4pinjoin',
        'tests.test_okx_f4_finite_clock')
if CONTEXT and CONTEXT['name'] in f4r_context.CLOCK_CONTEXTS:
    NEW+=('tests.test_okx_f4clock',)
if CONTEXT and CONTEXT['name'] in f4r_context.RESCHEDULE_CONTEXTS:
    NEW+=('tests.test_okx_f4reschedule','tests.test_okx_f4_daily_audit')
if CONTEXT and CONTEXT['name'] in (f4r_context.HOLD_JOIN_NAME,*f4r_context.CLOSEOUT_CONTEXTS):
    NEW+=('tests.test_okx_f4hold_join',)
if CONTEXT and CONTEXT['name'] in f4r_context.CLOSEOUT_CONTEXTS:
    NEW+=('tests.test_okx_f4_ongoing_lifetime','tests.test_okx_f4prep_closeout')
if CONTEXT and CONTEXT['name'] in (f4r_context.CACHED_NAME,f4r_context.PRODUCER_NAME,*f4r_context.REWINDOW_CONTEXTS):
    NEW+=('tests.test_okx_f4cached_witness',)
if CONTEXT and CONTEXT['name'] in (f4r_context.PRODUCER_NAME,*f4r_context.REWINDOW_CONTEXTS):
    NEW+=('tests.test_okx_f4producer_contract',)
if CONTEXT and CONTEXT['name'] in f4r_context.REWINDOW_CONTEXTS:
    NEW+=('tests.test_okx_f4rewindow',)
if CONTEXT and CONTEXT['name'] in (f4r_context.BOOTSTRAP_NIGHT_NAME,*f4r_context.WINDOW_CONTEXTS,*f4r_context.SINGLE_CONTEXTS):
    NEW+=('tests.test_okx_f4bootstrap_night',)
if CONTEXT and CONTEXT['name'] in f4r_context.WINDOW_CONTEXTS:
    NEW+=('tests.test_okx_f4calendar_window','tests.test_okx_f4night_calendar_closeout',
        'tests.test_okx_f4night_window_lifetime')
if CONTEXT and CONTEXT['name'] in f4r_context.SINGLE_CONTEXTS:
    NEW+=('tests.test_okx_f4calendar_window','tests.test_okx_f4night_calendar_closeout',
        'tests.test_okx_f4night_window_lifetime','tests.test_okx_f4window_host_closeout',
        'tests.test_okx_f4window_admission_successor','tests.test_okx_f4single_successor',
        'tests.test_okx_f4single_binding')
if CONTEXT and CONTEXT['name'] in (f4r_context.BINDING_NAME,f4r_context.REPLACEMENT_NAME,*f4r_context.UTC_CONTEXTS):
    NEW+=('tests.test_okx_f4binding_repair',)
if CONTEXT and CONTEXT['name'] in (f4r_context.REPLACEMENT_NAME,*f4r_context.UTC_CONTEXTS):
    NEW+=('tests.test_okx_f4replacement',)
if CONTEXT and CONTEXT['name'] in f4r_context.UTC_CONTEXTS:
    NEW+=('tests.test_okx_f4_utc_admission','tests.test_okx_f4_transaction_costs',
        'tests.test_okx_f4_utc_recovery_plan','tests.test_okx_f4utc_authority',
        'tests.test_okx_f4utc_control')
if CONTEXT and CONTEXT['name'] in f4r_context.CACHE_CONTEXTS:
    NEW+=('tests.test_okx_f4_utc_cache_requalification_plan',
        'tests.test_okx_f4cache_authority','tests.test_okx_f4cache_control')
if CONTEXT and CONTEXT['name'] in (f4r_context.PREFREEZE_NAME, *f4r_context.DATED_CONTEXTS):
    NEW+=('tests.test_okx_f4cache_prefreeze',)
if CONTEXT and CONTEXT['name'] in f4r_context.DATED_CONTEXTS:
    NEW+=('tests.test_f4_dated_day_policy_20261126','tests.test_okx_f4dated_authority',
        'tests.test_okx_f4dated_manifest')
if CONTEXT and CONTEXT['name'] in (f4r_context.DATED_RECOVERY_NAME,*f4r_context.FASTPATH_CONTEXTS):
    NEW+=('tests.test_okx_f4dated_recovery','tests.test_f4_dated_renewal_20261126',
          'tests.test_f4_dated_host_20261126','tests.test_okx_f4_witness_snapshot')
if CONTEXT and CONTEXT['name'] in f4r_context.FASTPATH_CONTEXTS:
    NEW+=('tests.test_okx_f4fastpath',)
if CONTEXT and CONTEXT['name'] in (f4r_context.MIRROR_NAME,*f4r_context.CPU_CONTEXTS):
    NEW+=('tests.test_okx_f4mirror',)
if CONTEXT and CONTEXT['name'] in f4r_context.CPU_CONTEXTS:
    NEW+=('tests.test_okx_f4cpu',)
if CONTEXT and CONTEXT['name']==f4r_context.CPU_CLOCK_NAME:
    NEW+=('tests.test_okx_f4cpuclock',)
if CONTEXT and CONTEXT['name']==f4r_context.CPU_CLOCK_REPAIR_NAME:
    NEW+=('tests.test_okx_f4cpuclock','tests.test_okx_f4cpuclock_repair')
if CONTEXT and CONTEXT['name'] in f4r_context.BINDING_CONTEXTS:
    DOC='OKX_F4_BINDING_CONTINUATION_EXECUTION_20261127.md'
    NEW+=('tests.test_okx_f4cpuclock','tests.test_okx_f4cpuclock_repair',
          'tests.test_okx_f4binding_continuation')
if CONTEXT and CONTEXT['name'] in f4r_context.EXACT_CONTEXTS:
    DOC='OKX_F4_SQLITE_EXACT_EXECUTION_20261127.md'
    NEW+=('tests.test_okx_f4exact',)
if CONTEXT and CONTEXT['name'] in f4r_context.DISK_CONTEXTS:
    DOC='OKX_F4_DISK_STOP_READMISSION_EXECUTION_20261127.md'
    NEW+=('tests.test_okx_f4disk',)
if CONTEXT and CONTEXT['name'] in f4r_context.METADATA_LINEAGE:
    DOC='OKX_F4_METADATA_PROOF_QUALIFICATION_EXECUTION_20261127.md'
    NEW+=('tests.test_okx_f4metadata',)
if CONTEXT and CONTEXT['name'] in f4r_context.CLOSEOUT_LINEAGE:
    DOC='OKX_F4_CLOSEOUT_EXECUTION_20261128.md'
    NEW+=('tests.test_okx_f4closeout28',)
if CONTEXT and CONTEXT['name']==f4r_context.REENTRY_NAME:
    DOC='OKX_F4_FAST_REENTRY_EXECUTION_20261201.md'
    NEW+=('tests.test_okx_f4reentry',)
SOURCE_ROOTS = (MODULE, 'tools/okx_overnight/f4_production18.py',
    'tools/okx_overnight/f4complete_activation.py',
    'tools/okx_overnight/f4complete_preflight.py',
    'tools/okx_overnight/f4finish_measure.py',
    'tools/okx_overnight/f4finish_pricing.py',
    'tools/okx_overnight/f4_production18_runtime.py',
    'tools/okx_overnight/f4_production18_install.py',
    'tools/okx_overnight/f4_production18_ongoing.py',
    'tools/okx_overnight/f4_production18_costs.py',
    'tools/okx_overnight/f4_production18_bounds.py',
    'tools/okx_overnight/f4_production18_phase.py',
    'collectors/b0_discord_monitor.py',
    'tools/okx_overnight/f4_production18_control.py',
    'tools/okx_overnight/f4_m5_waiter.py',
    'tools/okx_overnight/f4now_waiter.py',
    'tools/okx_overnight/f4now_activation.py',
    'tools/okx_overnight/f4journal_activation.py',
    'tools/okx_overnight/f4full_activation.py',
    'tools/okx_overnight/f4receipt_activation.py',
    'tools/okx_overnight/f4pin_activation.py',
    'tools/okx_overnight/f4full_measure.py',
    'tools/okx_overnight/f4full_pricing.py',
    'tools/okx_overnight/f_finish_f4_amendment.py',
    'tools/okx_overnight/f_finish_f4_ongoing_worker.py',
    'tools/okx_overnight/f_finish_f4_ongoing_host.py')
if CONTEXT and CONTEXT['name'] in f4r_context.WINDOW_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4window_control.py',
        'tools/okx_overnight/f4window_prepare.py')
if CONTEXT and CONTEXT['name'] in f4r_context.SINGLE_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4window_control.py','tools/okx_overnight/f4window_prepare.py',
        'tools/okx_overnight/f4single_control.py','tools/okx_overnight/f4single_prepare.py')
if CONTEXT and CONTEXT['name']==f4r_context.BINDING_NAME:
    SOURCE_ROOTS+=('tools/okx_overnight/f4binding_control.py',)
if CONTEXT and CONTEXT['name']==f4r_context.REPLACEMENT_NAME:
    SOURCE_ROOTS+=('tools/okx_overnight/f4replacement_control.py',)
if CONTEXT and CONTEXT['name'] in f4r_context.UTC_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4replacement_control.py','tools/okx_overnight/f4utc_control.py')
if CONTEXT and CONTEXT['name'] in f4r_context.CACHE_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4cache_control.py',)
if CONTEXT and CONTEXT['name']==f4r_context.PREFREEZE_NAME:
    SOURCE_ROOTS+=('tools/okx_overnight/f4cache_prefreeze_control.py',)
if CONTEXT and CONTEXT['name'] in f4r_context.DATED_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4dated_control.py','tools/okx_overnight/f4dated_handoff.py',
        'tests/test_okx_f4dated_manifest.py')
if CONTEXT and CONTEXT['name'] in (f4r_context.DATED_RECOVERY_NAME,*f4r_context.FASTPATH_CONTEXTS):
    SOURCE_ROOTS+=('tools/okx_overnight/f4dated_recovery_control.py',
                  'tools/f4_dated_host_20261126.py')
if CONTEXT and CONTEXT['name'] in f4r_context.FASTPATH_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4fastpath_control.py',)
if CONTEXT and CONTEXT['name'] in (f4r_context.MIRROR_NAME,*f4r_context.CPU_CONTEXTS):
    SOURCE_ROOTS+=('tools/okx_overnight/f4mirror_control.py',)
if CONTEXT and CONTEXT['name'] in f4r_context.CPU_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4cpu_control.py',)
if CONTEXT and CONTEXT['name'] in f4r_context.CPU_CLOCK_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4cpuclock_control.py',)
if CONTEXT and CONTEXT['name'] in f4r_context.EXACT_CONTEXTS:
    SOURCE_ROOTS+=('tools/okx_overnight/f4exact_control.py',)
if CONTEXT and CONTEXT['name'] in f4r_context.CLOSEOUT_LINEAGE:
    SOURCE_ROOTS+=('tools/okx_overnight/f4closeout28_control.py',)
if CONTEXT and CONTEXT['name']==f4r_context.REENTRY_NAME:
    SOURCE_ROOTS+=('tools/okx_overnight/f4reentry_control.py',)


def sha(raw): return hashlib.sha256(raw).hexdigest()


def read(path, maximum=4*MIB):
    path = Path(path)
    assert path.is_absolute() and path.resolve() == path and path.is_file()
    assert 0 < path.stat().st_size <= maximum
    with path.open('rb') as stream: raw = stream.read(maximum+1)
    assert len(raw) <= maximum
    return raw


def call(argv, timeout=20):
    return subprocess.check_output(argv, timeout=timeout)


def folder_for(attempt, memory_gib):
    numbers=((140,141) if CONTEXT and CONTEXT['name']==f4r_context.METADATA_NAME else
        (142,143) if CONTEXT and CONTEXT['name']==f4r_context.METADATA_CORRECTED_NAME else
        (146,147) if CONTEXT and CONTEXT['name']==f4r_context.REENTRY_NAME else
        (144,145) if CONTEXT and CONTEXT['name']==f4r_context.CLOSEOUT_28_NAME else
        (138,139) if CONTEXT and CONTEXT['name']==f4r_context.DISK_NAME else
        (136,137) if CONTEXT and CONTEXT['name']==f4r_context.EXACT_NAME else
        (134,135) if CONTEXT and CONTEXT['name'] in f4r_context.CPU_REPAIR_CONTEXTS else
        (132,133) if CONTEXT and CONTEXT['name'] in f4r_context.CPU_CONTEXTS else
        (130,131) if CONTEXT and CONTEXT['name']==f4r_context.MIRROR_NAME else
        (128,129) if CONTEXT and CONTEXT['name']==f4r_context.FASTPATH_NAME else
        (126,127) if CONTEXT and CONTEXT['name']==f4r_context.DATED_RECOVERY_NAME else
        (124,125) if CONTEXT and CONTEXT['name']==f4r_context.DATED_NAME else
        (122,123) if CONTEXT and CONTEXT['name'] in f4r_context.CACHE_CONTEXTS else
        (120,121) if CONTEXT and CONTEXT['name']==f4r_context.UTC_NAME else
        (118,119) if CONTEXT and CONTEXT['name']==f4r_context.REPLACEMENT_NAME else
        (116,117) if CONTEXT and CONTEXT['name']==f4r_context.BINDING_NAME else
        (112,113) if CONTEXT and CONTEXT['name']==f4r_context.SINGLE_NAME else
        (114,115) if CONTEXT and CONTEXT['name']==f4r_context.SINGLE_CORRECTED_NAME else
        (108,109) if CONTEXT and CONTEXT['name']==f4r_context.WINDOW_NAME else
        (110,111) if CONTEXT and CONTEXT['name']==f4r_context.WINDOW_CORRECTED_NAME else
        (104,105) if CONTEXT and CONTEXT['name']==f4r_context.REWINDOW_NAME else
        (106,107) if CONTEXT and CONTEXT['name'] in (f4r_context.REWINDOW_CORRECTED_NAME,f4r_context.BOOTSTRAP_NIGHT_NAME) else
        (102,103) if CONTEXT and CONTEXT['name']==f4r_context.PRODUCER_NAME else
        (100,101) if CONTEXT and CONTEXT['name']==f4r_context.CACHED_NAME else
        (98,99) if CONTEXT and CONTEXT['name']==f4r_context.CLOSEOUT_NAME else
        (96,97) if CONTEXT and CONTEXT['name']==f4r_context.HOLD_JOIN_NAME else
        (92,93,94,95) if CONTEXT and CONTEXT['name'] in f4r_context.CLOCK_CONTEXTS else
        (90,91) if CONTEXT and CONTEXT['name']==f4r_context.PINJOIN_NAME else
        (88,89) if CONTEXT and CONTEXT['name']==f4r_context.COMMISSION_REQUAL_NAME else
        (86,87) if CONTEXT and CONTEXT['name']==f4r_context.COMMISSION_CORRECTED_NAME else
        (84,85) if CONTEXT and CONTEXT['name']==f4r_context.COMMISSION_NAME else
        (82,83) if CONTEXT and CONTEXT['name']==f4r_context.UNION_CORRECTED_NAME else
        (80,81) if CONTEXT and CONTEXT['name']==f4r_context.UNION_NAME else
        (78,79) if CONTEXT and CONTEXT['name']==f4r_context.COST_NAME else
        (76,77) if CONTEXT and CONTEXT['name']==f4r_context.VERIFIED_V2_NAME else
        (70,71) if CONTEXT and CONTEXT['name']==f4r_context.NAME_NAME else
        (68,69) if CONTEXT and CONTEXT['name']==f4r_context.ACK_NAME else
        (64,65,66,67) if CONTEXT and CONTEXT['name'] in f4r_context.OFFLINE_CONTEXTS else
        (62,63) if CONTEXT and CONTEXT['name']==f4r_context.FIT_NAME else
        (60,61) if CONTEXT and CONTEXT['name']==f4r_context.GAP_ARGV_NAME else
        (58,59) if CONTEXT and CONTEXT['name']==f4r_context.GAP_PIN_NAME else
        (54,55,56,57) if CONTEXT and CONTEXT['name'] in f4r_context.GAP_CONTEXTS else
        (50,51,52,53) if CONTEXT and CONTEXT['name'] in f4r_context.PIN_CONTEXTS else
        (48,49) if CONTEXT and CONTEXT['name']==f4r_context.RECEIPT_NAME else
        (44,45,46,47) if CONTEXT and CONTEXT['name'] in f4r_context.UNIVERSE_CONTEXTS else
        (40,41,42,43) if CONTEXT and CONTEXT['name'] in f4r_context.JOURNAL_CONTEXTS else
        (36,37,38,39) if CONTEXT and CONTEXT['name'] in f4r_context.NOW_CONTEXTS else
        (32,33,34,35) if CONTEXT and CONTEXT['name'] in f4r_context.M5_CONTEXTS else
        (28,29,30,31) if CONTEXT and CONTEXT['name'] in f4r_context.M4_CONTEXTS else
        (18,19,20,21,22,23,24,25,26,27) if CONTEXT and CONTEXT['name']==f4r_context.COMPLETE_M3_NAME else
        (18,19,20,21,22,23,24,25) if CONTEXT and CONTEXT['name']==f4r_context.COMPLETE_M2_NAME else
        (18,19,20,21,22,23) if CONTEXT and CONTEXT['name']==f4r_context.COMPLETE_M_NAME else
        (18,19,20,21) if CONTEXT and CONTEXT['name'] in f4r_context.COMPLETE_CONTEXTS else
        (14,15,16,17) if CONTEXT and CONTEXT['name'] in
        (f4r_context.FINISH_NAME,f4r_context.FINISH_CORRECTED_NAME) else
        (12,13) if CONTEXT and CONTEXT['name']==f4r_context.RM_NAME
        else (8,9,10,11) if CONTEXT else (1,2,3,4,5,6,7))
    assert type(attempt) is int and attempt in numbers
    assert type(memory_gib) is int and memory_gib in (1, 2)
    if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        assert memory_gib==(2 if attempt%2==0 else 1)
    if CONTEXT and CONTEXT['name'] in f4r_context.UNION_CONTEXTS:
        assert memory_gib==(2 if attempt in (80,82) else 1)
    assert attempt != 1 or memory_gib == 2
    assert attempt not in (4,7) or memory_gib == 1
    assert attempt not in (5,6) or memory_gib == 2
    assert attempt not in (8,10,12,14,16,18,20,22,24,26,28,30,32,34,36,38,40,42,44,46,48,50,52) or memory_gib == 2
    assert attempt not in (9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,43,45,47,49,51,53) or memory_gib == 1
    assert attempt not in (54,56,58,60,62) or memory_gib==2
    assert attempt not in (55,57,59,61,63) or memory_gib==1
    assert attempt not in (64,66,68,70) or memory_gib==2
    assert attempt not in (65,67,69,71) or memory_gib==1
    assert attempt!=76 or memory_gib==2
    assert attempt!=77 or memory_gib==1
    assert attempt!=78 or memory_gib==2
    assert attempt!=79 or memory_gib==1
    return ROOT/('native-%d-%dg' % (attempt, memory_gib))


def selector_ids(files, selectors):
    """Conservative static unittest inventory; never imports checkout code.

    Includes imported TestCase classes (unittest does too), inherited methods,
    explicit class/method selectors and their defining module IDs. Unsupported
    dynamic discovery fails closed; the native loader must match these exact IDs.
    """
    trees = {name[:-3].replace('/', '.'): ast.parse(raw, filename=name)
        for name, raw in files.items() if name.endswith('.py') and not name.endswith('/__init__.py')}
    namespaces = {}
    for module, tree in trees.items():
        assert not any(isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
            and n.name == 'load_tests' for n in tree.body), module
        names = {}
        for node in tree.body:
            if isinstance(node, ast.ClassDef): names[node.name] = (module, node)
            elif isinstance(node, ast.Import):
                for alias in node.names: names[alias.asname or alias.name.split('.')[0]] = (
                    alias.name if alias.asname else alias.name.split('.')[0], None)
            elif isinstance(node, ast.ImportFrom):
                base = module.split('.')[:-node.level] if node.level else []
                target = '.'.join(base + ([node.module] if node.module else []))
                for alias in node.names:
                    assert alias.name != '*', module
                    names[alias.asname or alias.name] = (target, alias.name)
        namespaces[module] = names

    def lookup(module, name, seen=()):
        key = module, name
        assert key not in seen, key
        if module == 'unittest' and name == 'TestCase': return ('unittest', 'TestCase')
        value = namespaces.get(module, {}).get(name)
        if value is None: return None
        target, node = value
        if isinstance(node, ast.ClassDef): return target, node
        if node is None: return target, None
        return lookup(target, node, seen+(key,))

    def basevalue(module, expression):
        if isinstance(expression, ast.Name): return lookup(module, expression.id)
        if isinstance(expression, ast.Attribute) and isinstance(expression.value, ast.Name):
            prefix = lookup(module, expression.value.id)
            if prefix is not None and prefix[1] is None: return lookup(prefix[0], expression.attr)
        return None

    def methods(value, seen=()):
        if value == ('unittest', 'TestCase'): return True, set()
        if value is None or not isinstance(value[1], ast.ClassDef): return False, set()
        module, node = value; key = module, node.name
        assert key not in seen, key
        case, inherited = False, set()
        for base in node.bases:
            is_case, names = methods(basevalue(module, base), seen+(key,))
            case |= is_case; inherited.update(names)
        for item in node.body:
            if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name.startswith('test'):
                inherited.add(item.name)
        return case, inherited

    result = []
    for selector in selectors:
        parts = selector.split('.'); module = selector
        while module not in trees and '.' in module: module = module.rsplit('.', 1)[0]
        assert module in trees, selector
        suffix = parts[len(module.split('.')):]
        if not suffix:
            candidates = [lookup(module, name) for name in sorted(namespaces[module])]
        else:
            assert len(suffix) in (1, 2), selector
            candidates = [lookup(module, suffix[0])]
        selected = []
        for value in candidates:
            case, names = methods(value)
            if not case: continue
            assert names, selector
            defining, node = value
            chosen = [suffix[1]] if len(suffix) == 2 else sorted(names)
            assert set(chosen) <= names, selector
            selected.extend(defining+'.'+node.name+'.'+method for method in chosen)
        assert selected, selector
        result.extend(selected)
    assert result and len(result) <= 4096
    return result


def bootstrap(pin, params):
    return protocol.native_bootstrap(pin,params)


def prior(attempt, memory_gib):
    if CONTEXT:
        return r_prior(attempt,memory_gib)
    if attempt == 1: return None
    completed=[]
    # Only terminal previous starts count. A technical correction may freeze
    # new source at2GiB after FAIL;1GiB must reuse a prior successful2GiB ZIP.
    for old_attempt in range(1, attempt):
        found = [p for p in ROOT.glob('native-%d-*g' % old_attempt)
            if (p/'native-start-intent.json').is_file()]
        assert len(found) == 1 and (found[0]/'result.json').is_file()
        result=json.loads(read(found[0]/'result.json'))
        assert result['status'] in {'PASS','STOP_RETAINED'}
        completed.append((found[0],result))
    if memory_gib==2:
        assert completed[-1][1]['status']=='STOP_RETAINED' or (
            attempt==3 and completed[-1][1]['status']=='PASS' and count.maximum()==4) or (
            attempt==5 and completed[-1][1]['status']=='PASS' and count.maximum()==6)
        return None
    matches=[folder for folder,result in completed if folder.name.endswith('-2g')
        and result['status']=='PASS' and result['failure'] is None
        and result['report']['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING']
    assert matches,'F4_NATIVE_1G_REQUIRES_ACTUAL_SAME_SOURCE_2G_PASS'
    return matches[-1]


def r_prior(attempt,memory_gib):
    """Two explicit groups only; a failed8 never consumes/transfers start9."""
    folder_for(attempt,memory_gib)
    if CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        assert not CONTEXT['stage'].exists()
        starts=list(ROOT.glob('native-*-*g/native-start-intent.json'))
        if CONTEXT['name'] in f4r_context.REWINDOW_CONTEXTS:
            policy=f4r_context.authority_module(CONTEXT['name'])
            with approved.sqlite3.connect((approved.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
                policy.pending(db,now_ms=int(time.time()*1000))
            first_no=(140 if CONTEXT['name']==f4r_context.METADATA_NAME else
                142 if CONTEXT['name']==f4r_context.METADATA_CORRECTED_NAME else
                146 if CONTEXT['name']==f4r_context.REENTRY_NAME else
                144 if CONTEXT['name']==f4r_context.CLOSEOUT_28_NAME else
                138 if CONTEXT['name']==f4r_context.DISK_NAME else
                136 if CONTEXT['name']==f4r_context.EXACT_NAME else
                134 if CONTEXT['name'] in f4r_context.CPU_REPAIR_CONTEXTS else
                132 if CONTEXT['name'] in f4r_context.CPU_CONTEXTS else
                130 if CONTEXT['name']==f4r_context.MIRROR_NAME else
                128 if CONTEXT['name']==f4r_context.FASTPATH_NAME else
                126 if CONTEXT['name']==f4r_context.DATED_RECOVERY_NAME else
                124 if CONTEXT['name']==f4r_context.DATED_NAME else
                122 if CONTEXT['name'] in f4r_context.CACHE_CONTEXTS else
                120 if CONTEXT['name']==f4r_context.UTC_NAME else
                118 if CONTEXT['name']==f4r_context.REPLACEMENT_NAME else
                116 if CONTEXT['name']==f4r_context.BINDING_NAME else
                112 if CONTEXT['name']==f4r_context.SINGLE_NAME else
                114 if CONTEXT['name']==f4r_context.SINGLE_CORRECTED_NAME else
                108 if CONTEXT['name']==f4r_context.WINDOW_NAME else
                110 if CONTEXT['name']==f4r_context.WINDOW_CORRECTED_NAME else
                104 if CONTEXT['name']==f4r_context.REWINDOW_NAME else 106)
            assert len(starts)==(0 if attempt==first_no else 1)
            if attempt==first_no:return None
            assert attempt==first_no+1 and memory_gib==1
            first=folder_for(first_no,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.PRODUCER_NAME:
            from tools.okx_overnight import f4producer_contract as qualification
            qualification.failed_proof(ROOT)
            assert {p.parent.name for p in starts}==({'native-98-2g','native-99-1g','native-100-2g','native-101-1g'} if attempt==102
                else {'native-98-2g','native-99-1g','native-100-2g','native-101-1g','native-102-2g'})
            if attempt==102:return None
            assert attempt==103
            first=folder_for(102,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.CACHED_NAME:
            from tools.okx_overnight import f4cached_witness as qualification
            evidence=qualification.retained(ROOT)
            receipt=json.loads(read(ROOT/'cached-witness-qualification.json'))
            assert sha(approved.finite.encoded(evidence))==receipt['authority']['retained_sha256']
            assert {p.parent.name for p in starts}==({'native-98-2g','native-99-1g'} if attempt==100
                else {'native-98-2g','native-99-1g','native-100-2g'})
            if attempt==100:return None
            assert attempt==101
            first=folder_for(100,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.CLOSEOUT_NAME:
            from tools.okx_overnight import f4prep_closeout_control as control
            evidence=control.retained()
            receipt=json.loads(read(ROOT/'authority.json'))
            assert sha(approved.finite.encoded(evidence))==receipt['authority']['retained_sha256']
            assert len(starts)==(0 if attempt==98 else 1)
            if attempt==98:return None
            assert attempt==99
            first=folder_for(98,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name'] in f4r_context.CLOCK_CONTEXTS:
            from tools.okx_overnight.f4clock_control import retained,corrective_ready
            evidence=retained();appended=json.loads(read(ROOT/'authority.json'))
            assert sha(approved.finite.encoded(evidence))==appended['authority']['retained_sha256']
            if CONTEXT['name']==f4r_context.HOLD_JOIN_NAME:
                from tools.okx_overnight import f4hold_join as join
                receipt=json.loads(read(ROOT/'hold-join-qualification.json'))
                assert sha(approved.finite.encoded(join.retained(ROOT)))==receipt['authority']['retained_sha256']
                assert len(starts)==(2 if attempt==96 else 3)
                if attempt==96:return None
                assert attempt==97
                first=folder_for(96,2);value=json.loads(read(first/'result.json'))
                assert value['status']=='PASS' and value['failure'] is None
                return first
            first_no=92 if CONTEXT['name'] in f4r_context.CLOCK_INITIAL_CONTEXTS else 94
            if attempt==first_no:
                if first_no==92:assert not starts
                else:corrective_ready(ROOT)
                return None
            assert attempt==first_no+1 and len(starts)==(1 if first_no==92 else
                len([p for p in starts if p.parent.name.startswith(('native-92-','native-93-'))])+1)
            first=folder_for(first_no,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.PINJOIN_NAME:
            from tools.okx_overnight.f4pinjoin_control import retained
            evidence=retained();appended=json.loads(read(ROOT/'authority.json'))
            assert sha(approved.finite.encoded(evidence))==appended['authority']['retained_sha256']
            assert len(starts)==(0 if attempt==90 else 1)
            if attempt==90:return None
            assert attempt==91
            first=folder_for(90,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.COMMISSION_REQUAL_NAME:
            from tools.okx_overnight.f4commission_requal import retained
            evidence=retained(ROOT)
            appended=json.loads(read(ROOT/'requalification-authority.json'))
            assert sha(approved.finite.encoded(evidence))==appended['authority']['retained_sha256']
            assert len(starts)==(2 if attempt==88 else 3)
            if attempt==88:return None
            assert attempt==89
            first=folder_for(88,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        first_no=86 if CONTEXT['name']==f4r_context.COMMISSION_CORRECTED_NAME else 84
        if attempt==first_no:
            if first_no==84:assert not starts
            else:
                if starts:
                    assert 1<=len(starts)<=2
                    assert any(json.loads(read(p.parent/'result.json'))['status']!='PASS' for p in starts)
                    assert all((p.parent/'inspect.json').is_file() for p in starts)
                else:
                    # A pre-start host refusal is not a fabricated failed
                    # container. Retain its source/config/receipt untouched.
                    first=ROOT/'native-84-2g'
                    assert sha(read(first/'config.json'))=='5930df9bb1954ceb2bb2b7a290d6a97423c3ad96aadc30722cad437ee6b644c7'
                    assert sha(read(first/'source.zip'))=='97797c1e1cf4ad11ef7ba1f910813ead459f2239fa02caac90cdd1b7c32c3ce9'
                    witness=json.loads(read(first/'system310-preflight.json'))
                    assert witness['source_zip_sha256']=='97797c1e1cf4ad11ef7ba1f910813ead459f2239fa02caac90cdd1b7c32c3ce9'
                    assert witness['status']=='FROZEN_SYSTEM_METADATA_PASS_NOT_COMMISSIONING'
                    assert not any((first/v).exists() for v in ('native-start-intent.json','launch.json','result.json'))
                    assert not list(ROOT.glob('full-density-*/*/created.json'))
            return None
        assert attempt==first_no+1
        first=folder_for(first_no,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.OFFLINE_CONTEXTS:
        assert not CONTEXT['stage'].exists()
        starts=list(ROOT.glob('native-*-*g/native-start-intent.json'))
        if CONTEXT['name'] in f4r_context.UNION_CONTEXTS:
            first_no=82 if CONTEXT['name']==f4r_context.UNION_CORRECTED_NAME else 80
            if attempt==first_no:
                if first_no==80:assert not starts
                else:
                    assert 1<=len(starts)<=2
                    prior=[json.loads(read(p.parent/'result.json')) for p in starts]
                    assert any(v['status']!='PASS' for v in prior)
                    assert all((p.parent/'inspect.json').is_file() for p in starts)
                return None
            assert attempt==first_no+1
            first=folder_for(first_no,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.COST_NAME:
            if attempt==78:
                assert not starts
                return None
            assert attempt==79 and len(starts)==1
            first=folder_for(78,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.VERIFIED_V2_NAME:
            if attempt==76:
                assert not starts
                return None
            assert attempt==77 and len(starts)==1
            first=folder_for(76,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.NAME_NAME:
            if attempt==70:
                assert not starts
                return None
            assert attempt==71 and len(starts)==1
            first=folder_for(70,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name'] in (f4r_context.ACK_NAME,f4r_context.NAME_NAME):
            if attempt==68:
                assert not starts
                return None
            assert attempt==69 and len(starts)==1
            first=folder_for(68,2);value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if attempt==64:
            assert CONTEXT['name']==f4r_context.GUARD_NAME and not starts
            return None
        if attempt==66:
            assert CONTEXT['name']==f4r_context.GUARD_CORRECTED_NAME
            assert not list(ROOT.glob('full-density-*/*/intent.json'))
            first=json.loads(read(ROOT/'native-64-2g/result.json'))
            if first['status']=='PASS':
                second=json.loads(read(ROOT/'native-65-1g/result.json'))
                if second['status']=='PASS':
                    stopped=json.loads(read(ROOT/'pre-matching-stop.json'))
                    assert stopped['reason']=='KeyError: origin importing f4_production18_runtime from f4_production18_control'
                    assert stopped['source_zip_sha256']==first['source_zip_sha256']==second['source_zip_sha256']
                    assert stopped['matching_intents']==stopped['matching_starts']==0 and len(starts)==2
                else:assert second['status']=='STOP_RETAINED'
            else:assert first['status']=='STOP_RETAINED'
            assert len(starts) in (1,2)
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name']==f4r_context.FIT_NAME:
        from tools.okx_overnight import f4fit_authority as final
        old=approved.activation.RUN/final.parent.ROOT_NAME
        assert not CONTEXT['stage'].exists()
        assert len(list(old.glob('native-*-*g/native-start-intent.json')))==7
        assert not (old/'native-59-1g').exists()
        if attempt==62:
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        first=ROOT/'native-62-2g';value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
        assert not CONTEXT['stage'].exists()
        probe=json.loads(read(ROOT/'probe/completion.json'))
        assert probe['status']=='SOURCE_PROBE_PASS_NOT_COMMISSIONING'
        if CONTEXT['name']==f4r_context.GAP_ARGV_NAME:
            from tools.okx_overnight import f4gap_argv_authority as argv_authority
            import sqlite3
            with sqlite3.connect((approved.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
                argv_authority.authority(db)
            if attempt==60:
                assert len(list(ROOT.glob('native-*-*g/native-start-intent.json')))==5
                return None
            first=ROOT/'native-60-2g';value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if CONTEXT['name']==f4r_context.GAP_PIN_NAME:
            from tools.okx_overnight import f4gap_native_final as final
            import sqlite3
            with sqlite3.connect((approved.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
                final.authority(db)
            if attempt==58:
                assert len(list(ROOT.glob('native-*-*g/native-start-intent.json')))==4
                return None
            first=ROOT/'native-58-2g';value=json.loads(read(first/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
            return first
        if attempt==54:
            assert CONTEXT['name']==f4r_context.GAP_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==56:
            assert CONTEXT['name']==f4r_context.GAP_CORRECTED_NAME
            values=[json.loads(read(p.parent/'result.json')) for p in ROOT.glob('native-5[45]-*g/native-start-intent.json')]
            assert values and all(v['status'] in {'PASS','STOP_RETAINED'} for v in values)
            correction=json.loads(read(ROOT/'pre-market-source-correction.json'))
            assert correction['status']=='F4GAP_ONE_PRE_MARKET_SOURCE_CORRECTION'
            assert correction['provider_requests']==correction['market_starts']==0
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.PIN_CONTEXTS:
        assert not CONTEXT['stage'].exists()
        terminal=json.loads(read(ROOT/'predecessor-proof.json'))
        assert terminal['schema']=='HMD_F4_PIN_QUIESCENT_PREP_ACTIVATION_V1'
        if attempt==50:
            assert CONTEXT['name']==f4r_context.PIN_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==52:
            assert CONTEXT['name']==f4r_context.PIN_CORRECTED_NAME
            values=[json.loads(read(p.parent/'result.json')) for p in ROOT.glob('native-5[01]-*g/native-start-intent.json')]
            assert values and all(v['status'] in {'PASS','STOP_RETAINED'} for v in values)
            stop=json.loads(read(ROOT/'pre-market-source-correction.json'))
            assert stop['status']=='PIN_CONTRACT_ONE_PRE_WORK_CORRECTION'
            assert stop['provider_requests']==stop['market_starts']==0
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name']==f4r_context.RECEIPT_NAME:
        assert not CONTEXT['stage'].exists()
        terminal=json.loads(read(ROOT/'predecessor-full-terminal.json'))
        assert terminal['status']=='RECEIPT_OLD_PREP_FULL_DEBT_RETAINED_ZERO_NEW_WORK'
        if attempt==48:
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        first=folder_for(48,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.UNIVERSE_CONTEXTS:
        assert not CONTEXT['stage'].exists()
        terminal=json.loads(read(ROOT/'predecessor-full-terminal.json'))
        assert terminal['status']=='FULL_UNIVERSE_PREDECESSOR_FULL_DEBT_RETAINED_ZERO_NETWORK'
        if attempt==44:
            assert CONTEXT['name']==f4r_context.FULL_UNIVERSE_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==46:
            assert CONTEXT['name']==f4r_context.FULL_UNIVERSE_CORRECTED_NAME
            values=[json.loads(read(p.parent/'result.json')) for p in ROOT.glob('native-4[45]-*g/native-start-intent.json')]
            assert values and all(v['status'] in {'PASS','STOP_RETAINED'} for v in values)
            # The single correction may fix native, full-density or FIT, but
            # must have a retained pre-Work diagnosis and never a Work start.
            stop=json.loads(read(ROOT/'pre-market-source-correction.json'))
            assert stop['status']=='FULL_UNIVERSE_ONE_PRE_WORK_CORRECTION'
            assert stop['provider_requests']==stop['market_starts']==0
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.JOURNAL_CONTEXTS:
        assert not CONTEXT['stage'].exists()
        terminal=json.loads(read(ROOT/'predecessor-full-terminal.json'))
        assert terminal['status']=='JOURNAL_PREDECESSOR_FULL_DEBT_RETAINED_ACTUAL_TRAFFIC'
        if attempt==40:
            assert CONTEXT['name']==f4r_context.JOURNAL_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==42:
            assert CONTEXT['name']==f4r_context.JOURNAL_CORRECTED_NAME
            values=[json.loads(read(p.parent/'result.json')) for p in ROOT.glob('native-4[01]-*g/native-start-intent.json')]
            if not values:
                stop=json.loads(read(ROOT/'pre-market-source-correction.json'))
                old=ROOT/'native-40-2g'
                assert stop['status']=='PRE_START_WITHDRAWN_TECHNICAL_CORRECTION_NO_CONTAINER_NO_PROVIDER'
                assert stop['config_sha256']==sha(read(old/'config.json'))
                assert stop['source_zip_sha256']==sha(read(old/'source.zip'))
                assert stop['provider_requests']==stop['container_starts']==0
                assert stop['reason']=='F4_PROTOCOL_EXACT_METADATA_CONTEXT'
                assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            else:assert any(v['status']=='STOP_RETAINED' for v in values)
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
        assert not (approved.activation.RUN/'f4-stage-5').exists()
        terminal=json.loads(read(ROOT/'m5-full-terminal.json'))
        assert terminal['status']=='M5_FULL_DEBIT_RETAINED_NO_PROVIDER'
        if attempt==36:
            assert CONTEXT['name']==f4r_context.NOW_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==38:
            assert CONTEXT['name']==f4r_context.NOW_CORRECTED_NAME
            values=[json.loads(read(p.parent/'result.json')) for p in ROOT.glob('native-3[67]-*g/native-start-intent.json')]
            if not values:
                # One pre-provider correction is also legitimate BEFORE a
                # container start. Retain the withdrawn immutable freeze; do
                # not fabricate a native FAIL or reuse its initial starts.
                stop=json.loads(read(ROOT/'pre-market-source-correction.json'))
                old=ROOT/'native-36-2g'
                assert stop['status']=='PRE_START_WITHDRAWN_TECHNICAL_CORRECTION_NO_CONTAINER_NO_PROVIDER'
                assert stop['config_sha256']==sha(read(old/'config.json'))
                assert stop['source_zip_sha256']==sha(read(old/'source.zip'))
                assert stop['provider_requests']==stop['container_starts']==0
                assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            else:assert any(v['status']=='STOP_RETAINED' for v in values)
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.M5_CONTEXTS:
        assert not (approved.activation.RUN/'f4-stage-4').exists()
        old=approved.activation.RUN/'f4complete-m4-20261119-v1'
        terminal=json.loads(read(old/'terminal-stop/terminal.json'))
        assert terminal['status']=='M4_BLOCKED_FULL_CHARGES_RETAINED_NO_PENDING'
        assert terminal['source_zip_sha256']=='bab1ebee567a8e07a1562e1a7e82fb0998e82857193d8ffbafaedcb1d2da4c05'
        assert terminal['provider_requests']==0 and terminal['automatic_retry'] is False
        assert len(list((approved.activation.RUN/'f4complete-20261119-v1').glob('native-*-*g/native-start-intent.json')))==9
        assert len(list(old.glob('native-*-*g/native-start-intent.json')))==2
        assert json.loads(read(old/'host-profile-fixture/terminal.json'))['status']=='PASS_ACTUAL_NORMAL_SCOPE_NOT_COMMISSIONING'
        if attempt==32:
            assert CONTEXT['name']==f4r_context.COMPLETE_M5_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==34:
            assert CONTEXT['name']==f4r_context.COMPLETE_M5_CORRECTED_NAME
            initial=json.loads(read(folder_for(32,2)/'result.json'))
            failed=(json.loads(read(folder_for(33,1)/'result.json')) if initial['status']=='PASS' else initial)
            assert failed['status']=='STOP_RETAINED' and failed['failure'] is not None
            assert not (ROOT/'whole-mode-measurement-m5').exists()
            return None
        first=folder_for(attempt-1,2);result=json.loads(read(first/'result.json'))
        assert result['status']=='PASS' and result['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.M4_CONTEXTS:
        assert not (approved.activation.RUN/'f4-stage-3').exists()
        retained=approved.activation.RUN/'f4complete-20261119-v1'
        assert len(list(retained.glob('native-*-*g/native-start-intent.json')))==9
        fixture=json.loads(read(ROOT/'host-profile-fixture/terminal.json'))
        assert fixture['status']=='PASS_ACTUAL_NORMAL_SCOPE_NOT_COMMISSIONING'
        if attempt==28:
            assert CONTEXT['name']==f4r_context.COMPLETE_M4_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==30:
            assert CONTEXT['name']==f4r_context.COMPLETE_M4_CORRECTED_NAME
            initial=folder_for(28,2)
            if not (initial/'native-start-intent.json').exists():
                from tools.okx_overnight.f4_m4_correction import defect
                stopped=defect(read(initial/'source.zip'),json.loads(read(initial/'config.json')))
                receipt=initial/'prestart-stop.json'
                if receipt.exists():assert json.loads(read(receipt))==stopped
                else:exclusive_json(receipt,stopped)
                assert not (folder_for(29,1)/'native-start-intent.json').exists()
            else:
                first=json.loads(read(initial/'result.json'))
                if first['status']=='PASS':
                    assert json.loads(read(folder_for(29,1)/'result.json'))['status']=='STOP_RETAINED'
                else:assert first['status']=='STOP_RETAINED'
            assert not (ROOT/'whole-mode-measurement-m4').exists()
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert value['status']=='PASS' and value['failure'] is None
        return first
    if CONTEXT['name'] in f4r_context.COMPLETE_CONTEXTS:
        from tools.okx_overnight import f4complete_authority as complete
        assert sha(read(approved.activation.RUN/'f4finish-20261119-v1/completion.json'))==complete.COMPLETION
        assert not (approved.activation.RUN/'f4-stage-2').exists()
        if attempt==26:
            from tools.okx_overnight import f4complete_m3_authority as correction
            assert CONTEXT['name']==f4r_context.COMPLETE_M3_NAME
            correction.retained(ROOT)
            assert not (ROOT/'whole-mode-measurement-m2').exists()
            assert not (folder_for(19,1)/'native-start-intent.json').exists()
            assert len(list(ROOT.glob('native-*-*g/native-start-intent.json')))==7
            fixture=json.loads(read(ROOT/'m3-manager-fixture/terminal.json'))
            assert fixture['status']=='PASS_OFFLINE_MANAGER_LIFECYCLE_NOT_COMMISSIONING'
            assert (ROOT/'m3-manager-fixture/manager-release.json').exists()
            return None
        if attempt==24:
            from tools.okx_overnight import f4complete_m2_authority as correction
            assert CONTEXT['name']==f4r_context.COMPLETE_M2_NAME
            correction.retained(ROOT)
            assert not (ROOT/'whole-mode-measurement-m1').exists()
            assert not (folder_for(19,1)/'native-start-intent.json').exists()
            assert len(list(ROOT.glob('native-*-*g/native-start-intent.json')))==5
            return None
        if attempt==22:
            from tools.okx_overnight import f4complete_m_authority as correction
            assert CONTEXT['name']==f4r_context.COMPLETE_M_NAME
            correction.retained(ROOT)
            assert not (folder_for(19,1)/'native-start-intent.json').exists()
            assert len(list(ROOT.glob('native-*-*g/native-start-intent.json')))==3
            return None
        if attempt==18:
            assert CONTEXT['name']==f4r_context.COMPLETE_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==20:
            assert CONTEXT['name']==f4r_context.COMPLETE_CORRECTED_NAME
            values=[]
            for number,memory in ((18,2),(19,1)):
                path=folder_for(number,memory)
                if (path/'native-start-intent.json').exists():
                    values.append(json.loads(read(path/'result.json')))
            assert values
            assert all(v['status'] in ('PASS','STOP_RETAINED') for v in values)
            if not any(v['status']=='STOP_RETAINED' for v in values):
                # A genuine later PRE-MARKET gate may reveal a technical
                # defect after native PASS. Preserve PASS, authenticate the
                # precise frozen defect, and record a DISTINCT stop gate.
                from tools.okx_overnight.f4complete_correction import defect
                stop=defect(read(folder_for(18,2)/'source.zip'))
                receipt=ROOT/'pre-market-technical-stop.json'
                if receipt.exists():assert json.loads(read(receipt))==stop
                else:exclusive_json(receipt,stop)
            assert not (folder_for(20,2)/'native-start-intent.json').exists()
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert (first/'native-start-intent.json').exists() and value['status']=='PASS' and value['failure'] is None
        assert value['report']['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
        return first
    if CONTEXT['name'] in (f4r_context.FINISH_NAME,f4r_context.FINISH_CORRECTED_NAME):
        from tools.okx_overnight import f4finish_authority as finish
        base=approved.activation.RUN/'f4rm-20261119-v1'
        assert sha(read(base/'completion.json'))==finish.COMPLETION
        assert not (approved.activation.RUN/'f4-stage-2').exists()
        if attempt==14:
            assert CONTEXT['name']==f4r_context.FINISH_NAME
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        if attempt==16:
            assert CONTEXT['name']==f4r_context.FINISH_CORRECTED_NAME
            values=[]
            for number,memory in ((14,2),(15,1)):
                path=folder_for(number,memory)
                if (path/'native-start-intent.json').exists():
                    values.append(json.loads(read(path/'result.json')))
            assert values and any(v['status']=='STOP_RETAINED' for v in values)
            assert all(v['status'] in ('PASS','STOP_RETAINED') for v in values)
            assert not (folder_for(16,2)/'native-start-intent.json').exists()
            return None
        first=folder_for(attempt-1,2);value=json.loads(read(first/'result.json'))
        assert (first/'native-start-intent.json').exists() and value['status']=='PASS' and value['failure'] is None
        assert value['report']['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
        return first
    if CONTEXT['name']==f4r_context.RM_NAME:
        from tools.okx_overnight import f4rm_authority as rm
        base=approved.activation.RUN/'f4r-20261119-v1'
        assert sha(read(base/'completion.json'))==rm.COMPLETION
        for name in ('native-10-2g','native-11-1g'):
            value=json.loads(read(base/name/'result.json'))
            assert value['status']=='PASS' and value['failure'] is None
        if attempt==12:
            assert not list(ROOT.glob('native-*-*g/native-start-intent.json'))
            return None
        first=folder_for(12,2);value=json.loads(read(first/'result.json'))
        assert (first/'native-start-intent.json').is_file()
        assert value['status']=='PASS' and value['failure'] is None
        assert value['report']['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
        return first
    old=approved.activation.RUN/'f4-production-completion-20261118-v1'
    for number in range(1,8):
        found=list(old.glob('native-%d-*g/native-start-intent.json'%number))
        assert len(found)==1
        value=json.loads(read(found[0].parent/'result.json'))
        assert value['status'] in {'PASS','STOP_RETAINED'}
    if attempt==8:return None
    def result(number,memory):
        folder=folder_for(number,memory)
        assert (folder/'native-start-intent.json').is_file()
        return folder,json.loads(read(folder/'result.json'))
    if attempt==10:
        _,first=result(8,2)
        second=folder_for(9,1)
        if first['status']=='PASS':
            _,lower=result(9,1);assert lower['status']=='STOP_RETAINED'
        else:assert first['status']=='STOP_RETAINED' and not (second/'native-start-intent.json').exists()
        return None
    first,value=result(attempt-1,2)
    assert value['status']=='PASS' and value['failure'] is None
    assert value['report']['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
    return first


def freeze(attempt=1, memory_gib=2):
    """Source/config freeze only. Printed hashes require a separate card commit."""
    resource.setrlimit(resource.RLIMIT_CPU, (55, 60))
    if CONTEXT and CONTEXT['name'] in f4r_context.QUALIFICATION_CONTEXTS:
        from tools.okx_overnight.f4_host_profile import enforce
        enforce()
    approved.authority(); assert attempt<=count.maximum()
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        from tools.okx_overnight.f4finish_preflight import require_possible
        require_possible(policy=f4r_context.authority_module(CONTEXT['name']))
        if CONTEXT['name']==f4r_context.COMPLETE_M2_NAME:
            from tools.okx_overnight.f4complete_measurement_budget import preflight_m2
            preflight_m2(ROOT,approved.activation.PHYSICAL/'storage',before_native=True)
        if CONTEXT['name']==f4r_context.COMPLETE_M3_NAME:
            from tools.okx_overnight.f4complete_measurement_budget import preflight_m3
            preflight_m3(ROOT,approved.activation.PHYSICAL/'storage',before_native=True)
    previous_result = prior(attempt, memory_gib)
    folder = folder_for(attempt, memory_gib); assert not folder.exists()
    previous = json.loads(read(approved.activation.RUN/'f4-whole-old-measure-20261118-v1/config.json'))
    selectors = list(dict.fromkeys(list(previous['params']['classes'])+list(NEW)))
    if CONTEXT and CONTEXT['name'] in f4r_context.QUALIFICATION_CONTEXTS:
        selectors+=['tests.test_okx_f4_guard_path']
    head = call(['git', 'rev-parse', 'HEAD']).decode().strip()
    # Re-walk ALL previous members too: an old root can now import a new
    # module, which cannot be omitted merely because its filename was absent
    # from the earlier source map.
    roots = list(SOURCE_ROOTS)+list(previous['source_sha256'])+[
        name.replace('.', '/')+'.py' for name in NEW]
    if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS):
        # Full transitive closure of EVERY retained selector and all explicit
        # dynamic production roots. Only unreferenced completed measurement
        # entrypoints are no longer arbitrary roots; no test/source transform.
        roots=list(SOURCE_ROOTS)+['primus/__init__.py','primus/historical_market_data/__init__.py',
            'collectors/okx/liquidity_pilot/reader_candidate.py']
        for selector in selectors:
            parts=selector.split('.')
            for size in range(len(parts),0,-1):
                path='/'.join(parts[:size])+'.py'
                if (REPO/path).is_file():roots.append(path);break
            else:raise AssertionError('F4M5_EVERY_PREVIOUS_SELECTOR_MUST_HAVE_SOURCE')
    # Explicit roots supply dynamically selected worker/controller entry points.
    # No local source is imported to invent a qualification or expected count.
    expansion=f4r_context.expanded_cap(CONTEXT['name'] if CONTEXT else '')
    extra = closure(REPO, roots,expanded_cap=expansion)
    for name, raw in extra.items(): assert call(['git', 'show', head+':'+name]) == raw, name
    names=(set(extra) if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS)
        else set(previous['source_sha256']) | set(extra))
    files = {name:call(['git', 'show', head+':'+name]) for name in sorted(names)}
    raw, members = pack(files,expanded_cap=expansion); pin = sha(raw)
    ids = selector_ids(files, selectors)
    if CONTEXT and CONTEXT['name'] in f4r_context.REWINDOW_CONTEXTS:
        from collections import Counter
        policy=f4r_context.authority_module(CONTEXT['name'])
        with approved.sqlite3.connect((approved.activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
            qualification,_=policy.authority(db)
            if CONTEXT['name'] in f4r_context.METADATA_CONTEXTS:
                qualification,_=policy.executable_qualification(db)
            if CONTEXT['name']==f4r_context.REWINDOW_CORRECTED_NAME:
                qualification,_=policy.correction(db,parent_sha256=policy.authority(db)[1])
        for name,raw_member in files.items():
            assert call(['git','show',qualification['source_commit']+':'+name])==raw_member,'F4REWINDOW_SAME_COMMITTED_SOURCE'
        retained=json.loads(read(f4r_context.CONTROL/policy.OLD_ROOT_NAME/'native-102-2g/config.json'))['params']['expected_test_ids']
        assert len(retained)==1326 and not (Counter(retained)-Counter(ids)),'F4REWINDOW_ALL1326_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.WINDOW_CONTEXTS:
            retained=json.loads(read(f4r_context.CONTROL/policy.parent.ROOT_NAME/'native-106-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1345 and not (Counter(retained)-Counter(ids)),'F4WINDOW_ALL1345_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.SINGLE_CONTEXTS:
            retained=json.loads(read(f4r_context.CONTROL/policy.PREDECESSOR_ROOT/'native-110-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1374 and not (Counter(retained)-Counter(ids)),'F4SINGLE_ALL1374_IDS_RETAINED'
        if CONTEXT['name']==f4r_context.BINDING_NAME:
            retained=json.loads(read(f4r_context.CONTROL/policy.CORRECTED_ROOT/'native-114-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1439 and not (Counter(retained)-Counter(ids)),'F4BIND_ALL1439_IDS_RETAINED'
        if CONTEXT['name']==f4r_context.REPLACEMENT_NAME:
            retained=json.loads(read(f4r_context.CONTROL/policy.parent.ROOT_NAME/'native-116-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1460 and not (Counter(retained)-Counter(ids)),'F4REPLACE_ALL1460_IDS_RETAINED'
        if CONTEXT['name']==f4r_context.UTC_NAME:
            retained=json.loads(read(f4r_context.CONTROL/policy.parent.ROOT_NAME/'native-118-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1473 and not (Counter(retained)-Counter(ids)),'F4UTC_ALL1473_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.CACHE_CONTEXTS:
            utc_root=(policy.UTC_ROOT_NAME if CONTEXT['name'] in (f4r_context.PREFREEZE_NAME,
                *f4r_context.DATED_CONTEXTS) else policy.parent.ROOT_NAME)
            retained=json.loads(read(f4r_context.CONTROL/utc_root/'native-120-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1531 and not (Counter(retained)-Counter(ids)),'F4CACHE_ALL1531_EXECUTIONS_RETAINED'
            required=('tests.test_okx_f4utc_authority.UTCDeadlineCacheTests.',
                'tests.test_okx_f4_utc_cache_requalification_plan.',
                'tests.test_okx_f4cache_authority.','tests.test_okx_f4cache_control.')
            assert all(any(v.startswith(prefix) for v in ids) for prefix in required), 'F4CACHE_ALL_NEW_REGRESSIONS_REQUIRED'
        if CONTEXT['name'] in f4r_context.FASTPATH_CONTEXTS:
            from tools.okx_overnight import f4dated_recovery as old_qualification
            retained=json.loads(read(f4r_context.CONTROL/old_qualification.ROOT_NAME/'native-126-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1641 and not (Counter(retained)-Counter(ids)), 'F4FASTPATH_ALL1641_IDS_RETAINED'
        if CONTEXT['name'] in (f4r_context.MIRROR_NAME,*f4r_context.CPU_CONTEXTS):
            from tools.okx_overnight import f4fastpath as retained_policy
            retained=json.loads(read(f4r_context.CONTROL/retained_policy.ROOT_NAME/'native-128-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1665 and not (Counter(retained)-Counter(ids)), 'F4MIRROR_ALL1665_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.CPU_CONTEXTS:
            from tools.okx_overnight import f4mirror as retained_policy
            retained=json.loads(read(f4r_context.CONTROL/retained_policy.ROOT_NAME/'native-130-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1675 and not (Counter(retained)-Counter(ids)), 'F4CPU_ALL1675_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.CPU_CLOCK_CONTEXTS:
            from tools.okx_overnight import f4cpu as retained_policy
            retained=json.loads(read(f4r_context.CONTROL/retained_policy.ROOT_NAME/'native-132-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1692 and not (Counter(retained)-Counter(ids)), 'F4CPUCLOCK_ALL1692_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.CPU_REPAIR_CONTEXTS:
            from tools.okx_overnight import f4cpuclock as retained_policy
            retained=json.loads(read(f4r_context.CONTROL/retained_policy.ROOT_NAME/'native-132-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1701 and not (Counter(retained)-Counter(ids)), 'F4CLOCK_REPAIR_ALL1701_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.EXACT_CONTEXTS:
            from tools.okx_overnight import f4binding_continuation as retained_policy
            retained=json.loads(read(f4r_context.CONTROL/retained_policy.ROOT_NAME/'native-134-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1730 and not (Counter(retained)-Counter(ids)), 'F4EXACT_ALL1730_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.DISK_CONTEXTS:
            from tools.okx_overnight import f4exact as retained_policy
            retained=json.loads(read(f4r_context.CONTROL/retained_policy.ROOT_NAME/'native-136-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1747 and not (Counter(retained)-Counter(ids)), 'F4DISK_ALL1747_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.METADATA_LINEAGE:
            from tools.okx_overnight import f4disk as retained_policy
            retained=json.loads(read(f4r_context.CONTROL/retained_policy.ROOT_NAME/'native-138-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1760 and len(ids)>=1770 and not (Counter(retained)-Counter(ids)), 'F4META_ALL1760_PLUS10_IDS_RETAINED'
        if CONTEXT['name'] in f4r_context.CLOSEOUT_LINEAGE:
            from tools.okx_overnight import f4closeout28
            retained=json.loads(read(f4r_context.CONTROL/f4closeout28.parent.ROOT_NAME/'correction/native-142-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1786 and not (Counter(retained)-Counter(ids)), 'F4C28_ALL1786_IDS_RETAINED'
        if CONTEXT['name']==f4r_context.REENTRY_NAME:
            retained=json.loads(read(f4r_context.CONTROL/policy.parent.ROOT_NAME/'native-144-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1792 and not (Counter(retained)-Counter(ids)), 'F4REENTRY_ALL1792_IDS_RETAINED'
    if CONTEXT and CONTEXT['name']==f4r_context.PRODUCER_NAME:
        from collections import Counter
        qualification=json.loads(read(ROOT/'producer-contract-qualification.json'))['authority']
        for name,raw_member in files.items():
            assert call(['git','show',qualification['source_commit']+':'+name])==raw_member,'F4PRODUCER_SAME_COMMITTED_SOURCE'
        retained=json.loads(read(ROOT/'native-100-2g/config.json'))['params']['expected_test_ids']
        assert len(retained)==1313 and not (Counter(retained)-Counter(ids)),'F4PRODUCER_ALL1313_IDS_RETAINED'
    if CONTEXT and CONTEXT['name']==f4r_context.CACHED_NAME:
        from collections import Counter
        qualification=json.loads(read(ROOT/'cached-witness-qualification.json'))['authority']
        for name,raw_member in files.items():
            assert call(['git','show',qualification['source_commit']+':'+name])==raw_member,\
                'F4CACHE_SAME_COMMITTED_SOURCE'
        retained=json.loads(read(ROOT/'native-98-2g/config.json'))['params']['expected_test_ids']
        assert len(retained)==1298 and not (Counter(retained)-Counter(ids)),'F4CACHE_ALL1298_IDS_RETAINED'
    if CONTEXT and CONTEXT['name']==f4r_context.CLOSEOUT_NAME:
        from collections import Counter
        qualification=json.loads(read(ROOT/'authority.json'))['authority']
        for name,raw_member in files.items():
            assert call(['git','show',qualification['source_commit']+':'+name])==raw_member,\
                'F4CLOSEOUT_SAME_COMMITTED_SOURCE'
        old_root=ROOT.parent/f4r_context.authority_module(CONTEXT['name']).OLD_ROOT_NAME
        retained=json.loads(read(old_root/'native-96-2g/config.json'))['params']['expected_test_ids']
        assert len(retained)==1278 and not (Counter(retained)-Counter(ids)),\
            'F4CLOSEOUT_ALL1278_IDS_RETAINED'
    if CONTEXT and CONTEXT['name']==f4r_context.HOLD_JOIN_NAME:
        from collections import Counter
        qualification=json.loads(read(ROOT/'hold-join-qualification.json'))['authority']
        for name,raw_member in files.items():
            assert call(['git','show',qualification['source_commit']+':'+name])==raw_member,\
                'F4HOLD_SAME_COMMITTED_FINAL_SOURCE'
        retained=json.loads(read(ROOT/'native-94-2g/config.json'))['params']['expected_test_ids']
        assert len(retained)==1262 and not (Counter(retained)-Counter(ids)),'F4HOLD_RETAIN_ALL1262_IDS'
    if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        from collections import Counter
        retained=json.loads(read(approved.activation.RUN/'f4-whole-union-qualification-20261122-v1/native-80-2g/config.json'))['params']['expected_test_ids']
        assert len(retained)==1173 and not (Counter(retained)-Counter(ids)),'F4COMMISSION_RETAIN_1173_MULTISET'
        assert json.loads(read(ROOT/'host-names-preflight.json'))['absent'] is True
    if CONTEXT and CONTEXT['name'] in f4r_context.OFFLINE_CONTEXTS:
        from collections import Counter
        retained=json.loads(read(approved.activation.RUN/'f4-fit-accounting-final-20261121-v1/native-62-2g/config.json'))['params']['expected_test_ids']
        assert len(retained)==1097 and not (Counter(retained)-Counter(ids)),'F4GUARD_RETAIN_1097_MULTISET'
        if CONTEXT['name'] in f4r_context.UNION_CONTEXTS:
            retained=json.loads(read(approved.activation.RUN/'f4-guard-cost-completion-20261122-v1/native-78-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1160 and not (Counter(retained)-Counter(ids)),'F4UNION_RETAIN_1160_MULTISET'
            assert json.loads(read(ROOT/'host-names-preflight.json'))['absent'] is True
        if CONTEXT['name']==f4r_context.COST_NAME:
            retained=json.loads(read(approved.activation.RUN/'f4-sqlite-verified-matching-20261121-v2/native-76-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1143 and not (Counter(retained)-Counter(ids)),'F4COST_RETAIN_1143_MULTISET'
            assert json.loads(read(ROOT/'host-names-preflight.json'))['absent'] is True
            probe=json.loads(read(ROOT/'probe-pass.json'))
            assert probe['status']=='PASS' and probe['oracle_pass'] and probe['savings']>=.25
        if CONTEXT['name']==f4r_context.VERIFIED_V2_NAME:
            retained=json.loads(read(approved.activation.RUN/'f4-matching-name-isolation-20261121-v1/native-70-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1122 and not (Counter(retained)-Counter(ids)),'F4V2_RETAIN_1122_MULTISET'
            assert json.loads(read(ROOT/'host-names-preflight.json'))['absent'] is True
        if CONTEXT['name']==f4r_context.ACK_NAME:
            retained=json.loads(read(approved.activation.RUN/'f4-guard-path-repair-20261121-v1/native-66-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1111 and not (Counter(retained)-Counter(ids)),'F4ACK_RETAIN_1111_MULTISET'
        if CONTEXT['name']==f4r_context.NAME_NAME:
            retained=json.loads(read(approved.activation.RUN/'f4-ack-snapshot-repair-20261121-v1/native-68-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1119 and not (Counter(retained)-Counter(ids)),'F4NAME_RETAIN_1119_MULTISET'
            assert json.loads(read(ROOT/'host-names-preflight.json'))['absent'] is True
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        prior_config=read(approved.activation.RUN/'f4rm-20261119-v1/native-12-2g/config.json')
        assert sha(prior_config)=='2ac58fca003ede64fef7907848d69b9454ec6e10a29c0fe274f65c12a4630b09'
        retained=json.loads(prior_config)['params']['expected_test_ids']
        assert len(retained)==744 and set(retained)<=set(ids),'F4FINISH_RETAIN_ALL_744_IDS'
        if CONTEXT['name']==f4r_context.COMPLETE_M_NAME:
            retained=json.loads(read(ROOT/'native-20-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==802 and set(retained)<=set(ids),'F4COMPLETE_M_RETAIN_ALL_802_IDS'
        if CONTEXT['name']==f4r_context.COMPLETE_M2_NAME:
            retained=json.loads(read(ROOT/'native-22-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==808 and set(retained)<=set(ids),'F4COMPLETE_M2_RETAIN_ALL_808_IDS'
        if CONTEXT['name']==f4r_context.COMPLETE_M3_NAME:
            retained=json.loads(read(ROOT/'native-24-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==815 and set(retained)<=set(ids),'F4COMPLETE_M3_RETAIN_ALL_815_IDS'
        if CONTEXT['name'] in f4r_context.M4_CONTEXTS:
            retained=json.loads(read(approved.activation.RUN/'f4complete-20261119-v1/native-26-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==826 and set(retained)<=set(ids),'F4M4_RETAIN_ALL_826_IDS'
        if CONTEXT['name'] in f4r_context.M5_CONTEXTS:
            retained=json.loads(read(approved.activation.RUN/'f4complete-m4-20261119-v1/native-30-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==857 and set(retained)<=set(ids),'F4M5_RETAIN_ALL_857_IDS'
        if CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
            retained=json.loads(read(approved.activation.RUN/'f4complete-m5-20261119-v1/native-34-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==875 and set(retained)<=set(ids),'F4NOW_RETAIN_ALL_875_IDS'
        if CONTEXT['name'] in f4r_context.JOURNAL_CONTEXTS:
            from collections import Counter
            retained=json.loads(read(approved.activation.RUN/'f4-finish-now-20261119-v1/native-38-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==901
            retained+=['tests.test_okx_finish_f4_cycle.CycleVenueCompositionNativeTests.'+name for name in (
                'test_multiple_symbols_four_metrics_and_daily_use_original_single_window_audits',
                'test_production_composition_releases_previous_group_locks_and_all_journals_on_failure')]
            assert not (Counter(retained)-Counter(ids)),'F4JR_RETAIN_ALL_903_EXECUTIONS_MULTISET'
        if CONTEXT['name'] in f4r_context.UNIVERSE_CONTEXTS:
            from collections import Counter
            retained=json.loads(read(approved.activation.RUN/'f4-journal-recovery-20261119-v1/native-42-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==916 and not (Counter(retained)-Counter(ids)), 'F4FULL_RETAIN_916_EXECUTION_MULTISET'
        if CONTEXT['name']==f4r_context.RECEIPT_NAME:
            retained=json.loads(read(approved.activation.RUN/'f4-full-universe-recovery-20261120-v1/native-46-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==987 and not (Counter(retained)-Counter(ids)), 'F4RECEIPT_RETAIN_987_EXECUTION_MULTISET'
        if CONTEXT['name'] in f4r_context.PIN_CONTEXTS:
            retained=json.loads(read(approved.activation.RUN/'f4-full-universe-receipt-20261120-v1/native-48-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1000 and not (Counter(retained)-Counter(ids)), 'F4PIN_RETAIN_1000_EXECUTION_MULTISET'
        if CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
            retained=json.loads(read(approved.activation.RUN/'f4-pin-contract-final-20261120-v1/native-50-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1011 and not (Counter(retained)-Counter(ids)), 'F4GAP_RETAIN_ALL_1011_EXECUTIONS'
        if CONTEXT['name']==f4r_context.FIT_NAME:
            retained=json.loads(read(approved.activation.RUN/'f4-source-gap-recovery-20261120-v1/native-60-2g/config.json'))['params']['expected_test_ids']
            assert len(retained)==1089 and not (Counter(retained)-Counter(ids)), 'F4FIT_RETAIN_ALL_1089_EXECUTIONS'
        import io,zipfile
        assert sum(v.file_size for v in zipfile.ZipFile(io.BytesIO(raw)).infolist())<=expansion,\
            'F4_NATIVE_FULL_EXPANSION_CAP_BEFORE_ANY_START'
    if CONTEXT and CONTEXT['name']==f4r_context.RM_NAME:
        prior_config=read(approved.activation.RUN/'f4r-20261119-v1/native-11-1g/config.json')
        assert sha(prior_config)=='f526c72d433a2acd4cd839592d1654dae2851c85e09f2dc8c79f4d3e7807743b'
        retained=json.loads(prior_config)['params']['expected_test_ids']
        assert len(retained)==707 and set(retained)<=set(ids), 'F4RM_RETAIN_ALL_707_ORIGINAL_TESTS'
    if previous_result:
        base = json.loads(read(previous_result/'config.json'))
        assert members == base['source_sha256'] and pin == base['source_zip_sha256']
        assert ids == base['params']['expected_test_ids'] and selectors == base['params']['classes']
    params = dict(classes=selectors, expected_test_ids=ids, expected_tests=len(ids),
        expected_test_ids_sha256=sha(json.dumps(ids, separators=(',', ':')).encode()),
        deadline_epoch=DEADLINE, memory_bytes=memory_gib*GIB,
        native_cpu_soft=250, native_cpu_hard=255, native_wall_hard=600,
        read_cap_bytes=2*GIB, temp_cap_bytes=128*MIB, density_shape_cpu_hard=90)
    if CONTEXT:params['execution_context']=CONTEXT['name']
    argv = ['sudo', '-n', 'docker', 'create', '--pull', 'never', '--name',
        'primus-hmd-f4-production18-native-%d-%dg' % (attempt, memory_gib),
        '--restart', 'no', '--read-only', '--network', 'none', '--ipc', 'private',
        '--cgroup-parent', 'primus-build.slice', '--cap-drop', 'ALL',
        '--security-opt', 'no-new-privileges', '--cpus', '1', '--memory', str(memory_gib*GIB),
        '--memory-swap', str(memory_gib*GIB), '--pids-limit', '128', '--user', '1000:1000',
        '--tmpfs', '/tmp:rw,nosuid,noexec,size=128m', '--log-opt', 'max-size=4m', '--log-opt', 'max-file=1',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OMP_NUM_THREADS=1', '-e', 'OPENBLAS_NUM_THREADS=1',
        '-e', 'MALLOC_ARENA_MAX=2', '--mount', 'type=bind,src='+str(folder/'source.zip')+',dst=/source.zip,readonly',
        '--entrypoint', 'python', IMAGE, '-I', '-B', '-c', bootstrap(pin, params)]
    # Refuse BEFORE freeze IO/start intent, never drop retained execution IDs.
    assert max(len(arg.encode())+1 for arg in argv)<64*1024, 'F4_NATIVE_SINGLE_ARG_64K_PREFLIGHT'
    assert sum(len(arg.encode())+1 for arg in argv)<128*1024, 'F4_NATIVE_TOTAL_ARGV_128K_PREFLIGHT'
    folder.mkdir(mode=0o700)
    exclusive_bytes(folder/'source.zip', raw)
    config = dict(source_commit=head, source_sha256=members, source_zip_sha256=pin,
        params=params, command=argv, parent_token=TOKEN, deadline_epoch=DEADLINE,
        attempt=attempt, memory_gib=memory_gib, native_cpu_hard=255,
        native_wall_hard=600, native_read_decode_bytes=2*GIB, temp_cap_bytes=128*MIB,
        controller_cpu_hard=60, output_cap_bytes=(8 if CONTEXT and
            CONTEXT['name'] in (f4r_context.COMPLETE_M_NAME,f4r_context.COMPLETE_M2_NAME,
                f4r_context.COMPLETE_M3_NAME,*f4r_context.SPLIT_CONTEXTS) else 16)*MIB,
        provider_requests=0, market_worker_starts=0)
    exclusive_json(folder/'config.json', config)
    summary = dict(source_commit=head, members=len(members), source_zip_sha256=pin,
        config_sha256=sha(read(folder/'config.json')), expected_tests=len(ids),
        expected_test_ids_sha256=params['expected_test_ids_sha256'], attempt=attempt,
        memory_gib=memory_gib, deadline_epoch=DEADLINE)
    print(json.dumps(summary, sort_keys=True)); return summary


def inside(pin, params):
    import unittest
    from collectors.okx.commissioning_kernel import kernel_facts
    from tools.okx_overnight.a1_meter import own_cgroup, process_io
    from tools.okx_overnight.f_finish_f4_rfq_preflight import optional_peak
    deadline=DEADLINE
    if params.get('execution_context') in (f4r_context.NAME,f4r_context.RM_NAME,*f4r_context.FULL_CONTEXTS,*f4r_context.OFFLINE_CONTEXTS):
        deadline=f4r_context.authority_module(params['execution_context']).DEADLINE
    assert params['deadline_epoch'] == deadline and time.time() < deadline-620
    assert params['memory_bytes'] in (GIB, 2*GIB)
    assert (params['native_cpu_soft'], params['native_cpu_hard'], params['native_wall_hard']) == (250, 255, 600)
    signal.alarm(600); resource.setrlimit(resource.RLIMIT_CPU, (250, 255))
    start = time.monotonic(); kernel = kernel_facts(pin); cg = own_cgroup()
    assert kernel['uid'] == kernel['euid'] == 1000 and kernel['interfaces'] == ['lo']
    assert kernel['root_readonly'] and kernel['no_new_privileges'] == '1'
    assert all(kernel[key] == '0'*16 for key in (
        'capabilities_effective', 'capabilities_permitted', 'capabilities_bounding'))
    assert kernel['cgroup'] == dict(**{'cpu.max':'100000 100000', 'memory.max':str(params['memory_bytes']),
        'memory.swap.max':'0', 'pids.max':'128'}, oom_kill=0)
    loader = unittest.TestLoader(); suite = loader.loadTestsFromNames(params['classes'])
    def inventory(value):
        for item in value:
            if isinstance(item, unittest.TestSuite): yield from inventory(item)
            else: yield item.id()
    ids = list(inventory(suite))
    assert not loader.errors and ids == params['expected_test_ids'] and len(ids) == params['expected_tests']
    assert sha(json.dumps(ids, separators=(',', ':')).encode()) == params['expected_test_ids_sha256']
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    from tests.test_okx_f4_production18_native_density import REPORTS, ONGOING_REPORTS
    density = list(REPORTS)
    density_pass = (len(density) == 2 and {r['shape'] for r in density}
        == {'many-small', 'mixed-dense-metadata'} and all(
            .995*16*MIB <= r['projected_source_bytes'] <= 16*MIB
            and r['projected_source_rows'] <= 16384 and r['cpu_seconds'] < 90
            and r['temporary_peak_bytes'] <= 128*MIB for r in density))
    ongoing_pass = (len(ONGOING_REPORTS) == 1 and ONGOING_REPORTS[0]['original_gets'] == 3
        and ONGOING_REPORTS[0]['new_finite_links'] == 0
        and ONGOING_REPORTS[0]['generated_graph_is_not_actual_host_commissioning'] is True)
    cpu = int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    reads = process_io()['rchar']+128*MIB
    peak, peak_status = optional_peak(cg)
    events = dict(line.split() for line in (cg/'memory.events').read_text().splitlines())
    passed = (result.wasSuccessful() and not result.skipped and cpu < 250 and reads < 2*GIB
        and density_pass and ongoing_pass)
    passed &= events['oom_kill'] == '0' and time.time() < deadline-60
    report = dict(status='FROZEN_NATIVE_PASS_NOT_COMMISSIONING' if passed else 'STOP_RETAINED',
        tests_run=result.testsRun, failures=len(result.failures), errors=len(result.errors), skips=len(result.skipped),
        kernel=kernel, source_zip_sha256=pin, expected_test_ids_sha256=params['expected_test_ids_sha256'],
        cpu_seconds=cpu, read_decode_bytes=reads, wall_seconds=time.monotonic()-start,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cgroup_memory_peak_bytes=peak, cgroup_memory_peak_status=peak_status,
        rfq_forward_envelope_qualification=density,
        generated_ongoing_liquidity_qualification=list(ONGOING_REPORTS),
        canonical_mounted=False, provider_requests=0, market_worker_starts=0,
        consumer_released=False, updater_commissioned=False)
    print('F4_PRODUCTION_NATIVE_RESULT '+json.dumps(report, sort_keys=True), flush=True)
    return int(not passed)


def logs(cid):
    # Bound BEFORE allocating an arbitrary subprocess result, including failure.
    process = subprocess.Popen(['sudo', '-n', 'docker', 'logs', cid], stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT)
    try:
        chunks = []; count = 0; deadline = time.monotonic()+15
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while True:
                remaining = deadline-time.monotonic()
                assert remaining > 0, 'F4_NATIVE_LOG_TIMEOUT_RETAINED'
                if not selector.select(min(remaining, 1)): continue
                chunk = os.read(process.stdout.fileno(), 65536)
                if not chunk: break
                count += len(chunk)
                assert count <= 4*MIB, 'F4_NATIVE_LOG_CAP_RETAINED'
                chunks.append(chunk)
        assert process.wait(timeout=max(.01, deadline-time.monotonic())) == 0
        return b''.join(chunks)
    finally:
        if process.poll() is None: process.kill(); process.wait(timeout=5)
        process.stdout.close()


def system_preflight_record(folder,compatible):
    path=folder/'system310-preflight.json'
    if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS and path.exists():
        assert json.loads(read(path))==compatible,'F4COMMISSION_RETAIN_EXACT_PREFLIGHT_NO_OVERWRITE'
    else:exclusive_json(path,compatible)


def run(attempt=1, memory_gib=2):
    normal_slot(); resource.setrlimit(resource.RLIMIT_CPU, (55, 60))
    if CONTEXT and CONTEXT['name'] in f4r_context.QUALIFICATION_CONTEXTS:
        from tools.okx_overnight.f4_host_profile import enforce
        enforce()
    approved.authority()
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        from tools.okx_overnight.f4finish_preflight import require_possible
        require_possible(policy=f4r_context.authority_module(CONTEXT['name']))
        if CONTEXT['name']==f4r_context.COMPLETE_M2_NAME:
            from tools.okx_overnight.f4complete_measurement_budget import preflight_m2
            preflight_m2(ROOT,approved.activation.PHYSICAL/'storage',before_native=True)
        if CONTEXT['name']==f4r_context.COMPLETE_M3_NAME:
            from tools.okx_overnight.f4complete_measurement_budget import preflight_m3
            preflight_m3(ROOT,approved.activation.PHYSICAL/'storage',before_native=True)
    prior(attempt, memory_gib); folder = folder_for(attempt, memory_gib)
    config = json.loads(read(folder/'config.json')); raw = read(folder/'source.zip')
    card = call(['git', 'show', 'HEAD:'+DOC]).decode()
    assert sha(raw) == config['source_zip_sha256'] and sha(read(folder/'config.json')) in card
    assert config['source_zip_sha256'] in card and config['params']['expected_test_ids_sha256'] in card
    assert config['parent_token'] == TOKEN and config['deadline_epoch'] == DEADLINE
    assert config['attempt'] == attempt and config['memory_gib'] == memory_gib
    assert time.time() < DEADLINE-660
    if CONTEXT and CONTEXT['name'] in f4r_context.QUALIFIED_OLD_CONTEXTS:
        a=f4r_context.authority_module(CONTEXT['name'])
        starts=list(ROOT.glob('native-*-*g/native-start-intent.json'))
        native_total=2 if CONTEXT['name'] in (f4r_context.BINDING_NAME,f4r_context.REPLACEMENT_NAME,*f4r_context.UTC_CONTEXTS) else 4 if CONTEXT['name'] in f4r_context.REWINDOW_CONTEXTS else 6 if CONTEXT['name']==f4r_context.PRODUCER_NAME else 4 if CONTEXT['name']==f4r_context.CACHED_NAME else 2 if CONTEXT['name'] in (f4r_context.PINJOIN_NAME,f4r_context.CLOSEOUT_NAME) else 4
        assert time.time()+a.remaining(time.time(),native=native_total-len(starts),prep=False)<CONTEXT['prep_end']
    if CONTEXT and CONTEXT['name'] in (f4r_context.ACK_NAME,f4r_context.NAME_NAME,f4r_context.VERIFIED_V2_NAME,f4r_context.COST_NAME):
        remaining=(2 if attempt in (68,70,76,78) else 1)*660+2*1830+300
        assert time.time()+remaining<DEADLINE,'F4ACK_ALL_REMAINING_STAGES_FIT_CLOCK'
    if CONTEXT and CONTEXT['name'] in f4r_context.COMPLETE_CONTEXTS:
        assert time.time()<CONTEXT['prep_end']-660,'F4COMPLETE_NATIVE_INSIDE_ORIGINAL_PREP_CLOCK'
    # Freeze is a source commit; the card is a later separate review commit.
    assert call(['git', 'rev-parse', 'HEAD']).decode().strip() != config['source_commit']
    for name, expected in config['source_sha256'].items():
        assert sha(call(['git', 'show', 'HEAD:'+name])) == expected, name
    if attempt>=5:
        compatible=json.loads(call(['/usr/bin/python3','-I','-B','-c',
            protocol.system_metadata_bootstrap(folder/'source.zip',config['source_zip_sha256'],
                context_name=CONTEXT['name'] if CONTEXT else None)],timeout=15))
        assert compatible['version']==[3,10] and compatible['imports']==9
        assert compatible['source_zip_sha256']==config['source_zip_sha256']
        assert compatible['status']=='FROZEN_SYSTEM_METADATA_PASS_NOT_COMMISSIONING'
        system_preflight_record(folder,compatible)
    starts = list(ROOT.glob('native-*-*g/native-start-intent.json'))
    maximum=count.maximum()
    assert attempt<=maximum and len(starts)<maximum and not (folder/'native-start-intent.json').exists()
    if CONTEXT and CONTEXT['name'] in f4r_context.OFFLINE_CONTEXTS:
        assert len(starts)<(2 if CONTEXT['name'] in (f4r_context.ACK_NAME,f4r_context.NAME_NAME,f4r_context.VERIFIED_V2_NAME,f4r_context.COST_NAME) else 4) and not list(ROOT.glob('full-density-*/*/intent.json'))
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        assert len(starts)<(6 if CONTEXT['name']==f4r_context.PRODUCER_NAME else
            4 if CONTEXT['name']==f4r_context.CACHED_NAME else
            2 if CONTEXT['name'] in (f4r_context.FIT_NAME,f4r_context.CLOSEOUT_NAME) else
            7 if CONTEXT['name']==f4r_context.GAP_ARGV_NAME else
            6 if CONTEXT['name']==f4r_context.GAP_PIN_NAME else
            4 if CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS else
            9 if CONTEXT['name']==f4r_context.COMPLETE_M3_NAME else
            7 if CONTEXT['name']==f4r_context.COMPLETE_M2_NAME else
            5 if CONTEXT['name']==f4r_context.COMPLETE_M_NAME else 4),\
            'F4_EXACT_APPROVED_TOTAL_NATIVE_STARTS'
    if CONTEXT and CONTEXT['name'] in (f4r_context.COMPLETE_M_NAME,f4r_context.COMPLETE_M2_NAME,
            f4r_context.COMPLETE_M3_NAME,*f4r_context.SPLIT_CONTEXTS):
        from tools.okx_overnight.a1_meter import allocation
        assert config['output_cap_bytes']==8*MIB
        assert allocation(folder)['output_bytes']+4*MIB+MIB<=8*MIB,'F4COMPLETE_M_NATIVE_OUTPUT_PREFLIGHT'
    host_admission(bulk=ROOT, local=approved.activation.RUNTIME/'logs'); approved.activation.host()
    if CONTEXT and CONTEXT['name'] in (f4r_context.COST_NAME,*f4r_context.QUALIFIED_OLD_CONTEXTS):
        f4r_context.authority_module(CONTEXT['name']).health()
    exclusive_json(folder/'native-start-intent.json', dict(config_sha256=sha(read(folder/'config.json')),
        parent_token=TOKEN, attempt=attempt, epoch=time.time()))
    cid = actual = report = None; failure = None; rawlog = b''; started = time.monotonic()
    try:
        created = call(config['command']).decode().strip()
        assert len(created) == 64 and all(c in '0123456789abcdef' for c in created)
        cid = created
        exclusive_json(folder/'launch.json', dict(container_id=cid, epoch=time.time()))
        call(['sudo', '-n', 'docker', 'start', cid])
        while True:
            actual = json.loads(call(['sudo', '-n', 'docker', 'inspect', cid]))[0]
            if not actual['State']['Running']: break
            assert time.monotonic()-started < 620 and time.time() < DEADLINE-60
            time.sleep(2)
        rawlog = logs(cid)
        found = [json.loads(line.split(b' ', 1)[1]) for line in rawlog.splitlines()
            if line.startswith(b'F4_PRODUCTION_NATIVE_RESULT ')]
        assert len(found) == 1; report = found[0]; state = actual['State']; host = actual['HostConfig']
        assert actual['Id'] == cid and actual['Image'] == IMAGE and actual['RestartCount'] == 0
        assert state['Status'] == 'exited' and state['Pid'] == 0 and state['ExitCode'] == 0
        assert not state['OOMKilled'] and not state['Error']
        assert host['ReadonlyRootfs'] and host['NetworkMode'] == 'none' and host['NanoCpus'] == 10**9
        assert host['Memory'] == host['MemorySwap'] == memory_gib*GIB and host['PidsLimit'] == 128
        assert host['CapDrop'] == ['ALL'] and host['SecurityOpt'] == ['no-new-privileges']
        assert host['CgroupParent'] == 'primus-build.slice' and host['RestartPolicy']['Name'] == 'no'
        assert actual['Config']['User'] == '1000:1000' and len(actual['Mounts']) == 1
        mount = actual['Mounts'][0]
        assert mount['Source'] == str(folder/'source.zip') and mount['Destination'] == '/source.zip' and not mount['RW']
        assert report['status'] == 'FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
        assert report['source_zip_sha256'] == config['source_zip_sha256']
        assert report['expected_test_ids_sha256'] == config['params']['expected_test_ids_sha256']
        assert report['tests_run'] == config['params']['expected_tests']
    except BaseException as error:
        failure = dict(type=type(error).__name__, reason=str(error)[:320])
        if cid:
            actual = json.loads(call(['sudo', '-n', 'docker', 'inspect', cid]))[0]
            if actual['State']['Running']:
                subprocess.run(['sudo', '-n', 'docker', 'stop', '--time', '5', cid], timeout=15, check=False)
            try: rawlog = logs(cid)
            except BaseException: rawlog = b'F4_NATIVE_LOG_COLLECTION_REFUSED_OR_FAILED\n'
            actual = json.loads(call(['sudo', '-n', 'docker', 'inspect', cid]))[0]
    exclusive_bytes(folder/'output.log', rawlog); exclusive_json(folder/'inspect.json', actual)
    result = dict(status='PASS' if failure is None else 'STOP_RETAINED', failure=failure,
        report=report, container_id=cid, elapsed_seconds=time.monotonic()-started,
        source_zip_sha256=config['source_zip_sha256'], parent_token=TOKEN,
        provider_requests=0, market_worker_starts=0, updater_commissioned=False)
    exclusive_json(folder/'result.json', result)
    if CONTEXT and CONTEXT['name'] in (f4r_context.COMPLETE_M_NAME,f4r_context.COMPLETE_M2_NAME,
            f4r_context.COMPLETE_M3_NAME,*f4r_context.SPLIT_CONTEXTS):
        assert allocation(folder)['output_bytes']<=config['output_cap_bytes'],'F4COMPLETE_M_NATIVE_OUTPUT_CAP'
    print(json.dumps(result, sort_keys=True), flush=True); return int(failure is not None)


if __name__ == '__main__':
    assert len(sys.argv) == 4 and sys.argv[1] in ('freeze', 'run')
    value = globals()[sys.argv[1]](int(sys.argv[2]), int(sys.argv[3]))
    sys.exit(value if type(value) is int else 0)
