"""Necessary inclusive PREP sizing before M's single measurement intent."""
import math
from pathlib import Path

from tools.okx_overnight import f4complete_m_authority as a
from tools.okx_overnight.f_finish_budget import require

MIB,GIB=1024**2,1024**3


def output_plan(*,index_bytes,retained_bytes):
    # Private original index, bounded journal32MiB, index growth8MiB,
    # reports/logs/intent8MiB. No assumed compression or vanished journal.
    require(type(index_bytes) is int and index_bytes>0 and type(retained_bytes) is int
        and retained_bytes>=0,'F4COMPLETE_M_INTEGER_ACTUAL_ALLOCATION')
    planned=index_bytes+48*MIB
    require(planned<=192*MIB,'F4COMPLETE_M_FULL_INDEX_AND_JOURNAL_DO_NOT_FIT')
    require(retained_bytes+192*MIB+32*MIB<=a.PREP['output_bytes'],
        'F4COMPLETE_M_ALL_OLD_NEW_RETAINED_OUTPUT_DOES_NOT_FIT')
    return dict(original_index_bytes=index_bytes,journal_cap_bytes=32*MIB,index_growth_cap_bytes=8*MIB,
        report_reserve_bytes=8*MIB,measurement_planned_output_bytes=planned,
        measurement_output_cap_bytes=192*MIB,retained_before_bytes=retained_bytes,
        source_control_reserve_bytes=32*MIB,aggregate_bound_bytes=retained_bytes+224*MIB)


def retained_costs(root):
    import json
    a.retained(root)
    records=[json.loads((root/name/'result.json').read_bytes())['report']
        for name in ('native-20-2g','native-21-1g')]
    facts=dict(line.split('=',1) for line in (root/'whole-mode-measurement/actual-unit.txt').read_text().splitlines())
    require(facts['MainPID']=='0' and facts['Result']=='exit-code' and facts['ExecMainStatus']=='1'
        and facts['NRestarts']=='0','F4COMPLETE_M_FAILED_MEASUREMENT_ACTUALLY_TERMINAL')
    failed=json.loads((root/'whole-mode-measurement/result.json').read_bytes())
    return dict(cpu_millis=315000+120000+sum(math.ceil(v['cpu_seconds']*1000) for v in records)
        +math.ceil(int(facts['CPUUsageNSec'])/1000000),
        read_bytes=2*GIB+sum(v['read_decode_bytes'] for v in records)+failed['measured']['read_decode_bytes'])


def preflight(root,storage):
    from tools.okx_overnight.a1_meter import allocation
    a.index_identity(storage);old=retained_costs(root)
    output=output_plan(index_bytes=a.INDEX['bytes'],retained_bytes=allocation(root)['output_bytes'])
    cpu=100000+240000+old['cpu_millis']+630000+400000
    reads=128*MIB+GIB+old['read_bytes']+4*GIB+12*GIB
    require(cpu<=a.PREP['cpu_millis'] and reads<=a.PREP['read_bytes'],
        'F4COMPLETE_M_OLD_AND_MAX_NEW_PREP_DOES_NOT_FIT')
    return dict(status='NECESSARY_PREP_FIT_NOT_QUALIFICATION',cpu_bound_millis=cpu,
        read_bound_bytes=reads,output=output,provider_requests=0)


def safe_failure(exc,phase):
    # No exception text, source lines, locals or provider/secret bodies.
    frames=[];tb=exc.__traceback__
    while tb is not None:
        frames.append(dict(file=Path(tb.tb_frame.f_code.co_filename).name,
            function=tb.tb_frame.f_code.co_name,line=tb.tb_lineno));tb=tb.tb_next
    result=dict(type=type(exc).__name__,phase=phase,locations=frames[-12:])
    cleanup=getattr(exc,'_hmd_cleanup_failures',None)
    if cleanup:result['cleanup_failures']=list(cleanup[:4])
    chain=[];seen={id(exc)};prior=exc
    for _ in range(4):
        prior=prior.__cause__ if prior.__cause__ is not None else prior.__context__
        if prior is None or id(prior) in seen:break
        seen.add(id(prior))
        from tools.okx_overnight.f4_failure_cleanup import shape
        chain.append(shape(prior))
    if chain:result['exception_chain']=chain
    # Whitelist only SQLite numeric/name classification, never exception text.
    import sqlite3
    error=exc if isinstance(exc,sqlite3.Error) else exc.__cause__
    if isinstance(error,sqlite3.Error):
        code=getattr(error,'sqlite_errorcode',None);name=getattr(error,'sqlite_errorname',None)
        if (type(code) is int and 0<=code<=65535 and type(name) is str
                and name.startswith('SQLITE_') and len(name)<=64
                and all(ch in 'ABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789' for ch in name)):
            result['sqlite_error']=dict(code=code,name=name)
    return result


def completed_m_costs(root):
    import json
    from tools.okx_overnight import f4complete_m2_authority as m2
    m2.retained(root);old=retained_costs(root)
    records=[json.loads((root/name/'result.json').read_bytes())['report']
        for name in ('native-22-2g','native-23-1g')]
    return dict(cpu_millis=old['cpu_millis']+120000+
        sum(math.ceil(v['cpu_seconds']*1000) for v in records),
        read_bytes=old['read_bytes']+sum(v['read_decode_bytes'] for v in records))


def m2_bounds(old,*,retained_bytes,before_native):
    require(set(old)=={'cpu_millis','read_bytes'} and all(type(v) is int and v>=0 for v in old.values())
        and type(before_native) is bool,'F4COMPLETE_M2_EXACT_COMPLETED_COSTS')
    output=output_plan(index_bytes=a.INDEX['bytes'],retained_bytes=retained_bytes+
        (16*MIB if before_native else 0))
    cpu=100000+240000+old['cpu_millis']+630000+150000
    reads=128*MIB+GIB+old['read_bytes']+4*GIB+8*GIB
    require(cpu<=a.PREP['cpu_millis'] and reads<=a.PREP['read_bytes'],
        'F4COMPLETE_M2_ALL_OLD_AND_MAX_NEW_PREP_DOES_NOT_FIT')
    return dict(status='NECESSARY_PREP_FIT_NOT_QUALIFICATION',cpu_bound_millis=cpu,
        read_bound_bytes=reads,output=output,provider_requests=0,
        source_control_reserves_renewed=False,financial_prep_discounted=False)


def preflight_m2(root,storage,*,before_native=False):
    from tools.okx_overnight.a1_meter import allocation
    a.index_identity(storage)
    return m2_bounds(completed_m_costs(root),retained_bytes=allocation(root)['output_bytes'],
        before_native=before_native)


def completed_m2_costs(root):
    import json
    from tools.okx_overnight import f4complete_m3_authority as m3
    manager=m3.retained(root);old=completed_m_costs(root)
    records=[json.loads((root/name/'result.json').read_bytes())['report']
        for name in ('native-24-2g','native-25-1g')]
    measured=json.loads((root/'whole-mode-measurement-m1/result.json').read_bytes())
    require(measured['failure'] is None and measured['status']=='PASS_QUALIFICATION_COST_NOT_COMMISSIONING',
        'F4COMPLETE_M3_CHILD_PASS_NOT_PARENT_TERMINAL_PASS')
    return dict(cpu_millis=old['cpu_millis']+120000+sum(math.ceil(v['cpu_seconds']*1000)
        for v in records)+math.ceil(manager/1000000),read_bytes=old['read_bytes']+
        sum(v['read_decode_bytes'] for v in records)+measured['measured']['read_decode_bytes'])


def m3_bounds(old,*,retained_bytes,before_native):
    from tools.okx_overnight import f4complete_m3_authority as m3
    require(set(old)=={'cpu_millis','read_bytes'} and all(type(v) is int and v>=0 for v in old.values())
        and type(before_native) is bool and type(retained_bytes) is int and retained_bytes>=0,
        'F4COMPLETE_M3_ACTUAL_RETAINED_COST_TYPES')
    cpu=340000+old['cpu_millis']+220000+630000+150000
    reads=2*(128*MIB+GIB)+old['read_bytes']+4*GIB+8*GIB
    output=retained_bytes+(16*MIB if before_native else 0)+192*MIB+32*MIB
    require(cpu<=m3.PREP['cpu_millis'] and reads<=m3.PREP['read_bytes']
        and output<=m3.PREP['output_bytes'],'F4COMPLETE_M3_ALL_OLD_AND_NEW_PREP_NOT_FIT')
    require(a.INDEX['bytes']+48*MIB<=192*MIB,'F4COMPLETE_M3_FULL_INDEX_AND_JOURNAL_NOT_FIT')
    return dict(status='NECESSARY_PREP_FIT_NOT_QUALIFICATION',cpu_bound_millis=cpu,
        read_bound_bytes=reads,aggregate_output_bound_bytes=output,provider_requests=0,
        old_hold_rewritten=False,source_control_reserves_renewed=False)


def preflight_m3(root,storage,*,before_native=False):
    from tools.okx_overnight.a1_meter import allocation
    a.index_identity(storage)
    return m3_bounds(completed_m2_costs(root),retained_bytes=allocation(root)['output_bytes'],
        before_native=before_native)
