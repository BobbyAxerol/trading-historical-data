"""Post each exact action upper before executing it in the SAME launcher PID.

Full uppers are retained regardless of missing read/decode counters. Kernel
host measurements and worker receipts are evidence, never an assumed refund.
No retry, arbitrary command, new ledger, slot bypass or provider privilege.
"""
import json
import os
from pathlib import Path
import runpy
import sys
import time
from tools.okx_overnight import f4prep_closeout as a,f4prep_closeout_control as control
from tools.okx_overnight import f_finish_budget as f,f4r_context as c
from tools.okx_overnight.authority import exclusive_json

COMMANDS={
    'freeze98':('f4_production18_native','freeze','98','2'),
    'native98':('f4_production18_native','run','98','2'),
    'freeze99':('f4_production18_native','freeze','99','1'),
    'native99':('f4_production18_native','run','99','1'),
    'freeze100':('f4_production18_native','freeze','100','2'),
    'native100':('f4_production18_native','run','100','2'),
    'freeze101':('f4_production18_native','freeze','101','1'),
    'native101':('f4_production18_native','run','101','1'),
    'freeze102':('f4_production18_native','freeze','102','2'),
    'native102':('f4_production18_native','run','102','2'),
    'freeze103':('f4_production18_native','freeze','103','1'),
    'native103':('f4_production18_native','run','103','1'),
    'finite_producer':('f4full_measure','finite'),
    'ongoing_producer':('f4full_measure','ongoing'),
    'create_producer':('f4_m5_precreate',),
    'finite_cached':('f4full_measure','finite'),
    'finite':('f4full_measure','finite'),
    'ongoing':('f4full_measure','ongoing'),
    'create':('f4_m5_precreate',),
    'renewal_config':('f4fit_renewal','print-config'),
    'renewal':('f4fit_renewal','run'),
    'whole_fit_prepare':('f4_production18_control','prepare'),
}


def validate_plan(value):
    f.require(type(value) is dict and value.get('actions')==control.ACTIONS
        and value.get('full_upper_total')==control.plan_totals()
        and value.get('original_first_epoch')==a.FIRST
        and value.get('prep_end_epoch')==a.PREP_END
        and value.get('deadline_epoch')==a.DEADLINE
        and value.get('no_missing_counter_refund') is True,'F4CLOSEOUT_IMMUTABLE_ACTION_PLAN')
    return value


def own_cpu():
    from tools.okx_overnight.a1_meter import own_cgroup
    cg=own_cgroup()
    return int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])


def post(root,name,*,now_ms):
    f.require(name in COMMANDS and a.selected(),'F4CLOSEOUT_EXACT_ACTION_CONTEXT')
    validate_plan(json.loads((root/'action-plan.json').read_bytes()))
    producer=os.environ.get(c.KEY)==c.PRODUCER_NAME
    cached=os.environ.get(c.KEY)==c.CACHED_NAME
    if producer:
        from tools.okx_overnight import f4producer_contract as qualification
        qualification.amended_plan(root);qualification.failed_proof(root)
        f.require(name in {'freeze102','native102','freeze103','native103','finite_producer',
            'ongoing_producer','create_producer','renewal_config','renewal','whole_fit_prepare'},
            'F4PRODUCER_ONLY_FRESH_OR_UNUSED_ACTION')
    elif cached:
        from tools.okx_overnight import f4cached_witness as qualification
        qualification.amended_plan(root);qualification.failed_proof(root)
        f.require(name in set(qualification.EXTRA)|{'ongoing','create','renewal','whole_fit_prepare'},
            'F4CACHE_ONLY_ADDITIVE_OR_UNUSED_ACTION')
    else:f.require(name in control.ACTIONS,'F4CLOSEOUT_NO_UNAPPROVED_CACHE_ACTION')
    before=list(root.glob('action-*-intent.json'))
    for path in before:
        old=json.loads(path.read_bytes())
        f.require(old['name']!=name and (root/('action-'+old['name']+'-result.json')).is_file(),
            'F4CLOSEOUT_NO_RETRY_OR_UNRESOLVED_ACTION')
        result=json.loads((root/('action-'+old['name']+'-result.json')).read_bytes())
        retained_failure=((cached and old['name']=='finite') or
            (producer and old['name'] in ('finite','create')))
        f.require(result['status']=='PASS' or retained_failure,'F4CLOSEOUT_PRIOR_FAILED_ACTION_STOPS')
    upper=(qualification.plan()['actions'][name] if producer else
        qualification.EXTRA[name] if cached and name in qualification.EXTRA else control.ACTIONS[name])
    f.require(now_ms+upper['wall_seconds']*1000<a.PREP_END*1000,
        'F4CLOSEOUT_ACTION_FIXED_CLOCK')
    value=dict(name=name,upper=upper,started_ms=now_ms,command=list(COMMANDS[name]),
        accounting_basis='FULL_POSTED_UPPER_NO_UNKNOWN_REFUND',provider_authority=False)
    exclusive_json(root/('action-'+name+'-intent.json'),value)
    return value


def run(name):
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4commission_control as ctl
    from tools.okx_overnight.a1_meter import allocation,process_io
    enforce();root=c.context()['root']
    policy=c.authority_module(os.environ[c.KEY])
    with ctl.original_db() as db:policy.pending(db,now_ms=ctl.now())
    posted=post(root,name,now_ms=ctl.now())
    before_cpu=own_cpu();before_io=process_io();started=time.monotonic()
    command=COMMANDS[name];status='PASS';exit_code=0;error_type=None
    try:
        sys.argv=[command[0],*command[1:]]
        try:runpy.run_module('tools.okx_overnight.'+command[0],run_name='__main__')
        except SystemExit as error:
            if error.code not in (None,0):raise
    except BaseException as error:
        status='STOP_RETAINED_NO_RETRY';error_type=type(error).__name__;exit_code=1
        raise
    finally:
        host_cpu=own_cpu()-before_cpu;io=process_io();facts=allocation(root)
        f.require(host_cpu>=0 and host_cpu<=posted['upper']['cpu_millis']*1000,
            'F4CLOSEOUT_ACTUAL_HOST_CPU_INSIDE_POSTED_UPPER')
        f.require(facts['output_bytes']+facts['temp_bytes']<=a.PREP['output_bytes'],
            'F4CLOSEOUT_ALL_PHYSICAL_OUTPUT_AND_SCRATCH')
        exclusive_json(root/('action-'+name+'-result.json'),dict(status=status,exit_code=exit_code,
            error_type=error_type,host_cgroup_cpu_microseconds=host_cpu,
            host_syscall_rchar_delta=io['rchar']-before_io['rchar'],
            user_read_decode_accounting='FULL_POSTED_UPPER_RETAINED_NOT_DEVICE_IO',
            charged_upper=posted['upper'],elapsed_seconds=time.monotonic()-started,
            allocated=facts,worker_measurements='ORIGINAL_IMMUTABLE_WORKER_RECEIPTS'))


if __name__=='__main__':
    f.require(len(sys.argv)==2 and sys.argv[1] in COMMANDS,'F4CLOSEOUT_ONE_EXACT_ACTION')
    run(sys.argv[1])
