"""Bounded host inspection and separate durable F2-R accounting operands.

No worker launch/adoption, mutation endpoint, TCP/DNS, budget reset or grant.
Use the EXISTING sudo Docker CLI, never alter socket permissions or install a
broker. Linux process rchar includes waited descendants; response wire bytes
are explicitly reserved ALSO, since socket recv may omit syscall rchar.
"""
import json
import math
from pathlib import Path
import resource
import subprocess

from tools.okx_overnight import f_finish_f2r_budget as b
from tools.okx_overnight.a1_supervision import InspectionBudget,BODY_CAP

MIB=1024**2
CAPS=dict(cpu_seconds=2500,read_bytes=28*b.GIB,output_bytes=16*MIB)


def cpu():
    return sum(value.ru_utime+value.ru_stime for value in
        (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))


def rchar():
    raw=Path('/proc/self/io').read_text()
    return int(dict(line.split(':',1) for line in raw.splitlines())['rchar'])


def operands(*,started,now,cpu_seconds,rchar_bytes,logical_bytes,output_bytes,deadline):
    """Return every operand and refusal reason BEFORE caller persists/raises."""
    values=dict(started_epoch=started,now_epoch=now,cpu_seconds=cpu_seconds,
        rchar_bytes=rchar_bytes,logical_bytes=logical_bytes,output_bytes=output_bytes,deadline_epoch=deadline)
    valid=all(type(n) in (int,float) and math.isfinite(n) and n>=0 for n in values.values())
    valid=valid and all(type(n) is int for n in (rchar_bytes,logical_bytes,output_bytes))
    reasons=[]
    if not valid:reasons.append('F2R_CONTROL_INVALID_MEASUREMENT')
    else:
        if not b.FIRST<=started<=now<deadline-120<=b.DEADLINE-120:reasons.append('F2R_CONTROL_CLOCK')
        if cpu_seconds>=CAPS['cpu_seconds']-60:reasons.append('F2R_CONTROL_CPU')
        if rchar_bytes+logical_bytes>CAPS['read_bytes']:reasons.append('F2R_CONTROL_READ')
        if output_bytes>CAPS['output_bytes']-MIB:reasons.append('F2R_CONTROL_OUTPUT')
    return dict(schema='HMD_F2R_CONTROL_OPERANDS_V1',
        operands={k:(v if type(v) in (int,float) and math.isfinite(v) else repr(v)) for k,v in values.items()},
        caps=CAPS,read_basis='PROCESS_RCHAR_INCLUDING_WAITED_CHILDREN_PLUS_EXPLICIT_LOGICAL_AND_SOCKET_RESERVATIONS',
        read_bytes_charged=rchar_bytes+logical_bytes if valid else None,
        refusal_reasons=reasons,forward_allowed=not reasons,consumer_released=False)


def checked(*,persist,**values):
    observed=operands(**values)
    persist(observed)
    b.require(observed['forward_allowed'],','.join(observed['refusal_reasons']))
    return observed


class Inspector:
    """Existing privileged exact-ID inspect; no arbitrary args or socket grant."""
    def __init__(self,cap=2*b.GIB):
        self.budget=InspectionBudget(cap)

    def inspect(self,cid):
        b.original.digest(cid)
        self.budget.reserve()
        raw=subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=20)
        self.budget.observed_wire_bytes+=len(raw)
        b.require(0<len(raw)<=BODY_CAP,'F2R_BOUNDED_ACTUAL_INSPECT_RESPONSE')
        result=json.loads(raw)
        b.require(type(result) is list and len(result)==1 and result[0]['Id']==cid,
            'F2R_ONE_EXACT_ACTUAL_INSPECT_ID')
        return result[0]


def terminal_identity(actual):
    """Mount records are an unordered Docker map; NEVER ignore their content."""
    value={key:actual[key] for key in ('State','Image','RestartCount','HostConfig','Config','Mounts')}
    mounts=value['Mounts']
    b.require(type(mounts) is list and len(mounts)<=64
        and all(type(item) is dict and type(item.get('Destination')) is str for item in mounts)
        and len({item['Destination'] for item in mounts})==len(mounts),'F2R_UNIQUE_ACTUAL_MOUNT_DESTINATIONS')
    return dict(value,Mounts=sorted(mounts,key=lambda item:item['Destination']))


def remaining_plan(measurements,*,window_seconds,setup_cpu,setup_read,final_cpu=180,final_read=128*MIB):
    """Cold+warm actual costs, 2x margin, all lifetime calls; NOT admission."""
    b.require(type(window_seconds) is int and 0<window_seconds<=27*3600
        and type(measurements) is list and 1<=len(measurements)<=8,'F2R_CONTROL_FINITE_WHOLE_LIFETIME')
    b.require(all(type(n) in (int,float) and math.isfinite(n) and n>=0
        for n in (setup_cpu,setup_read,final_cpu,final_read)),'F2R_CONTROL_FINITE_SETUP_RESERVES')
    rows=[];total_cpu=setup_cpu+final_cpu;total_read=setup_read+final_read
    names=set()
    for item in measurements:
        name=item['name'];period=item['period_seconds'];samples=item['samples']
        b.require(type(name) is str and name and name not in names and type(period) is int and period>0
            and type(samples) is list and 2<=len(samples)<=16,'F2R_CONTROL_COLD_AND_WARM_REQUIRED')
        names.add(name)
        b.require(all(type(s['cpu_seconds']) in (int,float) and math.isfinite(s['cpu_seconds']) and s['cpu_seconds']>0
            and type(s['read_bytes']) is int and s['read_bytes']>0 for s in samples),
            'F2R_CONTROL_ACTUAL_POSITIVE_CPU_READ_SAMPLES')
        calls=math.ceil(window_seconds/period)+1
        # Explicit minimum accounts for meter/write and scheduling noise too.
        cpu_bound=2*max(.01,max(s['cpu_seconds'] for s in samples))
        read_bound=2*max(65536,max(s['read_bytes'] for s in samples))
        total_cpu+=calls*cpu_bound;total_read+=calls*read_bound
        rows.append(dict(name=name,calls=calls,cpu_per_call_upper=cpu_bound,read_per_call_upper=read_bound))
    upper_cpu,upper_read=math.ceil(total_cpu),math.ceil(total_read)
    return dict(status='F2R_CONTROLLER_MEASURED_PLAN_FITS_NOT_RUNTIME_ADMISSION' if
        upper_cpu<CAPS['cpu_seconds']-60 and upper_read<=CAPS['read_bytes'] else 'F2R_CONTROLLER_FIT_STOP',
        cpu_seconds_upper=upper_cpu,read_bytes_upper=upper_read,
        window_seconds=window_seconds,uncertainty_multiplier=2,probes=rows,
        consumer_released=False,worker_admitted=False)
