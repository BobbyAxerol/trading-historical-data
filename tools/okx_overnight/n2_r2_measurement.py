"""Admit ONLY R2's still-unstarted second stage; never retry a worker.

The first controller stopped before measurement registration/start because it
counted reclaimable clean page cache as a permanent reservation. Ordinary
primus-build admission and all real kernel limits/floors remain mandatory.
Reuse the EXACT fixture-qualified ZIP/worker; retain original STOP receipt.
"""
from contextlib import ExitStack
import fcntl
import json
import math
import os
from pathlib import Path
import subprocess
import time

from tools.okx_overnight import n2_r1 as e, n2_r2 as r
from tools.okx_overnight.n02_tests import normal_slot, inspect

GIB, MIB = e.GIB, e.MIB
EXPECTED_SOURCE = '2b80709e3b7b95c61613fba396e752aadcb39016f1ae968f0268f959b83e0075'
EXPECTED_FIXTURE = 'edda94b2223af8c1706a62bca0474834cdcad8855536fbbd1ab32f12b371d5fe'
SLICE = Path('/sys/fs/cgroup/primus.slice/primus-build.slice')


def memory_admission(current, stat, *, memory_max, child_protected=False):
    """Keep dirty/writeback/shmem/mapped cache and ALL slab charged.

    Only clean unmapped file cache without descendant memory protection is
    reclaimable. Require an ADDITIONAL1GiB safety beyond the worker/controller
    maxima. No host drop_caches, memory-pressure helper or cgroup-limit change.
    """
    e.require(type(current) is int and current>=0 and memory_max==8*GIB
        and not child_protected, 'R2_EXACT_SHARED_CEILING_NO_PROTECTED_CACHE')
    keys=('file','shmem','file_dirty','file_writeback','file_mapped')
    e.require(all(type(stat.get(k)) is int and 0<=stat[k]<=current for k in keys),
        'R2_COMPLETE_NONNEGATIVE_CACHE_ACCOUNTING')
    clean=max(0,stat['file']-sum(stat[k] for k in keys[1:]))
    nonreclaimable=current-clean
    e.require(nonreclaimable+4*GIB+256*MIB+GIB<=memory_max,
        'R2_NONRECLAIMABLE_PLUS_WORKER_CONTROLLER_AND_SAFETY')
    return dict(current_bytes=current,clean_unmapped_file_cache_bytes=clean,
        nonreclaimable_bytes=nonreclaimable,worker_limit_bytes=4*GIB,
        controller_limit_bytes=256*MIB,additional_safety_bytes=GIB,
        shared_memory_max_bytes=memory_max,limits_unchanged=True,cache_eviction_command=False)


def actual_memory():
    stat={k:int(v) for k,v in (line.split() for line in (SLICE/'memory.stat').read_text().splitlines())}
    protected=any(int(p.read_text())>0 for key in ('memory.min','memory.low')
        for p in [SLICE/key,*SLICE.glob('**/'+key)] if p.exists())
    return memory_admission(int((SLICE/'memory.current').read_text()),stat,
        memory_max=int((SLICE/'memory.max').read_text()),child_protected=protected)


def run():
    e.require(os.getuid()==1000 and Path.cwd().resolve()==e.n.REPO and
        os.environ.get(r.APPROVAL_ENV)=='approved','R2_EXISTING_APPROVAL_ONLY')
    normal_slot();e.common_host(context=r,admission=True)
    scope=e.meter.own_cgroup().name
    e.require(scope.startswith('primus-build-') and scope.endswith('.scope'),'R2_OWN_SCOPE')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',scope,
        'CPUQuota=25%','MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,timeout=15)
    prior=json.loads((r.RUN/'completion.json').read_bytes())
    e.require(prior['packet']=='N2-R2' and prior['within_new_caps'] is True and
        prior['failure']==dict(error_type='QualificationError',reason='R1_SHARED_ENVELOPE_HEADROOM')
        and len(prior['container_ids'])==1 and not (r.RUN/'measurement-start.json').exists()
        and not (r.RUN/'measurement-registration.json').exists(),'R2_ONLY_UNUSED_SECOND_STAGE_NO_RETRY')
    pin=e.sha(r.RUN/'source.zip');e.require(pin==EXPECTED_SOURCE,'R2_SAME_FIXTURE_QUALIFIED_ZIP')
    activation=json.loads((r.RUN/'activation.json').read_bytes())
    e.require(activation['started_epoch']==r.STARTED and activation['deadline_epoch']==r.DEADLINE
        and e.sha(e.INVENTORY)==activation['input_inventory_sha256'],'R2_SAME_AUTHORITY_INPUTS')
    result=json.loads((r.RUN/'fixture/result.json').read_bytes())
    qualification=json.loads((r.RUN/'fixture-qualification.json').read_bytes())
    actual=inspect(prior['container_ids'][0])
    e.require(e.sha(r.RUN/'fixture/result.json')==EXPECTED_FIXTURE==qualification['result_sha256']
        and result['passed'] is True and result['tests_run']==76 and result['skipped']==0
        and actual['State']['Status']=='exited' and actual['State']['ExitCode']==0
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0,'R2_ACTUAL_FIRST_STAGE_PASS')
    reg0=json.loads((r.RUN/'fixture-registration.json').read_bytes())
    e.validate(actual,result['kernel'],container_id=actual['Id'],
        command=e.bootstrap(pin,'fixture',context=r),host_netns=reg0['host_netns'])
    for name,digest in activation['source_sha256'].items():
        e.require(e.sha(e.n.REPO/name)==digest,'R2_QUALIFIED_ENGINE_MEMBERS_UNCHANGED')
    cpu_debit=prior['cpu_seconds_charged']+30
    read_debit=prior['read_bytes_charged']+16*MIB
    destination=r.RUN/'measurement';cid=None;measured=None;failure=None;terminal=None
    admission=dict(status='UNUSED_MEASUREMENT_ADMISSION_NOT_WORKER_RETRY',
        previous_completion_sha256=e.sha(r.RUN/'completion.json'),
        fixture_result_sha256=EXPECTED_FIXTURE,source_zip_sha256=pin,
        helper_source_sha256=e.sha(Path(__file__)),cpu_seconds_debit=cpu_debit,
        read_bytes_debit=read_debit,deadline_epoch=r.DEADLINE,registered_epoch=time.time())
    e.a.exclusive_json(r.RUN/'measurement-admission.json',admission)
    try:
        with ExitStack() as stack:
            for path in [e.n.RUNTIME/'state/locks/maintenance__single_heavy.lock',*e.LEASES]:
                handle=stack.enter_context(path.open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            normal_slot();e.common_host(context=r,admission=True)
            memory=actual_memory()
            e.a.exclusive_json(r.RUN/'measurement-cache-accounting.json',memory)
            alloc=e.meter.allocation(r.RUN)
            e.fence(now=time.time(),cpu=cpu_debit,reads=read_debit,
                output=alloc['output_bytes']+e.PREP_OUT,temporary=alloc['temp_bytes']+64*MIB,context=r)
            reg=dict(mode='measurement',source_zip_sha256=pin,source_sha256=activation['source_sha256'],
                host_netns=os.readlink('/proc/self/ns/net'),cpu_debit=cpu_debit,read_debit=read_debit,
                output_debit=alloc['output_bytes']+e.PREP_OUT,worker_cpu_cap=min(1000,1200-cpu_debit))
            e.a.exclusive_json(r.RUN/'measurement-registration.json',reg)
            mounts=[(r.RUN/'source.zip','/source.zip',False),(r.RUN/'measurement-registration.json','/registration.json',False),
                (r.RUN/'activation.json','/activation.json',False),(destination,'/out',True),
                (destination/'_tmp','/worker-tmp',True),(e.MANIFEST,'/manifest.json',False),
                (e.IDENTITY,'/identity.json',False),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',False),
                (e.n.RUNTIME/'state/monitoring','/monitor',False),(e.n.RUNTIME/'logs','/local-check',False),
                (e.OUTPUT,'/t1',False),(e.INVENTORY,'/inventory.json',False)]
            command=['sudo','-n','docker','run','-d','--pull','never','--name','primus-hmd-okx-n2-r2-measurement',
                '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
                '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory',str(4*GIB),
                '--memory-swap',str(4*GIB),'--pids-limit','128','--user','1000:1000',
                '--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m','--log-opt','max-file=1',
                '-e','TMPDIR=/worker-tmp','-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1',
                '-e','OPENBLAS_NUM_THREADS=1']
            for src,dst,writable in mounts:
                command+=['--mount',f'type=bind,src={src.resolve()},dst={dst}'+('' if writable else ',readonly')]
            command+=['--entrypoint','python',e.IMAGE,*e.bootstrap(pin,'measurement',context=r)]
            e.a.exclusive_json(r.RUN/'measurement-start.json',dict(command=command,started_epoch=time.time(),
                no_retry=True,second_of_two_starts=True))
            begun=time.monotonic()
            cid=subprocess.check_output(command,text=True,timeout=30).strip()
            e.a.exclusive_json(r.RUN/'measurement-launch.json',dict(container_id=cid))
            while True:
                terminal=inspect(cid)
                if not terminal['State']['Running']:break
                e.common_host(context=r);normal_slot()
                alloc=e.meter.allocation(r.RUN);path=destination/'progress.json'
                if path.exists():
                    observed=json.loads(path.read_bytes())['measured']
                    e.fence(now=time.time(),cpu=cpu_debit+observed['cpu_seconds'],
                        reads=read_debit+observed['read_bytes'],output=alloc['output_bytes']+e.PREP_OUT,
                        temporary=alloc['temp_bytes']+64*MIB,context=r)
                else:e.require(time.monotonic()-begun<60,'R2_BOUNDED_MEASUREMENT_BOOTSTRAP')
                time.sleep(5)
            state=terminal['State'];e.a.exclusive_json(r.RUN/'measurement-actual-terminal.json',terminal)
            log=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=15)
            e.require(len(log)<=MIB,'R2_BOUNDED_LOG');e.a.exclusive_bytes(r.RUN/'measurement-container.log',log)
            measured=json.loads((destination/'result.json').read_bytes())
            e.require(state['Status']=='exited' and state['ExitCode']==0 and not state['Error'] and
                not any(state[k] for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
                and terminal['RestartCount']==0 and measured['passed'] is True,'R2_ACTUAL_CLEAN_MEASUREMENT')
            profile=e.validate(terminal,measured['kernel'],container_id=cid,
                command=e.bootstrap(pin,'measurement',context=r),host_netns=reg['host_netns'],resource_profile=(2,4*GIB))
            expected={dst:(str(src.resolve()),rw) for src,dst,rw in mounts}
            observed={v['Destination']:(v['Source'],v['RW']) for v in terminal['Mounts'] if v['Type']=='bind'}
            e.require(expected==observed and len(measured['groups'])==8 and measured['selection_parts']==16
                and measured['selection_rows']<=65536 and measured['source_zip_sha256']==pin,
                'R2_EXACT_MOUNTS_AND_SAME_MEASUREMENT')
            e.a.exclusive_json(r.RUN/'measurement-qualification.json',dict(profile,
                result_sha256=e.sha(destination/'result.json'),container_id=cid))
    except Exception as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:240])
        if cid and (terminal is None or terminal['State']['Running']):
            subprocess.run(['sudo','-n','docker','stop','--time','10',cid],check=False,timeout=20)
    finally:
        if measured is None and (destination/'result.json').exists():
            measured=json.loads((destination/'result.json').read_bytes())
        if measured is not None:
            cpu_debit+=math.ceil(measured['accounting']['cpu_seconds'])+2
            read_debit+=measured['accounting']['read_bytes']+MIB
        elif cid is not None:
            cpu_debit=max(cpu_debit,1200);read_debit=max(read_debit,16*GIB)
        own=e.meter.process_measurement();alloc=e.meter.allocation(r.RUN)
        cpu_debit+=own['process_tree_cpu_seconds'];read_debit+=own['process_io']['rchar']
        within=(cpu_debit<=1200 and read_debit<=16*GIB and time.time()<=r.DEADLINE and
            alloc['output_bytes']+e.PREP_OUT<=GIB and alloc['temp_bytes']+64*MIB<=2*GIB)
        completion=dict(status='R2_COMPLETE_MEASUREMENT_ONLY' if failure is None and within else 'R2_MEASUREMENT_STOP_NO_RETRY',
            failure=failure,within_new_caps=within,cpu_seconds_charged=cpu_debit,read_bytes_charged=read_debit,
            **alloc,output_allowance_bytes=e.PREP_OUT,deadline_epoch=r.DEADLINE,
            elapsed_since_activation_seconds=time.time()-r.STARTED,container_id=cid,
            source_zip_sha256=pin,consumer_released=False,raw_deleted=0,network_requests=0,
            prior_budgets_reset=False,original_completion_sha256=e.sha(r.RUN/'completion.json'))
        e.a.exclusive_json(r.RUN/'measurement-handoff-completion.json',completion)
        print(json.dumps(completion),flush=True)
    return 0 if failure is None and within else 1


if __name__=='__main__':raise SystemExit(run())
