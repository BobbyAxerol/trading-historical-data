"""Finite DR2 supervisor: bounded preparation BEFORE importing worker code.

No fetch, build, publication, old launcher retry, shared-slot bypass or timer.
"""
import gc
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time


def bootstrap(pin):
    if not isinstance(pin, str) or len(pin) != 64 or any(c not in '0123456789abcdef' for c in pin):
        raise ValueError('DR2_EXACT_BOOTSTRAP_PIN')
    return ['-I','-B','-c',
        "import hashlib,zipfile,os,sys;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in n.split('/') and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.a1_dr2_worker import inside;inside()"]


def preparation_limits():
    if os.getuid() != 1000 or Path.cwd().resolve() != Path('/srv/primus/src/historical-market-data'):
        raise RuntimeError('DR2_EXACT_BOBBY_PROJECT')
    entry = Path('/proc/self/cgroup').read_text().strip().split('::', 1)[1]
    scope = Path(entry).name
    if not (scope.startswith('primus-build-') and scope.endswith('.scope')):
        raise RuntimeError('DR2_ORDINARY_BUILD_SCOPE_REQUIRED')
    root = Path('/sys/fs/cgroup')/entry.lstrip('/')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',scope,
        'CPUQuota=200%','MemoryHigh=768M','MemoryMax=1G','MemorySwapMax=0','TasksMax=128'],
        check=True, timeout=15)
    expected = {'cpu.max':'200000 100000','memory.max':str(1024**3),
        'memory.swap.max':'0','pids.max':'128'}
    if any((root/name).read_text().strip() != value for name,value in expected.items()):
        raise RuntimeError('DR2_ACTUAL_PREPARATION_LIMITS')
    resource.setrlimit(resource.RLIMIT_CPU, (270,1200))
    signal.alarm(5400)  # preparation only; replaced by the fixed full deadline
    return dict(cgroup=str(root), enforced=expected, applied_before_heavy_imports=True)


def run(*, context=None):
    prep_profile = preparation_limits()
    # Heavy/local dependency imports and source closure generation are bounded
    # separately from the later256MiB lightweight supervisor, not hidden in it.
    import hashlib
    import fcntl
    from contextlib import ExitStack
    from collectors.okx.nonbook_t1 import require
    from collectors.okx.numeric_archive import atomic_json, sha
    from tools.okx_overnight import a1_dr2 as d, a1_dr2_worker, a1_meter as meter, n2_r1 as engine
    from tools.okx_overnight.a1_resume_fit import fit
    from tools.okx_overnight.n02_tests import normal_slot, inspect
    from tools.okx_overnight.n2_r2_measurement import actual_memory
    from tools.okx_overnight.n204_offline_profile import validate
    from tools.run_okx_nonbook_t1_20261112 import IMAGE, OUTPUT, S1, IDENTITY, POLICY, LEASES
    if isinstance(context, str):
        import importlib
        require(context == 'tools.okx_overnight.a1_dr3', 'DR2_EXPLICIT_SUCCESSOR_CONTEXT')
        context = importlib.import_module(context)
    d = context or d
    worker_bootstrap = getattr(d, 'bootstrap', bootstrap)
    os.umask(0o027)
    require(os.environ.get(d.APPROVAL_ENV) == 'approved' and d.STARTED <= time.time() < d.STARTED+5400
        and not d.RUN.exists(), 'DR2_ONE_FINITE_ACTIVATION_PREP_CLOCK')
    normal_slot(); admission = engine.common_host(admission=True, context=d); actual_memory()
    require(sha(d.old.old.RUN/'bulk/a1/input-inventory.json') == d.old.OLD_INVENTORY,
        'DR2_INPUT_INVENTORY_UNCHANGED')
    retained = d.retained(d.cal.RUN, d.old.RUN)
    documents = {name: json.loads((d.old.RUN/name).read_bytes()) for name in d.cal.RECEIPTS}
    d.cal.stopped_predecessor(inspect(d.cal.DR1_CID), *[documents[name] for name in d.cal.RECEIPTS])
    actual_cal = inspect('bc96c86d91a4534de06ac4bb7c307feda8f437d6212320e64b5041e0cfdc9440')
    require(actual_cal['State']['Status'] == 'exited' and actual_cal['State']['ExitCode'] == 0
        and not actual_cal['State']['Running'] and not actual_cal['State']['OOMKilled']
        and actual_cal['RestartCount'] == 0, 'DR2_CAL_ACTUAL_TERMINAL')
    inventory = json.loads((d.old.old.RUN/'bulk/a1/input-inventory.json').read_bytes())
    clone_bytes = sum(p['bytes'] for p in documents['out/prefix-proof.json']['originals'])
    verification_reads = sum(g['raw_bytes']+g['private_ledger_bytes']+g['parquet_bytes']
        for g in inventory['groups'].values())
    fit_call = getattr(d, 'remaining_fit', fit)
    extra_fit = dict(normalization=retained['normalization']) if hasattr(d, 'remaining_fit') else {}
    preview_allocation = dict(retained['allocations'])
    preview_allocation['temp_bytes'] += getattr(d, 'PREVIEW_TEMP_RESERVE', 0)
    preview = fit_call(inventory, retained['samples'], {k:v['bytes'] for k,v in retained['database_stats'].items()},
        already_cpu=retained['cpu_seconds_debit']+d.PREP_CPU+d.CONTROL_CPU,
        already_reads=d.PREP_READ, allocated=preview_allocation, clone_bytes=clone_bytes,
        verification_reads=verification_reads, controller_read_reserve=d.CONTROL_READ,
        pipeline_temp_cap=d.PIPELINE_TEMP_CAP, caps=d.CAPS, **extra_fit)
    require(not preview['blocking_resources'], 'DR2_PRESTART_REMAINING_FIT')
    source, pins = engine.source(context=d); pin = hashlib.sha256(source).hexdigest()
    require(d.SOURCE_PACKET.stat().st_size <= 65536, 'DR2_SMALL_REGISTERED_PACKET')
    packet = json.loads(d.SOURCE_PACKET.read_bytes()); d.registered(packet, pin, len(pins))
    require(packet['database_stats'] == retained['database_stats']
        and packet['retained_cpu_debit'] == retained['cpu_seconds_debit']
        and packet['retained_allocations'] == retained['allocations'], 'DR2_PRECOMMITTED_MEASUREMENT_STATS')
    require(subprocess.check_output(['git','show','HEAD:configs/'+d.SOURCE_PACKET.name])
        == d.SOURCE_PACKET.read_bytes(), 'DR2_COMMITTED_SOURCE_PACKET')
    prior_reg = json.loads((d.old.RUN/'registration.json').read_bytes())
    require(all(pins[name] == prior_reg['source_sha256'][name] for name in d.SEMANTICS),
        'DR2_IDENTICAL_PROVED_MAPPING_BEFORE_START')
    own = meter.process_measurement()
    prep_profile['measured_before_controller'] = own
    require(own['process_tree_cpu_seconds'] < d.PREP_CPU and own['process_io']['rchar'] <= d.PREP_READ,
        'DR2_PREPARATION_CPU_READ_CAP')
    gc.collect(); scope = meter.own_cgroup().name
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',scope,'CPUQuota=25%',
        'MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'], check=True, timeout=15)
    cg = meter.own_cgroup()
    expected = {'cpu.max':'25000 100000','memory.max':str(256*d.MIB),'memory.swap.max':'0','pids.max':'64'}
    require(all((cg/name).read_text().strip() == value for name,value in expected.items()),
        'DR2_ACTUAL_CONTROLLER_LIMITS')
    controller_profile = dict(cgroup=str(cg), enforced=expected,
        memory_current_bytes=int((cg/'memory.current').read_text()), applied_before_worker=True)
    d.RUN.mkdir(parents=True, mode=0o750); (d.RUN/'out/_tmp').mkdir(parents=True)
    activation = dict(packet=d.PACKET, started_epoch=d.STARTED, deadline_epoch=d.DEADLINE,
        authority='OWNER_AUTO_APPROVED_ORDERED_COMPLETION_GOAL', caps=d.CAPS, max_starts=1, retries=0,
        retained=retained, clone_bytes=clone_bytes, verification_reads=verification_reads,
        prior_budgets_reset=False, independent_read_grant_bytes=d.CAPS['read_bytes'],
        source_zip_sha256=pin, source_sha256=pins, source_packet_sha256=sha(d.SOURCE_PACKET),
        source_commit=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        initial_fit=preview, preparation_profile=prep_profile, controller_profile=controller_profile,
        admission=admission)
    d.old.old.old.exclusive_json(d.RUN/'activation.json', activation)
    d.old.old.old.exclusive_bytes(d.RUN/'source.zip', source)
    reg = dict(packet=d.PACKET, caps=d.CAPS, deadline_epoch=d.DEADLINE, max_starts=1,
        source_zip_sha256=pin, source_sha256=pins, activation_sha256=sha(d.RUN/'activation.json'),
        host_netns=os.readlink('/proc/self/ns/net'), output_device=d.RUN.stat().st_dev,
        identity_sha256=sha(IDENTITY), policy_sha256=POLICY,
        cpu_seconds_debit=retained['cpu_seconds_debit']+d.PREP_CPU+d.CONTROL_CPU,
        read_bytes_debit=d.PREP_READ+d.CONTROL_READ,
        retained_temp_debit=retained['allocations']['temp_bytes'],
        retained_output_debit=retained['allocations']['output_bytes'])
    d.old.old.old.exclusive_json(d.RUN/'registration.json', reg)
    mounts = [(d.RUN/'source.zip','/source.zip',False),(d.RUN/'activation.json','/activation.json',False),
        (d.RUN/'registration.json','/registration.json',False),(d.RUN/'out','/out',True),
        (d.RUN/'out/_tmp','/worker-tmp',True),(d.old.old.RUN,'/old',False),(d.old.RUN,'/dr1',False),
        (d.cal.RUN,'/cal',False),(OUTPUT,'/t1',False),(S1,'/s1',False),
        (engine.MANIFEST,'/manifest.json',False),(d.old.old.n.RUNTIME/'storage','/storage',False),
        (IDENTITY,'/identity.json',False),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',False),
        (d.old.old.n.RUNTIME/'state/monitoring','/monitor',False),(d.old.old.n.RUNTIME/'logs','/local-check',False)]
    mounts += getattr(d, 'ADDITIONAL_RO_MOUNTS', [])
    command = ['sudo','-n','docker','run','-d','--pull','never','--name',getattr(d,'CONTAINER_NAME','primus-hmd-okx-a1-dr2-20261114'),
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory',str(4*d.GIB),
        '--memory-swap',str(4*d.GIB),'--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m','--log-opt','max-file=1',
        '-e','TMPDIR=/worker-tmp','-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1']
    for src,dst,rw in mounts:
        command += ['--mount', f'type=bind,src={src.resolve()},dst={dst}'+('' if rw else ',readonly')]
    command += ['--entrypoint','python',IMAGE,*worker_bootstrap(pin)]
    cid = None; failure = None; terminal = None; consumed = qualified = False; last_host = 0
    def stop(*_): raise TimeoutError('DR2_CONTROLLER_SIGNAL')
    signal.signal(signal.SIGTERM,stop); signal.signal(signal.SIGALRM,stop)
    signal.alarm(max(1,int(d.DEADLINE-time.time()-30)))
    resource.setrlimit(resource.RLIMIT_CPU,(d.CONTROL_CPU-30,d.CONTROL_CPU))
    try:
        with ExitStack() as stack:
            for path in (d.old.old.n.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                h = stack.enter_context(os.fdopen(os.open(path,os.O_RDWR|os.O_NOFOLLOW),'r+'))
                fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
            normal_slot(); engine.common_host(context=d); actual_memory()
            # The committed closure was packed under the separate1GiB prep
            # envelope. Rehash small files; no repeated AST/archive expansion
            # inside the256MiB lightweight controller.
            require(all(sha(d.old.old.n.REPO/name) == digest for name,digest in pins.items())
                and sha(d.SOURCE_PACKET) == activation['source_packet_sha256'],
                'DR2_SAME_SOURCE_BEFORE_START')
            d.old.old.old.exclusive_json(d.RUN/'start.json',dict(start_number=1,retries=0,command=command))
            consumed = True; cid = subprocess.check_output(command,text=True,timeout=30).strip()
            d.old.old.old.exclusive_json(d.RUN/'launch.json',dict(container_id=cid)); begun = time.monotonic()
            print(json.dumps(dict(status=getattr(d,'START_STATUS','DR2_STARTED'),container_id=cid)),flush=True)
            while True:
                actual = inspect(cid)
                if not actual['State']['Running']: break
                own = meter.process_measurement()
                require(own['process_tree_cpu_seconds'] < d.CONTROL_CPU-30
                    and own['process_io']['rchar'] < d.CONTROL_READ-16*d.MIB
                    and time.time() < d.DEADLINE-60, 'DR2_CONTROLLER_FINALIZATION_RESERVE')
                normal_slot()
                if time.monotonic()-last_host >= 60:
                    engine.common_host(context=d); last_host=time.monotonic()
                if (d.RUN/'out/kernel.json').exists() and not qualified:
                    kernel = json.loads((d.RUN/'out/kernel.json').read_bytes())
                    checked = validate(actual,kernel,container_id=cid,command=worker_bootstrap(pin),
                        host_netns=reg['host_netns'],resource_profile=(2,4*d.GIB))
                    require({v['Destination']:(v['Source'],v['RW']) for v in actual['Mounts'] if v['Type']=='bind'}
                        == {dst:(str(src.resolve()),rw) for src,dst,rw in mounts}, 'DR2_EXACT_RO_MOUNTS')
                    atomic_json(d.RUN/'out/profile.json',dict(passed=True,profile=checked,source_zip_sha256=pin))
                    qualified=True
                require(qualified or time.monotonic()-begun < 60, 'DR2_BOUNDED_STARTUP')
                if qualified and (d.RUN/'out/progress.json').exists():
                    require(time.time()-(d.RUN/'out/progress.json').stat().st_mtime < 120,'DR2_FRESH_HEARTBEAT')
                time.sleep(1 if not qualified else 30)
            d.old.old.old.exclusive_json(d.RUN/'actual-terminal.json',actual)
            terminal=json.loads((d.RUN/'out/terminal.json').read_bytes())
            require(qualified and terminal['source_zip_sha256']==pin,'DR2_EXACT_TERMINAL_SOURCE');d.completed(actual,terminal)
    except Exception as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:240])
        if cid:
            # Fresh exact-ID observation; never infer terminal or restart from
            # an earlier observation timeout. Stop only this own finite worker.
            actual=inspect(cid)
            if actual['State']['Running']:
                subprocess.run(['sudo','-n','docker','stop','--time','30',cid],check=False,timeout=45)
                actual=inspect(cid)
            atomic_json(d.RUN/'actual-terminal.json',actual)
    finally:
        signal.alarm(0)
        if (d.RUN/'out/terminal.json').exists(): terminal=json.loads((d.RUN/'out/terminal.json').read_bytes())
        own=meter.process_measurement()
        final_cpu=None if terminal is None else terminal['cpu_seconds_charged']-d.CONTROL_CPU+max(d.CONTROL_CPU,own['process_tree_cpu_seconds'])
        final_read=None if terminal is None else terminal['read_bytes_charged']-d.CONTROL_READ+max(d.CONTROL_READ,own['process_io']['rchar'])
        if failure is None and not (final_cpu is not None and final_cpu<=d.CAPS['cpu_seconds']
                and final_read<=d.CAPS['read_bytes'] and time.time()<=d.DEADLINE):
            failure=dict(reason='DR2_SETTLED_FINAL_CAPS')
        atomic_json(d.RUN/'completion.json',dict(status=getattr(d,'CONTROL_SUCCESS','DR2_COMPLETE_PRIVATE_NOT_PUBLISHED') if failure is None else getattr(d,'WORKER_STOP','DR2_STOP_RETAINED_NO_RETRY'),
            failure=failure,container_id=cid,start_consumed=consumed,worker_terminal=terminal,
            controller=own,preparation_profile=prep_profile,controller_profile=controller_profile,
            final_cpu_seconds_charged=final_cpu,final_read_bytes_charged=final_read,
            retained_read_lower_bound=retained['spent_read_lower_bound'],older_read_tail='UNKNOWN_NOT_REFUNDED',
            independent_read_grant_bytes=d.CAPS['read_bytes'],finished_epoch=time.time(),
            prior_budgets_reset=False,consumer_released=False,network_requests=0,raw_deleted=0))
    return 0 if failure is None else 1


if __name__=='__main__': raise SystemExit(run())
