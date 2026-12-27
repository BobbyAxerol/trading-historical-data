"""One finite offline normalization measurement; never an old launcher retry."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

MIB, GIB = 1024**2, 1024**3
PACKET = 'A1-NORM1-20261114'
STARTED, DEADLINE = 1794669000, 1794671400  # fixed15:10--15:50UTC
RUN = Path('/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261114-A1-NORM1-v1').resolve()
SOURCE_ROOT = 'tools/okx_overnight/a1_norm_pilot.py'
SOURCE_PACKET = Path('/srv/primus/src/historical-market-data/configs/okx_a1_norm1_prestart_fix_20261114.json')
APPROVAL_ENV = 'PRIMUS_HMD_OKX_A1_NORM1_20261114_APPROVED'
TESTS = ['tests.test_okx_overnight_a1_exact', 'tests.test_okx_overnight_a1_pipeline',
    'tests.test_okx_nonbook_input', 'tests.test_okx_a1_normalization', 'tests.test_okx_a1_norm_pilot']
CAPS = dict(cpu_seconds=600, read_bytes=GIB, temp_bytes=128*MIB, output_bytes=16*MIB)
# Failed native pre-start qualification consumed its FULL preparation reserve.
# No runtime directory or container/start was created. Keep that cost too.
PREP_CPU, CONTROL_CPU = 240, 120
PREP_READ, CONTROL_READ = 256*MIB, 128*MIB


def receipt_bytes(root, names):
    """Verifier authenticates original byte strings, not decoded JSON objects."""
    return {name:(Path(root)/name).read_bytes() for name in names}


def bootstrap(pin):
    if len(pin) != 64 or any(c not in '0123456789abcdef' for c in pin): raise ValueError('NORM1_ZIP_PIN')
    return ['-I','-B','-c', "import hashlib,zipfile,os,sys;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in n.split('/') and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.a1_norm_pilot import inside;inside()"]


def inside():
    import importlib.metadata
    import resource
    import unittest
    from collectors.okx.core30 import monitor_health
    from collectors.okx.nonbook_t1 import require
    from collectors.okx.numeric_archive import atomic_json, sha
    from tools.okx_overnight import a1_meter as meter, a1_calibration as cal
    from tools.okx_overnight.a1_normalization import measure
    from tools.okx_overnight.n204_offline_profile import kernel_facts
    out = Path('/out'); os.umask(0o027); reg = json.loads(Path('/registration.json').read_bytes())
    reg_pin = sha('/registration.json'); end = min(DEADLINE, reg['worker_started_epoch']+600)
    require(reg['packet'] == PACKET and reg['caps'] == CAPS and reg['deadline_epoch'] == DEADLINE,
        'NORM1_EXACT_FINITE_REGISTRATION')
    require(sha('/source.zip') == reg['source_zip_sha256'] and all(sha(Path('/tmp/source')/name) == pin
        for name, pin in reg['source_sha256'].items()), 'NORM1_FROZEN_SOURCE')
    require({k:importlib.metadata.version(k) for k in ('duckdb','pyarrow')}
        == {'duckdb':'1.5.5','pyarrow':'20.0.0'}, 'NORM1_IDENTICAL_CODECS')
    cg = meter.own_cgroup()
    require(all((cg/k).read_text().strip() == v for k,v in {'cpu.max':'100000 100000',
        'memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}.items()), 'NORM1_KERNEL_CAPS')
    atomic_json(out/'kernel.json', kernel_facts()); start = time.monotonic()
    while not (out/'profile.json').exists():
        require(time.monotonic()-start < 60, 'NORM1_PROFILE_HANDSHAKE'); time.sleep(.25)
    require(json.loads((out/'profile.json').read_bytes())['passed'] is True, 'NORM1_ACTUAL_PROFILE')
    failure = None; measured = {}; logical = 0; last = -float('inf')
    def guard():
        nonlocal last
        if time.monotonic()-last < .5: return
        own = meter.process_measurement(); alloc = meter.allocation(out)
        require(time.time() < end-20 and own['process_tree_cpu_seconds']+PREP_CPU+CONTROL_CPU < 580
            and max(logical, own['process_io']['rchar'])+PREP_READ+CONTROL_READ <= CAPS['read_bytes']
            and alloc['temp_bytes']+64*MIB <= CAPS['temp_bytes']
            and alloc['output_bytes']+8*MIB <= CAPS['output_bytes'], 'NORM1_ALL_COST_FENCES')
        require(sha('/registration.json') == reg_pin and sha('/manifest.json') == cal.old.MANIFEST
            and sha('/identity.json') == reg['identity_sha256'] and sha('/policy.json') == reg['policy_sha256']
            and out.stat().st_dev == reg['output_device'], 'NORM1_FIXED_AUTHORITY_VOLUME')
        require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'], 'NORM1_MONITOR')
        cal.old.old.host_admission(bulk=out, local='/local-check', headroom=False)
        atomic_json(out/'progress.json', dict(packet=PACKET, updated_epoch=time.time(), groups=len(measured),
            cpu_seconds=own['process_tree_cpu_seconds'], logical_reads=logical)); last=time.monotonic()
    def charge(n):
        nonlocal logical
        require(type(n) is int and n >= 0, 'NORM1_NONNEGATIVE_READ'); logical += n; guard()
    def stop(*_): raise TimeoutError('NORM1_SIGNAL_OR_FINITE_DEADLINE')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU): signal.signal(sig,stop)
    resource.setrlimit(resource.RLIMIT_CPU,(210,230)); signal.alarm(max(1,int(end-time.time()-10)))
    try:
        guard(); suite = unittest.defaultTestLoader.loadTestsFromNames(TESTS)
        count = suite.countTestCases(); result = unittest.TextTestRunner(verbosity=1).run(suite)
        require(result.wasSuccessful() and not result.skipped and result.testsRun == count and count >= 20,
            'NORM1_ALL_MATCHING_FIXTURES')
        charge(64*MIB); atomic_json(out/'fixtures.json',dict(passed=True,tests_run=count,skipped=0))
        require(sha('/inventory.json') == cal.prior.OLD_INVENTORY, 'NORM1_EXACT_INVENTORY')
        selected = cal.select_whole_parts(json.loads(Path('/inventory.json').read_bytes()))
        require(selected == reg['selected'], 'NORM1_SAME_EIGHT_COMPLETE_PHYSICAL_PARTS')
        for item in selected:
            measured[item['group']] = measure(item,guard=guard,charge=charge)
            atomic_json(out/'measurements.json',measured); guard()
        require(len(measured) == 8 and sum(v['rows'] for v in measured.values()) == 77089,
            'NORM1_EXACT_COMPLETE_DENOMINATOR')
    except Exception as exc: failure=dict(type=type(exc).__name__,reason=str(exc)[:240])
    finally:
        signal.alarm(0); own=meter.process_measurement(); allocation=meter.allocation(out)
        atomic_json(out/'terminal.json',dict(status='NORM1_COMPLETE_NOT_ACCEPTANCE' if not failure else 'NORM1_STOP_NO_RETRY',
            failure=failure,measurements=measured,observed_resources=own,allocation=allocation,
            cpu_seconds_charged=PREP_CPU+CONTROL_CPU+own['process_tree_cpu_seconds'],
            read_bytes_charged=PREP_READ+CONTROL_READ+max(logical,own['process_io']['rchar']),
            finished_epoch=time.time(),source_zip_sha256=reg['source_zip_sha256'],
            consumer_released=False,network_requests=0,db_opened_for_measurement=False,raw_deleted=0))
    if failure: raise SystemExit(1)


def run():
    from tools.okx_overnight.a1_dr2_control import preparation_limits
    preparation = preparation_limits()  # before local/heavy source imports
    import fcntl
    import hashlib
    from contextlib import ExitStack
    from collectors.okx.nonbook_t1 import require
    from collectors.okx.numeric_archive import sha, atomic_json
    from tools.okx_overnight import a1_calibration as cal, a1_meter as meter, n2_r1 as engine
    from tools.okx_overnight.a1_s1_reuse import qualified_predecessor, RECEIPT_PINS, prior
    from tools.okx_overnight.n02_tests import normal_slot, inspect
    from tools.okx_overnight.n204_offline_profile import validate
    from tools.okx_overnight.n2_r2_measurement import actual_memory
    from tools.run_okx_nonbook_t1_20261112 import IMAGE, OUTPUT, IDENTITY, POLICY, LEASES
    os.umask(0o027); normal_slot()
    require(os.environ.get(APPROVAL_ENV) == 'approved' and STARTED <= time.time() < DEADLINE-600
        and not RUN.exists(), 'NORM1_NEW_FINITE_ACTIVATION_NO_RETRY')
    engine.common_host(admission=True,context=sys.modules[__name__]); actual_memory()
    documents = receipt_bytes(prior.d.RUN, RECEIPT_PINS)
    retained = qualified_predecessor(documents,inspect(prior.CONTAINER_ID))['retained_debits']
    require(retained['cpu_seconds']+60+CAPS['cpu_seconds'] <= 110000, 'NORM1_PRESERVE110000_TOTALCPU')
    source,pins=engine.source(context=sys.modules[__name__]); pin=hashlib.sha256(source).hexdigest()
    packet=json.loads(SOURCE_PACKET.read_bytes())
    require(packet == dict(packet=PACKET,started_epoch=STARTED,deadline_epoch=DEADLINE,caps=CAPS,
        source_zip_sha256=pin,members=len(pins),max_starts=1,retries=0,prior_budgets_reset=False)
        and subprocess.check_output(['git','show','HEAD:configs/'+SOURCE_PACKET.name]) == SOURCE_PACKET.read_bytes(),
        'NORM1_PRECOMMITTED_SOURCE_PACKET')
    inventory = cal.old.RUN/'bulk/a1/input-inventory.json'
    require(sha(inventory) == cal.prior.OLD_INVENTORY, 'NORM1_INVENTORY_PIN')
    selected=cal.select_whole_parts(json.loads(inventory.read_bytes()))
    own=meter.process_measurement()
    require(own['process_tree_cpu_seconds'] < 120 and own['process_io']['rchar'] <= 128*MIB, 'NORM1_PREP_COST')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',meter.own_cgroup().name,
        'CPUQuota=25%','MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,timeout=15)
    cg=meter.own_cgroup()
    require(all((cg/k).read_text().strip()==v for k,v in {'cpu.max':'25000 100000',
        'memory.max':str(256*MIB),'memory.swap.max':'0','pids.max':'64'}.items()), 'NORM1_CONTROLLER_PROFILE')
    RUN.mkdir(parents=True,mode=0o750); (RUN/'out/_tmp').mkdir(parents=True)
    cal.old.old.exclusive_bytes(RUN/'source.zip',source)
    reg=dict(packet=PACKET,caps=CAPS,deadline_epoch=DEADLINE,worker_started_epoch=time.time(),
        source_sha256=pins,source_zip_sha256=pin,selected=selected,output_device=RUN.stat().st_dev,
        identity_sha256=sha(IDENTITY),policy_sha256=POLICY,retained=retained,preparation_profile=preparation,
        host_netns=os.readlink('/proc/self/ns/net'),max_starts=1,retries=0,prior_budgets_reset=False)
    cal.old.old.exclusive_json(RUN/'registration.json',reg)
    mounts=[(RUN/'source.zip','/source.zip',False),(RUN/'registration.json','/registration.json',False),
        (RUN/'out','/out',True),(RUN/'out/_tmp','/worker-tmp',True),(OUTPUT,'/t1',False),
        (inventory,'/inventory.json',False),(engine.MANIFEST,'/manifest.json',False),(IDENTITY,'/identity.json',False),
        (Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',False),
        (cal.old.n.RUNTIME/'state/monitoring','/monitor',False),(cal.old.n.RUNTIME/'logs','/local-check',False)]
    command=['sudo','-n','docker','run','-d','--pull','never','--name','primus-hmd-okx-a1-norm1-20261114',
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice','--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1','--memory',str(2*GIB),'--memory-swap',str(2*GIB),
        '--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m',
        '--log-opt','max-size=1m','--log-opt','max-file=1','-e','TMPDIR=/worker-tmp',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1']
    for src,dst,rw in mounts:
        command+=['--mount',f'type=bind,src={src.resolve()},dst={dst}'+('' if rw else ',readonly')]
    command+=['--entrypoint','python',IMAGE,*bootstrap(pin)]
    cid=None; failure=None; qualified=False; started=time.monotonic()
    def stop(*_): raise TimeoutError('NORM1_CONTROLLER_FINITE_STOP')
    signal.signal(signal.SIGALRM,stop); signal.signal(signal.SIGTERM,stop)
    signal.alarm(min(640,max(1,int(DEADLINE-time.time()-10))))
    try:
        with ExitStack() as stack:
            for path in (cal.old.n.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                handle=stack.enter_context(Path(path).open('a+')); fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            normal_slot(); engine.common_host(context=sys.modules[__name__])
            require(all(sha(cal.old.n.REPO/name)==value for name,value in pins.items()), 'NORM1_SOURCE_BEFORE_START')
            cal.old.old.exclusive_json(RUN/'start.json',dict(start_number=1,retries=0,command=command))
            cid=subprocess.check_output(command,text=True,timeout=30).strip()
            cal.old.old.exclusive_json(RUN/'launch.json',dict(container_id=cid))
            while True:
                actual=inspect(cid)
                if not actual['State']['Running']: break
                require(time.monotonic()-started < 620 and time.time() < DEADLINE-20, 'NORM1_FIXED_END')
                own=meter.process_measurement()
                require(own['process_tree_cpu_seconds'] < CONTROL_CPU and own['process_io']['rchar'] < CONTROL_READ,
                    'NORM1_CONTROLLER_COST')
                normal_slot(); engine.common_host(context=sys.modules[__name__])
                if (RUN/'out/kernel.json').exists() and not qualified:
                    value=validate(actual,json.loads((RUN/'out/kernel.json').read_bytes()),container_id=cid,
                        command=bootstrap(pin),host_netns=reg['host_netns'],resource_profile=(1,2*GIB))
                    require({x['Destination']:(x['Source'],x['RW']) for x in actual['Mounts'] if x['Type']=='bind'}
                        == {dst:(str(src.resolve()),rw) for src,dst,rw in mounts}, 'NORM1_EXACT_RO_MOUNTS')
                    atomic_json(RUN/'out/profile.json',dict(passed=True,profile=value)); qualified=True
                require(qualified or time.monotonic()-started < 60,'NORM1_BOUNDED_HANDSHAKE')
                time.sleep(2)
            require(qualified and actual['State']['ExitCode']==0 and not actual['State']['OOMKilled']
                and not actual['State']['Error'] and actual['RestartCount']==0,'NORM1_ACTUAL_CLEAN_EXIT')
            terminal=json.loads((RUN/'out/terminal.json').read_bytes())
            require(terminal['status']=='NORM1_COMPLETE_NOT_ACCEPTANCE' and terminal['failure'] is None
                and terminal['cpu_seconds_charged'] <= CAPS['cpu_seconds']
                and terminal['read_bytes_charged'] <= CAPS['read_bytes']
                and terminal['finished_epoch'] < DEADLINE
                and len(terminal['measurements']) == 8,'NORM1_AUTHENTIC_FINAL_MEASUREMENT')
    except Exception as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:240])
        if cid:
            actual=inspect(cid)
            if actual['State']['Running']: subprocess.run(['sudo','-n','docker','stop','--time','15',cid],check=True,timeout=25)
    finally:
        signal.alarm(0)
        actual=inspect(cid) if cid else None
        terminal=json.loads((RUN/'out/terminal.json').read_bytes()) if (RUN/'out/terminal.json').exists() else None
        atomic_json(RUN/'completion.json',dict(status='NORM1_COMPLETE_NOT_ACCEPTANCE' if not failure else 'NORM1_STOP_NO_RETRY',
            failure=failure,container_id=cid,actual_terminal=actual,worker=terminal,controller=meter.process_measurement(),
            prior_budgets_reset=False,successor_full_conservative_debit=CAPS,consumer_released=False))
        print(json.dumps(dict(status='NORM1_COMPLETE_NOT_ACCEPTANCE' if not failure else 'NORM1_STOP_NO_RETRY',failure=failure)),flush=True)
    if failure: raise SystemExit(1)


if __name__ == '__main__': run()
