"""Fixture-only old/new whole quick+resource measurement, never market proof."""
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4guard_cost_authority as a, f4r_context as context


def health():
    from tools.okx_overnight import f4fit_control as ctl
    from tools.okx_overnight.f_finish_f2m_monitor import snapshot
    value=snapshot(ctl.activation.RUNTIME/'state/monitoring/discord_monitor.json')
    assert value['healthy'],'F4COST_FRESH_HEALTH_REQUIRED'
    return value


def generated():
    from tests.test_okx_f4_guard_cost import fixture
    from tools.okx_overnight import f4guard_measure as m, f4r_stop as stop
    from tools.okx_overnight import f_finish_budget as budget, f4fit_authority as old
    from tools.okx_overnight import f_finish_f4_worker as worker, a1_meter as meter
    case=fixture();db=case.db
    try:
        columns=[r[1] for r in db.execute('PRAGMA table_info(reservations)')]
        row=dict(zip(columns,db.execute('SELECT * FROM reservations LIMIT 1').fetchone()))
        for token,state,kind,reserved in ((a.TOKEN,'PENDING','PREP',a.PREP),
                (old.WORKER_TOKEN,'FAILED','WORKER',budget.costs())):
            value=dict(row,token=token,state=state,kind=kind,reserved=budget.encoded(reserved).decode(),
                gets=0,response=0)
            db.execute('INSERT INTO reservations('+','.join(columns)+') VALUES('+','.join('?' for _ in columns)+')',
                [value[k] for k in columns])
        guard=m.Guard.__new__(m.Guard)
        guard.db=db;guard.shared=case.shared.db;guard.cgroup=meter.own_cgroup()
        guard.out=Path(case.folder.name);guard.logical=lambda:0
        guard.output_highwater=guard.growth_highwater=guard.previous_growth=0
        guard.params={'profile':'finite'}
        guard.reg=dict(source_zip_sha256='b'*64,manifest_sha256=a.MANIFEST,
            deadline_epoch=a.DEADLINE,work_deadline_ms=min(a.DEADLINE-60,time.time()+600)*1000,
            work_limits=worker.costs(cpu_millis=330000,read_bytes=12*budget.GIB,
                output_bytes=376*1024**2,wall_millis=1800000),
            allocation_baseline_bytes=0,growth_baseline_bytes=0)
        guard.regpin='c'*64;guard.kernel={'container_hostname':'a'*12}
        ack=dict(registration_sha256=guard.regpin,manifest_sha256=a.MANIFEST,
            container_id='a'*64,epoch=time.time(),profile_qualified=True)
        from collectors.okx.numeric_archive import atomic_json
        atomic_json(guard.out/'guard.json',ack)
        sizes=meter.allocation(guard.out);values=[]
        # Interleave ABBA to reduce warmup/order effects. SAME actual production
        # Guard.quick/check, fresh SQL/ACK/cgroup/proc IO and live measured fence.
        for profile,name in ((profile,name) for profile in ('finite','ongoing')
                for name in ('baseline','candidate','candidate','baseline')):
            guard.params['profile']=profile
            guard._guard_costs={};cpu=time.process_time();wall=time.monotonic();before=meter.process_io()['rchar']
            function=stop.acknowledged_original if name=='baseline' else stop.acknowledged
            policy=budget.policy_sha_original if name=='baseline' else budget.policy_sha
            with patch.object(stop,'acknowledged',function),patch.object(budget,'policy_sha',policy):
                for _ in range(2000):guard.quick();guard.check(sizes)
            values.append(dict(name=name,profile=profile,calls=2000,cpu_seconds=time.process_time()-cpu,
                wall_seconds=time.monotonic()-wall,read_bytes=meter.process_io()['rchar']-before,
                allocation=sizes,subcost=guard._guard_costs))
        baseline=sum(v['cpu_seconds'] for v in values if v['name']=='baseline')
        candidate=sum(v['cpu_seconds'] for v in values if v['name']=='candidate')
        per_profile={p:1-sum(v['cpu_seconds'] for v in values if v['name']=='candidate' and v['profile']==p)/
            sum(v['cpu_seconds'] for v in values if v['name']=='baseline' and v['profile']==p)
            for p in ('finite','ongoing')}
        return dict(samples=values,savings=1-candidate/baseline,per_profile_savings=per_profile,
            production_methods=['Guard.quick','Guard.check'],callbacks_per_arm=8000,
            baseline_cpu_seconds=baseline,candidate_cpu_seconds=candidate,
            historical_cache_bound=16,no_retained_or_canonical_mounted=True)
    finally:case.doCleanups();stop._static_proof.cache_clear();stop._row_proof.cache_clear()


def inside():
    resource.setrlimit(resource.RLIMIT_CPU,(180,190));signal.alarm(210)
    from tools.okx_overnight import a1_meter as meter
    cg=meter.own_cgroup()
    assert (cg/'cpu.max').read_text().strip()=='100000 100000'
    assert (cg/'memory.max').read_text().strip()==str(1024**3)
    assert (cg/'memory.swap.max').read_text().strip()=='0'
    assert (cg/'pids.max').read_text().strip()=='128'
    suite=unittest.defaultTestLoader.loadTestsFromNames([
        'tests.test_okx_f4_guard_cost','tests.test_okx_f4r_recovery','tests.test_okx_f4_guard_path'])
    result=unittest.TextTestRunner(stream=io.StringIO()).run(suite)
    assert result.wasSuccessful() and not result.skipped
    value=generated();passed=value['savings']>=.25 and all(v>=.25 for v in value['per_profile_savings'].values())
    value.update(status='PASS' if passed else 'FAILED_PERFORMANCE_GATE',oracle_pass=True,oracle_tests=result.testsRun,
        cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime,
        read_bytes=meter.process_io()['rchar'],rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cgroup_cpu_seconds=int(dict(v.split() for v in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6)
    print('F4_GUARD_COST_PROBE '+json.dumps(value),flush=True)
    assert passed,'F4COST_WHOLE_QUICK_RESOURCE_25_PERCENT_GATE'


def run():
    from tools.okx_overnight import f4guard_control as control, f4fit_control as ctl
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.authority import exclusive_bytes,exclusive_json,host_admission
    from tools.okx_overnight.n02_bundle import closure,pack
    from tools.okx_overnight.f4_production18_protocol import IMAGE
    enforce(memory_bytes=1024**3);resource.setrlimit(resource.RLIMIT_CPU,(9,10));signal.alarm(240)
    assert context.context()['name']==context.COST_NAME
    assert time.time()+240+2*660+2*1830+300<a.DEADLINE
    with ctl.original_db() as db:a.pending(db,now_ms=ctl.now())
    root=control.ROOT;starts=list(root.glob('probe-*/intent.json'))
    assert len(starts)<2 and not (root/'probe-pass.json').exists()
    health();host_admission(bulk=root,local=ctl.activation.RUNTIME/'logs')
    folder=root/('probe-'+str(len(starts)+1));folder.mkdir(mode=0o700)
    files=closure(ctl.activation.REPO,['tools/okx_overnight/f4guard_cost_probe.py',
        'tests/test_okx_f4_guard_cost.py','tests/test_okx_f4r_recovery.py',
        'tests/test_okx_f4_guard_path.py'],expanded_cap=6*1024**2)
    head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip()
    for name,raw in files.items():assert subprocess.check_output(['git','show',head+':'+name])==raw,name
    raw,members=pack(files,expanded_cap=6*1024**2);pin=hashlib.sha256(raw).hexdigest()
    exclusive_bytes(folder/'source.zip',raw)
    bootstrap=(context.prefix()+'import hashlib,io,os,sys,zipfile;from pathlib import Path;'
        'raw=Path("/source.zip").read_bytes();assert hashlib.sha256(raw).hexdigest()=='+repr(pin)+';'
        'z=zipfile.ZipFile(io.BytesIO(raw));assert sum(v.file_size for v in z.infolist())<=6291456;'
        'z.extractall("/tmp/source");os.chdir("/tmp/source");sys.path.insert(0,"/tmp/source");'
        'from tools.okx_overnight.f4guard_cost_probe import inside;inside()')
    command=['sudo','-n','docker','create','--pull','never','--name','primus-hmd-'+root.name+'-'+folder.name,
        '--restart','no','--read-only','--network','none','--ipc','private','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','1','--memory',str(1024**3),
        '--memory-swap',str(1024**3),'--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,noexec,size=128m','--log-opt','max-size=4m','--log-opt','max-file=1',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '--mount','type=bind,src='+str(folder/'source.zip')+',dst=/source.zip,readonly',
        '--entrypoint','python',IMAGE,'-I','-B','-c',bootstrap]
    exclusive_json(folder/'intent.json',dict(source_sha256=pin,source_commit=head,command=command,
        epoch=time.time(),cpu_cap=200,read_cap=4*1024**3,wall_cap=240))
    cid=None
    try:
        cid=subprocess.check_output(command,text=True,timeout=20).strip()
        exclusive_json(folder/'created.json',dict(container_id=cid))
        subprocess.check_call(['sudo','-n','docker','start',cid],timeout=15)
        while True:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
            if not actual['State']['Running']:break
            assert time.time()<a.DEADLINE-2*660-2*1830-300
            time.sleep(1)
        output=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=15)
        exclusive_bytes(folder/'output.log',output);exclusive_json(folder/'inspect.json',actual)
        reports=[json.loads(line.split(b' ',1)[1]) for line in output.splitlines() if line.startswith(b'F4_GUARD_COST_PROBE ')]
        assert actual['Image']==IMAGE and actual['RestartCount']==0
        assert actual['State']['ExitCode']==0 and actual['State']['Pid']==0 and not actual['State']['OOMKilled']
        assert len(reports)==1;report=reports[0]
        assert report['status']=='PASS' and report['oracle_pass'] and report['savings']>=.25
        assert report['cgroup_cpu_seconds']<190 and report['read_bytes']<4*1024**3
        exclusive_json(folder/'result.json',report)
        exclusive_json(root/'probe-pass.json',dict(report,container_id=cid,source_zip_sha256=pin,source_commit=head))
        print(json.dumps(dict(status='PASS',savings=report['savings'],oracle_tests=report['oracle_tests'],container_id=cid)))
    except BaseException as error:
        exclusive_json(folder/'failure.json',dict(type=type(error).__name__,reason=str(error)[:240],container_id=cid))
        if cid:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
            if actual['State']['Running']:subprocess.run(['sudo','-n','docker','stop','--time','5',cid],timeout=15,check=True)
        raise


if __name__=='__main__':
    assert sys.argv[1:]==['run'];run()
