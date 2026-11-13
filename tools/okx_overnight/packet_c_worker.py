"""One-use offline C workers; all old capture bytes remain read-only."""
from contextlib import ExitStack
import fcntl
import importlib.metadata
import io
import json
import math
import os
from pathlib import Path
import resource
import signal
import time
import unittest

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import packet_c as c,a1_meter as meter


def run_tests(names):
    """Same synthetic suites in host and pinned image; no market-data mounts."""
    start=time.monotonic();usage=resource.getrusage(resource.RUSAGE_SELF)
    before=usage.ru_utime+usage.ru_stime;reads=meter.process_io()['rchar']
    stream=io.StringIO()
    result=unittest.TextTestRunner(stream=stream,verbosity=1).run(
        unittest.defaultTestLoader.loadTestsFromNames(names))
    log=stream.getvalue();require(len(log.encode())<=8*c.MIB,'C_TEST_LOG_CAP')
    print(log,flush=True)
    measured=meter.process_measurement()
    return dict(passed=result.wasSuccessful() and not result.skipped,tests_run=result.testsRun,
        failures=len(result.failures),errors=len(result.errors),skipped=len(result.skipped),
        cpu_seconds=measured['process_tree_cpu_seconds']-before,
        read_bytes=max(0,measured['process_io']['rchar']-reads),wall_seconds=time.monotonic()-start,
        peak_rss_kib=measured['process_peak_rss_kib'],
        codec_versions={k:importlib.metadata.version(k) for k in ('pyarrow','duckdb')})


def main(stage):
    os.umask(0o027)
    if stage=='a1':
        from tools.okx_overnight.n02_worker import main as a1
        return a1(context=c)
    reg=c.bounded(Path('/n')/(stage+'-registration.json'));pin=sha('/n/source.zip')
    require(stage==reg['stage'] and reg['packet']=='C' and reg['source_zip_sha256']==pin,'C_FROZEN_REGISTRATION')
    if stage=='tests':
        signal.alarm(300);resource.setrlimit(resource.RLIMIT_CPU,(230,240))
        result=run_tests(reg['tests']);print('C_TEST_RESULT '+json.dumps(result),flush=True)
        raise SystemExit(0 if result['passed'] else 1)
    caps=c.CAPS[stage.upper()];out=Path('/n' if stage=='f0' else '/v04')
    logical=0;last=-float('inf');last_usage=0;usage={};latest={}
    group=meter.own_cgroup()
    def usage_now():
        used=dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        process=meter.process_measurement()
        return dict(process,group_cpu=int(used['usage_usec'])/1e6,
            group_peak=int((group/'memory.peak').read_text()))
    def guard():
        nonlocal last,last_usage,usage,latest
        require(time.time()<reg['deadline_epoch']-10 and time.process_time()<caps['cpu']-reg['cpu_debit']-5
            and reg['read_debit']+logical<caps['read']-c.MIB,'C_FAST_STAGE_WALL_CPU_READ')
        if time.monotonic()-last<1:return
        own=usage_now();cpu=reg['cpu_debit']+max(own['group_cpu'],own['process_tree_cpu_seconds'])
        reads=reg['read_debit']+max(logical,own['process_io']['rchar'])
        require(time.time()<reg['deadline_epoch']-10 and cpu<caps['cpu']-5
            and reads<caps['read']-c.MIB,'C_FINITE_STAGE_CPU_WALL_READ')
        last=time.monotonic()
        if last-last_usage>10:
            usage=meter.allocation(out);last_usage=last
        require(usage['temp_bytes']<=caps['temp'] and usage['output_bytes']<caps['output']-c.MIB,
            'C_ALL_STAGE_OUTPUT_TEMP')
        require(sha('/storage/_primus_metadata/release_manifest.json')==c.MANIFEST
            and sha('/identity.json')==reg['identity_sha256'] and sha('/policy.json')==reg['policy_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['clock_domain']
            and out.stat().st_dev==reg['output_device'],'C_PINS_BOOT_DEVICE')
        c.old.host_admission(bulk=out,local='/local-check',headroom=False)
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'C_FRESH_MONITOR')
        latest=dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,**usage,
            cgroup_memory_peak_bytes=own['group_peak'],process_peak_rss_kib=own['process_peak_rss_kib'])
        atomic_json(out/(stage+'-progress.json'),dict(status='C_RUNNING_PRIVATE',epoch=time.time(),**latest))
    def charge(count):
        nonlocal logical
        require(type(count) is int and count>=0,'C_EXACT_READ_CHARGE');logical+=count;guard()
    def stop(*_):raise TimeoutError('C_FINITE_STAGE_DEADLINE')
    signal.signal(signal.SIGALRM,stop);signal.signal(signal.SIGXCPU,stop);signal.signal(signal.SIGTERM,stop)
    signal.alarm(max(1,int(reg['deadline_epoch']-time.time()-5)))
    remaining=math.floor(caps['cpu']-reg['cpu_debit'])
    resource.setrlimit(resource.RLIMIT_CPU,(remaining-5,remaining))
    try:
        c.validate_activation(c.bounded(Path('/n/activation.json')),now=time.time())
        expected={'cpu.max':f"{caps['cpus']*100000} 100000",'memory.max':str(caps['memory']),
            'memory.swap.max':'0','pids.max':'128'}
        require(all((group/k).read_text().strip()==v for k,v in expected.items()),'C_KERNEL_LIMITS')
        interfaces={s.split(':')[0].strip() for s in Path('/proc/self/net/dev').read_text().splitlines()[2:]}
        require(interfaces=={'lo'} and os.readlink('/proc/self/ns/net')!=reg['host_netns'],'C_OFFLINE_NETNS')
        for name,digest in reg['source_sha256'].items():
            require(sha(Path('/tmp/source')/name)==digest,'C_EXACT_SOURCE_MEMBER')
        with ExitStack() as stack:
            for path in ['/locks/maintenance__single_heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]]:
                handle=stack.enter_context(open(path,'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard()
            if stage=='f0':
                result=c.review_capture(Path('/t1'),Path('/capture'),reg['actual_b2'],guard=guard,charge=charge)
            else:
                from tools.okx_overnight.packet_c_v04 import audit
                result=audit(Path('/venue'),out,guard=guard,charge=charge)
            guard();result['packet_c_resources']=latest
            c.old.exclusive_json(out/(stage+'-result.json'),result)
            print(json.dumps(dict(status=result['status'],resources=latest,consumer_released=False)),flush=True)
    except BaseException as exc:
        atomic_json(out/(stage+'-failure.json'),dict(status='C_STOPPED_RETAINED_NO_RETRY',stage=stage,
            error_type=type(exc).__name__,reason=str(exc)[:240],resources=latest,
            network_requests=0,raw_deleted=0,consumer_released=False))
        raise
    finally:signal.alarm(0)
