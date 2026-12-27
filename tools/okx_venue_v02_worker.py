"""Frozen, ONE-use V02 worker; private bounded daily and recent metric pages."""
from contextlib import ExitStack
from dataclasses import asdict
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import time
from urllib.parse import urlencode

from collectors.okx.catalog import strict_json
from collectors.okx.client import public_get, decode_envelope
from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.venue_bars import DAY,crypto_registry_scope,require
from collectors.okx.venue_inventory import CORE_BASES
from collectors.okx.venue_journal import Request,VenueJournal,KINDS,TERMINAL

MIB=1024**2
GIB=1024**3
CAPS=dict(cpu_seconds=1800,prep_cpu_seconds=60,wall_seconds=14400,attempts=10000,
          response_bytes=256*MIB,output_bytes=GIB,page_response_bytes=2*MIB,
          memory_bytes=GIB,cpus=1,swap_bytes=0)
ROOT=Path('/output')


def measured_output(root):
    """Metadata only, once per request; not a scan of the market-data store."""
    total=0
    for base,folders,files in os.walk(root,followlinks=False):
        for name in [*folders,*files]:
            path=Path(base)/name
            require(not path.is_symlink(),'V02_OUTPUT_SYMLINK')
            total+=path.stat().st_blocks*512
    return total


def tasks(scopes,*,end_ms):
    instruments=[inst for kind in ('SPOT','SWAP','FUTURES') for inst in scopes[kind]['instruments']]
    by_id={inst.inst_id:inst for inst in instruments};work=[]
    # Retention-first: collect every core instrument before broad daily.
    for base in CORE_BASES:
        identity=base+'-USDT-SWAP';require(identity in by_id,'V02_CORE_ID_MISSING')
        for kind in KINDS[:-1]:
            work.append(Request(kind,asdict(by_id[identity]),1483228800000,end_ms))
    for inst in sorted(instruments,key=lambda i:(i.inst_type,i.inst_id)):
        work.append(Request('daily',asdict(inst),1483228800000,end_ms//DAY*DAY))
    return work


class Transport:
    """Durable reservation before each GET. No implicit retry or budget reset."""
    def __init__(self,root,guard,*,get=public_get,clock=time.monotonic,sleep=time.sleep):
        self.root,self.guard,self.get,self.clock,self.sleep=root,guard,get,clock,sleep
        require(not (root/'budget.json').exists(),'V02_ONE_USE_BUDGET_EXISTS')
        self.state=dict(attempts=0,response_bytes=0,unknown_reserved_bytes=0)
        self.allowed={}
        self.last=-float('inf')
        (root/'responses').mkdir()
        atomic_json(root/'budget.json',self.state)

    def fetch(self,path,params):
        if path=='/api/v5/public/instruments':
            require(params in [dict(instType=k) for k in ('SPOT','SWAP','FUTURES')],'V02_REGISTRY_ALLOWLIST')
        else:
            request=self.allowed.get((path,params.get('instId')))
            require(request is not None,'V02_FROZEN_TASK_ROUTE_ALLOWLIST')
            cursor=params.get('after',params.get('end'))
            require(params==request.params(cursor),'V02_FROZEN_TASK_PARAMETERS')
        self.guard();self.sleep(max(0,1.01-(self.clock()-self.last)));self.guard()
        require(self.state['attempts']<CAPS['attempts'],'V02_GET_CAP')
        reserve=CAPS['page_response_bytes']
        require(self.state['response_bytes']+reserve<=CAPS['response_bytes'],'V02_RESPONSE_CAP')
        self.state['attempts']+=1;number=self.state['attempts'];self.state['unknown_reserved_bytes']=reserve
        atomic_json(self.root/'budget.json',self.state)
        receipt=self.root/'responses'/f'{number:05d}.json'
        event=dict(path=path,params=params,status='RESERVED_BEFORE_GET',reserved_bytes=reserve)
        atomic_json(receipt,event);self.last=self.clock()
        # The caller generates routes/params from the frozen task/inventory,
        # never a user-provided URL, credentials or an unvalidated redirect.
        url='https://www.okx.com'+path+'?'+urlencode(sorted(params.items()))
        raw,headers=self.get(url,10,reserve-1)
        require(len(raw)<reserve,'V02_RESPONSE_RESERVATION')
        self.state['response_bytes']+=len(raw);self.state['unknown_reserved_bytes']=0
        atomic_json(self.root/'budget.json',self.state)
        source=self.root/'responses'/f'{number:05d}.body.json'
        exclusive_file(source,raw)
        event.update(status='RECEIVED_NOT_YET_INGESTED',headers=headers,bytes=len(raw),sha256=sha(source),
            observed_ms=int(time.time()*1000))
        atomic_json(receipt,event)
        require(headers.get('http_status')==200,'V02_SOURCE_HTTP_ERROR_RETAINED')
        decode_envelope(raw)  # Retain nonzero business codes before stopping.
        return raw,event['observed_ms'],number


def run():
    os.umask(0o027);registration=json.loads((ROOT/'registration.json').read_bytes())
    require(registration['caps']==CAPS,'V02_REGISTRATION_CAPS')
    require(sha(ROOT/'source.zip')==registration['source_zip_sha256'],'V02_FROZEN_SOURCE')
    require(not (ROOT/'started.json').exists(),'V02_ONE_USE_WORKER')
    deadline=registration['deadline_epoch'];previous=0
    cpu_start=time.process_time()
    resource.setrlimit(resource.RLIMIT_CPU,(CAPS['cpu_seconds']-CAPS['prep_cpu_seconds']-2,
        CAPS['cpu_seconds']-CAPS['prep_cpu_seconds']))
    resource.setrlimit(resource.RLIMIT_FSIZE,(256*MIB,256*MIB))
    def stop(signum,*_):raise TimeoutError('V02_SIGNAL_OR_ABSOLUTE_DEADLINE_'+str(signum))
    signal.signal(signal.SIGALRM,stop);signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGXCPU,stop)
    signal.alarm(max(1,int(deadline-time.time())))
    def guard():
        nonlocal previous
        require(time.time()<deadline-20,'V02_ABSOLUTE_DEADLINE')
        require(time.process_time()<CAPS['cpu_seconds']-CAPS['prep_cpu_seconds']-5,'V02_TOTAL_CPU_CAP')
        if time.monotonic()-previous<1:return
        previous=time.monotonic()
        require(sha('/identity.json')==registration['identity_sha256'] and
            sha('/policy.json')==registration['policy_sha256'] and
            sha('/canonical/release_manifest.json')==registration['manifest_sha256'] and
            Path('/proc/sys/kernel/random/boot_id').read_text().strip()==registration['boot_id'] and
            ROOT.stat().st_dev==registration['output_device'],'V02_MOUNT_PIN_BOOT_GUARD')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'V02_MONITOR_GATE')
        for path,floor in ((ROOT,305),(Path('/local-check'),105)):
            stat=os.statvfs(path)
            require(stat.f_bavail*stat.f_frsize>=floor*GIB and stat.f_favail>=100000,'V02_DISK_INODE_FLOOR')
        available=int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024
        require(available>=4*GIB,'V02_HOST_MEMORY_FLOOR')
        # Includes raw, pending, SQLite/WAL, parts, source/tests and reports.
        # 32MiB reserve covers the largest next page/WAL + external bounded log.
        require(measured_output(ROOT)+32*MIB<=CAPS['output_bytes'],'V02_ALL_OUTPUT_CAP')
        atomic_json(ROOT/'heartbeat.json',dict(at_epoch=time.time(),cpu_seconds=time.process_time(),
            deadline_epoch=deadline,status='V02_RUNNING_PRIVATE_NO_RELEASE'))
    failure=None;summary=[];transport=None
    try:
        from tools.okx_overnight.a1_meter import own_cgroup
        cgroup=own_cgroup()
        expected={'cpu.max':'100000 100000','memory.max':str(GIB),'memory.swap.max':'0','pids.max':'128'}
        require(all((cgroup/key).read_text().strip()==value for key,value in expected.items()),'V02_KERNEL_CGROUP_CAPS')
        with ExitStack() as stack:
            for index in range(5):
                handle=stack.enter_context(open('/lease'+str(index),'r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard()
            exclusive_file(ROOT/'started.json',json.dumps(dict(at_epoch=time.time(),pid=os.getpid())).encode())
            transport=Transport(ROOT,guard)
            scopes={};registry_pins={}
            for kind in ('SPOT','SWAP','FUTURES'):
                raw,observed,number=transport.fetch('/api/v5/public/instruments',dict(instType=kind))
                scopes[kind]=crypto_registry_scope(decode_envelope(raw),inst_type=kind)
                registry_pins[kind]=dict(attempt=number,sha256=hashlib.sha256(raw).hexdigest(),observed_ms=observed,
                    selected=len(scopes[kind]['instruments']),excluded=scopes[kind]['excluded'])
            work=tasks(scopes,end_ms=registration['activation_ms']//300000*300000)
            transport.allowed={(r.path,r.instrument['inst_id']):r for r in work}
            atomic_json(ROOT/'inventory.json',dict(registries=registry_pins,requests=[asdict(r) for r in work],
                current_registry_only=True,historical_universe_proof_verified=False))
            with VenueJournal(ROOT/'journal',guard=guard) as journal:
                journal.db.execute('PRAGMA wal_autocheckpoint=128')
                journal.db.execute('PRAGMA max_page_count=65536')  # 256MiB with verified page size.
                require(journal.db.execute('PRAGMA page_size').fetchone()[0]==4096,'V02_SQLITE_PAGE_SIZE')
                bindings=[(request,journal.window(request)) for request in work]
                # Metrics first, then daily round-robin to cover every instrument
                # before deep paging; all state/cursors stay on disk.
                for group in ([pair for pair in bindings if pair[0].kind!='daily'],
                              [pair for pair in bindings if pair[0].kind=='daily']):
                    active=group
                    while active:
                        following=[]
                        for request,binding in active:
                            guard()
                            if journal.pending_path(binding).exists():journal.recover(binding)
                            params=journal.next_params(binding)
                            if params is None:continue
                            raw,observed,number=transport.fetch(request.path,params)
                            result=journal.ingest(binding,raw,observed_ms=observed)
                            atomic_json(ROOT/'progress.json',dict(at_epoch=time.time(),last_kind=request.kind,
                                last_symbol=request.instrument['inst_id'],last_result=result,
                                attempts=transport.state['attempts'],response_bytes=transport.state['response_bytes'],
                                rows=journal.db.execute('SELECT COALESCE(SUM(written),0) FROM pages').fetchone()[0],
                                committed_pages=journal.db.execute('SELECT COUNT(*) FROM pages').fetchone()[0]))
                            if result['status'] not in TERMINAL:following.append((request,binding))
                        active=following
                summary=journal.summary()
                atomic_json(ROOT/'coverage.json',dict(series=summary,current_registry_only=True,
                    historical_pit_proof=False,history_complete=False,consumer_released=False))
    except BaseException as exc:
        failure=dict(type=type(exc).__name__,message=str(exc)[:240])
    finally:
        signal.alarm(0)
        report=dict(status='V02_PRIVATE_CAPTURE_STOPPED_RETAIN_ALL' if failure else 'V02_PRIVATE_CAPTURE_FINISHED_NOT_RELEASE',
            failure=failure,at_epoch=time.time(),cpu_seconds=time.process_time()-cpu_start,
            prep_cpu_seconds_charged=CAPS['prep_cpu_seconds'],budget=transport.state if transport else None,
            output_allocated_bytes=measured_output(ROOT),raw_deleted=0,consumer_released=False,
            permanent_updater=False,full_historical_membership_proved=False)
        atomic_json(ROOT/'result.json',report);print(json.dumps(report),flush=True)
    if failure:raise SystemExit(1)


if __name__=='__main__':run()
