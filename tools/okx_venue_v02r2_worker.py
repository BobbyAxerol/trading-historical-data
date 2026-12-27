"""ONE V02-R2: settled376-prefix audit -> retained response -> bounded capture."""
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import exclusive_file
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.venue_bars import require
from collectors.okx.venue_daily_v2 import VenueJournalDailyV2,retained_or_ingest_v2
from collectors.okx.venue_journal import TERMINAL,encoded
from collectors.okx.venue_recovery import inventory_bindings
from collectors.okx.venue_r2_state import (BABY,BUDGET,DEADLINE,HOST_READ_DEBIT,OLD_READ_DEBIT,
    PENDING,PINS,PREP_CPU,PRIOR_CPU,READ_CAP,RUNTIME_CPU,R2Transport,retained_quarantines,verify_inputs)
from tools.okx_overnight.a1_meter import own_cgroup,process_io
from tools.okx_venue_v02_worker import CAPS,GIB,MIB
from tools.okx_venue_v02r_worker import allocation

OLD=Path('/output');ROOT=OLD/'recovery-r2'


def prefix_audit(root,output,guard):
    import pyarrow.parquet
    baseline=process_io()['rchar'];prior=OLD_READ_DEBIT+HOST_READ_DEBIT;logical=prior
    logical+=verify_inputs(root);database=root/'journal/journal.sqlite'
    db=sqlite3.connect('file:'+str(database)+'?mode=ro',uri=True,timeout=0);db.row_factory=sqlite3.Row
    journal=VenueJournalDailyV2.__new__(VenueJournalDailyV2);journal.root=root/'journal';journal.db=db
    def fence():
        guard();require(max(logical,prior+process_io()['rchar']-baseline)<=READ_CAP,'V02R2_CUMULATIVE_PREFIX_READ_CAP')
    journal.guard=fence
    try:
        require(db.execute('PRAGMA quick_check').fetchone()[0]=='ok','V02R2_SQLITE_INTEGRITY')
        require(tuple(db.execute('SELECT COUNT(*),SUM(written),SUM(revisions),SUM(unchanged) FROM pages').fetchone())
            ==(376,40763,0,0),'V02R2_SETTLED_PREFIX_COUNTS')
        require([tuple(r) for r in db.execute('SELECT * FROM pending ORDER BY binding')]
            ==[(key,0,value) for key,value in sorted(PENDING.items())],'V02R2_EXACT_PENDING_SET')
        bindings=inventory_bindings(json.loads((root/'inventory.json').read_bytes()),journal)
        require(len(bindings)==626,'V02R2_FROZEN_626');audits=[]
        for request,binding in bindings:
            state=journal.state(binding)
            pages=list(db.execute('SELECT * FROM pages WHERE binding=? ORDER BY ordinal',(binding,)))
            require(len(pages)==state['pages'] and [p['ordinal'] for p in pages]==list(range(len(pages))),
                'V02R2_PAGE_LEDGER_CHAIN')
            for page in pages:
                for field in ('raw_path','part_path'):
                    if page[field] is None:continue
                    relative=Path(page[field]);path=journal.root/relative
                    require(not relative.is_absolute() and '..' not in relative.parts and path.resolve()==path
                        and path.stat().st_size<=8*MIB,'V02R2_SAFE_PREFIX_PATH')
                    logical+=2*path.stat().st_size;fence()
            if pages:
                minima=[p['min_ms'] for p in pages if p['min_ms'] is not None]
                require(state['cursor']==(str(minima[-1]) if minima else None),'V02R2_LAST_CURSOR')
                audits.append(dict(binding=binding,**journal.audit(binding)))
        blocked=retained_quarantines(root,journal)
        logical+=database.stat().st_size;fence();snapshot=database.read_bytes()
        require(hashlib.sha256(snapshot).hexdigest()==PINS['journal/journal.sqlite'],'V02R2_DB_CHANGED')
        exclusive_file(output/'original-journal.sqlite',snapshot);fence()
        atomic_json(output/'prefix-audit.json',dict(status='376_OLD_PAGES_EXACT_SOURCE_HASH_SCHEMA_PASS',
            rows=40763,pages=376,audits=audits,quarantined=len(blocked),logical_read_bytes=logical,
            actual_read_bytes=prior+process_io()['rchar']-baseline,cap_bytes=READ_CAP,
            old_read_debit=OLD_READ_DEBIT,host_read_debit=HOST_READ_DEBIT,consumer_released=False))
        return bindings,blocked
    finally:db.close()


def run():
    os.umask(0o027);reg=json.loads((ROOT/'registration.json').read_bytes())
    require(reg['deadline_epoch']==DEADLINE and reg['prior_cpu_debit']==PRIOR_CPU
        and reg['new_prep_cpu_debit']==PREP_CPU and reg['caps']==CAPS
        and reg['cumulative_audit_read_cap']==READ_CAP,'V02R2_FIXED_AUTHORITY')
    require(sha(ROOT/'source.zip')==reg['source_zip_sha256'] and not (ROOT/'started.json').exists(),
        'V02R2_FROZEN_ONE_USE_SOURCE')
    resource.setrlimit(resource.RLIMIT_CPU,(RUNTIME_CPU-2,RUNTIME_CPU))
    resource.setrlimit(resource.RLIMIT_FSIZE,(256*MIB,256*MIB))
    def stop(sig,*_):raise TimeoutError('V02R2_SIGNAL_OR_DEADLINE:'+str(sig))
    for sig in (signal.SIGALRM,signal.SIGTERM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(DEADLINE-time.time())))
    cgroup=own_cgroup();last=0;transport=None;failure=None;blocked={};processed=0
    def cpu():
        return max(time.process_time(),int(dict(line.split() for line in
            (cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6)
    def guard():
        nonlocal last
        require(time.time()<DEADLINE-20,'V02R2_ORIGINAL_ABSOLUTE_DEADLINE')
        require(PRIOR_CPU+PREP_CPU+cpu()<1795,'V02R2_CUMULATIVE_CPU_CAP')
        if time.monotonic()-last<1:return
        last=time.monotonic()
        require(sha('/identity.json')==reg['identity_sha256'] and sha('/policy.json')==reg['policy_sha256']
            and sha('/canonical/release_manifest.json')==reg['manifest_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id']
            and OLD.stat().st_dev==reg['output_device'],'V02R2_AUTHORITY_MOUNT_BOOT')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'V02R2_MONITOR_GATE')
        for path,floor in ((OLD,305),(Path('/local-check'),105)):
            st=os.statvfs(path)
            require(st.f_bavail*st.f_frsize>=floor*GIB and st.f_favail>=100000,'V02R2_DISK_INODE_FLOOR')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=4*GIB,
            'V02R2_HOST_MEMORY_FLOOR')
        require(allocation(OLD)+32*MIB<=CAPS['output_bytes'],'V02R2_ALL_OLD_NEW_OUTPUT_CAP')
        atomic_json(ROOT/'heartbeat.json',dict(at_epoch=time.time(),cpu_seconds_charged=PRIOR_CPU+PREP_CPU+cpu(),
            deadline_epoch=DEADLINE,status='V02R2_RUNNING_PRIVATE_NO_RELEASE',quarantined=len(blocked)))
    try:
        expected={'cpu.max':'100000 100000','memory.max':str(GIB),'memory.swap.max':'0','pids.max':'128'}
        require(all((cgroup/k).read_text().strip()==v for k,v in expected.items()),'V02R2_KERNEL_CAPS')
        with ExitStack() as stack:
            for index in range(5):
                handle=stack.enter_context(open('/lease'+str(index),'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard();exclusive_file(ROOT/'started.json',encoded(dict(at_epoch=time.time(),pid=os.getpid())))
            bindings,blocked=prefix_audit(OLD,ROOT,guard)
            (ROOT/'quarantine').mkdir()
            for binding,evidence in blocked.items():exclusive_file(ROOT/f'quarantine/{binding}.json',encoded(evidence))
            transport=R2Transport(ROOT,guard,prior=BUDGET)
            transport.allowed={(r.path,r.instrument['inst_id']):r for r,_ in bindings}
            with VenueJournalDailyV2(OLD/'journal',guard=guard) as journal:
                journal.db.execute('PRAGMA wal_autocheckpoint=128');journal.db.execute('PRAGMA max_page_count=65536')
                require(journal.db.execute('PRAGMA page_size').fetchone()[0]==4096,'V02R2_SQLITE_PAGE_SIZE')
                # Pending first, before ANY network. Known quarantines remain
                # blocked with original pending bytes and untouched cursors.
                recovered=[]
                for request,binding in bindings:
                    if binding in blocked or not journal.pending_path(binding).exists():continue
                    result,quarantine=retained_or_ingest_v2(journal,binding,ROOT/'quarantine')
                    if quarantine:blocked[binding]=quarantine
                    else:recovered.append(dict(binding=binding,written=result['written'],status=result['status']))
                require(any(r['binding']==BABY and r['written']==300 for r in recovered),
                    'V02R2_BABYDOGE_300_RECOVERY_REQUIRED_BEFORE_GET')
                atomic_json(ROOT/'pending-recovered.json',dict(recovered=recovered,attempts=BUDGET['attempts'],new_get=0))
                for group in ([p for p in bindings if p[0].kind!='daily'],[p for p in bindings if p[0].kind=='daily']):
                    active=group
                    while active:
                        following=[]
                        for request,binding in active:
                            guard()
                            if binding in blocked:continue
                            params=journal.next_params(binding)
                            if params is None:continue
                            raw,observed,_=transport.fetch(request.path,params)
                            result,quarantine=retained_or_ingest_v2(journal,binding,ROOT/'quarantine',raw=raw,observed_ms=observed)
                            if quarantine:blocked[binding]=quarantine
                            elif result['status'] not in TERMINAL:following.append((request,binding))
                            processed+=1
                            atomic_json(ROOT/'progress.json',dict(at_epoch=time.time(),last_kind=request.kind,
                                last_symbol=request.instrument['inst_id'],last_status=quarantine['status'] if quarantine else result['status'],
                                attempts=transport.state['attempts'],response_bytes=transport.state['response_bytes'],quarantined=len(blocked),
                                new_pages_processed=processed,rows=journal.db.execute('SELECT COALESCE(SUM(written),0) FROM pages').fetchone()[0],
                                committed_pages=journal.db.execute('SELECT COUNT(*) FROM pages').fetchone()[0]))
                        active=following
                atomic_json(ROOT/'coverage.json',dict(series=journal.summary(),quarantined=list(blocked.values()),
                    history_complete=False,historical_pit_proved=False,consumer_released=False))
    except BaseException as exc:failure=dict(type=type(exc).__name__,message=str(exc)[:240])
    finally:
        signal.alarm(0)
        report=dict(status='V02R2_STOPPED_RETAIN_ALL' if failure else 'V02R2_PRIVATE_FINISHED_WITH_EXPLICIT_QUARANTINE',
            failure=failure,at_epoch=time.time(),prior_cpu_debit=PRIOR_CPU,new_prep_cpu_debit=PREP_CPU,
            cpu_seconds_charged=PRIOR_CPU+PREP_CPU+cpu(),budget=transport.state if transport else BUDGET,
            quarantined=list(blocked.values()),output_allocated_or_logical_bytes=allocation(OLD),
            memory_peak_bytes=int((cgroup/'memory.peak').read_text()) if (cgroup/'memory.peak').exists() else None,
            raw_deleted=0,consumer_released=False,permanent_updater=False,history_complete=False)
        atomic_json(ROOT/'result.json',report);print(json.dumps(report),flush=True)
    if failure:raise SystemExit(1)


if __name__=='__main__':run()
