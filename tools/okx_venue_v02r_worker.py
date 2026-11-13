"""ONE approved V02-R; immutable old receipts, bounded prefix audit, no release."""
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
from collectors.okx.venue_journal import VenueJournal,TERMINAL
from collectors.okx.venue_recovery import (AUDIT_READ_CAP,DEADLINE,NEW_PREP_CPU,OLD_BUDGET,
    PENDING,PINS,PREVIOUS_READ_DEBIT,PRIOR_CPU,ResumeTransport,inventory_bindings,
    retained_or_ingest,verify_inputs)
from tools.okx_overnight.a1_meter import own_cgroup,process_io
from tools.okx_venue_v02_worker import CAPS,GIB,MIB

OLD=Path('/output');ROOT=OLD/'recovery-r'


def allocation(root):
    total=0;device=root.stat().st_dev
    for base,folders,files in os.walk(root,followlinks=False):
        for name in [*folders,*files]:
            path=Path(base)/name;st=path.lstat()
            require(not path.is_symlink() and st.st_dev==device,'V02R_OUTPUT_DEVICE_OR_LINK')
            total+=max(st.st_size,st.st_blocks*512)
    return total


def prefix_audit(root,output,guard):
    """Verify ONCE before opening a mutable journal; keep original DB snapshot.

    Logical full-file hash + readback charges AND actual read syscalls are
    bounded; prior host/diagnostic pin reads are conservatively included.
    No full history is accumulated in RAM; at most one <=400-row page.
    """
    import pyarrow.parquet  # Load dependencies BEFORE measuring audit reads.
    baseline=process_io()['rchar'];logical=PREVIOUS_READ_DEBIT
    logical+=verify_inputs(root)
    database=root/'journal/journal.sqlite'
    db=sqlite3.connect('file:'+str(database)+'?mode=ro',uri=True,timeout=0);db.row_factory=sqlite3.Row
    journal=VenueJournal.__new__(VenueJournal);journal.root=root/'journal';journal.db=db
    def fence():
        guard()
        require(max(logical,PREVIOUS_READ_DEBIT+process_io()['rchar']-baseline)<=AUDIT_READ_CAP,
            'V02R_PREFIX_AUDIT_READ_CAP')
    journal.guard=fence
    try:
        require(db.execute('PRAGMA quick_check').fetchone()[0]=='ok','V02R_SQLITE_INTEGRITY')
        require(tuple(db.execute('SELECT COUNT(*),SUM(written),SUM(revisions),SUM(unchanged) FROM pages').fetchone())
            ==(332,30234,0,0),'V02R_SETTLED_PREFIX_COUNTS')
        require([tuple(r) for r in db.execute('SELECT * FROM pending')]==[(PENDING,0,
            PINS[f'journal/{PENDING}/page-000000.json'])],'V02R_EXACT_FAILED_PENDING')
        inventory=json.loads((root/'inventory.json').read_bytes())
        bindings=inventory_bindings(inventory,journal);require(len(bindings)==626,'V02R_FROZEN_626')
        audits=[]
        for request,binding in bindings:
            state=journal.state(binding)
            pages=list(db.execute('SELECT * FROM pages WHERE binding=? ORDER BY ordinal',(binding,)))
            require(len(pages)==state['pages'] and [p['ordinal'] for p in pages]==list(range(len(pages))),
                'V02R_PAGE_LEDGER_CHAIN')
            for page in pages:
                for field in ('raw_path','part_path'):
                    if page[field] is None:continue
                    relative=Path(page[field]);path=journal.root/relative
                    require(not relative.is_absolute() and '..' not in relative.parts
                        and path.resolve()==path and path.stat().st_size<=8*MIB,'V02R_SAFE_PREFIX_PATH')
                    logical+=2*path.stat().st_size
                    fence()
            if pages:
                require(state['cursor']==str(next(p['min_ms'] for p in reversed(pages) if p['min_ms'] is not None)),
                    'V02R_LAST_DURABLE_CURSOR')
                audits.append(dict(binding=binding,**journal.audit(binding)))
        # Metadata snapshot only, not a duplicate market-data store. Original
        # raw/Parquet and original registration/result/source remain untouched.
        logical+=database.stat().st_size;fence()
        snapshot=database.read_bytes()
        require(hashlib.sha256(snapshot).hexdigest()==PINS['journal/journal.sqlite'],'V02R_PREFIX_DB_CHANGED')
        exclusive_file(output/'original-journal.sqlite',snapshot)
        gaps=[]
        for request,binding in bindings:
            if request.kind in {'daily','funding'}:continue
            series=journal.state(binding)['series']
            count=db.execute('''SELECT COUNT(*) FROM (SELECT CAST(event_key AS INTEGER)-
                LAG(CAST(event_key AS INTEGER)) OVER (ORDER BY CAST(event_key AS INTEGER)) delta
                FROM current_events WHERE series=?) WHERE delta!=300000''',(series,)).fetchone()[0]
            if count:gaps.append(dict(binding=binding,internal_non5m_steps=count))
        fence()
        result=dict(status='OLD_332_PAGES_EXACT_SOURCE_SCHEMA_HASH_PASS',pages=332,rows=30234,
            logical_read_bytes=logical,actual_read_bytes=PREVIOUS_READ_DEBIT+process_io()['rchar']-baseline,
            cap_bytes=AUDIT_READ_CAP,audits=audits,internal_5m_gaps=gaps,
            historical_pit_proved=False,history_complete=False,consumer_released=False)
        atomic_json(output/'prefix-audit.json',result)
        return bindings
    finally:db.close()


def run():
    os.umask(0o027);reg=json.loads((ROOT/'registration.json').read_bytes())
    require(reg['deadline_epoch']==DEADLINE and reg['prior_cpu_debit']==PRIOR_CPU
        and reg['new_prep_cpu_debit']==NEW_PREP_CPU and reg['caps']==CAPS,'V02R_FIXED_AUTHORITY')
    require(sha(ROOT/'source.zip')==reg['source_zip_sha256'],'V02R_FROZEN_SOURCE')
    require(not (ROOT/'started.json').exists(),'V02R_ONE_START_ONLY')
    resource.setrlimit(resource.RLIMIT_CPU,(1618,1620));resource.setrlimit(resource.RLIMIT_FSIZE,(256*MIB,256*MIB))
    def stop(sig,*_):raise TimeoutError('V02R_SIGNAL_OR_DEADLINE:'+str(sig))
    for sig in (signal.SIGALRM,signal.SIGTERM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(DEADLINE-time.time())))
    cgroup=own_cgroup();last=0;transport=None;failure=None;blocked={};completed=0
    def cpu():
        return max(time.process_time(),int(dict(line.split() for line in
            (cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6)
    def guard():
        nonlocal last
        require(time.time()<DEADLINE-20,'V02R_ORIGINAL_ABSOLUTE_DEADLINE')
        require(PRIOR_CPU+NEW_PREP_CPU+cpu()<1795,'V02R_CUMULATIVE_CPU_CAP')
        if time.monotonic()-last<1:return
        last=time.monotonic()
        require(sha('/identity.json')==reg['identity_sha256'] and sha('/policy.json')==reg['policy_sha256']
            and sha('/canonical/release_manifest.json')==reg['manifest_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['boot_id']
            and OLD.stat().st_dev==reg['output_device'],'V02R_AUTHORITY_MOUNT_BOOT')
        require(monitor_health(Path('/monitor/discord_monitor.json'),time.time())['healthy'],'V02R_MONITOR_GATE')
        for path,floor in ((OLD,305),(Path('/local-check'),105)):
            st=os.statvfs(path)
            require(st.f_bavail*st.f_frsize>=floor*GIB and st.f_favail>=100000,'V02R_DISK_INODE_FLOOR')
        require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=4*GIB,
            'V02R_HOST_MEMORY_FLOOR')
        require(allocation(OLD)+32*MIB<=CAPS['output_bytes'],'V02R_OLD_PLUS_NEW_OUTPUT_CAP')
        atomic_json(ROOT/'heartbeat.json',dict(at_epoch=time.time(),cpu_seconds_charged=PRIOR_CPU+NEW_PREP_CPU+cpu(),
            deadline_epoch=DEADLINE,status='V02R_RUNNING_PRIVATE_NO_RELEASE',quarantined=len(blocked)))
    try:
        expected={'cpu.max':'100000 100000','memory.max':str(GIB),'memory.swap.max':'0','pids.max':'128'}
        require(all((cgroup/key).read_text().strip()==value for key,value in expected.items()),'V02R_KERNEL_CAPS')
        with ExitStack() as stack:
            for index in range(5):
                handle=stack.enter_context(open('/lease'+str(index),'r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard();exclusive_file(ROOT/'started.json',json.dumps(dict(at_epoch=time.time(),pid=os.getpid())).encode())
            bindings=prefix_audit(OLD,ROOT,guard)
            transport=ResumeTransport(ROOT,guard,prior=OLD_BUDGET)
            transport.allowed={(r.path,r.instrument['inst_id']):r for r,_ in bindings}
            with VenueJournal(OLD/'journal',guard=guard) as journal:
                journal.db.execute('PRAGMA wal_autocheckpoint=128');journal.db.execute('PRAGMA max_page_count=65536')
                require(journal.db.execute('PRAGMA page_size').fetchone()[0]==4096,'V02R_SQLITE_PAGE_SIZE')
                # First recover/isolate EVERY durable pending response, before
                # any new GET. Never advance a blocked cursor or delete raw.
                for request,binding in bindings:
                    if journal.pending_path(binding).exists():
                        _,quarantine=retained_or_ingest(journal,binding,ROOT/'quarantine')
                        if quarantine:blocked[binding]=quarantine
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
                            result,quarantine=retained_or_ingest(journal,binding,ROOT/'quarantine',raw=raw,observed_ms=observed)
                            if quarantine:blocked[binding]=quarantine
                            elif result['status'] not in TERMINAL:following.append((request,binding))
                            completed+=1
                            atomic_json(ROOT/'progress.json',dict(at_epoch=time.time(),last_symbol=request.instrument['inst_id'],
                                last_kind=request.kind,last_status=quarantine['status'] if quarantine else result['status'],
                                attempts=transport.state['attempts'],response_bytes=transport.state['response_bytes'],
                                quarantined=len(blocked),new_pages_processed=completed,
                                rows=journal.db.execute('SELECT COALESCE(SUM(written),0) FROM pages').fetchone()[0],
                                committed_pages=journal.db.execute('SELECT COUNT(*) FROM pages').fetchone()[0]))
                        active=following
                atomic_json(ROOT/'coverage.json',dict(series=journal.summary(),quarantined=list(blocked.values()),
                    current_registry_only=True,historical_pit_proved=False,history_complete=False,consumer_released=False))
    except BaseException as exc:failure=dict(type=type(exc).__name__,message=str(exc)[:240])
    finally:
        signal.alarm(0)
        report=dict(status='V02R_STOPPED_RETAIN_ALL' if failure else 'V02R_PRIVATE_FINISHED_WITH_EXPLICIT_QUARANTINE',
            failure=failure,at_epoch=time.time(),prior_cpu_debit=PRIOR_CPU,new_prep_cpu_debit=NEW_PREP_CPU,
            cpu_seconds_charged=PRIOR_CPU+NEW_PREP_CPU+cpu(),budget=transport.state if transport else OLD_BUDGET,
            quarantined=list(blocked.values()),output_allocated_or_logical_bytes=allocation(OLD),
            memory_peak_bytes=int((cgroup/'memory.peak').read_text()) if (cgroup/'memory.peak').exists() else None,
            raw_deleted=0,consumer_released=False,permanent_updater=False,history_complete=False)
        atomic_json(ROOT/'result.json',report);print(json.dumps(report),flush=True)
    if failure:raise SystemExit(1)


if __name__=='__main__':run()
