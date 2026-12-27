"""Fixed production host-phase STOP fences, never permission or measurements.

All actual ledgers, profiles, native audits and publication gates still apply.
The kernel profiling timer stops CPU even in native code. Existing per-block
guards reserve the next bounded IO operation; syscall/logical high-water is
checked again before proceeding. No phase failure retries or refunds work.
"""
from contextlib import contextmanager
import os
import hashlib
import math
from pathlib import Path, PurePosixPath
import resource
import signal
import sqlite3
import stat
import sys
import threading
import time

from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import a1_meter, f_finish_f4_whole_fit as fit

MIB=1024**2
FIELDS=fit.FIELDS
# The Assembly cap includes the original OLD measurement floor. Only its
# separately fenced delta is included again in placement_acl_cas below.
CAPS={
    'canonical_origin':dict(cpu_millis=20000,read_bytes=32*MIB,
        output_bytes=16*MIB,wall_millis=120000,temp_peak_bytes=MIB),
    'canonical_reuse':dict(cpu_millis=5000,read_bytes=8*MIB,
        output_bytes=MIB,wall_millis=60000,temp_peak_bytes=MIB),
    'assembly':dict(cpu_millis=160000,read_bytes=fit.SHADOW_READ+128*MIB,
        output_bytes=192*MIB,wall_millis=200000,temp_peak_bytes=128*MIB),
    'placement':dict(cpu_millis=30000,read_bytes=128*MIB,
        output_bytes=64*MIB,wall_millis=100000,temp_peak_bytes=128*MIB),
    'controller':dict(cpu_millis=20000,read_bytes=32*MIB,
        output_bytes=8*MIB,wall_millis=3600000,temp_peak_bytes=8*MIB),
    'scheduled_queue':dict(cpu_millis=5000,read_bytes=4*MIB,
        output_bytes=MIB,wall_millis=900000,temp_peak_bytes=MIB),
    'scheduled_heartbeat':dict(cpu_millis=5000,read_bytes=4*MIB,
        output_bytes=MIB,wall_millis=900000,temp_peak_bytes=MIB),
    'scheduled_alert':dict(cpu_millis=2000,read_bytes=8*MIB,
        output_bytes=MIB,wall_millis=900000,temp_peak_bytes=MIB),
    'finalization':dict(cpu_millis=30000,read_bytes=32*MIB,
        output_bytes=4*MIB,wall_millis=300000,temp_peak_bytes=4*MIB),
    'root_install':dict(cpu_millis=30000,read_bytes=32*MIB,
        output_bytes=2*MIB,wall_millis=300000,temp_peak_bytes=2*MIB)}
READ_RESERVE={'canonical_origin':MIB,'canonical_reuse':MIB,'assembly':128*MIB,'placement':4*MIB,
    'controller':MIB,'scheduled_queue':MIB,'scheduled_heartbeat':MIB,
    'scheduled_alert':MIB,'finalization':MIB,'root_install':MIB}
OUTPUT_RESERVE=65536
_ACTIVE=[]

def phase_cap(name):
    """Reallocate only two MiB within the already priced F4 closeout."""
    from tools.okx_overnight import f4r_context as c
    cap=CAPS[name]
    if os.environ.get(c.KEY)==c.REENTRY_NAME and name in ('finalization','root_install'):
        # The finalization root meter already enforces 2 MiB. Exchange the
        # otherwise unusable allowance; the priced sum remains exactly 6 MiB.
        other='root_install' if name=='finalization' else 'finalization'
        return dict(cap,output_bytes=CAPS[other]['output_bytes'])
    return cap


def usage():
    own=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
    process_cpu=(own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime)*1000
    group=a1_meter.own_cgroup()
    group_cpu=int(dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1000
    io=a1_meter.process_io()
    return dict(cpu_millis=process_cpu,cgroup_cpu_millis=group_cpu,
        read_bytes=io['rchar'],output_bytes=io['wchar'],wall_millis=time.monotonic()*1000)


def _inventory_origins(storage,inventory,shadow,payload,*,guard,charge):
    """Authenticate OLD row digest, then stat only its exact referenced inodes.

    The caller authenticates the ORIGINAL successful report's bytes, not a
    caller-supplied inventory pin. No payload hashes or broad storage walk.
    """
    import json
    root,inventory,shadow=map(Path,(storage,inventory,shadow))
    node=inventory.lstat();before=(node.st_dev,node.st_ino,node.st_size,node.st_mtime_ns,node.st_ctime_ns)
    require(root.resolve()==root and shadow.resolve()==shadow and inventory.resolve()==inventory
        and not inventory.is_symlink() and stat.S_ISREG(node.st_mode) and 0<node.st_size<=8*MIB
        and payload['status']=='F4_WHOLE_OLD_SHADOW_COST_NOT_COMMISSIONING'
        and 0<payload['inventory_files']<=200000
        and payload['staged']['files']==payload['inventory_files']
        and not any(Path(str(inventory)+suffix).exists() for suffix in ('-wal','-shm','-journal')),
        'F4_PRODUCTION_RETAINED_CLOSED_OLD_INVENTORY_BOUND')
    charge('read_bytes',node.st_size);digest=hashlib.sha256();nodes=[];size=0
    with sqlite3.connect(inventory.as_uri()+'?mode=ro&immutable=1',uri=True) as db:
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA cache_size=-2048');db.set_progress_handler(lambda:(guard(),0)[1],10000)
        require(db.execute("SELECT type FROM sqlite_master WHERE name='files'").fetchall()==[('table',)],
            'F4_PRODUCTION_OLD_INVENTORY_FILES_NOT_VIEW')
        for name,origin,relative,pin,length,role in db.execute('SELECT * FROM files ORDER BY public'):
            if len(nodes)%64==0:guard()
            fit.digest(pin)
            require(type(name) is str and name.startswith('crypto/okx/')
                and str(PurePosixPath(name))==name and '..' not in PurePosixPath(name).parts
                and origin=='canonical' and relative==name and len(nodes)<payload['inventory_files']
                and role in {'payload','index','descriptor','proof','catalogue'}
                and type(length) is int and length>0,
                'F4_PRODUCTION_EXACT_ORIGINAL_SIX_SCOPE_ROW')
            path=root/name;old=shadow/name;current=path.lstat();original=old.lstat()
            identity=lambda n:[n.st_dev,n.st_ino,n.st_size,n.st_mtime_ns]
            require(path.resolve()==path and old.resolve()==old and not path.is_symlink()
                and not old.is_symlink() and stat.S_ISREG(current.st_mode)
                and stat.S_ISREG(original.st_mode) and current.st_dev==root.stat().st_dev
                and current.st_size==length and identity(current)==identity(original),
                'F4_PRODUCTION_OLD_ACCEPTED_SHADOW_STILL_SAME_CANONICAL_INODE')
            nodes.append([name,*identity(current)]);size+=length
            digest.update(json.dumps([name,pin,length,role],separators=(',',':')).encode()+b'\n')
    after=inventory.stat()
    require(before==(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns)
        and len(nodes)==payload['inventory_files'] and size==payload['staged']['referenced_bytes']
        and digest.hexdigest()==payload['staged']['inventory_sha256'],
        'F4_PRODUCTION_EXACT_ALL_ORIGINAL_INVENTORY_ROWS_AND_DIGEST')
    guard();return nodes


def canonical_seen(storage,manifest_pin,*,guard,charge):
    """Keep distinct OLD evidence/current read pins through the approved bridge."""
    from tools.okx_overnight import f4r_authority as r,f4_origin_bridge as bridge
    from tools.okx_overnight import f4r_context, f4full_authority
    if f4r_context.context() and f4r_context.context()['name'] in f4r_context.UNIVERSE_CONTEXTS:
        policy=(f4r_context.authority_module(f4r_context.context()['name'])
            if f4r_context.context()['name'] in f4r_context.GAP_CONTEXTS else f4full_authority)
        require(manifest_pin==policy.MANIFEST,'F4FULL_ORIGIN_INITIAL_EXACT_READ_PIN')
        from tools.okx_overnight import f4full_origin
        proof=f4full_origin.runtime_proof(Path(storage),manifest_pin,guard=guard,charge=charge,verify_current=True)
        old=_canonical_seen_original(storage,proof['old_pin'],guard=guard,charge=charge)
        return bridge.wrap(old,proof)
    if manifest_pin==r.MANIFEST:
        proof=bridge.runtime_proof(Path(storage),manifest_pin,guard=guard,charge=charge,verify_current=True)
        old=_canonical_seen_original(storage,proof['old_pin'],guard=guard,charge=charge)
        return bridge.wrap(old,proof)
    return _canonical_seen_original(storage,manifest_pin,guard=guard,charge=charge)


def _canonical_seen_original(storage,manifest_pin,*,guard,charge):
    """Once-only initial origin from pinned full OLD shadow, <=32MiB metadata.

    Retain this SAME receipt through own-CAS: newly published candidate inodes
    must never become exempt old storage. Financial/payload hash checks still
    run independently in the original freeze/Assembly; this is allocation only.
    """
    from collectors.okx.catalog import strict_json
    from tools.okx_overnight import f_finish_activation as a
    fit.digest(manifest_pin)
    base=a.RUN/'f4-whole-old-shadow-final-20261118-v1'
    report=base/'shadow-result.json';node=report.lstat()
    require(report.resolve()==report and not report.is_symlink() and stat.S_ISREG(node.st_mode)
        and 0<node.st_size<=65536,'F4_PRODUCTION_PINNED_OLD_ORIGIN_REPORT_BOUND')
    charge('read_bytes',node.st_size);raw=report.read_bytes()
    require(hashlib.sha256(raw).hexdigest()=='7e089dc5802773ae47602babb97075cf15122decfb0591536f576f4ab8643fb7',
        'F4_PRODUCTION_ORIGINAL_AUTHENTICATED_OLD_SHADOW_REPORT_PIN')
    body=strict_json(raw);payload=body['payload']
    require(body['status']=='PASS_OLD_COST_ONLY' and body['failure'] is None
        and body['manifest_sha256']==payload['manifest_sha256']==manifest_pin
        and payload['inventory_files']==9752 and body['provider_requests']==0,
        'F4_PRODUCTION_OLD_FULL_SIX_SCOPE_MANIFEST_JOIN')
    nodes=_inventory_origins(storage,base/'whole-old-shadow/inventory.sqlite',
        base/'whole-old-shadow/shadow',payload,guard=guard,charge=charge)
    return dict(schema='HMD_F4_INITIAL_CANONICAL_INODE_ORIGIN_V1',manifest_sha256=manifest_pin,
        metadata_sha256={'old_shadow_report':hashlib.sha256(raw).hexdigest(),
            'old_inventory_rows':payload['staged']['inventory_sha256']},nodes=nodes,
        payload_bytes_read=0,unrelated_store_scanned=False)


def origin_inodes(body,storage,manifest_pin,*,guard):
    """Verify a registration-pinned receipt's exact original inode identities."""
    from tools.okx_overnight import f4_origin_bridge as bridge
    if type(body) is dict and body.get('schema')==bridge.SCHEMA:
        from tools.okx_overnight import f4r_context
        if f4r_context.context() and f4r_context.context()['name'] in f4r_context.UNIVERSE_CONTEXTS:
            from tools.okx_overnight import f4full_origin
            proof=f4full_origin.runtime_proof(Path(storage),manifest_pin,guard=guard,verify_current=False)
        else:proof=bridge.runtime_proof(Path(storage),manifest_pin,guard=guard,verify_current=False)
        body=bridge.unwrap(body,proof);manifest_pin=proof['old_pin']
    require(type(body) is dict and set(body)=={'schema','manifest_sha256','metadata_sha256','nodes',
        'payload_bytes_read','unrelated_store_scanned'}
        and body['schema']=='HMD_F4_INITIAL_CANONICAL_INODE_ORIGIN_V1'
        and body['manifest_sha256']==manifest_pin and body['payload_bytes_read']==0
        and body['unrelated_store_scanned'] is False
        and type(body['nodes']) is list and 0<len(body['nodes'])<=200000,
        'F4_PRODUCTION_EXACT_PINNED_INITIAL_ORIGIN_RECEIPT')
    root=Path(storage);seen=set();names=set()
    for number,row in enumerate(body['nodes']):
        if number%64==0:guard()
        require(type(row) is list and len(row)==5 and type(row[0]) is str
            and row[0].startswith('crypto/okx/') and row[0] not in names
            and all(type(value) is int and value>0 for value in row[1:]),
            'F4_PRODUCTION_EXACT_OLD_ORIGIN_IDENTITY_ROW')
        path=root/row[0];node=path.lstat()
        require(path.resolve()==path and not path.is_symlink() and stat.S_ISREG(node.st_mode)
            and [node.st_dev,node.st_ino,node.st_size,node.st_mtime_ns]==row[1:],
            'F4_PRODUCTION_PINNED_OLD_ORIGIN_INODE_NOT_REPLACED')
        names.add(row[0]);seen.add((node.st_dev,node.st_ino))
    return seen


class Phase:
    """One cumulative phase, pausable around separately priced real units."""
    def __init__(self,owner,name):
        self.owner,self.name=owner,name;self.cap=phase_cap(name)
        self.total={key:0 for key in self.cap};self.logical={key:0 for key in self.cap}
        self.decode=0;self.active=False;self.failed=False;self.passthrough=False

    def measure(self):
        if self.active:
            now=usage()
            current=dict(cpu_millis=max(now['cpu_millis']-self.before['cpu_millis'],
                now['cgroup_cpu_millis']-self.before['cgroup_cpu_millis']),
                read_bytes=now['read_bytes']-self.before['read_bytes'],
                output_bytes=now['output_bytes']-self.before['output_bytes'],
                wall_millis=now['wall_millis']-self.before['wall_millis'],temp_peak_bytes=0)
        else:current={key:0 for key in self.cap}
        result={key:math.ceil(self.total[key]+max(0,current[key])) for key in self.cap}
        result['read_bytes']=max(result['read_bytes'],self.logical['read_bytes'])+self.decode
        result['output_bytes']=max(result['output_bytes'],self.logical['output_bytes'])
        result['cpu_millis']=max(result['cpu_millis'],self.logical['cpu_millis'])
        return result

    def guard(self):
        self.owner.guard()
        if not self.active:
            require(self.passthrough,'F4_PRODUCTION_PHASE_GUARD_REQUIRES_ACTIVE_SCOPE')
            return  # Explicitly excluded publication/user gap.
        value=self.measure()
        self.failed=self.failed or any(value[key]>self.cap[key] for key in self.cap)
        self.failed=self.failed or value['read_bytes']+READ_RESERVE[self.name]>self.cap['read_bytes']
        self.failed=self.failed or value['output_bytes']+OUTPUT_RESERVE>self.cap['output_bytes']
        require(not self.failed,'F4_PRODUCTION_FIXED_'+self.name.upper()+'_PHASE_STOP_RETAINED')

    def charge(self,kind,amount):
        require(type(amount) is int and amount>=0 and kind in {
            'cpu_millis','read_bytes','decode_bytes','output_bytes'},
            'F4_PRODUCTION_PHASE_EXACT_FORWARD_COST')
        if self.active:
            if kind=='decode_bytes':self.decode+=amount
            else:self.logical[kind]+=amount
            self.guard()  # Refuse before forwarding the planned IO/allocation.
        self.owner.charge(kind,amount)

    def start(self):
        require(not self.active and not self.failed and not _ACTIVE
            and threading.current_thread() is threading.main_thread(),
            'F4_PRODUCTION_ONE_MAIN_THREAD_PHASE_NO_RESET')
        self.owner.guard();self.before=usage()
        self.previous_handler=signal.getsignal(signal.SIGPROF)
        self.previous_timer=signal.getitimer(signal.ITIMER_PROF)
        require(self.previous_timer==(0.0,0.0),'F4_PRODUCTION_NO_EXISTING_CPU_TIMER_WEAKENING')
        # SIG_DFL is intentionally a kernel stop, not a Python callback which
        # native code may postpone until returning to the interpreter.
        self.active=True;_ACTIVE.append(self)
        try:
            signal.signal(signal.SIGPROF,signal.SIG_DFL)
            remaining=(self.cap['cpu_millis']-self.total['cpu_millis'])/1000
            require(remaining>0,'F4_PRODUCTION_PHASE_CPU_ALREADY_EXHAUSTED')
            signal.setitimer(signal.ITIMER_PROF,remaining)
            self.guard()
        except BaseException:
            self.failed=True;self.stop(check=False);raise
        return self

    def stop(self,*,check=True):
        if not self.active:return
        value=self.measure()
        signal.setitimer(signal.ITIMER_PROF,0)
        signal.signal(signal.SIGPROF,self.previous_handler)
        self.active=False;require(_ACTIVE.pop() is self,'F4_PRODUCTION_PHASE_STACK_IDENTITY')
        # Store raw syscall totals; logical/decode are separately cumulative.
        self.total.update(value)
        self.total['read_bytes']=max(0,value['read_bytes']-self.decode)
        if check:
            self.failed=self.failed or any(value[key]>self.cap[key] for key in self.cap)
            require(not self.failed,'F4_PRODUCTION_FIXED_'+self.name.upper()+'_TERMINAL_STOP_RETAINED')

    def __enter__(self):return self.start()
    def __exit__(self,kind,value,tb):self.stop(check=kind is None)


class HostPhases:
    def __init__(self,*,guard,charge):
        require(callable(guard) and callable(charge),'F4_PRODUCTION_PHASE_ORIGINAL_GUARD_AND_METER')
        self.guard,self.charge=guard,charge;self.phases={name:Phase(self,name) for name in CAPS}

    def phase(self,name):
        require(name in self.phases,'F4_PRODUCTION_EXACT_SOURCE_PHASE')
        return self.phases[name]

    def call(self,name,callback):
        with self.phase(name):return callback()

    @contextmanager
    def context(self,name,factory):
        """Only context enter/exit; caller wraps each yielded operation too."""
        with self.phase(name) as phase:
            original=factory(phase);value=original.__enter__()
        try:yield value
        finally:
            facts=sys.exc_info()
            with self.phase(name):original.__exit__(*facts)

    @contextmanager
    def suspend(self):
        active=_ACTIVE[-1] if _ACTIVE else None
        if active is not None:active.stop();active.passthrough=True
        try:yield
        finally:
            if active is not None:active.passthrough=False;active.start()


def qualified_terms(native_reports):
    """Fixed executable bounds after BOTH actual frozen native profiles PASS.

    Caller authenticates physical receipt/source/test-ID bytes independently.
    These are cap-backed STOP envelopes, NOT measured host performance and
    never a prediction that arbitrary source data will complete within them.
    """
    require(type(native_reports) is dict and set(native_reports)=={'1g','2g'},
        'F4_PRODUCTION_BOUND_BOTH_NATIVE_PROFILE_RECEIPTS')
    source=None
    for key,result in native_reports.items():
        report=result['report'];source=source or result['source_zip_sha256']
        require(result['status']=='PASS' and result['source_zip_sha256']==source
            and report['source_zip_sha256']==source
            and report['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
            and report['failures']==report['errors']==report['skips']==0
            and report['kernel']['cgroup']['memory.max']==str(int(key[0])*1024**3),
            'F4_PRODUCTION_BOUND_ACTUAL_MATCHING_FROZEN_NATIVE_PROFILES')
    fit.digest(source);pin=hashlib.sha256(encoded(native_reports)).hexdigest()
    # One initial origin, three reuses (registration/execution), then exactly
    # one assembly and placement per original cycle. These are source hard
    # stops, not a lower quote substituted for the old2700second model.
    placement_wall=(CAPS['canonical_origin']['wall_millis']
        +3*CAPS['canonical_reuse']['wall_millis']
        +2*(CAPS['assembly']['wall_millis']+CAPS['placement']['wall_millis']))
    require(placement_wall<=900000,'F4_PRODUCTION_CUMULATIVE_PLACEMENT_WALL_SOURCE_CAPS')
    values={
        'placement_acl_cas':dict(cpu_millis=2*(30000+30054)+30000,read_bytes=560*MIB,
            output_bytes=530*MIB,wall_millis=placement_wall,temp_peak_bytes=515*MIB),
        'controller_kernel_backoff':dict(cpu_millis=40000,read_bytes=64*MIB,
            output_bytes=16*MIB,wall_millis=0,temp_peak_bytes=16*MIB),
        'scheduled_wait_heartbeat_alert':dict(cpu_millis=15000,read_bytes=80*MIB,
            output_bytes=3*MIB,wall_millis=900000,temp_peak_bytes=3*MIB),
        'ongoing_integration_finalization':{key:CAPS['finalization'][key]+CAPS['root_install'][key]
            for key in CAPS['finalization']}}
    return {name:dict(cost={key:value.get(key,0) for key in FIELDS},
        qualified=True,evidence_sha256=pin) for name,value in values.items()}
