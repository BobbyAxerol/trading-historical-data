"""Root installer/foreman for the six approved F4 updater unit names.

No import side effects. Installation requires genuine original canary,
scheduled publication, alert and settled original ledger. The foreman has
only local DBus/Docker sockets; network/decoding run in bounded Bobby workers.
Root owns the exact accepted frontier and never follows an external manifest.
"""
import argparse
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
from datetime import datetime
import resource
import selectors
import sqlite3
import stat
import subprocess
import time

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight import f_finish_f4_operations as operations
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import n04_budget as daily,n2_services
from tools.okx_overnight.f_finish_f4_worker import bounded
from tools.okx_overnight import f4r_context

ROOT=Path(operations.CONTROL)
STATE=Path(profile.CONTROL)
PACKET=STATE/'f4-production-completion-20261118-v1'
STORAGE=Path(profile.PHYSICAL)/'storage'
REPO='/srv/primus/src/historical-market-data'
PYTHON='/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'
MIB,GIB=1024**2,1024**3
FINAL_LIMITS=daily.costs(cpu_millis=30000,read_bytes=512*MIB,output_bytes=2*MIB)
FINAL_FIELDS=('cpu_millis','read_bytes','output_bytes')
_meter=None
CONTEXT=f4r_context.context()
if CONTEXT:PACKET=CONTEXT['root']


class Finalization:
    """Actual root self/children metadata cost; never a fresh market budget.

    The coordinator already reserved this exact upper bound in its original
    day Work. Its terminal-phase consumption MUST be supplied, not reset to
    zero. A preflight checks writes before the first irreversible operation.
    Root install has the same independent envelope, not a larger copy grant.
    """
    def __init__(self,prior=None,*,own_limits=None,installation=False):
        self.envelope=FINAL_LIMITS
        if installation:
            from tools.okx_overnight.f4_production18_bounds import phase_cap
            require(prior is None and own_limits is None,'F4_INSTALL_SEPARATE_ONCE_ONLY_PHASE_METER')
            self.envelope=dict(FINAL_LIMITS,output_bytes=phase_cap('root_install')['output_bytes'])
        self.prior=daily.costs(**(prior or {}))
        self.own_limits=daily.costs(**(own_limits or self.envelope))
        require(all(0<self.own_limits[k]<=self.envelope[k] for k in FINAL_FIELDS),
            'F4_ROOT_EXACT_SUBRESERVE_INSIDE_ORIGINAL_FINALIZATION')
        require(self.prior['requests']==self.prior['response_bytes']==0
            and all(self.prior[k]<=self.envelope[k] for k in FINAL_FIELDS),
            'F4_ROOT_ORIGINAL_FINALIZATION_COST_NOT_RENEWED')
        # Include this root process's bootstrap/imports too. A freshly forked
        # installer/foreman cannot make its initial source reads disappear.
        self.cpu0=0;self.io0=0;self.reads=self.written=0
        from tools.okx_overnight.a1_meter import own_cgroup
        self.cgroup=own_cgroup()
        self.group0=max(0,self.group_cpu()-self.cpu())
        self.guard()

    @staticmethod
    def cpu():
        own=resource.getrusage(resource.RUSAGE_SELF);child=resource.getrusage(resource.RUSAGE_CHILDREN)
        return own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime

    @staticmethod
    def io():
        with open('/proc/self/io','rb') as stream:raw=stream.read(8192)
        return int(dict(line.split(b': ',1) for line in raw.splitlines())[b'rchar'])

    def group_cpu(self):
        # Includes currently live metadata CLI children, before wait()/rusage
        # can see them. Separately admitted worker/user units are not children
        # of this root foreman's cgroup and are priced by their real host.
        with (self.cgroup/'cpu.stat').open('rb') as stream:raw=stream.read(16384)
        return int(dict(line.split() for line in raw.splitlines())[b'usage_usec'])/1_000_000

    def guard(self,*,read_bytes=0,output_bytes=0):
        require(type(read_bytes) is int and type(output_bytes) is int
            and read_bytes>=0 and output_bytes>=0,'F4_ROOT_EXACT_METADATA_COST')
        self.reads+=read_bytes;self.written+=output_bytes
        current=daily.costs(cpu_millis=math.ceil(max(0,self.cpu()-self.cpu0,
                self.group_cpu()-self.group0)*1000),
            read_bytes=max(self.reads,max(0,self.io()-self.io0)),output_bytes=self.written)
        require(self.prior['requests']==self.prior['response_bytes']==0
            and all(current[k]<=self.own_limits[k]
                and current[k]+self.prior[k]<=self.envelope[k] for k in FINAL_FIELDS),
            'F4_ROOT_INCLUSIVE_FINALIZATION_RESOURCE_STOP')
        return current


def guard(**cost):
    if _meter is not None:return _meter.guard(**cost)


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*MIB):
    path=Path(path);guard(read_bytes=min(path.stat().st_size,cap+1))
    raw=bounded(path,cap);guard();return raw
def doc(path,cap=4*MIB):return strict_json(read(path,cap))


def protected(path,*,directory=False):
    path=Path(path);st=path.lstat()
    require(path.resolve()==path and not path.is_symlink() and st.st_uid==0
        and not st.st_mode&0o022 and (stat.S_ISDIR(st.st_mode) if directory else
            stat.S_ISREG(st.st_mode) and st.st_nlink==1),'F4_ROOT_EXACT_PROTECTED_NODE')
    return st


def install_bytes(path,raw,mode=0o640):
    require(os.getuid()==os.geteuid()==0,'F4_INSTALL_ROOT_ONLY')
    guard(output_bytes=len(raw))
    exclusive_bytes(path,raw);os.chown(path,0,1000);os.chmod(path,mode)
    protected(path);guard()


def write_document(path,value):
    raw=encoded(value);guard(output_bytes=len(raw));exclusive_bytes(path,raw);guard()


def command(argv,*,maximum=65536,timeout=15):
    """Bound BOTH pipes while collecting, with no shell or retry."""
    guard();process=subprocess.Popen(argv,stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    chunks={'out':bytearray(),'err':bytearray()};deadline=time.monotonic()+timeout
    try:
        with selectors.DefaultSelector() as selected:
            for stream,key in ((process.stdout,'out'),(process.stderr,'err')):
                os.set_blocking(stream.fileno(),False);selected.register(stream,selectors.EVENT_READ,key)
            while selected.get_map():
                guard();require(time.monotonic()<deadline,'F4_ROOT_METADATA_COMMAND_TIMEOUT')
                for key,_ in selected.select(min(.05,max(0,deadline-time.monotonic()))):
                    target=chunks[key.data];cap=maximum if key.data=='out' else 16384
                    raw=os.read(key.fileobj.fileno(),min(8192,cap-len(target)+1))
                    if not raw:selected.unregister(key.fileobj);continue
                    target.extend(raw);guard(read_bytes=len(raw))
                    require(len(target)<=cap,'F4_ROOT_METADATA_COMMAND_OUTPUT_CAP')
            process.wait(timeout=max(.01,deadline-time.monotonic()))
        require(process.returncode==0,'F4_ROOT_ACTUAL_METADATA_COMMAND_FAILED')
        guard();return bytes(chunks['out'])
    finally:
        if process.poll() is None:process.kill();process.wait(timeout=2)
        process.stdout.close();process.stderr.close()


def show(name,*fields):
    raw=command(['/usr/bin/systemctl','show',name,*['-p'+k for k in fields]])
    rows=[line.split('=',1) for line in raw.decode().splitlines()]
    require(all(len(row)==2 for row in rows) and len(rows)==len(fields)
        and {row[0] for row in rows}==set(fields),'F4_ROOT_EXACT_MANAGER_FIELDS_NOT_DUPLICATES')
    return dict(rows)


def frontier(value):
    keys={'schema','initial_manifest_sha256','current_manifest_sha256','previous_cycle',
        'publication_sha256','settlement_sha256','certificate_sha256'}
    from tools.okx_overnight.f4full_anchor import enabled
    extra={'metadata_anchor_sha256'} if enabled() else set()
    require(type(value) is dict and keys<=set(value)<=keys|{'mode_rotation'}|extra
        and value['schema']=='HMD_F4_ONGOING_FRONTIER_V1',
        'F4_FOREMAN_EXACT_ROOT_FRONTIER')
    for key in ('initial_manifest_sha256','current_manifest_sha256','certificate_sha256'):
        daily.identifier(value[key])
    other=[value[k] for k in ('previous_cycle','publication_sha256','settlement_sha256')]
    require(all(v is None for v in other) or all(type(v) is str for v in other),
        'F4_FOREMAN_COMPLETE_OWN_CAS_CHAIN_NOT_PARTIAL_LATEST')
    for pin in other:
        if pin is not None:daily.identifier(pin)
    if 'metadata_anchor_sha256' in value:daily.identifier(value['metadata_anchor_sha256'])
    require(other[0] is not None or value['current_manifest_sha256']==value['initial_manifest_sha256']
        or 'metadata_anchor_sha256' in value,
        'F4_FOREMAN_SEED_NOT_EXTERNAL_LATEST')
    if 'mode_rotation' in value:
        from tools.okx_overnight import f4rm_rotation as rotation
        rotation.state(value['mode_rotation'])
        if value['previous_cycle'] is None:
            require(value['mode_rotation']==rotation.empty(),'F4RM_ROOT_INITIAL_CURSOR_NO_SKIP')
    return value


def root_bootstrap(source_sha):
    daily.identifier(source_sha)
    return (f4r_context.prefix()+"import hashlib,sys;from pathlib import Path;\n"
        "base=Path('/etc/primus-hmd-volume/okx-f4-v1');p=base/'source.zip';r=p.read_bytes();\n"
        f"assert len(r)<=4194304 and hashlib.sha256(r).hexdigest()=={source_sha!r};\n"
        "sys.path.insert(0,str(p));\n"
        "from tools.okx_overnight.f4_production18_install import main;main()\n").encode()


def current(*,metadata_transition=False):
    protected(ROOT,directory=True)
    for name in ('accepted.json','certificate.json','runtime-config.json','source.zip','frontier.json','control.py'):
        protected(ROOT/name)
    accepted_raw=read(ROOT/'accepted.json',65536);accepted=strict_json(accepted_raw)
    cfg=doc(ROOT/'runtime-config.json',65536)
    from tools.okx_overnight.f4_production18_protocol import checked_config,checked_frontier
    checked_config(cfg)
    require(type(accepted) is dict and set(accepted)=={'schema','certificate_sha256','source_zip_sha256',
        'activation_binding','scope_sha256','growth_baseline_sha256','proof_files'}
        and accepted['schema']=='HMD_F4_ONGOING_ACCEPTED_CONTROL_V1'
        and cfg['accepted_control_sha256']==sha(accepted_raw)
        and cfg['source_zip_sha256']==accepted['source_zip_sha256']
        and cfg['commissioning_certificate_sha256']==accepted['certificate_sha256']
        and all(cfg[k]==accepted[k] for k in ('activation_binding','scope_sha256','growth_baseline_sha256'))
        and sha(read(ROOT/'source.zip'))==cfg['source_zip_sha256'],
        'F4_FOREMAN_FROZEN_ROOT_SOURCE_AND_ACCEPTED_CONFIGURATION')
    frozen=ongoing.certificate(read(ROOT/'certificate.json',ongoing.MAX_CERTIFICATE),
        expected_sha256=cfg['commissioning_certificate_sha256'],activation=cfg['activation_binding'],
        scope=cfg['scope_sha256'],source_sha256=cfg['source_zip_sha256'])
    protected(ROOT/'proofs',directory=True);documents={}
    for pin,name in accepted['proof_files'].items():
        daily.identifier(pin);require(name==pin+'.json','F4_ROOT_EXACT_PROTECTED_PROOF_BASENAME')
        path=ROOT/'proofs'/name;protected(path);documents[pin]=read(path,operations.MAX_PROOF_BYTES)
    operations.commissioning_bindings(frozen,documents=documents)
    chain=doc(ROOT/'frontier.json',65536);frontier(chain)
    checked_frontier(chain,cfg)
    from tools.okx_overnight import f4full_anchor as anchor
    if anchor.enabled():
        require(not (ROOT/'metadata-transition.pending').exists(),
            'F4FULL_ANCHOR_UNRESOLVED_TRANSACTION_NO_AUTOMATIC_RETRY')
        protected(ROOT/'metadata',directory=True)
        def anchored_read(path,cap):
            protected(path);return read(path,cap)
        anchored=anchor.verify(ROOT,chain,cfg,read=anchored_read)
        actual=read(STORAGE/'_primus_metadata/release_manifest.json')
        if anchored!=actual:
            require(metadata_transition is True,'F4FULL_ANCHOR_DRIFT_ONLY_CLEAN_ROOT_PRE_WORK')
            chain=_metadata_transition(cfg,chain,actual,read_anchor=anchored_read)
    require(chain['initial_manifest_sha256']==cfg['manifest_sha256']
        and chain['certificate_sha256']==cfg['commissioning_certificate_sha256']
        and sha(read(STORAGE/'_primus_metadata/release_manifest.json'))==chain['current_manifest_sha256'],
        'F4_FOREMAN_EXACT_OWN_ACCEPTED_CHAIN_NO_EXTERNAL_AUTOFOLLOW')
    return cfg,chain


def _metadata_transition(cfg,before,actual,*,read_anchor):
    """Serialized root-only checkpoint; no manifest write or Work retry."""
    from tools.okx_overnight import f4full_anchor as anchor, f4r_stop
    from tools.okx_overnight.f_finish_f4_meter import binding,policy
    require(os.getuid()==os.geteuid()==0 and anchor.enabled(),
        'F4FULL_ANCHOR_ONLY_ROOT_SERIALIZED_FOREMAN')
    from tools.okx_overnight import f4_daily_audit
    if f4_daily_audit.enabled():
        return _daily_audit_transition(cfg,before,actual,read_anchor=read_anchor)
    require(not CONTEXT or CONTEXT['name'] not in f4r_context.GAP_CONTEXTS,
        'F4GAP_EXTERNAL_MANIFEST_DRIFT_STOP_NO_AUTOMATIC_READ_REPIN')
    path=STATE/'f4-shared/ledger.sqlite'
    check=_database(path);check.close()  # Existing exact physical file only.
    cert=doc(ROOT/'certificate.json',ongoing.MAX_CERTIFICATE)
    node=path.stat()
    require(cert['ledger_identity']==dict(path=str(path),device=node.st_dev,inode=node.st_ino),
        'F4FULL_ANCHOR_SAME_ORIGINAL_CERTIFIED_LEDGER')
    def put(path,raw):
        if path.exists():
            protected(path);require(read(path,len(raw))==raw,'F4FULL_ANCHOR_IMMUTABLE_OBJECT_COLLISION')
        else:install_bytes(path,raw)
    lock=os.open(ROOT,os.O_RDONLY|os.O_DIRECTORY);db=None
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        db=sqlite3.connect(path.as_uri()+'?mode=rw',uri=True,timeout=0)
        db.row_factory=sqlite3.Row;db.execute('BEGIN IMMEDIATE')
        def clean():
            meta=db.execute('SELECT * FROM meta WHERE id=1').fetchone()
            require(meta is not None and meta['binding']==binding(cfg['activation_binding'],cfg['scope_sha256'])
                and meta['policy']==policy(cfg['scope_sha256']),
                'F4FULL_ANCHOR_ORIGINAL_SHARED_BINDING_POLICY_NOT_RESET')
            acknowledged=f4r_stop.acknowledged(db,meta)
            retained=f4r_stop.approved.OLD_SHARED if acknowledged else ''
            require(not f4r_stop.active_reason(db,meta)
                and db.execute("SELECT count(*) FROM reservations WHERE (state!='SETTLED' OR actual IS NULL) AND id!=?",
                    (retained,)).fetchone()[0]==0,
                'F4FULL_ANCHOR_NO_PENDING_WORK_OR_UNKNOWN_ACCOUNTING')
            return db.in_transaction
        require(doc(ROOT/'frontier.json',65536)==before,
            'F4FULL_ANCHOR_FRONTIER_CHANGED_BEFORE_METADATA')
        clean()
        anchor.metadata.compare(read_anchor(anchor.object_path(ROOT,
            before['current_manifest_sha256'],'manifest'),anchor.metadata.MAX_BYTES),actual,
            old_pin=before['current_manifest_sha256'],new_pin=sha(actual))
        intent=ROOT/'metadata-transition.pending'
        require(not intent.exists(),'F4FULL_ANCHOR_ONE_NEW_METADATA_TRANSACTION')
        install_bytes(intent,encoded(dict(source_zip_sha256=cfg['source_zip_sha256'],
            accepted_control_sha256=cfg['accepted_control_sha256'],frontier_before_sha256=sha(encoded(before)),
            old_manifest_sha256=before['current_manifest_sha256'],new_manifest_sha256=sha(actual),
            verified_ms=int(time.time()*1000),work_started=False)))
        after=anchor.transition(ROOT,before,cfg,actual,read=read_anchor,put=put,
            clean=clean,now_ms=int(time.time()*1000))
        require(read(STORAGE/'_primus_metadata/release_manifest.json')==actual
            and doc(ROOT/'frontier.json',65536)==before,
            'F4FULL_ANCHOR_CANONICAL_OR_FRONTIER_CHANGED_DURING_METADATA')
        pending=ROOT/'frontier.json.pending'
        require(not pending.exists(),'F4FULL_ANCHOR_NO_UNRESOLVED_METADATA_TRANSACTION')
        install_bytes(pending,encoded(after));guard();os.replace(pending,ROOT/'frontier.json')
        os.fsync(lock)
        complete=ROOT/'metadata'/(after['metadata_anchor_sha256']+'.intent')
        require(not complete.exists(),'F4FULL_ANCHOR_UNIQUE_COMPLETE_TRANSACTION')
        os.rename(intent,complete)
        metadata_fd=os.open(ROOT/'metadata',os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(metadata_fd);os.fsync(lock)
        finally:os.close(metadata_fd)
        db.rollback();return after
    finally:
        if db is not None:db.close()
        os.close(lock)


def _daily_audit_transition(cfg,before,actual,*,read_anchor):
    """One paid, root-only pre-Work audit handoff on the ORIGINAL day ledger.

    An interrupted handoff keeps its pending reservation/intent and stops.
    There is no automatic recovery, caller boolean, live-worker re-pin or
    canonical write. Root/manifest/ledger locks remain independent gates.
    """
    from tools.okx_overnight import f4_daily_audit as audit,f4full_anchor as anchor,f4r_stop
    from tools.okx_overnight.f4_production18_protocol import ROOT_FINALIZATION_RESERVE
    require(audit.enabled() and os.getuid()==os.geteuid()==0 and _meter is not None,
        'F4AUDIT_QUALIFIED_ROOT_METER_REQUIRED')
    replacement=os.environ.get(f4r_context.KEY) in (f4r_context.REPLACEMENT_NAME,*f4r_context.UTC_CONTEXTS)
    if replacement:
        require(CONTEXT and CONTEXT['name'] in (f4r_context.REPLACEMENT_NAME,*f4r_context.UTC_CONTEXTS),
            'F4REPLACE_EXACT_FROZEN_FOREMAN_CONTEXT')
        from tools.okx_overnight.a1_meter import process_io
        replacement_started=(time.monotonic(),time.process_time(),process_io()['rchar'])
    path=STATE/'f4-shared/ledger.sqlite';check=_database(path);check.close()
    cert=doc(ROOT/'certificate.json',ongoing.MAX_CERTIFICATE);node=path.stat()
    require(cert['ledger_identity']==dict(path=str(path),device=node.st_dev,inode=node.st_ino),
        'F4AUDIT_ORIGINAL_CERTIFIED_LEDGER')
    root_fd=os.open(ROOT,os.O_RDONLY|os.O_DIRECTORY);manifest_fd=None;ledger=None;finite_db=None
    allocated=0;lease=None
    def put(path,raw):
        nonlocal allocated
        if path.exists():
            protected(path);require(read(path,len(raw))==raw,'F4AUDIT_IMMUTABLE_OBJECT_COLLISION')
        else:
            install_bytes(path,raw);allocated+=path.stat().st_blocks*512
    try:
        fcntl.flock(root_fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        manifest_lock=Path(audit.MANIFEST_LOCK)
        require(manifest_lock.resolve()==manifest_lock and manifest_lock.is_file()
            and not manifest_lock.is_symlink(),'F4AUDIT_ORIGINAL_MANIFEST_LOCK')
        # flock(LOCK_EX) is valid on a read-only FD. The root foreman's
        # ProtectSystem=strict mount is intentionally NOT made writable just
        # to lock an existing inode; the lock file's bytes are never changed.
        manifest_fd=os.open(manifest_lock,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        manifest_node=os.fstat(manifest_fd)
        require(stat.S_ISREG(manifest_node.st_mode),'F4AUDIT_REGULAR_MANIFEST_LOCK')
        fcntl.flock(manifest_fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        def stable():
            require((manifest_lock.stat().st_dev,manifest_lock.stat().st_ino)
                ==(manifest_node.st_dev,manifest_node.st_ino)
                and doc(ROOT/'frontier.json',65536)==before
                and read(STORAGE/'_primus_metadata/release_manifest.json')==actual,
                'F4AUDIT_LOCK_CANONICAL_FRONTIER_CAS_RACE')
        stable()
        now_ms=int(time.time()*1000);day=now_ms//daily.DAY
        intent=ROOT/'metadata-transition.pending';receipt=ROOT/'metadata'/('audit-day-'+str(day)+'.json')
        require(not intent.exists() and not receipt.exists(),'F4AUDIT_ONCE_UTC_DAY_NO_UNRESOLVED_INTENT')
        audit_path=Path(audit.AUDIT_PATH)
        require(audit_path.resolve()==audit_path and not audit_path.is_symlink(),
            'F4AUDIT_EXACT_PHYSICAL_SOURCE_PATH')
        source=audit_path.lstat()
        require(stat.S_ISREG(source.st_mode) and source.st_uid in (0,1000)
            and not source.st_mode&0o022,'F4AUDIT_PROTECTED_SOURCE_AUDIT')
        audit_raw=read(audit_path,audit.AUDIT_CAP)
        evidence=audit.compare(read_anchor(anchor.object_path(ROOT,
            before['current_manifest_sha256'],'manifest'),anchor.metadata.MAX_BYTES),actual,audit_raw,now_ms=now_ms)
        finite_path=STATE/'budget.sqlite';finite_db=_database(finite_path)
        # Keep this read transaction until the handoff is settled: another
        # finite writer cannot commit admission while the pin is advancing.
        finite_db.execute('BEGIN')
        from tools.okx_overnight.f4hold_join import finite_prework
        hold=finite_prework(finite_db,source_sha=cfg['source_zip_sha256'],now_ms=now_ms)
        if hold is not None:evidence['passive_accounting_hold']=hold
        ledger=daily.DailyLedger(path,binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now_ms)
        db=ledger.db
        def clean():
            meta=db.execute('SELECT * FROM meta WHERE id=1').fetchone()
            require(not f4r_stop.active_reason(db,meta),'F4AUDIT_NO_ACCOUNTING_STOP')
            retained=f4r_stop.approved.OLD_SHARED if f4r_stop.acknowledged(db,meta) else ''
            audit.clean_rows(db.execute('SELECT * FROM reservations WHERE id!=?',(retained,)).fetchall(),
                own_token=None if lease is None else lease['token'])
            return True
        with ledger.transaction():clean()
        # Same item for every mode/source/pin in this UTC day: no second
        # reservation can obtain another handoff by changing an input hash.
        limits=dict(ROOT_FINALIZATION_RESERVE,wall_millis=120000)
        if replacement:
            f4replacement=f4r_context.authority_module(CONTEXT['name'])
            steady_pin=None
            if CONTEXT['name']==f4r_context.REENTRY_NAME:
                f4replacement.check_audit_day(strict_json(actual)['updated_at'],now_ms=now_ms)
                steady_pin=f4replacement.steady_completion(db,source_sha=cfg['source_zip_sha256'],now_ms=now_ms)
            if steady_pin is None:
                # Retain the original finite handoff count during commissioning.
                prior=1+sum(1 for _ in (ROOT/'metadata').glob('audit-day-*.json'))
                limits=f4replacement.metadata_limits(prior_handoffs=prior,now_ms=now_ms)
                evidence['replacement_handoff_ordinal']=prior+1
                evidence['replacement_window_deadline_epoch']=f4replacement.DEADLINE
            else:
                require(hold is None,'F4REENTRY_STEADY_METADATA_NO_OPEN_FINITE_HOLD')
                # Same measured, zero-GET cost, paid only on the ordinary day
                # ledger by the already commissioned recurring updater.
                limits=f4replacement.audit_work_limits()
                evidence['steady_commissioning_sha256']=steady_pin
            # N04 subtracts its existing 60s settlement reserve from every
            # Work deadline. Preserve that margin: 70s accounting hold means
            # exactly 10s processing, NOT permission to execute for 70s.
            # The reserve is inside the already-priced root closeout; the
            # actual 2CPU/16MiB/10s check below remains independently strict.
            limits=dict(limits,wall_millis=limits['wall_millis']+60000)
        lease=ledger.reserve(kind='work',cycle=sha(encoded([audit.POLICY,day])),
            item=sha(audit.POLICY.encode()),limits=limits,now_ms=now_ms)
        with ledger.transaction():
            clean();stable()
            if replacement:
                put(anchor.object_path(ROOT,sha(audit_raw),'json'),audit_raw)
            put(intent,encoded(dict(evidence,lease=lease,frontier_before_sha256=sha(encoded(before)))))
            after=anchor.transition(ROOT,before,cfg,actual,read=read_anchor,put=put,
                clean=clean,now_ms=now_ms)
            require(read(audit_path,audit.AUDIT_CAP)==audit_raw,'F4AUDIT_SOURCE_CHANGED_DURING_HANDOFF')
            stable();guard()
            require(int(time.time()*1000)<lease['deadline_ms'],'F4AUDIT_METADATA_WALL_DEADLINE')
            if replacement:
                require(time.monotonic()-replacement_started[0]<10
                    and time.process_time()-replacement_started[1]<2
                    and process_io()['rchar']-replacement_started[2]<=16*MIB
                    and allocated<=16*MIB,'F4REPLACE_METADATA_ACTUAL_CPU_READ_OUTPUT_WALL_BOUND')
            pending=ROOT/'frontier.json.pending'
            require(not pending.exists(),'F4AUDIT_NO_UNRESOLVED_FRONTIER')
            put(pending,encoded(after));os.replace(pending,ROOT/'frontier.json');os.fsync(root_fd)
            put(receipt,encoded(dict(evidence,lease=lease,
                metadata_anchor_sha256=after['metadata_anchor_sha256'],
                frontier_after_sha256=sha(encoded(after)),full_upper_charged=True)))
            complete=ROOT/'metadata'/(after['metadata_anchor_sha256']+'.intent')
            require(not complete.exists(),'F4AUDIT_IMMUTABLE_COMPLETE_INTENT')
            os.rename(intent,complete)
            metadata_fd=os.open(ROOT/'metadata',os.O_RDONLY|os.O_DIRECTORY)
            try:os.fsync(metadata_fd);os.fsync(root_fd)
            finally:os.close(metadata_fd)
        meta=db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()
        require(allocated<=limits['output_bytes'],'F4AUDIT_OUTPUT_WITHIN_EXISTING_RESERVE')
        # Conservative full metadata upper charge, never free IO/CPU or a
        # reset of the market cycle's separate original finalization cost.
        ledger.settle(lease['token'],actual=limits,growth_bytes=meta[0]+allocated,
            now_ms=int(time.time()*1000))
        return after
    finally:
        if ledger is not None:ledger.db.close()
        if finite_db is not None:finite_db.close()
        if manifest_fd is not None:os.close(manifest_fd)
        os.close(root_fd)


def bobby_command(mode,cfg):
    n2_services.name(mode)
    return [PYTHON,'-I','-B','-c',
        f4r_context.prefix()+'import hashlib,sys;from pathlib import Path;'
        f'p=Path({str(ROOT / "source.zip")!r});r=p.read_bytes();'
        f'assert len(r)<=4194304 and hashlib.sha256(r).hexdigest()=={cfg["source_zip_sha256"]!r};'
        'sys.path.insert(0,str(p));'
        'from tools.okx_overnight.f4_production18_ongoing import run;'
        'import json;'
        f'v=run({mode!r});print("F4_ONGOING_HOST_RESULT "+json.dumps(v,sort_keys=True),flush=True)']


def _database(path):
    path=Path(path);node=path.lstat()
    require(path.resolve()==path and not path.is_symlink() and stat.S_ISREG(node.st_mode)
        and node.st_nlink==1 and 0<node.st_size<=256*MIB,'F4_ROOT_ORIGINAL_PHYSICAL_LEDGER')
    db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=0)
    db.row_factory=sqlite3.Row
    return db


def _original_settlement(db,reg,receipt):
    expected_item=reg['source_zip_sha256'];work=None
    if reg.get('schema')=='HMD_F4_ONGOING_CONTAINER_SESSION_V1':
        from tools.okx_overnight.f_finish_f4_ongoing_worker import registered_work
        from tools.okx_overnight.f_finish_f4_meter import binding
        work=registered_work(reg['work'])
        expected_item=sha(encoded([ongoing.SCHEMA,work.certificate_sha256,
            work.source_sha256,work.cycle,work.day,strict_json(work.limits)]))
        require(work.token==reg['daily_work_token']==sha(encoded([
            binding(reg['activation_binding'],reg['scope_sha256']),'work',work.cycle,expected_item,0])),
            'F4_ROOT_ORIGINAL_ONGOING_WORK_DERIVED_ITEM_AND_TOKEN')
    row=db.execute('SELECT kind,cycle,item,state,reserved,actual FROM reservations WHERE id=?',
        (reg['daily_work_token'],)).fetchone()
    require(row is not None and tuple(row[:4])==('work',reg['cycle_sha256'],
        expected_item,'SETTLED') and row[5] is not None,
        'F4_ROOT_ACTUAL_ORIGINAL_WORK_SETTLED')
    actual=daily.costs(**strict_json(row[5]));reserved=daily.costs(**strict_json(row[4]))
    require(actual==receipt['actual'] and all(actual[k]<=reserved[k] for k in daily.CAPS)
        and (work is None or reserved==strict_json(work.limits)),
        'F4_ROOT_ORIGINAL_SETTLEMENT_NO_OVERRUN_OR_RECEIPT_SUBSTITUTION')


def _fresh_inspect(cid):
    daily.identifier(cid)
    actual=strict_json(command(['/usr/bin/docker','inspect',cid],maximum=2*MIB,timeout=20))
    require(type(actual) is list and len(actual)==1 and actual[0].get('Id')==cid,
        'F4_ROOT_ONE_FRESH_EXACT_CONTAINER')
    return actual[0]


def _actual_users(stage,mode,pub):
    """Rejoin original six queries with actual retained manager terminals.

    No rerun/query/install; a GC'd or changed user unit is unknown and blocks.
    The original runner's full PID/argv/ACL records stay required as well.
    """
    from tools.okx_overnight import f_finish_f4_user_host as users
    from tools.okx_overnight import f_finish_f4_publish as publish
    reports={}
    for view in ('shadow','post'):
        reports[view]=[]
        for username,venv in users.ENVIRONMENTS:
            tag=view+'-'+username+('-reader' if venv=='.venv-hmd-reader' else '')
            folder=stage/('host-'+mode)/'users'/tag
            config=doc(folder/'config.json',256*1024);params=config['params']
            require((params['mode'],params['username'],params['venv'],params['cycle'],params['manifest_sha256'])
                ==(view,username,venv,pub['cycle'],pub['manifest_sha256']),
                'F4_ROOT_USERS_EXACT_CYCLE_VIEW_ACCOUNT_AND_MANIFEST')
            intent=doc(folder/'start-intent.json',65536);unit=intent['unit']
            require(type(unit) is str and unit.endswith('.service') and '/' not in unit,
                'F4_ROOT_EXACT_ORIGINAL_USER_UNIT_NAME')
            name=unit[:-8];live=doc(folder/'actual-live-unit.json',256*1024)
            require(live['exact_frozen_argv_observed'] is True,'F4_ROOT_USERS_ACTUAL_ARGV_REQUIRED')
            users.profile(live['properties'],params,name=name)
            terminal=doc(folder/'terminal.json',65536)
            require(terminal['status']=='ACTUAL_USER_UNIT_PASS' and terminal['failure'] is None
                and terminal['actual_systemd_run_returncode']==0
                and terminal['actual_live_profile_collected'] is True
                and terminal['exact_owned_argv_observed'] is True,'F4_ROOT_ORIGINAL_ACTUAL_USER_TERMINAL')
            fresh=show(unit,'Id','Result','ExecMainStatus','NRestarts','ExecStart','User','Group')
            require(fresh['Id']==unit and fresh['Result']=='success' and fresh['ExecMainStatus']=='0'
                and fresh['NRestarts']=='0' and fresh['ExecStart']==live['properties']['ExecStart']
                and fresh['User']==str(params['uid']) and fresh['Group']==str(params['gid']),
                'F4_ROOT_FRESH_USER_MANAGER_TERMINAL_AND_SAME_EXEC')
            result=users.result(doc(folder/'result.json',2*MIB),params,name=name)
            reports[view].append(result)
        users.equality(reports[view])
    publish.cross_view(reports['shadow'],reports['post'])
    return {view:[sha(encoded(row)) for row in values] for view,values in reports.items()}


def _scheduled(reg,stage):
    from tools.okx_overnight import f_finish_f4_schedule as schedule
    evidence=doc(stage/'scheduled/scheduled-trigger-evidence.json',2*MIB)
    require(type(evidence) is dict and set(evidence)=={'schema','registration_sha256','actual'}
        and evidence['schema']=='HMD_F4_ACTUAL_SCHEDULED_TRIGGER_V1'
        and evidence['registration_sha256']==sha(read(stage/'scheduled/registration.json',65536)),
        'F4_ROOT_ORIGINAL_SCHEDULED_REGISTRATION_EVIDENCE')
    actual=evidence['actual']
    for item in actual['fragments'].values():
        require(type(item['raw']) is str,'F4_ROOT_SCHEDULE_LITERAL_FRAGMENT_BYTES')
        item['raw']=item['raw'].encode()
        path=Path(item['path']);protected(path)
        require(read(path,65536)==item['raw'],'F4_ROOT_FRESH_ORIGINAL_SCHEDULE_FRAGMENT')
    require(type(actual['journal']) is str,'F4_ROOT_SCHEDULE_JOURNAL_TEXT')
    actual['journal']=actual['journal'].encode();schedule._validate(reg,actual)
    # A Bobby-supplied manager row cannot substitute for the real PID1 journal.
    invocation=actual['invocation'];boot=actual['boot']
    raw=command(['/usr/bin/journalctl','--no-pager','--quiet','--output=json','--all',
        '--boot='+boot,'UNIT='+reg['scheduled_trigger_reference']['service'],
        'INVOCATION_ID='+invocation,'MESSAGE_ID='+schedule.STARTING,'_PID=1','_UID=0','--lines=16'],
        maximum=128*1024)
    matches=[strict_json(line) for line in raw.splitlines() if line.strip()]
    original=[strict_json(line) for line in actual['journal'].splitlines() if line.strip()
        and strict_json(line).get('INVOCATION_ID')==invocation]
    require(len(matches)==len(original)==1 and all(matches[0].get(k)==v for k,v in original[0].items()),
        'F4_ROOT_FRESH_TRUSTED_PID1_SCHEDULE_RECORD_NOT_SUPPLIED_GREEN')
    return sha(read(stage/'scheduled/scheduled-trigger-evidence.json',2*MIB))


def _native_profiles(config):
    """Re-observe both original offline containers, never execute a test."""
    from tools.okx_overnight import f4_production18_protocol as native
    from tools.okx_overnight.f4_production18_protocol import native_profile_paths
    pins={};identity=None
    expected=native_profile_paths(PACKET,finite_name=CONTEXT['native_pair'][0],
        ongoing_name=CONTEXT['native_pair'][1]) if CONTEXT else native_profile_paths(PACKET)
    require(config['native_profiles']==expected,'F4_ROOT_ONLY_ORIGINAL_TWO_NATIVE_QUALIFICATIONS')
    for role,memory in (('finite',2*GIB),('ongoing',GIB)):
        folder=Path(expected[role]);cfg=doc(folder/'config.json');result=doc(folder/'result.json',16*MIB)
        report=result['report'];params=cfg['params'];cid=result['container_id']
        require(cfg['source_zip_sha256']==config['source_zip_sha256']==result['source_zip_sha256']
            and sha(read(folder/'source.zip'))==config['source_zip_sha256']
            and result['status']=='PASS' and result['failure'] is None
            and report['status']=='FROZEN_NATIVE_PASS_NOT_COMMISSIONING'
            and report['source_zip_sha256']==config['source_zip_sha256']
            and report['tests_run']==params['expected_tests']==len(params['expected_test_ids'])
            and report['expected_test_ids_sha256']==params['expected_test_ids_sha256']
                ==sha(json.dumps(params['expected_test_ids'],separators=(',',':')).encode())
            and report['failures']==report['errors']==report['skips']==0,
            'F4_ROOT_GENUINE_SAME_SOURCE_FULL_NATIVE_NO_SKIP_RESULT')
        exact=(cfg['source_sha256'],params['expected_test_ids'])
        require(identity is None or identity==exact,'F4_ROOT_BOTH_NATIVE_PROFILES_SAME_SOURCE_AND_SUITE')
        identity=exact;actual=_fresh_inspect(cid);host=actual['HostConfig'];state=actual['State']
        require(actual['Image']==native.IMAGE and actual['RestartCount']==0
            and state['Status']=='exited' and state['Pid']==state['ExitCode']==0
            and not state['OOMKilled'] and not state['Error'] and not state['Running']
            and host['ReadonlyRootfs'] and host['NetworkMode']=='none' and host['NanoCpus']==10**9
            and host['Memory']==host['MemorySwap']==memory and host['PidsLimit']==128
            and host['CapDrop']==['ALL'] and host['SecurityOpt']==['no-new-privileges']
            and host['CgroupParent']=='primus-build.slice' and host['RestartPolicy']['Name']=='no'
            and actual['Config']['User']=='1000:1000' and actual['Config']['Entrypoint']==['python']
            and actual['Config']['Cmd']==['-I','-B','-c',native.native_bootstrap(config['source_zip_sha256'],params)]
            and len(actual['Mounts'])==1 and actual['Mounts'][0]['Source']==str(folder/'source.zip')
            and actual['Mounts'][0]['Destination']=='/source.zip' and actual['Mounts'][0]['RW'] is False,
            'F4_ROOT_ACTUAL_ORIGINAL_NATIVE_PROFILE_MOUNT_AND_FROZEN_COMMAND')
        logs=command(['/usr/bin/docker','logs',cid],maximum=4*MIB,timeout=20)
        records=[strict_json(line.split(b' ',1)[1]) for line in logs.splitlines()
            if line.startswith(b'F4_PRODUCTION_NATIVE_RESULT ')]
        require(records==[report],'F4_ROOT_ACTUAL_NATIVE_LOG_NOT_WRITABLE_GREEN_RESULT')
        pins[role]=sha(encoded(dict(container_id=cid,config_sha256=sha(read(folder/'config.json')),
            result_sha256=sha(read(folder/'result.json',16*MIB)),report_sha256=sha(encoded(report)))))
    return pins


def verify_commissioning(config,*,allow_pending_finite=False):
    """Independent original physical gates, before certificate construction.

    Root is mandatory. Generated fixtures/content_bindings alone NEVER pass:
    exact live manager/terminal Docker, original ledgers, root transport proof
    and trusted PID1 records are collected here. No market payload is scanned.
    """
    require(os.getuid()==os.geteuid()==0 and type(allow_pending_finite) is bool,
        'F4_ROOT_INDEPENDENT_COMMISSIONING_ONLY')
    native_qualification=_native_profiles(config)
    stage=CONTEXT['stage'] if CONTEXT else STATE/'f4-stage-1'
    cycles={};regs={};settlements={};actual_users={}
    source=Path(config['source_path'])
    require(source==stage/'source.zip' and sha(read(source))==config['source_zip_sha256'],
        'F4_ROOT_EXACT_QUALIFIED_ORIGINAL_SOURCE')
    from tools.okx_overnight import f_finish_f4_worker as finite_worker
    from tools.okx_overnight import f_finish_f4_host_cycle as host_cycle
    shared_path=STATE/'f4-shared/ledger.sqlite';shared=_database(shared_path)
    finite=_database(STATE/'budget.sqlite')
    try:
        for mode in ('canary','scheduled'):
            folder=stage/mode;raw=read(folder/'registration.json',65536);reg=strict_json(raw);pin=sha(raw)
            require(all(reg[k]==config[k] for k in ('source_zip_sha256','finite_token',
                'activation_binding','scope_sha256')) and reg['mode']==mode
                and reg['relative_folder']==stage.name+'/'+mode,'F4_ROOT_SAME_ORIGINAL_FINITE_CYCLES')
            kernel=doc(folder/'kernel.json',128*1024)
            # Completed original leases are evidence, not fresh admission.
            # Validate at the actual kernel clock; do not renew/reuse them.
            kernel_at=kernel['collected_epoch_ns']/1_000_000_000
            finite_worker.registration(reg,relative=reg['relative_folder'],now=kernel_at)
            launch=doc(folder/'launch-intent.json',65536);argv=launch['argv']
            from tools.okx_overnight.f4_production18_protocol import frozen_bootstrap
            cmd=frozen_bootstrap(config['source_zip_sha256'],reg['relative_folder'],pin)
            require(argv==profile.create_argv(mode=mode,name=reg['container_name'],source=str(source),command=cmd)
                and launch['registration_sha256']==pin and launch['source_sha256']==config['source_zip_sha256'],
                'F4_ROOT_EXACT_ORIGINAL_WORKER_LAUNCH_NOT_RELABELED_CANARY')
            cid=doc(folder/'container.json',65536)['container_id'];actual=_fresh_inspect(cid)
            profile.check_execution(actual,kernel,mode=mode,container_id=cid,command=cmd,
                source_zip_sha256=config['source_zip_sha256'],source=str(source),
                host_namespaces=reg['host_namespaces'],terminal=True)
            terminal=doc(folder/'terminal.json',4*MIB);result=doc(folder/'result.json',4*MIB)
            host_cycle.envelope(result,terminal,reg,registration_pin=pin,cid=cid)
            require(kernel['registration_sha256']==pin,'F4_ROOT_ORIGINAL_KERNEL_REGISTRATION')
            pub=doc(stage/('host-'+mode)/'cycle-publication.json',MIB)
            require(pub['status']==operations.PUBLICATION and pub['mode']==mode
                and pub['cycle']==reg['cycle_sha256'] and pub['container_id']==cid
                and pub['source_zip_sha256']==config['source_zip_sha256']
                and pub['previous_manifest_sha256']==reg['manifest_sha256']
                and all(pub[k] is True for k in ('original_native_source_cycle_authenticated',
                    'actual_three_environments_pre_and_post_passed','consumer_released')),
                'F4_ROOT_ORIGINAL_FULL_SIX_FAMILY_PUBLICATION')
            completion=doc(folder/'host-cycle-result.json',MIB)
            require(completion['publication_sha256']==sha(encoded(pub))
                and completion['registration_sha256']==pin and completion['container_id']==cid
                and reg['phase_started_epoch']<=kernel_at
                <=datetime.fromisoformat(actual['State']['FinishedAt'].removesuffix('Z')+'+00:00').timestamp()
                <=terminal['finished_epoch']<=completion['completed_ms']/1000
                <min(reg['deadline_epoch'],reg['work_deadline_ms']/1000),
                'F4_ROOT_EXACT_ORIGINAL_COMPLETION_BYTES')
            receipt=doc(folder/'inclusive-host-settlement.json',MIB);_original_settlement(shared,reg,receipt)
            actual_users[mode]=_actual_users(stage,mode,pub)
            cycles[mode]=pub;regs[mode]=reg;settlements[mode]=sha(encoded(receipt))
        require(cycles['scheduled']['previous_manifest_sha256']==cycles['canary']['manifest_sha256']
            and cycles['canary']['cycle']!=cycles['scheduled']['cycle']
            and cycles['canary']['container_id']!=cycles['scheduled']['container_id']
            and regs['canary']['daily_work_token']!=regs['scheduled']['daily_work_token'],
            'F4_ROOT_DISTINCT_GENUINE_SCHEDULED_SUCCESSOR')
        scheduled_pin=_scheduled(regs['scheduled'],stage)
        row=finite.execute('SELECT stage,kind,source_sha,state,actual FROM reservations WHERE token=?',
            (config['finite_token'],)).fetchone()
        expected='PENDING' if allow_pending_finite else 'PASS'
        pending_allowed=[config['finite_token']]
        if CONTEXT and CONTEXT['name'] in f4r_context.CPU_CONTEXTS:
            from tools.okx_overnight import f4cpu
            f4cpu.worker_limit(finite,settled=not allow_pending_finite)
            if allow_pending_finite:pending_allowed.append(f4cpu.CPU_TOKEN)
        if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
            from tools.okx_overnight.f4commission_network import pending_observations
            if pending_observations(finite,source_sha=config['source_zip_sha256']):
                from tools.okx_overnight.f4commission_authority import OBS_TOKEN
                pending_allowed.append(OBS_TOKEN)
        from tools.okx_overnight import f4dated_authority as dated
        financial_source=dated.financial_source(finite,token=config['finite_token'],
            executable_sha256=config['source_zip_sha256'])
        require(row is not None and tuple(row[:4])==('F4','WORKER',financial_source,expected)
            and (allow_pending_finite or row[4] is not None)
            and finite.execute("SELECT count(*) FROM reservations WHERE state='PENDING' AND token NOT IN ("+
                ','.join('?' for _ in pending_allowed)+')',pending_allowed).fetchone()[0]==0,
            'F4_ROOT_EXACT_ORIGINAL_FINITE_DISPOSITION_NO_FOREIGN_PENDING')
        from tools.okx_overnight import f4r_stop
        meta=shared.execute('SELECT * FROM meta WHERE id=1').fetchone()
        acknowledged=f4r_stop.acknowledged(shared,meta) if CONTEXT else False
        allowed_old=f4r_stop.approved.OLD_SHARED if acknowledged else ''
        require(shared.execute("SELECT count(*) FROM reservations WHERE (state!='SETTLED' OR actual IS NULL) AND id!=?",
            (allowed_old,)).fetchone()[0]==0 and not f4r_stop.active_reason(shared,meta),
            'F4_ROOT_ALL_ORIGINAL_DAY_ROWS_SETTLED_NO_UNKNOWN_OR_STOP')
        baseline=read(STATE/'f4-shared/baseline.json',65536);base=strict_json(baseline)
        require(base==dict(schema='HMD_F4_IMMUTABLE_GROWTH_BASELINE_V1',
            activation_binding=config['activation_binding'],scope_sha256=config['scope_sha256'],
            allocation_bytes=base.get('allocation_bytes')) and type(base['allocation_bytes']) is int
            and base['allocation_bytes']>=0 and all(reg['growth_baseline_sha256']==sha(baseline)
                for reg in regs.values()),'F4_ROOT_SAME_ORIGINAL_IMMUTABLE_GROWTH_BASELINE')
        heartbeat=read(PACKET/'heartbeat.json',65536);beat=operations.checked_heartbeat(strict_json(heartbeat))
        scheduled=cycles['scheduled']
        require(beat['cycle']==scheduled['cycle'] and beat['source_sha256']==config['source_zip_sha256']
            and beat['manifest_sha256']==scheduled['manifest_sha256']
            and beat['phase']==operations.scheduled_phase(historical_gaps=bool(CONTEXT
                and CONTEXT['name'] in f4r_context.GAP_CONTEXTS))
            and beat['pending_rows']==beat['paused_series']==0,
            'F4_ROOT_ACTUAL_SCHEDULED_HEARTBEAT_BINDING')
        transport=PACKET/'alert-transport.json';protected(transport);alert=doc(transport,65536)
        payload=read(PACKET/'discord-payload.json',65536)
        require(alert['schema']=='HMD_F4_ACTUAL_DISCORD_TRANSPORT_V1' and alert['status']=='DELIVERED'
            and alert.get('http_success_observed') is True
            and alert['heartbeat_sha256']==sha(heartbeat) and alert['payload_sha256']==sha(payload)
            and alert['source_zip_sha256']==config['source_zip_sha256'] and alert['cycle']==scheduled['cycle']
            and strict_json(payload)==operations.discord_payload(beat,reason='COMMISSIONING_TEST'),
            'F4_ROOT_ACTUAL_PROTECTED_HTTP_DELIVERY_NOT_BOBBY_GREEN')
        observed=show(alert['unit'],'Id','Result','ExecMainStatus','NRestarts','InvocationID')
        require(observed==alert['actual_unit'] and observed['Id']==alert['unit']
            and observed['Result']=='success' and observed['ExecMainStatus']==observed['NRestarts']=='0'
            and len(observed['InvocationID'])==32,'F4_ROOT_FRESH_ACTUAL_ALERT_UNIT_TERMINAL')
        manifest=sha(read(STORAGE/'_primus_metadata/release_manifest.json'))
        require(manifest==scheduled['manifest_sha256'],'F4_ROOT_ONLY_OWN_SCHEDULED_MANIFEST')
        st=shared_path.stat();guard()
        return dict(status='F4_ROOT_INDEPENDENT_COMMISSIONING_VERIFIED',source_zip_sha256=config['source_zip_sha256'],
            manifest_sha256=manifest,cycle_publications=cycles,cycle_registrations=regs,
            cycle_settlement_sha256=settlements,actual_users=actual_users,
            scheduled_trigger_sha256=scheduled_pin,alert_transport_sha256=sha(encoded(alert)),
            native_qualification_sha256=native_qualification,
            heartbeat_sha256=sha(heartbeat),growth_baseline_sha256=sha(baseline),
            ledger_identity=dict(path=str(shared_path),device=st.st_dev,inode=st.st_ino),
            finite_state=expected,finite_actual=None if row[4] is None else strict_json(row[4]),
            observed_ms=int(time.time()*1000))
    finally:shared.close();finite.close()


def _actual_foreman(mode,invocation):
    service=n2_services.name(mode)+'.service';timer=n2_services.name(mode)+'.timer'
    actual=show(service,'Id','User','MainPID','ExecMainPID','InvocationID','TriggeredBy',
        'RefuseManualStart','NRestarts','Restart')
    require(actual['Id']==service and actual['User']=='root'
        and actual['MainPID']==actual['ExecMainPID']==str(os.getpid())
        and actual['InvocationID']==invocation and actual['TriggeredBy']==timer
        and actual['RefuseManualStart']=='yes' and actual['NRestarts']=='0' and actual['Restart']=='no',
        'F4_FOREMAN_REAL_OWN_ROOT_TIMER_INVOCATION_NO_MANUAL_LABEL')
    linked=show(timer,'Id','LoadState','ActiveState','Unit','LastTriggerUSecMonotonic')
    require(linked['Id']==timer and linked['LoadState']=='loaded' and linked['ActiveState']=='active'
        and linked['Unit']==service and linked['LastTriggerUSecMonotonic'].isdigit()
        and int(linked['LastTriggerUSecMonotonic'])>0,'F4_FOREMAN_REAL_LINKED_TIMER_TRIGGER')
    return dict(service=actual,timer=linked)


def foreman(mode):
    """Serialize only this successor's root controllers before Work admission."""
    if not CONTEXT or CONTEXT['name'] not in f4r_context.NOW_CONTEXTS:
        return _foreman(mode)
    require(os.getuid()==os.geteuid()==0,'F4_ROOT_FOREMAN_ONLY')
    protected(ROOT,directory=True)
    # A distinct physical directory lock covers the whole cycle. Frontier CAS
    # retains its independent ROOT-directory lock; neither creates a lock file.
    lock=os.open(ROOT/'proofs',os.O_RDONLY|os.O_DIRECTORY)
    try:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:return _foreman(mode,other_cycle=True)
        return _foreman(mode)
    finally:os.close(lock)


def _foreman(mode,*,other_cycle=False):
    """One timer invocation; no retry, market IO, backfill or cap reset."""
    global _meter
    require(os.getuid()==os.geteuid()==0,'F4_ROOT_FOREMAN_ONLY')
    from tools.okx_overnight.f4_production18_protocol import ROOT_FINALIZATION_RESERVE
    _meter=Finalization(own_limits=ROOT_FINALIZATION_RESERVE)
    name=n2_services.name(mode)
    from tools.okx_overnight.f4full_anchor import enabled
    if other_cycle:
        # The lock owner may be BETWEEN its own CAS and frontier promotion.
        # Do not read/join that moving frontier merely to defer another mode.
        protected(ROOT/'runtime-config.json');cfg=doc(ROOT/'runtime-config.json',65536)
        from tools.okx_overnight.f4_production18_protocol import checked_config
        checked_config(cfg);chain=None
    elif enabled():cfg,chain=current(metadata_transition=True)
    else:cfg,chain=current()
    p=n2_services.worker_profile(mode)
    events=STATE/'f4-shared/foreman'
    require(events.is_dir() and events.resolve()==events,'F4_FOREMAN_EXISTING_OWN_EVENT_ROOT')
    invocation=os.environ.get('INVOCATION_ID','')
    require(len(invocation)==32 and all(c in '0123456789abcdef' for c in invocation),
        'F4_FOREMAN_ACTUAL_SYSTEMD_INVOCATION')
    trigger=_actual_foreman(mode,invocation)
    unit='primus-hmd-okx-f4-host-'+mode+'-'+invocation[:16]
    event=events/(mode+'-'+invocation)
    require(not event.exists(),'F4_FOREMAN_ONE_ACTUAL_INVOCATION_NO_REPLAY')
    event.mkdir(mode=0o750);os.chown(event,0,1000)
    if CONTEXT and CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
        from tools.okx_overnight import f4now_root
        waiting=f4now_root.before(mode,cfg,now_ms=int(time.time()*1000),other_cycle=other_cycle)
        if waiting is not None:
            write_document(event/'intent.json',dict(mode=mode,actual_trigger=trigger,
                source_zip_sha256=cfg['source_zip_sha256'],provider_requests=0))
            f4now_root.defer(event,mode,cfg,waiting,root_cost=guard())
            return
    argv=['/usr/bin/systemd-run','--wait','--pipe','--unit='+unit,
        '--property=User=bobby','--property=Group=bobby','--property=WorkingDirectory='+REPO,
        '--property=Slice=primus-build.slice','--property=CPUQuota=100%',
        '--property=MemoryMax='+str(2*GIB),'--property=MemorySwapMax=0','--property=TasksMax=128',
        # This HMD-only bootstrap uses the EXISTING normal launcher's sudo
        # attach, followed by an own-scope post-attach kernel verification.
        # NNP on the bootstrap would break that attach before any provider.
        # Workers keep their independent NNP/cap-drop/RO isolation unchanged.
        '--property=PrivateNetwork=yes',
        '--property=RestrictAddressFamilies=AF_UNIX','--property=Restart=no',
        '--property=BindReadOnlyPaths='+str(ROOT),
        '--property=RuntimeMaxSec='+str(n2_services.transaction_wall_seconds(mode)+30),
        '/usr/local/bin/primus-build','--',*bobby_command(mode,cfg)]
    write_document(event/'intent.json',dict(unit=unit,mode=mode,argv=argv,
        accepted_control_sha256=cfg['accepted_control_sha256'],frontier=chain,
        actual_invocation=invocation,actual_trigger=trigger,epoch=time.time()))
    # Bound root-owned output WHILE the child runs. A completed log above the
    # debit cannot be repaired by checking size only after an unbounded wait.
    deadline=time.monotonic()+n2_services.transaction_wall_seconds(mode)+60
    with (event/'stdout.log').open('xb') as out,(event/'stderr.log').open('xb') as err:
        process=subprocess.Popen(argv,stdout=out,stderr=err,stdin=subprocess.DEVNULL)
        try:
            while process.poll() is None:
                guard();require(time.monotonic()<deadline,'F4_FOREMAN_ACTUAL_COORDINATOR_WALL_STOP')
                require(sum((event/n).stat().st_size for n in ('stdout.log','stderr.log'))<=65536,
                    'F4_FOREMAN_BOUNDED_LOGS_WITHIN_ORIGINAL_FINALIZATION')
                time.sleep(5 if CONTEXT and CONTEXT['name'] in f4r_context.NOW_CONTEXTS else .1)
            result=process
        finally:
            if process.poll() is None:process.kill();process.wait(timeout=2)
    facts=show(unit+'.service','Id','Result','ExecMainStatus','ActiveState','SubState',
        'NRestarts','MemoryMax','MemorySwapMax','CPUQuotaPerSecUSec','User','BindReadOnlyPaths')
    write_document(event/'actual-terminal-unit.json',facts)
    log_size=sum((event/n).stat().st_size for n in ('stdout.log','stderr.log'));guard(output_bytes=log_size)
    require(log_size<=65536,
        'F4_FOREMAN_ACTUAL_LOG_CAP')
    if facts.get('ExecMainStatus')=='75':
        if CONTEXT and CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
            from tools.okx_overnight import f4now_root
            f4now_root.defer(event,mode,cfg,dict(reason='NORMAL_SHARED_SLOT',
                not_before_ms=int(time.time()*1000)+60000),root_cost=guard(),actual_unit=facts)
            return
        write_document(event/'result.json',dict(status='WAITING_NORMAL_SHARED_SLOT_NO_WORK_STARTED',
            actual_unit=facts,provider_requests=0,updater_cycle_complete=False))
        return
    require(result.returncode==0 and facts.get('Result')=='success'
        and facts.get('ExecMainStatus')=='0' and facts.get('NRestarts')=='0'
        and facts.get('User')=='bobby' and facts.get('MemoryMax')==str(2*GIB)
        and facts.get('MemorySwapMax')=='0' and facts.get('CPUQuotaPerSecUSec')=='1s',
        'F4_FOREMAN_ACTUAL_BOBBY_TERMINAL_PROFILE_NOT_DESCRIPTOR')
    raw=read(event/'stdout.log',4*MIB)
    rows=[strict_json(line.split(b' ',1)[1]) for line in raw.splitlines()
        if line.startswith(b'F4_ONGOING_HOST_RESULT ')]
    require(len(rows)==1,'F4_FOREMAN_ONE_ACTUAL_BOBBY_CYCLE_RESULT')
    report=rows[0]
    if CONTEXT and CONTEXT['name'] in f4r_context.NOW_CONTEXTS and report.get('status')=='WAITING_PRE_WORK_QUOTA_OR_DAY_NO_WORK_STARTED':
        from tools.okx_overnight import f4now_root
        require(report.get('provider_requests')==0 and report.get('updater_cycle_complete') is False
            and report.get('source_zip_sha256')==cfg['source_zip_sha256'] and report.get('mode')==mode,
            'F4NOW_PRE_WORK_WAIT_NOT_A_CYCLE_OR_SOURCE_ADOPTION')
        f4now_root.defer(event,mode,cfg,report,root_cost=guard(),actual_unit=facts)
        return
    require(type(report.get('finalization_consumed')) is dict
        and report.get('finalization_upper_bound')==FINAL_LIMITS,
        'F4_FOREMAN_INCLUSIVE_COORDINATOR_FINALIZATION_MUST_BE_MEASURED')
    from tools.okx_overnight.f4_production18_protocol import COMPLETION_RESERVE
    require(report.get('finalization_completion_reserve')==COMPLETION_RESERVE
        and report.get('finalization_root_reserve')==ROOT_FINALIZATION_RESERVE,
        'F4_FOREMAN_EXPLICIT_COMPLETION_RESERVE_NOT_ZERO_PRICED')
    used=daily.costs(**report['finalization_consumed'])
    _meter.prior=daily.costs(**{k:used[k]+COMPLETION_RESERVE[k] for k in daily.CAPS});guard()
    promote(cfg,chain,report)
    write_document(event/'result.json',dict(status='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',
        cycle=report['cycle'],mode=mode,actual_unit=facts,report=report,
        scheduled_execution_observed=True,epoch=time.time()))
    if CONTEXT and CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
        from tools.okx_overnight import f4now_root
        f4now_root.observe(event,mode,cfg,report)


def promote(cfg,before,report):
    """Independently rejoin actual terminal + same settled original Work."""
    require(type(report) is dict and report['status']=='F4_ONGOING_CYCLE_SETTLED_REQUIRES_ROOT_FRONTIER_PROMOTION'
        and report['source_zip_sha256']==cfg['source_zip_sha256']
        and report['commissioning_certificate_sha256']==cfg['commissioning_certificate_sha256']
        and report['previous_manifest_sha256']==before['current_manifest_sha256']
        and report['root_frontier_promoted'] is False,
        'F4_FOREMAN_EXACT_ORIGINAL_WORK_SOURCE_CERTIFICATE')
    cycle=daily.identifier(report['cycle']);folder=STATE/'f4-ongoing'/cycle
    require(folder.resolve()==folder and folder.is_dir() and not folder.is_symlink(),
        'F4_FOREMAN_ORIGINAL_PHYSICAL_ONGOING_CYCLE')
    require(doc(folder/'completion.json',65536)==report,
        'F4_FOREMAN_STDOUT_REJOINS_EXACT_DURABLE_COORDINATOR_COMPLETION')
    regraw=read(folder/'registration.json',65536);reg=strict_json(regraw)
    from tools.okx_overnight.f4full_anchor import enabled
    if enabled():
        require(reg.get('root_frontier_sha256')==sha(encoded(before))
            and reg.get('metadata_anchor_sha256')==before.get('metadata_anchor_sha256'),
            'F4FULL_ANCHOR_PUBLICATION_REJOINS_PRE_WORK_METADATA_AND_FRONTIER')
    require(reg['cycle_sha256']==cycle and reg['manifest_sha256']==before['current_manifest_sha256']
        and reg['accepted_control_sha256']==cfg['accepted_control_sha256']
        and all(reg[key]==cfg[key] for key in ('source_zip_sha256','commissioning_certificate_sha256',
            'activation_binding','scope_sha256','growth_baseline_sha256'))
        and report['registration_path']==str(folder/'registration.json')
        and report['registration_sha256']==sha(regraw)
        and report['daily_work_token']==reg['daily_work_token'] and report['mode']==reg['mode'],
        'F4_FOREMAN_NO_EXTERNAL_PREDECESSOR_ADOPTION')
    cid=daily.identifier(report['container_id'])
    actual=_fresh_inspect(cid)
    from tools.okx_overnight import f_finish_f4_ongoing_worker as worker
    kernel=doc(folder/'kernel.json',128*1024)
    worker.registration(reg,relative=reg['relative_folder'],now_ms=kernel['collected_epoch_ns']//1_000_000)
    cfg_report=doc(folder/'launch-intent.json',65536)
    from tools.okx_overnight.f4_production18_protocol import ongoing_bootstrap
    exact_command=ongoing_bootstrap(reg['relative_folder'],sha(regraw))
    source=str(folder/'source.zip');argv=cfg_report['argv']
    require(cfg_report['registration_sha256']==sha(regraw)
        and cfg_report['source_sha256']==cfg['source_zip_sha256']
        and sha(read(Path(source)))==cfg['source_zip_sha256']
        and argv==worker.create_argv(mode=reg['mode'],name=actual['Name'].removeprefix('/'),
            source=source,command=exact_command),'F4_FOREMAN_EXACT_REAL_LAUNCH_COMMAND')
    worker.check_execution(actual,kernel,mode=reg['mode'],
        container_id=cid,command=exact_command,source_zip_sha256=cfg['source_zip_sha256'],
        source=source,host_namespaces=reg['host_namespaces'],terminal=True)
    settlement_raw=read(folder/'settlement.json',MIB)
    require(report['settlement_path']==str(folder/'settlement.json')
        and sha(settlement_raw)==report['settlement_sha256'],
        'F4_FOREMAN_ORIGINAL_HOST_SETTLEMENT_BYTES')
    settlement=strict_json(settlement_raw)
    require(settlement['schema']=='HMD_F4_ONGOING_ACTUAL_WORK_SETTLEMENT_V1'
        and settlement['cycle']==cycle and settlement['daily_work_token']==reg['daily_work_token']
        and settlement['source_zip_sha256']==cfg['source_zip_sha256']
        and settlement['commissioning_certificate_sha256']==cfg['commissioning_certificate_sha256'],
        'F4_FOREMAN_EXACT_ORIGINAL_SETTLEMENT_BINDING')
    dbpath=STATE/'f4-shared/ledger.sqlite'
    cert=doc(ROOT/'certificate.json',ongoing.MAX_CERTIFICATE)
    st=dbpath.stat()
    require(cert['ledger_identity']==dict(path=str(dbpath),device=st.st_dev,inode=st.st_ino),
        'F4_FOREMAN_SAME_ORIGINAL_LEDGER_INODE')
    db=_database(dbpath)
    try:
        _original_settlement(db,reg,settlement)
        from tools.okx_overnight import f4r_stop
        meta=db.execute('SELECT * FROM meta WHERE id=1').fetchone()
        retained=f4r_stop.approved.OLD_SHARED if f4r_stop.acknowledged(db,meta) else ''
        require(not f4r_stop.active_reason(db,meta)
            and db.execute("SELECT count(*) FROM reservations WHERE (state!='SETTLED' OR actual IS NULL) AND id!=?",
                (retained,)).fetchone()[0]==0,
            'F4_FOREMAN_ORIGINAL_SETTLED_DAY_WORK_NO_UNKNOWN_PENDING')
    finally:db.close()
    bounded_idle=False
    if 'mode_rotation' in reg:
        from tools.okx_overnight import f4rm_rotation as rotation
        rotation.registered(reg['mode_rotation'],mode=reg['mode'])
        require(reg['mode_rotation']['state']==before.get('mode_rotation',rotation.empty()),
            'F4RM_ROOT_CANNOT_ADOPT_A_PRIVATE_OR_ADVANCED_CURSOR')
        planraw=read(folder/'request-plan.json',4*MIB)
        require(sha(planraw)==reg['request_plan_sha256'],'F4RM_ROOT_EXACT_FROZEN_PLAN_BYTES')
        bounded_idle=rotation.idle_plan(strict_json(planraw))
        require(report.get('actual_bounded_idle') is bounded_idle,
            'F4RM_ROOT_IDLE_FLAG_MUST_REJOIN_EXACT_PLAN_NOT_CALLER_BOOLEAN')
    if bounded_idle:
        require(report['publication_path'] is report['publication_sha256'] is None
            and report['manifest_sha256']==before['current_manifest_sha256']
            and report['actual_archive_idle'] is False,'F4RM_ROOT_BOUNDED_IDLE_NO_CAS_OR_ARCHIVE_CLAIM')
        result=doc(folder/'result.json',65536)
        require(result['status']=='F4_ONGOING_BOUNDED_IDLE_NO_DUE_WORK'
            and result['provider_requests']==0 and result['consumer_released'] is False
            and result['accepted_frontier_advanced'] is False
            and result['rotation_proposal_sha256']==reg['mode_rotation']['proposal_sha256'],
            'F4RM_ROOT_HONEST_IDLE_NO_CURSOR_OR_DATA_ADVANCE')
        require(doc(ROOT/'frontier.json',65536)==before
            and sha(read(STORAGE/'_primus_metadata/release_manifest.json'))==before['current_manifest_sha256'],
            'F4RM_ROOT_IDLE_PRESERVES_ORIGINAL_FRONTIER_AND_CURSOR')
        return
    if reg['mode']=='eth-archive':
        require(report['publication_path'] is report['publication_sha256'] is None
            and report['manifest_sha256']==before['current_manifest_sha256']
            and report['actual_archive_idle'] is True,'F4_FOREMAN_ARCHIVE_HONEST_IDLE_NO_A1_PUBLICATION')
        result=doc(folder/'result.json',65536)
        require(result['status']=='F4_ONGOING_ARCHIVE_GUARDED_IDLE_NO_APPROVED_DAY_WORK'
            and result['provider_requests']==0 and result['archive_work_performed'] is False
            and result['consumer_released'] is False and result['accepted_frontier_advanced'] is False,
            'F4_FOREMAN_ARCHIVE_IDLE_IS_NOT_MARKET_UPDATE_OR_PUBLICATION')
        require(doc(ROOT/'frontier.json',65536)==before
            and sha(read(STORAGE/'_primus_metadata/release_manifest.json'))==before['current_manifest_sha256'],
            'F4_FOREMAN_ARCHIVE_MUST_NOT_ADOPT_EXTERNAL_FRONTIER')
        return
    pubpath=folder.parent/('host-'+cycle)/'cycle-publication.json';pubraw=read(pubpath,MIB)
    require(report['publication_path']==str(pubpath) and sha(pubraw)==report['publication_sha256'],
        'F4_FOREMAN_ACTUAL_PUBLICATION_RECEIPT_BYTES')
    pub=strict_json(pubraw)
    require(pub['container_id']==cid and pub['cycle']==cycle
        and pub['previous_manifest_sha256']==before['current_manifest_sha256']
        and pub['manifest_sha256']==report['manifest_sha256']
        and pub['actual_three_environments_pre_and_post_passed'] is True
        and pub['original_native_source_cycle_authenticated'] is True
        and pub['commissioning_certificate_sha256']==cfg['commissioning_certificate_sha256']
        and pub['ongoing_day_work_token']==reg['daily_work_token']
        and sha(read(STORAGE/'_primus_metadata/release_manifest.json'))==pub['manifest_sha256'],
        'F4_FOREMAN_ACTUAL_OWN_CAS_AND_THREE_USERS_NO_FOLLOW_LATEST')
    after=dict(before,current_manifest_sha256=pub['manifest_sha256'],previous_cycle=cycle,
        publication_sha256=sha(pubraw),settlement_sha256=sha(settlement_raw))
    if 'mode_rotation' in reg:
        proof=doc(folder/'host-plan-proof.json',4*MIB)['rotation']
        require(sha(encoded(proof))==reg['mode_rotation']['proposal_sha256']
            and proof['mode']==reg['mode'] and proof['now_ms']==reg['plan_clock_ms'],
            'F4RM_ROOT_PROPOSAL_BOUND_TO_ORIGINAL_WORK_PLAN_AND_CLOCK')
        after['mode_rotation']=rotation.advance(reg['mode_rotation']['state'],proof)
    frontier(after)
    # A root-owned same-directory atomic replacement, no accepted/source pin
    # mutation. Every successor Bobby namespace sees a fresh read-only bind.
    pending=ROOT/'frontier.json.pending'
    require(not pending.exists(),'F4_FOREMAN_NO_UNRESOLVED_FRONTIER_TRANSACTION')
    # An actual root file lock serializes all three timer modes. A stale or
    # unrelated frontier never becomes the next accepted pin after settlement.
    lock=os.open(ROOT,os.O_RDONLY|os.O_DIRECTORY)
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        require(doc(ROOT/'frontier.json',65536)==before,'F4_FOREMAN_ROOT_FRONTIER_CAS_CHANGED')
        if enabled():
            _anchor_manifest(pub['manifest_sha256'])
        install_bytes(pending,encoded(after));guard();os.replace(pending,ROOT/'frontier.json')
    finally:os.close(lock)
    fd=os.open(ROOT,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)


def install():
    """Tighter finite installation fence, not a new ongoing Work envelope."""
    from tools.okx_overnight.f4_production18_bounds import HostPhases
    bounds=HostPhases(guard=lambda:None,charge=lambda kind,amount:None)
    with bounds.phase('root_install'):return _install()


def _anchor_manifest(pin):
    from tools.okx_overnight import f4full_anchor as anchor
    raw=read(STORAGE/'_primus_metadata/release_manifest.json')
    require(sha(raw)==pin,'F4FULL_ANCHOR_ONLY_ACCEPTED_OWN_CAS_BYTES')
    anchor.metadata.strict(raw);path=anchor.object_path(ROOT,pin,'manifest')
    if path.exists():
        protected(path);require(read(path,len(raw))==raw,'F4FULL_ANCHOR_EXISTING_OBJECT_IDENTICAL')
    else:install_bytes(path,raw)


def _install():
    global _meter
    require(os.getuid()==os.geteuid()==0 and not ROOT.exists(),
        'F4_INSTALL_ONE_NEW_PROTECTED_CONTROL_ROOT')
    _meter=Finalization(installation=True)
    protected(ROOT.parent,directory=True)
    config=doc(PACKET/'production-config.json')
    completed=doc(PACKET/'commissioning-completion.json')
    require(completed['status']=='F4_ACTUAL_ORIGINAL_COMMISSIONING_PASS_READY_TO_INSTALL'
        and completed['source_zip_sha256']==config['source_zip_sha256'],
        'F4_INSTALL_GENUINE_COMMISSIONING_BEFORE_INSTALL')
    # This collects real manager/Docker/ledger/root-HTTP evidence. Neither the
    # writable completion summary nor commissioning_bindings grants install.
    facts=verify_commissioning(config)
    cert_raw=read(PACKET/'certificate.json',ongoing.MAX_CERTIFICATE)
    frozen=ongoing.certificate(cert_raw,expected_sha256=completed['certificate_sha256'],
        activation=config['activation_binding'],scope=config['scope_sha256'],source_sha256=config['source_zip_sha256'])
    proof_dir=PACKET/'commissioning-proofs'
    body=frozen.document();pins={body[k] for k in ('growth_baseline_sha256','commissioning_sha256',
        'host_profile_sha256','finite_settlement_sha256')}
    for item in body['datasets']:pins.update(item[k] for k in ongoing.PROOFS)
    documents={pin:read(proof_dir/(pin+'.json'),operations.MAX_PROOF_BYTES) for pin in pins}
    operations.commissioning_bindings(frozen,documents=documents)
    body=frozen.document()
    require(completed['manifest_sha256']==facts['manifest_sha256']
        and body['ledger_identity']==facts['ledger_identity']
        and body['growth_baseline_sha256']==facts['growth_baseline_sha256']
        and body['finite_worker_tokens']==[config['finite_token']],
        'F4_INSTALL_CERTIFICATE_REJOINS_REAL_ORIGINAL_LEDGER_GROWTH_AND_WORKER')
    commissioning=strict_json(documents[body['commissioning_sha256']])
    stable=set(facts)-{'observed_ms','finite_state','finite_actual'}
    require(all(commissioning.get(k)==facts[k] for k in stable),
        'F4_INSTALL_NO_SYNTHETIC_COMMISSIONING_PROOF_SUBSTITUTION')
    finite_proof=strict_json(documents[body['finite_settlement_sha256']])
    require(finite_proof.get('schema')=='HMD_F4_ORIGINAL_FINITE_SETTLEMENT_V1'
        and finite_proof.get('token')==config['finite_token'] and finite_proof.get('state')=='PASS'
        and finite_proof.get('source_zip_sha256')==config['source_zip_sha256']
        and finite_proof.get('actual')==facts['finite_actual'],
        'F4_INSTALL_EXACT_PHYSICAL_FINITE_PASS_NOT_CONTENT_GREEN')
    for item in body['datasets']:
        require(item['canary_sha256']==sha(encoded(facts['cycle_publications']['canary']))
            and item['scheduled_cycle_sha256']==sha(encoded(facts['cycle_publications']['scheduled']))
            and item['heartbeat_sha256']==facts['heartbeat_sha256'],
            'F4_INSTALL_ALL_SIX_PROOFS_BIND_ACTUAL_ORIGINAL_CYCLES')
    require(sha(read(STORAGE/'_primus_metadata/release_manifest.json'))==completed['manifest_sha256'],
        'F4_INSTALL_EXACT_OWN_SCHEDULED_MANIFEST')
    files=operations.descriptors()['files']
    for filename in files:
        path=Path(filename)
        require(not path.exists() and show(path.name,'LoadState')['LoadState']=='not-found',
            'F4_INSTALL_ONLY_UNUSED_SIX_APPROVED_UNIT_NAMES')
    source=read(Path(config['source_path']))
    require(sha(source)==config['source_zip_sha256'],'F4_INSTALL_QUALIFIED_SOURCE_PIN')
    accepted=dict(schema='HMD_F4_ONGOING_ACCEPTED_CONTROL_V1',certificate_sha256=frozen.sha256,
        source_zip_sha256=config['source_zip_sha256'],activation_binding=config['activation_binding'],
        scope_sha256=config['scope_sha256'],growth_baseline_sha256=body['growth_baseline_sha256'],
        proof_files={pin:pin+'.json' for pin in pins})
    accepted_raw=encoded(accepted)
    ongoing_config=dict(schema='HMD_F4_ONGOING_RUNTIME_CONFIG_V1',
        source_zip_sha256=config['source_zip_sha256'],accepted_control_sha256=sha(accepted_raw),
        commissioning_certificate_sha256=frozen.sha256,activation_binding=config['activation_binding'],
        scope_sha256=config['scope_sha256'],growth_baseline_sha256=body['growth_baseline_sha256'],
        manifest_sha256=completed['manifest_sha256'],work_limits=config['ongoing_work_limits'])
    if CONTEXT and CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
        ongoing_config['finish_now_mode_prices']=config['finish_now_mode_prices']
    from tools.okx_overnight.f4_production18_protocol import checked_config
    checked_config(ongoing_config)
    initial_frontier=dict(schema='HMD_F4_ONGOING_FRONTIER_V1',
        initial_manifest_sha256=completed['manifest_sha256'],current_manifest_sha256=completed['manifest_sha256'],
        previous_cycle=None,publication_sha256=None,settlement_sha256=None,certificate_sha256=frozen.sha256)
    planned={ROOT/'proofs'/(pin+'.json'):(raw,0o640) for pin,raw in documents.items()}
    planned.update({ROOT/'certificate.json':(cert_raw,0o640),ROOT/'source.zip':(source,0o640),
        ROOT/'accepted.json':(accepted_raw,0o640),ROOT/'runtime-config.json':(encoded(ongoing_config),0o640),
        ROOT/'frontier.json':(encoded(initial_frontier),0o640),
        ROOT/'control.py':(root_bootstrap(config['source_zip_sha256']),0o640)})
    from tools.okx_overnight import f4full_anchor as anchor
    if anchor.enabled():
        initial_raw=read(STORAGE/'_primus_metadata/release_manifest.json')
        require(sha(initial_raw)==completed['manifest_sha256'],'F4FULL_ANCHOR_INSTALL_CURRENT_OWN_CAS')
        anchor.metadata.strict(initial_raw)
        planned[anchor.object_path(ROOT,sha(initial_raw),'manifest')]=(initial_raw,0o640)
    for filename,content in files.items():
        # Only this protected foreman's root frontier is writable; source,
        # certificate and accepted pins are never replaced by foreman code.
        content=content.replace('ReadWritePaths='+str(STATE)+'\n',
            'ReadWritePaths='+str(STATE)+' '+str(ROOT)+'\n')
        content=content.replace('[Service]\n','RefuseManualStart=yes\n\n[Service]\n')
        planned[Path(filename)]=(content.encode(),0o644)
    preflight_output(planned,reserve=65536)
    ROOT.mkdir(mode=0o750);os.chown(ROOT,0,1000)
    (ROOT/'proofs').mkdir(mode=0o750);os.chown(ROOT/'proofs',0,1000)
    if anchor.enabled():
        (ROOT/'metadata').mkdir(mode=0o750);os.chown(ROOT/'metadata',0,1000)
    for path,(raw,mode) in planned.items():install_bytes(path,raw,mode)
    command(['/usr/bin/systemctl','daemon-reload'],timeout=20)
    for mode in n2_services.MODES:
        command(['/usr/bin/systemctl','enable','--now',n2_services.name(mode)+'.timer'],timeout=20)
    observed={mode:show(n2_services.name(mode)+'.timer','LoadState','ActiveState','SubState',
        'Unit','NextElapseUSecRealtime','UnitFileState') for mode in n2_services.MODES}
    require(all(v.get('LoadState')=='loaded' and v.get('ActiveState')=='active'
        and v.get('UnitFileState')=='enabled' and v.get('Unit')==n2_services.name(mode)+'.service'
        for mode,v in observed.items()),
        'F4_INSTALL_ACTUAL_ENABLED_TIMERS_NOT_RENDERED_DESCRIPTOR')
    write_document(PACKET/'installation-observed.json',dict(status='INSTALLED_ENABLED_REQUIRES_ACTUAL_SCHEDULED_OBSERVATION',
        certificate_sha256=frozen.sha256,actual_timers=observed,epoch=time.time()))


def preflight_output(planned,*,reserve):
    from tools.okx_overnight.f4_production18_bounds import phase_cap
    require(type(planned) is dict and type(reserve) is int and reserve>=0
        and all(type(raw) is bytes and type(mode) is int for raw,mode in planned.values()),
        'F4_INSTALL_EXACT_BOUNDED_WRITE_PLAN')
    require(sum(len(raw) for raw,_ in planned.values())+reserve<=phase_cap('root_install')['output_bytes'],
        'F4_INSTALL_WHOLE_ROOT_OUTPUT_FITS_BEFORE_FIRST_WRITE')
    guard()


def main(argv=None):
    parser=argparse.ArgumentParser();parser.add_argument('--mode',choices=n2_services.MODES)
    parser.add_argument('--accepted');parser.add_argument('--install',action='store_true')
    args=parser.parse_args(argv)
    require((args.install and args.mode is None and args.accepted is None)
        or (not args.install and args.mode in n2_services.MODES and args.accepted==str(ROOT/'accepted.json')),
        'F4_INSTALL_EXACT_CLI_MODE')
    install() if args.install else foreman(args.mode)


if __name__=='__main__':main()
