"""Real guard IO/cost on RO retained generations; NO synthetic work lease.

Only authorization differs: the exact OFFLINE PREP must remain pending while
the consumed MARKET token remains FAILED. Actual controller inspection emits
a bounded shadow ACK. It is not a market registration or commissioning proof.
The shared scheduler, ACK parser, allocation walker, measured arithmetic and
atomic/fsync progress writer are production code, not green injected guards.
"""
import json
import math
import os
from pathlib import Path
import sqlite3
import time
from collectors.okx.numeric_archive import atomic_json
from tools.okx_overnight import f4_guard_path as path, f4guard_authority as a
from tools.okx_overnight import f4fit_authority as old, f4r_context as c
from tools.okx_overnight import f_finish_f4_worker as finite_worker
from tools.okx_overnight import f_finish_f4_ongoing_worker as ongoing_worker
from tools.okx_overnight import a1_meter as meter
if c.context() and c.context()['name'] in c.QUALIFICATION_CONTEXTS:
    a=c.authority_module(c.context()['name'])


def require_prep_hold(db, *, policy, context_name):
    row=db.execute('SELECT stage,kind,state,reserved,gets,response FROM reservations WHERE token=?',
        (policy.TOKEN,)).fetchone()
    # Re-entry adds a separately authenticated allocation, not a rewritten hold.
    reserved=policy.ORIGINAL_PREP if context_name==c.REENTRY_NAME else policy.PREP
    assert row is not None and row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==reserved and row[4:]==(0,0)


class Guard:
    def __init__(self,*,out,storage,kernel,params,cgroup,logical):
        self.out=out;self.storage=storage;self.kernel=kernel;self.params=params
        self.cgroup=cgroup;self.logical=logical;self.last=self.last_host=-math.inf
        self.output_highwater=self.growth_highwater=0
        self.retained=Path('/retained');assert os.statvfs(self.retained).f_flag&os.ST_RDONLY
        self.db=sqlite3.connect((self.retained/'budget.sqlite').as_uri()+'?mode=ro',uri=True,isolation_level=None)
        self.shared=sqlite3.connect((self.retained/'f4-shared/ledger.sqlite').as_uri()+'?mode=ro',uri=True,isolation_level=None)
        self.shared.row_factory=sqlite3.Row
        for db in (self.db,self.shared):db.execute('PRAGMA query_only=ON')
        limits=finite_worker.costs(cpu_millis=330000,read_bytes=12*finite_worker.GIB,
            output_bytes=376*finite_worker.MIB,wall_millis=1800000)
        work_wall=1770
        if c.context()['name'] in c.QUALIFIED_OLD_CONTEXTS:
            bound=a.MATCHING[params['profile']]
            limits.update(cpu_millis=bound['cpu']*1000,read_bytes=bound['read'],wall_millis=bound['wall']*1000)
            work_wall=bound['wall']-30
        self.reg=dict(source_zip_sha256=params['source_zip_sha256'],manifest_sha256=a.MANIFEST,
            deadline_epoch=a.DEADLINE,work_deadline_ms=min(a.DEADLINE-30,time.time()+work_wall)*1000,
            work_limits=limits,allocation_baseline_bytes=0,growth_baseline_bytes=0)
        self.storage_identity=storage.stat().st_dev,storage.stat().st_ino
        self.boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        prior_raw=finite_worker.bounded(self.retained/'f4-stage-8/canary/registration.json')
        self.prior=json.loads(prior_raw);self.prior_pin=finite_worker.hashlib.sha256(prior_raw).hexdigest()
        baseline=json.loads(finite_worker.pinned(self.retained/'f4-shared/baseline.json',
            self.prior['growth_baseline_sha256']))
        if c.context()['name'] in (c.COST_NAME,*c.QUALIFIED_OLD_CONTEXTS):
            from tools.okx_overnight import f4verified_v2_authority
            assert self.prior['manifest_sha256']==f4verified_v2_authority.MANIFEST
            a.bridge(finite_worker.bounded(self.retained/'f4-source-gap-recovery-20261120-v1/read-manifest.json'),
                finite_worker.bounded(storage/'_primus_metadata/release_manifest.json'))
        else:assert self.prior['manifest_sha256']==a.MANIFEST
        assert baseline['allocation_bytes']==self.prior['growth_baseline_bytes']
        self.reg['allocation_baseline_bytes']=self.prior['allocation_baseline_bytes']
        self.reg['growth_baseline_bytes']=baseline['allocation_bytes']
        self.previous_growth=0
        atomic_json(out/'guard-registration.json',dict(self.reg,offline_model_not_work_lease=True))
        self.regpin=finite_worker.hashlib.sha256((out/'guard-registration.json').read_bytes()).hexdigest()

    def allocate(self):
        module=finite_worker if self.params['profile']=='finite' else ongoing_worker
        result=module.allocation(root=self.retained,stages=c.allocation_stages())
        local=meter.allocation(self.out)
        result['output_bytes']+=local['output_bytes'];result['temp_bytes']+=local['temp_bytes']
        return result

    def quick(self):
        now=int(time.time()*1000)
        from tools.okx_overnight import f_finish_budget as budget,f4r_stop
        path._timed(self,'ledger_meta',lambda:budget._meta(self.db,a.BINDING,now))
        assert now<a.DEADLINE*1000
        require_prep_hold(self.db,policy=a,context_name=c.context()['name'])
        failed=self.db.execute('SELECT state,reserved,gets,response FROM reservations WHERE token=?',(old.WORKER_TOKEN,)).fetchone()
        assert failed[0]=='FAILED' and failed[2:]==(0,0);json.loads(failed[1])
        meta=self.shared.execute('SELECT * FROM meta WHERE id=1').fetchone()
        assert meta['growth_highwater']<=32*finite_worker.GIB and meta['last_ms']<=now
        assert path._timed(self,'historical_stop',lambda:f4r_stop.active_reason(self.shared,meta)) is None
        self.previous_growth=meta['growth_highwater']
        def oom():
            assert int(dict(v.split() for v in (self.cgroup/'memory.events').read_text().splitlines())['oom_kill'])==0
        path._timed(self,'oom_io',oom)
        _,self.cid=path._timed(self,'ack_snapshot_validation',lambda:path.checked_ack(
            self.out/'guard.json',finite_worker.ack,self.reg,self.regpin,self.kernel))

    def check(self,sizes):
        cpu=int(dict(v.split() for v in (self.cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        function=finite_worker.measured if self.params['profile']=='finite' else ongoing_worker.measured
        self.latest=function(self.reg,now=time.time(),cpu=cpu,rchar=meter.process_io()['rchar'],
            logical=self.logical(),allocation=sizes,output_highwater=self.output_highwater,
            growth_highwater=max(self.previous_growth,self.growth_highwater),reserved=0)
        self.output_highwater=self.latest['retained_output_highwater_bytes']
        self.growth_highwater=self.latest['growth_highwater_bytes']

    def host(self):
        finite_worker.pinned(self.out/'guard-registration.json',self.regpin)
        finite_worker.pinned(self.retained/'f4-stage-8/canary/registration.json',self.prior_pin)
        finite_worker.pinned(self.retained/'f4-stage-8/canary/request-plan.json',
            self.prior['request_plan_sha256'],4*finite_worker.MIB)
        finite_worker.pinned(self.storage/'_primus_metadata/release_manifest.json',a.MANIFEST,4*finite_worker.MIB)
        assert self.storage_identity==(self.storage.stat().st_dev,self.storage.stat().st_ino)
        assert self.retained.stat().st_dev==self.storage.stat().st_dev
        assert os.statvfs(self.storage).f_flag&os.ST_RDONLY
        fs=os.statvfs(self.storage)
        assert fs.f_bavail*fs.f_frsize>=305*finite_worker.GIB and fs.f_favail>=100000
        source=Path('/source.zip');assert os.statvfs(source).f_flag&os.ST_RDONLY
        sig=source.stat();assert [sig.st_dev,sig.st_ino,sig.st_size,sig.st_mtime_ns,sig.st_ctime_ns]==self.kernel['source_signature']
        assert Path('/proc/sys/kernel/random/boot_id').read_text().strip()==self.boot_id
        atomic_json(self.out/'worker-progress.json',dict(epoch=time.time(),measured=self.latest,
            guard_costs=getattr(self,'_guard_costs',{}),offline_model_not_commissioning=True))

    def __call__(self,force=False):
        path.run(self,reserved=0,force=force,quick=self.quick,allocate=self.allocate,check=self.check,host=self.host)

    def emit(self,value):
        self();path.progress(self,write=lambda:atomic_json(self.out/'cycle-progress.json',
            dict(epoch=time.time(),value=value,offline_model_not_commissioning=True)));self()

    def close(self):self.db.close();self.shared.close()
