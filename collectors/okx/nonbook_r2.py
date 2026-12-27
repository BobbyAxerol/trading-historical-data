"""Exact ONE separately approved T1-r2 review/guard; no network or launcher."""
import hashlib
import math
from pathlib import Path
import time

from .core30 import MonitorGate
from .history_ingest import encoded
from .nonbook_deadline import APPROVED_AMENDMENT,APPROVED_R2_AMENDMENT,amendment_sha,effective_deadline
from .nonbook_recovery import review,decode_receipt,PINS
from .nonbook_t1 import INVENTORY,require

R1_PINS={
 'recovery-r1-registration.json':'27320e161bfeebff72acf1edc5ed278ee3eebd9b30497bb43cd745f628136e2b',
 'recovery-r1-failure.json':'d4609aafd9fa711672bfa7a28b4bbe53a129ba299c82fca7cd949925c57bc787',
 'recovery-r1-checkpoint.json':'22f88a931a0ad51e5fb768f8c254b21063013afffc4de4a8f99e052ea75527df',
 'recovery-r1-source.zip':'138f946e792d8638fdac3e11ebb75f9c119fc01174b092d45fe2da78f4282aca',
 'recovery-r1-deadline-amendment.json':'0baae3829dd7157beba69feba7b8beaf2513b77d3816d041f73782920195b86f'}


def recovery_cmd(attempt,zip_sha):
    require(attempt in {'r1','r2'},'T1_EXACT_RECOVERY_GENERATION')
    worker='nonbook_t1_recovery_worker.py' if attempt=='r1' else 'nonbook_t1_r2_worker.py'
    bootstrap=("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        f"p=Path('/output/recovery-{attempt}-source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={zip_sha!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        f"runpy.run_path('/tmp/source/tools/{worker}',run_name='__main__')")
    return ['-I','-B','-c',bootstrap]


def validate_r1_chain(reg,failure,checkpoint,observation,base):
    from .nonbook_resume import evidence_sha
    require(reg['status']=='OWNER_APPROVED_ONE_RETRY_T1_R1'
        and reg['source_zip_sha256']==R1_PINS['recovery-r1-source.zip']
        and reg['deadline_amendment']==APPROVED_AMENDMENT
        and reg['deadline_amendment_sha256']==R1_PINS['recovery-r1-deadline-amendment.json']
        and reg['prior_cpu_seconds_charged']==220
        and reg['original_receipt_pins']==PINS
        and reg['review_evidence_sha256']==evidence_sha(dict(base,new_numeric_relative='numeric-recovery-v1'))
        and reg['old_budgets_reset'] is False and reg['raw_deleted']==0,'T1_R2_PRIOR_REGISTRATION')
    expected=dict(container_id='9e6bd235fa490f4ee43365adc838008210de1597d8f3e125014aa7a390a80385',
        running=False,exit_code=1,oom_killed=False,restart='no',image=reg['image'],
        cpu_nanos=2000000000,memory=2147483648,memory_swap=2147483648,pids=128,
        user='1000:1000',readonly_rootfs=True,cap_drop=['ALL'],security_opt=['no-new-privileges'],
        entrypoint=['python'],cmd_sha256=hashlib.sha256(encoded(recovery_cmd('r1',reg['source_zip_sha256']))).hexdigest())
    require(set(observation)==set(expected) and all(type(observation[k]) is type(v)
        and observation[k]==v for k,v in expected.items()),'T1_R2_EXACT_TERMINAL_R1_REQUIRED')
    require(failure['status']=='STOPPED_RETAINED_NO_AUTOMATIC_RETRY'
        and failure['reason']=='T1_FRESH_MONITOR' and failure['completed_files']==5
        and failure['raw_deleted']==0 and failure['consumer_released'] is False
        and type(failure['total_cpu_seconds_charged']) in (int,float)
        and math.isfinite(failure['total_cpu_seconds_charged'])
        and 412<=failure['total_cpu_seconds_charged']<=413
        and checkpoint['status']=='PRIVATE_FILES_COMMITTED'
        and checkpoint['files']==[dict(r,reused=True) for r in base['reusable_candidates']],
        'T1_R2_FAILED_PREFIX_OR_COSTS')


def r2_evidence_sha(actual):
    from .nonbook_resume import evidence_sha
    return hashlib.sha256(encoded(dict(base=evidence_sha(actual),r1_pins=actual['r1_receipt_pins']))).hexdigest()


def review_r2(root,observation,r1_observation,*,now,clock_domain,guard):
    root=Path(root);docs={};charged=0
    for name,pin in R1_PINS.items():
        path=root/name
        require(path.resolve()==path.absolute() and path.is_file()
            and path.stat().st_size<=4*1024**2,'T1_R2_BOUNDED_RECEIPT_PATH')
        raw=path.read_bytes();charged+=len(raw);guard()
        require(hashlib.sha256(raw).hexdigest()==pin,'T1_R2_PRIOR_RECEIPT_PIN')
        if name.endswith('.json'):docs[name]=decode_receipt(raw)
    actual=review(root,observation,now=now,clock_domain=clock_domain,guard=guard,
        new_numeric_relative='numeric-recovery-v2')
    require(actual['charged_review_read_bytes']+charged<=128*1024**2,'T1_R2_TOTAL_REVIEW_READ_CAP')
    validate_r1_chain(docs['recovery-r1-registration.json'],docs['recovery-r1-failure.json'],
        docs['recovery-r1-checkpoint.json'],r1_observation,actual)
    failed=root/'numeric-recovery-v1'/actual['redo_file_key']
    require(failed.is_dir() and not failed.is_symlink() and not (failed/'candidate.json').exists(),
        'T1_R2_RETAIN_UNACCEPTED_PARTIAL')
    return dict(actual,cpu_seconds_charged=413,cpu_seconds_remaining=4587,
        r1_receipt_pins=dict(R1_PINS),charged_review_read_bytes=actual['charged_review_read_bytes']+charged)


def require_r2_authority(reg,original,actual,*,now):
    deadline=effective_deadline(original['deadline_epoch'],reg.get('deadline_amendment'),
        packet_sha256=PINS['registration.json'],inventory_sha256=INVENTORY,now=now)
    require(reg.get('status')=='OWNER_APPROVED_ONE_RETRY_T1_R2'
        and reg.get('deadline_amendment')==APPROVED_R2_AMENDMENT
        and reg.get('deadline_amendment_sha256')==amendment_sha(APPROVED_R2_AMENDMENT)
        and reg.get('original_deadline_epoch')==original['deadline_epoch']==actual['deadline_epoch']
        and reg.get('deadline_epoch')==deadline==1794481200 and now<deadline-60
        and type(reg.get('prior_cpu_seconds_charged')) is int
        and reg.get('prior_cpu_seconds_charged')==actual['cpu_seconds_charged']==413
        and actual['http_attempts_charged']==14 and actual['response_bytes_charged']==22808391
        and reg.get('r1_receipt_pins')==actual.get('r1_receipt_pins')==R1_PINS
        and actual['new_numeric_relative']=='numeric-recovery-v2'
        and reg.get('review_evidence_sha256')==r2_evidence_sha(actual)==APPROVED_R2_AMENDMENT['review_evidence_sha256']
        and reg.get('old_budgets_reset') is False and reg.get('raw_deleted')==0,
        'T1_R2_AUTHORITY_REMAINING_COSTS_OR_EVIDENCE')


class RecoveryMonitor:
    """Hold caller's live row group; no forward work during bounded outage."""
    def __init__(self,path,hard_guard,emit,*,clock=time.time,monotonic=time.monotonic,sleep=time.sleep):
        self.hard_guard,self.monotonic=hard_guard,monotonic;self.last=-float('inf')
        self.gate=MonitorGate(path,emit,now=clock,monotonic=monotonic,sleep=sleep,patience=300,poll=10)
    def check(self,force=False):
        self.hard_guard(force)
        if force or self.monotonic()-self.last>=2:
            self.gate.wait(lambda:self.hard_guard(True));self.last=self.monotonic()
