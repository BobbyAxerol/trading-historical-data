"""Finite approved N01->N02 coordinator; never changes the live N01 worker.

One exclusive registration. Observe SAME existing writer until actual clean248,
activate ONE existing A1 clock, then ordinary primus-build admission <=15min.
--run-approved already runs fresh matching fixtures BEFORE any real A1 worker.
No exceptional slot bypass, implicit retry, new quota, N03 grant or publication.
Preparation is included in N02's existing180CPU/64MiBread/128MiBmetadata debit.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import selectors
import subprocess
import time

from collectors.okx.catalog import strict_json
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import authority as a,n02_readiness,n02_tests

MIB=1024**2
REG=a.RUN/'n02-autowaiter-registration.json'
PROGRESS=a.RUN/'n02-autowaiter-progress.json'
RESULT=a.RUN/'n02-autowaiter-result.json'
LOG=a.RUN/'n02-autowaiter.log'
MODULE='tools.okx_overnight.n02_control'
READY='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE'


def wait_clean(read,*,now,sleep,guard,emit,deadline):
    """A stale live progress/caller timeout is never a terminal assertion."""
    while True:
        guard();require(now()<deadline,'N02_WAITER_ORIGINAL_N01_DEADLINE')
        value=read();status=value['status']
        if status==READY:return value
        require(status=='WAIT_248_AND_ACTUAL_CLEAN_EXIT','N02_WAITER_PREDECESSOR_NOT_CLEAN_STOP')
        emit(dict(status='WAIT_SAME_N01_ACTUAL_CLEAN248',forward_work=False))
        sleep(min(30,max(0,deadline-now())))


def normal_queue(run,*,now,sleep,guard,emit,deadline):
    """Retry ONLY a refusal75 that explicitly started no command."""
    while True:
        guard();require(now()<deadline,'N02_WAITER_NORMAL_QUEUE15MIN_EXHAUSTED')
        result=run()
        if result!=75:
            require(result==0,'N02_WAITER_MATCHING_TEST_OR_A1_FAILED_RETAIN_RECEIPTS')
            return
        emit(dict(status='NORMAL_SLOT_REFUSED75_NO_JOB_STARTED_NO_BYPASS',forward_work=False))
        sleep(min(15,max(0,deadline-now())))


def io_read():
    return int(dict(line.split(':',1) for line in Path('/proc/self/io').read_text().splitlines())['rchar'])


def cpu():
    own=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime+own.ru_stime+children.ru_utime+children.ru_stime


def normal_command():
    return ['/usr/local/bin/primus-build','--','/usr/bin/python3','-B','-m',
        'tools.okx_overnight.n02_waiter','--inside-normal-slot']


def inside_normal():
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved'
        and os.getuid()==1000 and Path.cwd().resolve()==a.REPO,'N02_WAITER_APPROVED_NORMAL_ENTRY')
    n02_tests.normal_slot()
    require(REG.is_file() and not REG.is_symlink() and REG.stat().st_size<4*MIB,
        'N02_WAITER_BOUND_EXISTING_REGISTRATION')
    reg=strict_json(REG.read_bytes())
    require(reg['status']=='OWNER_APPROVED_FINITE_N01_TO_N02_COORDINATOR'
        and reg['activation_sha256']==sha(a.RUN/'activation.json'),'N02_WAITER_ORIGINAL_APPROVAL')
    for name,digest in reg['source_sha256'].items():
        require(not Path(name).is_absolute() and '..' not in Path(name).parts
            and sha(a.REPO/name)==digest,'N02_WAITER_SOURCE_CHANGED_BEFORE_NORMAL_ADMISSION')
    # Ordinary lock FD and cgroup survive this exec and remain held through
    # both fresh matching fixtures AND the actual A1 worker's terminal state.
    os.execv('/usr/bin/python3',['/usr/bin/python3','-B','-m',MODULE,'--run-approved'])


class Commands:
    """Bounded retained logs; never kill a slot-holding actual A1 controller."""
    def __init__(self,path):self.stream=Path(path).open('xb');self.total=0;self.omitted=0
    def run(self,args):
        child=subprocess.Popen(args,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
        # Independently finite N02 guards own its real worker. This coordinator
        # must KEEP the child/ordinary slot through actual terminal state, not
        # kill it merely because an observation/read command was slow.
        with selectors.DefaultSelector() as select:
            select.register(child.stdout,selectors.EVENT_READ)
            while select.get_map():
                for key,_ in select.select(timeout=1):
                    chunk=os.read(key.fileobj.fileno(),4096)
                    if not chunk:select.unregister(key.fileobj);continue
                    remaining=max(0,MIB-self.total);kept=chunk[:remaining]
                    if kept:self.stream.write(kept);self.stream.flush();self.total+=len(kept)
                    self.omitted+=len(chunk)-len(kept)
        child.stdout.close();code=child.wait();os.fsync(self.stream.fileno());return code
    def close(self):self.stream.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__);mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--run-approved',action='store_true');mode.add_argument('--inside-normal-slot',action='store_true')
    args=parser.parse_args();os.umask(0o027)
    if args.inside_normal_slot:inside_normal();return
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved' and os.getuid()==1000
        and Path.cwd().resolve()==a.REPO,'N02_WAITER_EXPLICIT_OWNER_BOBBY_CHECKOUT')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion',
        'N02_WAITER_APPROVED_BRANCH_ONLY')
    owner=strict_json((a.RUN/'activation.json').read_bytes());a.validate_activation(owner,now=time.time())
    require(not REG.exists() and not (a.RUN/'n02-activation.json').exists()
        and not (a.RUN/'n02-a1-registration.json').exists(),'N02_WAITER_ONE_USE_NO_CLOCK_OR_ATTEMPT_RESET')
    # Verify exact callable source at activation AND before any future forward
    # work. Later docs/N04 commits do not move these N01/N02 runtime pins.
    frozen,pins=n02_tests.source();own='tools/okx_overnight/n02_waiter.py';pins[own]=sha(a.REPO/own)
    own_tests='tests/test_okx_overnight_n02_waiter.py';pins[own_tests]=sha(a.REPO/own_tests)
    registration=dict(status='OWNER_APPROVED_FINITE_N01_TO_N02_COORDINATOR',phase='N02_PREPARATION',
        activation_sha256=sha(a.RUN/'activation.json'),proposal_sha256=a.PACKET_SHA,
        n01_launch_sha256=sha(a.RUN/'n01-a1-launch.json'),n01_registration_sha256=sha(a.RUN/'n01-a1-registration.json'),
        source_sha256=pins,started_epoch=time.time(),n01_wait_deadline_epoch=a.ACTIVATED+28800+30,
        source_head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        global_deadline_epoch=a.DEADLINE,normal_queue_seconds=900,
        preparation_cpu_cap_seconds=30,preparation_read_cap_bytes=32*MIB,log_cap_bytes=MIB,
        included_in_existing_n02_initial_debits=True,worker_starts=0,network_requests=0,
        exceptional_slot_bypass=False,old_budgets_reset=False,raw_deleted=0)
    a.exclusive_json(REG,registration);a.exclusive_bytes(a.RUN/'n02-autowaiter-source.py',(a.REPO/own).read_bytes())
    begun_cpu=cpu();begun_read=io_read();stage='WAIT_N01';commands=Commands(LOG)
    def guard():
        a.validate_activation(owner,now=time.time())
        require(sha(a.RUN/'activation.json')==registration['activation_sha256']
            and sha(a.RUN/'n01-a1-launch.json')==registration['n01_launch_sha256']
            and sha(a.RUN/'n01-a1-registration.json')==registration['n01_registration_sha256'],
            'N02_WAITER_ORIGINAL_AUTHORITY_AND_SAME_N01_HANDLE')
        require(cpu()-begun_cpu<30 and io_read()-begun_read<32*MIB,'N02_WAITER_INCLUDED_PREPARATION_CAP')
    def pins_unchanged():
        for name,digest in pins.items():require(sha(a.REPO/name)==digest,'N02_WAITER_SOURCE_CHANGED_STOP_NOT_HOTPATCH')
    def emit(value):
        value.update(updated_epoch=time.time(),stage=stage,worker_restarted=False,
            consumer_released=False,prior_budgets_reset=False)
        atomic_json(PROGRESS,value);print(json.dumps(value,sort_keys=True),flush=True)
    n01_reg=strict_json((a.RUN/'n01-a1-registration.json').read_bytes())
    n01_launch=strict_json((a.RUN/'n01-a1-launch.json').read_bytes())
    def read_existing():
        try:actual=n02_tests.inspect(n01_launch['container_id'])
        except subprocess.TimeoutExpired:
            return dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT',observation_unknown=True)
        observed=n02_readiness.terminal(actual,n01_reg,n01_launch)
        if observed['status']=='WAIT_248_AND_ACTUAL_CLEAN_EXIT':return observed
        # Full ZIP/checkpoint/result hashing occurs ONCE after actual exit,
        # not on every live status poll. No payload scan in either path.
        return n02_readiness.check()
    try:
        ready=wait_clean(read_existing,now=time.time,sleep=time.sleep,guard=guard,emit=emit,
            deadline=registration['n01_wait_deadline_epoch'])
        stage='ACTIVATE_ONE_A1_CLOCK';guard();pins_unchanged()
        require(commands.run(['/usr/bin/python3','-B','-m',MODULE,'--activate-approved'])==0,
            'N02_WAITER_PHASE_ACTIVATION_FAILED_NO_HEAVY_WORK')
        phase=strict_json((a.RUN/'n02-activation.json').read_bytes())
        queue_end=min(time.time()+900,phase['deadline_epoch']-360)
        stage='ORDINARY_SLOT_QUEUE';emit(dict(status='N02_CLOCK_BOUND_QUEUEING_NOT_A1_PASS',deadline_epoch=phase['deadline_epoch']))
        def admitted():
            return commands.run(normal_command())
        # guard is only called while awaiting admission. Once a real command
        # begins, its own frozen controller holds the slot through actual exit.
        normal_queue(admitted,now=time.time,sleep=time.sleep,guard=guard,emit=emit,deadline=queue_end)
        completion=strict_json((a.RUN/'n02-completion.json').read_bytes())
        require(completion['status']=='N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS' and commands.omitted==0,
            'N02_WAITER_REAL_COMPLETION_REQUIRED_NOT_EXIT0_ALONE')
        result=dict(status='N02_COORDINATED_ACTUAL_ACCEPTANCE_PASS_N03_STILL_SEPARATE',
            completion_sha256=sha(a.RUN/'n02-completion.json'),consumer_released=False,raw_deleted=0)
    except Exception as exc:
        # Never hide/replace any worker/test receipt or promote partial output.
        result=dict(status='N02_COORDINATOR_STOPPED_RETAIN_ALL_NO_IMPLICIT_RETRY',stage=stage,
            error_code=str(exc)[:200] if isinstance(exc,(ValueError,RuntimeError)) else type(exc).__name__,
            consumer_released=False,raw_deleted=0,old_budgets_reset=False)
    finally:commands.close()
    result.update(registration_sha256=sha(REG),finished_epoch=time.time(),retained_log_bytes=commands.total,
        log_bytes_omitted=commands.omitted,log_sha256=sha(LOG),old_budgets_reset=False)
    a.exclusive_json(RESULT,result);emit(result)
    if result['status']!='N02_COORDINATED_ACTUAL_ACCEPTANCE_PASS_N03_STILL_SEPARATE':raise SystemExit(1)


if __name__=='__main__':main()
