"""One owner-approved finite B2→A1 coordinator, no retry/budget renewal."""
import argparse
import hashlib
import json
import os
import subprocess
import time

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import authority as a,n02_tests as tests,n02_readiness as gate
from tools.okx_overnight import n02_b2_handoff as handoff
from tools.okx_overnight.b1_control import bootstrap
from tools.okx_overnight.n02_waiter import wait_clean,normal_queue,Commands,cpu,io_read
from tools.run_okx_nonbook_t1_20261112 import IMAGE

PREFIX='n02-b2-autowaiter'
REG=a.RUN/(PREFIX+'-registration.json')
SOURCE=a.RUN/(PREFIX+'-source.zip')
UNIT='primus-hmd-okx-n02-b2-waiter-20261113'
MODULE='tools.okx_overnight.n02_b2_waiter'
APPROVAL='PRIMUS_HMD_N02_B2_COORDINATOR_20261113_APPROVED'


def frozen_command(digest,module,argument,stage):
    allowed={'observer':(MODULE,'--observe-approved'),'admission':(MODULE,'--inside-normal-slot'),
        'activation':('tools.okx_overnight.n02_control','--activate-approved'),
        'controller':('tools.okx_overnight.n02_control','--run-approved')}
    require(isinstance(digest,str) and len(digest)==64 and all(x in '0123456789abcdef' for x in digest)
        and allowed.get(stage)==(module,argument),'N02_B2_EXACT_FROZEN_STAGE')
    code='SOURCE_SHA='+repr(digest)+';'+bootstrap(module,str(SOURCE),str(a.RUN/(PREFIX+'-'+stage+'-source')))
    ending=f"runpy.run_module({module!r},run_name='__main__')"
    return ['/usr/bin/python3','-I','-B','-c',code.replace(ending,
        f'os.chdir({str(a.REPO)!r});sys.argv=[{module!r},{argument!r}];'+ending)]


def normal_command(digest):
    return ['/usr/local/bin/primus-build','--',*frozen_command(digest,MODULE,'--inside-normal-slot','admission')]


def unit_command(digest,now):
    require(now<a.DEADLINE-360,'N02_B2_OBSERVER_ADMISSION_BEFORE_HARD_DEADLINE')
    return ['sudo','-n','systemd-run','--unit',UNIT,'--uid','bobby','--gid','bobby',
        '--working-directory',str(a.REPO),'--property','Slice=primus-build.slice','--property','CPUQuota=25%',
        '--property','MemoryMax=512M','--property','MemorySwapMax=0','--property','TasksMax=128',
        '--property','Restart=no','--property','RuntimeMaxSec='+str(int(a.DEADLINE-now)),
        '--setenv','PYTHONDONTWRITEBYTECODE=1','--setenv','PRIMUS_HMD_N_20261113_APPROVED=approved',
        '--setenv',APPROVAL+'=approved',*frozen_command(digest,MODULE,'--observe-approved','observer')]


def install():
    from pathlib import Path
    require(os.environ.get(APPROVAL)=='approved' and os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved'
        and os.getuid()==1000 and Path.cwd().resolve()==a.REPO,'N02_B2_NEW_COORDINATOR_OWNER_APPROVAL_BOBBY')
    owner=json.loads((a.RUN/'activation.json').read_bytes());a.validate_activation(owner,now=time.time())
    require(not REG.exists() and not (a.RUN/'n02-activation.json').exists()
        and not (a.RUN/'n02-a1-registration.json').exists(),'N02_B2_ONE_NEW_WAITER_NO_RESET')
    require(sha(a.RUN/'n01-b2-registration.json')==handoff.REG_SHA
        and not (a.RUN/'n01-b2-failure.json').exists(),'N02_B2_WAIT_KNOWN_GENERATION_ONLY')
    raw,pins=tests.source();digest=hashlib.sha256(raw).hexdigest()
    require('tools/okx_overnight/n02_b2_waiter.py' in pins,'N02_B2_FROZEN_WAITER_INCLUDED')
    reg=dict(status='OWNER_APPROVED_N02_NEW_B2_WAITER',capture_generation='n01-b2',
        owner_reply='Duyệt coordinator hữu hạn trong quota cũ',
        capture_registration_sha256=handoff.REG_SHA,activation_sha256=sha(a.RUN/'activation.json'),
        source_zip_sha256=digest,source_sha256=pins,global_deadline_epoch=a.DEADLINE,
        wait_deadline_epoch=a.DEADLINE-360,normal_queue_seconds=900,preparation_cpu_cap_seconds=30,
        preparation_read_cap_bytes=64*1024**2,included_in_n02_300cpu_512mib_initial_debit=True,
        worker_starts=0,raw_deleted=0,network_requests=0,old_budgets_reset=False,
        head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),no_head_dependency=True)
    argv=unit_command(digest,time.time())
    a.exclusive_bytes(SOURCE,raw);a.exclusive_json(REG,reg)
    done=subprocess.run(argv,capture_output=True,text=True,timeout=30)
    a.exclusive_json(a.RUN/(PREFIX+'-launch.json'),dict(returncode=done.returncode,stdout=done.stdout,stderr=done.stderr))
    done.check_returncode();print('N02_B2_FINITE_WAITER_INSTALLED_NO_A1_STARTED',flush=True)


def inside():
    require(os.environ.get(APPROVAL)=='approved' and os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved'
        and os.getuid()==1000,'N02_B2_NORMAL_OWNER')
    tests.normal_slot();reg=json.loads(REG.read_bytes())
    require(tests.source()[1]==reg['source_sha256'],'N02_B2_MATCH_FROZEN_BEFORE_ADMISSION')
    command=frozen_command(reg['source_zip_sha256'],'tools.okx_overnight.n02_control','--run-approved','controller')
    os.execv(command[0],command)


def observe():
    require(os.environ.get(APPROVAL)=='approved' and os.getuid()==1000,'N02_B2_OBSERVER_OWNER')
    reg=json.loads(REG.read_bytes());owner=json.loads((a.RUN/'activation.json').read_bytes())
    require(sha(SOURCE)==reg['source_zip_sha256'],'N02_B2_FROZEN_WAITER_SOURCE')
    began_cpu,began_read=cpu(),io_read();stage='WAIT_B2';commands=Commands(a.RUN/(PREFIX+'.log'))
    captured=json.loads((a.RUN/'n01-b2-registration.json').read_bytes())
    launch=json.loads((a.RUN/'n01-b2-container.json').read_bytes())
    def guard():
        a.validate_activation(owner,now=time.time())
        require(sha(a.RUN/'activation.json')==reg['activation_sha256'] and
            sha(a.RUN/'n01-b2-registration.json')==handoff.REG_SHA,'N02_B2_WAITER_PIN_DRIFT')
        require(cpu()-began_cpu<30 and io_read()-began_read<64*1024**2,'N02_B2_WAITER_PREP_CAP')
    def emit(value):
        atomic_json(a.RUN/(PREFIX+'-progress.json'),dict(value,stage=stage,at_epoch=time.time(),
            capture_generation='n01-b2',worker_restarted=False,consumer_released=False))
    def read():
        try:actual=tests.inspect(handoff.CID)
        except subprocess.TimeoutExpired:return dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT',observation_unknown=True)
        observed=handoff.terminal(actual,captured,launch,image=IMAGE)
        return observed if observed['status'].startswith('WAIT_') else gate.check()
    try:
        wait_clean(read,now=time.time,sleep=time.sleep,guard=guard,emit=emit,deadline=reg['wait_deadline_epoch'])
        guard();require(tests.source()[1]==reg['source_sha256'],'N02_B2_SOURCE_CHANGED_NO_FORWARD_WORK')
        stage='ACTIVATE_ONE_A1_CLOCK'
        require(commands.run(frozen_command(reg['source_zip_sha256'],'tools.okx_overnight.n02_control',
            '--activate-approved','activation'))==0,'N02_B2_A1_ACTIVATION_FAILED')
        phase=json.loads((a.RUN/'n02-activation.json').read_bytes());stage='NORMAL_SLOT_QUEUE'
        emit(dict(status='N02_CLOCK_BOUND_WAIT_NORMAL_SLOT',deadline_epoch=phase['deadline_epoch']))
        normal_queue(lambda:commands.run(normal_command(reg['source_zip_sha256'])),now=time.time,sleep=time.sleep,
            guard=guard,emit=emit,deadline=min(time.time()+900,phase['deadline_epoch']-360))
        final=json.loads((a.RUN/'n02-completion.json').read_bytes())
        require(final['status']=='N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS' and commands.omitted==0,
            'N02_B2_REAL_ACCEPTANCE_REQUIRED')
        result=dict(status='N02_B2_COORDINATED_A1_PASS_N03_SEPARATE',completion_sha256=sha(a.RUN/'n02-completion.json'))
    except Exception as exc:
        result=dict(status='N02_B2_COORDINATOR_STOPPED_RETAIN_ALL_NO_RETRY',stage=stage,
            error_type=type(exc).__name__,reason=str(exc)[:200])
    finally:commands.close()
    result.update(raw_deleted=0,consumer_released=False,old_budgets_reset=False,finished_epoch=time.time(),
        retained_log_bytes=commands.total,log_bytes_omitted=commands.omitted,
        coordinator_process_tree_cpu_seconds=cpu()-began_cpu,coordinator_read_bytes=io_read()-began_read,
        child_test_worker_costs_in_n02_ledger=True)
    a.exclusive_json(a.RUN/(PREFIX+'-result.json'),result);emit(result)
    if not result['status'].endswith('PASS_N03_SEPARATE'):raise SystemExit(1)


def main():
    parser=argparse.ArgumentParser(description=__doc__);modes=parser.add_mutually_exclusive_group(required=True)
    for mode in ('install-approved','observe-approved','inside-normal-slot'):modes.add_argument('--'+mode,action='store_true')
    args=parser.parse_args();os.umask(0o027)
    if args.install_approved:install()
    elif args.inside_normal_slot:inside()
    else:observe()


if __name__=='__main__':main()
