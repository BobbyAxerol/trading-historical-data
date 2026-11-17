"""Finalization of the SAME pending F3W lease, never another data start.

prepare() admits actual own-user inspection and writes HMD-only config plans.
The agent applies those exact plans with apply_patch; finish() verifies the
applied hashes before three --no-deps installs and actual installed queries.
No broad sync, source-reader fallback, permission grant, retry or new clock.
"""
import base64
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time

from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f3w_host as host,f_finish_f3w_runtime as runtime
from tools.okx_overnight import f_finish_f3v_protocol as protocol,f_finish_f3w_probe as probe
from tools.okx_overnight import f_finish_f3w_release as release,f_finish_f3w_budget as budget
from tools.okx_overnight import f_finish_f2_control as c2,f_finish_f3_env as contract
from tools.okx_overnight import f3_env_native as native,a1_meter as meter
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.f_finish_f3n_receipt import parse
from tools.okx_overnight.native_unit_receipt import unique_pairs
from tools.okx_overnight.n02_tests import normal_slot

MIB,GIB=1024**2,1024**3
ENVS=(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv'))
FOLDER=runtime.RUN/'out/env-finalization'

def require(ok,reason):
    if not ok:raise ValueError(reason)

def parse_step(raw,*,unit):
    require(type(raw) is bytes and 0<len(raw)<=2*MIB,'F3W_ENV_BOUNDED_EXACT_UNIT_LOG')
    lines=raw.decode().splitlines()
    require(lines[0]=='Running as unit: '+unit
        and lines.count('Finished with result: success')==1
        and lines.count('Main processes terminated with: code=exited/status=0')==1,
        'F3W_ENV_ACTUAL_EXACT_UNIT_TERMINAL')
    bodies=[line for line in lines if line.startswith('{')]
    require(len(bodies)==1,'F3W_ENV_SINGLE_JSON_RECEIPT')
    value=json.loads(bodies[0],object_pairs_hook=unique_pairs)
    require(value.get('status') in {'ACTUAL_OWN_USER_HMD_ENV_STEP_NOT_F3_COMPLETION',
        'ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL'},'F3W_ENV_EXACT_NATIVE_STATUS')
    return value

def gate(reg,completion,*,now):
    require(reg['finite_token']==host.TOKEN and reg['phase_started_epoch']==budget.APPROVAL
        and reg['deadline_epoch']==budget.DEADLINE,'F3W_ENV_EXACT_ORIGINAL_PENDING_CLOCK')
    return contract.finalization_fit(reg,completion,now=now)

class Session:
    def __init__(self):
        normal_slot();host.cap_controller();self.config=host.checked_config()
        self.reg=a.document(runtime.RUN/'control/registration.json')
        self.completion=a.document(runtime.RUN/'completion.json')
        self.prepared=a.document(runtime.RUN/'publication/prepared.json')
        self.released=a.document(runtime.RUN/'publication/released.json')
        self.identities=c2.users();self.start_cpu=self.cpu();self.start_reads=meter.process_io()['rchar']
        self.phase=Path('/sys/fs/cgroup'+probe.CGROUP)
        require(self.completion['manifest_sha256']==self.prepared['proposed_manifest_sha256']
            and self.released['manifest_sha256']==self.completion['manifest_sha256']
            and self.reg['source_zip_sha256']==self.config['source_zip_sha256'],
            'F3W_ENV_SAME_REAL_PUBLICATION_AND_COMMITTED_SOURCE')
        gate(self.reg,self.completion,now=time.time())
        state=c2.inspect(a.document(budget.NATIVE/'container-created.json')['container_id'])
        require(not state['State']['Running'] and state['State']['Pid']==state['State']['ExitCode']==0
            and state['State']['OOMKilled'] is False and state['RestartCount']==0,
            'F3W_ENV_ACTUAL_ORIGINAL_WORKER_CLEAN_TERMINAL')
        self.base_phase=self.completion['publication_phase_cpu_start']
        self.prior_controller=self.completion['controller_cpu_seconds']
        self.prior_reads=0
        if (FOLDER/'prepared.json').is_file():
            old=a.document(FOLDER/'prepared.json')
            self.prior_controller+=old['controller_cpu_seconds']
            self.prior_reads+=old['controller_read_bytes']
        self.guard()

    @staticmethod
    def cpu():
        return sum(v.ru_utime+v.ru_stime for v in
            (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))

    def phase_cpu(self):
        return int(dict(line.split() for line in (self.phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-self.base_phase

    def guard(self):
        require(time.time()<self.reg['deadline_epoch']-60
            and self.phase_cpu()<protocol.CAPS['finalization_cpu_seconds']-120
            and self.prior_controller+self.cpu()<host.CONTROLLER['cpu_seconds']-30
            and self.prior_reads+meter.process_io()['rchar']<host.CONTROLLER['read_bytes'],
            'F3W_ENV_SAME_FINALIZATION_AND_CONTROLLER_CAPS')
        require(int(dict(line.split() for line in (self.phase/'memory.events').read_text().splitlines())['oom_kill'])==0,
            'F3W_ENV_PHASE_OOM_STOP')
        allocation=meter.allocation_many([FOLDER]) if FOLDER.exists() else dict(temp_bytes=0,output_bytes=0)
        require(allocation['temp_bytes']<=2*GIB and allocation['output_bytes']<=2*GIB,
            'F3W_ENV_TOTAL_METADATA_AND_TEMP_CAP')
        host.host_health(self.reg,expected_manifest=self.completion['manifest_sha256'])

    def unit(self,user,venv,mode,**extra):
        self.guard();limits=native.LIMITS[mode]
        name='primus-hmd-okx-f3w-20261117-env-'+mode+'-'+user+'-'+venv.replace('.','').replace('-','')
        params=dict(user=user,venv=venv,mode=mode,unit=name,
            deadline_epoch=self.reg['deadline_epoch'],groups=self.identities[user]['groups'],
            wheel=dict(self.prepared['artifact_reference'],path=str(probe.STORAGE/self.prepared['artifact_reference']['path'])),**extra)
        source=a.read(runtime.RUN/'source/tools/okx_overnight/f3_env_native.py',32768)
        pure=a.read(runtime.RUN/'source/tools/okx_overnight/f_finish_f3_env.py',32768)
        require(hashlib.sha256(source).hexdigest()==self.reg['source_sha256']['tools/okx_overnight/f3_env_native.py']
            and hashlib.sha256(pure).hexdigest()==self.reg['source_sha256']['tools/okx_overnight/f_finish_f3_env.py'],
            'F3W_ENV_FROZEN_ADMITTED_NATIVE_AND_PURE_CONTRACT')
        code="scope={'__name__':'_frozen_f3t_env'};exec(compile("+repr(source.decode())+",'<frozen-F3W-env>','exec'),scope);scope['main']("+repr(params)+','+repr(pure.decode())+','+repr(hashlib.sha256(pure).hexdigest())+')'
        require(len(code.encode())<120000,'F3W_ENV_BOUNDED_FROZEN_UNIT_ARGUMENT')
        pool=contract.pool(user)
        argv=['sudo','-n','systemd-run','--unit='+name,'--wait','--pipe','--collect',
            '--uid='+str(self.identities[user]['uid']),'--gid='+str(self.identities[user]['gid']),
            '--working-directory='+str(pool),'--property=Slice='+probe.SLICE,
            '--property=CPUQuota=100%','--property=MemoryMax=2G','--property=MemorySwapMax=0',
            '--property=TasksMax=128','--property=RuntimeMaxSec='+str(limits['wall']),
            '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no',
            '--property=PrivateNetwork=yes','--property=PrivateTmp=yes',
            '--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
            '--property=AmbientCapabilities=','--property=ProtectSystem=strict',
            '--property=ProtectHome=read-only',
            '--property=SupplementaryGroups='+' '.join(map(str,params['groups'])),
            '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1']
        if mode=='install':argv+=['--property=ReadWritePaths='+str(pool/venv)+' '+str(pool/'.cache/uv')]
        argv += [str(pool/venv/'bin/python'),'-I','-B','-c',code]
        value=self.invoke(argv,FOLDER/(name+'.log'),name,maximum=2*MIB)
        require(value['status']=='ACTUAL_OWN_USER_HMD_ENV_STEP_NOT_F3_COMPLETION'
            and value['user']==user and value['mode']==mode and value['network_requests']==0,
            'F3W_ENV_ACTUAL_OWN_USER_NATIVE_STEP')
        return value

    def invoke(self,argv,log,name,*,maximum=MIB):
        require('populated 0' in (self.phase/'cgroup.events').read_text(),'F3W_ENV_NO_CONCURRENT_USER_PHASE')
        exclusive_json(log.with_suffix('.start.json'),dict(argv=argv,started_epoch=time.time()))
        with log.open('xb') as out:
            child=subprocess.Popen(argv,stdout=out,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
            try:
                while child.poll() is None:
                    self.guard();require(log.stat().st_size<maximum,'F3W_ENV_NATIVE_LOG_BOUND');time.sleep(1)
                require(child.returncode==0,'F3W_ENV_ACTUAL_UNIT_NONZERO_RETAIN')
            finally:
                if child.poll() is None:
                    subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],timeout=15,capture_output=True,check=False)
                    child.wait(timeout=10)
        self.guard();require('populated 0' in (self.phase/'cgroup.events').read_text(),'F3W_ENV_ACTUAL_TERMINAL_PHASE_EMPTY')
        return parse_step(a.read(log,maximum),unit=name+'.service')

def prepare():
    session=Session();require(not FOLDER.exists(),'F3W_ENV_ONE_PREPARATION_NO_RETRY')
    FOLDER.mkdir(mode=0o700);users={}
    for user in ('bobby','thanhvuong'):
        report=session.unit(user,'.venv','inspect');payload=report['payload']
        plan=contract.plan(base64.b64decode(payload['configs']['pyproject.toml']),
            base64.b64decode(payload['configs']['uv.lock']),user=user,
            wheel=dict(session.prepared['artifact_reference'],path=str(probe.STORAGE/session.prepared['artifact_reference']['path'])))
        for change in plan['changes']:
            change['before_base64']=base64.b64encode(change.pop('before_bytes')).decode()
            change['after_base64']=base64.b64encode(change.pop('after_bytes')).decode()
        users[user]=dict(plan=plan,inventories=payload['inventories'])
    session.guard()
    receipt=dict(status='F3W_ACTUAL_INSPECTION_PASS_EXACT_APPLY_PATCH_PENDING',users=users,
        manifest_sha256=session.completion['manifest_sha256'],phase_deadline_epoch=session.reg['deadline_epoch'],
        environment_changed=False,controller_cpu_seconds=session.cpu(),
        controller_read_bytes=meter.process_io()['rchar'],finite_reservation_still_pending=True)
    exclusive_json(FOLDER/'prepared.json',receipt);return receipt

def finish():
    session=Session();prepared=a.document(FOLDER/'prepared.json');failure=None;receipts={}
    require(prepared['status']=='F3W_ACTUAL_INSPECTION_PASS_EXACT_APPLY_PATCH_PENDING'
        and not (FOLDER/'finish-start.json').exists(),'F3W_ENV_ONE_FINISH_NO_RETRY')
    exclusive_json(FOLDER/'finish-start.json',dict(started_epoch=time.time(),finite_token=host.TOKEN))
    try:
        for user,venv in ENVS:
            info=prepared['users'][user];pins={Path(c['path']).name:c['after_sha256'] for c in info['plan']['changes']}
            result=session.unit(user,venv,'install',config_sha256=pins,expected_inventory=info['inventories'][venv])
            exclusive_json(FOLDER/('installed-'+user+'-'+venv+'.json'),result)
        for user in ('bobby','thanhvuong'):
            pins={Path(c['path']).name:c['after_sha256'] for c in prepared['users'][user]['plan']['changes']}
            exclusive_json(FOLDER/('lock-'+user+'.json'),session.unit(user,'.venv','lock',config_sha256=pins))
        source=a.read(runtime.RUN/'source/tools/okx_overnight/f_finish_f3w_probe.py',65536)
        baseline=session.released['probes']['post-bobby']
        for user,venv in ENVS:
            params=dict(mode='post',username=user,**session.identities[user],
                deadline_epoch=session.reg['deadline_epoch'],artifact_reference=session.prepared['artifact_reference'],
                manifest_sha256=session.completion['manifest_sha256'],canonical_manifest_sha256=session.completion['manifest_sha256'],
                public_files=[],
                **session.prepared['cases'])
            start=a.document(next((runtime.RUN/'publication').glob('*post-'+user+'-start.json')))
            original=json.loads(start['argv'][-1]);params['public_files']=original['public_files']
            argv=probe.native_argv(params,source,source_sha256=session.reg['source_sha256']['tools/okx_overnight/f_finish_f3w_probe.py'],
                proposed_path=runtime.RUN/'publication/proposed-manifest.json',now=time.time(),installed=True,venv=venv)
            result=session.invoke(argv,FOLDER/('default-'+user+'-'+venv+'.log'),probe.NAME+'post-'+user)
            release.probe_receipt(result,params,venv=venv,installed=True)
            require(all(result[k]==baseline[k] for k in ('references','selection_sha256','replay','artifact_reference')),
                'F3W_ENV_INSTALLED_DEFAULT_QUERY_DIFFERS_FROM_QUALIFIED_WHEEL')
            receipts[user+'/'+venv]=result
        session.guard()
    except BaseException as exc:failure=dict(error_type=type(exc).__name__,reason=str(exc)[:500])
    actual=host.RESERVATION if failure is not None else f.costs(
        cpu_millis=int((session.phase_cpu()+session.prior_controller+session.cpu()+1)*1000),
        read_bytes=host.RESERVATION['read_bytes'],output_bytes=host.RESERVATION['output_bytes'])
    with sqlite3.connect(budget.ROOT/'budget.sqlite',isolation_level=None) as db:
        budget.settle(db,binding=a.document(a.RUN/'activation.json')['config_sha256'],token=host.TOKEN,
            actual=actual,outcome='PASS' if failure is None else 'FAILED',fault=None if failure is None else 'HARNESS',
            now_ms=int(time.time()*1000),temp_peak_bytes=2*GIB)
    receipt=dict(status='F3W_ACTUAL_NATIVE_BOTH_USERS_DEFAULT_ENV_RELEASE_PASS' if failure is None else 'F3W_ENV_STOP_RETAINED',
        failure=failure,manifest_sha256=session.completion['manifest_sha256'],installed_queries=receipts,
        finished_epoch=time.time(),phase_deadline_epoch=session.reg['deadline_epoch'],reservation_settled=True,
        reservation_debit=actual,consumer_released=failure is None,existing_environments_upgraded=failure is None,
        no_dependency_sync=True,network_requests=0,raw_deleted=0)
    exclusive_json(FOLDER/'completion.json',receipt);print(json.dumps(receipt));return 0 if failure is None else 1

if __name__=='__main__':raise SystemExit(finish())
