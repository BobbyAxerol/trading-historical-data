"""Actual finite F4 installed-user units under the ORIGINAL pending worker.

No CLI/import side effects, new grant, package installation or synthetic green
receipt fallback. Call only from the admitted host controller holding the
normal slot, BOTH ledger leases and the placement/manifest lock. This runner
collects live PID/argv/profile and real terminal output itself; config/rendered
argv is not evidence. A failure consumes that environment's attempt and keeps
all logs. It never retries a unit or signals a foreign unit.
"""
from copy import deepcopy
import json
import math
import os
from pathlib import Path
import pwd
import subprocess
import time

from collectors.okx.catalog import strict_json
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight import f_finish_f4_consumer as consumer
from tools.okx_overnight.f_finish_f4_profile import CONTROL
from tools.okx_overnight.f_finish_f4_supervisor import lease
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight.f4_metadata_number import native_number

MIB,GIB=1024**2,1024**3
ENVIRONMENTS=(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv'))
PROPERTIES=('Id','LoadState','ActiveState','SubState','MainPID','ControlGroup','Slice',
    'CPUQuotaPerSecUSec','MemoryMax','MemorySwapMax','TasksMax','PrivateNetwork',
    'NoNewPrivileges','Restart','NRestarts','ExecStart','User','Group')


def require(value,reason):
    if not value:raise ValueError(reason)


def profile(value,params,*,name):
    """Content check AFTER the runner collects this from the actual live unit."""
    expected=dict(Id=name+'.service',LoadState='loaded',ActiveState='active',SubState='running',
        Slice='primus-build.slice',ControlGroup='/primus.slice/primus-build.slice/'+name+'.service',
        CPUQuotaPerSecUSec='1s',MemoryMax=str(2*GIB),MemorySwapMax='0',TasksMax='128',
        PrivateNetwork='yes',NoNewPrivileges='yes',Restart='no',NRestarts='0',
        User=str(params['uid']),Group=str(params['gid']))
    require(type(value) is dict and all(value.get(k) == v for k,v in expected.items())
        and type(value.get('MainPID')) is str and value['MainPID'].isdigit()
        and int(value['MainPID']) > 0, 'F4_HOST_USERS_ACTUAL_LIVE_PROFILE')
    return int(value['MainPID'])


def result(value,params,*,name):
    """Bound the actual terminal payload; caller must also prove actual exit."""
    require(type(value) is dict and value.get('status') ==
        'F4_ACTUAL_INSTALLED_SIX_FAMILY_QUERY_REQUIRES_HOST_TERMINAL'
        and all(value.get(k) == params[k] for k in ('mode','username','venv','manifest_sha256'))
        and value.get('actual_cgroup') == '/primus.slice/primus-build.slice/'+name+'.service'
        and type(value.get('actual_oom_kills')) is int and value['actual_oom_kills'] == 0
        and type(value.get('provider_requests')) is int and value['provider_requests'] == 0
        and all(value.get(k) is False for k in ('environment_changed','consumer_released','commissioned'))
        and value.get('actual_reader_acl_denials') is (params['username'] == 'thanhvuong'),
        'F4_HOST_USERS_ACTUAL_RESULT_BINDING')
    value=deepcopy(value)
    for key,cap in (('cgroup_cpu_seconds',consumer.CPU+5),('cpu_seconds',consumer.CPU+5),
            ('wall_seconds',consumer.WALL),('read_decode_charged_bytes',consumer.READ),
            ('peak_rss_kib',2*GIB//1024)):
        number=native_number(value.get(key),reason='F4_HOST_USERS_ACTUAL_FINITE_COSTS')
        require(type(number) in (int,float) and math.isfinite(number) and 0 < number <= cap,
            'F4_HOST_USERS_ACTUAL_FINITE_COSTS')
        # Store canonical native JSON numbers, not Decimal-as-string on the
        # second precise-reader -> encoded -> root-reader traversal. Financial
        # fields elsewhere in the document are neither visited nor coerced.
        value[key]=number
    require(value['cgroup_cpu_seconds'] >= value['cpu_seconds']
        and value.get('codec_versions') == {'pandas':'2.3.3','pyarrow':'24.0.0','duckdb':'1.5.5'},
        'F4_HOST_USERS_ACTUAL_CGROUP_AND_EXISTING_CODECS')
    code=value.get('installed_code_sha256')
    require(type(code) is dict and len(code) == 25,'F4_HOST_USERS_ALL_INSTALLED_MEMBERS')
    for member,pin in code.items():consumer.relative(member);consumer.pin(pin)
    rows=value.get('results')
    require(type(rows) is list and len(rows) == 6
        and [r.get('dataset_id') for r in rows] == list(consumer.IDS), 'F4_HOST_USERS_ALL_SIX_RESULTS')
    for row in rows:
        consumer.pin(row['sha256'])
        require(type(row.get('request')) is dict and type(row.get('rows')) is int and 1 <= row['rows'] <= 2,
            'F4_HOST_USERS_BOUNDED_POSITIVE_QUERY')
    return deepcopy(value)


def equality(results):
    require(type(results) is list and len(results) == 3
        and [(v['username'],v['venv']) for v in results] == list(ENVIRONMENTS),
        'F4_HOST_USERS_THREE_ACTUAL_ENVIRONMENTS')
    first=results[0]
    for value in results[1:]:
        require(value['manifest_sha256'] == first['manifest_sha256']
            and value['installed_code_sha256'] == first['installed_code_sha256']
            and value['codec_versions'] == first['codec_versions']
            and [(r['dataset_id'],r['request'],r['sha256']) for r in value['results']]
                == [(r['dataset_id'],r['request'],r['sha256']) for r in first['results']],
            'F4_HOST_USERS_CROSS_ENVIRONMENT_QUERY_OR_CODE_MISMATCH')
    return {r['dataset_id']:r['sha256'] for r in first['results']}


class ActualUsers:
    def __init__(self,work,*,db=None,activation=None,token=None,source_zip_sha256,guard,charge,
            ongoing_host=None,external_charge=None):
        self.work=Path(work);self.db=db;self.activation=activation;self.token=token
        self.source_pin=source_zip_sha256;self.guard=guard;self.charge=charge
        require(external_charge is None or callable(external_charge), 'F4_HOST_USERS_EXTERNAL_ACTUAL_COST_METER')
        self.external_charge=charge if external_charge is None else external_charge
        self.ongoing_host=ongoing_host
        if ongoing_host is not None:
            from tools.okx_overnight.f_finish_f4_ongoing_host import OngoingHost
            require(type(ongoing_host) is OngoingHost and db is activation is token is None
                and source_zip_sha256 == ongoing_host.work.source_sha256,
                'F4_HOST_USERS_DISTINCT_TYPED_ONGOING_WITHOUT_FINITE_LEASE')
        else:
            require(db is not None and activation is not None and token is not None,
                'F4_HOST_USERS_ORIGINAL_FINITE_LEASE_REQUIRED')
        require(self.work.is_absolute() and self.work.resolve() == self.work and self.work.is_dir()
            and self.work.is_relative_to(Path(CONTROL)) and callable(guard) and callable(charge),
            'F4_HOST_USERS_OWN_ORIGINAL_PHYSICAL_CONTROL_ROOT')

    def admitted(self):
        normal_slot();self.guard()
        if getattr(self,'ongoing_host',None) is not None:
            self.ongoing_host.guard();return
        lease(self.db,activation=self.activation,token=self.token,source_pin=self.source_pin,
            now_ms=int(time.time()*1000))

    def finite_query_authority(self,*,cycle,deadline):
        """Project the SAME fresh admitted worker; never grant/extend its lease."""
        self.admitted()
        require(getattr(self,'ongoing_host',None) is None,
            'F4_HOST_USERS_FINITE_CLOCK_NEVER_FROM_ONGOING_AUTHORITY')
        if deadline<=consumer.FINISH:return None
        from tools.okx_overnight import f4r_context as context
        value=context.context()
        require(value is not None and value['name'] in context.COMMISSION_CONTEXTS,
            'F4_HOST_USERS_EXPLICIT_STAGE9_FINITE_CLOCK_REQUIRED')
        authority=context.authority_module(value['name'])
        body,pin=authority.authority(self.db)
        require(body['binding']==self.activation and body['worker_token']==self.token
            and body['stage_name']==value['stage_name']=='f4-stage-9'
            and body['first_epoch']==value['first']==consumer.STAGE9_FIRST
            and body['deadline_epoch']==value['deadline']==consumer.STAGE9_END
            and authority.authenticated_deadline(self.db)==consumer.STAGE9_END
            and time.time()<deadline-30 and deadline<=consumer.STAGE9_END,
            'F4_HOST_USERS_SAME_AUTHENTICATED_WORKER_FIXED_CARD_CLOCK')
        consumer.pin(cycle)
        return dict(schema=consumer.FINITE_QUERY,stage=body['stage_name'],
            authority_sha256=pin,card_sha256=body['proposal_sha256'],
            activation_binding=self.activation,finite_token=self.token,
            source_zip_sha256=self.source_pin,cycle=cycle,first_epoch=body['first_epoch'],
            hard_end_epoch=body['deadline_epoch'],query_deadline_epoch=deadline)

    def one(self,params,source,original_source,*,proposed_path=None):
        self.admitted();_,name=consumer.config(params,now=time.time())
        if self.ongoing_host is not None:
            require(params.get('ongoing_work') == self.ongoing_host.query_authority(),
                'F4_HOST_USERS_EXACT_ORIGINAL_ONGOING_QUERY_AUTHORITY')
        else:
            require('ongoing_work' not in params, 'F4_HOST_USERS_NO_ONGOING_PARAMS_IN_FINITE_RUNNER')
            require(params.get('finite_work')==self.finite_query_authority(
                cycle=params['cycle'],deadline=params['deadline_epoch']),
                'F4_HOST_USERS_EXACT_ORIGINAL_FINITE_QUERY_AUTHORITY')
        require(params['mode'] in {'shadow','post'},'F4_HOST_USERS_NEW_CANDIDATE_OR_POST_ONLY')
        record=pwd.getpwnam(params['username'])
        require(record.pw_uid == params['uid'] and record.pw_gid == params['gid']
            and sorted(set(os.getgrouplist(params['username'],record.pw_gid))) == params['groups'],
            'F4_HOST_USERS_FRESH_ACTUAL_ACCOUNT_GROUPS')
        argv=consumer.native_argv(params,source,original_source,now=time.time(),proposed_path=proposed_path)
        tag=params['mode']+'-'+params['username']+('-reader' if params['venv']=='.venv-hmd-reader' else '')
        folder=self.work/tag
        require(not folder.exists() and not folder.is_symlink(),'F4_HOST_USERS_NO_RETRY_OR_RECEIPT_REUSE')
        # The admitted original finite/day WORK leases reserve these resource
        # bounds before IO. charge advances their shared high-water counters;
        # never create/settle another successful finite F4 WORKER here.
        self.charge('output_bytes',4*MIB);folder.mkdir(mode=0o700)
        exclusive_json(folder/'config.json',dict(params=params,argv=argv))
        show=['sudo','-n','systemctl','show',name+'.service',*[v for key in PROPERTIES for v in ('-p',key)]]
        observed=subprocess.run(show,capture_output=True,text=True,timeout=5,check=False)
        require(len(observed.stdout.encode()) <= 256*1024 and 'LoadState=not-found' in observed.stdout,
            'F4_HOST_USERS_UNIT_NAME_MUST_BE_UNUSED')
        authority = (dict(finite_token=self.token) if self.ongoing_host is None else
            dict(daily_work_token=self.ongoing_host.work.token,
                commissioning_certificate_sha256=self.ongoing_host.work.certificate_sha256))
        exclusive_json(folder/'start-intent.json',dict(epoch=time.time(),unit=name+'.service',
            source_zip_sha256=self.source_pin,**authority,actual_start_not_yet_proved=True))
        process=None;live=None;owned=False;failure=None;value=None;start=time.monotonic()
        try:
            with (folder/'stdout.log').open('xb') as out,(folder/'stderr.log').open('xb') as err:
                process=subprocess.Popen(argv,stdout=out,stderr=err)
                while process.poll() is None:
                    self.admitted()
                    require(time.monotonic()-start < consumer.WALL+10,'F4_HOST_USERS_ACTUAL_WALL_STOP')
                    require(sum((folder/n).stat().st_size for n in ('stdout.log','stderr.log')) <= 2*MIB,
                        'F4_HOST_USERS_ACTUAL_LOG_CAP')
                    if live is None:
                        observed=subprocess.run(show,capture_output=True,text=True,timeout=5,check=False)
                        require(len(observed.stdout.encode()) <= 256*1024,'F4_HOST_USERS_ACTUAL_SHOW_BOUND')
                        props=dict(line.split('=',1) for line in observed.stdout.splitlines() if '=' in line)
                        if props.get('MainPID','0').isdigit() and int(props.get('MainPID','0')) > 0:
                            pid=int(props['MainPID'])
                            try:
                                with Path('/proc',str(pid),'cmdline').open('rb') as stream:cmd=stream.read(256*1024+1)
                            except FileNotFoundError:cmd=b''
                            if cmd:
                                require(len(cmd) <= 256*1024 and cmd.split(b'\0')[:-1] == [v.encode() for v in argv[-6:]],
                                    'F4_HOST_USERS_ACTUAL_PID_FROZEN_ARGV')
                                owned=True;profile(props,params,name=name);live=props
                                exclusive_json(folder/'actual-live-unit.json',dict(epoch=time.time(),properties=props,
                                    cmdline_sha256=consumer.digest(cmd),exact_frozen_argv_observed=True))
                    time.sleep(.5)
            require(process.returncode == 0 and live is not None and owned,
                'F4_HOST_USERS_REAL_EXIT_ZERO_AND_LIVE_PROFILE_REQUIRED')
            raw=(folder/'stdout.log').read_bytes();self.charge('read_bytes',len(raw))
            require(0 < len(raw) <= 2*MIB,'F4_HOST_USERS_ACTUAL_STDOUT_BOUND')
            value=result(strict_json(raw.splitlines()[-1]),params,name=name)
            self.external_charge('read_bytes',value['read_decode_charged_bytes'])
            self.external_charge('cpu_millis',math.ceil(value['cgroup_cpu_seconds']*1000))
            self.admitted();exclusive_json(folder/'result.json',value)
        except BaseException as exc:
            failure=dict(type=type(exc).__name__,reason=str(exc)[:300])
            raise
        finally:
            if process is not None and process.poll() is None and owned:
                # Only this positively observed exact-argv owned unit. Its
                # independent RuntimeMaxSec remains if observation is UNKNOWN.
                try:
                    stopped=subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],
                        capture_output=True,timeout=10,check=False)
                    stop=dict(returncode=stopped.returncode)
                    try:process.wait(timeout=5)
                    except subprocess.TimeoutExpired:stop['process_exit']='UNKNOWN_NO_FORCE_KILL'
                except (OSError,subprocess.TimeoutExpired) as exc:
                    stop=dict(returncode=None,error_type=type(exc).__name__,state='UNKNOWN_NO_RETRY')
                exclusive_json(folder/'owned-stop.json',dict(**stop,
                    reason='FAILED_RETAINED_NOT_CLEAN_SUCCESS',epoch=time.time()))
            exclusive_json(folder/'terminal.json',dict(status='ACTUAL_USER_UNIT_PASS' if failure is None
                else 'FAILED_OR_UNKNOWN_RETAINED_NO_RETRY',failure=failure,
                actual_systemd_run_returncode=None if process is None else process.poll(),
                actual_live_profile_collected=live is not None,exact_owned_argv_observed=owned,
                wall_seconds=time.monotonic()-start,consumer_released=False,updater_commissioned=False))
        return value

    def three(self,params,source,original_source,*,proposed_path=None):
        require(type(params) is list and len(params) == 3
            and [(p['username'],p['venv']) for p in params] == list(ENVIRONMENTS),
            'F4_HOST_USERS_EXACT_THREE_ENVIRONMENT_CONFIGS')
        keys=set(params[0])-{'username','uid','gid','groups','venv'}
        require(all({k:p[k] for k in keys} == {k:params[0][k] for k in keys} for p in params),
            'F4_HOST_USERS_SAME_QUERY_MANIFEST_SOURCE_AND_CLOCK')
        reports=[self.one(p,source,original_source,proposed_path=proposed_path) for p in params]
        hashes=equality(reports)
        exclusive_json(self.work/(params[0]['mode']+'-cross-environment.json'),dict(hashes=hashes,
            status='ACTUAL_THREE_ENVIRONMENT_QUERY_PASS_NOT_RELEASE_OR_COMMISSIONING',
            consumer_released=False,updater_commissioned=False))
        return reports
