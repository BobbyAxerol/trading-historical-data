"""Finite F3Y host identity, original pins and sequential unit profiles."""
import hashlib,io,json,os,resource,subprocess,time,zipfile
from pathlib import Path
from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f3y_budget as b,f_finish_f3x_host as old
from tools.okx_overnight import f_finish_f3x_budget as x,f_finish_f2_control as c2,a1_meter as meter
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight.native_unit_receipt import unique_pairs
MIB,GIB=1024**2,1024**3
MANIFEST='de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86'
SLICE='primus-build-hmdf3release.slice'
CGROUP='/primus.slice/primus-build.slice/'+SLICE
NAME='primus-hmd-okx-f3y-20261117-'
PHASE=Path('/sys/fs/cgroup'+CGROUP)
TESTS=('tests.test_okx_f3y','tests.test_okx_finish_f3x_probe','tests.test_okx_finish_f3_env','tests.test_okx_f3_env_native')
def source(kind):
    roots=['tools/okx_overnight/f3y_'+('diagnostic' if kind=='diagnostic' else 'finish')+'.py']
    if kind=='diagnostic':roots.append('tools/okx_overnight/f3y_diagnostic_native.py')
    roots += [n.replace('.','/')+'.py' for n in TESTS] if kind!='diagnostic' else []
    return pack(closure(a.REPO,roots))
def candidate(kind):
    raw,pins=source(kind)
    require(0<len(raw)<=4*MIB and len(pins)<=512,'F3Y_BOUNDED_SOURCE')
    return dict(schema='HMD_F3Y_'+kind.upper()+'_V1',kind=kind,authority_sha256=b.AUTHORITY,
        predecessor_sha256=b.SNAPSHOT,approval_epoch=b.APPROVAL,deadline_epoch=b.DEADLINE,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,source_members=len(pins),
        manifest_sha256=MANIFEST,prep=b.PREP,certification=b.RESERVATION,tests=list(TESTS))
def checked(kind):
    path=a.REPO/('configs/okx_finish_f3y_'+kind+'_20261117.json');raw=a.read(path);v=json.loads(raw)
    require(v==candidate(kind),'F3Y_MATCHING_EXACT_CONFIG');committed_source(a.REPO,*source(kind))
    require(subprocess.check_output(['git','show','HEAD:'+path.relative_to(a.REPO).as_posix()],cwd=a.REPO,timeout=20)==raw,
        'F3Y_CONFIG_SEPARATE_COMMIT');return v

def retained():
    b.predecessors();reg,native,settlement,wheel,actual=old.retained_native()
    pub=a.document(x.ROOT/'closeout-1/publication/prepared.json')
    released=a.document(x.ROOT/'closeout-1/publication/released.json')
    require(pub['proposed_manifest_sha256']==released['manifest_sha256']==MANIFEST
        and released['status']=='F3_READER_POINTERS_ACTUAL_BOTH_USERS_PASS_ENV_UPDATE_PENDING',
        'F3Y_GENUINE_EXISTING_PUBLICATION')
    require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==MANIFEST,'F3Y_NO_MANIFEST_REPIN')
    for ref in (pub['artifact_reference'],pub['qualification_reference']):
        require(sha(a.PHYSICAL/'storage'/ref['path'])==ref['sha256'],'F3Y_PUBLIC_ARTIFACT_PIN')
    plans=a.document(x.ROOT/'closeout-1/out/env-finalization/prepared.json')
    for user,venv in (('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')):
        result=a.document(x.ROOT/('closeout-1/out/env-finalization/installed-'+user+'-'+venv+'.json'))
        require(result['payload']['proof']['installed_reader_version']=='0.1.0rc13'
            and result['payload']['proof']['non_hmd_metadata_records_unchanged'] is True,'F3Y_ACTUAL_PRIOR_INSTALLS')
    return reg,native,pub,plans

def start_phase():
    subprocess.run(['sudo','-n','systemctl','start',SLICE],check=True,capture_output=True,timeout=20)
    require('populated 0' in (PHASE/'cgroup.events').read_text(),'F3Y_EMPTY_SEQUENTIAL_PHASE')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',SLICE,'CPUQuota=100%',
        'MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0','TasksMax=128'],check=True,capture_output=True,timeout=20)
    require(int(dict(n.split() for n in (PHASE/'memory.events').read_text().splitlines())['oom_kill'])==0,'F3Y_NO_PRIOR_PHASE_OOM')
def phase_cpu():return int(dict(n.split() for n in (PHASE/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6

def parse(raw,unit):
    require(0<len(raw)<=MIB,'F3Y_BOUNDED_UNIT_LOG');lines=raw.decode().splitlines()
    require(lines[0]=='Running as unit: '+unit+'.service' and lines.count('Finished with result: success')==1
        and lines.count('Main processes terminated with: code=exited/status=0')==1,'F3Y_ACTUAL_UNIT_TERMINAL')
    bodies=[n for n in lines if n.startswith('{')];require(len(bodies)==1,'F3Y_ONE_ACTUAL_REPORT')
    return json.loads(bodies[0],object_pairs_hook=unique_pairs)
def unit_argv(user,venv,mode,program,params):
    uid={'bobby':1000,'thanhvuong':1001}[user];name=NAME+mode+'-'+user
    code="scope={'__name__':'_frozen_f3y_unit'};exec(compile("+repr(program.decode())+",'<frozen-F3Y>','exec'),scope);scope['main']("+repr(params)+")"
    return ['sudo','-n','systemd-run','--unit='+name,'--wait','--pipe','--collect','--uid='+str(uid),'--gid='+str(uid),
        '--working-directory=/home/'+user+'/pool_alpha','--property=Slice='+SLICE,'--property=CPUQuota=100%',
        '--property=MemoryMax=2G','--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec=120',
        '--property=TimeoutStopSec=5','--property=KillMode=control-group','--property=Restart=no','--property=PrivateNetwork=yes',
        '--property=PrivateTmp=yes','--property=ProtectSystem=strict','--property=ProtectHome=read-only',
        '--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=','--property=AmbientCapabilities=',
        '--property=SupplementaryGroups='+' '.join(map(str,params['groups'])),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '/home/'+user+'/pool_alpha/'+venv+'/bin/python','-I','-B','-c',code]
def invoke(argv,log,name,guard):
    require('populated 0' in (PHASE/'cgroup.events').read_text(),'F3Y_SEQUENTIAL_UNITS_ONLY')
    exclusive_json(log.with_suffix('.start.json'),dict(argv=argv,started_epoch=time.time()))
    with log.open('xb') as stream:
        child=subprocess.Popen(argv,stdout=stream,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
        try:
            while child.poll() is None:
                guard();require(log.stat().st_size<MIB,'F3Y_LOG_LIMIT');time.sleep(1)
            require(child.returncode==0,'F3Y_ACTUAL_UNIT_FAILURE_RETAIN_LOG')
        finally:
            if child.poll() is None:
                subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],capture_output=True,timeout=15,check=False)
                child.wait(timeout=10)
    require('populated 0' in (PHASE/'cgroup.events').read_text(),'F3Y_TERMINAL_PHASE_EMPTY')
    guard();return parse(a.read(log,MIB),name)

def guard_factory(reg,*,root,phase_base,cpu_cap,read_cap):
    def guard():
        old.host_health(reg,expected_manifest=MANIFEST,check_monitor=False)
        from tools.okx_overnight.f_finish_f2m_monitor import snapshot
        require(snapshot(a.RUNTIME/'state/monitoring/discord_monitor.json')['healthy'],'F3Y_FRESH_MONITOR')
        require(time.time()<b.DEADLINE-60 and phase_cpu()-phase_base<cpu_cap-5,'F3Y_FIXED_TIME_PHASE_CPU')
        require(meter.process_io()['rchar']<read_cap,'F3Y_CONTROLLER_READ_LIMIT')
        alloc=meter.allocation_many([root]);require(alloc['output_bytes']+alloc['temp_bytes']<128*MIB,'F3Y_TOTAL_OUTPUT_AND_TEMP')
    return guard
