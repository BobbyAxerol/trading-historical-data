"""F3Y frozen certification source/config and pure actual receipt validator."""
import hashlib,json,math,subprocess,unittest
from pathlib import Path
from tools.okx_overnight import f3y_host as h,f_finish_f3y_budget as b,f_finish_f3y_probe as p
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.dr1_release_package import committed_source
from collectors.okx.venue_bars import require
TESTS=('tests.test_okx_f3y','tests.test_okx_f3y_certification','tests.test_okx_finish_f3y_probe',
    'tests.test_okx_finish_f3_env','tests.test_okx_f3_env_native')
ENVS=(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv'))
def source():
    roots=['tools/okx_overnight/f3y_finish.py','tools/okx_overnight/f3y_lock_native.py','tools/okx_overnight/f_finish_f3y_probe.py']
    roots += [n.replace('.','/')+'.py' for n in TESTS]
    return pack(closure(a.REPO,roots))
def candidate():
    raw,pins=source();suite=unittest.defaultTestLoader.loadTestsFromNames(TESTS)
    require(0<len(raw)<=4*h.MIB and len(pins)<=512,'F3Y_CERT_SOURCE_BOUNDS')
    return dict(schema='HMD_F3Y_CERTIFICATION_V1',authority_sha256=b.AUTHORITY,accounting_sha256=b.SNAPSHOT,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,source_members=len(pins),
        tests=list(TESTS),expected_tests=suite.countTestCases(),approval_epoch=b.APPROVAL,deadline_epoch=b.DEADLINE,
        manifest_sha256=h.MANIFEST,prep=b.PREP,certification=b.RESERVATION,max_certification_attempts=1,
        max_native_starts=0,max_reinstalls=0,max_manifest_writes=0,environment_config_changes=0,
        user_phase_cpu_seconds=900,controller_cpu_seconds=150,private_tmpfs_bytes=64*h.MIB)
def checked():
    path=a.REPO/'configs/okx_finish_f3y_certification_20261117.json';raw=a.read(path);v=json.loads(raw)
    require(v==candidate(),'F3Y_EXACT_CERT_CONFIG');committed_source(a.REPO,*source())
    require(subprocess.check_output(['git','show','HEAD:'+path.relative_to(a.REPO).as_posix()],cwd=a.REPO,timeout=20)==raw,
        'F3Y_SEPARATE_CERT_CONFIG_COMMIT');return v

def lock_argv(user,program,params):
    argv=h.unit_argv(user,'.venv','lock',program,params)
    index=argv.index('/home/'+user+'/pool_alpha/.venv/bin/python')
    argv[index:index]=['--property=TemporaryFileSystem=/tmp/f3y_uv:rw,nosuid,nodev,size=64M,mode=1777',
        '--setenv=TMPDIR=/tmp/f3y_uv']
    return argv

def validate_probe(value,params,venv,baseline):
    require(value.get('status')=='ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL'
        and all(value.get(k)==params[k] for k in ('username','uid','gid','groups','mode','artifact_reference'))
        and value.get('own_venv')=='/home/'+params['username']+'/pool_alpha/'+venv
        and value.get('codec_versions')==p.CODECS and value.get('import_source')=='INSTALLED_SITE_PACKAGES'
        and type(value.get('installed_code_sha256')) is dict and len(value['installed_code_sha256'])==25
        and value.get('actual_native_acl_denials') is (params['username']=='thanhvuong')
        and value.get('environment_changed') is value.get('manifest_changed') is value.get('consumer_released') is False
        and value.get('network_requests')==value.get('raw_deleted')==0,'F3Y_ACTUAL_INSTALLED_PROBE_IDENTITY')
    for key,cap in (('cpu_seconds',p.CPU_CAP),('wall_seconds',p.WALL_CAP),('read_decode_charged_bytes',p.READ_CAP)):
        require(type(value.get(key)) in (int,float) and math.isfinite(value[key]) and 0<=value[key]<cap,
            'F3Y_ACTUAL_PROBE_COST')
    require(value.get('decode_reserve_bytes')==p.DECODE_RESERVE
        and all(value.get(k)==baseline[k] for k in ('references','selection_sha256','replay','artifact_reference')),
        'F3Y_INSTALLED_CONTENTS_DIFFER_FROM_ALREADY_QUALIFIED_NATIVE_AND_FOUR_USER_GATES')
    require(value.get('security')==dict(cgroup=p.CGROUP+'/'+p.NAME+params['mode']+'-'+params['username']+'.service',
        private_network=True,capabilities_dropped=True,no_new_privileges=True,aggregate_cpu=1,
        aggregate_memory_bytes=2*h.GIB,swap_bytes=0),'F3Y_EXACT_ACTUAL_INSTALLED_KERNEL')
    return value
