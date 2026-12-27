"""Frozen read-only installed-inventory + offline lock gate, no installation."""
import base64,hashlib,json,os,resource,signal,subprocess,sys,time
from pathlib import Path
from tools.okx_overnight.f3_env_native import kernel,bounded,inventory
from tools.okx_overnight import f_finish_f3_env as contract

TMP=Path('/tmp/f3y_uv')
def command(user,python):
    pool=Path('/home')/user/'pool_alpha'
    # Keep original registry configuration: --offline and kernel private net
    # forbid requests; --no-index would change the graph being checked.
    return [str(pool/'.tools/uv-0.12.0/uv'),'lock','--check','--offline','--no-cache',
        '--no-build','--no-python-downloads','--python',str(python),'--directory',str(pool)]
def main(params):
    security=kernel(params);pool=Path('/home')/params['user']/'pool_alpha'
    assert Path.cwd()==pool and Path(sys.prefix)==pool/'.venv' and time.time()<params['deadline_epoch']-60
    resource.setrlimit(resource.RLIMIT_CPU,(40,41));resource.setrlimit(resource.RLIMIT_FSIZE,(1024**2,1024**2));signal.alarm(110)
    stat=os.statvfs(TMP);assert stat.f_blocks*stat.f_frsize<=64*1024**2 and not (stat.f_flag & os.ST_RDONLY)
    before={n:hashlib.sha256(bounded(pool/n,2*1024**2)).hexdigest() for n in ('pyproject.toml','uv.lock')}
    assert before==params['config_sha256']
    observed={}
    for venv,expected in params['inventories'].items():
        values,_,_=inventory(pool/venv/'lib/python3.12/site-packages',contract)
        assert values==expected;observed[venv]=values
    started=time.time();argv=command(params['user'],sys.executable)
    env=dict(os.environ,TMPDIR=str(TMP),UV_CACHE_DIR=str(TMP/'unused-global-cache'),
        UV_PYTHON_INSTALL_DIR=str(pool/'.python'),UV_COMPILE_BYTECODE='false',PYTHONDONTWRITEBYTECODE='1')
    result=subprocess.run(argv,stdin=subprocess.DEVNULL,capture_output=True,timeout=80,env=env)
    assert len(result.stdout)+len(result.stderr)<=256*1024
    same_configs=before=={n:hashlib.sha256(bounded(pool/n,2*1024**2)).hexdigest() for n in before}
    same_inventory=True
    for venv,expected in observed.items():
        values,_,_=inventory(pool/venv/'lib/python3.12/site-packages',contract)
        same_inventory=same_inventory and values==expected
    reads=int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0]);assert reads<256*1024**2
    group=Path('/sys/fs/cgroup'+security['cgroup']);cpu=int(dict(n.split() for n in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    assert cpu<40
    signal.alarm(0)
    ok=result.returncode==0 and same_configs and same_inventory
    print(json.dumps(dict(status='F3Y_ACTUAL_UNCHANGED_CONFIG_OFFLINE_LOCK_GATE',user=params['user'],
        passed=ok,uv_exit=result.returncode,command=argv,stdout_base64=base64.b64encode(result.stdout).decode(),
        stderr_base64=base64.b64encode(result.stderr).decode(),configs_unchanged=same_configs,
        dependency_inventories_unchanged=same_inventory,config_sha256=before,security=security,
        cpu_seconds=cpu,read_rchar_bytes=reads,wall_seconds=time.time()-started,network_requests=0,
        tmpfs_cap_bytes=64*1024**2,cache_shared_with_user=False)))
    raise SystemExit(0 if ok else 1)
