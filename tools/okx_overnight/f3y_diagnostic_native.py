"""One captured offline lock diagnostic per actual user, no certification."""
import base64,hashlib,json,os,resource,signal,subprocess,time
from pathlib import Path
from tools.okx_overnight.f3_env_native import kernel

def main(params):
    security=kernel(params);pool=Path('/home')/params['user']/'pool_alpha'
    assert Path.cwd()==pool and time.time()<params['deadline_epoch']-60
    resource.setrlimit(resource.RLIMIT_CPU,(40,41));resource.setrlimit(resource.RLIMIT_FSIZE,(1024**2,1024**2));signal.alarm(110)
    before={n:hashlib.sha256((pool/n).read_bytes()).hexdigest() for n in ('pyproject.toml','uv.lock')}
    assert before==params['config_sha256']
    command=[str(pool/'.tools/uv-0.12.0/uv'),'lock','--check','--offline','--no-index','--no-python-downloads','--directory',str(pool)]
    env=dict(os.environ,UV_CACHE_DIR=str(pool/'.cache/uv'),PYTHONDONTWRITEBYTECODE='1',UV_COMPILE_BYTECODE='false')
    started=time.time();result=subprocess.run(command,stdin=subprocess.DEVNULL,capture_output=True,timeout=80,env=env)
    assert len(result.stdout)+len(result.stderr)<=256*1024
    assert before=={n:hashlib.sha256((pool/n).read_bytes()).hexdigest() for n in before}
    reads=int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0]);assert reads<256*1024**2
    group=Path('/sys/fs/cgroup'+security['cgroup']);cpu=int(dict(n.split() for n in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    assert cpu<40
    signal.alarm(0)
    print(json.dumps(dict(status='F3Y_ACTUAL_OFFLINE_LOCK_DIAGNOSTIC_NOT_CERTIFICATION',user=params['user'],
        command=command,uv_exit=result.returncode,stdout_base64=base64.b64encode(result.stdout).decode(),
        stderr_base64=base64.b64encode(result.stderr).decode(),configs_unchanged=True,config_sha256=before,
        security=security,cpu_seconds=cpu,read_rchar_bytes=reads,wall_seconds=time.time()-started,network_requests=0)))
