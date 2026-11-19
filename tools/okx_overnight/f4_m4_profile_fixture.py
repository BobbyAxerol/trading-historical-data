"""ONE genuine offline ordinary-launcher M4 fixture; never market authority.

The metadata parent does not hold the build slot: the one child obtains the
ordinary slot itself. No nested wrapper, exception or global launcher edit.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight import f4r_context as context,f4complete_m4_authority as policy
from tools.okx_overnight import f4_host_profile as profile

UNIT='primus-hmd-okx-f4complete-m4-profile-fixture-20261119'
FIELDS=('Id','LoadState','ActiveState','SubState','MainPID','Result','ExecMainStatus',
    'NRestarts','InvocationID','CPUUsageNSec','MemoryMax','MemorySwapMax',
    'CPUQuotaPerSecUSec','TasksMax','PrivateNetwork','RemainAfterExit')


def show():
    raw=subprocess.check_output(['sudo','-n','systemctl','show',UNIT+'.service']+
        ['-p'+key for key in FIELDS],timeout=10)
    assert len(raw)<=16384
    return raw,dict(line.split('=',1) for line in raw.decode().splitlines())


def child(folder):
    resource.setrlimit(resource.RLIMIT_CPU,(1,2))
    started=time.monotonic()
    before=profile.enforce()
    interfaces=[v.split(':')[0].strip() for v in Path('/proc/self/net/dev').read_text().splitlines()[2:]]
    assert interfaces==['lo']
    namespace=os.readlink('/proc/self/ns/net')
    after=profile.enforce()
    assert before==after and time.monotonic()-started<30
    base=Path('/sys/fs/cgroup'+before['cgroup'])
    cpu=int(dict(line.split() for line in (base/'cpu.stat').read_text().splitlines())['usage_usec'])
    events=dict(line.split() for line in (base/'memory.events').read_text().splitlines())
    assert cpu<=2_000_000 and events['oom']==events['oom_kill']=='0'
    exclusive_json(folder/'actual-child.json',dict(before=before,after=after,
        invocation=os.environ['INVOCATION_ID'],netns=namespace,interfaces=interfaces,
        cpu_usage_usec=cpu,memory_events=events,provider_requests=0))


def run():
    assert os.getuid()==os.geteuid()==1000
    cfg=context.context();assert cfg and cfg['name']==context.COMPLETE_M4_NAME
    assert time.time()+60<policy.PREP_END
    # Authenticate existing activation read-only; the fixture grants nothing.
    from tools.okx_overnight import f4_production18 as packet
    packet.authority()
    root=cfg['root'];folder=root/'host-profile-fixture'
    assert not folder.exists() and show()[1]['LoadState']=='not-found'
    # Frozen committed source, including the actual normal-slot verifier.
    from tools.okx_overnight.n02_bundle import closure,pack
    files=closure(packet.REPO,['tools/okx_overnight/f4_m4_profile_fixture.py'])
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=packet.REPO).decode().strip()
    for name,raw in files.items():assert raw==subprocess.check_output(['git','show',head+':'+name],cwd=packet.REPO)
    raw,pins=pack(files);assert len(raw)+128*1024<1024**2
    folder.mkdir(mode=0o700);source=folder/'source.zip';exclusive_bytes(source,raw)
    pin=hashlib.sha256(raw).hexdigest()
    code=('import hashlib,sys;from pathlib import Path;'
        f'p=Path({str(source)!r});assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};'
        'sys.path.insert(0,str(p));from tools.okx_overnight.f4_m4_profile_fixture import child;'
        f'child(Path({str(folder)!r}))')
    command=['sudo','-n','systemd-run','--unit='+UNIT,'--service-type=exec','--remain-after-exit',
        '--uid=bobby','--gid=bobby','--property=WorkingDirectory='+str(packet.REPO),
        '--property=Slice=primus-build.slice','--property=CPUQuota=100%',
        '--property=MemoryMax=2147483648','--property=MemorySwapMax=0','--property=TasksMax=128',
        '--property=PrivateNetwork=yes','--property=Restart=no','--property=RuntimeMaxSec=30',
        '--property=UMask=0077','/usr/local/bin/primus-build','--',sys.executable,'-I','-B','-c',code]
    exclusive_json(folder/'intent.json',dict(command=command,source_zip_sha256=pin,
        source_sha256=pins,source_commit=head,provider_requests=0))
    launched=subprocess.run(command,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=15)
    assert len(launched.stdout)<=16384
    exclusive_bytes(folder/'launch.log',launched.stdout);assert launched.returncode==0
    end=time.monotonic()+40
    while True:
        raw,facts=show()
        if facts['MainPID']=='0' and facts['SubState'] in ('exited','failed','dead'):break
        assert time.monotonic()<end;time.sleep(1)
    exclusive_bytes(folder/'actual-unit.txt',raw)
    assert facts['Id']==UNIT+'.service' and facts['LoadState']=='loaded'
    assert facts['ActiveState']=='active' and facts['SubState']=='exited' and facts['Result']=='success'
    assert facts['ExecMainStatus']==facts['NRestarts']=='0' and facts['RemainAfterExit']=='yes'
    assert facts['MemoryMax']=='2147483648' and facts['MemorySwapMax']=='0'
    assert facts['TasksMax']=='128' and facts['CPUQuotaPerSecUSec']=='1s' and facts['PrivateNetwork']=='yes'
    actual=json.loads((folder/'actual-child.json').read_bytes())
    assert actual['invocation']==facts['InvocationID'] and len(facts['InvocationID'])==32
    assert actual['before']==actual['after'] and actual['interfaces']==['lo']
    assert actual['before']['actual_limits']==profile.LIMITS
    assert actual['netns']!=os.readlink('/proc/self/ns/net')
    cpu=actual['cpu_usage_usec']*1000+int(facts['CPUUsageNSec'])
    assert 0<cpu<=2_000_000_000
    exclusive_json(folder/'terminal.json',dict(status='PASS_ACTUAL_NORMAL_SCOPE_NOT_COMMISSIONING',
        source_zip_sha256=pin,actual_unit=facts,actual_profile=actual,
        inclusive_cpu_usage_nsec=cpu,provider_requests=0))
    # Release only the completed process-free metadata unit after evidence.
    assert show()[1]==facts
    subprocess.check_call(['sudo','-n','systemctl','stop',UNIT+'.service'],timeout=10)
    exclusive_json(folder/'manager-release.json',dict(invocation=facts['InvocationID'],process_free=True))
    print(json.dumps(dict(status='M4_GENUINE_NORMAL_SCOPE_PROFILE_PASS',inclusive_cpu_usage_nsec=cpu)))


if __name__=='__main__':run()
