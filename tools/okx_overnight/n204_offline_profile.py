"""Pure fixture-profile checks; no launcher, activation or commissioning grant.

Inspect an actual Docker document AND facts collected inside its pinned worker.
A native scope or mocked socket cannot substitute for either proof. This only
qualifies offline fixtures, never retroactively certifies the old live canary.
"""
import os
from pathlib import Path

from tools.okx_overnight import night_n2 as n


def kernel_facts():
    status=dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
    return dict(uid=os.getuid(),euid=os.geteuid(),
        netns=os.readlink('/proc/self/ns/net'),
        interfaces=sorted(line.split(':',1)[0].strip()
            for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line),
        root_readonly=bool(os.statvfs('/').f_flag & os.ST_RDONLY),
        no_new_privileges=status['NoNewPrivs'].strip(),
        capabilities_effective=status['CapEff'].strip(),
        capabilities_permitted=status['CapPrm'].strip(),
        capabilities_bounding=status['CapBnd'].strip())


def validate(document,inside,*,container_id,command,host_netns,resource_profile=(1,2*1024**3)):
    """Require the explicit 1CPU/2GiB offline fixture profile, not data PASS.

    Controller must obtain document by exact-ID docker inspect and inside from
    the matching frozen worker report. Source/receipt hashes, mounts, deadlines,
    caps/accounting and terminal exit remain separate mandatory caller gates.
    """
    n.require(resource_profile in ((1,2*n.GIB),(2,4*n.GIB)),
        'N204_OFFLINE_EXPLICIT_RESOURCE_PROFILE')
    cpus,memory=resource_profile
    host=document.get('HostConfig',{});config=document.get('Config',{})
    n.require(isinstance(container_id,str) and len(container_id)==64
        and all(c in '0123456789abcdef' for c in container_id)
        and isinstance(command,list) and command and all(isinstance(v,str) for v in command)
        and isinstance(host_netns,str) and host_netns.startswith('net:['),
        'N204_OFFLINE_EXACT_EXPECTED_IDENTITY')
    n.require(document.get('Id')==container_id
        and document.get('Image')=='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
        and document.get('RestartCount')==0
        and host.get('NanoCpus')==cpus*1000000000
        and host.get('Memory')==host.get('MemorySwap')==memory
        and host.get('PidsLimit')==128 and host.get('ReadonlyRootfs') is True
        and host.get('CapDrop')==['ALL'] and not host.get('CapAdd')
        and host.get('SecurityOpt')==['no-new-privileges']
        and host.get('Privileged') is False
        and host.get('NetworkMode')=='none'
        and host.get('CgroupParent')=='primus-build.slice'
        and host.get('PidMode')=='' and host.get('IpcMode')=='private'
        and host.get('RestartPolicy',{}).get('Name')=='no'
        and config.get('User')=='1000:1000'
        and config.get('Entrypoint')==['python'] and config.get('Cmd')==command,
        'N204_OFFLINE_ACTUAL_CONTAINER_PROFILE')
    n.require(inside.get('uid')==inside.get('euid')==1000
        and isinstance(inside.get('netns'),str) and inside['netns'].startswith('net:[')
        and inside['netns']!=host_netns and inside.get('interfaces')==['lo']
        and inside.get('root_readonly') is True and inside.get('no_new_privileges')=='1'
        and all(inside.get(k)=='0000000000000000' for k in
            ('capabilities_effective','capabilities_permitted','capabilities_bounding')),
        'N204_OFFLINE_KERNEL_ISOLATION')
    return dict(status='OFFLINE_FIXTURE_EXECUTION_PROFILE_VERIFIED_ONLY',
        data_accepted=False,live_canary_qualified=False,commissioning_approved=False)
