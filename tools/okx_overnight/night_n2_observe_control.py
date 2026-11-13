"""Install ONE bounded metadata observer, never a second heavy-job queue."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

from tools.okx_overnight import night_n2 as n
from tools.okx_overnight import night_n2_observe as observer
from tools.okx_overnight import packet_c as c
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from tools.okx_overnight.n02_bundle import closure, pack

ROOTS = ['tools/okx_overnight/night_n2_observe.py',
         'tools/okx_overnight/night_n2_observe_control.py',
         'tests/test_okx_n2_observe.py', 'tests/test_okx_n2_authority.py']
UNIT = 'primus-hmd-okx-n2-observe-20261114.service'


def install():
    n.require(os.getuid() == 1000 and Path.cwd().resolve() == n.REPO,
              'N2_OBSERVER_SCOPED_BOBBY_CHECKOUT')
    n.require(os.environ.get(n.APPROVAL_ENV) == n.OWNER_REPLY, 'N2_EXPLICIT_APPROVED_OBSERVER')
    activation, pin = observer.read(n.RUN/'activation.json')
    n.require(pin == observer.ACTIVATION_SHA, 'N2_OBSERVER_APPROVAL_PIN')
    n.validate_activation(activation, now=time.time())
    n.require(not (n.RUN/'observer-registration.json').exists(), 'N2_OBSERVER_ONE_INSTALL')
    state = observer.observed_state()
    n.require(not observer.decide(state, {p.name for p in c.RUN.iterdir()})['c_terminal'],
              'N2_OBSERVER_ONLY_NEEDED_WHILE_C_LIVE')
    host_admission(bulk=n.RUN, local=n.RUNTIME/'logs')
    raw, pins = pack(closure(n.REPO, ROOTS))
    for name, digest in pins.items():
        committed = subprocess.check_output(['git', 'show', 'HEAD:'+name], timeout=10)
        n.require(hashlib.sha256(committed).hexdigest() == digest,
                  'N2_OBSERVER_EXACT_COMMITTED_SOURCE:'+name)
    # Ensure the old worker's frozen closure has NOT been changed by preparation.
    old_pins, _ = observer.read(c.RUN/'source-members.json')
    for name, digest in old_pins.items():
        n.require(hashlib.sha256((n.REPO/name).read_bytes()).hexdigest() == digest,
                  'N2_PREPARATION_MUST_NOT_HOTPATCH_C:'+name)
    path = n.RUN/'observer-source.zip'
    exclusive_bytes(path, raw)
    exclusive_json(n.RUN/'observer-source-members.json', pins)
    reg = dict(status='OWNER_APPROVED_ONE_METADATA_OBSERVER', unit=UNIT,
        activation_sha256=pin, source_zip_path=str(path),
        source_zip_sha256=hashlib.sha256(raw).hexdigest(), source_sha256=pins,
        deadline_epoch=n.DEADLINE, caps=n.CAPS['COORDINATOR'],
        prep_cpu_seconds_debit=20, prep_read_bytes_debit=8*n.MIB,
        host_netns=os.readlink('/proc/self/ns/net'), observed_c=state,
        network_requests=0, starts_heavy_work=False)
    exclusive_json(n.RUN/'observer-registration.json', reg)
    code = ('import hashlib,sys;from pathlib import Path;'
            f'p=Path({str(path)!r});'
            f'assert hashlib.sha256(p.read_bytes()).hexdigest()=={reg["source_zip_sha256"]!r};'
            "sys.path.insert(0,str(p));from tools.okx_overnight.night_n2_observe import main;main()")
    command = ['sudo', '-n', 'systemd-run', '--unit='+UNIT, '--uid=bobby', '--gid=bobby',
        '--slice=primus-build.slice', '--property=CPUQuota=25%',
        '--property=MemoryMax=256M', '--property=MemorySwapMax=0',
        '--property=TasksMax=64', '--property=Restart=no',
        '--property=RuntimeMaxSec='+str(max(1, int(n.DEADLINE-time.time()-10))),
        '--property=TimeoutStopSec=10', '--property=NoNewPrivileges=yes',
        '--property=PrivateNetwork=yes', '--property=ProtectSystem=strict',
        '--property=ProtectHome=read-only', '--property=ReadWritePaths='+str(n.RUN),
        '--property=WorkingDirectory='+str(n.REPO),
        '/usr/bin/python3', '-I', '-B', '-c', code]
    exclusive_json(n.RUN/'observer-command.json', dict(argv=command))
    subprocess.run(command, check=True, timeout=30)
    print(json.dumps(dict(status='N2_METADATA_OBSERVER_INSTALLED_NO_HEAVY_QUEUE',
        unit=UNIT, source_zip_sha256=reg['source_zip_sha256'], members=len(pins),
        c_source_unchanged_members=len(old_pins), deadline_epoch=n.DEADLINE)))


if __name__ == '__main__':
    install()
