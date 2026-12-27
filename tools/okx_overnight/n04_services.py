"""Exact FOUR future N04 unit descriptors; rendering is NOT installation.

The actual controller/accepted source/canaries must be frozen and verified
before an installer may write or enable these units. No existing unit, shared
parent policy, account, home, Docker daemon or project deployment is edited.
Owned runtime-only child slices are re-capped BEFORE every worker start,
including after a reboot (no extra persistent .slice file).
"""
from tools.okx_overnight.n04_budget import policy_sha

CONTROL='/etc/primus-hmd-volume/okx-overnight-v1'
STATE='/srv/primus/historical-market-data/state/okx_historical/phase_n_incremental'
MODES=('rest','archive')


def name(mode):
    if mode not in MODES:raise ValueError('N04_EXACT_REST_OR_ARCHIVE_UNIT')
    return 'primus-hmd-okx-eth-'+mode+'-incremental'


def profile(mode):
    name(mode)
    return dict(cpu_percent=100 if mode=='rest' else 200,
        memory_bytes=(1 if mode=='rest' else 2)*1024**3,
        slice='primus-build-okx'+mode+'.slice',
        # Routine jobs remain finite; the shared daily ledger may admit less.
        wall_seconds=900 if mode=='rest' else 3600)


def service(mode):
    p=profile(mode);title=name(mode)
    return '\n'.join([
        '[Unit]',
        'Description=Primus HMD bounded ETH '+mode+' incremental (packet N04)',
        'After=docker.service',
        'Requires=docker.service',
        'ConditionPathIsMountPoint=/mnt/primus_market_data_01',
        'ConditionPathExists='+CONTROL+'/accepted.json',
        'ConditionPathExists='+CONTROL+'/control.py',
        '',
        '[Service]',
        'Type=oneshot',
        'User=root',
        'Group=root',
        'SupplementaryGroups=1000',
        'UMask=0027',
        'Slice='+p['slice'],
        'CPUQuota='+str(p['cpu_percent'])+'%',
        'MemoryHigh='+str(p['memory_bytes']*3//4),
        'MemoryMax='+str(p['memory_bytes']),
        'MemorySwapMax=0',
        'TasksMax=128',
        # systemctl updates ONLY this owned runtime child; unchanged aggregate
        # primus-build.slice3CPU/8GiB remains mandatory controller admission.
        'ExecStartPre=/usr/bin/systemctl set-property --runtime '+p['slice']
            +' CPUQuota='+str(p['cpu_percent'])+'% MemoryHigh='+str(p['memory_bytes']*3//4)
            +' MemoryMax='+str(p['memory_bytes'])+' MemorySwapMax=0 TasksMax=128',
        'ExecStart=/usr/bin/python3 -I -B '+CONTROL+'/control.py --mode '+mode
            +' --accepted '+CONTROL+'/accepted.json',
        'TimeoutStartSec='+str(p['wall_seconds']+60),
        'TimeoutStopSec=30',
        'KillMode=control-group',
        'Restart=no',
        'NoNewPrivileges=yes',
        'CapabilityBoundingSet=',
        'AmbientCapabilities=',
        'PrivateNetwork=yes',
        'RestrictAddressFamilies=AF_UNIX',
        'ProtectHome=yes',
        'ProtectSystem=strict',
        'ReadWritePaths='+STATE,
        'RestrictSUIDSGID=yes',
        'LockPersonality=yes',
        # The root controller speaks ONLY to local Docker/DBus Unix sockets.
        # Frozen Docker worker uses public networking and its independent
        # absolute watchdog; killing this client must not orphan an unlimited
        # worker. That watcher is required BEFORE these units can be enabled.
        'StandardOutput=null',
        'StandardError=null',
        '',
    ])


def timer(mode):
    title=name(mode)
    return '\n'.join([
        '[Unit]',
        'Description=Primus HMD ETH '+mode+' schedule (accepted finite cycles)',
        '',
        '[Timer]',
        'Unit='+title+'.service',
        'OnCalendar='+('*-*-* *:00/15:00 UTC' if mode=='rest' else '*-*-* 03:00:00 UTC'),
        'Persistent=false',
        'AccuracySec=1s',
        'RandomizedDelaySec=0',
        '',
        '[Install]',
        'WantedBy=timers.target',
        '',
    ])


def descriptors():
    files={}
    for mode in MODES:
        for suffix,render in (('service',service),('timer',timer)):
            files['/etc/systemd/system/'+name(mode)+'.'+suffix]=render(mode)
    return dict(status='SOURCE_DESCRIPTORS_NOT_INSTALLED_OR_ENABLED',files=files,
        policy_sha256=policy_sha(),root_controls_directory=CONTROL,
        persistent_file_count=4,additional_persistent_slice_files=0,
        requires_actual_canaries_and_accepted_frozen_controller=True,
        worker_cpu_ram_and_shared_ledger_still_required=True)
