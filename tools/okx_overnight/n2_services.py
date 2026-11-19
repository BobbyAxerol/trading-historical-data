"""Six N2 unit descriptors; rendering never installs or enables a service.

The legacy N04 four-file contract is deliberately unchanged. N2 has three
controllers and ONE shared budget/growth ledger, not three independent quotas.
An actual frozen controller, watchdog, accepted policy and canary receipts
are prerequisites; these strings are not commissioning evidence or a runner.
"""
from tools.okx_overnight import n04_budget, n04_services

CONTROL = '/etc/primus-hmd-volume/okx-night-n2-v1'
STATE = '/srv/primus/historical-market-data/state/okx_historical/phase_n2_incremental'
MODES = ('eth-rest', 'eth-archive', 'venue')
CALENDARS = {'eth-rest': '*-*-* *:00/15:00 UTC',
    'eth-archive': '*-*-* 03:00:00 UTC', 'venue': '*-*-* *:00/30:00 UTC'}
CONTROLLER_MEMORY = 256*1024**2


def name(mode):
    if mode not in MODES:
        raise ValueError('N2_EXACT_ETH_REST_ARCHIVE_OR_VENUE_SERVICE')
    return 'primus-hmd-okx-n2-'+mode


def worker_profile(mode):
    """Reuse approved N04 worker sizes, not its old names or owned slices."""
    name(mode)
    prior = n04_services.profile('archive' if mode == 'eth-archive' else 'rest')
    return dict(cpu_count=prior['cpu_percent']//100,
        memory_bytes=prior['memory_bytes'], wall_seconds=3600,
        cgroup_parent='primus-build.slice', pids=128, swap_bytes=0, restart='no')


def transaction_wall_seconds(mode):
    """Approved FINISH host+worker+publisher/users clock, not worker CPU."""
    name(mode)
    from tools.okx_overnight import f4r_context
    import os
    return 3600 if mode=='eth-archive' else (6000 if
        os.environ.get(f4r_context.KEY) in f4r_context.COMPLETE_CONTEXTS else 5400)


def worker_deadline(mode,*,started,work_deadline):
    """An independently enforced worker clock cannot borrow host time."""
    if not (type(started) in (int,float) and type(work_deadline) in (int,float)
            and 0<started<work_deadline):raise ValueError('N2_EXACT_WORKER_CLOCK')
    return min(work_deadline,started+worker_profile(mode)['wall_seconds'])


def service(mode):
    p = worker_profile(mode)
    # Only the local Docker/DBus foreman is in this systemd service cgroup.
    # Its separately limited container is an independently observed child of
    # primus-build.slice, as commissioning_readiness requires. Both count
    # against the unchanged aggregate3CPU/8GiB; no parent property is changed.
    return '\n'.join([
        '[Unit]', 'Description=Primus HMD N2 bounded '+mode+' controller',
        'After=docker.service primus-hmd-volume-guard.service',
        'Requires=docker.service primus-hmd-volume-guard.service',
        'ConditionPathIsMountPoint=/mnt/primus_market_data_01',
        'ConditionPathExists='+CONTROL+'/accepted.json',
        'ConditionPathExists='+CONTROL+'/control.py', '', '[Service]',
        'Type=oneshot', 'User=root', 'Group=root', 'SupplementaryGroups=1000',
        'UMask=0027', 'Slice=primus-build.slice', 'CPUQuota=25%',
        'MemoryHigh='+str(CONTROLLER_MEMORY*3//4),
        'MemoryMax='+str(CONTROLLER_MEMORY), 'MemorySwapMax=0', 'TasksMax=128',
        'ExecStart=/usr/bin/python3 -I -B '+CONTROL+'/control.py --mode '+mode
            +' --accepted '+CONTROL+'/accepted.json',
        'TimeoutStartSec='+str(transaction_wall_seconds(mode)+60), 'TimeoutStopSec=30',
        'KillMode=control-group', 'Restart=no', 'NoNewPrivileges=yes',
        'CapabilityBoundingSet=', 'AmbientCapabilities=', 'PrivateNetwork=yes',
        'RestrictAddressFamilies=AF_UNIX', 'ProtectHome=yes',
        'ProtectSystem=strict', 'ReadWritePaths='+STATE,
        'RestrictSUIDSGID=yes', 'LockPersonality=yes',
        'StandardOutput=null', 'StandardError=null', '',
    ])


def timer(mode):
    title = name(mode)
    return '\n'.join([
        '[Unit]', 'Description=Primus HMD N2 '+mode+' finite cycle schedule', '',
        '[Timer]', 'Unit='+title+'.service', 'OnCalendar='+CALENDARS[mode],
        'Persistent=false', 'AccuracySec=1s', 'RandomizedDelaySec=0', '',
        '[Install]', 'WantedBy=timers.target', '',
    ])


def descriptors():
    files = {'/etc/systemd/system/'+name(mode)+'.'+suffix: render(mode)
        for mode in MODES for suffix, render in (('service', service), ('timer', timer))}
    return dict(status='SOURCE_DESCRIPTORS_NOT_INSTALLED_OR_ENABLED', files=files,
        root_controls_directory=CONTROL, runtime_state_directory=STATE,
        persistent_file_count=6, additional_persistent_slice_files=0,
        worker_profiles={mode: worker_profile(mode) for mode in MODES},
        shared_daily_caps=dict(n04_budget.CAPS), shared_growth_cap_bytes=n04_budget.GROWTH_CAP,
        minimum_shared_get_spacing_ms=1010, shared_temp_peak_bytes=4*n04_budget.GIB,
        budget_component_sha256=n04_budget.policy_sha(), activation_policy_sha256=None,
        requires_one_shared_ledger_and_frozen_id_allowlist=True,
        requires_new_frozen_controller_watchdog_and_actual_canaries=True,
        requires_normal_slot_and_actual_aggregate_admission=True,
        actual_collection_attested=False, commissioned=False, permanent_updater=False)
