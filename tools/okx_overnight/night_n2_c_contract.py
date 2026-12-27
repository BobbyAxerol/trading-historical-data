"""Frozen C successor invocation; the harness sees ONLY its frozen checkout."""
from pathlib import Path

from tools.okx_overnight import night_n2 as n, night_n2_c as c, packet_c as original
from tools.run_okx_nonbook_t1_20261112 import IMAGE, OUTPUT, S1, IDENTITY, LEASES

NAME = 'primus-hmd-okx-n2-20261114-c-'
FIXTURE_REPO = '/srv/primus/src/historical-market-data'


def bootstrap(pin, stage):
    n.require(stage in {'tests', 'f0', 'a1', 'v04'} and len(pin) == 64
              and all(v in '0123456789abcdef' for v in pin), 'N2_C_EXACT_STAGE_SOURCE')
    code = ("import hashlib,os,sys,zipfile;from pathlib import Path;"
        "p=Path('/n/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(k).is_absolute() and '..' not in Path(k).parts and '\\\\' not in k for k in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        f"root={FIXTURE_REPO!r};z.extractall(root);"
        "os.symlink(root,'/tmp/source');os.chdir(root);sys.path.insert(0,root);"
        "from tools.okx_overnight.night_n2_c_worker import main;"
        f"main({stage!r})")
    return ['-I', '-B', '-c', code]


def mounts(stage):
    if stage == 'tests':
        return ((c.RUN, '/n', True), (c.BULK/'fixtures', '/fixture-tmp', False))
    return ((c.RUN, '/n', False), (c.BULK, '/a1', False), (c.V04, '/v04', False),
        (original.CAPTURE, '/capture', True), (original.VENUE, '/venue', True),
        (OUTPUT, '/t1', True), (S1, '/s1', True),
        (n.RUNTIME/'storage', '/storage', True), (n.RUNTIME/'state/monitoring', '/monitor', True),
        (n.RUNTIME/'logs', '/local-check', True), (n.RUNTIME/'state/locks', '/locks', False),
        (IDENTITY, '/identity.json', True), (Path('/etc/primus-hmd-volume/policy.json'), '/policy.json', True),
        *[(path, f'/lease-{i}.lock', False) for i, path in enumerate(LEASES)])


def argv(pin, stage):
    caps = c.CAPS['A1' if stage == 'tests' else stage.upper()]
    command = ['sudo', '-n', 'docker', 'run', '-d', '--pull', 'never', '--name', NAME+stage,
        '--restart', 'no', '--read-only', '--network', 'none', '--cgroup-parent', 'primus-build.slice',
        '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges', '--cpus', str(caps['cpus']),
        '--memory', str(caps['memory']), '--memory-swap', str(caps['memory']), '--pids-limit', '128',
        '--user', '1000:1000', '--tmpfs', '/tmp:rw,nosuid,size=64m',
        '--tmpfs', FIXTURE_REPO+':rw,nosuid,noexec,size=8m,uid=1000,gid=1000,mode=0750',
        '--log-opt', 'max-size=2m', '--log-opt', 'max-file=2',
        '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'OMP_NUM_THREADS=1', '-e', 'OPENBLAS_NUM_THREADS=1',
        '-e', 'TMPDIR=/fixture-tmp' if stage == 'tests' else 'TMPDIR=/tmp']
    for source, target, readonly in mounts(stage):
        command += ['--mount', f'type=bind,src={source},dst={target}'+(',readonly' if readonly else '')]
    return command+['--entrypoint', 'python', IMAGE, *bootstrap(pin, stage)]


def terminal(actual, reg, launch):
    stage = reg['stage']; caps = c.CAPS['A1' if stage == 'tests' else stage.upper()]
    h, state, cfg = actual['HostConfig'], actual['State'], actual['Config']
    n.require(actual['Id'] == launch['container_id'] and actual['Image'] == IMAGE
        and actual['RestartCount'] == 0 and h['RestartPolicy']['Name'] == 'no'
        and h['NanoCpus'] == caps['cpus']*10**9 and h['Memory'] == h['MemorySwap'] == caps['memory']
        and h['PidsLimit'] == 128 and h['ReadonlyRootfs'] is True and h['CapDrop'] == ['ALL']
        and h['SecurityOpt'] == ['no-new-privileges'] and h['NetworkMode'] == 'none'
        and h['CgroupParent'] == 'primus-build.slice' and cfg['User'] == '1000:1000'
        and cfg['Entrypoint'] == ['python'] and cfg['Cmd'] == bootstrap(reg['source_zip_sha256'], stage)
        and h['Tmpfs'] == {'/tmp': 'rw,nosuid,size=64m', FIXTURE_REPO:
            'rw,nosuid,noexec,size=8m,uid=1000,gid=1000,mode=0750'}, 'N2_C_EXACT_OFFLINE_ACTUAL_WORKER')
    n.require({(m['Source'], m['Destination'], not m['RW']) for m in actual['Mounts'] if m['Type'] == 'bind'}
        == {(str(source), target, ro) for source, target, ro in mounts(stage)}, 'N2_C_EXACT_BINDS')
    n.require(not any(state[k] for k in ('OOMKilled', 'Dead', 'Paused', 'Restarting', 'Error')),
              'N2_C_UNCLEAN_ACTUAL_STOP_HARD_STOP')
    if state['Running']:
        n.require(state['Status'] == 'running', 'N2_C_RUNNING_STATE')
        return dict(status='WAIT_SAME_N2_C_WORKER', acceptance_pass=False)
    n.require(state['Status'] == 'exited' and state['ExitCode'] == 0, 'N2_C_ACTUAL_EXIT_ZERO_REQUIRED')
    from tools.okx_overnight.n01 import docker_epoch
    start, finish = map(docker_epoch, (state['StartedAt'], state['FinishedAt']))
    n.require(reg['phase_started_epoch'] <= start <= finish <= reg['deadline_epoch']
              and finish-start <= caps['wall'], 'N2_C_RETAINED_STAGE_CLOCK')
    return dict(status='A1_CLEAN_EXIT_REQUIRES_RESULT_AND_COST_RECONCILIATION' if stage == 'a1'
        else 'N2_C_CLEAN_EXIT_REQUIRES_REPORT', started_epoch=start, finished_epoch=finish,
        actual_exit_code=0, oom=False, restarts=0, container_id=actual['Id'], acceptance_pass=False)
