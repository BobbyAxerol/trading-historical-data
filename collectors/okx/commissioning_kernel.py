"""Small in-worker facts collector, not a launcher or commissioning receipt.

Call before native imports in a future, independently approved frozen worker.
The host controller still has to collect exact-ID Docker inspect, authenticate
this report, and run commissioning_readiness.execution_evidence. Merely calling
this module, or supplying generated facts, never attests a live canary.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import stat
import time

from .catalog import QualificationError

MIB = 1024**2
SOURCE_CAP = 4*MIB


def _require(condition, code):
    if not condition:
        raise QualificationError(code)


def _read(path, cap):
    """Proc files often have st_size=0; bound the actual read, not that size."""
    with Path(path).open('rb') as stream:
        raw = stream.read(cap+1)
    _require(0 < len(raw) <= cap, 'COMMISSION_KERNEL_BOUNDED_READ')
    return raw.decode('ascii', errors='strict')


def _signature(value):
    return [value.st_dev, value.st_ino, value.st_size,
        value.st_mtime_ns, value.st_ctime_ns]


def _source(path, expected):
    _require(isinstance(expected, str) and re.fullmatch('[0-9a-f]{64}', expected),
        'COMMISSION_KERNEL_DECLARED_SOURCE_PIN')
    path = Path(path)
    before = path.stat(follow_symlinks=False)
    _require(stat.S_ISREG(before.st_mode) and not path.is_symlink()
        and 0 < before.st_size <= SOURCE_CAP, 'COMMISSION_KERNEL_REGULAR_BOUNDED_SOURCE')
    with path.open('rb') as stream:
        raw = stream.read(SOURCE_CAP+1)
    after = path.stat(follow_symlinks=False)
    _require(len(raw) == before.st_size and _signature(before) == _signature(after)
        and hashlib.sha256(raw).hexdigest() == expected,
        'COMMISSION_KERNEL_ACTUAL_SOURCE_HASH_IDENTITY')
    return _signature(before)


def _fields(text):
    fields = {}
    for line in text.splitlines():
        if ':' not in line:
            continue
        key, value = line.split(':', 1)
        _require(key not in fields, 'COMMISSION_KERNEL_DUPLICATE_STATUS_FIELD')
        fields[key] = value.strip()
    return fields


def _cgroup(text):
    rows = text.splitlines()
    _require(len(rows) == 1 and rows[0].startswith('0::/'),
        'COMMISSION_KERNEL_UNIFIED_CGROUP_ONLY')
    relative = rows[0][3:]
    path = PurePosixPath(relative)
    _require(relative == str(path) and path.anchor == '/' and '..' not in path.parts
        and all(re.fullmatch('[A-Za-z0-9_.:-]+', part) for part in path.parts[1:]),
        'COMMISSION_KERNEL_CGROUP_PATH_NO_TRAVERSAL')
    return Path('/sys/fs/cgroup')/relative.lstrip('/')


def _events(text):
    values = {}
    for line in text.splitlines():
        pair = line.split()
        _require(len(pair) == 2 and pair[0] not in values
            and re.fullmatch('[0-9]+', pair[1]), 'COMMISSION_KERNEL_EXACT_MEMORY_EVENTS')
        values[pair[0]] = int(pair[1])
    _require('oom_kill' in values, 'COMMISSION_KERNEL_OOM_COUNTER_REQUIRED')
    return values


def _interfaces(text):
    rows = text.splitlines()
    _require(len(rows) >= 3, 'COMMISSION_KERNEL_NETWORK_DEVICE_HEADER')
    names = []
    for line in rows[2:]:
        pair = line.split(':', 1)
        _require(len(pair) == 2 and re.fullmatch('[A-Za-z0-9_.@-]+', pair[0].strip()),
            'COMMISSION_KERNEL_NETWORK_DEVICE_ROW')
        names.append(pair[0].strip())
    _require(len(names) == len(set(names)), 'COMMISSION_KERNEL_DUPLICATE_INTERFACE')
    return sorted(names)


def kernel_facts(source_zip_sha256):
    """Collect /proc/self, never PID1 or process environment/secret contents.

    Limits here bound metadata reads. Packet CPU/RAM/wall/IO limits, ordinary
    slot admission, worker watchdog and final exit settlement remain the
    controller's obligations. Do not label this result accepted or commissioned.
    """
    source = _source('/source.zip', source_zip_sha256)
    status = _fields(_read('/proc/self/status', 64*1024))
    required = ('NoNewPrivs', 'CapEff', 'CapPrm', 'CapBnd')
    _require(all(key in status for key in required), 'COMMISSION_KERNEL_SECURITY_FIELDS_REQUIRED')
    _require(status['NoNewPrivs'] in ('0', '1') and all(
        re.fullmatch('[0-9a-f]{16}', status[key]) for key in required[1:]),
        'COMMISSION_KERNEL_SECURITY_FIELD_ENCODING')
    cgroup = _cgroup(_read('/proc/self/cgroup', 4096))
    identity = cgroup.stat()
    limits = {key: _read(cgroup/key, 1024).strip() for key in
        ('cpu.max', 'memory.max', 'memory.swap.max', 'pids.max')}
    limits['oom_kill'] = _events(_read(cgroup/'memory.events', 8192))['oom_kill']
    namespaces = {kind: os.readlink('/proc/self/ns/'+kind) for kind in ('net', 'pid', 'ipc')}
    _require(all(re.fullmatch(kind+r':\[[0-9]+\]', value)
        for kind, value in namespaces.items()), 'COMMISSION_KERNEL_NAMESPACE_ENCODING')
    _require((identity.st_dev, identity.st_ino) ==
        (cgroup.stat().st_dev, cgroup.stat().st_ino), 'COMMISSION_KERNEL_CGROUP_CHANGED')
    return dict(schema='hmd-okx-incremental-kernel-facts-v1',
        status='KERNEL_FACTS_COLLECTED_NOT_COMMISSIONED',
        collected_epoch_ns=time.time_ns(), collected_monotonic_ns=time.monotonic_ns(),
        uid=os.getuid(), euid=os.geteuid(), container_hostname=os.uname().nodename,
        source_zip_sha256=source_zip_sha256, source_signature=source,
        root_readonly=bool(os.statvfs('/').f_flag & os.ST_RDONLY),
        no_new_privileges=status['NoNewPrivs'],
        capabilities_effective=status['CapEff'], capabilities_permitted=status['CapPrm'],
        capabilities_bounding=status['CapBnd'], namespaces=namespaces,
        interfaces=_interfaces(_read('/proc/self/net/dev', 64*1024)), cgroup=limits,
        cgroup_path=str(cgroup), cgroup_identity=[identity.st_dev, identity.st_ino],
        actual_collection_attested=False, commissioned=False, permanent_updater=False)
