"""Source-only commissioning gates; no launcher, network, timer or publication.

Check controller-supplied exact-ID Docker inspection and matching in-worker
kernel evidence. This is content validation, not an attestation that a caller
actually collected those documents: synthetic fixtures never commission a
production service. Existing journals, MonitorGate and immutable-snapshot CAS
remain the only owners of cursor, outage and release state.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import PurePosixPath
import re

from .catalog import QualificationError
from .core30 import MonitorGate
from .history_operations import gap_windows, incremental_window

PINNED_IMAGE = 'sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
GIB = 1024**3


def require(condition, code):
    if not condition:
        raise QualificationError(code)


def digest(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


@dataclass(frozen=True)
class ExecutionProfile:
    """Explicit expected worker profile, never inferred from supplied inspect."""
    cpu_count: int
    memory_bytes: int
    network: str

    def validate(self):
        require(type(self.cpu_count) is int and self.cpu_count in (1, 2)
            and type(self.memory_bytes) is int and self.memory_bytes in (GIB, 2*GIB, 4*GIB)
            and self.network in ('none', 'bridge'), 'COMMISSION_EXPLICIT_EXECUTION_PROFILE')


def execution_evidence(document, kernel, *, container_id, command, source_zip_sha256,
                       host_namespaces, expected_mounts, profile, writable_destination='/output'):
    """Validate independently collected evidence; never return a canary PASS.

    Expected mounts are an exact ``destination: (physical source, writable)``
    map from the frozen packet, including code/canonical RO and one private RW
    root. Caller still owns source/receipt pins, observation freshness, actual
    start/exit/OOM evidence, route allowlist and all numerical packet budgets.
    No filesystem reads or processes are started by this function.
    """
    require(isinstance(profile, ExecutionProfile) and isinstance(document, dict)
        and isinstance(kernel, dict), 'COMMISSION_EXPLICIT_EVIDENCE_DOCUMENTS')
    profile.validate()
    require(digest(container_id) and digest(source_zip_sha256)
        and isinstance(command, list) and command
        and all(isinstance(x, str) and x for x in command), 'COMMISSION_EXACT_ID_AND_SOURCE')
    require(isinstance(host_namespaces, dict)
        and set(host_namespaces) == {'net', 'pid', 'ipc'}
        and all(isinstance(v, str) and re.fullmatch(k+r':\[[0-9]+\]', v)
            for k, v in host_namespaces.items()), 'COMMISSION_HOST_NAMESPACES_REQUIRED')
    host, config = document.get('HostConfig', {}), document.get('Config', {})
    require(isinstance(host, dict) and isinstance(config, dict),
        'COMMISSION_CONTAINER_DOCUMENT_FIELDS')
    require(document.get('Id') == container_id and document.get('Image') == PINNED_IMAGE
        and document.get('RestartCount') == 0
        and config.get('User') == '1000:1000'
        and config.get('Entrypoint') == ['python'] and config.get('Cmd') == command,
        'COMMISSION_PINNED_CONTAINER_NOT_NATIVE_OR_SOCKET_MOCK')
    require(host.get('NanoCpus') == profile.cpu_count*1000000000
        and host.get('Memory') == host.get('MemorySwap') == profile.memory_bytes
        and host.get('PidsLimit') == 128
        and host.get('ReadonlyRootfs') is True and host.get('Privileged') is False
        and host.get('CapDrop') == ['ALL'] and not host.get('CapAdd')
        and host.get('SecurityOpt') == ['no-new-privileges']
        and host.get('NetworkMode') == profile.network
        and host.get('CgroupParent') == 'primus-build.slice'
        and host.get('PidMode') == '' and host.get('IpcMode') == 'private'
        and host.get('RestartPolicy', {}).get('Name') == 'no',
        'COMMISSION_ACTUAL_CONTAINER_PROFILE')
    require(isinstance(expected_mounts, dict) and len(expected_mounts) >= 3
        and all(isinstance(destination, str) and destination.startswith('/')
            and destination != '/' and isinstance(value, tuple) and len(value) == 2
            and isinstance(value[0], str) and value[0].startswith('/') and value[0] != '/'
            and type(value[1]) is bool for destination, value in expected_mounts.items()),
        'COMMISSION_EXACT_PRIVATE_WRITE_MOUNT_MAP')
    # Finite sessions retain the original /output default. An independently
    # frozen ongoing profile can preserve the original ledger's physical path
    # without falsifying an inspect document or adding a second writable bind.
    require(type(writable_destination) is str
        and writable_destination.startswith('/') and writable_destination not in ('/', '/source.zip', '/canonical')
        and re.fullmatch(r'/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*', writable_destination)
        and str(PurePosixPath(writable_destination)) == writable_destination
        and '..' not in PurePosixPath(writable_destination).parts,
        'COMMISSION_EXACT_EXPLICIT_PRIVATE_WRITE_DESTINATION')
    require(sum(value[1] is True for value in expected_mounts.values()) == 1
        and all(key in expected_mounts for key in ('/source.zip', '/canonical', writable_destination))
        and expected_mounts['/source.zip'][1] is False
        and expected_mounts['/canonical'][1] is False and expected_mounts[writable_destination][1] is True,
        'COMMISSION_READONLY_SOURCE_CANONICAL_PRIVATE_OUTPUT')
    mounts = document.get('Mounts')
    require(isinstance(mounts, list) and len(mounts) == len(expected_mounts)
        and all(isinstance(item, dict) for item in mounts)
        and len({item.get('Destination') for item in mounts}) == len(mounts)
        and all(item.get('Type') == 'bind'
            and (item.get('Source'), item.get('RW')) == expected_mounts.get(item.get('Destination'))
            for item in mounts), 'COMMISSION_EXACT_MOUNTS_NO_UNDECLARED_WRITE')
    require(kernel.get('uid') == kernel.get('euid') == 1000
        and kernel.get('container_hostname') == container_id[:12]
        and kernel.get('source_zip_sha256') == source_zip_sha256
        and kernel.get('root_readonly') is True and kernel.get('no_new_privileges') == '1'
        and all(kernel.get(key) == '0000000000000000' for key in
            ('capabilities_effective', 'capabilities_permitted', 'capabilities_bounding')),
        'COMMISSION_KERNEL_SECURITY_AND_SOURCE')
    namespaces = kernel.get('namespaces', {})
    require(isinstance(namespaces, dict) and set(namespaces) == set(host_namespaces)
        and all(isinstance(namespaces[k], str)
            and re.fullmatch(k+r':\[[0-9]+\]', namespaces[k])
            and namespaces[k] != host_namespaces[k] for k in host_namespaces),
        'COMMISSION_KERNEL_NAMESPACE_ISOLATION')
    interfaces = kernel.get('interfaces')
    require(isinstance(interfaces, list) and all(isinstance(x, str) for x in interfaces)
        and 'lo' in interfaces and (interfaces == ['lo'] if profile.network == 'none'
            else any(name != 'lo' for name in interfaces)), 'COMMISSION_KERNEL_NETWORK_PROFILE')
    cgroup = kernel.get('cgroup', {})
    require(isinstance(cgroup, dict) and isinstance(cgroup.get('cpu.max'), str),
        'COMMISSION_ACTUAL_KERNEL_CGROUP_REQUIRED')
    cpu_max = cgroup.get('cpu.max', '').split()
    require(len(cpu_max) == 2 and all(re.fullmatch('[0-9]+', x) for x in cpu_max)
        and int(cpu_max[1]) > 0 and int(cpu_max[0]) == profile.cpu_count*int(cpu_max[1])
        and cgroup.get('memory.max') == str(profile.memory_bytes)
        and cgroup.get('memory.swap.max') == '0' and cgroup.get('pids.max') == '128'
        and type(cgroup.get('oom_kill')) is int and cgroup['oom_kill'] == 0,
        'COMMISSION_ACTUAL_KERNEL_RESOURCE_LIMITS')
    return dict(status='EXECUTION_EVIDENCE_CONTENT_CHECKED_NOT_COMMISSIONED',
        actual_collection_attested=False, data_accepted=False,
        live_canary_qualified=False, commissioned=False, permanent_updater=False)


def release_inputs(manifest, *, required_dataset_ids, pending_rows, pending_reservations,
                   paused_series, cycle, heartbeat):
    """Pure minute-window admission summary, NOT a worker/frontier update.

    ``cycle`` is the existing finite capture report; ``heartbeat`` is the
    existing finite-pilot ``operations.assess`` output, not a new heartbeat
    registry. Funding/borrow events and observed Nitro L5 are not dense minute
    grids and require their own existing scope-specific acceptance checks.
    Pending data/reservations require their original recovery path;
    no boolean in this summary drains, reassigns or discards them.
    """
    require(isinstance(required_dataset_ids, (list, tuple)) and required_dataset_ids
        and all(isinstance(x, str) and x for x in required_dataset_ids)
        and len(set(required_dataset_ids)) == len(required_dataset_ids),
        'COMMISSION_EXPLICIT_REQUIRED_DATASETS')
    require(all(type(x) is int and x >= 0 for x in
        (pending_rows, pending_reservations, paused_series)), 'COMMISSION_EXACT_PENDING_COUNTS')
    require(isinstance(cycle, dict) and isinstance(heartbeat, dict)
        and type(cycle.get('revisions')) is int and cycle['revisions'] >= 0,
        'COMMISSION_EXPLICIT_CYCLE_AND_HEARTBEAT')
    require(isinstance(manifest, dict), 'COMMISSION_CANONICAL_MANIFEST_DOCUMENT')
    declared = manifest.get('datasets', [])
    require(isinstance(declared, list)
        and all(isinstance(row, dict) and isinstance(row.get('dataset_id'), str)
            for row in declared), 'COMMISSION_VALID_MANIFEST_DATASET_LIST')
    ids = [row['dataset_id'] for row in declared]
    require(len(set(ids)) == len(ids), 'COMMISSION_NO_DUPLICATE_DATASET_IDS')
    issues = []
    if manifest.get('status') != 'pass':issues.append('CANONICAL_RELEASE_NOT_ACCEPTED')
    if set(required_dataset_ids)-set(ids):issues.append('REQUIRED_DATASET_UNPUBLISHED')
    if pending_rows:issues.append('PENDING_ROWS_REQUIRE_ORIGINAL_DRAIN')
    if pending_reservations:issues.append('PENDING_RESERVATIONS_REQUIRE_ORIGINAL_RECOVERY')
    if paused_series or cycle.get('revisions', 0):issues.append('SOURCE_REVISION_QUARANTINE')
    if (cycle.get('status') != 'COMPLETE_FINITE_WINDOW'
            or type(cycle.get('missing_buckets')) is not int or cycle['missing_buckets'] != 0):
        issues.append('CYCLE_GAP_EMPTY_OR_CAP_NOT_COMPLETE')
    if type(cycle.get('complete_through_ms')) is not int or cycle['complete_through_ms'] < 0:
        issues.append('NO_CERTIFIED_WINDOW_FRONTIER')
    if heartbeat.get('status') != 'PASS_FINITE_PILOT_HEARTBEAT':
        issues.append('HEARTBEAT_STALE_STOPPED_OR_BUDGET_BLOCKED')
    return dict(status='BLOCKED' if issues else 'SOURCE_GATES_READY_ACTUAL_COMMISSIONING_REQUIRED',
        issues=issues, commissioned=False, permanent_updater=False,
        frontier_advanced=False, publication_authorized=False, raw_deleted=0,
        process_liveness='REQUIRES_INDEPENDENT_EXACT_CONTAINER_INSPECT')
