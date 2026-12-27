"""Source-only A1 supervision design/verification; NOT a controller or grant.

No process launch, signals, socket creation, runtime writes or worker adoption.
The injected inspection connection is exercised with in-memory HTTP fixtures.
Production deployment still needs its own frozen authority/profile validation.
"""
import io
import json
import math
import re

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import a1_full as a1

MIB = 1024**2
BODY_CAP = 64*1024
HEADER_CAP = 8*1024
INSPECTION_RESERVE = BODY_CAP+HEADER_CAP+1024


def integer(value, *, positive=False):
    require(type(value) is int and value >= (1 if positive else 0),
        'A1_SUPERVISION_EXACT_NONNEGATIVE_INTEGER')
    return value


def finite(value):
    require(type(value) in (int, float) and math.isfinite(value) and value >= 0,
        'A1_SUPERVISION_FINITE_NONNEGATIVE_NUMBER')
    return value


def controller_accounting(completion):
    """Additive LOWER-BOUND correction; never rewrite/refund original receipts.

    A progress sample may omit the final worker tail before docker stop. That
    tail requires terminal cgroup/DB evidence; this is not a settled resume debit.
    """
    own = completion['controller']
    cpu = finite(own['process_tree_cpu_seconds'])
    reads = integer(own['process_io']['rchar'])
    charged_cpu = finite(completion['cpu_seconds_charged'])
    charged_read = integer(completion['read_bytes_charged'])
    extra_cpu = max(0, cpu-a1.CONTROLLER_CPU)
    extra_read = max(0, reads-a1.CONTROLLER_READ)
    return dict(status='LOWER_BOUND_ONLY_UNSETTLED_WORKER_TAIL',
        controller_read_bytes=reads, controller_read_cap_bytes=a1.CONTROLLER_READ,
        controller_read_overshoot_bytes=extra_read,
        controller_cpu_seconds=cpu, controller_cpu_cap_seconds=a1.CONTROLLER_CPU,
        cpu_seconds_charged_at_least=charged_cpu+extra_cpu,
        read_bytes_charged_at_least=charged_read+extra_read,
        controller_within_reserved_caps=cpu <= a1.CONTROLLER_CPU and reads <= a1.CONTROLLER_READ,
        original_total_within_caps_claim=completion['within_caps'],
        acceptance_pass=False, accounting_settled_for_resume=False,
        original_receipts_rewritten=False, prior_costs_refunded=False,
        remaining_quota_is_start_authority=False)


def read_plan(*, window_seconds, setup_bytes, finalization_bytes, probes):
    """Worst-case read arithmetic, not measured transport/guard qualification.

    Every probe bound must include its children, parsing, /proc and accounting
    reads, not just stdout or physical block I/O. Include an endpoint poll.
    An unbounded/missing probe must never be supplied as a zero-byte estimate.
    """
    window = integer(window_seconds, positive=True)
    setup = integer(setup_bytes)
    finalization = integer(finalization_bytes, positive=True)
    require(isinstance(probes, (list, tuple)) and 0 < len(probes) <= 16,
        'A1_SUPERVISION_FINITE_PROBE_LIST')
    total = setup+finalization
    rows = []
    names = set()
    for probe in probes:
        name = probe['name']
        require(isinstance(name, str) and re.fullmatch(r'[a-z_]{1,48}', name)
            and name not in names, 'A1_SUPERVISION_UNIQUE_PROBE_NAME')
        names.add(name)
        period = integer(probe['period_seconds'], positive=True)
        bound = integer(probe['read_bytes_per_call'], positive=True)
        count = (window+period-1)//period+1
        cost = count*bound
        total += cost
        rows.append(dict(name=name, calls=count, read_bytes_upper_bound=cost))
    return dict(status='READ_ARITHMETIC_FITS_NOT_RUNTIME_PROOF' if total <= a1.CONTROLLER_READ
        else 'STOP_CONTROLLER_READ_PLAN_EXCEEDS_CAP',
        read_bytes_upper_bound=total, controller_read_cap_bytes=a1.CONTROLLER_READ,
        window_seconds=window, probes=rows, execution_approved=False,
        guard_equivalence_verified=False, actual_transport_verified=False,
        quota_changed=False, restart_authorized=False)


class InspectionBudget:
    """Pre-reserve each bounded call; errors/short bodies never refund costs.

    This protocol bound is only one component of the process-tree rchar meter.
    It is NOT a substitute for startup/children/guard/telemetry accounting.
    """
    def __init__(self, cap):
        self.cap = integer(cap, positive=True)
        self.reserved = 0
        self.calls = 0
        self.observed_wire_bytes = 0

    def reserve(self):
        require(self.reserved+INSPECTION_RESERVE <= self.cap,
            'A1_SUPERVISION_INSPECTION_READ_BUDGET')
        self.reserved += INSPECTION_RESERVE
        self.calls += 1


class _WireReader(io.RawIOBase):
    def __init__(self, owner):
        super().__init__()
        self.owner = owner

    def readable(self): return True

    def readinto(self, target):
        owner = self.owner
        require(owner.armed and owner.read_bytes < owner.cap,
            'A1_SUPERVISION_WIRE_READ_CAP')
        raw = owner.socket.recv(min(len(target), owner.cap-owner.read_bytes))
        require(len(raw) <= min(len(target), owner.cap-owner.read_bytes),
            'A1_SUPERVISION_SOCKET_RECV_BOUND')
        owner.read_bytes += len(raw)
        target[:len(raw)] = raw
        return len(raw)


class WireBoundedSocket:
    """Wrap an ALREADY connected socket; never create/connect one here.

    HTTPResponse's normal parser handles chunk framing, but every recv is
    capped BEFORE parsing headers/chunks/trailers. Socket recv bytes must be
    explicitly charged: Linux process rchar can omit recv-based transport.
    Closing an HTTP response closes its file wrapper, not this shared socket.
    """
    def __init__(self, socket):
        self.socket = socket
        self.read_bytes = 0
        self.cap = 0
        self.armed = False

    def arm(self):
        require(not self.armed, 'A1_SUPERVISION_SINGLE_SERIAL_RESPONSE')
        self.read_bytes = 0
        self.cap = INSPECTION_RESERVE
        self.armed = True

    def makefile(self, mode):
        require(mode == 'rb' and self.armed, 'A1_SUPERVISION_READ_ONLY_WIRE_STREAM')
        return io.BufferedReader(_WireReader(self), buffer_size=4096)

    def sendall(self, raw):
        require(self.armed and len(raw) <= 1024, 'A1_SUPERVISION_BOUNDED_INSPECT_REQUEST')
        self.socket.sendall(raw)

    def close(self): self.socket.close()


def inspect_read_only(connection, *, container_id, budget):
    """Only GET the exact container. No socket/network is created here.

    No list/events/stats/exec/start/stop endpoints, arbitrary URLs or versions.
    Reusing an independently qualified resident connection avoids a Docker CLI
    process per poll. Full returned profile must still pass the EXISTING exact
    Docker+kernel verifier; this function proves neither health nor authority.
    """
    require(isinstance(container_id, str) and re.fullmatch(r'[0-9a-f]{64}', container_id),
        'A1_SUPERVISION_EXACT_CONTAINER_ID')
    wire = getattr(connection, 'sock', None)
    # In particular, do not let HTTPConnection auto-connect TCP/DNS when a
    # previous response closed its socket. Only an already wrapped connection.
    require(isinstance(wire, WireBoundedSocket), 'A1_SUPERVISION_PRECONNECTED_BOUNDED_SOCKET')
    budget.reserve()
    wire.arm()
    response = None
    try:
        connection.request('GET', '/containers/'+container_id+'/json',
            headers={'Accept': 'application/json', 'Accept-Encoding': 'identity'})
        response = connection.getresponse()
        headers = response.getheaders()
        require(sum(len(k.encode())+len(v.encode())+4 for k, v in headers) <= HEADER_CAP,
            'A1_SUPERVISION_INSPECT_HEADER_CAP')
        normalized = {}
        for key, value in headers:
            name = key.lower()
            require(name not in normalized, 'A1_SUPERVISION_DUPLICATE_HTTP_HEADER')
            normalized[name] = value
        require(response.status == 200 and normalized.get('content-encoding', 'identity') == 'identity'
            and normalized.get('content-type', '').split(';')[0].strip() == 'application/json',
            'A1_SUPERVISION_INSPECT_HTTP_PROFILE')
        length = normalized.get('content-length')
        transfer = normalized.get('transfer-encoding')
        # Decoded-body size alone does not bound chunk framing on the wire.
        # Only the bounded recv wrapper admits chunked HTTP from real Docker.
        require((transfer is None and isinstance(length, str)
            and re.fullmatch(r'[0-9]{1,8}', length) and int(length) <= BODY_CAP)
            or (length is None and transfer == 'chunked' and isinstance(wire, WireBoundedSocket)),
            'A1_SUPERVISION_BOUNDED_HTTP_FRAMING')
        raw = response.read(BODY_CAP+1)
        require(len(raw) <= BODY_CAP and (length is None or len(raw) == int(length)),
            'A1_SUPERVISION_INSPECT_BODY_CAP')
        def pairs(entries):
            result = {}
            for key, value in entries:
                require(key not in result, 'A1_SUPERVISION_DUPLICATE_JSON_KEY')
                result[key] = value
            return result
        def constant(_):
            require(False, 'A1_SUPERVISION_NONFINITE_JSON')
        actual = json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)
        require(isinstance(actual, dict) and actual.get('Id') == container_id,
            'A1_SUPERVISION_INSPECT_ID_MISMATCH')
        return actual
    except Exception:
        # A malformed/unread response must not contaminate a reused connection.
        connection.close()
        raise
    finally:
        try:
            if response is not None: response.close()
        finally:
            budget.observed_wire_bytes += wire.read_bytes
            wire.armed = False


def handoff_state(*, actual, completion):
    """Classification only. A stopped worker can never be adopted as live."""
    state = actual['State']
    require(type(state['Running']) is bool and type(state['ExitCode']) is int
        and type(state['OOMKilled']) is bool and type(actual['RestartCount']) is int,
        'A1_SUPERVISION_ACTUAL_LIFECYCLE')
    require(isinstance(actual.get('Id'), str) and re.fullmatch(r'[0-9a-f]{64}', actual['Id']),
        'A1_SUPERVISION_EXACT_CONTAINER_ID')
    require(actual['Id'] in completion['container_ids'], 'A1_SUPERVISION_COMPLETION_CONTAINER_BINDING')
    stopped = not state['Running']
    return dict(status='STOPPED_WORKER_NOT_ADOPTABLE' if stopped
        else 'LIVE_WORKER_REQUIRES_SEPARATE_ATTESTED_HANDOFF',
        exit_code=state['ExitCode'] if stopped else None, oom_killed=state['OOMKilled'],
        restart_count=actual['RestartCount'], retained_inputs_accepted_as_checkpoint=False,
        partial_database_accepted_as_checkpoint=False, controller_replacement_authorized=False,
        worker_restart_authorized=False, publication_authorized=False,
        quota_changed=False, data_deletion_authorized=False)
