"""Pure FUTURE terminal settlement bounds; never a refund or admission.

The caller owns authenticated acquisition/durability of every supplied fact.
This helper opens no file/socket/DB and cannot turn a sampled rchar, latest
progress file, callback, desired profile or caller's ``started=False`` into
terminal proof. Missing/unsafe proof charges the FULL component reservation.

``component(name, facts)`` accepts WORKER/PUBLICATION/CONTROL. Started facts
carry exact start/terminal Docker inspections (WORKER) or normalized systemd
observations (other components), bound to a complete no-stop action receipt.
CPU reductions require either terminal, empty, ALL-CHILDREN cgroup evidence,
or SAME-BOOT monotonic bounds taken before launch and after verified terminal,
with the actual immutable CPU quota. Both add two quota periods plus1 CPU-s.
Started read/output remain FULL; sampled measurements NEVER reduce them.

NOT_STARTED requires a durable CLOSED lifecycle/namespace absence receipt,
not merely missing files. The caller must verify this receipt before calling.
Returned evidence hashes are references, not independent authenticity claims.
All historical settled rows and UNKNOWN charges are outside this API.
"""
import hashlib
import json
import re
from datetime import datetime

from tools.okx_overnight.f_finish_budget import costs

GIB = 1024**3
RESERVATIONS = dict(
    WORKER=costs(cpu_millis=50000000,read_bytes=700*GIB,output_bytes=48*GIB),
    PUBLICATION=costs(cpu_millis=6000000,read_bytes=32*GIB,output_bytes=4*GIB),
    CONTROL=costs(cpu_millis=2500000,read_bytes=28*GIB,output_bytes=16*1024**2))
QUOTAS = dict(WORKER=(200000,100000),PUBLICATION=(100000,100000),CONTROL=(25000,100000))
SCOPE = 'COMPONENT_ALL_CHILDREN'
EXIT_CPU_MARGIN_MILLIS = 1000


class ProofError(ValueError):
    pass


def _need(value,reason):
    if not value:raise ProofError(reason)


def _integer(value,*,positive=False):
    _need(type(value) is int and (value>0 if positive else value>=0) and value<=2**63-1,
        'INVALID_INTEGER_EVIDENCE')
    return value


def _hash(value):
    _need(type(value) is str and re.fullmatch('[a-f0-9]{64}',value) is not None,
        'INVALID_EVIDENCE_SHA256')
    return value


def digest(value):
    """Canonical hash used to bind supplied terminal/profile receipts."""
    raw=json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
    _need(len(raw)<=256*1024,'BOUNDED_COMPONENT_EVIDENCE_REQUIRED')
    return hashlib.sha256(raw).hexdigest()


def _ceil(number,denominator):
    return (number+denominator-1)//denominator


def _stamp(value):
    _need(type(value) is str and re.fullmatch(
        r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z',value)
        is not None,'EXACT_DOCKER_TIMESTAMP_REQUIRED')
    # Python3.10 accepts six fractional places, while Docker emits nine.
    # Parse the integral second then compare the exact remaining nanoseconds.
    second=int(datetime.fromisoformat(value[:19]+'+00:00').timestamp())
    fraction=value[20:-1] if value[19:20]=='.' else ''
    return second*1000000000+int(fraction.ljust(9,'0') or '0')


def _docker_identity(value):
    _need(type(value) is dict,'ACTUAL_DOCKER_INSPECTION_REQUIRED')
    identity={key:value[key] for key in ('Id','Name','Image','Config','HostConfig','Mounts','RestartCount')}
    _hash(identity['Id'])
    _need(type(identity['Image']) is str and identity['Image'].startswith('sha256:'),
        'EXACT_IMAGE_ID_REQUIRED')
    _hash(identity['Image'][7:])
    mounts=identity['Mounts']
    _need(type(mounts) is list and len(mounts)<=64
        and all(type(item) is dict and type(item.get('Destination')) is str for item in mounts)
        and len({item['Destination'] for item in mounts})==len(mounts),'EXACT_IMMUTABLE_MOUNTS_REQUIRED')
    identity['Mounts']=sorted(mounts,key=lambda item:item['Destination'])
    _need(type(identity['RestartCount']) is int and identity['RestartCount']==0,'RESTART_FORBIDS_REDUCTION')
    return identity


def _terminal(name,facts):
    """Verify supplied identity/normal terminal, not the remote runtime itself."""
    expected,actual=facts['start'],facts['terminal']
    if name=='WORKER':
        _need(facts['kind']=='DOCKER','WORKER_DOCKER_TERMINAL_REQUIRED')
        identity=_docker_identity(expected)
        _need(identity==_docker_identity(actual),'IMMUTABLE_DOCKER_IDENTITY_DRIFT')
        state=actual['State'];initial=expected['State']
        _need(state.get('Status')=='exited' and state.get('Running') is False
            and type(state.get('Pid')) is int and state['Pid']==0
            and all(state.get(key) is False for key in ('OOMKilled','Dead','Paused','Restarting'))
            and not state.get('Error'),'UNSAFE_OR_UNKNOWN_DOCKER_TERMINAL')
        code=state.get('ExitCode')
        _need(type(code) is int and 0<=code<126,'SIGNAL_OR_EXEC_FAILURE_FORBIDS_REDUCTION')
        _need(type(state.get('StartedAt')) is str and state['StartedAt']==initial.get('StartedAt')
            and type(state.get('FinishedAt')) is str and not state['FinishedAt'].startswith('0001-'),
            'EXACT_STARTED_AND_FINISHED_IDENTITY_REQUIRED')
        _need(_stamp(state['FinishedAt'])>=_stamp(state['StartedAt']),'BACKDATED_DOCKER_TERMINAL')
        _need(identity['HostConfig'].get('NanoCpus')==2000000000,'ACTUAL_IMMUTABLE_WORKER_QUOTA_REQUIRED')
        component_identity=identity['Id']
    else:
        _need(facts['kind']=='SYSTEMD','ACTUAL_SYSTEMD_TERMINAL_REQUIRED')
        keys=('Id','InvocationID','ControlGroup','CPUQuotaPerSecUSec','MemoryMax','MemorySwapMax','TasksMax')
        identity={key:expected[key] for key in keys}
        _need(identity=={key:actual[key] for key in keys},'IMMUTABLE_SYSTEMD_IDENTITY_DRIFT')
        _need(type(identity['Id']) is str and identity['Id'].startswith('primus-hmd-okx-')
            and identity['Id'].endswith('.service') and len(identity['Id'])<=160
            and re.fullmatch('[a-f0-9]{32}',identity['InvocationID']) is not None
            and type(identity['ControlGroup']) is str and identity['ControlGroup'].startswith('/'),
            'EXACT_SYSTEMD_INVOCATION_REQUIRED')
        _need(type(actual.get('MainPID')) is int and actual['MainPID']==0
            and (actual.get('ActiveState'),actual.get('SubState')) in {('inactive','dead'),('failed','failed')}
            and actual.get('Result') in {'success','exit-code'}
            and type(actual.get('ExecMainCode')) is int and actual['ExecMainCode']==1
            and type(actual.get('ExecMainStatus')) is int and 0<=actual['ExecMainStatus']<126,
            'UNSAFE_OR_UNKNOWN_SYSTEMD_TERMINAL')
        quota,period=QUOTAS[name]
        _need(type(identity['CPUQuotaPerSecUSec']) is int
            and identity['CPUQuotaPerSecUSec']*period==quota*1000000,
            'ACTUAL_IMMUTABLE_COMPONENT_QUOTA_REQUIRED')
        component_identity=identity['Id']+':'+identity['InvocationID']
    terminal_sha=digest(actual);identity_sha=digest(identity)
    action=facts['actions']
    _need(action['scope']==SCOPE and action['component']==name
        and action['identity']==component_identity
        and action['reservation_token']==_hash(facts['reservation_token'])
        and action['source_sha256']==_hash(facts['source_sha256'])
        and action['terminal_sha256']==terminal_sha
        and action.get('lifecycle_complete') is True
        and type(action.get('stop_signals')) is type(action.get('kill_requests')) is int
        and action['stop_signals']==action['kill_requests']==0
        and type(action.get('quota_updates')) is int and action['quota_updates']==0
        and action.get('reboot_observed') is False,'COMPLETE_NO_STOP_KILL_REBOOT_RECEIPT_REQUIRED')
    _hash(action['receipt_sha256'])
    return terminal_sha,identity_sha,digest(action)


def _cpu(name,facts,terminal_sha,identity_sha):
    quota,period=QUOTAS[name]
    proof=facts['cpu']
    _need(proof['scope']==SCOPE and proof['terminal_sha256']==terminal_sha
        and proof['identity_sha256']==identity_sha,'CPU_SCOPE_AND_TERMINAL_BINDING_REQUIRED')
    _hash(proof['receipt_sha256'])
    margin=_ceil(2*quota,1000)+EXIT_CPU_MARGIN_MILLIS
    if proof['kind']=='FINAL_CGROUP':
        _need(type(proof.get('populated')) is int and proof['populated']==0
            and proof.get('terminal_read') is True,'COMPLETE_EMPTY_TERMINAL_CGROUP_REQUIRED')
        baseline=_integer(proof['baseline_usage_usec']);usage=_integer(proof['usage_usec'])
        _need(usage>=baseline,'BACKDATED_COMPONENT_CPU_COUNTER')
        # Never subtract an alleged old baseline: the entire dedicated scope
        # counter is conservative, including setup/exit children. A baseline
        # is ordering evidence only, NOT a historical-cost refund.
        return _ceil(usage,1000)+margin,'FINAL_CGROUP_PLUS_EXIT_MARGIN',True
    _need(proof['kind']=='SAME_BOOT_MONOTONIC_LIFETIME','UNKNOWN_CPU_PROOF')
    _need(proof.get('start_event')=='BEFORE_COMPONENT_LAUNCH_INTENT'
        and proof.get('end_event')=='AFTER_VERIFIED_COMPONENT_TERMINAL'
        and type(proof.get('boot_id')) is str
        and re.fullmatch('[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}',proof['boot_id']) is not None
        and proof.get('terminal_boot_id')==proof['boot_id'],
        'ACTUAL_SAME_BOOT_WHOLE_LIFETIME_REQUIRED')
    _hash(proof['launch_receipt_sha256'])
    start=_integer(proof['before_launch_monotonic_ns']);end=_integer(proof['after_terminal_monotonic_ns'])
    _need(end>start,'POSITIVE_MONOTONIC_LIFETIME_REQUIRED')
    if name=='WORKER' and proof.get('quota_evidence')=='START_KERNEL_AND_IMMUTABLE_DOCKER_NANOCPUS':
        # The terminal cgroup may already be gone. Do not manufacture a
        # terminal cpu.max read: use the real startup kernel receipt, matching
        # start/final Docker NanoCpus, and COMPLETE no-quota-update history.
        kernel=proof['start_kernel']
        _need(kernel.get('source_zip_sha256')==facts['source_sha256']
            and kernel.get('container_hostname')==facts['terminal']['Id'][:12]
            and kernel.get('cgroup',{}).get('cpu.max')==f'{quota} {period}'
            and type(kernel['cgroup'].get('oom_kill')) is int and kernel['cgroup']['oom_kill']==0,
            'ACTUAL_SOURCE_BOUND_STARTUP_KERNEL_QUOTA_REQUIRED')
    else:
        _need(proof.get('cpu_max_start')==proof.get('cpu_max_terminal')==f'{quota} {period}',
            'ACTUAL_UNCHANGED_CFS_QUOTA_REQUIRED')
    return _ceil((end-start)*quota,period*1000000)+margin,'WHOLE_LIFETIME_QUOTA_PLUS_TWO_PERIODS_AND_EXIT_MARGIN',False


def _absent(name,facts):
    _need(not set(facts)-{'kind','reservation_token','source_sha256','absence','observed_lower_bounds'},
        'CONTRADICTORY_START_OR_TERMINAL_IN_ABSENCE_PROOF')
    value=facts['absence']
    _need(value['scope']=='CLOSED_LIFECYCLE_NO_INTENT_NO_START'
        and value['component']==name and value['reservation_token']==_hash(facts['reservation_token'])
        and value['source_sha256']==_hash(facts['source_sha256'])
        and value.get('scope_closed') is True
        and type(value.get('launch_intents')) is type(value.get('starts')) is type(value.get('children')) is int
        and value['launch_intents']==value['starts']==value['children']==0,
        'DURABLE_CLOSED_SCOPE_ABSENCE_REQUIRED')
    for key in ('closed_receipt_sha256','namespace_identity_sha256','inventory_receipt_sha256'):_hash(value[key])
    return digest(value)


def component(name,facts=None):
    """Conservative upper debit for one FUTURE reserved component.

    Invalid/incomplete proof retains FULL reservation with a reason. Proven
    terminal cgroup overruns are NOT clamped. A lifetime bound beyond the cap
    does not claim actual overrun: that component remains FULL/unknown.
    Optional observed_lower_bounds can ONLY increase charges, never reduce.
    """
    if name not in RESERVATIONS:raise ValueError('UNKNOWN_COMPONENT')
    reserved=dict(RESERVATIONS[name]);debit=dict(reserved);reasons=[];evidence={};basis='FULL_UNKNOWN'
    exact_terminal_cpu=False;bound=None
    try:
        _need(type(facts) is dict,'NO_TERMINAL_PROOF')
        if facts.get('kind')=='NOT_STARTED':
            evidence['closed_absence_sha256']=_absent(name,facts)
            debit=costs();basis='PROVED_CLOSED_NOT_STARTED'
        else:
            terminal_sha,identity_sha,actions_sha=_terminal(name,facts)
            evidence.update(terminal_sha256=terminal_sha,identity_sha256=identity_sha,actions_sha256=actions_sha)
            bound,basis,exact_terminal_cpu=_cpu(name,facts,terminal_sha,identity_sha)
            evidence['cpu_sha256']=digest(facts['cpu'])
            if bound<=reserved['cpu_millis'] or exact_terminal_cpu:debit['cpu_millis']=bound
            else:
                basis='FULL_CPU_UPPER_EXCEEDS_RESERVATION';reasons.append('LIFETIME_BOUND_NOT_BELOW_RESERVATION')
            reasons.append('STARTED_READ_OUTPUT_UNKNOWN_FULL_RESERVED')
    except (ProofError,KeyError,TypeError,ValueError,OverflowError) as exc:
        reasons.append(str(exc)[:160]);basis='FULL_UNKNOWN';debit=dict(reserved)
    lower=facts.get('observed_lower_bounds') if type(facts) is dict else None
    if lower is not None:
        try:
            _need(type(lower) is dict and not set(lower)-{'cpu_millis','read_bytes','output_bytes'},
                'KNOWN_LOWER_BOUND_FIELDS_ONLY')
            checked={key:_integer(value) for key,value in lower.items()}
            if basis=='PROVED_CLOSED_NOT_STARTED' and any(checked.values()):
                debit=dict(reserved);basis='FULL_CONTRADICTORY_ABSENCE'
                reasons.append('POSITIVE_USAGE_CONTRADICTS_NO_START')
            for key,value in checked.items():debit[key]=max(debit[key],value)
        except (ProofError,TypeError,ValueError) as exc:
            reasons.append('INVALID_LOWER_BOUNDS:'+str(exc)[:120])
            if basis=='PROVED_CLOSED_NOT_STARTED':debit=dict(reserved);basis='FULL_UNKNOWN'
    overrun=any(debit[key]>reserved[key] for key in reserved)
    return dict(component=name,reserved=reserved,debit=costs(**debit),basis=basis,reasons=reasons,
        evidence=evidence,cpu_upper_millis=bound,terminal_cgroup_cpu=exact_terminal_cpu,
        accounting_overrun=overrun,authority=False,historical_rows_untouched=True)


def settlement(*,worker=None,publication=None,control=None):
    """Sum three independent future component bounds; NO ledger write/refund."""
    components=[component(name,value) for name,value in
        (('WORKER',worker),('PUBLICATION',publication),('CONTROL',control))]
    total=costs()
    for item in components:
        for key in total:total[key]+=item['debit'][key]
    return dict(schema='HMD_F2M_FUTURE_TERMINAL_SETTLEMENT_BOUNDS_V1',components=components,
        debit=costs(**total),accounting_overrun=any(item['accounting_overrun'] for item in components),
        old_charges_refunded=False,unknown_components_charged_fully=True,
        actual_runtime_authenticated=False,worker_or_publication_authority=False)


def worker_lifetime_facts(*,start,terminal,reservation_token,source_sha256,start_kernel,
        before_launch_monotonic_ns,after_terminal_monotonic_ns,boot_id,terminal_boot_id,
        launch_receipt_sha256,actions_receipt_sha256,lifetime_receipt_sha256,
        lifecycle_complete,forced_stop,reboot_observed,quota_updates):
    """Keyword constructor; caller supplies authenticated durable observations.

    The start kernel is an ACTUAL kernel receipt, not a desired configuration.
    Actions/lifetime hashes must reference durable complete receipts. This
    constructor performs no IO and does not independently authenticate them.
    Pass its result to ``component`` or ``settlement``. Missing proof should
    be represented by None at settlement, which conservatively charges FULL.
    """
    pin=digest(terminal);identity=digest(_docker_identity(start))
    actions=dict(scope=SCOPE,component='WORKER',identity=start['Id'],reservation_token=reservation_token,
        source_sha256=source_sha256,terminal_sha256=pin,lifecycle_complete=lifecycle_complete,
        stop_signals=1 if forced_stop is True else 0 if forced_stop is False else None,
        kill_requests=0,quota_updates=quota_updates,reboot_observed=reboot_observed,
        receipt_sha256=actions_receipt_sha256)
    proof=dict(kind='SAME_BOOT_MONOTONIC_LIFETIME',scope=SCOPE,terminal_sha256=pin,identity_sha256=identity,
        receipt_sha256=lifetime_receipt_sha256,launch_receipt_sha256=launch_receipt_sha256,
        start_event='BEFORE_COMPONENT_LAUNCH_INTENT',end_event='AFTER_VERIFIED_COMPONENT_TERMINAL',
        boot_id=boot_id,terminal_boot_id=terminal_boot_id,
        before_launch_monotonic_ns=before_launch_monotonic_ns,after_terminal_monotonic_ns=after_terminal_monotonic_ns,
        quota_evidence='START_KERNEL_AND_IMMUTABLE_DOCKER_NANOCPUS',start_kernel=start_kernel)
    return dict(kind='DOCKER',start=start,terminal=terminal,reservation_token=reservation_token,
        source_sha256=source_sha256,actions=actions,cpu=proof)
