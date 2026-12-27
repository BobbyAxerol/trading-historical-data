"""Pure ONE-clock N03 authority derived from full settled N02 evidence.

No runtime admission, writes, cgroup changes, build, ACL or CAS. The caller
must separately verify actual Docker terminal/cgroup/host/normal-slot state.
"""
import hashlib
import math

from collectors.okx.catalog import strict_json
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import authority as a
from tools.okx_overnight.n03_projection import a1_projection

MIB=1024**2
PREFIX='crypto/okx/nonbook_history/version=v1/snapshot=20261113Nv1'


def digest(raw):return hashlib.sha256(raw).hexdigest()


def phase_activation(activation,*,completion_bytes,result_bytes,candidate_bytes,registration_bytes,
                     now,cpu_debit,read_debit,metadata_debit):
    a.validate_activation(activation,now=now)
    require(type(completion_bytes) is bytes and 0<len(completion_bytes)<=4*MIB,
        'N03_BOUNDED_COMPLETION_BYTES')
    completion=strict_json(completion_bytes);reg=strict_json(registration_bytes)
    require(completion_bytes==encoded(completion),'N03_EXACT_EXCLUSIVE_COMPLETION_ENCODING')
    a1_projection(completion=completion,result_bytes=result_bytes,candidate_bytes=candidate_bytes,
        registration_bytes=registration_bytes,qualification_path=PREFIX+'/qualification.json')
    require(activation['activation_epoch']<=reg['phase_started_epoch']
        <=completion['terminal']['finished_epoch']<=now,'N03_SETTLED_PREDECESSOR_NOT_FUTURE')
    require(all(type(v) is int and v>=0 for v in (cpu_debit,read_debit,metadata_debit))
        and cpu_debit<1740 and read_debit<128*a.GIB and metadata_debit<504*MIB,
        'N03_SEPARATE_INITIAL_DEBITS')
    return dict(schema='hmd-okx-packet-n03-one-clock-v1',phase='N03',
        status='OWNER_APPROVED_CONDITIONAL_N03_ACTIVE',owner_activation_sha256=digest(encoded(activation)),
        proposal_sha256=a.PACKET_SHA,phase_started_epoch=now,deadline_epoch=min(now+1800,a.DEADLINE),
        caps=a.CAPS['N03'],initial_cpu_seconds_debit=cpu_debit,initial_read_bytes_debit=read_debit,
        initial_metadata_output_bytes_debit=metadata_debit,
        n02=dict(attempt=reg['attempt'],completion_sha256=digest(completion_bytes),result_sha256=digest(result_bytes),
            candidate_sha256=digest(candidate_bytes),registration_sha256=digest(registration_bytes),
            candidate_relative=completion['candidate_relative'],manifest_sha256=completion['manifest_sha256']),
        max_worker_starts=2,consumer_released=False,raw_deleted=0,network_requests=0,prior_budgets_reset=False)


def validate_phase(document,activation,*,completion_bytes,result_bytes,candidate_bytes,registration_bytes,now):
    expected=phase_activation(activation,completion_bytes=completion_bytes,result_bytes=result_bytes,
        candidate_bytes=candidate_bytes,registration_bytes=registration_bytes,now=document['phase_started_epoch'],
        cpu_debit=document['initial_cpu_seconds_debit'],read_debit=document['initial_read_bytes_debit'],
        metadata_debit=document['initial_metadata_output_bytes_debit'])
    require(document==expected and type(now) in (int,float) and math.isfinite(now)
        and document['phase_started_epoch']<=now<document['deadline_epoch']-60,'N03_NO_CLOCK_PIN_OR_CAP_RENEWAL')
    return document['deadline_epoch']


def validate_registration(reg,phase,*,phase_sha256,now):
    require(reg['phase']=='N03' and reg['attempt'] in {'a1','a2'} and reg['caps']==a.CAPS['N03']
        and reg['phase_activation_sha256']==phase_sha256==digest(encoded(phase))
        and reg['phase_started_epoch']==phase['phase_started_epoch'] and reg['deadline_epoch']==phase['deadline_epoch']
        and reg['n02']==phase['n02'] and phase['phase_started_epoch']<=now<phase['deadline_epoch']-60,
        'N03_REGISTRATION_SAME_PHASE_AND_SETTLED_INPUTS')
    require(all(type(reg[key]) is int and reg[key]>=phase[origin] for key,origin in
        (('cpu_seconds_debit','initial_cpu_seconds_debit'),('read_bytes_debit','initial_read_bytes_debit'),
         ('metadata_output_bytes_debit','initial_metadata_output_bytes_debit')))
        and reg['cpu_seconds_debit']<1740 and reg['read_bytes_debit']<128*a.GIB
        and reg['metadata_output_bytes_debit']<504*MIB and reg['consumer_released'] is False
        and reg['network_requests']==reg['raw_deleted']==0 and reg['prior_budgets_reset'] is False,
        'N03_NO_PRIOR_COST_OR_SCOPE_RESET')
    if reg['attempt']=='a1':require(reg['prior_attempts']==[],'N03_INITIAL_START_NOT_RETRY')
    else:
        require(len(reg['prior_attempts'])==1 and reg['prior_attempts'][0]['attempt']=='a1'
            and reg['prior_attempts'][0]['terminal_verified'] is True
            and reg['prior_attempts'][0]['accounting_complete'] is True
            and reg['prior_attempts'][0]['technical_allowlist_reviewed'] is True
            and reg['prior_attempts'][0]['manifest_changed'] is False,
            'N03_ONLY_SETTLED_PREPUBLICATION_TECHNICAL_RETRY')
    return phase['deadline_epoch']
