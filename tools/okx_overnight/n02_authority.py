"""Pure conditional A1 authority; no runtime writes, launcher or data grant.

The controller must persist the derived phase activation ONCE with exclusive
creation. Every generation links that same hash/clock, never a renewed3hours.
"""
import hashlib
import math

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import authority as a


def digest(value):return hashlib.sha256(encoded(value)).hexdigest()


def phase_activation(activation,readiness,*,now,cpu_debit,read_debit,metadata_debit):
    a.validate_activation(activation,now=now)
    require(readiness['status']=='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE'
        and readiness['files']==248 and readiness['consumer_released'] is False
        and readiness['observed']['status']=='N01_CLEAN_EXIT_VERIFY248_NEXT'
        and readiness['observed']['finished_epoch']<=now,'N02_ACTUAL_SETTLED_PREDECESSOR')
    require(all(type(v) is int and v>=0 for v in (cpu_debit,read_debit,metadata_debit))
        and cpu_debit<14940 and read_debit<256*a.GIB
        and metadata_debit<256*1024**2,'N02_INITIAL_DEBITS_WITHIN_SEPARATE_CAPS')
    for name in ('result_sha256','checkpoint_sha256'):
        pin=readiness[name]
        require(isinstance(pin,str) and len(pin)==64 and all(c in '0123456789abcdef' for c in pin),
            'N02_BOUND_FINAL_PIN')
    return dict(schema='hmd-okx-packet-n02-one-clock-v1',phase='N02',
        status='OWNER_APPROVED_CONDITIONAL_N02_ACTIVE',owner_activation_sha256=digest(activation),
        proposal_sha256=a.PACKET_SHA,predecessor_readiness_sha256=digest(readiness),
        phase_started_epoch=now,deadline_epoch=min(now+10800,a.DEADLINE),caps=a.CAPS['N02'],
        initial_cpu_seconds_debit=cpu_debit,initial_read_bytes_debit=read_debit,
        initial_metadata_output_bytes_debit=metadata_debit,max_worker_starts=2,
        raw_deleted=0,network_requests=0,consumer_released=False,prior_budgets_reset=False)


def validate_phase(document,activation,readiness,*,now):
    expected=phase_activation(activation,readiness,now=document['phase_started_epoch'],
        cpu_debit=document['initial_cpu_seconds_debit'],read_debit=document['initial_read_bytes_debit'],
        metadata_debit=document['initial_metadata_output_bytes_debit'])
    require(document==expected and type(now) in (int,float) and math.isfinite(now)
        and document['phase_started_epoch']<=now<document['deadline_epoch']-60,
        'N02_FIXED_PHASE_CLOCK_CAPS_AND_DEBITS')
    return document['deadline_epoch']


def validate_registration(registration,phase,activation,readiness,*,now):
    validate_phase(phase,activation,readiness,now=now)
    require(registration['phase']=='N02' and registration['caps']==phase['caps']
        and registration['attempt'] in {'a1','a2'}
        and registration['phase_activation_sha256']==digest(phase)
        and registration['phase_started_epoch']==phase['phase_started_epoch']
        and registration['deadline_epoch']==phase['deadline_epoch']
        and registration['readiness']==readiness,'N02_REGISTRATION_SAME_ACTIVATION')
    require(all(type(registration[key]) is int and registration[key]>=phase[origin] for key,origin in
        (('cpu_seconds_debit','initial_cpu_seconds_debit'),('read_bytes_debit','initial_read_bytes_debit'),
         ('metadata_output_bytes_debit','initial_metadata_output_bytes_debit')))
        and registration['cpu_seconds_debit']<14940 and registration['read_bytes_debit']<256*a.GIB
        and registration['metadata_output_bytes_debit']<256*1024**2,'N02_NO_DEBIT_RESET_OR_CAP_OVERFLOW')
    if registration['attempt']=='a1':
        require(registration.get('prior_attempts')==[],'N02_INITIAL_GENERATION_NO_DISGUISED_RETRY')
    else:
        require(len(registration.get('prior_attempts',[]))==1
            and registration['prior_attempts'][0]['attempt']=='a1'
            and registration['prior_attempts'][0]['terminal_verified'] is True
            and registration['prior_attempts'][0]['technical_allowlist_reviewed'] is True,
            'N02_RETRY_REQUIRES_SETTLED_ALLOWLISTED_PREDECESSOR')
    return phase['deadline_epoch']
