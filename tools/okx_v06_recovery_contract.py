"""One owner-approved third V06 start, not a renewable retry authority."""
import math

from collectors.okx.venue_bars import require
from tools import okx_v06_contract as c

APPROVAL = 'PRIMUS_HMD_OKX_V06_R_20261114_APPROVED'
PROPOSAL_COMMIT = '2653db788d7eca7ae300e0795090cc0f8872c626'
PROPOSAL_SHA = '4395f5aa54ea0ecf0bfa51938cacf9cf521e13ffaf0e2d9098cd33e9086ece1d'
PREDECESSOR_REG = '582619169d8bf30e32eacf2ad26d2f2b2d4d6654317e505045ea96ecd62e4e49'
PREDECESSOR_RESULT = '802e92f9ffdee60f3d4bbe3374c6a740774178d1811e291377b610a359144ef3'
PREDECESSOR_BUDGET = '3368b0df6a11241dd4dbfa179127b89c9caf1ad2f2ea59cdf07ac656cea78638'
POLICY = 'hmd-v06-exact-id-source-unavailable-v1'


def carry_costs(reg, result, *, now):
    require(reg['caps'] == c.CAPS and reg['capture_start_number'] == 2
        and reg['max_capture_starts'] == 2 and reg['started_epoch'] == c.STARTED
        and reg['deadline_epoch'] == c.DEADLINE and now < c.DEADLINE-120,
        'V06_R_ONLY_EXACT_STOPPED_SECOND_START')
    require(result['failure'] == dict(type='QualificationError',
        code='V06_TRANSPORT_STOP_V06_SOURCE_ERROR_RETRIES_EXHAUSTED')
        and result['status'] == 'V06_STOPPED_RETAIN_ALL_NOT_RELEASED'
        and result['capture_start_number'] == 2
        and all(result[k] == reg[k] for k in ('source_zip_sha256', 'plan_sha256',
            'authority_sha256', 'deadline_epoch'))
        and result['canonical_writes'] == result['raw_deleted'] == 0
        and result['consumer_released'] is False, 'V06_R_EXACT_RETAINED_FAILURE')
    budget = result['budget']
    require(budget['pending'] is None and budget['delivery'] is None
        and budget['reserved_bytes'] == 0 and budget['attempts'] == 3950
        and budget['response_bytes'] == 101202338
        and budget['authority_sha256'] == reg['authority_sha256'],
        'V06_R_SETTLED_ACCOUNTING_NEVER_RESET')
    observed = result['final_observed_resources']
    cpu = max(observed['kernel_cpu_seconds'], observed['process_cpu_seconds'])
    reads = observed['process_io']['rchar']
    require(math.isfinite(cpu) and 0 <= cpu < 50000 and type(reads) is int
        and reads >= 0, 'V06_R_ACTUAL_PRIOR_COSTS_REQUIRED')
    return dict(capture_start_number=3, max_capture_starts=3,
        prior_attempt_cpu_debit=reg['prior_attempt_cpu_debit']+math.ceil(cpu),
        prior_attempt_read_debit=reg['prior_attempt_read_debit']+reads,
        prep_cpu_debit=reg['prep_cpu_debit']+180,
        prep_read_debit=reg['prep_read_debit']+2*c.GIB,
        retry_of_source_zip_sha256=reg['source_zip_sha256'],
        settled_recovery_policy=POLICY, approved_recovery_proposal_sha256=PROPOSAL_SHA,
        predecessor_registration_sha256=PREDECESSOR_REG,
        predecessor_result_sha256=PREDECESSOR_RESULT,
        retained_transport_budget_sha256=PREDECESSOR_BUDGET)


def validate_grant(reg):
    require(reg.get('capture_start_number') == reg.get('max_capture_starts') == 3
        and reg.get('settled_recovery_policy') == POLICY
        and reg.get('approved_recovery_proposal_sha256') == PROPOSAL_SHA
        and reg.get('predecessor_registration_sha256') == PREDECESSOR_REG
        and reg.get('predecessor_result_sha256') == PREDECESSOR_RESULT
        and reg.get('retained_transport_budget_sha256') == PREDECESSOR_BUDGET
        and reg.get('started_epoch') == c.STARTED and reg.get('deadline_epoch') == c.DEADLINE
        and reg.get('prep_cpu_debit', 0) >= 840
        and reg.get('prior_attempt_cpu_debit', 0) >= 301
        and reg.get('prep_read_debit', 0) >= 320*c.MIB+2*c.GIB
        and reg.get('prior_attempt_read_debit', 0) >= 1543834685,
        'V06_R_DISTINCT_APPROVED_GRANT_AND_CUMULATIVE_COSTS_REQUIRED')
