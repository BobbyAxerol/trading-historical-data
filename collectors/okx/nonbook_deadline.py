"""Exact owner-approved T1 time amendments; never quota/retry renewals."""
import hashlib
import math

from .catalog import QualificationError
from .history_ingest import encoded

# Approved in this session after the original test-slot wait expired. Keep
# registration.json and the download journal's ORIGINAL binding untouched.
APPROVED_AMENDMENT = dict(
    schema='t1-r1-deadline-amendment-v1',
    status='OWNER_APPROVED_DEADLINE_ONLY_1600_VN_20261112',
    original_registration_sha256='763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf',
    inventory_sha256='adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb',
    review_evidence_sha256='2403cd43bd0cafead738cf4cbbcff901db504379ef12f547142b1be424596346',
    original_deadline_epoch=1794468479.2531164,
    deadline_epoch=1794474000,
    prior_cpu_seconds_charged=220, http_attempts_charged=14,
    response_bytes_charged=22808391, rest_crosschecks_charged=6,
    old_budgets_reset=False, raw_deleted=0, extra_retries=0,
    cpu_count=2, memory_bytes=2*1024**3, swap_bytes=0,
    total_cpu_seconds=5000, total_get=600,
    total_response_bytes=2*1024**3, total_output_bytes=12*1024**3,
    scope_unchanged=True, publication_allowed=False)

# Separate owner grant after R2's normal test slot became available only
# AFTER16:00. The R1 literal/hash above is historical and must not be changed.
APPROVED_R2_AMENDMENT = dict(
    schema='t1-r2-deadline-amendment-v1',
    status='OWNER_APPROVED_DEADLINE_ONLY_1800_VN_20261112',
    original_registration_sha256='763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf',
    inventory_sha256='adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb',
    review_evidence_sha256='91605691f36b832c3b07a56695dbef5b3b781b759f523f94e68b014e60e76950',
    previous_deadline_epoch=1794474000,
    previous_deadline_amendment_sha256='0baae3829dd7157beba69feba7b8beaf2513b77d3816d041f73782920195b86f',
    r1_registration_sha256='27320e161bfeebff72acf1edc5ed278ee3eebd9b30497bb43cd745f628136e2b',
    r1_failure_sha256='d4609aafd9fa711672bfa7a28b4bbe53a129ba299c82fca7cd949925c57bc787',
    original_deadline_epoch=1794468479.2531164,
    deadline_epoch=1794481200,
    prior_cpu_seconds_charged=413, http_attempts_charged=14,
    response_bytes_charged=22808391, rest_crosschecks_charged=6,
    old_budgets_reset=False, raw_deleted=0, extra_retries=0,
    cpu_count=2, memory_bytes=2*1024**3, swap_bytes=0,
    total_cpu_seconds=5000, total_get=600,
    total_response_bytes=2*1024**3, total_output_bytes=12*1024**3,
    scope_unchanged=True, publication_allowed=False)


def amendment_sha(amendment):
    return hashlib.sha256(encoded(amendment)).hexdigest()


def effective_deadline(original_deadline, amendment, *, packet_sha256,
                       inventory_sha256, now):
    """Pure validation; caller must durably pin the amendment before any IO."""
    if amendment is None:
        return original_deadline
    if isinstance(amendment,dict) and amendment.get('schema')=='t1-n01-b2-batch-amendment-v1':
        from tools.okx_overnight.b2_authority import validate_amendment
        return validate_amendment(original_deadline,amendment,packet_sha256=packet_sha256,
            inventory_sha256=inventory_sha256,now=now)
    if isinstance(amendment,dict) and amendment.get('schema')=='t1-n01-b1-batch-amendment-v1':
        from tools.okx_overnight.b1_authority import validate_amendment
        return validate_amendment(original_deadline,amendment,packet_sha256=packet_sha256,
            inventory_sha256=inventory_sha256,now=now)
    if isinstance(amendment,dict) and amendment.get('schema')=='t1-n01-completion-amendment-v1':
        from tools.okx_overnight.n01 import validate_amendment
        return validate_amendment(original_deadline,amendment,packet_sha256=packet_sha256,
            inventory_sha256=inventory_sha256,now=now)
    if isinstance(amendment,dict) and amendment.get('schema')=='t1-r4-completion-amendment-v1':
        from .nonbook_r4 import validate_amendment
        return validate_amendment(original_deadline,amendment,packet_sha256=packet_sha256,
            inventory_sha256=inventory_sha256,now=now)
    if isinstance(amendment,dict) and amendment.get('schema')=='t1-r3-precision-amendment-v1':
        from .nonbook_r3 import validate_amendment
        return validate_amendment(original_deadline,amendment,packet_sha256=packet_sha256,
            inventory_sha256=inventory_sha256,now=now)
    expected = (APPROVED_R2_AMENDMENT if isinstance(amendment,dict)
        and amendment.get('schema')=='t1-r2-deadline-amendment-v1' else APPROVED_AMENDMENT)
    if (amendment != expected
            or amendment_sha(amendment) != amendment_sha(expected)
            or (expected is APPROVED_R2_AMENDMENT and expected['previous_deadline_amendment_sha256']
                != amendment_sha(APPROVED_AMENDMENT))
            or original_deadline != amendment['original_deadline_epoch']
            or packet_sha256 != amendment['original_registration_sha256']
            or inventory_sha256 != amendment['inventory_sha256']
            or type(now) not in (int,float) or not math.isfinite(now)
            or not 0 < now < amendment['deadline_epoch']):
        raise QualificationError('T1_DEADLINE_AMENDMENT_AUTHORITY')
    return amendment['deadline_epoch']
