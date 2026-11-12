"""Exact owner-approved T1-r1 time amendment; never a quota/retry renewal."""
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


def amendment_sha(amendment):
    return hashlib.sha256(encoded(amendment)).hexdigest()


def effective_deadline(original_deadline, amendment, *, packet_sha256,
                       inventory_sha256, now):
    """Pure validation; caller must durably pin the amendment before any IO."""
    if amendment is None:
        return original_deadline
    if (amendment != APPROVED_AMENDMENT
            or amendment_sha(amendment) != amendment_sha(APPROVED_AMENDMENT)
            or original_deadline != amendment['original_deadline_epoch']
            or packet_sha256 != amendment['original_registration_sha256']
            or inventory_sha256 != amendment['inventory_sha256']
            or type(now) not in (int,float) or not math.isfinite(now)
            or not 0 < now < amendment['deadline_epoch']):
        raise QualificationError('T1_R1_DEADLINE_AMENDMENT_AUTHORITY')
    return amendment['deadline_epoch']
