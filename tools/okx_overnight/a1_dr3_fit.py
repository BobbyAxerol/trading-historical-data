"""Full remaining fit with actual unavoidable prefix normalization included.

Old spent CPU/reads/allocations are never refunded. Verified prefix avoids only
DB inserts, not checking any original source row or sorting the final dataset.
"""
import math
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.a1_resume_fit import fit as whole_fit


def fit(*, normalization, pending_prefix_rows, clone_temp_bytes, **arguments):
    bound=arguments['bound']; measurements=arguments['measurements']
    prefix=arguments.get('prefix_rows',0)
    require(set(normalization)==set(measurements)==set(bound['groups'])
        and type(pending_prefix_rows) is int and 0 <= pending_prefix_rows <= prefix
        and type(clone_temp_bytes) is int and clone_temp_bytes >= 0,
        'DR3_MEASURED_NORMALIZATION_AND_EXACT_PENDING_PREFIX')
    remaining=pending_prefix_rows; counts={key:0 for key in bound['groups']}
    for artifact in bound['artifacts']:
        take=min(remaining,artifact['rows']); counts[artifact['group']]+=take; remaining-=take
    require(remaining==0,'DR3_ORDERED_PENDING_PREFIX_COUNTS')
    normalization_cpu=0
    for key,sample in normalization.items():
        own=measurements[key]
        require(sample['status']=='WHOLE_PART_NORMALIZATION_MEASURED_NOT_ACCEPTANCE'
            and sample['rows']==own['part']['rows'] and sample['physical_bytes']==own['part']['bytes']
            and sample['part']==own['part'] and sample['report_sha256']==own['report_sha256']
            and sample['db_opened'] is sample['full_sort_measured'] is sample['source_accepted'] is False
            and sample['inserted_rows']==0 and type(sample['cpu_seconds']) in (int,float)
            and math.isfinite(sample['cpu_seconds']) and sample['cpu_seconds'] > 0,
            'DR3_REAL_SAME_WHOLE_PART_NORMALIZATION_DENOMINATOR')
        normalization_cpu+=sample['cpu_seconds']*counts[key]/sample['rows']
    result=whole_fit(**arguments)
    result['estimated_totals']['cpu_seconds']+=2*normalization_cpu
    result['estimated_totals']['temp_bytes']+=clone_temp_bytes
    blocking=[key for key,value in result['estimated_totals'].items() if value>arguments['caps'][key]]
    if result['required_working_bytes']>arguments['pipeline_temp_cap']:
        blocking.append('durable_db_plus_spill_headroom')
    result.update(status='DR3_FINITE_REMAINING_FIT_NOT_ACCEPTANCE' if not blocking else 'DR3_REMAINING_FIT_STOP',
        blocking_resources=blocking,pending_prefix_rows=pending_prefix_rows,
        prefix_normalization_cpu_seconds_before_2x_margin=normalization_cpu,
        projected_clone_temp_bytes=clone_temp_bytes,all_prefix_rows_still_checked=True,
        projection_rebuilt=False,full_final_sort_still_required=True,
        conditional_prefix_reuse=bool(prefix),source_accepted=False)
    return result
