"""Necessary normalization screen before spending any FINAL worker start.

Pinned whole-part measurements and inventory authentication belong to the
caller. Passing this partial screen NEVER grants a full fit or publication.
Even a reusable retained prefix needs the original all-row normalization;
exclude all possible prefix insertion savings rather than inventing them.
"""
import math

from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.a1_inventory import GROUPS


def finite(value, *, positive=False):
    return type(value) in (int,float) and math.isfinite(value) and (value>0 if positive else value>=0)


def screen(bound,measurements,selected,*,now_epoch,deadline_epoch,cpu_cap,
           cpu_reserved,wall_reserve=60,multiplier=2):
    require(set(bound['groups'])==set(measurements)==GROUPS
        and len(bound['artifacts'])==248 and len(selected)==8
        and {item['group'] for item in selected}==GROUPS,
        'FINAL_SCREEN_ALL_ORIGINAL_EIGHT_GROUPS')
    require(type(bound['parquet_rows']) is int and bound['parquet_rows']>0
        and sum(value['rows'] for value in bound['groups'].values())==bound['parquet_rows'],
        'FINAL_SCREEN_AUTHENTIC_SOURCE_DENOMINATOR')
    require(type(cpu_cap) is int and cpu_cap>0 and type(cpu_reserved) is int
        and 0<=cpu_reserved<cpu_cap and type(wall_reserve) is int and wall_reserve>=60
        and finite(now_epoch,positive=True) and finite(deadline_epoch,positive=True)
        and finite(multiplier,positive=True) and 2<=multiplier<=10,
        'FINAL_SCREEN_UNDISCOUNTED_FINITE_ENVELOPE')
    originals={item['group']:item for item in selected};details={};cpu=wall=0.0
    for key,group in bound['groups'].items():
        require(type(group['rows']) is int and group['rows']>0
            and type(group['files']) is int and group['files']==31,
            'FINAL_SCREEN_EXACT_GROUP_COUNTS')
        value=measurements[key];item=originals[key]
        require(value['status']=='WHOLE_PART_COMBINED_PIPELINE_PARITY_NOT_ACCEPTANCE'
            and value['part']==item['part'] and value['report_sha256']==item['artifact']['report_sha256']
            and type(value['rows']) is int and value['rows']==item['part']['rows']>0
            and value['data_accepted'] is value['consumer_released'] is False,
            'FINAL_SCREEN_SAME_WHOLE_PART_AND_PIN')
        require(set(value['comparisons'])=={'batched_original_checker','batched_prepared_checker'}
            and all(result['all_canonical_fields_compared'] is True
                and result['all_staging_fields_digest_ordinal_compared'] is True
                for result in value['comparisons'].values()),'FINAL_SCREEN_ACTUAL_ALL_FIELD_PARITY')
        variant=value['variants']['batched_prepared_checker'];result=variant['result']
        require(result['status']=='MEASUREMENT_ONLY_NOT_ACCEPTANCE'
            and result['source_rows']==value['rows'] and result['source_parts']==1
            and result['prepared_exact_checker'] is True
            and result['source_proof_verified'] is result['consumer_released'] is False,
            'FINAL_SCREEN_ACTUAL_PREPARED_PIPELINE')
        stage=result['stage_measurements']['normalization']
        require(type(stage['calls']) is int and stage['calls']>0
            and finite(stage['cpu_seconds'],positive=True)
            and finite(stage['wall_seconds'],positive=True)
            and stage['cpu_seconds']<=variant['measurement']['cpu_seconds']
            and stage['wall_seconds']<=variant['measurement']['wall_seconds'],
            'FINAL_SCREEN_EXCLUSIVE_MEASURED_NORMALIZATION')
        factor=group['rows']/value['rows']
        details[key]=dict(source_rows=group['rows'],whole_sample_rows=value['rows'],
            part_sha256=value['part']['sha256'],report_sha256=value['report_sha256'],
            normalization_cpu_seconds_before_margin=stage['cpu_seconds']*factor,
            normalization_wall_seconds_before_margin=stage['wall_seconds']*factor)
        cpu+=stage['cpu_seconds']*factor;wall+=stage['wall_seconds']*factor
    require(finite(cpu,positive=True) and finite(wall,positive=True),'FINAL_SCREEN_FINITE_PROJECTION')
    projected_cpu=cpu_reserved+multiplier*cpu
    projected_wall=wall_reserve+multiplier*wall
    available=max(0,deadline_epoch-now_epoch);blocking=[]
    if projected_cpu>cpu_cap:blocking.append('cpu_seconds')
    if projected_wall>=available:blocking.append('wall_seconds')
    return dict(status='FINAL_PREFLIGHT_STOP' if blocking else 'NORMALIZATION_SCREEN_FITS_FULL_FIT_STILL_REQUIRED',
        blocking_resources=blocking,source_rows=bound['parquet_rows'],groups=details,
        normalization_cpu_seconds_before_margin=cpu,
        normalization_wall_seconds_before_margin=wall,multiplier=multiplier,
        normalization_cpu_with_reserve=projected_cpu,normalization_wall_with_reserve=projected_wall,
        packet_cpu_cap=cpu_cap,packet_available_wall_seconds=available,
        normalization_required_even_for_retained_prefix=True,
        insertion_sort_write_s1_benchmark_publication_costs_included=False,
        cpu_cap_divisor_used=False,full_remaining_fit_proved=False,
        current_prefix_requalified=False,read_temp_output_fit='NOT_EVALUATED_AFTER_NECESSARY_SCREEN',
        worker_start_authorized=False,data_accepted=False,consumer_released=False)
