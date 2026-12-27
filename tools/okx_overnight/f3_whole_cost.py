"""Whole-F arithmetic before a new F3 reservation; no IO or launch authority.

The caller authenticates disjoint SQL ledgers, inclusive F3 history and each
non-SQL packet settlement. Never sum historical snapshot copies as new costs.
An amendment to an F3 sublimit does not reset the whole-F accounting ceiling.
"""
from tools.okx_overnight.f_finish_budget import costs, require


def whole_screen(*, sql_totals, sql_f3_totals, inclusive_f3,
                 non_sql_packets, new_reservation, whole_caps):
    fields = set(costs())
    def exact(value):
        require(type(value) is dict and set(value) == fields,
                'F3_WHOLE_EXACT_ALL_COST_FIELDS_REQUIRED')
        return costs(**value)
    sql, stage, inclusive, new, caps = map(exact,
        (sql_totals, sql_f3_totals, inclusive_f3, new_reservation, whole_caps))
    require(all(stage[k] <= sql[k] and stage[k] <= inclusive[k] for k in fields),
            'F3_WHOLE_INCLUSIVE_HISTORY_CANNOT_REFUND_SQL')
    require(type(non_sql_packets) is list and len(non_sql_packets) <= 32,
            'F3_WHOLE_BOUNDED_DISTINCT_SIDE_PACKETS')
    side, seen = costs(), set()
    for entry in non_sql_packets:
        require(type(entry) is dict and set(entry) == {'packet_id', 'debit'}
                and type(entry['packet_id']) is str and 0 < len(entry['packet_id']) <= 128
                and entry['packet_id'] not in seen, 'F3_WHOLE_NO_DUPLICATE_SIDE_PACKET')
        seen.add(entry['packet_id'])
        debit = exact(entry['debit'])
        for key in fields:
            side[key] += debit[key]
    # Replace the SQL F3 subset with its authenticated INCLUSIVE total once.
    before = {k: sql[k] - stage[k] + inclusive[k] + side[k] for k in fields}
    after = {k: before[k] + new[k] for k in fields}
    violated = sorted(k for k in fields if after[k] > caps[k])
    return dict(status='WHOLE_F_SCREEN_STOP' if violated else 'WHOLE_F_SCREEN_FIT_NOT_ADMISSION',
        whole_before=before, whole_if_reserved=after, whole_caps=caps,
        exceeded_fields=violated, side_packet_ids=sorted(seen),
        old_costs_reset=False, inputs_authenticated_by_this_helper=False,
        worker_admitted=False, consumer_released=False)
