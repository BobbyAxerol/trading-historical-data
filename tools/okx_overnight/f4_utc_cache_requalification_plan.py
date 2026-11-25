"""Pure proposal arithmetic; no runtime authority, IO or execution entrypoint.

Retain the entire failed UTC allocation. A corrective offline qualification
would need its own additive hold and approval. No new network allocation;
the original UTC renewal remains unused, not refunded or already authorized
for a successor by this calculator.
"""
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight import f4_utc_recovery_plan as old

MIB, GIB = 1024**2, 1024**3
EXTRA = f.costs(cpu_millis=3300000, read_bytes=64*GIB, output_bytes=2*GIB)
PREP_END, HARD_END = old.PREP_END, old.HARD_END


def _action(cpu, read, output, wall):
    return dict(cpu_millis=cpu*1000, read_bytes=read,
                output_bytes=output, wall_seconds=wall)


ACTIONS = {
    'source_regression_including_prior_repair': _action(600, 8*GIB, 256*MIB, 1800),
    'bootstrap': _action(100, GIB, 32*MIB, 180),
    'freeze122': _action(60, 256*MIB, 16*MIB, 180),
    'native122': _action(315, 5*GIB//2, 128*MIB, 660),
    'freeze123': _action(60, 256*MIB, 16*MIB, 180),
    'native123': _action(315, 5*GIB//2, 128*MIB, 660),
    'finite_matching': _action(630, 16*GIB+64*MIB, 392*MIB, 900),
    'ongoing_matching': _action(930, 24*GIB+64*MIB, 392*MIB, 1200),
    'create_no_start': _action(20, 128*MIB, 4*MIB, 60),
    'memory_slot_wait': _action(30, 128*MIB, 8*MIB, 1800),
    'corrective_controller_config_closeout': _action(100, GIB, 64*MIB, 300),
}


def plan():
    fields = ('cpu_millis', 'read_bytes', 'output_bytes')
    for row in ACTIONS.values():
        f.require(set(row) == set(fields)|{'wall_seconds'} and
                  all(type(v) is int and v > 0 for v in row.values()),
                  'F4_UTC_CACHE_EXACT_POSTED_ACTIONS')
    total = {k: sum(row[k] for row in ACTIONS.values()) for k in fields}
    f.require(all(total[k] <= EXTRA[k] for k in fields),
              'F4_UTC_CACHE_ALL_CORRECTIVE_ACTIONS_FIT')
    wall = sum(row['wall_seconds'] for row in ACTIONS.values())
    return dict(status='PROPOSED_NOT_AUTHORIZED', extra_cap=dict(EXTRA),
                actions={k: dict(v) for k, v in ACTIONS.items()},
                full_posted_upper=total, full_wall_upper_seconds=wall,
                conservative_combined_prep_wall_seconds=
                    old.plan()['full_wall_upper_seconds']+wall,
                prep_end_epoch=PREP_END, hard_end_epoch=HARD_END,
                new_network_allocation=dict(requests=0, response_bytes=0),
                new_starts=dict(native=2, matching=2, create=1),
                old_costs_reset=False, may_install_authority=False,
                may_start_work=False)


def proposed_caps(parent):
    """Add only CPU/read/output to every cumulative old cap, never net costs."""
    def add(cap):
        value = f.costs(**cap)
        return f.costs(**{k: value[k]+EXTRA[k] for k in value})
    return dict(new_inclusive=add(parent.NEW), cumulative=add(parent.CAPS),
                inclusive=add(parent.INCLUSIVE), finite=add(parent.FINITE_CAPS),
                whole=add(parent.WHOLE_CAPS),
                stage=[v+EXTRA[k] for k, v in zip(
                    ('cpu_millis', 'read_bytes', 'output_bytes'), parent.STAGE_CAP)],
                composite_prep=add(parent.PRICING_PREP))


def preserve_quote(previous):
    """Planning quote only: keep ALL old reserved prices, including failures."""
    value = f.costs(**previous)
    return f.costs(**{k: value[k]+EXTRA[k] for k in value})


def projected_starts(current):
    """Count fresh qualification plus ALL remaining market starts; no grant."""
    keys = set(old.START_CAPS)
    f.require(type(current) is dict and set(current) == keys and
              all(type(v) is int and v >= 0 for v in current.values()),
              'F4_UTC_CACHE_FRESH_REGISTRY_COUNTS_REQUIRED')
    # Two native, two matching, one unstarted CREATE, two finite market
    # cycles and three natural mode observations. Do not omit downstream.
    addition = dict(native=2, matching=2, create=1, containers=10)
    result = {k: current[k]+addition[k] for k in keys}
    f.require(all(result[k] <= old.START_CAPS[k] for k in keys),
              'F4_UTC_CACHE_UNCHANGED_START_CEILINGS')
    return result
