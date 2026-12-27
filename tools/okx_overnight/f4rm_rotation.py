"""Bounded, disjoint ongoing work; NOT an admission or release authority.

The protected frontier stores this small state only after the original
publication, shared settlement and independent root checks. Selection is
read-only: a crash, empty provider response or failed CAS cannot skip work.
Metadata proposes due work; the original physical SDK still certifies every
selected tail before any request. Finite six-family cycles do not use this.
"""
from copy import deepcopy
import hashlib

from collectors.okx.venue_bars import DAY, MINUTE, require
from collectors.okx.venue_journal import encoded

SCHEMA = 'HMD_F4RM_ACCEPTED_ROTATION_V1'
PLAN = 'HMD_F4RM_BOUNDED_ROTATION_PROPOSAL_V1'
LANES = {
    'minute': ('venue', 5, 15*MINUTE),
    'metrics': ('venue', 5, 15*MINUTE),
    # Venue's approved calendar is 30 minutes: 8 x 48 < 531 daily tasks.
    # 16 x 48 gives selection headroom, NOT a promise of GET/cost/coverage fit.
    'daily': ('venue', 16, DAY),
    'core': ('eth-rest', 4, 15*MINUTE),
    'liquidity': ('eth-rest', 3, 15*MINUTE),
}
MAX_TASKS = 600
MAX_STATE = 56*1024
VENUE_SERIES_LIMIT = sum(LANES[lane][1] for lane in ('minute','metrics','daily'))
VENUE_WINDOWS_LIMIT = LANES['minute'][1] + 4*LANES['metrics'][1] + LANES['daily'][1]


def task(lane, identity, *, can_extend=True):
    require(lane in LANES and type(identity) is str and 0<len(identity)<=256
        and type(can_extend) is bool, 'F4RM_EXACT_OWNED_TASK')
    key = hashlib.sha256(encoded([lane, identity])).hexdigest()
    return dict(key=key, lane=lane, identity=identity, can_extend=can_extend)


def empty():
    return dict(schema=SCHEMA, after={lane:None for lane in LANES}, accepted={})


def state(value):
    require(type(value) is dict and set(value)=={'schema','after','accepted'}
        and value['schema']==SCHEMA and type(value['after']) is dict
        and set(value['after'])==set(LANES) and type(value['accepted']) is dict
        and len(value['accepted'])<=MAX_TASKS and len(encoded(value))<=MAX_STATE,
        'F4RM_BOUNDED_PROTECTED_ROTATION_STATE')
    def digest(v):
        return type(v) is str and len(v)==64 and all(c in '0123456789abcdef' for c in v)
    require(all(v is None or digest(v) for v in value['after'].values())
        and all(digest(k) and type(v) is list and len(v)==2
            and v[0] in LANES and type(v[1]) is int and v[1]>0
            for k,v in value['accepted'].items()), 'F4RM_EXACT_ACCEPTED_CLOCKS_NO_BOOLS')
    return value


def inventory(tasks):
    require(type(tasks) is list and len(tasks)<=MAX_TASKS
        and all(type(t) is dict and set(t)=={'key','lane','identity','can_extend'}
            and task(t['lane'],t['identity'],can_extend=t['can_extend'])==t for t in tasks)
        and len({t['key'] for t in tasks})==len(tasks), 'F4RM_COMPLETE_UNIQUE_TASK_INVENTORY')
    return tasks


def select(tasks, *, mode, accepted, now_ms):
    """No source watermark or plan maximum is an accepted coverage claim."""
    inventory(tasks);state(accepted)
    require(mode in {'eth-rest','venue','eth-archive'} and type(now_ms) is int and now_ms>0,
        'F4RM_FIXED_MODE_AND_PLAN_CLOCK')
    owned={lane for lane,(owner,_,_) in LANES.items() if owner==mode}
    require(all(t['lane'] in owned for t in tasks), 'F4RM_NO_CROSS_MODE_OWNERSHIP')
    require(all(v[1]<=now_ms for v in accepted['accepted'].values()), 'F4RM_NO_FUTURE_ACCEPTED_CLOCK')
    selected=[];deferred=[];not_due=[];unextendable=[]
    for lane in sorted(owned):
        _,maximum,cadence=LANES[lane]
        records=sorted((t for t in tasks if t['lane']==lane),key=lambda t:t['key'])
        after=accepted['after'][lane]
        ordered=[t for t in records if after is None or t['key']>after]
        if after is not None:ordered += [t for t in records if t['key']<=after]
        due=[]
        for t in ordered:
            previous=accepted['accepted'].get(t['key'])
            require(previous is None or previous[0]==lane,'F4RM_ACCEPTED_TASK_LANE_IMMUTABLE')
            if not t['can_extend']:unextendable.append(t['key'])
            elif previous is not None and now_ms<previous[1]+cadence:not_due.append(t['key'])
            else:due.append(t)
        selected += [t['key'] for t in due[:maximum]]
        deferred += [t['key'] for t in due[maximum:]]
    result=dict(schema=PLAN,mode=mode,now_ms=now_ms,
        before_sha256=hashlib.sha256(encoded(accepted)).hexdigest(),
        inventory_sha256=hashlib.sha256(encoded(tasks)).hexdigest(),
        tasks=deepcopy(tasks),selected=selected,deferred=deferred,not_due=not_due,
        not_extendable=unextendable,scope_removed=False,coverage_complete=False,
        accepted_frontier_advanced=False)
    require(len(encoded(result))<=256*1024,'F4RM_BOUNDED_ROTATION_PROPOSAL')
    return result


def proposal(value, *, accepted):
    require(type(value) is dict and select(value['tasks'],mode=value['mode'],
        accepted=accepted,now_ms=value['now_ms'])==value,
        'F4RM_PROPOSAL_MUST_REPLAY_EXACT_SELECTION_NOT_CALLER_TRUNCATION')
    return value


def advance(accepted, value):
    """Pure renderer. ONLY the original root promotion protocol may persist it.

    This is deliberately not called by the selector, worker or CAS writer.
    Root authenticates this exact proposal through the pinned registration,
    request plan, actual worker, own CAS and original shared settlement first.
    """
    state(accepted);proposal(value,accepted=accepted)
    result=deepcopy(accepted);bykey={t['key']:t for t in value['tasks']}
    for key in value['selected']:
        lane=bykey[key]['lane'];result['after'][lane]=key
        result['accepted'][key]=[lane,value['now_ms']]
    return state(result)


def registered(value, *, mode):
    require(mode in {'eth-rest','venue'} and type(value) is dict
        and set(value)=={'state','proposal_sha256'},'F4RM_EXACT_MODE_ROTATION_REGISTRATION')
    state(value['state'])
    pin=value['proposal_sha256']
    require(type(pin) is str and len(pin)==64 and all(c in '0123456789abcdef' for c in pin),
        'F4RM_EXACT_FROZEN_ROTATION_PROPOSAL_PIN')
    return value


def idle_plan(plan):
    """No caller idle boolean can replace the original frozen request bytes."""
    return type(plan) is dict and set(plan)=={'schema','venue_windows','core_windows',
        'native_windows','catalogue','spreads'} and plan['schema']=='HMD_F4_FROZEN_REQUEST_PLAN_V1' \
        and all(plan[k]==[] for k in ('venue_windows','core_windows','native_windows','catalogue')) \
        and type(plan['spreads']) is list and len(plan['spreads'])<=1
