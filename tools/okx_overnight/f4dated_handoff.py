"""Pure RLIMIT handoff plan: preserve the child's approved enforcement ceiling.

The metadata waiter still has a 29 CPU-second soft stop and 30 CPU-second
accounting cap. A low inherited HARD limit cannot later be raised by Bobby.
No resource limit is changed at import time.
"""
import resource


def waiter_limits(inherited_hard, *, child_hard=6000):
    if type(inherited_hard) is not int or child_hard != 6000:
        raise ValueError('F4DATED_EXACT_APPROVED_CHAIN_HARD_LIMIT')
    if inherited_hard != resource.RLIM_INFINITY and inherited_hard < child_hard:
        raise ValueError('F4DATED_INHERITED_HARD_LIMIT_CANNOT_BE_RAISED')
    return (29, child_hard)


def handoff_limits(*, waiter_cpu_seconds, current_hard):
    if type(waiter_cpu_seconds) not in (int, float) or not 0 <= waiter_cpu_seconds < 30:
        raise ValueError('F4DATED_WAITER_ACTUAL_CPU_CAP')
    if type(current_hard) is not int or current_hard != 6000:
        raise ValueError('F4DATED_CHAIN_HARD_LIMIT_PRESERVED')
    return (6000, 6000)
