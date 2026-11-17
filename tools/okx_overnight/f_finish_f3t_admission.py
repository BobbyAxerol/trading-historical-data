"""Exact F2 success/read pin, with BOTH failed F3 generations retained."""
from tools.okx_overnight import f_finish_f3r_admission as prior
from tools.okx_overnight import f_finish_f3t_budget as budget

MANIFEST,COMPLETION=prior.MANIFEST,prior.COMPLETION

def inspect_predecessor():
    budget.validate_predecessors()
    return prior.inspect_predecessor()
