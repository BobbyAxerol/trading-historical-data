"""One ordinary-slot dispatch of approved F3V preparation then native worker.

No implicit retry. Publication leaves exact apply_patch environment plans;
finishing those plans stays in the SAME finite reservation and fixed clock.
"""
import os
import sqlite3
import time
from tools.okx_overnight import f_finish_f3v_budget as budget
from tools.okx_overnight import f_finish_f3v_prep as prep,f_finish_f3v_control as control
from tools.okx_overnight import f3v_env_host as environment
from tools.okx_overnight.n02_tests import normal_slot

def run():
    assert os.getuid()==os.geteuid()==1000
    assert os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved'
    normal_slot()
    assert time.time()<budget.WORKER_DEADLINE-240
    if not (budget.ROOT/'budget.sqlite').exists():budget.initialize()
    else:
        with sqlite3.connect(budget.ROOT/'budget.sqlite') as db:
            budget.existing_preparation(db,now_ms=int(time.time()*1000))
    if prep.run()!=0:return 1
    result=control.run()
    if result==0:environment.prepare()
    return result

if __name__=='__main__':raise SystemExit(run())
