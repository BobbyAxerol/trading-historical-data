"""Cumulative same-cycle transport AND pacing wall STOP, not a GET grant.

The original shared ledger keeps every request/response reservation. This
additional meter cannot refund those, accept coverage or renew on reopening.
"""
import math
import signal
import threading
import time
from collectors.okx.venue_bars import require
from tools.okx_overnight.n04_budget import identifier

LIMIT_MS=1200000
TABLE='f4_cycle_wire_wall_v1'


class WireWall:
    def __init__(self,db,cycle,*,clock=time.monotonic):
        self.db,self.cycle,self.clock=db,identifier(cycle),clock

    def state(self):
        require(not self.db.in_transaction,'F4_WIRE_WALL_NO_FOREIGN_TRANSACTION')
        self.db.execute('CREATE TABLE IF NOT EXISTS '+TABLE+
            '(cycle TEXT PRIMARY KEY,used_ms INTEGER NOT NULL,active INTEGER NOT NULL,failed INTEGER NOT NULL)')
        self.db.execute('INSERT OR IGNORE INTO '+TABLE+' VALUES(?,0,0,0)',(self.cycle,))
        return self.db.execute('SELECT used_ms,active,failed FROM '+TABLE+' WHERE cycle=?',(self.cycle,)).fetchone()

    def run(self,operation):
        used,active,failed=self.state()
        require(type(used) is int and 0<=used<LIMIT_MS and active==failed==0,
            'F4_WIRE_CUMULATIVE_TRANSPORT_PACING_STOP_RETAINED')
        require(threading.current_thread() is threading.main_thread(),
            'F4_WIRE_WALL_MAIN_THREAD_HARD_TIMER_REQUIRED')
        self.db.execute('UPDATE '+TABLE+' SET active=1 WHERE cycle=?',(self.cycle,))
        before=self.clock();alarm_before=time.monotonic()
        old_handler=signal.getsignal(signal.SIGALRM)
        old_timer=signal.getitimer(signal.ITIMER_REAL);remaining=(LIMIT_MS-used)/1000
        duration=min(remaining,old_timer[0]) if old_timer[0]>0 else remaining
        tripped=False;error=False
        def stop(*_):
            nonlocal tripped
            tripped=True
            raise TimeoutError('F4_WIRE_CUMULATIVE_TRANSPORT_PACING_STOP_RETAINED')
        try:
            signal.signal(signal.SIGALRM,stop);signal.setitimer(signal.ITIMER_REAL,duration)
            result=operation(min(10,remaining))
            require(not tripped,'F4_WIRE_WALL_TIMEOUT_CANNOT_BECOME_SUCCESS')
            return result
        except BaseException:
            error=True;raise
        finally:
            elapsed=max(0,self.clock()-before);consumed=used+math.ceil(elapsed*1000)
            signal.setitimer(signal.ITIMER_REAL,0);signal.signal(signal.SIGALRM,old_handler)
            if old_timer[0]>0:
                signal.setitimer(signal.ITIMER_REAL,
                    max(.000001,old_timer[0]-(time.monotonic()-alarm_before)),old_timer[1])
            self.db.execute('UPDATE '+TABLE+' SET used_ms=?,active=0,failed=? WHERE cycle=?',
                (consumed,int(error or tripped or consumed>=LIMIT_MS),self.cycle))
            require(consumed<LIMIT_MS and not tripped,
                'F4_WIRE_CUMULATIVE_TRANSPORT_PACING_STOP_RETAINED')
