"""Thread-safe cancellation of private A1 SQL, no runtime/DB dependency.

Python signals alone may be deferred while DuckDB is executing native code.
The phase watchdog therefore interrupts each registered connection first.
Cancellation is sticky: no new query/connection may continue after a hard stop.
This is not a query retry, authority grant or a public reader change.
"""
from contextlib import contextmanager
import threading

from collectors.okx.nonbook_t1 import require


class QueryInterrupts:
    def __init__(self):
        self._lock=threading.RLock();self._connections={};self._reason=None

    @property
    def reason(self):
        with self._lock:return self._reason

    def check(self):
        with self._lock:require(self._reason is None,self._reason or 'A1_QUERY_CANCELLED')

    @contextmanager
    def connection(self,db):
        with self._lock:
            self.check();key=id(db)
            require(key not in self._connections,'A1_QUERY_CONNECTION_ALREADY_REGISTERED')
            self._connections[key]=db
        try:yield db
        finally:
            # Removal under the same lock prevents interrupt() racing a
            # subsequent connection close performed by the caller's context.
            with self._lock:self._connections.pop(key,None)

    def stop(self,reason):
        require(isinstance(reason,str) and 0<len(reason)<=200,'A1_QUERY_STOP_REASON')
        with self._lock:
            if self._reason is None:self._reason=reason
            for db in tuple(self._connections.values()):
                try:db.interrupt()
                except Exception:
                    # Keep cancellation sticky even if a failed connection
                    # cannot acknowledge it. The phase still cannot PASS.
                    pass
