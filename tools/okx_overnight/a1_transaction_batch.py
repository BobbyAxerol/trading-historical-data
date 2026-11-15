"""Bounded private staging transactions; SOURCE ONLY, not a pipeline switch.

Caller supplies its own staging connection and already fully checked incoming
Arrow tables. No connection/source opening, prefix proof, acceptance, retry,
checkpoint advancement, output publication or existing module mutation here.
"""
from collectors.okx.nonbook_t1 import require

MIB = 1024**2
VIEW = '_a1_checked_incoming'


class TransactionBatch:
    """Append bounded groups without retaining their Python/Arrow references.

    COMMIT is only a staging transaction boundary, NOT an authenticated resume
    checkpoint. Caller still owns original source checks and immutable prefix
    proofs. Connection must not have an existing transaction or another writer.
    A failed/ambiguous transaction permanently poisons this instance; no retry.
    """
    def __init__(self, db, *, guard, created=False, max_groups=64,
                 max_rows=131072, max_bytes=64*MIB):
        require(type(created) is bool and callable(guard)
            and type(max_groups) is int and 1 <= max_groups <= 64
            and type(max_rows) is int and 1 <= max_rows <= 131072
            and type(max_bytes) is int and 1 <= max_bytes <= 64*MIB,
            'A1_TRANSACTION_FINITE_LIMITS')
        self.db, self.guard, self.created = db, guard, created
        self.limits = (max_groups, max_rows, max_bytes)
        self.pending = [0, 0, 0]
        self.committed = [0, 0, 0]
        self.commits = 0
        self.schema = None
        self.active = self.failed = self.closed = False
        self.commit_outcome_unknown = False
        self.cleanup_errors = []

    def _usable(self):
        require(not self.failed and not self.closed, 'A1_TRANSACTION_TERMINAL')
        self.guard()

    def _poison(self):
        self.failed = True
        if self.active:
            try: self.db.execute('ROLLBACK')
            except Exception as exc: self.cleanup_errors.append(type(exc).__name__)
        self.active = False
        self.pending = [0, 0, 0]

    def append(self, table):
        """No source check is waived: input MUST be an exact checked group."""
        try:
            self._usable()
            rows, size = table.num_rows, table.get_total_buffer_size()
            require(type(rows) is int and 0 < rows <= min(65536, self.limits[1])
                and type(size) is int and 0 < size <= min(8*MIB, self.limits[2]),
                'A1_TRANSACTION_BOUNDED_GROUP')
            require(self.schema is None or table.schema.equals(self.schema, check_metadata=True),
                'A1_TRANSACTION_EXACT_SCHEMA')
            addition = (1, rows, size)
            if any(a+b > cap for a, b, cap in zip(self.pending, addition, self.limits)):
                self.flush()
            self.guard()
            if not self.active:
                self.db.execute('BEGIN TRANSACTION')
                self.active = True
            self.db.register(VIEW, table)
            try:
                self.db.execute(('INSERT INTO events SELECT * FROM ' if self.created
                                 else 'CREATE TABLE events AS SELECT * FROM ')+VIEW)
            except BaseException:
                try: self.db.unregister(VIEW)
                except Exception as exc: self.cleanup_errors.append(type(exc).__name__)
                raise
            else:
                self.db.unregister(VIEW)
            self.created = True
            self.schema = table.schema
            self.pending = [a+b for a, b in zip(self.pending, addition)]
        except BaseException:
            self._poison()
            raise

    def flush(self):
        try:
            self._usable()
            if not self.active: return
            try: self.db.execute('COMMIT')
            except BaseException:
                self.commit_outcome_unknown = True
                raise
            self.active = False
            self.committed = [a+b for a, b in zip(self.committed, self.pending)]
            self.pending = [0, 0, 0]
            self.commits += 1
        except BaseException:
            self._poison()
            raise

    def __enter__(self):
        self._usable()
        return self

    def __exit__(self, kind, value, traceback):
        try:
            if kind is None: self.flush()
            else: self._poison()
        finally:
            self.closed = True
        return False
