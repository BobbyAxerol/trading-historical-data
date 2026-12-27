"""Tiny transaction state tests; no DuckDB/Arrow/market payload or performance claim."""
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_transaction_batch import TransactionBatch, VIEW


class Schema:
    def __init__(self, label='original'): self.label = label
    def equals(self, other, *, check_metadata):
        return check_metadata is True and self.label == other.label


class Table:
    def __init__(self, rows=2, size=8, label='original'):
        self.num_rows, self.size, self.schema = rows, size, Schema(label)
    def get_total_buffer_size(self): return self.size


class DB:
    def __init__(self, fail=None): self.calls, self.fail, self.tables = [], fail, {}
    def execute(self, sql):
        self.calls.append(sql)
        if self.fail and sql.startswith(self.fail): raise RuntimeError('fixture SQL failure')
        return self
    def register(self, name, table): self.tables[name] = table
    def unregister(self, name): del self.tables[name]


class TransactionTests(unittest.TestCase):
    def writer(self, db=None, **kwargs):
        return TransactionBatch(db or DB(), guard=lambda: None, **kwargs)

    def test_two_groups_share_transaction_and_leave_no_table_reference(self):
        db = DB()
        with self.writer(db) as writer:
            writer.append(Table()); writer.append(Table())
            self.assertEqual(writer.pending, [2, 4, 16])
            self.assertEqual(db.tables, {})
        self.assertEqual(db.calls, ['BEGIN TRANSACTION', 'CREATE TABLE events AS SELECT * FROM '+VIEW,
            'INSERT INTO events SELECT * FROM '+VIEW, 'COMMIT'])
        self.assertEqual(writer.committed, [2, 4, 16]); self.assertEqual(writer.commits, 1)
        self.assertTrue(writer.closed)

    def test_each_independent_limit_flushes_before_exceeding_it(self):
        for limits in (dict(max_groups=1), dict(max_rows=3), dict(max_bytes=12)):
            with self.subTest(limits=limits):
                with self.writer(**limits) as writer:
                    writer.append(Table()); writer.append(Table())
                    self.assertEqual(writer.commits, 1)
                    self.assertEqual(writer.pending, [1, 2, 8])
                self.assertEqual(writer.commits, 2)

    def test_no_empty_commit_and_explicit_boundary_is_not_checkpoint_proof(self):
        db = DB(); writer = self.writer(db)
        writer.flush(); self.assertEqual(db.calls, [])
        writer.append(Table()); writer.flush(); writer.flush()
        self.assertEqual(writer.commits, 1)
        self.assertFalse(hasattr(writer, 'proved'))
        self.assertFalse(hasattr(writer, 'proof_path'))

    def test_created_staging_uses_insert_not_ddl(self):
        db = DB()
        with self.writer(db, created=True) as writer: writer.append(Table())
        self.assertFalse(any(sql.startswith('CREATE') for sql in db.calls))

    def test_caller_exception_rolls_back_pending_not_previous_commits(self):
        db = DB(); writer = self.writer(db)
        with self.assertRaisesRegex(RuntimeError, 'caller'):
            with writer:
                writer.append(Table()); writer.flush(); writer.append(Table())
                raise RuntimeError('caller')
        self.assertEqual(writer.committed, [1, 2, 8]); self.assertEqual(writer.pending, [0, 0, 0])
        self.assertEqual(db.calls[-1], 'ROLLBACK'); self.assertTrue(writer.failed)

    def test_insert_or_commit_failure_is_terminal_without_retry(self):
        for operation in ('CREATE', 'COMMIT'):
            with self.subTest(operation=operation):
                db = DB(fail=operation); writer = self.writer(db)
                with self.assertRaisesRegex(RuntimeError, 'SQL failure'):
                    with writer: writer.append(Table())
                calls = list(db.calls)
                with self.assertRaisesRegex(QualificationError, 'TERMINAL'): writer.append(Table())
                self.assertEqual(db.calls, calls)
                self.assertEqual(writer.committed, [0, 0, 0]); self.assertEqual(db.tables, {})
                self.assertEqual(writer.commit_outcome_unknown, operation == 'COMMIT')

    def test_bad_group_or_schema_poison_and_rollback(self):
        for bad in (Table(0), Table(65537), Table(size=0), Table(size=8*1024**2+1), Table(label='changed')):
            with self.subTest(bad=bad):
                db = DB(); writer = self.writer(db); writer.append(Table())
                with self.assertRaises(QualificationError): writer.append(bad)
                self.assertTrue(writer.failed); self.assertEqual(db.calls[-1], 'ROLLBACK')

    def test_oversized_first_group_never_begins_transaction(self):
        db = DB(); writer = self.writer(db, max_rows=1)
        with self.assertRaises(QualificationError): writer.append(Table())
        self.assertEqual(db.calls, [])

    def test_invalid_limits_and_boolean_integer_refused(self):
        for changes in (dict(created=1), dict(max_rows=True), dict(max_groups=0),
                dict(max_groups=65), dict(max_rows=131073), dict(max_bytes=64*1024**2+1)):
            with self.subTest(changes=changes), self.assertRaises(QualificationError): self.writer(**changes)

    def test_guard_failure_rolls_back_and_preserves_original_error(self):
        db = DB(); writer = self.writer(db); writer.append(Table())
        def stop(): raise TimeoutError('fixture guard')
        writer.guard = stop
        with self.assertRaisesRegex(TimeoutError, 'fixture guard'): writer.flush()
        self.assertTrue(writer.failed); self.assertEqual(db.calls[-1], 'ROLLBACK')

    def test_rollback_failure_is_recorded_without_hiding_primary_failure(self):
        db = DB(fail='ROLLBACK'); writer = self.writer(db)
        with self.assertRaisesRegex(ValueError, 'primary'):
            with writer:
                writer.append(Table()); raise ValueError('primary')
        self.assertEqual(writer.cleanup_errors, ['RuntimeError']); self.assertTrue(writer.failed)

    def test_unregister_failure_cannot_hide_insert_failure(self):
        class Broken(DB):
            def unregister(self, name): raise ValueError('unregister failure')
        db = Broken(fail='CREATE'); writer = self.writer(db)
        with self.assertRaisesRegex(RuntimeError, 'SQL failure'): writer.append(Table())
        self.assertEqual(writer.cleanup_errors, ['ValueError'])
        self.assertTrue(writer.failed)
