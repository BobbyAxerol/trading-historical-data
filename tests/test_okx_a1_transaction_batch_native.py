"""Native fixtures NOT_RUN at preparation; normal build-slot admission required."""
from pathlib import Path
import tempfile
import unittest

from tools.okx_overnight.a1_transaction_batch import TransactionBatch


class NativeTransactionTests(unittest.TestCase):
    def test_full_incoming_columns_equal_original_autocommit_path(self):
        import duckdb
        import pyarrow as pa
        from collectors.okx.history_storage import schema, NONBOOK_NUMERIC_PROFILE
        from tests.test_okx_a1_prepared_exact import PreparedExactTests
        from tools.okx_overnight.a1_normalization import incoming
        for kind in ('SPOT', 'SWAP', 'FUTURES', 'OPTION'):
            for module in ('1', '2'):
                with self.subTest(kind=kind, module=module):
                    report, row = PreparedExactTests().fixture(kind, module)
                    table = pa.Table.from_pylist([row], schema=schema(NONBOOK_NUMERIC_PROFILE))
                    with tempfile.TemporaryDirectory() as folder:
                        root = Path(folder)
                        with duckdb.connect(str(root/'reference.duckdb')) as reference, \
                                duckdb.connect(str(root/'batch.duckdb')) as candidate:
                            with TransactionBatch(candidate, guard=lambda: None) as writer:
                                for ordinal in range(4):
                                    checked = incoming(table, report, ordinal, lambda: None)
                                    reference.register('_incoming', checked)
                                    reference.execute(('CREATE TABLE events AS SELECT * FROM ' if ordinal == 0
                                        else 'INSERT INTO events SELECT * FROM ')+'_incoming')
                                    reference.unregister('_incoming')
                                    writer.append(checked)
                            sql = 'SELECT * FROM events ORDER BY _ingest_ordinal'
                            self.assertEqual(reference.execute('DESCRIBE events').fetchall(),
                                candidate.execute('DESCRIBE events').fetchall())
                            self.assertEqual(reference.execute(sql).fetchall(), candidate.execute(sql).fetchall())
                            self.assertEqual(writer.commits, 1)

    def test_native_rollback_preserves_committed_boundary(self):
        import duckdb
        import pyarrow as pa
        with tempfile.TemporaryDirectory() as folder:
            with duckdb.connect(str(Path(folder)/'staging.duckdb')) as db:
                table = pa.table({'ordinal': pa.array([1, 2], pa.int64())})
                writer = TransactionBatch(db, guard=lambda: None)
                with self.assertRaisesRegex(RuntimeError, 'abort'):
                    with writer:
                        writer.append(table); writer.flush(); writer.append(table)
                        raise RuntimeError('abort')
                self.assertEqual(db.execute('SELECT * FROM events ORDER BY ordinal').fetchall(), [(1,), (2,)])
                self.assertEqual(writer.committed[:2], [1, 2])
                self.assertTrue(writer.failed)
