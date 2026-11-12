import unittest

from loaders.okx_history import _owned_batches, OkxHistoryUnavailable


class HistoryBatchingTests(unittest.TestCase):
    def schema(self):
        import pyarrow as pa
        return pa.schema([("id", pa.int64()), ("text", pa.string())])

    def test_multiple_rows_packed_without_changing_values_or_order(self):
        rows = [dict(id=n, text="x"*200) for n in range(4096)]
        batches = list(_owned_batches(rows, self.schema(), 65536))
        self.assertEqual([r for batch in batches for r in batch.to_pylist()], rows)
        self.assertLess(len(batches), 20)  # Previous fallback emitted4096single rows.
        self.assertTrue(all(batch.get_total_buffer_size() <= 65536 for batch in batches))

    def test_variable_width_rows_and_independent_small_backing_buffers(self):
        rows = [dict(id=n, text="x"*(40000 if n % 17 == 0 else 200)) for n in range(400)]
        batches = list(_owned_batches(rows, self.schema(), 65536))
        self.assertEqual([r for batch in batches for r in batch.to_pylist()], rows)
        self.assertTrue(all(batch.get_total_buffer_size() <= 65536 for batch in batches))
        self.assertLess(len(batches), len(rows))

    def test_single_oversize_row_fails_closed_not_sliced_or_truncated(self):
        with self.assertRaisesRegex(OkxHistoryUnavailable, "STATE_FRAME_TOO_LARGE"):
            list(_owned_batches([dict(id=1, text="x"*65536)], self.schema(), 65536))

    def test_empty_and_already_small_groups(self):
        self.assertEqual(list(_owned_batches([], self.schema(), 65536)), [])
        batches = list(_owned_batches([dict(id=1, text="")], self.schema(), 65536))
        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0].to_pylist(), [dict(id=1, text="")])


if __name__ == "__main__":
    unittest.main()
