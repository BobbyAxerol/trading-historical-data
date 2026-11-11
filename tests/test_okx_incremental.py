import copy
import unittest

from loaders.okx_adapter import (CONTRACT, TIE_POLICY, CausalMerge, IncrementalContractError,
                                IncrementalReplay, TapeEvent, digest)


def event(stream, stamp, ordinal, *, kind='book', known=None):
    return TapeEvent(stream, stamp, stamp if known is None else known, f'{stream}:{ordinal}', kind,
                     ((100, 2, 1),) if kind == 'book' else (), ((102, 3, 1),) if kind == 'book' else ())


def config(size=65536):
    return dict(contract=CONTRACT, instruments=['A', 'B'], run_id='test', engine_version='FIXTURE_ONLY',
                engine_config_sha256='a'*64, max_age_ms=20, max_skew_ms=20,
                missing_policy='raise', target_bytes=size, tie_policy=TIE_POLICY)


def engine_state():
    return dict(engine_version='FIXTURE_ONLY', config_sha256='a'*64,
                portfolio={'A': 1}, orders=[{'id': 'OPEN_ACROSS_CHUNKS'}], rolling=[1, 2],
                timers=[99], financial={'funding': 0}, rng=['PINNED_TEST_SEED'])


class MergeTests(unittest.TestCase):
    def test_past_only_same_timestamp_physical_order_and_financial_event(self):
        sources = dict(A=iter([event('A', 10, 1), event('A', 10, 2), event('A', 12, 3)]),
                       B=iter([event('B', 11, 1)]), F=iter([event('F', 10, 1, kind='funding')]))
        merge = CausalMerge(sources, required_books=['A', 'B'], max_age_ms=100, max_skew_ms=100,
                            missing_policy='raise', initial_books=[event('A', 9, 0), event('B', 9, 0)])
        frames = list(merge)
        self.assertEqual([f.event.cursor for f in frames], ['A:1', 'A:2', 'F:1', 'B:1', 'A:3'])
        self.assertTrue(all(b.known_ms <= f.event.known_ms for f in frames for b in f.books))
        self.assertTrue(all(f.valid for f in frames))

    def test_stale_missing_skew_not_fabricated_or_ignored(self):
        for initial, age, skew, expected in (([], 10, 10, 'MISSING'),
                ([event('B', 1, 0)], 2, 100, 'STALE'),
                ([event('B', 1, 0)], 100, 2, 'SKEW')):
            with self.subTest(expected=expected), self.assertRaisesRegex(IncrementalContractError, expected):
                list(CausalMerge(dict(A=iter([event('A', 10, 1)]), B=iter([])), required_books=['A', 'B'],
                    max_age_ms=age, max_skew_ms=skew, missing_policy='raise', initial_books=initial))

    def test_invalid_view_is_explicit_and_source_time_regression_rejected(self):
        merge = CausalMerge(dict(A=iter([event('A', 10, 1), event('A', 9, 2)]), B=iter([])),
            required_books=['A', 'B'], max_age_ms=10, max_skew_ms=10, missing_policy='mark_invalid')
        self.assertFalse(next(merge).valid)
        with self.assertRaisesRegex(IncrementalContractError, 'REGRESSION'):
            next(merge)

    def test_future_knowledge_is_ordered_not_joined_early(self):
        frames = list(CausalMerge(dict(A=iter([event('A', 5, 1, known=20)]), B=iter([event('B', 10, 1)])),
            required_books=['A', 'B'], max_age_ms=100, max_skew_ms=100, missing_policy='mark_invalid'))
        self.assertEqual([f.event.stream for f in frames], ['B', 'A'])
        self.assertEqual([b.stream for b in frames[0].books], ['B'])


class AckTests(unittest.TestCase):
    def sources(self, consumed=None):
        consumed = consumed or {}
        return {name: iter([e for e in [event(name, 10+i, i) for i in range(20)]
                           if int(e.cursor.split(':')[1]) > int(consumed.get(name, name+':-1').split(':')[1])])
                for name in ('A', 'B')}

    def open(self, *, checkpoint=None, size=65536):
        return IncrementalReplay(self.sources(None if checkpoint is None else checkpoint['consumed']),
            config=config(size), checkpoint=checkpoint, initial_books=[event('A', 9, 99), event('B', 9, 99)])

    def ack(self, replay, batch):
        return replay.ack(batch.batch_id, engine_checkpoint=engine_state(),
                          output_commit=dict(run_id='test', sequence=batch.sequence, sha256='b'*64))

    def test_ack_blocks_read_ahead_and_preserves_open_engine_state(self):
        with self.open() as replay:
            batch = next(replay)
            with self.assertRaisesRegex(IncrementalContractError, 'ACK_REQUIRED'):
                next(replay)
            with self.assertRaises(IncrementalContractError):
                replay.ack('wrong', engine_checkpoint=engine_state(), output_commit={})
            checkpoint = self.ack(replay, batch)
            self.assertEqual(checkpoint['engine']['orders'][0]['id'], 'OPEN_ACROSS_CHUNKS')
            self.assertEqual(checkpoint['sequence'], 1)
            self.assertIn('MUST_ATOMICALLY', checkpoint['durability'])

    def test_crash_after_fetch_does_not_advance_acked_cursor(self):
        with self.open() as replay:
            first = next(replay)
            checkpoint = self.ack(replay, first)
            fetched = next(replay)
            expected = [f.event.cursor for f in fetched.frames]
            self.assertEqual(checkpoint, replay.last_checkpoint)
        with self.open(checkpoint=checkpoint) as resumed:
            self.assertEqual([f.event.cursor for f in next(resumed).frames], expected)

    def test_full_vs_chunked_resume_identical_input_and_fixture_results(self):
        def consume(replay):
            rows, output, checkpoint = [], [], None
            for batch in replay:
                self.assertLessEqual(batch.accounted_bytes, replay.max_bytes)
                rows += [f.event.cursor for f in batch.frames]
                output += [sum(b.bids[0][1] for b in f.books) for f in batch.frames]
                checkpoint = self.ack(replay, batch)
            return rows, output, checkpoint
        whole, outputs, _ = consume(self.open(size=8*1024**2))
        small, values, _ = consume(self.open())
        self.assertEqual(whole, small)
        self.assertEqual(outputs, values)
        with self.open() as replay:
            batch = next(replay)
            first = [f.event.cursor for f in batch.frames]
            checkpoint = self.ack(replay, batch)
        tail, _, _ = consume(self.open(checkpoint=checkpoint))
        self.assertEqual(first+tail, whole)

    def test_checkpoint_tamper_request_or_output_commit_mismatch(self):
        with self.open() as replay:
            batch = next(replay)
            checkpoint = self.ack(replay, batch)
        changed = copy.deepcopy(checkpoint)
        changed['engine']['orders'] = []
        with self.assertRaisesRegex(IncrementalContractError, 'integrity'):
            self.open(checkpoint=changed)
        with self.assertRaisesRegex(IncrementalContractError, 'config'):
            self.open(checkpoint=checkpoint, size=8*1024**2)
        with self.open() as replay:
            batch = next(replay)
            with self.assertRaisesRegex(IncrementalContractError, 'COMMIT_MISMATCH'):
                replay.ack(batch.batch_id, engine_checkpoint=engine_state(),
                           output_commit=dict(run_id='other', sequence=1, sha256='a'*64))

    def test_reader_has_no_engine_or_provider_dependency(self):
        import loaders.okx_adapter as module
        self.assertNotIn('quantbt', module.__dict__)
        self.assertNotIn('requests', module.__dict__)


if __name__ == '__main__':
    unittest.main()
