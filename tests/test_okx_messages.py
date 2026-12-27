"""Synthetic transport regressions; never source-profile qualification."""
import base64
import json
from pathlib import Path
import unittest

from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_archive import OkxArchiveError, SourceProfileUnqualified
from loaders.okx_messages import CoreMessageReader, STATUS
from tests import test_okx_core30 as fixtures


@unittest.skipUnless(fixtures.ARROW, 'pinned image required')
class NativeMessageTests(unittest.TestCase):
    def setUp(self):
        fixtures.CoreTests.setUp(self)
        self.index = self.root/'native-index.json'
        atomic_json(self.index, dict(status=STATUS, instrument='BETH-ETH', segments=self.refs,
                                    consumer_released=False, replay_qualified=False))

    def reader(self):
        return CoreMessageReader(self.index, expected_sha256=sha(self.index), allowed_root=self.root)

    def request(self):
        return dict(start_ms=self.start+3, end_ms=self.start+86400000+27, target_bytes=1024)

    def rows(self, **kwargs):
        with self.reader() as reader:
            return [row for batch in reader.iter_messages(**kwargs) for row in batch.to_pylist()]

    def test_cross_day_resume_and_byte_layout_equality(self):
        expected = self.rows(**self.request())
        self.assertEqual(len(expected), 151)
        self.assertEqual(expected, self.rows(**dict(self.request(), target_bytes=8192)))
        with self.reader() as reader:
            iterator = reader.iter_messages(**self.request())
            prefix = next(iterator).to_pylist()
            token = reader.continuation
            iterator.close()
            self.assertIsNone(reader.reader)
        self.assertEqual(expected, prefix+self.rows(**dict(self.request(), target_bytes=2048, after=token)))

    def test_half_open_same_timestamp_projection_and_backing_bound(self):
        with self.reader() as reader:
            rows = []
            for batch in reader.iter_messages(start_ms=self.start+13, end_ms=self.start+14,
                                              columns=['row_offset'], target_bytes=1024):
                self.assertLessEqual(batch.get_total_buffer_size(), 1024)
                self.assertEqual(batch.schema.metadata[b'output_kind'], b'NATIVE_MESSAGES_NOT_BOOK_STATES')
                rows.extend(batch.column('row_offset').to_pylist())
            self.assertEqual(rows, [39, 40, 41])

    def test_binding_strict_input_and_cursor_limits(self):
        with self.reader() as reader:
            it = reader.iter_messages(**self.request()); next(it); token = reader.continuation; it.close()
        for changes in (dict(start_ms=True), dict(end_ms=self.start-1), dict(target_bytes=True),
                        dict(columns=[]), dict(columns=['row_offset', 'row_offset']),
                        dict(after='x'*8193), dict(after=''), dict(after=token, columns=['row_offset'])):
            with self.assertRaises(OkxArchiveError):
                self.rows(**dict(self.request(), **changes))
        payload = json.loads(base64.urlsafe_b64decode(token)); payload['segment'] = True
        with self.assertRaises(OkxArchiveError):
            self.rows(**dict(self.request(), after=base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()))

    def test_cancel_close_and_fail_closed_stateful(self):
        with self.reader() as reader:
            self.assertEqual(list(reader.iter_messages(**self.request(), cancelled=lambda: True)), [])
            self.assertEqual(reader.stats['files_opened'], 0)
            with self.assertRaises(SourceProfileUnqualified):
                reader.open_stateful_archive(dict(status='REPLAY_QUALIFIED'))
        reader = self.reader(); iterator = reader.iter_messages(**self.request()); next(iterator)
        reader.close(); self.assertEqual(list(iterator), []); self.assertIsNone(reader.reader)

    def test_missing_day_changed_result_index_and_part_rejected(self):
        doc = json.loads(self.index.read_text()); doc['segments'].reverse(); atomic_json(self.index, doc)
        with self.assertRaises(OkxArchiveError): self.reader()
        doc['segments'].reverse(); atomic_json(self.index, doc)
        with self.reader() as reader:
            atomic_json(self.index, dict(doc, note='changed'))
            with self.assertRaises(OkxArchiveError): list(reader.iter_messages(**self.request()))
        atomic_json(self.index, doc)
        result = Path(self.refs[0]['path']); daily = json.loads(result.read_text())
        part = Path(daily['part']['path'])
        with part.open('ab') as stream: stream.write(b'changed')
        with self.assertRaises(OkxArchiveError): self.rows(**self.request())
        atomic_json(result, dict(daily, rows=1))
        with self.assertRaises(OkxArchiveError): self.reader()

    def test_outside_coverage_and_forged_release_rejected(self):
        with self.assertRaisesRegex(OkxArchiveError, 'OUTSIDE_ACCEPTED_COVERAGE'):
            self.rows(**dict(self.request(), start_ms=self.start-1))
        doc = json.loads(self.index.read_text()); atomic_json(self.index, dict(doc, consumer_released=True))
        with self.assertRaises(SourceProfileUnqualified): self.reader()

    def test_part_outside_allowlisted_root_rejected(self):
        with self.assertRaises(OkxArchiveError):
            CoreMessageReader(self.index, expected_sha256=sha(self.index), allowed_root=self.root/'0')
