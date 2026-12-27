from pathlib import Path
import tempfile
import unittest

from tools.okx_overnight.night_n2 import N2Error
from tools.okx_overnight.night_n2_venue import audit_page
from collectors.okx.venue_daily_v2 import VenueJournalDailyV2
from tests.test_okx_venue_journal import STAMP, DAY, candle, envelope, request


class PageAuditTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_source_exact_and_sparse_digest_not_null_padded_digest(self):
        with VenueJournalDailyV2(self.root/'journal', guard=lambda: None) as journal:
            binding = journal.window(request())
            journal.ingest(binding, envelope([candle()]), observed_ms=STAMP+DAY)
            window = dict(journal.state(binding)); window['_db'] = journal.db
            page = journal.db.execute('SELECT * FROM pages').fetchone(); charges = []
            rows, report = audit_page(journal.root, window, page, guard=lambda: None, charge=charges.append)
            self.assertEqual(len(rows), 1); self.assertEqual(report['source_rows'], 1)
            self.assertGreater(sum(charges), 0)
            self.assertEqual(rows[0]['quote_volume'], 360)

    def test_edited_source_is_not_accepted(self):
        with VenueJournalDailyV2(self.root/'journal', guard=lambda: None) as journal:
            binding = journal.window(request())
            journal.ingest(binding, envelope([candle()]), observed_ms=STAMP+DAY)
            window = dict(journal.state(binding)); window['_db'] = journal.db
            page = journal.db.execute('SELECT * FROM pages').fetchone()
            path = journal.root/page['raw_path']; path.write_bytes(path.read_bytes()+b' ')
            with self.assertRaisesRegex(N2Error, 'RAW_HASH_CHANGED'):
                audit_page(journal.root, window, page, guard=lambda: None, charge=lambda n: None)

    def test_conflicting_revision_blocks_instead_of_masking_it(self):
        with VenueJournalDailyV2(self.root/'journal', guard=lambda: None) as journal:
            binding = journal.window(request())
            journal.ingest(binding, envelope([candle()]), observed_ms=STAMP+DAY)
            journal.ingest(binding, envelope([candle(close='3002'), candle(STAMP-DAY)]), observed_ms=STAMP+DAY+1)
            window = dict(journal.state(binding)); window['_db'] = journal.db
            page = journal.db.execute('SELECT * FROM pages WHERE ordinal=1').fetchone()
            with self.assertRaisesRegex(N2Error, 'REVISION_COUNTS'):
                audit_page(journal.root, window, page, guard=lambda: None, charge=lambda n: None)


if __name__ == '__main__':
    unittest.main()
