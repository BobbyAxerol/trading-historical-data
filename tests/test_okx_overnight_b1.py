"""Pure synthetic B1 authority/transport/launch checks; NO host/runtime IO."""
import copy
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_deadline import effective_deadline
from collectors.okx.nonbook_t1 import INVENTORY
from collectors.okx.nonbook_transport import ArchiveDownloads, CEILINGS
from tools.okx_overnight import b1_authority as b, b1_control as c
from tools.okx_overnight.authority import DEADLINE
from tests.test_okx_nonbook_transport import BODY, URL, Opener


class B1Tests(unittest.TestCase):
    def setUp(self):
        self.now = 1794585600  #23:00VN: original N global has EXPIRED.
        self.amended = b.amendment(self.now)

    def validate(self, doc=None, now=None):
        return effective_deadline(1794468479.2531164, doc or self.amended,
            packet_sha256=b.ORIGINAL, inventory_sha256=INVENTORY, now=self.now if now is None else now)

    def test_b1_has_only_its_own_finite_clock_after_original_n_expired(self):
        self.assertGreater(self.now, DEADLINE)
        self.assertEqual(self.validate(), self.now+14400)
        self.assertFalse(self.amended['extends_other_n_phases'])
        self.assertEqual(b.amendment(b.LATEST-900)['deadline_epoch'], b.LATEST)
        for now in (b.LATEST-899, float('nan'), 0):
            with self.assertRaises(QualificationError): b.amendment(now)

    def test_no_quota_or_preparation_debit_can_be_lowered(self):
        for field, value in [('prior_cpu_seconds_charged',31510), ('prior_read_bytes_charged',b.READ_DEBIT-1),
                ('total_cpu_seconds',60001), ('total_output_bytes',49*b.GIB),
                ('total_get',601), ('max_starts',2), ('publication_allowed',True),
                ('extends_other_n_phases',True), ('old_budgets_reset',True)]:
            doc = copy.deepcopy(self.amended); doc[field] = value
            with self.subTest(field=field), self.assertRaises(QualificationError): self.validate(doc)

    def test_activation_and_terminal_reserves_are_not_renewable(self):
        for now in (self.now-1, self.amended['deadline_epoch']-60, float('nan')):
            with self.assertRaises(QualificationError): self.validate(now=now)
        bad = dict(self.amended, deadline_epoch=b.LATEST+1)
        with self.assertRaises(QualificationError): self.validate(bad)

    def test_all_actual_read_cpu_output_caps_fail_closed(self):
        facts = dict(now=self.now, amended=self.amended, cpu=31512, reads=b.READ_DEBIT, output=b.OUTPUT_DEBIT)
        b.fence(**facts)
        for key, value in [('cpu',59940), ('reads',64*b.GIB), ('output',48*b.GIB),
            ('now',self.amended['deadline_epoch']), ('reads',-1), ('cpu',float('nan'))]:
            with self.subTest(key=key), self.assertRaises(QualificationError): b.fence(**dict(facts, **{key:value}))

    def test_original_journal_binding_survives_only_separate_b1_amendment(self):
        # Original packet/deadline binding is identical across reopening;
        # monkeypatches below are ONLY the synthetic task's known pins/window.
        from collectors.okx.catalog import bucket_ms
        task = dict(logical_file_key='a'*64, module='1', inst_type='SWAP', scope='ETH-USDT',
            bucket_ms=int(bucket_ms('2026-11-01','1')), filename='fixture.zip',
            url_sha256=hashlib.sha256(URL.encode()).hexdigest())
        old = 1794468479.2531164
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)/'download'
            kwargs = dict(packet_sha256=b.ORIGINAL, inventory_sha256=INVENTORY,
                limits=dict(CEILINGS, interval_seconds=1.01, file_bytes=1024, response_bytes=8192),
                deadline_epoch=old, clock_domain='SYNTHETIC', guard=lambda:None)
            with ArchiveDownloads(root,[task],**kwargs,clock=lambda:old-100,monotonic=lambda:1) as ledger:
                ledger.capture(task['logical_file_key'],URL,opener=Opener())
                binding = ledger.db.execute('SELECT binding FROM meta').fetchone()
                before = ledger.summary()
            with ArchiveDownloads(root,[task],**kwargs,clock=lambda:self.now,monotonic=lambda:100,
                    deadline_amendment=self.amended) as ledger:
                self.assertEqual(ledger.db.execute('SELECT binding FROM meta').fetchone(), binding)
                self.assertEqual(ledger.summary(), before)
                self.assertEqual(ledger.recover(task['logical_file_key'])['bytes'],len(BODY))
                self.assertEqual(ledger.summary()['http_attempts'],1)

    def test_worker_is_no_image_build_no_source_bind_and_exact_envelope(self):
        argv = c.docker_argv('a'*64)
        self.assertEqual(argv[argv.index('--cpus')+1], '2')
        self.assertEqual(argv[argv.index('--memory')+1], '2g')
        self.assertEqual(argv[argv.index('--memory-swap')+1], '2g')
        self.assertEqual(argv[argv.index('--restart')+1], 'no')
        self.assertEqual(argv[argv.index('--pull')+1], 'never')
        self.assertNotIn('build', argv); self.assertNotIn('--privileged', argv)
        self.assertIn('--read-only', argv); self.assertIn('no-new-privileges', argv)
        mounts = [argv[i+1] for i,v in enumerate(argv) if v == '--mount']
        self.assertEqual(sum('dst=/lease' in v for v in mounts),5)
        self.assertFalse(any('src=/srv/primus/src' in v for v in mounts))
        self.assertIn('/n/n01-b1-source.zip',argv[-1])

    def test_queue_never_admits_through_r2_v03_gap(self):
        doc = dict(Image=c.IMAGE, RestartCount=0,
            State=dict(Running=True, OOMKilled=False, Dead=False, Paused=False, Restarting=False, Error=''))
        with patch.object(c,'inspect',return_value=doc), patch.object(Path,'read_bytes',
            return_value=encoded(dict(source_zip_sha256=c.PREDECESSORS[0][2]))), \
            patch.object(c,'sha',return_value=c.PREDECESSORS[0][2]):
            self.assertIsNone(c.settled())

    def test_bootstrap_rejects_zip_escape_and_bounds_before_extract(self):
        code = c.bootstrap('tools.okx_overnight.b1_worker')
        self.assertLess(code.index('4194304'),code.index('extractall'))
        self.assertLess(code.index("'..' not in"),code.index('extractall'))
        self.assertIn('hashlib.sha256', code)


if __name__ == '__main__': unittest.main()
