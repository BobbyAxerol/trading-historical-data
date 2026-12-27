"""Tiny stdlib-only metadata fixtures; no Arrow, collectors, network or runtime."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from collectors.okx.liquidity_pilot.public_snapshot import write_public_descriptor


class PublicMetadataTests(unittest.TestCase):
    def test_large_universe_has_small_descriptor_and_streaming_catalogue(self):
        series=[dict(dataset='rfq_leg',instrument='ETH-'+str(i)+'-'+'x'*100,bar=None,
                     rows=1,first_ms=100,last_ms=200) for i in range(8000)]
        report=dict(index={'path':'public/locator.sqlite'},coverage=series,rows=8000)
        self.assertGreater(len(json.dumps(report)),1024**2)
        with tempfile.TemporaryDirectory() as root:
            descriptor=write_public_descriptor(root,report)
            self.assertLess((Path(root)/'release.json').stat().st_size,4096)
            self.assertNotIn('coverage',descriptor)
            self.assertEqual(descriptor['coverage_summary']['rfq_leg']['rows'],8000)
            p=Path(root)/'coverage.jsonl'
            self.assertEqual(hashlib.sha256(p.read_bytes()).hexdigest(),descriptor['coverage_catalogue_reference']['sha256'])
            with p.open() as stream:self.assertEqual(sum(1 for _ in stream),8000)
            self.assertEqual(len(report['coverage']),8000)

    def test_empty_catalogue_fails_closed(self):
        with tempfile.TemporaryDirectory() as root,self.assertRaises(ValueError):
            write_public_descriptor(root,dict(index={'path':'public/locator.sqlite'},coverage=[]))
