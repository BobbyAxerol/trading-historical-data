"""Pure fresh-source and frozen-grid policy models; no runtime proof."""
from copy import deepcopy
from dataclasses import replace
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument
from tools.okx_overnight import f4gap_revalidation as r
from tools.okx_overnight.f4gap_probe import CORE5,KINDS,STEP
from tests.test_okx_f4gap_bootstrap import model


def fixture():
    w=model();windows=tuple(replace(w,frontier=replace(w.frontier,kind=kind,
        instrument=Instrument(base+'-USDT-SWAP','SWAP',base,'USDT')))
        for base in CORE5 for kind in KINDS)
    now=w.end_ms+120000
    records=[dict(variant='latest',kind=w.frontier.kind,inst_id=w.frontier.instrument.inst_id,
        timestamps_ms=list(reversed(range(w.start_ms,w.end_ms,STEP))),min_ms=w.start_ms,
        max_ms=w.end_ms-STEP,observed_ms=now,eof=False,coverage_accepted=False,
        rows=72,source_sha256='a'*64,wire_token='b'*64) for w in windows]
    return windows,records,now


class FreshRevalidation(unittest.TestCase):
    def test_exact_twenty_allowlisted_queries_no_old_end_or_new_probe(self):
        windows,records,now=fixture();plan=r.items(windows)
        self.assertEqual(len(plan),20);self.assertTrue(all('end' not in v['params'] for v in plan))
        proof=r.check(records,windows,now_ms=now)
        self.assertFalse(proof['new_probe_invocation']);self.assertFalse(proof['window_moved'])
        self.assertFalse(proof['consumer_released'])

    def test_missing_feature_instrument_or_duplicate_query_never_partial_commissioning(self):
        windows,records,now=fixture()
        for altered in (windows[:-1],windows+(windows[0],),windows[:-1]+(windows[0],)):
            with self.assertRaises(QualificationError):r.items(altered)
        for altered in (records[:-1],records[:-1]+(records[0:1])):
            with self.assertRaises(QualificationError):r.check(altered,windows,now_ms=now)

    def test_source_must_cover_same_frozen_six_hours_not_a_new_pretty_window(self):
        windows,records,now=fixture()
        for fault in ('grid','empty','clock','eof'):
            changed=deepcopy(records)
            if fault=='grid':changed[0]['timestamps_ms'].pop(1)
            elif fault=='empty':changed[0]['timestamps_ms']=[]
            elif fault=='clock':changed[0]['observed_ms']=now+1
            else:changed[0]['eof']=True
            with self.subTest(fault=fault),self.assertRaises(QualificationError):r.check(changed,windows,now_ms=now)

    def test_stale_watermark_stops_even_if_local_query_clock_is_new(self):
        windows,records,now=fixture()
        with self.assertRaisesRegex(QualificationError,'WATERMARK'):
            r.check(records,windows,now_ms=now+31*60000)

    def test_newer_native_watermark_may_revalidate_but_cannot_move_the_frozen_grid(self):
        windows,records,now=fixture();later=now+40*60000
        for record in records:
            record['max_ms']+=40*60000;record['observed_ms']=later
            record['timestamps_ms']+=list(range(windows[0].end_ms,record['max_ms']+STEP,STEP))
        proof=r.check(records,windows,now_ms=later)
        self.assertEqual(proof['bootstrap']['start_ms'],windows[0].start_ms)
        self.assertEqual(proof['bootstrap']['end_ms'],windows[0].end_ms)
