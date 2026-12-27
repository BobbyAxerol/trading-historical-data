"""Generated rolling-page regressions; no provider IO or execution authority.

The fixed six-hour bootstrap can age out of a 100 x 5m latest page even
when that page has a genuinely fresh watermark. Retained proof is not lost,
but it cannot authorize a moved grid or a second renewal.
"""
from copy import deepcopy
from dataclasses import replace
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument
from tools.okx_overnight import f4gap_revalidation as revalidation
from tools.okx_overnight.f4gap_bootstrap import Bootstrap
from tools.okx_overnight.f4gap_probe import CORE5, KINDS, STEP
from tools.okx_overnight.f_finish_f4_venue import Frontier, Window


def fixture(advance_steps):
    # Exact retained renewal interval; generated responses, NOT actual OKX data.
    end = 1795461000000
    start = end - 72 * STEP
    observed = end + 120000
    frontier = Frontier('open_interest', Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT'),
        start - 100 * STEP, start - 95 * STEP, 'a' * 64, 'b' * 64)
    spec = Bootstrap(start, end, end, observed, 'c' * 64)
    windows = tuple(Window(replace(frontier, kind=kind,
        instrument=Instrument(base + '-USDT-SWAP', 'SWAP', base, 'USDT')),
        start, end, spec) for base in CORE5 for kind in KINDS)
    watermark = end + advance_steps * STEP
    now = watermark + 120000
    stamps = list(reversed(range(watermark - 100 * STEP, watermark, STEP)))
    records = [dict(variant='latest', kind=w.frontier.kind,
        inst_id=w.frontier.instrument.inst_id, timestamps_ms=list(stamps),
        min_ms=min(stamps), max_ms=max(stamps), observed_ms=now,
        eof=False, coverage_accepted=False, rows=100,
        source_sha256='d' * 64, wire_token='e' * 64) for w in windows]
    return windows, records, now


class NightWindowLifetimeTests(unittest.TestCase):
    def test_28_steps_still_cover_original_grid_but_29_steps_do_not(self):
        windows, records, now = fixture(28)
        proof = revalidation.check(records, windows, now_ms=now)
        self.assertFalse(proof['window_moved'])
        windows, records, now = fixture(29)
        with self.assertRaisesRegex(QualificationError, 'FULL_FROZEN_GRID'):
            revalidation.check(records, windows, now_ms=now)

    def test_fresh_watermark_cannot_hide_an_eight_hour_old_fixed_grid(self):
        windows, records, now = fixture(96)
        self.assertEqual(min(r['max_ms'] + STEP for r in records), now - 120000)
        with self.assertRaisesRegex(QualificationError, 'FULL_FROZEN_GRID'):
            revalidation.check(records, windows, now_ms=now)

    def test_local_processing_time_does_not_restore_evicted_source_rows(self):
        windows, records, now = fixture(96)
        changed = deepcopy(records)
        for row in changed:
            row['observed_ms'] = now + STEP
        with self.assertRaisesRegex(QualificationError, 'FULL_FROZEN_GRID'):
            revalidation.check(changed, windows, now_ms=now + STEP)

    def test_retained_canary_bound_fits_only_with_late_renewal_not_before_qualification(self):
        # Conservative existing bounds: 3m prepare + one 7524.018s cycle.
        # A nominal full grid here is NOT proof of future exchange availability.
        delay = 180000 + 7524018
        steps = (delay + STEP - 1) // STEP
        windows, records, now = fixture(steps)
        self.assertFalse(revalidation.check(records, windows, now_ms=now)['window_moved'])
        # Keeping the same proof across both native and both matching bounds
        # would consume its 28-bar (140m) retention margin before the canary.
        delay += (2 * 660 + 1830 + 2430) * 1000
        windows, records, now = fixture((delay + STEP - 1) // STEP)
        with self.assertRaisesRegex(QualificationError, 'FULL_FROZEN_GRID'):
            revalidation.check(records, windows, now_ms=now)


if __name__ == '__main__':
    unittest.main()
