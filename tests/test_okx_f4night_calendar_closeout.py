"""Generated forecast regressions for the actual fixed-order calendar refusal."""
import unittest
from tools.okx_overnight import f4_calendar_forecast as calendar,n04_budget as d,f4bootstrap_night as policy


class NightCalendarCloseoutTests(unittest.TestCase):
    def args(self):
        cost=lambda wall:d.costs(wall_millis=wall)
        return dict(finite=cost(15048036),modes={
            'venue':cost(5907128),'eth-rest':cost(5888266),'eth-archive':cost(720000)},
            finalization=cost(1200000),now_ms=1795461510600,prep_wall_millis=180000,
            current_day_charged=d.costs(),split_finite=True,mode_order=calendar.MODES,
            caps=policy.DAY_CAPS,dated_caps=policy.DATED_CAPS)

    def test_financial_end_and_owner_auto_end_do_not_fit_original_order(self):
        for end in (1795561200000,1795575600000):
            with self.subTest(end=end):
                result=calendar.pack(**self.args(),deadline_ms=end)
                self.assertEqual(result['status'],'FORECAST_NO_COMPLETE_PACKING')
                self.assertFalse(result['may_start_work'])

    def test_hypothetical_later_end_is_not_a_grant(self):
        result=calendar.pack(**self.args(),deadline_ms=1795579200000)
        self.assertEqual(result['plan']['finish_ms'],1795577520000)
        self.assertEqual([s['name'] for s in result['plan']['steps']],
            ['canary','scheduled','venue','eth-rest','eth-archive','finalization'])
        self.assertFalse(result['may_start_work'])
        self.assertFalse(result['actual_timer_observations'])

    def test_permutation_cannot_stand_in_for_actual_fixed_order(self):
        args=self.args();args['mode_order']=None
        hypothetical=calendar.pack(**args,deadline_ms=1795561200000)
        self.assertEqual(hypothetical['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        names=[s['name'] for s in hypothetical['plan']['steps']]
        self.assertLess(names.index('eth-archive'),names.index('eth-rest'))
        self.assertNotEqual(names[2:5],list(calendar.MODES))
        self.assertFalse(hypothetical['may_start_work'])

    def test_current_clock_with_four_hour_proposed_prep_still_needs_later_end(self):
        args=self.args();args.update(now_ms=1795492893903,prep_wall_millis=4*60*60*1000)
        for end in (1795561200000,1795575600000):
            self.assertIsNone(calendar.pack(**args,deadline_ms=end)['plan'])
        report=calendar.pack(**args,deadline_ms=1795579200000)
        self.assertEqual(report['plan']['finish_ms'],1795577520000)
        self.assertFalse(report['may_start_work'])


if __name__=='__main__':unittest.main()
