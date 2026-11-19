"""Generated M4 split-day arithmetic, not actual qualification or admission."""
from unittest import TestCase
from unittest.mock import patch
from tools.okx_overnight import f4_m4_day as d,f4_calendar_forecast as calendar,f4r_context as c
from tests import test_okx_f4_calendar_forecast as prior
instant=prior.instant


class M4DayTests(TestCase):
    def test_half_is_independent_ceiling_and_full_price_is_not_mutated(self):
        full={k:3 for k in d.daily.CAPS};half=d.cycle_price(full)
        self.assertEqual(half,{k:2 for k in full});self.assertEqual(set(full.values()),{3})

    def test_unknown_or_negative_day_cost_is_not_a_zero(self):
        for key in d.daily.CAPS:
            for value in (True,-1,None):
                full={k:0 for k in d.daily.CAPS};full[key]=value
                with self.subTest(key=key,value=value),self.assertRaises(ValueError):d.cycle_price(full)

    def test_scheduled_wait_and_entire_work_must_fit_before_midnight(self):
        cost={k:0 for k in d.daily.CAPS};cost['wall_millis']=1000
        clock=instant('2026-11-19T23:59:00');end=instant('2026-11-22T03:00:00')
        self.assertFalse(d.fits(cost,dict(d.daily.CAPS),now_ms=clock,deadline_ms=end,delay_ms=600000))

    def test_retained_old_full_hold_forces_scheduled_to_next_day_without_credit(self):
        args=prior.CalendarForecast.arguments(self)
        args.update(now_ms=instant('2026-11-19T12:00:00'),prep_wall_millis=180000,
            deadline_ms=instant('2026-11-22T03:00:00'),split_finite=True)
        args['current_day_charged'].update(cpu_millis=1814984,read_bytes=33994040240,
            output_bytes=1706033152,wall_millis=6948266)
        result=calendar.pack(**args);self.assertEqual(result['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        plan=result['plan'];self.assertEqual(len(plan['steps']),6)
        first,second=plan['steps'][:2]
        self.assertEqual((first['name'],second['name']),('canary','scheduled'))
        self.assertEqual(first['day'],args['now_ms']//calendar.DAY)
        self.assertGreater(second['day'],first['day'])
        self.assertGreaterEqual(second['start_ms']-first['end_ms'],600000)
        for total in plan['days'].values():self.assertTrue(all(total[k]<=calendar.CAPS[k] for k in total))
        self.assertFalse(result['may_start_work'])

    def test_day_budget_does_not_claim_paid_canary_credit(self):
        full={k:0 for k in d.daily.CAPS};full.update(cpu_millis=3600000,read_bytes=67988080480,
            output_bytes=3412066304,wall_millis=13896532,requests=2700,response_bytes=857213580)
        half=d.cycle_price(full);remaining={k:d.daily.CAPS[k]-half[k]*2 for k in full}
        self.assertFalse(d.fits(half,remaining,now_ms=instant('2026-11-19T12:00:00'),
            deadline_ms=instant('2026-11-22T03:00:00')))

    def test_explicit_m4_context_uses_new_stage3_and_exact_pair(self):
        for name,pair in ((c.COMPLETE_M4_NAME,('native-28-2g','native-29-1g')),
                (c.COMPLETE_M4_CORRECTED_NAME,('native-30-2g','native-31-1g'))):
            with patch.dict('os.environ',{c.KEY:name}):
                value=c.context();self.assertEqual(value['native_pair'],pair)
                self.assertEqual(value['stage'].name,'f4-stage-3')
                self.assertEqual(value['root'].name,'f4complete-m4-20261119-v1')
                self.assertEqual(value['deadline'],1795316400)
