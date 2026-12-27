"""Generated planning fixtures; not runtime receipts or qualified source."""
from copy import deepcopy
from datetime import datetime,timezone
import unittest

from tools.okx_overnight import f4_calendar_forecast as p


def instant(value):return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp()*1000)


class CalendarForecast(unittest.TestCase):
    def arguments(self):
        def cost(cpu,read,out,gets,response,wall):
            return dict(cpu_millis=cpu,read_bytes=read,output_bytes=out,
                requests=gets,response_bytes=response,wall_millis=wall)
        # Old authenticated-source reconstruction + the new daily wall fence.
        # These are model inputs, deliberately NOT current-source qualification.
        return dict(finite=cost(3638414,67988084808,3412066304,2700,857213580,13936838),
            modes={'venue':cost(1602444,39621057126,1681915904,246,32243958,5332752),
                'eth-rest':cost(1638096,33631757206,1681915904,164,273154212,5312878),
                'eth-archive':cost(140000,2214592512,37748736,0,0,720000)},
            finalization=cost(240000,2147483648,134217728,0,0,1200000),
            now_ms=instant('2026-11-19T08:30:00'),prep_wall_millis=5400000,
            deadline_ms=instant('2026-11-21T03:00:00'),current_day_charged={k:0 for k in p.CAPS})

    def test_whole_path_packs_in_three_dates_without_borrowing_or_settlement_discount(self):
        args=self.arguments();result=p.pack(**args)
        self.assertEqual(result['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        plan=result['plan'];self.assertEqual(len(plan['days']),3)
        self.assertLess(plan['finish_ms'],args['deadline_ms'])
        self.assertEqual(plan['steps'][0]['name'],'finite')
        self.assertEqual(plan['steps'][-1]['name'],'finalization')
        for step in plan['steps']:
            self.assertEqual(step['day'],step['start_ms']//p.DAY)
            self.assertLessEqual(step['end_ms'],(step['day']+1)*p.DAY)
        for cost in plan['days'].values():
            self.assertTrue(all(cost[k]<=p.CAPS[k] for k in p.CAPS))
        self.assertFalse(result['may_start_work']);self.assertFalse(result['source_qualified'])

    def test_old_fixed_end_does_not_fit_complete_forecast(self):
        args=self.arguments();args['deadline_ms']=instant('2026-11-20T03:00:00')
        self.assertEqual(p.pack(**args)['status'],'FORECAST_NO_COMPLETE_PACKING')

    def test_archive_observation_uses_real_daily_three_utc_calendar(self):
        plan=p.pack(**self.arguments())['plan']
        archive=next(step for step in plan['steps'] if step['name']=='eth-archive')
        self.assertEqual(archive['start_ms']%p.DAY,3*60*60*1000)
        self.assertEqual(p.next_calendar('eth-archive',instant('2026-11-20T03:00:01')),
            instant('2026-11-21T03:00:00'))

    def test_full_transaction_larger_than_daily_cap_is_not_split_into_chunks(self):
        args=self.arguments();args['finite']['read_bytes']=p.CAPS['read_bytes']+1
        self.assertEqual(p.pack(**args)['status'],'FORECAST_NO_COMPLETE_PACKING')

    def test_existing_charges_are_retained_and_can_block_first_day(self):
        args=self.arguments();args['current_day_charged']['read_bytes']=p.CAPS['read_bytes']
        result=p.pack(**args)
        self.assertEqual(result['status'],'FORECAST_NO_COMPLETE_PACKING')

    def test_pending_clock_never_crosses_midnight_and_calendar_wait_is_not_work(self):
        args=self.arguments();args['now_ms']=instant('2026-11-19T23:59:00')
        result=p.pack(**args)
        self.assertEqual(result['status'],'FORECAST_NO_COMPLETE_PACKING')
        self.assertEqual(p.next_calendar('venue',instant('2026-11-20T00:00:01')),
            instant('2026-11-20T00:30:00'))

    def test_invalid_unknown_negative_or_boolean_costs_refused(self):
        for key,value in (('requests',True),('cpu_millis',-1),('unexpected',0)):
            args=deepcopy(self.arguments());args['finite'][key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):p.pack(**args)


if __name__=='__main__':unittest.main()
