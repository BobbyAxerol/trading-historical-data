"""Generated UTC arithmetic fixtures, NOT fresh native/runtime qualification."""
from copy import deepcopy
from datetime import datetime,timezone
import json
import unittest

from tests import test_okx_finish_f4_whole_fit as legacy
from tools.okx_overnight import f4_calendar_forecast as calendar
from tools.okx_overnight import f4_m4_day as day
from tools.okx_overnight import f_finish_f4_whole_fit as fit
from tools.okx_overnight import f4_transaction_costs as tx


def stamp(value):
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp()*1000)


class UTCAdmission(unittest.TestCase):
    def setUp(self):
        fixture=legacy.WholeFitTests();fixture.setUp();fixture.current_matching_old()
        self.terms=fixture.terms;self.pins=fixture.pins
        # Exact quantities from the observed STOP; all evidence pins here are
        # GENERATED. This tests arithmetic, never authenticates those receipts.
        original_price=dict(cpu_millis=4828012,read_bytes=91317995744,
            output_bytes=3412066304,requests=2700,response_bytes=857213580,
            wall_millis=15036512,temp_peak_bytes=1669332992)
        for name,cpu,read,output,wall,temp in (
                ('placement_acl_cas',150108,560,530,900000,515),
                ('scheduled_wait_heartbeat_alert',15000,80,3,900000,3),
                ('ongoing_integration_finalization',60000,64,6,600000,6)):
            self.terms[name]['cost'].update(cpu_millis=cpu,read_bytes=read*1024**2,
                output_bytes=output*1024**2,wall_millis=wall,temp_peak_bytes=temp*1024**2)
        self.terms['controller_kernel_backoff']['cost'].update(cpu_millis=50000,
            read_bytes=80*1024**2,output_bytes=16*1024**2,requests=1350,
            response_bytes=428606790,wall_millis=2400000,temp_peak_bytes=16*1024**2)
        # Fill the repeated generated venue envelope, not the fixed production
        # controller fence. These quantities are fixture inputs, not receipts.
        for field,total in original_price.items():
            self.terms['venue_maximum_native']['cost'][field]+=total//2-sum(
                t['cost'][field] for t in self.terms.values())
            self.assertGreaterEqual(self.terms['venue_maximum_native']['cost'][field],0)
        self.contract=tx.build(terms=self.terms,pins=self.pins,watermark=True)
        self.price=self.contract['full_price']
        self.clock=stamp('2026-11-25T09:30:00')
        self.deadline=stamp('2026-11-29T07:05:08')
        self.charged=dict(cpu_millis=100000,read_bytes=67108864,
            output_bytes=33554432,requests=20,response_bytes=99432,wall_millis=22528)
        self.remaining={k:calendar.CAPS[k]-self.charged[k] for k in calendar.CAPS}
        self.financial={k:10**15 for k in fit.costs()}

    def report(self,**changes):
        args=dict(terms=self.terms,pins=self.pins,scope=deepcopy(fit.SCOPE),
            f4_remaining=self.financial,whole_remaining=self.financial,
            temp_cap_bytes=4*1024**3,
            **fit.utc_arguments(terms=self.terms,pins=self.pins,
                transactions=tx.build(terms=self.terms,pins=self.pins,watermark=True),
                caps=calendar.CAPS,remaining=self.remaining,
                now_ms=self.clock,deadline_ms=self.deadline))
        args.update(changes)
        return fit.screen(**args)

    def test_actual_two_day_shape_preserves_full_price_floor_and_day_cap(self):
        result=self.report();fit.require_fit(result)
        self.assertEqual(result['schema'],fit.UTC_SCHEMA)
        self.assertEqual(result['priced_subset_with_margin'],self.price)
        self.assertEqual(result['uncertainty_multiplier'],2)
        steps=result['utc_day_plan']['steps']
        self.assertEqual([s['name'] for s in steps],['canary','scheduled'])
        self.assertEqual([s['day'] for s in steps],[self.clock//calendar.DAY,self.clock//calendar.DAY+1])
        self.assertEqual(result['original_price_floor'],self.contract['original_price_floor'])
        self.assertGreater(self.price['cpu_millis'],result['original_price_floor']['cpu_millis'])
        for cost in result['utc_day_plan']['days'].values():
            self.assertTrue(all(cost[k]<=calendar.CAPS[k] for k in calendar.CAPS))
        for key in ('worker_admitted','consumer_released','updater_commissioned','old_costs_reset'):
            self.assertFalse(result[key])

    def test_legacy_gate_is_still_fail_closed_for_same_two_day_price(self):
        result=self.report(utc_day_plan=None)
        self.assertEqual(result['schema'],fit.SCHEMA)
        self.assertIn('shared_day.read_bytes',result['exceeded_fields'])
        self.assertIn('shared_day.wall_millis',result['exceeded_fields'])
        with self.assertRaises(RuntimeError):fit.require_fit(result)

    def test_roundtrip_json_preserves_recomputable_report(self):
        value=json.loads(json.dumps(self.report()))
        fit.require_fit(value)
        self.assertEqual(value,self.report())

    def test_all_six_actual_charges_are_retained(self):
        result=self.report();plan=result['utc_day_plan'];first=plan['steps'][0]
        self.assertEqual(plan['current_day_charged'],self.charged)
        for key in calendar.CAPS:
            self.assertEqual(plan['days'][str(first['day'])][key],
                self.charged[key]+first['bound'][key])

    def test_future_plan_does_not_admit_work_on_exhausted_current_day(self):
        self.remaining={k:0 for k in calendar.CAPS}
        result=self.report();fit.require_fit(result)
        first=result['utc_day_plan']['steps'][0]
        self.assertGreater(first['start_ms'],self.clock)
        self.assertFalse(day.fits(first['bound'],self.remaining,
            now_ms=self.clock,deadline_ms=self.deadline))
        self.assertFalse(result['worker_admitted'])

    def test_current_ledger_and_wall_cannot_be_refunded_by_a_plan(self):
        for key in calendar.CAPS:
            result=self.report()
            result['remaining']['shared_day'][key]+=1
            with self.subTest(key=key),self.assertRaises(RuntimeError):fit.require_fit(result)

    def test_each_transaction_must_fit_day_not_only_combined_financial_budget(self):
        self.terms['venue_maximum_native']['cost']['read_bytes']=calendar.CAPS['read_bytes']+1
        with self.assertRaisesRegex(Exception,'SINGLE_ATTRIBUTED_TRANSACTION'):
            self.report()

    def test_low_finite_or_whole_headroom_still_stops(self):
        for name in ('f4_remaining','whole_remaining'):
            result=self.report(**{name:{**self.financial,'cpu_millis':1}})
            self.assertEqual(result['status'],'STOP_PRICED_SUBSET_EXCEEDS_CAP')
            with self.assertRaises(RuntimeError):fit.require_fit(result)

    def test_unknown_or_unqualified_price_cannot_be_hidden_by_calendar(self):
        for name in fit.REQUIRED:
            terms=deepcopy(self.terms);terms[name]['qualified']=False
            with self.subTest(name=name),self.assertRaises(RuntimeError):self.report(terms=terms)

    def test_forged_plan_status_bounds_cost_dates_or_charges_fail(self):
        for path,value in ((('status',),'FORECAST_NO_COMPLETE_PACKING'),
                (('steps',0,'bound','read_bytes'),1),
                (('steps',0,'day'),1),
                (('finite','requests'),1),
                (('current_day_charged','requests'),0),
                (('may_start_work',),True)):
            result=self.report();node=result['utc_day_plan']
            for key in path[:-1]:node=node[key]
            node[path[-1]]=value
            with self.subTest(path=path),self.assertRaises(RuntimeError):fit.require_fit(result)

    def test_missing_plan_and_schema_downgrade_fail(self):
        for method in ('missing','null','downgrade'):
            result=self.report()
            if method=='missing':del result['utc_day_plan']
            elif method=='null':result['utc_day_plan']=None
            else:result['schema']=fit.SCHEMA
            with self.subTest(method=method),self.assertRaises(RuntimeError):fit.require_fit(result)

    def test_short_deadline_cannot_be_extended_or_ignored(self):
        self.deadline=self.clock+3600000
        result=self.report()
        self.assertIn('calendar.no_complete_utc_packing',result['exceeded_fields'])
        self.assertIn('deadline.wall_millis',result['exceeded_fields'])
        with self.assertRaises(RuntimeError):fit.require_fit(result)

    def test_canary_and_scheduled_never_cross_midnight_or_closeout_guard(self):
        self.clock=stamp('2026-11-25T23:59:00')
        result=self.report();fit.require_fit(result)
        for step in result['utc_day_plan']['steps']:
            self.assertEqual(step['start_ms']//calendar.DAY,step['day'])
            self.assertLessEqual(step['end_ms']+180000,(step['day']+1)*calendar.DAY)

    def test_scheduled_mode_keeps_two_cycle_financial_debit_without_replaying_canary(self):
        args=fit.utc_arguments(terms=self.terms,pins=self.pins,transactions=self.contract,
            caps=calendar.CAPS,remaining=self.remaining,
            now_ms=self.clock,deadline_ms=self.deadline,first_mode='scheduled')
        result=self.report(**args);fit.require_fit(result)
        self.assertEqual([s['name'] for s in result['utc_day_plan']['steps']],['scheduled'])
        self.assertEqual(result['priced_subset_with_margin'],self.price)

    def test_today_dated_grant_cannot_be_moved_to_tomorrow(self):
        cap=dict(calendar.CAPS,read_bytes=80*1024**3)
        args=fit.utc_arguments(terms=self.terms,pins=self.pins,transactions=self.contract,caps=cap,
            remaining={k:cap[k]-self.charged[k] for k in cap},
            now_ms=self.clock,deadline_ms=self.deadline)
        result=self.report(**args);fit.require_fit(result)
        self.assertEqual(set(result['utc_day_plan']['dated_caps']),{str(self.clock//calendar.DAY)})
        plan=result['utc_day_plan'];plan['dated_caps'][str(self.clock//calendar.DAY+1)]=cap
        with self.assertRaises(RuntimeError):fit.require_fit(result)

    def test_rounding_is_up_and_contract_does_not_share_mutable_bounds(self):
        full={k:3 for k in calendar.CAPS};original=deepcopy(full)
        value=calendar.finite_transactions(full)
        self.assertEqual(value['canary'],{k:2 for k in calendar.CAPS})
        value['canary']['requests']=0
        self.assertEqual(value['scheduled']['requests'],2)
        self.assertEqual(full,original)

    def test_forecast_and_admission_use_identical_cycle_bounds(self):
        result=self.report();bounds=result['utc_day_plan']['transaction_bounds']
        zero={k:0 for k in calendar.CAPS}
        forecast=calendar.pack(finite={k:self.price[k] for k in calendar.CAPS},
            modes={mode:dict(zero) for mode in calendar.MODES},finalization=zero,
            now_ms=self.clock,prep_wall_millis=0,deadline_ms=self.deadline,
            current_day_charged=self.charged,split_finite=True,finite_costs=self.contract)
        self.assertEqual(forecast['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        for step in forecast['plan']['steps'][:2]:self.assertEqual(step['bound'],bounds[step['name']])

    def test_invalid_clock_mode_charge_and_duplicate_dates_are_refused(self):
        base=dict(finite={k:self.price[k] for k in calendar.CAPS},now_ms=self.clock,
            deadline_ms=self.deadline,current_day_charged=self.charged)
        for change in (dict(now_ms=True),dict(first_mode='latest'),
                dict(current_day_charged={**self.charged,'requests':-1}),
                dict(dated_caps={self.clock//calendar.DAY:calendar.CAPS,
                    str(self.clock//calendar.DAY):calendar.CAPS})):
            with self.subTest(change=change),self.assertRaises(ValueError):
                calendar.finite_plan(**{**base,**change})

    def test_source_lifetime_uses_asymmetric_canary_not_half_all_completion_work(self):
        from tools.okx_overnight.f4window_control import lifetime
        prices=dict(finite_price=self.price,transactions=self.contract)
        result=lifetime(prices)
        self.assertEqual(result['prepare_and_canary_bound_millis'],
            180000+self.contract['cycles']['canary']['wall_millis'])
        self.assertLess(result['prepare_and_canary_bound_millis'],28*300000)
        with self.assertRaises(Exception):lifetime(dict(finite_price=self.price))


if __name__=='__main__':unittest.main()
