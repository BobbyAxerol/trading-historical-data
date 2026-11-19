"""Pure generated COMPLETE context/budget/calendar; no runtime access."""
import os
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4r_context as c,f4complete_authority as a
from tools.okx_overnight import f4complete_preflight as p,f4finish_preflight as floor
from tools.okx_overnight import f4finish_fit as fit,n2_services as n
from tools.okx_overnight import f4_production18_protocol as protocol
from tests import test_okx_f4_calendar_forecast as calendar_fixture


class CompletePipeline(unittest.TestCase):
    def test_both_pairs_explicit_same_unused_market_and_fixed_prep_clock(self):
        for name,pair in ((c.COMPLETE_NAME,('native-18-2g','native-19-1g')),
                (c.COMPLETE_CORRECTED_NAME,('native-20-2g','native-21-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                context=c.context()
                self.assertEqual(context['native_pair'],pair)
                self.assertEqual(context['stage'],c.CONTROL/'f4-stage-2')
                self.assertEqual(context['root'],c.CONTROL/'f4complete-20261119-v1')
                self.assertEqual(context['prep_end'],a.PREP_END)
                self.assertEqual(context['deadline'],a.DEADLINE)
                self.assertEqual(n.transaction_wall_seconds('venue'),6000)
                self.assertEqual(n.worker_profile('venue')['wall_seconds'],3600)
                self.assertEqual(n.worker_profile('venue')['memory_bytes'],1024**3)
                self.assertEqual(n.transaction_wall_seconds('eth-archive'),3600)
                command=protocol.system_metadata_bootstrap('/tmp/generated.zip','a'*64,context_name=name)
                compile(command,'<generated-only>','exec')
                self.assertLess(command.index(name),command.index('importlib.import_module'))

    def test_native_cannot_borrow_old_starts_or_wrong_memory(self):
        from tools.okx_overnight import f4_production18_native as native
        with patch.object(native,'CONTEXT',dict(name=c.COMPLETE_NAME)):
            for number,memory in ((18,2),(19,1),(20,2),(21,1)):
                self.assertEqual(native.folder_for(number,memory).name,'native-%d-%dg'%(number,memory))
                with self.assertRaises(AssertionError):native.folder_for(number,3-memory)
            for number in (12,14,16,22):
                with self.assertRaises(AssertionError):native.folder_for(number,2)

    def test_all_installed_bootstraps_propagate_explicit_context_before_import(self):
        from tools.okx_overnight import f4_production18_install as installed
        for name in c.COMPLETE_CONTEXTS:
            with patch.dict(os.environ,{c.KEY:name}):
                for raw in (installed.root_bootstrap('a'*64).decode(),
                        installed.bobby_command('venue',dict(source_zip_sha256='a'*64))[-1],
                        protocol.ongoing_bootstrap('f4-ongoing/'+'a'*64,'b'*64)[-1]):
                    compile(raw,'<context-propagation>','exec')
                    self.assertLess(raw.index(name),raw.index('from tools.okx_overnight.'))
                self.assertIn('TimeoutStartSec=6060',n.service('venue'))

    def test_correction_cannot_adopt_any_other_or_generated_zip(self):
        from tools.okx_overnight.f4complete_correction import defect
        for raw in (b'not a zip',b'',None):
            with self.assertRaises(ValueError):defect(raw)

    def prices(self):
        args=calendar_fixture.CalendarForecast().arguments()
        def seven(value):return dict(value,temp_peak_bytes=128*1024**2)
        return args,dict(finite_price=seven(args['finite']),modes={k:dict(
            worker=seven(dict(v,cpu_millis=min(v['cpu_millis'],100000),wall_millis=min(v['wall_millis'],3000000))),
            transaction=seven(v),evidence_sha256='a'*64) for k,v in args['modes'].items()},
            prep_debit=a.PREP,finalization=seven(args['finalization']))

    def test_complete_forecast_counts_all_old_debits_and_full_calendar(self):
        args,prices=self.prices()
        result=p.calendar_fit(prices,now_ms=args['now_ms'],charged=args['current_day_charged'],
            prep_wall_millis=args['prep_wall_millis'])
        report=result['price_fit'];self.assertEqual(report['status'],'FIT_NOT_ADMISSION')
        self.assertEqual(report['inclusive_new_price']['cpu_millis'],9258954)
        self.assertEqual(report['cumulative_old_debit'],a.RETAINED)
        self.assertEqual(result['calendar']['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        self.assertFalse(result['calendar']['may_start_work'])
        fit.require_fit(report,authority=a)
        report['inclusive_new_price']['cpu_millis']-=1
        with self.assertRaises(Exception):fit.require_fit(report,authority=a)

    def test_legacy_known_cap_stop_preserved_complete_floor_is_not_fit(self):
        with self.assertRaises(Exception):floor.require_possible()
        value=floor.require_possible(policy=a)
        self.assertEqual(value['status'],'UNKNOWN_NOT_FIT')
        self.assertFalse(value['may_start_native']);self.assertFalse(value['may_start_market'])

    def test_existing_day_consumption_can_refuse_whole_path(self):
        args,prices=self.prices();charged=dict(args['current_day_charged'],read_bytes=p.daily.CAPS['read_bytes'])
        with self.assertRaises(Exception):p.calendar_fit(prices,now_ms=args['now_ms'],charged=charged,
            prep_wall_millis=args['prep_wall_millis'])


if __name__=='__main__':unittest.main()
