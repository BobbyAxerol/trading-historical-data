"""Pure regression fixtures; no runtime authority, provider or admission."""
from copy import deepcopy
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4fit_authority as a, f4gap_authority as old
from tools.okx_overnight import f4finish_fit as fit, f4_calendar_forecast as cal
from tools.okx_overnight import f4fit_renewal as renewal, f4r_context as context


class Accounting(unittest.TestCase):
    def args(self):
        value=dict(cpu_millis=1000,read_bytes=1024,output_bytes=1024,requests=1,
            response_bytes=1024,wall_millis=1000,temp_peak_bytes=1024)
        return dict(finite_cycles=dict(value),modes={m:dict(worker=dict(value),
            transaction=dict(value),evidence_sha256='a'*64) for m in cal.MODES},
            prep=a.PRICING_PREP,finalization=dict(value),now_ms=a.FIRST*1000,authority=a)

    def test_network_ceiling_is_not_inherited_usage(self):
        self.assertEqual((a.RETAINED['requests'],a.RETAINED['response_bytes']),(11,191668))
        self.assertEqual({k:a.RETAINED[k] for k in ('cpu_millis','read_bytes','output_bytes')},
            {k:old.RETAINED[k] for k in ('cpu_millis','read_bytes','output_bytes')})
        self.assertEqual(fit.screen(**self.args())['status'],'FIT_NOT_ADMISSION')

    def test_new_get_and_response_caps_are_both_checked(self):
        for field in ('requests','response_bytes'):
            args=self.args();args['finite_cycles'][field]=a.NEW[field]+1
            result=fit.screen(**args)
            self.assertIn('new_inclusive.'+field,result['exceeded_fields'])
            with self.assertRaises(Exception):fit.require_fit(result,authority=a)

    def test_original_caps_and_old_prep_are_not_mutated(self):
        self.assertEqual(a.NEW,old.NEW)
        self.assertEqual(a.FINITE_CAPS,old.FINITE_CAPS)
        self.assertEqual(a.WHOLE_CAPS,old.WHOLE_CAPS)
        self.assertNotEqual(a.TOKEN,old.TOKEN)
        self.assertEqual(a.WORKER_TOKEN,old.WORKER_TOKEN)
        self.assertEqual(a.PRICING_PREP,{k:old.PRICING_PREP[k]+a.PREP[k] for k in a.PREP})

    def test_authority_has_no_unapproved_free_fields(self):
        body=dict(a.expected(),source_sha256='a'*64,parent_authority_sha256='b'*64,
            manifest_bridge_sha256='c'*64,predecessor_proof_sha256='d'*64)
        a.validate(body)
        for field in ('first_epoch','prep_end_epoch','deadline_epoch','dated_day','dated_read_cap_bytes'):
            wrong=deepcopy(body);wrong[field]+=1
            with self.assertRaises(Exception):a.validate(wrong)

    def test_dated_read_cap_does_not_leak_into_next_day(self):
        zero=dict.fromkeys(cal.CAPS,0);big=dict(zero,read_bytes=260*1024**3,wall_millis=1000)
        start=a.DATED_DAY*cal.DAY+12*3600000
        args=dict(finite=big,modes={m:dict(zero,wall_millis=1000) for m in cal.MODES},
            finalization=zero,now_ms=start,prep_wall_millis=0,deadline_ms=start+cal.DAY,
            current_day_charged=zero,caps=a.DAY_CAPS,
            dated_caps={a.DATED_DAY:dict(a.DAY_CAPS,read_bytes=a.DATED_READ)})
        self.assertEqual(cal.pack(**args)['status'],'FORECAST_PACKABLE_NOT_ADMISSION')
        args.update(now_ms=start+cal.DAY,deadline_ms=start+2*cal.DAY)
        self.assertEqual(cal.pack(**args)['status'],'FORECAST_NO_COMPLETE_PACKING')

    def test_new_context_has_unique_prep_but_same_unused_market_stage(self):
        from tools.okx_overnight import f4_production18_native as native
        with patch.dict('os.environ',{context.KEY:context.FIT_NAME}):
            selected=context.context()
            self.assertEqual(selected['root'].name,a.ROOT_NAME)
            self.assertEqual(selected['native_pair'],('native-62-2g','native-63-1g'))
            self.assertEqual(selected['worker_token'],old.WORKER_TOKEN)
            from tools.okx_overnight import f4_production18_runtime as runtime
            with patch.object(runtime,'CONTEXT',selected):
                self.assertEqual(runtime.container_name('canary'),'primus-hmd-okx-f4-fit-final-stage8-canary')
            with patch.object(native,'CONTEXT',selected):
                for attempt,memory in ((62,1),(63,2),(60,2),(61,1),(64,2)):
                    with self.assertRaises(AssertionError):native.folder_for(attempt,memory)

    def test_renewal_has_exact_twenty_requests_and_preserves_old_empty_proof(self):
        from tests.test_okx_f4gap_runtime import observations,NOW
        from tools.okx_overnight import f4gap_probe as probe
        records=observations();original=probe.source_proof(records,now_ms=NOW)
        latest=[r for r in records if r['variant']=='latest']
        value=renewal.proof(latest,now_ms=NOW,original=original)
        self.assertEqual(len(renewal.items()),20)
        self.assertEqual(value['old_source_empty_streams'],original['old_source_empty_streams'])
        self.assertTrue(value['renewal']['original_unused_window_forfeited'])
        self.assertFalse(value['source_history_complete'])
        self.assertFalse(value['consumer_released'])
        for wrong in (latest[:-1],latest+[latest[0]]):
            with self.assertRaises(Exception):renewal.proof(wrong,now_ms=NOW,original=original)

    def test_renewal_missing_bucket_or_stale_source_is_not_qualified(self):
        from tests.test_okx_f4gap_runtime import observations,NOW
        from tools.okx_overnight import f4gap_probe as probe
        records=observations();original=probe.source_proof(records,now_ms=NOW)
        latest=[r for r in records if r['variant']=='latest']
        latest[0]['timestamps_ms']=[];latest[0]['max_ms']=None
        with self.assertRaises(Exception):renewal.proof(latest,now_ms=NOW,original=original)
        latest=[r for r in observations() if r['variant']=='latest']
        with self.assertRaises(Exception):renewal.proof(latest,now_ms=NOW+40*60000,original=original)


if __name__=='__main__':unittest.main()
