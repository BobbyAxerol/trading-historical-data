"""Native minute uses ORIGINAL capture/writer/SDK; generated input only."""
from dataclasses import replace
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer,project_delta
from tests.test_okx_finish_f4_nitro import generated,body


class NativeNitroMinuteTests(unittest.TestCase):
    def materialize(self,model):
        writer=_original_writer()
        writer(model.bridge.store,guard=lambda:None,force=True)

    def test_eight_native_minutes_signed_exact_source_audit_and_delta_writer(self):
        with generated(bar='1m') as model:
            bridge=model.bridge;page=bridge.next_page();bridge.capture(page)
            self.materialize(model)
            proof=bridge.audit_source(native=True)
            self.assertEqual(proof['rows'],8);self.assertTrue(proof['source_qualified_for_this_window'])
            result=project_delta(bridge,[],model.root/'delta',prefix='crypto/okx/liquidity/snapshot=minute',
                snapshot_id='minute-fixture',guard=lambda:None,charge=lambda *args:None)
            self.assertEqual(result['new_rows'],8);self.assertFalse(result['consumer_released'])
            self.assertEqual(bridge.window.request()[1]['bar'],'1m')
            self.assertIn('nitro_minute:',bridge.key)

    def test_missing_internal_minute_cannot_be_certified_by_minmax_or_boundary(self):
        with generated(bar='1m') as model:
            page=model.bridge.next_page();stamps=list(reversed(range(page.start_ms-60000,page.end_ms,60000)))
            stamps.remove(page.start_ms+3*60000);model.body=body(*stamps)
            model.bridge.capture(page);self.materialize(model)
            with self.assertRaisesRegex(QualificationError,'EXACT_REQUESTED'):
                model.bridge.audit_source(native=True)

    def test_minute_cadence_never_reuses_daily_binding_or_overwide_window(self):
        with generated(bar='1m') as model:
            page=model.bridge.window;daily=replace(page,kind='candles_1Dutc')
            with self.assertRaises(QualificationError):daily.request()
            with self.assertRaises(QualificationError):replace(page,end_ms=page.end_ms+60000).request()
            first=model.bridge.next_page();model.bridge.capture(first)
            calls=len(model.calls);model.bridge.recover(first)
            self.assertEqual(len(model.calls),calls)


if __name__=='__main__':unittest.main()
