"""Pure exact-plan admission tests; no source/native/host commissioning claim."""
from dataclasses import asdict,replace
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest,PATHS
from collectors.okx.venue_bars import DAY,MINUTE
from tools.okx_overnight.f_finish_f4_core_window import bounded_window,span_limit
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_worker import wire_plan
from tests.test_okx_finish_f4_provenance import captured
from tests.test_okx_finish_f4_acceptance import START,CYCLE


class FrozenCoreTests(unittest.TestCase):
    def request(self):return HistoryRequest('index','ETH-USD',START,START+8*60000)

    def wire(self,model,request):
        return VenueWire(venue_windows=(),core_windows=(request,),pauses=model.wire.pauses,
            ledger=model.meter,root=model.wire.root,cycle=CYCLE,clock_ms=lambda:model.now,
            guard=lambda n:None,growth=lambda:4096,transport=model.wire.transport)

    def test_registration_binds_all_original_core_windows_without_implicit_range(self):
        request=self.request();plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],
            catalogue=[],spreads=[],core_windows=[asdict(request)])
        kwargs=dict(venue_windows=(),catalogue=(),spreads=(),native_pages=(),native_authenticate=None)
        wire_plan(plan,core_windows=(request,),**kwargs)
        for changed in ((),(replace(request,end_ms=request.end_ms+60000),)):
            with self.assertRaisesRegex(QualificationError,'FROZEN_CORE_WINDOWS'):
                wire_plan(plan,core_windows=changed,**kwargs)

    def test_exact_page_validation_denies_widening_other_identity_or_legacy_a1_before_get(self):
        request=self.request()
        with captured() as model:
            wire=self.wire(model,request);before=len(model.calls)
            wire._validate(PATHS['index'],request.params())
            wire._validate(PATHS['index'],request.params(request.end_ms-60000))
            bad=(dict(request.params(),after=str(request.end_ms+1)),dict(request.params(),instId='BTC-USD'),
                dict(request.params(),after=str(request.start_ms)))
            for params in bad:
                with self.assertRaises(QualificationError):wire._validate(PATHS['index'],params)
            with self.assertRaisesRegex(QualificationError,'FAILED_A1_LEGACY'):
                wire._validate(PATHS['mark'],HistoryRequest('mark','ETH-USDT-SWAP',START,request.end_ms).params())
            self.assertEqual(len(model.calls),before)

    def test_exact_core_path_keeps_original_global_revision_pause(self):
        from tools.okx_overnight.f_finish_f4_pauses import legacy_request_series
        with captured() as model:
            request=self.request();wire=self.wire(model,request)
            key=legacy_request_series(PATHS['index'],request.params())
            wire.pauses.pause(key,cycle=CYCLE,evidence_sha256='a'*64,reason='NATIVE_SOURCE_REVISION',
                observed_ms=model.now,now_ms=model.now)
            with self.assertRaises(QualificationError):wire._validate(PATHS['index'],request.params())

    def test_sparse_native_window_is_frozen_exactly_and_does_not_relax_grid_or_trade_bounds(self):
        for kind,identity in (('funding','ETH-USDT-SWAP'),('borrow','ETH')):
            request=HistoryRequest(kind,identity,START,START+14*DAY)
            with captured() as model:
                wire=self.wire(model,request);before=len(model.calls)
                wire._validate(PATHS[kind],request.params())
                self.assertEqual(len(model.calls),before)
                with self.assertRaises(QualificationError):self.wire(model,replace(request,end_ms=request.end_ms+1))
            self.assertTrue(bounded_window(request));self.assertEqual(span_limit(kind),14*DAY)
        for kind in ('index','trades','bars','mark'):
            self.assertEqual(span_limit(kind),300*MINUTE)
            self.assertFalse(bounded_window(HistoryRequest(kind,'ETH-USDT',START,START+301*MINUTE)))
        self.assertFalse(bounded_window(HistoryRequest('borrow','ETH',START,START)))

    def test_sparse_core_windows_still_deny_changed_identity_and_unfrozen_after(self):
        request=HistoryRequest('funding','ETH-USDT-SWAP',START,START+8*60*MINUTE+MINUTE)
        with captured() as model:
            wire=self.wire(model,request);before=len(model.calls)
            for params in (dict(request.params(),instId='BTC-USDT-SWAP'),
                    dict(request.params(),after=str(request.end_ms+1))):
                with self.assertRaises(QualificationError):wire._validate(PATHS['funding'],params)
            self.assertEqual(len(model.calls),before)


if __name__=='__main__':unittest.main()
