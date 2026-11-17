"""Pure exact-plan admission tests; no source/native/host commissioning claim."""
from dataclasses import asdict,replace
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest,PATHS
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


if __name__=='__main__':unittest.main()
