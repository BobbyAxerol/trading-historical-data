"""Generated source -> original projector -> original SDK; not commissioning."""
from copy import deepcopy
import datetime as dt
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import os
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest
from collectors.okx.history_operations import CycleLimits
from collectors.okx.history_storage import numeric_row,schema
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.venue_journal import encoded
from loaders.okx_history import CONTRACT,_History
from storage_manifest import write_release_manifest
from tests.test_storage_manifest import manifest
from tests.test_okx_finish_f4_core_bridge import fixture
from tests.test_okx_finish_f4_core_acceptance import source
from tests.test_okx_finish_f4_trades import fixture as trades_fixture,trade
from tests.test_okx_finish_f4_acceptance import START,CYCLE
from tools.okx_overnight import n04_cycle
from tools.okx_overnight.f_finish_f4_history_public import PublicHistory,CORE_ID
from tools.okx_overnight import f_finish_f4_core_candidate as c
from tools.okx_overnight.f_finish_f4_cycle import core_request


class NativeCoreCandidateTests(unittest.TestCase):
    def capture(self,model,bridge,rows):
        model.body=encoded(dict(code='0',data=rows))
        limits=CycleLimits(3,6*1024**2,model.now+60000)
        n04_cycle.stage(bridge.journal,bridge.request,cycle_id=CYCLE,limits=limits,wire=bridge.wire,
            guard=lambda:None,emit=lambda value:None,now_ms=lambda:model.now,sleep=lambda seconds:None)
        return limits,bridge.audit_source(limits=limits)['rows']

    def public(self,rows,request,old_end,*,older=False):
        import pyarrow as pa
        import pyarrow.parquet as pq
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);base=Path(tmp.name)
        root=base/'canonical';root.mkdir();old=[numeric_row(r) for r in rows if r['event_ts_ms']<old_end]
        for row in old:row.update(observed_at_ms=row['observed_at_ms']-1000,source_sha256='a'*64)
        part=root/'old.parquet';pq.write_table(pa.Table.from_pylist(old,schema=schema()),part,compression='zstd')
        ref=dict(path='old.parquet',sha256=sha(part),bytes=part.stat().st_size,rows=len(old),
            min_ms=old[0]['event_ts_ms'],max_ms=old[-1]['event_ts_ms'],
            min_trade_id=min(int(r['trade_id'] or 0) for r in old),max_trade_id=max(int(r['trade_id'] or 0) for r in old))
        keys={'index':('bar','price_role'),'funding':('series_kind',),
            'borrow':('rate_role','native_rate_basis','product_scope'),'trades':()}[request.kind]
        profile=dict(kind=request.kind,identity=request.identity,start_ms=request.start_ms,end_ms=old_end,
            last_event_ms=old[-1]['event_ts_ms'],rows=len(old),parts=[ref],
            acquisition_status='PAGE_BUDGET_REACHED',coverage_basis='OBSERVED_NOT_EOF',
            **{k:old[0][k] for k in keys})
        profiles=[profile]
        if older:
            old_profile=deepcopy(profile);old_profile.update(start_ms=START-600000,end_ms=START-300000)
            profiles.insert(0,old_profile)
        atomic_json(root/'bundle.json',dict(status='PASS',contract=CONTRACT,fixture_only=True,series=profiles))
        release=manifest(contracts=['hmd-loader-v1',CONTRACT])
        release['datasets'].append(dict(dataset_id=CORE_ID,canonical_schema_version='okx-history-decimal-v1',
            partition_layout_version='immutable-pages-v1',supported_loader_contract_versions=[CONTRACT],
            source_report_reference='bundle.json',release_index_reference=dict(path='bundle.json',sha256=sha(root/'bundle.json'))))
        write_release_manifest(root,release);charges=[]
        public=PublicHistory(root,manifest_sha256=sha(root/'_primus_metadata/release_manifest.json'),
            guard=lambda:None,charge=lambda k,n:charges.append((k,n)))
        self.addCleanup(public.close)
        return base,public,profile,charges,old

    def prepare(self,bridge,public,profile,dest,charges,limits=None):
        return c.prepare(bridge,public,profile,dest,prefix='crypto/okx/core_history/snapshot=fixture/tail',
            guard=lambda:None,charge=lambda k,n:charges.append((k,n)),limits=limits)

    def test_original_index_capture_overlap_projector_bundle_and_sdk_preserve_old_rows(self):
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            limits,rows=self.capture(model,bridge,[source('index','ETH-USD',t) for t in reversed(range(START,request.end_ms,60000))])
            base,public,profile,charges,old=self.public(rows,request,START+5*60000,older=True)
            old_pin=sha(public.root/'old.parquet');bundle=c.CoreBundle(public)
            result=self.prepare(bridge,public,profile,base/'tail',charges,limits)
            self.assertEqual((result['overlap_rows'],result['new_rows']),(5,3))
            self.assertEqual(result['new_profile']['rows'],8);self.assertFalse(result['consumer_released'])
            bundle.append(result)
            with self.assertRaisesRegex(QualificationError,'PROFILE_ONCE'):bundle.append(result)
            final=bundle.finish(base/'metadata',prefix='crypto/okx/core_history/snapshot=fixture',
                guard=lambda:None,charge=lambda k,n:charges.append((k,n)))
            body=json.loads((base/'metadata/bundle.json').read_bytes())
            self.assertEqual(body['series'][0],bundle.original['series'][0])
            self.assertEqual(body['series'][1]['parts'][0],profile['parts'][0]);self.assertEqual(sha(public.root/'old.parquet'),old_pin)
            proof=body['incremental_source_reference'];self.assertEqual(sha(base/'metadata/incremental-source.json'),proof['sha256'])
            from tools.okx_overnight.f_finish_f4_release import public_json
            evidence=public_json((base/'metadata/incremental-source.json').read_bytes())
            self.assertNotIn('private_projection_path',evidence['changes'][0])
            self.assertIn('private_projection_path',bundle.changes[0])
            self.assertEqual(evidence['changes'][0]['retained_capture_evidence_sha256'],
                hashlib.sha256(encoded(bundle.changes[0])).hexdigest())
            shadow=base/'shadow';shadow.mkdir();os.link(public.root/'old.parquet',shadow/'old.parquet')
            for ref in result['projection']['parts']:
                dest=shadow/result['public_prefix']/ref['path'];dest.parent.mkdir(parents=True,exist_ok=True)
                os.link(base/'tail'/ref['path'],dest)
            target=shadow/final['descriptor']['path'];target.parent.mkdir(parents=True,exist_ok=True)
            os.link(base/'metadata/bundle.json',target)
            release=json.loads((public.root/'_primus_metadata/release_manifest.json').read_bytes())
            next(v for v in release['datasets'] if v['dataset_id']==CORE_ID)['release_index_reference']=final['descriptor']
            write_release_manifest(shadow,release)
            epoch=dt.datetime(1970,1,1,tzinfo=dt.timezone.utc)
            actual=[r for batch in _History(storage_root=shadow).iter_batches(kind='index',identities=['ETH-USD'],
                start_date=epoch+dt.timedelta(milliseconds=START),end_date=epoch+dt.timedelta(milliseconds=request.end_ms),
                end_exclusive=True,check_val=True,bar='1m',price_role=profile['price_role']) for r in batch.to_pylist()]
            self.assertEqual(actual[:5],old);self.assertEqual(actual[5:],[numeric_row(r) for r in rows[5:]])
            self.assertFalse(final['consumer_released']);self.assertTrue(any(k=='read_bytes' and n==32*1024**2 for k,n in charges))

    def test_sparse_borrow_events_keep_exact_decimal_and_do_not_become_minute_continuity(self):
        with fixture('borrow','ETH') as (model,wire,journal,request,bridge,binding,get):
            limits,rows=self.capture(model,bridge,[source('borrow','ETH',START+6*60000),source('borrow','ETH',START)])
            base,public,profile,charges,old=self.public(rows,request,START+3*60000)
            value=self.prepare(bridge,public,profile,base/'tail',charges,limits)
            self.assertEqual(value['new_rows'],1);self.assertEqual(value['new_profile']['rows'],2)
            self.assertEqual(value['new_profile']['coverage_basis'],'OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF')
            self.assertFalse(value['source_history_complete'])

    def test_eight_hour_funding_reaches_new_event_through_original_capture_audit_and_projection(self):
        with fixture('funding','ETH-USDT-SWAP',span_minutes=8*60+2) as (model,wire,journal,request,bridge,binding,get):
            model.now=max(model.now,request.end_ms+60000)
            limits,rows=self.capture(model,bridge,[source('funding',request.identity,START+8*60*60000),
                source('funding',request.identity,START)])
            base,public,profile,charges,old=self.public(rows,request,START+90*60000)
            old_pin=sha(public.root/'old.parquet')
            value=self.prepare(bridge,public,profile,base/'tail',charges,limits)
            self.assertEqual((value['overlap_rows'],value['new_rows']),(1,1))
            self.assertEqual(value['new_profile']['last_event_ms'],START+8*60*60000)
            self.assertEqual(value['new_profile']['coverage_basis'],'OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF')
            self.assertEqual(sha(public.root/'old.parquet'),old_pin)
            self.assertFalse(value['source_history_complete']);self.assertFalse(value['consumer_released'])

    def test_original_trades_same_ms_ids_retained_in_delta_without_rewriting_old_event(self):
        with trades_fixture() as (model,journal,request,bridge,box,factory):
            model.body=encoded(dict(code='0',data=[trade(13,START+45000),trade(12,START+45000),
                trade(11,START+1000),trade(10,START-1)]));bridge.step()
            rows=bridge.audit_source()['rows'];base,public,profile,charges,old=self.public(rows,request,START+30000)
            value=self.prepare(bridge,public,profile,base/'tail',charges)
            self.assertEqual(value['new_rows'],2);self.assertEqual(value['projection']['rows'],2)
            self.assertEqual(value['projection']['parts'][0]['min_trade_id'],12)
            self.assertEqual(value['projection']['parts'][0]['max_trade_id'],13)

    def test_dense_native_window_pages_all_same_ms_ids_and_projects_exact_delta(self):
        request=HistoryRequest('trades','ETH-USDT',START+1000,START+1501)
        with trades_fixture(request=request) as (model,journal,request,bridge,box,factory):
            rows=[trade(i,START+1500 if i>111 else START+1000) for i in range(171,1,-1)]
            rows.append(trade(1,START+999))
            model.body=encoded(dict(code='0',data=rows[:100]));bridge.step();model.now+=2000
            model.body=encoded(dict(code='0',data=rows[100:]));bridge.step()
            audited=bridge.audit_source()['rows'];self.assertEqual(len(audited),170)
            base,public,profile,charges,old=self.public(audited,request,START+1500)
            old_pin=sha(public.root/'old.parquet')
            planned=core_request(profile,now_ms=model.now)
            self.assertEqual(planned,request)
            value=self.prepare(bridge,public,profile,base/'tail',charges)
            self.assertEqual((value['overlap_rows'],value['new_rows']),(110,60))
            self.assertEqual(value['source_request']['start_ms'],profile['last_event_ms'])
            self.assertEqual(value['projection']['parts'][0]['min_trade_id'],112)
            self.assertEqual(value['projection']['parts'][0]['max_trade_id'],171)
            self.assertEqual(sha(public.root/'old.parquet'),old_pin)
            self.assertEqual(len(model.calls),4)

    def test_audited_quiet_trade_capture_retains_private_hint_without_projection(self):
        request=HistoryRequest('trades','ETH-USDT',START+1000,START+1501)
        with trades_fixture(request=request) as (model,journal,request,bridge,box,factory):
            model.body=encoded(dict(code='0',data=[trade(3,START+1000),trade(2,START+1000),trade(1,START+999)]))
            bridge.step();audited=bridge.audit_source()['rows']
            base,public,profile,charges,old=self.public(audited,request,START+1500)
            dest=base/'tail';old_pin=sha(public.root/'old.parquet');before=len(model.calls)
            value=self.prepare(bridge,public,profile,dest,charges)
            hint=value['next_trade_sizing_hint'];again=core_request(profile,now_ms=model.now,trade_hint=hint)
            self.assertEqual(again.start_ms,request.start_ms);self.assertGreater(again.end_ms,request.end_ms)
            self.assertEqual(value['new_rows'],0);self.assertIsNone(value['new_profile']);self.assertFalse(dest.exists())
            self.assertFalse(hint['accepted_frontier_advanced']);self.assertFalse(hint['consumer_released'])
            self.assertEqual(len(model.calls),before);self.assertEqual(sha(public.root/'old.parquet'),old_pin)

    def test_all_overlap_writes_nothing_and_advances_no_frontier(self):
        with fixture('borrow','ETH') as (model,wire,journal,request,bridge,binding,get):
            limits,rows=self.capture(model,bridge,[source('borrow','ETH',START)])
            base,public,profile,charges,old=self.public(rows,request,START+3*60000)
            value=self.prepare(bridge,public,profile,base/'tail',charges,limits)
            self.assertEqual(value['new_rows'],0);self.assertIsNone(value['new_profile']);self.assertFalse((base/'tail').exists())
            self.assertFalse(value['accepted_frontier_advanced'])

    def test_missing_or_changed_public_economic_row_refuses_before_projection(self):
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            limits,rows=self.capture(model,bridge,[source('index','ETH-USD',t) for t in reversed(range(START,request.end_ms,60000))])
            changed=deepcopy(rows);changed[0]['close']='3000.25'
            base,public,profile,charges,old=self.public(changed,request,START+5*60000)
            with self.assertRaisesRegex(QualificationError,'ECONOMIC_CAUSAL_REVISION'):
                self.prepare(bridge,public,profile,base/'tail',charges,limits)
            self.assertFalse((base/'tail').exists())

    def test_original_source_auditor_and_old_interval_gate_cannot_be_bypassed_by_green_instance(self):
        with fixture() as (model,wire,journal,request,bridge,binding,get):
            limits,rows=self.capture(model,bridge,[source('index','ETH-USD',t) for t in reversed(range(START,request.end_ms,60000))])
            base,public,profile,charges,old=self.public(rows,request,START+5*60000,older=True)
            # The exact original class audit, not this instance green callback,
            # must see a physically missing source part and refuse.
            bridge.audit_source=lambda **kw:dict(rows=rows,report=dict(status='GREEN'))
            (journal.root/binding/'page-000000.parquet').rename(journal.root/'retained-original.parquet')
            with self.assertRaises((QualificationError,FileNotFoundError)):
                self.prepare(bridge,public,profile,base/'tail',charges,limits)
            self.assertFalse((base/'tail').exists())


if __name__=='__main__':unittest.main()
