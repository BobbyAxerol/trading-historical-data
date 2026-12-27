"""Generated exact native source -> delta -> original SDK; NO real GET/data."""
from decimal import Decimal
import hashlib
import json
import sqlite3
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.liquidity_pilot.liquidity import encoded
from loaders.okx_liquidity import HistoricalRfqExecutions,HistoricalNitroHistory,RFQ_ID,NITRO_ID,CONTRACT
from storage_manifest import write_release_manifest
from tests.test_storage_manifest import manifest
from tests.test_okx_finish_f4_nitro import generated as nitro_generated,START,DAY,SPREAD
from tests.test_okx_finish_f4_rfq import generated as rfq_generated,package,body
from tests.test_okx_finish_f4_nitro_native import materialize
from tests.test_okx_finish_f4_rfq_native import materialize as rfq_materialize
from tools.okx_overnight import f_finish_f4_liquidity_delta as d
from tools.okx_overnight import f_finish_f4_liquidity_union as u

PREFIX='crypto/okx/liquidity/version=v1/snapshot=generated-delta'


def typed(records):
    d._original_writer()
    from collectors.okx.liquidity_pilot.liquidity_parquet import row_value
    return [row_value(9+n,json.loads(r[6])) for n,r in enumerate(records)]


def records(model):
    return model.store.db.execute('SELECT id,dataset,instrument,event_ms,record_key,revision,payload,part '
        'FROM records ORDER BY id').fetchall()


def project(model,old,*,name='delta'):
    return d.project_delta(model.bridge,old,model.root/name,prefix=PREFIX,snapshot_id='generated-delta',
        guard=model.guard,charge=model.charge)


def reader(model,report,cls):
    root=model.root/'delta/shadow';descriptor=report['descriptor']
    pin=hashlib.sha256((root/PREFIX/'release.json').read_bytes()).hexdigest()
    doc=manifest(contracts=['hmd-loader-v1',CONTRACT])
    for dataset in (RFQ_ID,NITRO_ID):
        doc['datasets'].append(dict(dataset_id=dataset,canonical_schema_version='hmd.okx.liquidity.v1',
            partition_layout_version='immutable-series-index-v1',supported_loader_contract_versions=[CONTRACT],
            source_report_reference=PREFIX+'/release.json',release_index_reference=dict(path=PREFIX+'/release.json',sha256=pin)))
    write_release_manifest(root,doc)
    return cls(storage_root=root,release_snapshot_sha256=pin)


class NativeLiquidityDeltaTests(unittest.TestCase):
    def rfq(self,model):
        model.body=body(package(31,START+DAY+1),package(30,START+DAY),package(29,START-1,eth=False))
        model.bridge.capture(model.window);rfq_materialize(model)
        all_rows=records(model);old=typed([r for r in all_rows if r[3]==START+DAY])
        return all_rows,old

    def test_rfq_only_new_whole_package_all_mixed_legs_original_ids_and_sdk_decimal(self):
        with rfq_generated() as model:
            original,old=self.rfq(model);changes=model.store.db.total_changes;calls=len(model.calls)
            result=project(model,old)
            self.assertEqual(result['new_rows'],3);self.assertEqual(result['exact_overlap_rows'],3)
            self.assertEqual(records(model),original);self.assertEqual(model.store.db.total_changes,changes)
            self.assertEqual(len(model.calls),calls);self.assertFalse(result['consumer_released'])
            self.assertTrue(result['public_overlap_physical_audit_still_required'])
            sdk=reader(model,result,HistoricalRfqExecutions)
            package_rows=sdk.page(dataset='rfq_package',instrument='ETH_PACKAGE',start_ms=START,end_ms=START+2*DAY)['table'].to_pylist()
            legs=[]
            for inst in ('ETH-USDT-SWAP','BTC-USDT-SWAP'):
                legs.extend(sdk.page(dataset='rfq_leg',instrument=inst,start_ms=START,end_ms=START+2*DAY)['table'].to_pylist())
            self.assertEqual(len(package_rows),1);self.assertEqual(len(legs),2)
            self.assertEqual(legs[0]['price'],Decimal('3000.000000000000000001'))
            self.assertEqual({r['row_id'] for r in package_rows+legs},{r[0] for r in original if r[3]==START+DAY+1})
            self.assertTrue(all(r['received_ts_ms']==model.now for r in package_rows+legs))

    def test_nitro_delta_reserves_even_excluded_capture_ids_without_rewriting_old_value(self):
        with nitro_generated() as model:
            model.bridge.capture(model.window);materialize(model);original=records(model)
            old=typed([r for r in original if r[3]==START]);result=project(model,old)
            self.assertEqual(result['new_rows'],1);self.assertEqual(result['descriptor']['watermarks'][0],max(r[0] for r in original))
            sdk=reader(model,result,HistoricalNitroHistory)
            table=sdk.page(dataset='nitro_candle',instrument=SPREAD,bar='1Dutc',start_ms=START,end_ms=START+2*DAY)['table']
            values=table.to_pylist();self.assertEqual(len(values),1);self.assertEqual(values[0]['event_ts_ms'],START+DAY)
            self.assertEqual(values[0]['open'],Decimal('-1.000000000000000001'))
            self.assertLess(values[0]['row_id'],result['source_capture_watermark'])
            self.assertEqual(records(model),original)

    def test_exact_all_overlap_writes_nothing_and_never_advances_frontier(self):
        with nitro_generated() as model:
            model.bridge.capture(model.window);materialize(model);original=records(model)
            result=project(model,typed(original))
            self.assertEqual(result['new_rows'],0);self.assertFalse((model.root/'delta').exists())
            self.assertFalse(result['accepted_frontier_advanced']);self.assertEqual(records(model),original)

    def test_financial_revision_or_missing_public_key_stops_before_projection(self):
        for missing in (False,True):
            with self.subTest(missing=missing),nitro_generated() as model:
                model.bridge.capture(model.window);materialize(model);old=typed(records(model))
                value=json.loads(old[0]['payload_json'])
                if missing:value['record_id']='missing-original-native-key'
                else:value['close']='999'
                old[0]['payload_json']=encoded(value).decode()
                with self.assertRaises(QualificationError):project(model,old)
                self.assertFalse((model.root/'delta').exists());self.assertEqual(len(model.calls),1)

    def test_instance_green_source_audit_cannot_override_original_bad_part(self):
        with nitro_generated() as model:
            model.bridge.capture(model.window);materialize(model)
            relative=model.store.db.execute('SELECT path FROM parts ORDER BY path LIMIT 1').fetchone()[0]
            (model.store.root/relative).write_bytes(b'generated corrupt original source')
            model.bridge.audit_source=lambda **_:dict(source_qualified_for_this_window=True)
            with self.assertRaises((QualificationError,ValueError)):project(model,[])
            self.assertFalse((model.root/'delta').exists())

    def test_generated_original_metadata_union_keeps_old_event_plus_only_new_package(self):
        with rfq_generated() as model:
            _,old=self.rfq(model);result=project(model,old)
            descriptor=result['descriptor'];raw=encoded(descriptor);index=descriptor['index']
            incoming=u.LocatorPin(model.root/'delta/shadow'/index['path'],index['sha256'],index['bytes'],hashlib.sha256(raw).hexdigest(),raw)
            base=model.base
            original_raw=encoded(dict(status='ACCEPTED_PUBLIC_SNAPSHOT',contract=u.CONTRACT,
                index=dict(path='crypto/okx/liquidity/generated/original.sqlite',sha256=base.original_index_sha256,
                    bytes=base.original_index_bytes),watermarks=[27,3]))
            original=u.LocatorPin(model.root/'original.sqlite',base.original_index_sha256,base.original_index_bytes,
                base.original_descriptor_sha256,original_raw)
            target=model.root/'union.sqlite'
            report=u.union_locators(original,incoming,target,base=base,external_audit_sha256=result['source_audit_sha256'],
                guard=model.guard,charge=model.charge)
            self.assertEqual(report['old_events_preserved'],1);self.assertEqual(report['incoming_events_retained'],3)
            with sqlite3.connect(target) as db:
                self.assertEqual(db.execute('SELECT row_id FROM events ORDER BY row_id').fetchall(),[(9,),(28,),(29,),(30,)])
            self.assertFalse(report['consumer_released']) # metadata fixture, NOT real old-source acceptance

    def test_existing_destination_and_ambient_writer_alias_never_overwrite_or_fallback(self):
        with nitro_generated() as model:
            model.bridge.capture(model.window);materialize(model);target=model.root/'delta';target.mkdir()
            with self.assertRaisesRegex(QualificationError,'NEW_SAME_VOLUME'):project(model,[])
            self.assertEqual(list(target.iterdir()),[])
        with patch.dict(sys.modules,{'liquidity':SimpleNamespace(__file__='/other/ambient/liquidity.py')}):
            with self.assertRaisesRegex(QualificationError,'AMBIENT'):d._original_writer()


if __name__=='__main__':unittest.main()
