"""Bounded generated RFQ density through the ORIGINAL full native chain.

No network, real canonical store, public release or commissioning authority.
Two explicitly measured shapes, NOT a claim to the maximum of all possible
source rows. Old real-index density is priced separately and never omitted.
"""
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import resource
import time
import unittest

from collectors.okx.liquidity_pilot.liquidity import encoded
from collectors.okx.numeric_archive import sha
from loaders.okx_liquidity import HistoricalRfqExecutions,RFQ_ID,NITRO_ID
from storage_manifest import write_release_manifest
from tests.test_okx_finish_f4_cycle_liquidity_native import cycle,PREFIX
from tests.test_okx_finish_f4_rfq import package,body,START,DAY,CYCLE
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_rfq import Bridge

MIB=1024**2


def bytes_on_disk(*roots):
    seen=set();total=0
    for root in roots:
        for path in Path(root).rglob('*'):
            if path.is_file():
                node=path.stat();key=node.st_dev,node.st_ino
                if key not in seen:seen.add(key);total+=max(node.st_size,node.st_blocks*512)
    return total


class NativeRfqDensityTests(unittest.TestCase):
    def measure(self,count,legs):
        started=time.monotonic();cpu=time.process_time();reads=process_io()['rchar']
        # Isolate the finite production path from this fixture's deliberately
        # exhaustive SDK traversal. A whole-fixture per-row extrapolation would
        # incorrectly charge every production user for reading every row.
        split={};last_cpu=cpu;last_read=reads;last_wall=started
        def checkpoint(name):
            nonlocal last_cpu,last_read,last_wall
            current_cpu=time.process_time();current_read=process_io()['rchar'];current_wall=time.monotonic()
            split[name]=dict(cpu_seconds=current_cpu-last_cpu,
                rchar_bytes=current_read-last_read,wall_seconds=current_wall-last_wall)
            last_cpu,last_read,last_wall=current_cpu,current_read,current_wall
        with cycle(get_budget=64) as (model,case,public,composed):
            baseline=sha(case.shadow/case.prefix/'locator.sqlite')
            window=NativePage('rfq_packages','ETH',START,START+2*DAY)
            values=[]
            for number in reversed(range(10000,10000+count)):
                value=package(number,START+DAY+number)
                if legs==128:
                    value['legs']=[dict(value['legs'][i%2],tradeId='native-'+str(i)) for i in range(128)]
                values.append(value)
            values.extend((package(30,START+DAY),package(29,START-1,eth=False)))
            checkpoint('fixture_setup_and_original_old_baseline')
            with Bridge(model.store,window,base=composed.base,cycle=CYCLE,wire_factory=model.wire_factory,
                    guard=model.guard,charge=model.charge,max_pages=64) as bridge:
                model.bridge=bridge
                for at in range(0,len(values),100):
                    page=bridge.next_page();self.assertIsNotNone(page)
                    model.body=body(*values[at:at+100]);model.now+=1010
                    bridge.capture(page)
                self.assertIsNone(bridge.next_page())
                checkpoint('capture_and_normalize')
                writer=_original_writer()
                for _ in range(256):
                    if not writer(model.store,model.guard,force=True):break
                else:self.fail('original bounded writer failed to drain')
                source_rows,payload_bytes=model.store.db.execute('SELECT count(*),sum(length(payload)) FROM records').fetchone()
                self.assertEqual(source_rows,count*(legs+1)+3)
                self.assertLessEqual(payload_bytes,16*MIB)
                self.assertLessEqual(bytes_on_disk(model.root,case.shadow),60*MIB)
                checkpoint('native_source_writer')
                stage=composed.stage(bridge)
                checkpoint('source_audit_public_overlap_delta_stage')
            self.assertEqual(stage['new_rows'],count*(legs+1))
            result=composed.finish(prefix=PREFIX,snapshot_id='density-fixture')
            self.assertEqual(result['new_rows'],stage['new_rows'])
            self.assertEqual(sha(case.shadow/case.prefix/'locator.sqlite'),baseline)
            self.assertLessEqual(bytes_on_disk(model.root,case.shadow),60*MIB)
            checkpoint('one_original_union')
            shadow=model.root/'reader-shadow';shadow.mkdir()
            for base in (case.shadow,model.root/'candidate/delta-shadow'):
                for path in base.rglob('*.parquet'):
                    target=shadow/path.relative_to(base);target.parent.mkdir(parents=True,exist_ok=True);os.link(path,target)
            folder=shadow/PREFIX;folder.mkdir(parents=True,exist_ok=True)
            for path in (model.root/'candidate/union').iterdir():os.link(path,folder/path.name)
            manifest=json.loads((case.shadow/'_primus_metadata/release_manifest.json').read_bytes())
            for entry in manifest['datasets']:
                if entry['dataset_id'] in {RFQ_ID,NITRO_ID}:
                    entry['release_index_reference']=dict(path=PREFIX+'/release.json',sha256=sha(folder/'release.json'))
            write_release_manifest(shadow,manifest)
            checkpoint('fixture_reader_shadow_setup')
            reader=HistoricalRfqExecutions(storage_root=shadow);pages=0;seen={}
            identities=[('rfq_package','ETH_PACKAGE'),('rfq_leg','ETH-USDT-SWAP'),('rfq_leg','BTC-USDT-SWAP')]
            for dataset,instrument in identities:
                cursor=None
                while True:
                    page=reader.page(dataset=dataset,instrument=instrument,start_ms=window.start_ms,
                        end_ms=window.end_ms,max_rows=128,max_bytes=256*1024,cursor=cursor)
                    self.assertLessEqual(page['table'].num_rows,128)
                    for row in page['table'].to_pylist():
                        # The union preserves the OLD first observation, while
                        # each NEW typed/payload/provenance field is exact.
                        if row['row_id']>composed.base.original_max_row_id:
                            self.assertNotIn(row['row_id'],seen)
                            seen[row['row_id']]=row
                            raw=model.store.db.execute('SELECT payload FROM records WHERE id=?',(row['row_id'],)).fetchone()[0]
                            self.assertEqual(json.loads(row['payload_json']),json.loads(raw))
                            for field in ('price','quantity'):
                                expected=json.loads(raw).get(field)
                                self.assertEqual(row[field],None if expected is None else Decimal(expected))
                    pages+=1;self.assertLessEqual(pages,500)
                    cursor=page['cursor']
                    if cursor is None:break
            self.assertEqual(len(seen),stage['new_rows'])
            self.assertEqual(len(model.calls),(len(values)+99)//100)
            checkpoint('exhaustive_fixture_sdk_all_rows_not_production_probe')
            report=dict(shape=dict(packages=count,legs_per_package=legs),source_rows=source_rows,
                source_payload_bytes=payload_bytes,source_byte_cap=16*MIB,new_rows=len(seen),
                generated_wire_pages=len(model.calls),sdk_pages=pages,
                cpu_seconds=time.process_time()-cpu,wall_seconds=time.monotonic()-started,
                rchar_bytes=process_io()['rchar']-reads,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                temporary_bytes=bytes_on_disk(model.root,case.shadow),original_old_index_is_full_density=False,
                measured_steps=split,split_is_cost_measurement_not_full_shape_qualification=True,
                all_possible_source_shapes_measured=False,provider_requests=0,consumer_released=False)
            print('F4_RFQ_DENSITY '+json.dumps(report,sort_keys=True),flush=True)

    def test_many_two_leg_packages_original_native_stage_union_all_new_sdk_rows(self):
        self.measure(1600,2)

    def test_dense_128_leg_packages_original_native_stage_union_all_new_sdk_rows(self):
        self.measure(4,128)


if __name__=='__main__':unittest.main()
