"""Original generated source/SDKs: THREE windows, ONE allocator/delta/union.

No actual canonical mount, provider GET, publication or commissioning claim.
"""
from contextlib import contextmanager
from decimal import Decimal
import hashlib
import json
import os
import sqlite3
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.liquidity_pilot.liquidity import rfq_rows,candle_rows
from collectors.okx.numeric_archive import sha
from loaders.okx_liquidity import HistoricalNitroHistory,HistoricalRfqExecutions,RFQ_ID,NITRO_ID
from storage_manifest import write_release_manifest
from tests.liquidity_pilot.test_public_snapshot import PublicSnapshotTests
from tests.test_okx_finish_f4_nitro import generated,body as candles,START,DAY,SPREAD,CYCLE
from tests.test_okx_finish_f4_rfq import body as packages,package
from tools.okx_overnight.f_finish_f4_history_public import PublicHistory
from tools.okx_overnight.f_finish_f4_native_page import NativePage
from tools.okx_overnight.f_finish_f4_nitro import Bridge as NitroBridge
from tools.okx_overnight.f_finish_f4_rfq import Bridge as RfqBridge
from tools.okx_overnight.f_finish_f4_cycle_liquidity import CycleLiquidity
from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer
from tools.okx_overnight.n04_liquidity import IncrementalLiquidityStore

PREFIX='crypto/okx/liquidity/version=v1/snapshot=cycle-fixture'


@contextmanager
def cycle(*, get_budget=8):
    with generated(get_budget=get_budget) as model:
        model.bridge.close()
        case=PublicSnapshotTests();case.setUp()
        try:
            old=rfq_rows([package(30,START+DAY)],START+3*DAY,'a'*64)
            for bar in ('1m','1Dutc'):
                source=json.loads(candles(START))['data']
                old.extend(candle_rows(source,SPREAD,bar,START+3*DAY,'a'*64))
            case.save(old);case.build()
            public=PublicHistory(case.shadow.resolve(),manifest_sha256=sha(case.shadow/'_primus_metadata/release_manifest.json'),
                guard=model.guard,charge=model.charge)
            store=IncrementalLiquidityStore(model.root/'shared-source',dict(test='three-windows'))
            try:
                with CycleLiquidity(store,public,model.root/'candidate',cycle=CYCLE,
                        guard=model.guard,charge=model.charge) as composed:
                    model.store=store;model.base=composed.base;model.now=START+3*DAY
                    yield model,case,public,composed
            finally:store.db.close();public.close()
        finally:case.doCleanups()


def capture(model,composed,kind):
    if kind=='rfq_packages':
        window=NativePage(kind,'ETH',START,START+2*DAY);cls=RfqBridge
        model.body=packages(package(31,START+DAY+1),package(30,START+DAY),package(29,START-1,eth=False))
    else:
        step=60000 if kind=='candles_1m' else DAY
        window=NativePage(kind,SPREAD,START,START+(8 if step==60000 else 2)*step);cls=NitroBridge
        model.body=candles(*reversed(range(START-step,window.end_ms,step)))
    model.now+=1010
    with cls(model.store,window,base=composed.base,cycle=CYCLE,wire_factory=model.wire_factory,
            guard=model.guard,charge=model.charge) as bridge:
        model.bridge=bridge;bridge.capture(window)
        writer=_original_writer()
        while writer(model.store,model.guard,force=True):pass
        return composed.stage(bridge)


class NativeCycleLiquidityTests(unittest.TestCase):
    def test_three_original_windows_one_allocator_one_delta_one_union_and_both_sdks(self):
        with cycle() as (model,case,public,composed):
            self.assertEqual(composed.projected.db.execute('PRAGMA temp_store').fetchone()[0],2)
            self.assertNotEqual(model.store.db.execute('PRAGMA temp_store').fetchone()[0],2)
            oldpin=sha(case.shadow/case.prefix/'locator.sqlite')
            stages=[capture(model,composed,k) for k in ('rfq_packages','candles_1m','candles_1Dutc')]
            count,high=model.store.db.execute('SELECT count(*),max(id) FROM records').fetchone()
            self.assertEqual([v['new_rows'] for v in stages],[3,7,1]);self.assertEqual(count,16)
            result=composed.finish(prefix=PREFIX,snapshot_id='cycle-fixture')
            self.assertEqual(result['new_rows'],11);self.assertFalse(result['consumer_released'])
            self.assertEqual(result['descriptor']['watermarks'][0],high)
            self.assertEqual(sha(case.shadow/case.prefix/'locator.sqlite'),oldpin)
            self.assertEqual(len(model.calls),3)
            shadow=model.root/'reader-shadow';shadow.mkdir()
            # Generated fixture assembly only: the production host still owes
            # independent acceptance, both real users, actual terminal + CAS.
            for base in (case.shadow,model.root/'candidate/delta-shadow'):
                for path in base.rglob('*.parquet'):
                    target=shadow/path.relative_to(base);target.parent.mkdir(parents=True,exist_ok=True);os.link(path,target)
            # Linking delta payload already created this parent; descriptor
            # and locator files themselves still use os.link (no overwrite).
            folder=shadow/PREFIX;folder.mkdir(parents=True,exist_ok=True)
            for path in (model.root/'candidate/union').iterdir():os.link(path,folder/path.name)
            release=json.loads((case.shadow/'_primus_metadata/release_manifest.json').read_bytes())
            for entry in release['datasets']:
                if entry['dataset_id'] in {RFQ_ID,NITRO_ID}:
                    entry['release_index_reference']=dict(path=PREFIX+'/release.json',sha256=sha(folder/'release.json'))
            write_release_manifest(shadow,release)
            nitro=HistoricalNitroHistory(storage_root=shadow);rfq=HistoricalRfqExecutions(storage_root=shadow)
            minute=nitro.page(dataset='nitro_candle',instrument=SPREAD,bar='1m',start_ms=START,end_ms=START+DAY)['table'].to_pylist()
            daily=nitro.page(dataset='nitro_candle',instrument=SPREAD,bar='1Dutc',start_ms=START,end_ms=START+2*DAY)['table'].to_pylist()
            pk=rfq.page(dataset='rfq_package',instrument='ETH_PACKAGE',start_ms=START,end_ms=START+2*DAY)['table'].to_pylist()
            self.assertEqual((len(minute),len(daily),len(pk)),(8,2,2))
            self.assertEqual(minute[0]['open'],Decimal('-1.000000000000000001'))
            self.assertEqual(pk[0]['row_id'],1);self.assertGreater(pk[1]['row_id'],composed.base.original_max_row_id)
            with sqlite3.connect(folder/'locator.sqlite') as db:
                self.assertEqual(db.execute('SELECT count(*),count(DISTINCT row_id) FROM events').fetchone(),(16,16))
                size=db.execute('SELECT sum(bytes) FROM parts').fetchone()[0]
            self.assertEqual(result['descriptor']['payload_bytes'],size)
            self.assertEqual(sha(folder/'source-audit.json'),result['descriptor']['incremental_source_reference']['sha256'])

    def test_cadence_order_does_not_allocate_colliding_ids_or_rewrite_capture(self):
        with cycle() as (model,case,public,composed):
            for kind in ('candles_1Dutc','candles_1m','rfq_packages'):capture(model,composed,kind)
            rows=model.store.db.execute('SELECT id,payload,part FROM records ORDER BY id').fetchall()
            result=composed.finish(prefix=PREFIX,snapshot_id='cycle-order')
            self.assertEqual(result['new_rows'],11)
            self.assertEqual(model.store.db.execute('SELECT id,payload,part FROM records ORDER BY id').fetchall(),rows)
            self.assertEqual(len({r[0] for r in rows}),16)

    def test_source_after_stage_mutation_stops_before_union_without_fetch(self):
        with cycle() as (model,case,public,composed):
            capture(model,composed,'candles_1m');calls=len(model.calls)
            with model.store.db:model.store.db.execute("UPDATE records SET payload=payload||' ' WHERE id=(SELECT min(id) FROM records)")
            with self.assertRaisesRegex(QualificationError,'SOURCE_CHANGED_AFTER'):
                composed.finish(prefix=PREFIX,snapshot_id='bad')
            self.assertFalse((composed.root/'union').exists());self.assertEqual(len(model.calls),calls)

    def test_missing_old_public_overlap_is_not_a_release_or_an_empty_success(self):
        with cycle() as (model,case,public,composed):
            # Native valid rows with a changed old financial value must fail
            # against actual original SDK rather than dropping the old key.
            model.body=candles(*reversed(range(START-60000,START+8*60000,60000)))
            raw=json.loads(model.body);raw['data'][-2][4]='-1';model.body=json.dumps(raw).encode()
            window=NativePage('candles_1m',SPREAD,START,START+8*60000)
            with NitroBridge(model.store,window,base=composed.base,cycle=CYCLE,wire_factory=model.wire_factory,
                    guard=model.guard,charge=model.charge) as bridge:
                model.bridge=bridge;bridge.capture(window)
                writer=_original_writer()
                while writer(model.store,model.guard,force=True):pass
                with self.assertRaisesRegex(QualificationError,'REVISION'):composed.stage(bridge)
            self.assertFalse((composed.root/'union').exists())


if __name__=='__main__':unittest.main()
