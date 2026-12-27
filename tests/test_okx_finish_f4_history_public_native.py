"""Generated original SDK/Parquet snapshots ONLY; matching native slot/image."""
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.liquidity_pilot.liquidity import rfq_rows
from collectors.okx.numeric_archive import atomic_json,sha
from storage_manifest import write_release_manifest
from tests.test_okx_history_storage import HistoryStorageTests
from tests.liquidity_pilot.test_public_snapshot import PublicSnapshotTests
from tests.test_okx_finish_f4_rfq import package,START,DAY
from tools.okx_overnight import f_finish_f4_history_public as p


class NativeHistoryPublicTests(unittest.TestCase):
    def context(self,root):
        charges=[];pin=sha(root/'_primus_metadata/release_manifest.json')
        current=p.PublicHistory(root.resolve(),manifest_sha256=pin,guard=lambda:None,
            charge=lambda kind,size:charges.append((kind,size)))
        self.addCleanup(current.close);return current,charges

    def core(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);root=Path(tmp.name)
        HistoryStorageTests().setup_storage(root)
        doc=json.loads((root/'bundle.json').read_bytes())
        doc['series'][0].update(last_event_ms=90,rows=4,acquisition_status='PAGE_BUDGET_REACHED',
            coverage_basis='OBSERVED_PAGE_CAPPED_ROWS_NOT_EOF')
        atomic_json(root/'bundle.json',doc)
        manifest=json.loads((root/'_primus_metadata/release_manifest.json').read_bytes())
        next(v for v in manifest['datasets'] if v['dataset_id']==p.CORE_ID)['release_index_reference']['sha256']=sha(root/'bundle.json')
        write_release_manifest(root,manifest)
        return root

    def liquidity(self):
        case=PublicSnapshotTests();case.setUp();self.addCleanup(case.doCleanups)
        rows=rfq_rows([package(30,START+DAY)],START+3*DAY,'a'*64)
        case.save(rows);case.build();return case

    def test_original_core_sdk_exact_decimal_tail_bounded_schema_and_page_cap_labels(self):
        current,charges=self.context(self.core());profiles,pin=current.core_profiles()
        result=current.core_rows(profiles[0],10,100)
        self.assertEqual([r['event_ts_ms'] for r in result['rows']],[10,40,50,90])
        self.assertEqual(result['rows'][0]['native_rate'],Decimal('0.050000000000000000001'))
        tail=current.core_tails()[0];self.assertEqual([r['event_ts_ms'] for r in tail['rows']],[90])
        self.assertEqual(tail['profile']['acquisition_status'],'PAGE_BUDGET_REACHED')
        self.assertFalse(tail['full_history_certified']);self.assertTrue(result['original_sdk_exercised'])
        self.assertTrue(any(k=='decode_bytes' and v>0 for k,v in charges))

    def test_core_query_outside_exact_profile_or_bad_physical_part_never_falls_back(self):
        root=self.core();current,_=self.context(root);profiles,_=current.core_profiles()
        with self.assertRaisesRegex(QualificationError,'NO_GAP_STITCH'):current.core_rows(profiles[0],9,100)
        path=root/profiles[0]['parts'][0]['path'];path.write_bytes(b'generated corrupt part')
        with self.assertRaises((QualificationError,ValueError)):current.core_rows(profiles[0],10,100)

    def test_original_rfq_package_and_all_instrument_leg_queries_same_ms_exact_typed(self):
        case=self.liquidity();current,charges=self.context(case.shadow)
        package_tail=current.liquidity_tail('rfq_package','ETH_PACKAGE')
        packages=package_tail['rows'];legs=[]
        for inst in ('ETH-USDT-SWAP','BTC-USDT-SWAP'):
            legs.extend(current.liquidity_rows('rfq_leg',inst,START+DAY,START+DAY+1)['rows'])
        values=packages+legs;p.complete_packages([json.loads(r['payload_json']) for r in values])
        self.assertEqual(len(values),3);self.assertEqual(legs[0]['price'],Decimal('3000.000000000000000001'))
        self.assertTrue(package_tail['maximum_observation_is_not_accepted_complete_through'])
        self.assertEqual(len(current.readers),1);self.assertFalse(package_tail['continuity_certified'])
        self.assertTrue(any(k=='decode_bytes' and v>0 for k,v in charges))

    def test_sdk_cursor_equal_ms_multiple_packages_all_ids_not_eager_history(self):
        case=PublicSnapshotTests();case.setUp();self.addCleanup(case.doCleanups)
        # 257 packages force two original SDK pages at SAME ms, one instrument.
        rows=[]
        for n in range(257):rows.extend(rfq_rows([package(30+n,START+DAY)],START+3*DAY,'a'*64))
        case.save(rows);case.build();current,_=self.context(case.shadow)
        result=current.liquidity_rows('rfq_package','ETH_PACKAGE',START+DAY,START+DAY+1)
        self.assertEqual(len(result['rows']),257)
        self.assertEqual(len({r['row_id'] for r in result['rows']}),257)
        self.assertTrue(all(r['event_ts_ms']==START+DAY for r in result['rows']))

    def test_actual_manifest_descriptor_index_or_shard_drift_is_not_latest_repin(self):
        for target in ('manifest','descriptor','index','part'):
            with self.subTest(target=target):
                case=self.liquidity();current,_=self.context(case.shadow)
                reader=current.liquidity_reader('rfq_package')
                if target=='manifest':path=case.shadow/'_primus_metadata/release_manifest.json'
                elif target=='descriptor':path=case.shadow/case.prefix/'release.json'
                elif target=='index':path=reader.index
                else:
                    # Corrupt the part this package query actually touches,
                    # not an unrelated leg shard (bounded readers do not scan
                    # every other instrument/dataset as a global audit).
                    with reader._db() as db:relative=db.execute('''SELECT p.path FROM parts p
                        JOIN events e ON e.part_id=p.id JOIN series s ON s.id=e.series_id
                        WHERE s.dataset='rfq_package' ORDER BY p.id LIMIT 1''').fetchone()[0]
                    path=case.shadow/relative
                saved=path.read_bytes();path.write_bytes(saved+b'generated changed pin')
                with self.assertRaises((QualificationError,ValueError)):
                    current.liquidity_tail('rfq_package','ETH_PACKAGE')
                # A failed fence stays failed; close also rejects and cannot
                # turn cleanup into a secondary test error/acceptance claim.
                current.closed=True


if __name__=='__main__':unittest.main()
